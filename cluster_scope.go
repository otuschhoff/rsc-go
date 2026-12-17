package rsc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	maxObjectIDBytes    = 128
	maxClusterNameBytes = 256
	maxIntrospectTypes  = 16
)

var (
	ErrIncompleteCluster    = errors.New("RSC cluster read is incomplete or out of scope")
	ErrInvalidIntrospection = errors.New("RSC type introspection options or response invalid")
)

// ClusterScope identifies a single RSC cluster by exact name and optional ID.
// When ID is non-empty, returned rows must match both Name (case-insensitively)
// and ID exactly.
type ClusterScope struct {
	ID   string
	Name string
}

// ValidClusterName reports whether value is an explicit, trimmed, non-wildcard
// cluster name within the bounded 256-byte limit.
func ValidClusterName(value string) bool {
	return value != "" &&
		strings.TrimSpace(value) == value &&
		len(value) <= maxClusterNameBytes &&
		utf8.ValidString(value) &&
		!strings.ContainsAny(value, "*%") &&
		!strings.ContainsFunc(value, unicode.IsControl)
}

// ErrorKind classifies RSC request, protocol, and transport errors into stable
// categories suitable for retry and operator reporting.
type ErrorKind string

const (
	ErrorKindNone      ErrorKind = ""
	ErrorKindTransient ErrorKind = "transient"
	ErrorKindDenied    ErrorKind = "denied"
	ErrorKindTransport ErrorKind = "authentication_or_transport"
	ErrorKindPermanent ErrorKind = "permanent"
	ErrorKindInvalid   ErrorKind = "invalid_scope"
	ErrorKindCancelled ErrorKind = "cancelled"
	ErrorKindTimeout   ErrorKind = "timeout"
)

// ClassifyError maps an rsc-go or transport error into a stable ErrorKind.
func ClassifyError(err error) ErrorKind {
	switch {
	case err == nil:
		return ErrorKindNone
	case errors.Is(err, context.Canceled):
		return ErrorKindCancelled
	case errors.Is(err, context.DeadlineExceeded):
		return ErrorKindTimeout
	case errors.Is(err, ErrBackupMonitoringDenied):
		return ErrorKindDenied
	case isInvalidScopeError(err):
		return ErrorKindInvalid
	}
	if requestErr, ok := errors.AsType[*RequestError](err); ok {
		return classifyRequestError(requestErr, err)
	}
	if _, isNet := errors.AsType[net.Error](err); isNet {
		return ErrorKindTransient
	}
	return ErrorKindPermanent
}

func isInvalidScopeError(err error) bool {
	return errors.Is(err, ErrIncompleteCluster) ||
		errors.Is(err, ErrInvalidIntrospection) ||
		errors.Is(err, ErrIncompleteInventory) ||
		errors.Is(err, ErrIncompleteNodeStats) ||
		errors.Is(err, errResponseTooLarge) ||
		errors.Is(err, ErrBackupMonitoringOptions) ||
		errors.Is(err, ErrBackupMonitoringIncomplete) ||
		errors.Is(err, ErrBackupMonitoringLimit)
}

func classifyRequestError(requestErr *RequestError, err error) ErrorKind {
	switch {
	case requestErr.StatusCode == http.StatusUnauthorized || requestErr.StatusCode == http.StatusForbidden:
		return ErrorKindDenied
	case requestErr.StatusCode == http.StatusTooManyRequests ||
		(requestErr.StatusCode >= http.StatusInternalServerError && requestErr.StatusCode < 600):
		return ErrorKindTransient
	case requestErr.StatusCode != 0:
		return ErrorKindPermanent
	}
	if _, isNet := errors.AsType[net.Error](err); isNet {
		return ErrorKindTransient
	}
	return ErrorKindTransport
}

//nolint:ireturn // generic helper returns the caller-selected concrete cluster value type
func fetchScopedCluster[T ClusterInfo | HealthInfo | DFInfo | ClusterNodeStatsInfo](
	ctx context.Context,
	client *http.Client,
	scope ClusterScope,
	fetch func() ([]T, error),
	identity func(T) (id, name string),
) (T, error) {
	var zero T
	scopeValid := ValidClusterName(scope.Name) && (scope.ID == "" || ValidObjectID(scope.ID))
	if ctx == nil || client == nil || !scopeValid {
		return zero, ErrIncompleteCluster
	}
	if _, exists := ctx.Deadline(); !exists {
		return zero, ErrIncompleteCluster
	}
	rows, err := fetch()
	if err != nil {
		return zero, err
	}
	if len(rows) != 1 {
		return zero, ErrIncompleteCluster
	}
	id, name := identity(rows[0])
	if !strings.EqualFold(strings.TrimSpace(name), scope.Name) || !ValidObjectID(id) {
		return zero, ErrIncompleteCluster
	}
	if scope.ID != "" && id != scope.ID {
		return zero, ErrIncompleteCluster
	}
	return rows[0], nil
}

// CheckClusterVisibility performs a bounded, read-only cluster visibility check
// returning the number of visible clusters up to maxClusters (1-100).
func (client *Client) CheckClusterVisibility(ctx context.Context, maxClusters int) (int, error) {
	return FetchClusterVisibility(ctx, client.httpClient, client.endpoint, maxClusters)
}

// FetchClusterVisibility performs a bounded, read-only cluster visibility check
// returning the number of visible clusters up to maxClusters (1-100).
func FetchClusterVisibility(ctx context.Context, client *http.Client, endpoint string, maxClusters int) (int, error) {
	if ctx == nil || client == nil || maxClusters < 1 || maxClusters > maxPageSize {
		return 0, ErrIncompleteCluster
	}
	if _, exists := ctx.Deadline(); !exists {
		return 0, ErrIncompleteCluster
	}
	const query = `query OpsctlRSCInfo { clusterConnection(first: 100) { nodes { id } pageInfo { hasNextPage } } }`
	var gqlResp GraphQLResponse
	if _, _, err := request(ctx, client, endpoint, query, nil, &gqlResp, 1); err != nil {
		return 0, err
	}
	if len(gqlResp.Errors) > 0 {
		return 0, fmt.Errorf("RSC GraphQL error: %s", gqlResp.Errors[0].Message)
	}
	nodes := gqlResp.Data.ClusterConnection.Nodes
	if len(nodes) == 0 || len(nodes) > maxClusters || gqlResp.Data.ClusterConnection.PageInfo.HasNextPage {
		return 0, ErrIncompleteCluster
	}
	for _, node := range nodes {
		if !ValidObjectID(strings.TrimSpace(node.ID)) {
			return 0, ErrIncompleteCluster
		}
	}
	return len(nodes), nil
}

// ClusterIdentity verifies a single cluster by exact name and optional ID
// without fetching nested node or disk connections.
func (client *Client) ClusterIdentity(ctx context.Context, scope ClusterScope) (ClusterInfo, error) {
	return FetchClusterIdentity(ctx, client.httpClient, client.endpoint, scope)
}

// FetchClusterIdentity verifies a single cluster by exact name and optional ID
// without fetching nested node or disk connections.
func FetchClusterIdentity(ctx context.Context, client *http.Client, endpoint string, scope ClusterScope) (ClusterInfo, error) {
	return fetchScopedCluster(
		ctx,
		client,
		scope,
		func() ([]ClusterInfo, error) { return FetchClusterInfosForCluster(ctx, client, endpoint, scope.Name) },
		func(row ClusterInfo) (string, string) { return row.ClusterID, row.ClusterName },
	)
}

// ClusterHealth reads health for a single explicit cluster scope with a 4 MiB
// response cap, context deadline enforcement, and singleton identity validation.
func (client *Client) ClusterHealth(ctx context.Context, scope ClusterScope) (HealthInfo, error) {
	return FetchClusterHealth(ctx, client.httpClient, client.endpoint, scope)
}

// FetchClusterHealth reads health for a single explicit cluster scope with a
// 4 MiB response cap, context deadline enforcement, and singleton identity validation.
func FetchClusterHealth(ctx context.Context, client *http.Client, endpoint string, scope ClusterScope) (HealthInfo, error) {
	return fetchScopedCluster(
		ctx,
		client,
		scope,
		func() ([]HealthInfo, error) { return FetchHealthsForCluster(ctx, client, endpoint, scope.Name) },
		func(row HealthInfo) (string, string) { return row.ClusterID, row.ClusterName },
	)
}

// ClusterCapacity reads capacity for a single explicit cluster scope with a
// 4 MiB response cap, context deadline enforcement, and singleton identity validation.
func (client *Client) ClusterCapacity(ctx context.Context, scope ClusterScope) (DFInfo, error) {
	return FetchClusterCapacity(ctx, client.httpClient, client.endpoint, scope)
}

// FetchClusterCapacity reads capacity for a single explicit cluster scope with
// a 4 MiB response cap, context deadline enforcement, and singleton identity validation.
func FetchClusterCapacity(ctx context.Context, client *http.Client, endpoint string, scope ClusterScope) (DFInfo, error) {
	return fetchScopedCluster(
		ctx,
		client,
		scope,
		func() ([]DFInfo, error) { return FetchDFsForCluster(ctx, client, endpoint, scope.Name) },
		func(row DFInfo) (string, string) { return row.ClusterID, row.ClusterName },
	)
}

// ClusterNodeStats reads bounded node statistics for a single explicit cluster
// scope and verifies singleton cluster identity.
func (client *Client) ClusterNodeStats(ctx context.Context, scope ClusterScope, options NodeStatsOptions) (ClusterNodeStatsInfo, error) {
	return FetchClusterNodeStats(ctx, client.httpClient, client.endpoint, scope, options)
}

// FetchClusterNodeStats reads bounded node statistics for a single explicit
// cluster scope and verifies singleton cluster identity.
func FetchClusterNodeStats(ctx context.Context, client *http.Client, endpoint string, scope ClusterScope, options NodeStatsOptions) (ClusterNodeStatsInfo, error) {
	return fetchScopedCluster(
		ctx,
		client,
		scope,
		func() ([]ClusterNodeStatsInfo, error) {
			return FetchNodeStatsForCluster(ctx, client, endpoint, scope.Name, options)
		},
		func(row ClusterNodeStatsInfo) (string, string) { return row.ClusterID, row.ClusterName },
	)
}

var graphQLTypeName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,127}$`)

const introspectTypeSelection = `{ name fields { name type { kind name ofType { kind name ofType { kind name } } } } ` +
	`inputFields { name type { kind name ofType { kind name ofType { kind name } } } } }`

// IntrospectTypes performs a bounded GraphQL __type introspection query for
// 1-16 named GraphQL schema types, enforcing a deadline and 4 MiB response cap.
func (client *Client) IntrospectTypes(ctx context.Context, typeNames []string) (map[string]any, error) {
	return FetchTypeIntrospection(ctx, client.httpClient, client.endpoint, typeNames)
}

// FetchTypeIntrospection performs a bounded GraphQL __type introspection query
// for 1-16 named GraphQL schema types, enforcing a deadline and 4 MiB response cap.
func FetchTypeIntrospection(ctx context.Context, client *http.Client, endpoint string, typeNames []string) (map[string]any, error) {
	if ctx == nil || client == nil || len(typeNames) == 0 || len(typeNames) > maxIntrospectTypes {
		return nil, ErrInvalidIntrospection
	}
	if _, exists := ctx.Deadline(); !exists {
		return nil, ErrInvalidIntrospection
	}
	seen := make(map[string]bool, len(typeNames))
	var builder strings.Builder
	builder.WriteString("query RSCTypeIntrospection {")
	for index, name := range typeNames {
		if !graphQLTypeName.MatchString(name) || seen[name] {
			return nil, ErrInvalidIntrospection
		}
		seen[name] = true
		builder.WriteString(" t")
		builder.WriteString(strconv.Itoa(index))
		builder.WriteString(`: __type(name: `)
		builder.WriteString(strconv.Quote(name))
		builder.WriteString(") ")
		builder.WriteString(introspectTypeSelection)
	}
	builder.WriteString(" }")
	body, _, err := request(ctx, client, endpoint, builder.String(), nil, nil, 1)
	if err != nil {
		return nil, err
	}
	var response struct {
		Data   map[string]any `json:"data"`
		Errors []GraphQLError `json:"errors"`
	}
	if err := json.Unmarshal(body, &response); err != nil {
		return nil, fmt.Errorf("parse RSC type introspection response: %w", err)
	}
	if len(response.Errors) > 0 {
		return nil, fmt.Errorf("RSC GraphQL error: %s", response.Errors[0].Message)
	}
	if response.Data == nil {
		return nil, ErrInvalidIntrospection
	}
	result := make(map[string]any, len(typeNames))
	for index, name := range typeNames {
		value, ok := response.Data["t"+strconv.Itoa(index)]
		if !ok {
			return nil, ErrInvalidIntrospection
		}
		result[name] = value
	}
	return result, nil
}
