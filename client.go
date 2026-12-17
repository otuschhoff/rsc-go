// Package rsc provides Rubrik Security Cloud inventory, monitoring and
// configuration routines. Authentication is injected; no credential files,
// environment credentials or application caches are discovered by this package.
package rsc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/rubrikinc/rubrik-polaris-sdk-for-go/pkg/polaris"
	"github.com/rubrikinc/rubrik-polaris-sdk-for-go/pkg/polaris/graphql"
	"github.com/rubrikinc/rubrik-polaris-sdk-for-go/pkg/polaris/log"
	"github.com/rubrikinc/rubrik-polaris-sdk-for-go/pkg/polaris/token"
)

var errResponseTooLarge = errors.New("RSC GraphQL response exceeded 4 MiB")

const (
	defaultPageSize      = 100
	maxPageSize          = 100
	maxResponseBytes     = 4 << 20
	maxCursorBytes       = 4096
	maxBoundedPages      = 100
	maxBoundedResults    = 10000
	maxWorkerConcurrency = 64
	maxReadDuration      = time.Minute
	slaRetryAttempts     = 3
	retryBaseDelay       = 100 * time.Millisecond
	retryMaxDelay        = 5 * time.Second
)

// Credentials is an in-memory service account. It is never persisted by rsc-go.
type Credentials struct {
	Name           string `json:"name"`
	ClientID       string `json:"client_id"`
	ClientSecret   string `json:"client_secret"`
	AccessTokenURI string `json:"access_token_uri"`
}

// Client holds application-selected authentication and endpoint information.
// Applications can use the same HTTP client with the package-level routines.
// The zero value is not usable; construct clients with the functions below.
type Client struct {
	httpClient *http.Client
	endpoint   string
}

// RequestError preserves status classification and errors.Is across SDK errors.
type RequestError struct {
	StatusCode int
	Err        error
}

func (err *RequestError) Error() string { return "RSC GraphQL request: " + err.Err.Error() }
func (err *RequestError) Unwrap() error { return err.Err }

func effectiveStatus(statusCode int, err error) int {
	if statusCode == 0 || statusCode == http.StatusOK {
		if gqlErr, ok := errors.AsType[graphql.GQLError](err); ok && gqlErr.Code() != 0 {
			return gqlErr.Code()
		}
	}
	return statusCode
}

// CheckCredentials validates authentication with a minimal read-only query.
func CheckCredentials(ctx context.Context, client *http.Client, endpoint string) error {
	const query = `query OpsctlCredentialCheck { clusterConnection(first: 1) { nodes { id } } }`
	_, _, err := request(ctx, client, endpoint, query, nil, nil, 1)
	if err == nil {
		return nil
	}
	status := effectiveStatus(0, err)
	if responseErr, ok := errors.AsType[*RequestError](err); ok {
		status = effectiveStatus(responseErr.StatusCode, err)
	}
	if status == http.StatusUnauthorized || status == http.StatusForbidden {
		return fmt.Errorf("RSC authentication failed: %w", err)
	}
	if _, ok := errors.AsType[graphql.GQLError](err); ok && !isRetryableStatus(status) {
		return fmt.Errorf("RSC authentication failed: %w", err)
	}
	return fmt.Errorf("RSC connection attempt failed: %w", err)
}

// NewClient accepts an already-authorized HTTP client. It neither exchanges
// credentials nor adds Authorization headers; policy remains with the caller.
func NewClient(endpoint string, httpClient *http.Client) (*Client, error) {
	if err := ValidateEndpoint(endpoint); err != nil {
		return nil, err
	}
	if _, err := graphql.NewClientWithHTTPClient(endpoint, httpClient); err != nil {
		return nil, fmt.Errorf("initialize RSC GraphQL client: %w", err)
	}
	return &Client{httpClient: httpClient, endpoint: endpoint}, nil
}

// NewServiceAccountJSON accepts JSON bytes in memory, never a file path.
func NewServiceAccountJSON(content []byte, endpoint string) (*Client, error) {
	var credentials Credentials
	if err := json.Unmarshal(content, &credentials); err != nil {
		return nil, fmt.Errorf("decode RSC service account: %w", err)
	}
	return NewServiceAccount(credentials, endpoint)
}

// NewServiceAccount delegates token acquisition and in-memory refresh to the
// SDK, without its disk cache or credential environment overrides. An empty
// endpoint uses the API URL derived from the service account's token URI.
// When Credentials.Name is omitted, ClientID is used as the in-memory label.
func NewServiceAccount(credentials Credentials, endpoint string) (*Client, error) {
	if strings.TrimSpace(credentials.Name) == "" {
		credentials.Name = strings.TrimSpace(credentials.ClientID)
	}
	content, err := json.Marshal(credentials)
	if err != nil {
		return nil, fmt.Errorf("encode RSC service account: %w", err)
	}
	account, err := polaris.ServiceAccountFromText(string(content), false)
	clear(content)
	if err != nil {
		return nil, fmt.Errorf("initialize RSC service account: %w", err)
	}
	if endpoint == "" {
		endpoint = account.APIURL() + "/graphql"
	}
	if err := ValidateEndpoint(account.TokenURL()); err != nil {
		return nil, fmt.Errorf("invalid RSC token endpoint: %w", err)
	}
	baseTransport := http.DefaultTransport
	if transport, ok := http.DefaultTransport.(*http.Transport); ok {
		cloned := transport.Clone()
		cloned.MaxIdleConns = maxWorkerConcurrency
		cloned.MaxIdleConnsPerHost = maxWorkerConcurrency
		cloned.MaxConnsPerHost = maxWorkerConcurrency
		baseTransport = cloned
	}
	tokenClient := &http.Client{
		Timeout:       maxReadDuration,
		Transport:     baseTransport,
		CheckRedirect: noRedirect,
	}
	source := token.NewServiceAccountSourceWithLogger(tokenClient, account.TokenURL(),
		account.ClientID, account.ClientSecret, log.DiscardLogger{})
	client := &http.Client{
		Timeout:       maxReadDuration,
		Transport:     token.NewRoundTripper(baseTransport, source),
		CheckRedirect: noRedirect,
	}
	return NewClient(endpoint, client)
}

func noRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

// GraphQL executes a custom operation with the SDK, using one attempt.
// result receives the complete GraphQL envelope, including data/extensions.
func (client *Client) GraphQL(ctx context.Context, query string, variables any, result any) error {
	_, _, err := request(ctx, client.httpClient, client.endpoint, query, variables, result, 1)
	return err
}

func (client *Client) Clusters(ctx context.Context, filter string) ([]ClusterInfo, error) {
	return FetchClusterInfosForCluster(ctx, client.httpClient, client.endpoint, filter)
}

func (client *Client) Health(ctx context.Context, filter string) ([]HealthInfo, error) {
	return FetchHealthsForCluster(ctx, client.httpClient, client.endpoint, filter)
}

func (client *Client) Capacity(ctx context.Context, filter string) ([]DFInfo, error) {
	return FetchDFsForCluster(ctx, client.httpClient, client.endpoint, filter)
}

func (client *Client) SLAs(ctx context.Context) ([]SLAPolicy, error) {
	return FetchSLAPolicies(ctx, client.httpClient, client.endpoint)
}

func (client *Client) Snapshots(ctx context.Context, concurrency int) ([]SnapshotRow, error) {
	return FetchSnapshots(ctx, client.httpClient, client.endpoint, concurrency)
}

func (client *Client) SLADetail(ctx context.Context, id string) (SLADetail, error) {
	return FetchSLADetail(ctx, client.httpClient, client.endpoint, id)
}

func (client *Client) Assignments(ctx context.Context, slaID, slaName string) ([]SLAAssignment, error) {
	return FetchSLAAssignments(ctx, client.httpClient, client.endpoint, slaID, slaName)
}

// AssignmentsWithNAS reuses a caller-owned, complete NAS inventory across policies.
func (client *Client) AssignmentsWithNAS(ctx context.Context, slaID, slaName string, sources []NASFilesetSource) ([]SLAAssignment, error) {
	return FetchSLAAssignmentsWithNAS(ctx, client.httpClient, client.endpoint, slaID, slaName, sources)
}

func (client *Client) NASFilesetSources(ctx context.Context) ([]NASFilesetSource, error) {
	return FetchNASFilesetSources(ctx, client.httpClient, client.endpoint)
}

func (client *Client) Filesets(ctx context.Context) ([]SLAAssignment, error) {
	return FetchFilesets(ctx, client.httpClient, client.endpoint)
}

func (client *Client) FilesetsForSLA(ctx context.Context, filter string) ([]SLAAssignment, error) {
	return FetchFilesetsForSLA(ctx, client.httpClient, client.endpoint, filter)
}

func (client *Client) FilesetTemplates(ctx context.Context) ([]FilesetTemplateConfig, error) {
	return FetchFilesetTemplatesDetailed(ctx, client.httpClient, client.endpoint)
}

func (client *Client) NASSources(ctx context.Context) ([]NASSource, error) {
	return FetchNASSources(ctx, client.httpClient, client.endpoint)
}

func (client *Client) NASShares(ctx context.Context) ([]NASShareConfig, error) {
	return FetchNASSharesDetailed(ctx, client.httpClient, client.endpoint)
}

func (client *Client) NASObjects(ctx context.Context) ([]NASSystemConfig, []NASNamespaceConfig, error) {
	return FetchNASObjectsDetailed(ctx, client.httpClient, client.endpoint)
}

func (client *Client) TargetMappings(ctx context.Context) ([]TargetMappingInfo, error) {
	return FetchTargetMappings(ctx, client.httpClient, client.endpoint)
}

func (client *Client) WorkloadSnapshots(ctx context.Context, workloadID string) ([]SnapshotGQLNode, error) {
	return FetchSnapshotsForWorkload(ctx, client.httpClient, client.endpoint, workloadID)
}

func (client *Client) BackupActivities(ctx context.Context, searchTerm, workloadID string, maxResults int) ([]ActivitySeriesGQLNode, error) {
	return FetchBackupActivitySeries(ctx, client.httpClient, client.endpoint, searchTerm, workloadID, maxResults)
}

func (client *Client) EnrichSnapshotActivities(ctx context.Context, rows []SnapshotRow, filters SnapshotFilters, maxResults, concurrency int) ([]SnapshotRow, error) {
	return EnrichSnapshotsWithBackupActivities(ctx, client.httpClient, client.endpoint, rows, filters, maxResults, concurrency)
}

// RequestOptions applies only to the request context, never global state.
type RequestOptions struct {
	UserAgent string
	Logger    *slog.Logger
}

type requestOptionsKey struct{}

func WithRequestOptions(ctx context.Context, options RequestOptions) context.Context {
	return context.WithValue(ctx, requestOptionsKey{}, options)
}

func logEvent(ctx context.Context, level slog.Level, msg string, attrs ...slog.Attr) {
	if options, ok := ctx.Value(requestOptionsKey{}).(RequestOptions); ok && options.Logger != nil {
		options.Logger.LogAttrs(ctx, level, msg, attrs...)
	}
}

type boundedBody struct {
	io.Reader
	io.Closer
	bytesRead *int
}

func (b boundedBody) Read(p []byte) (int, error) {
	n, err := b.Reader.Read(p)
	*b.bytesRead += n
	//nolint:wrapcheck // io.Reader contract requires returning io.EOF unwrapped
	return n, err
}

func advanceCursor(seen map[string]bool, hasNext bool, cursor *string, label string) (*string, bool, error) {
	if !hasNext {
		return nil, false, nil
	}
	if cursor == nil || strings.TrimSpace(*cursor) == "" || len(*cursor) > maxCursorBytes || seen[*cursor] {
		return nil, false, fmt.Errorf("RSC %s pagination did not advance", label)
	}
	next := *cursor
	seen[next] = true
	return &next, true, nil
}

// compareFold compares a and b case-insensitively without heap allocations.
func compareFold(a, b string) int {
	for len(a) > 0 && len(b) > 0 {
		ra, sa := nextLowerRune(a)
		rb, sb := nextLowerRune(b)
		if ra != rb {
			if ra < rb {
				return -1
			}
			return 1
		}
		a = a[sa:]
		b = b[sb:]
	}
	switch {
	case len(a) < len(b):
		return -1
	case len(a) > len(b):
		return 1
	default:
		return 0
	}
}

type observedTransport struct {
	next      http.RoundTripper
	status    int
	header    http.Header
	err       error
	userAgent string
	bytesRead int
}

func (transport *observedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if transport.userAgent != "" {
		req = req.Clone(req.Context())
		req.Header.Set("User-Agent", transport.userAgent)
	}
	response, err := transport.next.RoundTrip(req)
	transport.err = err
	if response != nil {
		transport.status = response.StatusCode
		transport.header = response.Header
		if response.Body != nil {
			response.Body = boundedBody{
				Reader:    io.LimitReader(response.Body, maxResponseBytes+1),
				Closer:    response.Body,
				bytesRead: &transport.bytesRead,
			}
		}
	}
	return response, err
}

func requestAttempt(ctx context.Context, httpClient *http.Client, endpoint, query string, variables, result any, userAgent string) ([]byte, http.Header, bool, error) {
	next := httpClient.Transport
	if next == nil {
		next = http.DefaultTransport
	}
	observed := &observedTransport{next: next, userAgent: userAgent}
	bound := *httpClient
	bound.Transport = observed
	// Requests are scoped to the chosen endpoint; redirect handling must
	// never move an authorized RSC request to another path or audience.
	bound.CheckRedirect = noRedirect
	sdk, err := graphql.NewClientWithHTTPClient(endpoint, &bound)
	if err != nil {
		return nil, nil, false, fmt.Errorf("initialize RSC GraphQL client: %w", err)
	}
	body, reqErr := sdk.RequestWithoutRetry(ctx, query, variables)
	if reqErr != nil && ctx.Err() != nil {
		return nil, observed.header, false, ctx.Err()
	}
	if observed.bytesRead > maxResponseBytes || len(body) > maxResponseBytes {
		return body, observed.header, false, errResponseTooLarge
	}
	if reqErr == nil {
		if result != nil {
			if unmarshalErr := json.Unmarshal(body, result); unmarshalErr != nil {
				return nil, observed.header, false, fmt.Errorf("parse RSC GraphQL response: %w", unmarshalErr)
			}
		}
		return body, observed.header, false, nil
	}
	if observed.err != nil {
		reqErr = observed.err
	}
	lastErr := &RequestError{StatusCode: observed.status, Err: reqErr}
	retryable := observed.err != nil || isRetryableStatus(effectiveStatus(observed.status, reqErr))
	return nil, observed.header, retryable, lastErr
}

func retryDelay(attempt int, header http.Header) time.Duration {
	if header != nil {
		if raw := strings.TrimSpace(header.Get("Retry-After")); raw != "" {
			if seconds, err := strconv.Atoi(raw); err == nil && seconds > 0 {
				return min(time.Duration(seconds)*time.Second, retryMaxDelay)
			}
		}
	}
	base := min(retryBaseDelay*time.Duration(attempt), retryMaxDelay)
	//nolint:gosec // G404: retry backoff jitter is non-cryptographic
	jitter := time.Duration(rand.Int64N(int64(base/2) + 1))
	return min(base+jitter, retryMaxDelay)
}

func request(ctx context.Context, httpClient *http.Client, endpoint, query string, variables, result any, attempts int) ([]byte, http.Header, error) {
	if ctx == nil || httpClient == nil {
		return nil, nil, errors.New("RSC request requires context and HTTP client")
	}
	if attempts < 1 {
		return nil, nil, errors.New("RSC request requires at least one attempt")
	}
	if err := ValidateEndpoint(endpoint); err != nil {
		return nil, nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	options, _ := ctx.Value(requestOptionsKey{}).(RequestOptions)
	var lastErr error
	for attempt := 1; attempt <= attempts; attempt++ {
		body, header, retryable, err := requestAttempt(ctx, httpClient, endpoint, query, variables, result, options.UserAgent)
		if err == nil || !retryable {
			return body, header, err
		}
		lastErr = err
		if attempt < attempts {
			logEvent(ctx, slog.LevelWarn, "rsc transient request failure", slog.Int("attempt", attempt), slog.Int("attempts", attempts), slog.Any("error", lastErr))
			timer := time.NewTimer(retryDelay(attempt, header))
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return nil, header, ctx.Err()
			}
		}
	}
	return nil, nil, lastErr
}

func nextLowerRune(s string) (rune, int) {
	if s[0] < utf8.RuneSelf {
		r := rune(s[0])
		if r >= 'A' && r <= 'Z' {
			r += 'a' - 'A'
		}
		return r, 1
	}
	r, size := utf8.DecodeRuneInString(s)
	return unicode.ToLower(r), size
}

func globMatch(pattern, value string) bool {
	pattern = strings.TrimSpace(pattern)
	value = strings.TrimSpace(value)
	if pattern == "" || pattern == "*" {
		return true
	}
	pi, vi := 0, 0
	starIdx, matchIdx := -1, 0
	for vi < len(value) {
		if pi < len(pattern) && pattern[pi] == '*' {
			starIdx = pi
			matchIdx = vi
			pi++
			continue
		}
		if pi < len(pattern) {
			pr, ps := nextLowerRune(pattern[pi:])
			vr, vs := nextLowerRune(value[vi:])
			if pr == vr {
				pi += ps
				vi += vs
				continue
			}
		}
		if starIdx != -1 {
			_, ms := nextLowerRune(value[matchIdx:])
			matchIdx += ms
			vi = matchIdx
			pi = starIdx + 1
			continue
		}
		return false
	}
	for pi < len(pattern) && pattern[pi] == '*' {
		pi++
	}
	return pi == len(pattern)
}

func normalizeWildcardFilter(value string) string {
	value = strings.ReplaceAll(strings.TrimSpace(value), "%", "*")
	if value == "" {
		return "*"
	}
	if !strings.Contains(value, "*") {
		return "*" + value + "*"
	}
	return value
}

// ValidateEndpoint verifies an explicit RSC URL before acquiring credentials.
func ValidateEndpoint(endpoint string) error {
	u, err := url.Parse(endpoint)
	if err != nil || u.Host == "" || u.User != nil || u.Fragment != "" || u.RawQuery != "" ||
		(u.Scheme != "https" && (u.Scheme != "http" || (u.Hostname() != "localhost" && u.Hostname() != "127.0.0.1" && u.Hostname() != "::1"))) {
		return errors.New("invalid RSC endpoint")
	}
	return nil
}
