package rsc

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"
)

type BackupMonitoringErrorCode string

const (
	ErrBackupMonitoringOptions    BackupMonitoringErrorCode = "invalid options"
	ErrBackupMonitoringIncomplete BackupMonitoringErrorCode = "incomplete or invalid source read"
	ErrBackupMonitoringLimit      BackupMonitoringErrorCode = "read limit exceeded"
	ErrBackupMonitoringDenied     BackupMonitoringErrorCode = "access denied"
	ErrBackupMonitoringRequest    BackupMonitoringErrorCode = "source request failed"
)

func (code BackupMonitoringErrorCode) Error() string { return "RSC backup monitoring: " + string(code) }

type BackupMonitoringError struct {
	Code       BackupMonitoringErrorCode
	StatusCode int
	cause      error
}

func (err *BackupMonitoringError) Error() string {
	if err.StatusCode != 0 {
		return fmt.Sprintf("%s (HTTP %d)", err.Code.Error(), err.StatusCode)
	}
	return err.Code.Error()
}

func (err *BackupMonitoringError) Unwrap() error        { return err.cause }
func (err *BackupMonitoringError) Is(target error) bool { return target == err.Code }

func backupMonitoringFailure(code BackupMonitoringErrorCode, cause error) error {
	failure := &BackupMonitoringError{Code: code, cause: cause}
	if requestErr, ok := errors.AsType[*RequestError](cause); ok {
		failure.StatusCode = requestErr.StatusCode
		if status := effectiveStatus(requestErr.StatusCode, cause); status == http.StatusUnauthorized || status == http.StatusForbidden {
			failure.Code = ErrBackupMonitoringDenied
		}
	}
	return failure
}

type BackupActivityScope struct {
	WorkloadIDs []string
	ClusterIDs  []string
}

type BackupActivityTimeField string

const (
	BackupActivityUpdatedTime BackupActivityTimeField = "lastUpdated"
	BackupActivityStartTime   BackupActivityTimeField = "startTime"
)

type BackupActivityWindow struct {
	Start time.Time
	End   time.Time
	Field BackupActivityTimeField
}

type BackupActivityReadLimits struct {
	PageSize    int
	MaxPages    int
	MaxResults  int
	MaxDuration time.Duration
}

type BackupActivityReadOptions struct {
	Scope    BackupActivityScope
	Window   BackupActivityWindow
	Statuses []string
	Limits   BackupActivityReadLimits
}

type BackupActivityRead struct {
	Scope                BackupActivityScope
	Window               BackupActivityWindow
	Observations         []BackupActivityObservation
	Complete             bool
	Atomic               bool
	Pages                int
	Results              int
	ResponseBytes        int
	Continuation         string
	CollectionStartedAt  time.Time
	CollectionFinishedAt time.Time
}

type monitoringNullable[T any] struct {
	value   T
	known   bool
	present bool
}

func (value *monitoringNullable[T]) UnmarshalJSON(body []byte) error {
	*value = monitoringNullable[T]{present: true}
	if bytes.Equal(bytes.TrimSpace(body), []byte("null")) {
		return nil
	}
	if err := json.Unmarshal(body, &value.value); err != nil {
		return fmt.Errorf("decode nullable monitoring field: %w", err)
	}
	value.known = true
	return nil
}

func (value monitoringNullable[T]) MarshalJSON() ([]byte, error) {
	if !value.known {
		return []byte("null"), nil
	}
	encoded, err := json.Marshal(value.value)
	if err != nil {
		return nil, fmt.Errorf("encode nullable monitoring field: %w", err)
	}
	return encoded, nil
}

type backupActivityObservationWire struct {
	SeriesID           string                        `json:"activitySeriesId"`
	WorkloadID         string                        `json:"fid"`
	ClusterID          string                        `json:"clusterUuid"`
	ObjectName         monitoringNullable[string]    `json:"objectName"`
	ObjectType         monitoringNullable[string]    `json:"objectType"`
	SLADomainName      monitoringNullable[string]    `json:"slaDomainName"`
	LastActivityType   string                        `json:"lastActivityType"`
	LastActivityStatus string                        `json:"lastActivityStatus"`
	StartTime          monitoringNullable[time.Time] `json:"startTime"`
	LastUpdated        monitoringNullable[time.Time] `json:"lastUpdated"`
	LastEventAddedAt   monitoringNullable[time.Time] `json:"lastEventAddedAt"`
	LastVerifiedAt     monitoringNullable[time.Time] `json:"lastVerifiedAt"`
	DataTransferred    monitoringNullable[int64]     `json:"dataTransferred"`
	LogicalSize        monitoringNullable[int64]     `json:"logicalSize"`
	AttemptNumber      monitoringNullable[int]       `json:"attemptNumber"`
	IsPolaris          monitoringNullable[bool]      `json:"isPolarisEventSeries"`
}

type BackupActivityObservation struct {
	source      backupActivityObservationWire
	collectedAt time.Time
}

func (observation BackupActivityObservation) ActivitySeriesID() string {
	return observation.source.SeriesID
}

func (observation BackupActivityObservation) WorkloadID() string {
	return observation.source.WorkloadID
}

func (observation BackupActivityObservation) ClusterID() string { return observation.source.ClusterID }

func (observation BackupActivityObservation) ObjectName() (string, bool) {
	return observation.source.ObjectName.value, observation.source.ObjectName.known
}

func (observation BackupActivityObservation) ObjectType() (string, bool) {
	return observation.source.ObjectType.value, observation.source.ObjectType.known
}

func (observation BackupActivityObservation) SLADomainName() (string, bool) {
	return observation.source.SLADomainName.value, observation.source.SLADomainName.known
}

func (observation BackupActivityObservation) LastActivityType() string {
	return observation.source.LastActivityType
}

func (observation BackupActivityObservation) LastActivityStatus() string {
	return observation.source.LastActivityStatus
}

func (observation BackupActivityObservation) CollectedAt() time.Time { return observation.collectedAt }

func (observation BackupActivityObservation) StartTime() (time.Time, bool) {
	return observation.source.StartTime.value, observation.source.StartTime.known
}

func (observation BackupActivityObservation) LastUpdated() (time.Time, bool) {
	return observation.source.LastUpdated.value, observation.source.LastUpdated.known
}

func (observation BackupActivityObservation) LastEventAddedAt() (time.Time, bool) {
	return observation.source.LastEventAddedAt.value, observation.source.LastEventAddedAt.known
}

func (observation BackupActivityObservation) LastVerifiedAt() (time.Time, bool) {
	return observation.source.LastVerifiedAt.value, observation.source.LastVerifiedAt.known
}

func (observation BackupActivityObservation) DataTransferred() (int64, bool) {
	return observation.source.DataTransferred.value, observation.source.DataTransferred.known
}

func (observation BackupActivityObservation) LogicalSize() (int64, bool) {
	return observation.source.LogicalSize.value, observation.source.LogicalSize.known
}

func (observation BackupActivityObservation) AttemptNumber() (int, bool) {
	return observation.source.AttemptNumber.value, observation.source.AttemptNumber.known
}

func (observation BackupActivityObservation) IsPolarisEventSeries() (bool, bool) {
	return observation.source.IsPolaris.value, observation.source.IsPolaris.known
}

func monitoringRevisionFingerprint(source any) string {
	body, err := json.Marshal(source)
	if err != nil {
		panic("rsc: marshal validated monitoring observation: " + err.Error())
	}
	digest := sha256.Sum256(body)
	return hex.EncodeToString(digest[:])
}

func monitoringNormalizeTimestamps(timestamps ...*monitoringNullable[time.Time]) bool {
	for _, timestamp := range timestamps {
		if !timestamp.known {
			continue
		}
		timestamp.value = timestamp.value.UTC()
		if timestamp.value.Year() < 0 || timestamp.value.Year() > 9999 {
			return false
		}
	}
	return true
}

func monitoringLimitsValid(limits BackupActivityReadLimits) bool {
	return limits.PageSize >= 1 && limits.PageSize <= maxPageSize &&
		limits.MaxPages >= 1 && limits.MaxPages <= maxBoundedPages &&
		limits.MaxResults >= 1 && limits.MaxResults <= maxBoundedResults &&
		limits.MaxDuration > 0 && limits.MaxDuration <= maxReadDuration
}

func monitoringAdvanceCursor(seen map[string]bool, pageInfo *inventoryPageInfo) (string, *string, bool, bool) {
	if pageInfo.EndCursor != nil && (len(*pageInfo.EndCursor) > maxCursorBytes || !utf8.ValidString(*pageInfo.EndCursor)) {
		return "", nil, false, false
	}
	if !*pageInfo.HasNextPage {
		return "", nil, false, true
	}
	if pageInfo.EndCursor == nil || strings.TrimSpace(*pageInfo.EndCursor) == "" || seen[*pageInfo.EndCursor] {
		return "", nil, false, false
	}
	seen[*pageInfo.EndCursor] = true
	return *pageInfo.EndCursor, pageInfo.EndCursor, true, true
}

func (observation BackupActivityObservation) RevisionFingerprint() string {
	return monitoringRevisionFingerprint(observation.source)
}

type BackupActivityCapabilities struct {
	ScopedSeriesObservations bool
	SourceTimeWindows        bool
	ExecutionIdentity        bool
	WholeRunStatus           bool
	CompletionTime           bool
	CumulativeByteCounter    bool
	JobDuration              bool
	TransferPhaseDuration    bool
	AtomicEnumeration        bool
}

func BackupActivitySourceCapabilities() BackupActivityCapabilities {
	return BackupActivityCapabilities{ScopedSeriesObservations: true, SourceTimeWindows: true}
}

const (
	BackupStatusFilterRunning   = "RUNNING"
	BackupStatusFilterQueued    = "QUEUED"
	BackupStatusFilterCanceling = "CANCELING"

	BackupActivityTypeBackup = "Backup"

	BackupRawStatusRunning   = "Running"
	BackupRawStatusQueued    = "Queued"
	BackupRawStatusCanceling = "Canceling"
)

// ActiveBackupStatusFilters returns the canonical active backup filter statuses.
func ActiveBackupStatusFilters() []string {
	return []string{BackupStatusFilterRunning, BackupStatusFilterQueued, BackupStatusFilterCanceling}
}

// ValidUUID reports whether value is a canonical lowercase nonzero UUID.
func ValidUUID(value string) bool {
	return validUUID(value, false)
}

func monitoringUUID(value string) bool {
	return validUUID(value, true)
}

func validUUID(value string, allowUpper bool) bool {
	if len(value) != 36 || value[8] != '-' || value[13] != '-' || value[18] != '-' || value[23] != '-' {
		return false
	}
	allZero := true
	for i := range len(value) {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			continue
		}
		c := value[i]
		isDigit := c >= '0' && c <= '9'
		isLower := c >= 'a' && c <= 'f'
		isUpper := allowUpper && c >= 'A' && c <= 'F'
		if !isDigit && !isLower && !isUpper {
			return false
		}
		if c != '0' {
			allZero = false
		}
	}
	return !allZero
}

func monitoringScopeIDs(values []string) ([]string, map[string]bool, bool) {
	if len(values) > maxPageSize {
		return nil, nil, false
	}
	copyValues := make([]string, 0, len(values))
	seen := make(map[string]bool, len(values))
	for _, value := range values {
		value = strings.ToLower(value)
		if !monitoringUUID(value) || seen[value] {
			return nil, nil, false
		}
		copyValues = append(copyValues, value)
		seen[value] = true
	}
	return copyValues, seen, true
}

func monitoringEventStatus(raw string) string {
	switch raw {
	case BackupRawStatusRunning:
		return BackupStatusFilterRunning
	case BackupRawStatusQueued:
		return BackupStatusFilterQueued
	case "Success":
		return "SUCCESS"
	case "Failure":
		return "FAILURE"
	case "Canceled":
		return "CANCELED"
	case BackupRawStatusCanceling:
		return BackupStatusFilterCanceling
	case "Info":
		return "INFO"
	case "Warning":
		return "WARNING"
	case "TaskSuccess":
		return "TASK_SUCCESS"
	case "TaskFailure":
		return "TASK_FAILURE"
	case "PARTIAL_SUCCESS":
		return "PARTIAL_SUCCESS"
	default:
		return "UNKNOWN_EVENT_STATUS"
	}
}

func (client *Client) ReadBackupActivityObservations(ctx context.Context, options BackupActivityReadOptions) (BackupActivityRead, error) {
	return ReadBackupActivityObservations(ctx, client.httpClient, client.endpoint, options)
}

func ReadBackupActivityObservations(ctx context.Context, client *http.Client, endpoint string, options BackupActivityReadOptions) (BackupActivityRead, error) {
	return readBackupActivityObservations(ctx, client, endpoint, options, false)
}

type BackupActiveActivityReadOptions struct {
	Scope    BackupActivityScope
	Statuses []string
	Limits   BackupActivityReadLimits
}

type BackupActiveActivityCapabilities struct {
	TimeUnrestrictedSeriesCandidates bool
	ExactSourceScope                 bool
	ScheduledOnlyDiscovery           bool
	ExecutionIdentity                bool
	RootTaskchainBinding             bool
	WholeRunStatus                   bool
	CompletionTime                   bool
	RetryIdentity                    bool
	CumulativeByteCounter            bool
	TransferPhaseDuration            bool
	AtomicEnumeration                bool
	CompleteEventHistory             bool
}

func BackupActiveActivitySourceCapabilities() BackupActiveActivityCapabilities {
	return BackupActiveActivityCapabilities{TimeUnrestrictedSeriesCandidates: true, ExactSourceScope: true}
}

type BackupActiveActivityRead struct {
	Scope                BackupActivityScope
	SourceScope          BackupActivityScope
	Statuses             []string
	Observations         []BackupActivityObservation
	Complete             bool
	Atomic               bool
	CompleteEventHistory bool
	Pages                int
	ScannedResults       int
	Results              int
	ResponseBytes        int
	Continuation         string
	CollectionStartedAt  time.Time
	CollectionFinishedAt time.Time
}

func (client *Client) ReadActiveBackupActivityObservations(ctx context.Context, options BackupActiveActivityReadOptions) (BackupActiveActivityRead, error) {
	return ReadActiveBackupActivityObservations(ctx, client.httpClient, client.endpoint, options)
}

func ReadActiveBackupActivityObservations(ctx context.Context, client *http.Client, endpoint string, options BackupActiveActivityReadOptions) (BackupActiveActivityRead, error) {
	if len(options.Statuses) < 1 || len(options.Statuses) > 3 {
		return BackupActiveActivityRead{}, backupMonitoringFailure(ErrBackupMonitoringOptions, nil)
	}
	read, err := readBackupActivityObservations(ctx, client, endpoint,
		BackupActivityReadOptions{Scope: options.Scope, Statuses: options.Statuses, Limits: options.Limits}, true)
	return BackupActiveActivityRead{
		Scope:       read.Scope,
		SourceScope: BackupActivityScope{WorkloadIDs: append([]string(nil), read.Scope.WorkloadIDs...), ClusterIDs: append([]string(nil), read.Scope.ClusterIDs...)},
		Statuses:    append([]string(nil), options.Statuses...), Observations: read.Observations,
		Complete: read.Complete, Pages: read.Pages, ScannedResults: read.Results, Results: read.Results,
		ResponseBytes: read.ResponseBytes, Continuation: read.Continuation,
		CollectionStartedAt: read.CollectionStartedAt, CollectionFinishedAt: read.CollectionFinishedAt,
	}, err
}

type activityReadPlan struct {
	scope       BackupActivityScope
	workloadSet map[string]bool
	clusterSet  map[string]bool
	statuses    map[string]bool
	filters     map[string]any
	window      BackupActivityWindow
	limits      BackupActivityReadLimits
	active      bool
}

func validateActivityStatuses(raw []string, active bool) (map[string]bool, error) {
	statuses := make(map[string]bool, len(raw))
	for _, status := range raw {
		if active && status != BackupStatusFilterRunning && status != BackupStatusFilterQueued && status != BackupStatusFilterCanceling {
			return nil, errors.New("active read requires RUNNING, QUEUED, or CANCELING status")
		}
		switch status {
		case BackupStatusFilterRunning, BackupStatusFilterQueued, "SUCCESS", "FAILURE", "CANCELED", BackupStatusFilterCanceling, "INFO", "WARNING", "TASK_SUCCESS", "TASK_FAILURE", "PARTIAL_SUCCESS", "UNKNOWN_EVENT_STATUS":
		default:
			return nil, errors.New("unsupported event status filter")
		}
		if statuses[status] {
			return nil, errors.New("duplicate event status filter")
		}
		statuses[status] = true
	}
	return statuses, nil
}

func activityWindowValid(window BackupActivityWindow) bool {
	_, startOffset := window.Start.Zone()
	_, endOffset := window.End.Zone()
	return !window.Start.IsZero() && !window.End.IsZero() && window.Start.Before(window.End) &&
		startOffset == 0 && endOffset == 0 &&
		(window.Field == BackupActivityUpdatedTime || window.Field == BackupActivityStartTime)
}

func prepareActivityReadPlan(ctx context.Context, client *http.Client, endpoint string, options BackupActivityReadOptions, active bool) (activityReadPlan, error) {
	workloads, workloadSet, validWorkloads := monitoringScopeIDs(options.Scope.WorkloadIDs)
	clusters, clusterSet, validClusters := monitoringScopeIDs(options.Scope.ClusterIDs)
	plan := activityReadPlan{
		scope:       BackupActivityScope{WorkloadIDs: workloads, ClusterIDs: clusters},
		workloadSet: workloadSet,
		clusterSet:  clusterSet,
		window:      options.Window,
		limits:      options.Limits,
		active:      active,
	}
	if ctx == nil || client == nil || !validWorkloads || !validClusters || len(workloads)+len(clusters) == 0 ||
		(!active && !activityWindowValid(options.Window)) || (active && len(options.Statuses) == 0) || !monitoringLimitsValid(options.Limits) {
		return plan, errors.New("invalid scope, window, or read limits")
	}
	statuses, err := validateActivityStatuses(options.Statuses, active)
	if err != nil {
		return plan, err
	}
	if err := ValidateEndpoint(endpoint); err != nil {
		return plan, err
	}
	plan.statuses = statuses
	filters := map[string]any{"lastActivityType": []string{"BACKUP"}}
	if len(workloads) > 0 {
		filters["objectFid"] = workloads
	}
	if len(clusters) > 0 {
		filters["clusterId"] = clusters
	}
	if len(statuses) > 0 {
		filters["lastActivityStatus"] = append([]string(nil), options.Statuses...)
	}
	if !active {
		prefix := "lastUpdatedTime"
		if options.Window.Field == BackupActivityStartTime {
			prefix = "startTime"
		}
		filters[prefix+"Gt"] = options.Window.Start.UTC().Format(time.RFC3339Nano)
		filters[prefix+"Lt"] = options.Window.End.UTC().Format(time.RFC3339Nano)
	}
	plan.filters = filters
	return plan, nil
}

func activityFieldsPresent(source *backupActivityObservationWire) bool {
	return source.StartTime.present && source.LastUpdated.present &&
		source.LastEventAddedAt.present && source.LastVerifiedAt.present &&
		source.DataTransferred.present && source.LogicalSize.present &&
		source.AttemptNumber.present && source.IsPolaris.present
}

func (p *activityReadPlan) validateObservation(source *backupActivityObservationWire, seenSeries map[string]bool) bool {
	if source == nil {
		return false
	}
	source.SeriesID = strings.ToLower(source.SeriesID)
	source.WorkloadID = strings.ToLower(source.WorkloadID)
	source.ClusterID = strings.ToLower(source.ClusterID)
	if !monitoringUUID(source.SeriesID) || !monitoringUUID(source.WorkloadID) || !monitoringUUID(source.ClusterID) || seenSeries[source.SeriesID] {
		return false
	}
	if (len(p.workloadSet) > 0 && !p.workloadSet[source.WorkloadID]) || (len(p.clusterSet) > 0 && !p.clusterSet[source.ClusterID]) {
		return false
	}
	if source.LastActivityType != BackupActivityTypeBackup || source.LastActivityStatus == "" ||
		(len(p.statuses) > 0 && !p.statuses[monitoringEventStatus(source.LastActivityStatus)]) {
		return false
	}
	if !activityFieldsPresent(source) ||
		!monitoringNormalizeTimestamps(&source.StartTime, &source.LastUpdated, &source.LastEventAddedAt, &source.LastVerifiedAt) {
		return false
	}
	if p.active {
		return true
	}
	sourceTime := source.LastUpdated
	if p.window.Field == BackupActivityStartTime {
		sourceTime = source.StartTime
	}
	return sourceTime.known && sourceTime.value.After(p.window.Start) && sourceTime.value.Before(p.window.End)
}

func (p *activityReadPlan) appendActivityPage(read *BackupActivityRead, nodes []*backupActivityObservationWire, seenSeries map[string]bool) BackupMonitoringErrorCode {
	collectedAt := time.Now().UTC()
	for _, source := range nodes {
		if !p.validateObservation(source, seenSeries) {
			return ErrBackupMonitoringIncomplete
		}
		if read.Results >= p.limits.MaxResults {
			return ErrBackupMonitoringLimit
		}
		seenSeries[source.SeriesID] = true
		read.Results++
		read.Observations = append(read.Observations, BackupActivityObservation{source: *source, collectedAt: collectedAt})
	}
	return ""
}

func fetchMonitoringPage(
	ctx context.Context,
	client *http.Client,
	endpoint, query string,
	variables map[string]any,
	pages *int,
	responseBytes *int,
	maxPages int,
) ([]byte, BackupMonitoringErrorCode, error) {
	if *pages >= maxPages {
		return nil, ErrBackupMonitoringLimit, nil
	}
	body, _, reqErr := request(ctx, client, endpoint, query, variables, nil, 1)
	if reqErr != nil {
		if errors.Is(reqErr, errResponseTooLarge) {
			*pages++
			*responseBytes += max(len(body), maxResponseBytes+1)
			return nil, ErrBackupMonitoringLimit, reqErr
		}
		return nil, ErrBackupMonitoringRequest, reqErr
	}
	*pages++
	*responseBytes += len(body)
	return body, "", nil
}

func readBackupActivityObservations(ctx context.Context, client *http.Client, endpoint string, options BackupActivityReadOptions, active bool) (BackupActivityRead, error) {
	read := BackupActivityRead{Window: options.Window}
	fail := func(code BackupMonitoringErrorCode, cause error) (BackupActivityRead, error) {
		read.Observations = nil
		read.Complete = false
		if !read.CollectionStartedAt.IsZero() {
			read.CollectionFinishedAt = time.Now().UTC()
		}
		return read, backupMonitoringFailure(code, cause)
	}
	plan, err := prepareActivityReadPlan(ctx, client, endpoint, options, active)
	read.Scope = plan.scope
	if err != nil {
		return fail(ErrBackupMonitoringOptions, err)
	}
	const query = `query RSCBackupActivityObservations($first: Int!, $after: String, $filters: ActivitySeriesFilter) {
		activitySeriesConnection(first: $first, after: $after, filters: $filters) {
			nodes { activitySeriesId fid clusterUuid objectName objectType slaDomainName lastActivityType lastActivityStatus startTime lastUpdated
				lastEventAddedAt lastVerifiedAt dataTransferred logicalSize attemptNumber isPolarisEventSeries }
			pageInfo { endCursor hasNextPage }
		}
	}`
	ctx, cancel := context.WithTimeout(ctx, plan.limits.MaxDuration)
	defer cancel()
	read.CollectionStartedAt = time.Now().UTC()
	read.Observations = make([]BackupActivityObservation, 0)
	var after *string
	seenCursors, seenSeries := make(map[string]bool), make(map[string]bool)
	for {
		body, failCode, reqErr := fetchMonitoringPage(ctx, client, endpoint, query,
			map[string]any{"first": plan.limits.PageSize, "after": after, "filters": plan.filters},
			&read.Pages, &read.ResponseBytes, plan.limits.MaxPages)
		if failCode != "" {
			return fail(failCode, reqErr)
		}
		connection, ok := decodeMonitoringPage(body, plan.limits.PageSize, (*activitySeriesPageResponse).connection)
		if !ok {
			return fail(ErrBackupMonitoringIncomplete, nil)
		}
		if code := plan.appendActivityPage(&read, *connection.Nodes, seenSeries); code != "" {
			return fail(code, nil)
		}
		continuation, nextAfter, hasMore, validCursor := monitoringAdvanceCursor(seenCursors, connection.PageInfo)
		read.Continuation = continuation
		if !validCursor {
			return fail(ErrBackupMonitoringIncomplete, nil)
		}
		if !hasMore {
			break
		}
		after = nextAfter
	}
	if err := ctx.Err(); err != nil {
		return fail(ErrBackupMonitoringRequest, err)
	}
	read.Complete = true
	read.CollectionFinishedAt = time.Now().UTC()
	return read, nil
}

type activitySeriesPageResponse struct {
	Data *struct {
		Connection *inventoryConnection[backupActivityObservationWire] `json:"activitySeriesConnection"`
	} `json:"data"`
}

func (r *activitySeriesPageResponse) connection() *inventoryConnection[backupActivityObservationWire] {
	if r.Data == nil {
		return nil
	}
	return r.Data.Connection
}

type taskDetailPageResponse struct {
	Data *struct {
		Connection *inventoryConnection[backupTaskReportWire] `json:"taskDetailConnection"`
	} `json:"data"`
}

func (r *taskDetailPageResponse) connection() *inventoryConnection[backupTaskReportWire] {
	if r.Data == nil {
		return nil
	}
	return r.Data.Connection
}

func decodeMonitoringPage[Resp, Node any](body []byte, pageSize int, extract func(*Resp) *inventoryConnection[Node]) (*inventoryConnection[Node], bool) {
	if !utf8.Valid(body) {
		return nil, false
	}
	var response Resp
	if err := json.Unmarshal(body, &response); err != nil {
		return nil, false
	}
	connection := extract(&response)
	if !inventoryComplete(connection, pageSize) {
		return nil, false
	}
	return connection, true
}

type backupTaskchainObservationWire struct {
	ID           string                        `json:"taskchainUuid"`
	State        string                        `json:"state"`
	ParentID     monitoringNullable[string]    `json:"parentTaskchainId"`
	JobType      monitoringNullable[string]    `json:"jobType"`
	StartTime    monitoringNullable[time.Time] `json:"startTime"`
	EndTime      monitoringNullable[time.Time] `json:"endTime"`
	ProgressedAt monitoringNullable[time.Time] `json:"progressedAt"`
	TaskAttempts monitoringNullable[int]       `json:"currentTaskExecutionAttempts"`
}

type BackupTaskchainObservation struct {
	source      backupTaskchainObservationWire
	collectedAt time.Time
}

func (observation BackupTaskchainObservation) TaskchainID() string { return observation.source.ID }

func (observation BackupTaskchainObservation) State() string { return observation.source.State }

func (observation BackupTaskchainObservation) CollectedAt() time.Time { return observation.collectedAt }

func (observation BackupTaskchainObservation) ParentTaskchainID() (string, bool) {
	return observation.source.ParentID.value, observation.source.ParentID.known
}

func (observation BackupTaskchainObservation) JobType() (string, bool) {
	return observation.source.JobType.value, observation.source.JobType.known
}

func (observation BackupTaskchainObservation) StartTime() (time.Time, bool) {
	return observation.source.StartTime.value, observation.source.StartTime.known
}

func (observation BackupTaskchainObservation) EndTime() (time.Time, bool) {
	return observation.source.EndTime.value, observation.source.EndTime.known
}

func (observation BackupTaskchainObservation) ProgressedAt() (time.Time, bool) {
	return observation.source.ProgressedAt.value, observation.source.ProgressedAt.known
}

func (observation BackupTaskchainObservation) CurrentTaskExecutionAttempts() (int, bool) {
	return observation.source.TaskAttempts.value, observation.source.TaskAttempts.known
}

func (observation BackupTaskchainObservation) Terminal() (bool, bool) {
	switch observation.source.State {
	case "SUCCEEDED", "FAILED", "CANCELED":
		return true, true
	case "READY", "RUNNING", "CANCELING", "UNDOING":
		return false, true
	default:
		return false, false
	}
}

func (observation BackupTaskchainObservation) ElapsedDuration() (time.Duration, bool) {
	terminal, known := observation.Terminal()
	start, hasStart := observation.StartTime()
	end, hasEnd := observation.EndTime()
	if !known || !terminal || !hasStart || !hasEnd || end.Before(start) {
		return 0, false
	}
	duration := end.Sub(start)
	if !start.Add(duration).Equal(end) {
		return 0, false
	}
	return duration, true
}

func (observation BackupTaskchainObservation) RevisionFingerprint() string {
	return monitoringRevisionFingerprint(observation.source)
}

type BackupTaskchainReadOptions struct {
	TaskchainIDs []string
	MaxRequests  int
	MaxDuration  time.Duration
}

type BackupTaskchainRead struct {
	Observations         []BackupTaskchainObservation
	Complete             bool
	Atomic               bool
	Requests             int
	CollectionStartedAt  time.Time
	CollectionFinishedAt time.Time
}

func (client *Client) ReadKnownBackupTaskchains(ctx context.Context, options BackupTaskchainReadOptions) (BackupTaskchainRead, error) {
	return ReadKnownBackupTaskchains(ctx, client.httpClient, client.endpoint, options)
}

func decodeTaskchainObservation(body []byte, expectedID string) (BackupTaskchainObservation, bool) {
	if !utf8.Valid(body) {
		return BackupTaskchainObservation{}, false
	}
	var response struct {
		Data *struct {
			Taskchain *backupTaskchainObservationWire `json:"taskchain"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &response); err != nil {
		return BackupTaskchainObservation{}, false
	}
	if response.Data == nil || response.Data.Taskchain == nil {
		return BackupTaskchainObservation{}, false
	}
	source := *response.Data.Taskchain
	source.ID = strings.ToLower(source.ID)
	if source.ID != expectedID || !monitoringUUID(source.ID) || source.State == "" || !source.ParentID.present || !source.JobType.present ||
		!source.StartTime.present || !source.EndTime.present || !source.ProgressedAt.present || !source.TaskAttempts.present {
		return BackupTaskchainObservation{}, false
	}
	if !monitoringNormalizeTimestamps(&source.StartTime, &source.EndTime, &source.ProgressedAt) {
		return BackupTaskchainObservation{}, false
	}
	return BackupTaskchainObservation{source: source, collectedAt: time.Now().UTC()}, true
}

func ReadKnownBackupTaskchains(ctx context.Context, client *http.Client, endpoint string, options BackupTaskchainReadOptions) (BackupTaskchainRead, error) {
	read := BackupTaskchainRead{}
	fail := func(code BackupMonitoringErrorCode, cause error) (BackupTaskchainRead, error) {
		read.Observations = nil
		if !read.CollectionStartedAt.IsZero() {
			read.CollectionFinishedAt = time.Now().UTC()
		}
		return read, backupMonitoringFailure(code, cause)
	}
	ids, _, valid := monitoringScopeIDs(options.TaskchainIDs)
	if ctx == nil || client == nil || !valid || len(ids) == 0 || options.MaxRequests < 1 || options.MaxRequests > maxBoundedPages ||
		len(ids) > options.MaxRequests || options.MaxDuration <= 0 || options.MaxDuration > maxReadDuration {
		return fail(ErrBackupMonitoringOptions, errors.New("invalid taskchain IDs or request limits"))
	}
	if err := ValidateEndpoint(endpoint); err != nil {
		return fail(ErrBackupMonitoringOptions, err)
	}
	ctx, cancel := context.WithTimeout(ctx, options.MaxDuration)
	defer cancel()
	read.CollectionStartedAt = time.Now().UTC()
	read.Observations = make([]BackupTaskchainObservation, 0, len(ids))
	const query = `query RSCKnownBackupTaskchain($id: String!) {
		taskchain(taskchainId: $id) { taskchainUuid state parentTaskchainId jobType startTime endTime progressedAt currentTaskExecutionAttempts }
	}`
	for _, id := range ids {
		body, _, err := request(ctx, client, endpoint, query, map[string]any{"id": id}, nil, 1)
		if err != nil {
			if errors.Is(err, errResponseTooLarge) {
				read.Requests++
				return fail(ErrBackupMonitoringLimit, err)
			}
			return fail(ErrBackupMonitoringRequest, err)
		}
		read.Requests++
		obs, ok := decodeTaskchainObservation(body, id)
		if !ok {
			return fail(ErrBackupMonitoringIncomplete, nil)
		}
		read.Observations = append(read.Observations, obs)
	}
	if err := ctx.Err(); err != nil {
		return fail(ErrBackupMonitoringRequest, err)
	}
	read.Complete = true
	read.CollectionFinishedAt = time.Now().UTC()
	return read, nil
}

type BackupTransferCounterMode string

const BackupTransferCounterUnknown BackupTransferCounterMode = "unknown"

type BackupTransferredBytesContract struct {
	CounterMode                   BackupTransferCounterMode
	Scope                         string
	Unit                          string
	TotalForScope                 bool
	CompressionVerified           bool
	PhysicalMeaningVerified       bool
	RetryResetBehaviorVerified    bool
	ExecutionBindingVerified      bool
	BaselineCompatibilityVerified bool
	CumulativeDeltaSupported      bool
}

func (observation BackupActivityObservation) DataTransferredContract() BackupTransferredBytesContract {
	return BackupTransferredBytesContract{CounterMode: BackupTransferCounterUnknown, Scope: "event-associated", Unit: "bytes"}
}

type BackupTaskReportCapabilities struct {
	ProtectionTaskEnumeration   bool
	TaskWorkloadClusterBinding  bool
	EndTimeWindows              bool
	TaskBoundaryElapsedTime     bool
	TaskTransferredByteTotals   bool
	ScheduledExecutionDiscovery bool
	StableExecutionUUID         bool
	WholeExecutionStatus        bool
	SeriesTaskchainBinding      bool
	RootTaskchainBinding        bool
	RetryExecutionIdentity      bool
	CumulativeByteDeltas        bool
	TransferPhaseElapsedTime    bool
	ActiveTransferTime          bool
	AtomicEnumeration           bool
	CompleteEventHistory        bool
}

func BackupTaskReportSourceCapabilities() BackupTaskReportCapabilities {
	return BackupTaskReportCapabilities{
		ProtectionTaskEnumeration: true, TaskWorkloadClusterBinding: true,
		EndTimeWindows: true, TaskBoundaryElapsedTime: true, TaskTransferredByteTotals: true,
	}
}

type BackupTaskReportReadOptions struct {
	Scope     BackupActivityScope
	Start     time.Time
	End       time.Time
	Statuses  []string
	TaskTypes []string
	Limits    BackupActivityReadLimits
}

type backupTaskReportWire struct {
	RowID               monitoringNullable[int64]     `json:"id"`
	ReportJobInstanceID monitoringNullable[string]    `json:"reportJobInstanceId"`
	WorkloadID          string                        `json:"objectFid"`
	ClusterID           string                        `json:"clusterUuid"`
	Category            string                        `json:"taskCategory"`
	Type                string                        `json:"taskType"`
	Status              string                        `json:"status"`
	StartTime           monitoringNullable[time.Time] `json:"startTime"`
	EndTime             monitoringNullable[time.Time] `json:"endTime"`
	Duration            monitoringNullable[int64]     `json:"duration"`
	DataTransferred     monitoringNullable[int64]     `json:"dataTransferred"`
	LogicalBytes        monitoringNullable[int64]     `json:"logicalBytes"`
	PhysicalBytes       monitoringNullable[int64]     `json:"physicalBytes"`
}

type BackupTaskReportObservation struct {
	source      backupTaskReportWire
	collectedAt time.Time
}

func (observation BackupTaskReportObservation) ReportRowID() (int64, bool) {
	return observation.source.RowID.value, observation.source.RowID.known
}

func (observation BackupTaskReportObservation) ReportJobInstanceID() (string, bool) {
	return observation.source.ReportJobInstanceID.value, observation.source.ReportJobInstanceID.known
}

func (observation BackupTaskReportObservation) WorkloadID() string {
	return observation.source.WorkloadID
}

func (observation BackupTaskReportObservation) ClusterID() string {
	return observation.source.ClusterID
}

func (observation BackupTaskReportObservation) TaskCategory() string {
	return observation.source.Category
}
func (observation BackupTaskReportObservation) TaskType() string { return observation.source.Type }
func (observation BackupTaskReportObservation) Status() string   { return observation.source.Status }

func (observation BackupTaskReportObservation) CollectedAt() time.Time {
	return observation.collectedAt
}

func (observation BackupTaskReportObservation) StartTime() (time.Time, bool) {
	return observation.source.StartTime.value, observation.source.StartTime.known
}

func (observation BackupTaskReportObservation) EndTime() (time.Time, bool) {
	return observation.source.EndTime.value, observation.source.EndTime.known
}

func (observation BackupTaskReportObservation) SourceDuration() (int64, bool) {
	return observation.source.Duration.value, observation.source.Duration.known
}

func (observation BackupTaskReportObservation) DataTransferred() (int64, bool) {
	return observation.source.DataTransferred.value, observation.source.DataTransferred.known
}

func (observation BackupTaskReportObservation) LogicalBytes() (int64, bool) {
	return observation.source.LogicalBytes.value, observation.source.LogicalBytes.known
}

func (observation BackupTaskReportObservation) PhysicalBytes() (int64, bool) {
	return observation.source.PhysicalBytes.value, observation.source.PhysicalBytes.known
}

func (observation BackupTaskReportObservation) DataTransferredContract() BackupTransferredBytesContract {
	return BackupTransferredBytesContract{CounterMode: BackupTransferCounterUnknown, Scope: "task", Unit: "bytes", TotalForScope: true}
}

func (observation BackupTaskReportObservation) BoundaryElapsedDuration() (time.Duration, bool) {
	start, hasStart := observation.StartTime()
	end, hasEnd := observation.EndTime()
	if !hasStart || !hasEnd || end.Before(start) {
		return 0, false
	}
	duration := end.Sub(start)
	if !start.Add(duration).Equal(end) {
		return 0, false
	}
	return duration, true
}

func (observation BackupTaskReportObservation) RevisionFingerprint() string {
	return monitoringRevisionFingerprint(observation.source)
}

type BackupTaskReportRead struct {
	Scope                BackupActivityScope
	SourceScope          BackupActivityScope
	Start                time.Time
	End                  time.Time
	Statuses             []string
	TaskTypes            []string
	Observations         []BackupTaskReportObservation
	Complete             bool
	Atomic               bool
	CompleteEventHistory bool
	Pages                int
	ScannedResults       int
	Results              int
	ResponseBytes        int
	Continuation         string
	CollectionStartedAt  time.Time
	CollectionFinishedAt time.Time
}

func monitoringReportSelections(values []string) ([]string, map[string]bool, bool) {
	if len(values) == 0 || len(values) > 100 {
		return nil, nil, false
	}
	copied := make([]string, 0, len(values))
	seen := make(map[string]bool)
	for _, value := range values {
		if strings.TrimSpace(value) != value || value == "" || len(value) > 128 || !utf8.ValidString(value) || seen[value] {
			return nil, nil, false
		}
		copied = append(copied, value)
		seen[value] = true
	}
	return copied, seen, true
}

func (client *Client) ReadProtectionTaskReports(ctx context.Context, options BackupTaskReportReadOptions) (BackupTaskReportRead, error) {
	return ReadProtectionTaskReports(ctx, client.httpClient, client.endpoint, options)
}

type taskReportReadPlan struct {
	scope       BackupActivityScope
	sourceScope BackupActivityScope
	workloadSet map[string]bool
	clusterSet  map[string]bool
	statuses    []string
	statusSet   map[string]bool
	taskTypes   []string
	typeSet     map[string]bool
	filters     map[string]any
	start       time.Time
	end         time.Time
	limits      BackupActivityReadLimits
}

func prepareTaskReportReadPlan(ctx context.Context, client *http.Client, endpoint string, options BackupTaskReportReadOptions) (taskReportReadPlan, error) {
	workloads, workloadSet, validWorkloads := monitoringScopeIDs(options.Scope.WorkloadIDs)
	clusters, clusterSet, validClusters := monitoringScopeIDs(options.Scope.ClusterIDs)
	statuses, statusSet, validStatuses := monitoringReportSelections(options.Statuses)
	types, typeSet, validTypes := monitoringReportSelections(options.TaskTypes)
	plan := taskReportReadPlan{
		scope:       BackupActivityScope{WorkloadIDs: workloads, ClusterIDs: clusters},
		sourceScope: BackupActivityScope{ClusterIDs: append([]string(nil), clusters...)},
		workloadSet: workloadSet,
		clusterSet:  clusterSet,
		statuses:    statuses,
		statusSet:   statusSet,
		taskTypes:   types,
		typeSet:     typeSet,
		start:       options.Start,
		end:         options.End,
		limits:      options.Limits,
	}
	_, startOffset := options.Start.Zone()
	_, endOffset := options.End.Zone()
	if ctx == nil || client == nil || !validWorkloads || !validClusters || len(clusters) == 0 || !validStatuses || !validTypes ||
		options.Start.IsZero() || options.End.IsZero() || !options.Start.Before(options.End) || startOffset != 0 || endOffset != 0 ||
		options.Start.Year() < 0 || options.End.Year() > 9999 || !monitoringLimitsValid(options.Limits) {
		return plan, errors.New("invalid scope, selection, window, or read limits")
	}
	if err := ValidateEndpoint(endpoint); err != nil {
		return plan, err
	}
	plan.filters = map[string]any{
		"clusterUuid": clusters, "taskCategory": []string{"Protection"}, "taskStatus": statuses, "taskType": types,
		"time_gt": options.Start.UTC().Format(time.RFC3339Nano), "time_lt": options.End.UTC().Format(time.RFC3339Nano),
	}
	return plan, nil
}

type taskReportRowKey struct {
	clusterID           string
	workloadID          string
	rowID               monitoringNullable[int64]
	reportJobInstanceID monitoringNullable[string]
	taskType            string
}

func (p *taskReportReadPlan) validateRow(source *backupTaskReportWire, seenRows map[taskReportRowKey]bool) (BackupTaskReportObservation, bool) {
	if source == nil {
		return BackupTaskReportObservation{}, false
	}
	source.WorkloadID = strings.ToLower(source.WorkloadID)
	source.ClusterID = strings.ToLower(source.ClusterID)
	if !monitoringUUID(source.WorkloadID) || !monitoringUUID(source.ClusterID) || !p.clusterSet[source.ClusterID] ||
		source.Category != "Protection" || !p.typeSet[source.Type] || !p.statusSet[source.Status] {
		return BackupTaskReportObservation{}, false
	}
	if !source.RowID.present || !source.ReportJobInstanceID.present || !source.StartTime.present || !source.EndTime.present ||
		!source.Duration.present || !source.DataTransferred.present || !source.LogicalBytes.present || !source.PhysicalBytes.present ||
		len(source.ReportJobInstanceID.value) > maxCursorBytes {
		return BackupTaskReportObservation{}, false
	}
	if !monitoringNormalizeTimestamps(&source.StartTime, &source.EndTime) ||
		!source.EndTime.known || !source.EndTime.value.After(p.start) || !source.EndTime.value.Before(p.end) {
		return BackupTaskReportObservation{}, false
	}
	rowKey := taskReportRowKey{
		clusterID:           source.ClusterID,
		workloadID:          source.WorkloadID,
		rowID:               source.RowID,
		reportJobInstanceID: source.ReportJobInstanceID,
		taskType:            source.Type,
	}
	if seenRows[rowKey] {
		return BackupTaskReportObservation{}, false
	}
	seenRows[rowKey] = true
	return BackupTaskReportObservation{source: *source, collectedAt: time.Now().UTC()}, true
}

func (p *taskReportReadPlan) appendTaskReportPage(read *BackupTaskReportRead, nodes []*backupTaskReportWire, seenRows map[taskReportRowKey]bool) BackupMonitoringErrorCode {
	for _, source := range nodes {
		observation, valid := p.validateRow(source, seenRows)
		if !valid {
			return ErrBackupMonitoringIncomplete
		}
		if read.ScannedResults >= p.limits.MaxResults {
			return ErrBackupMonitoringLimit
		}
		read.ScannedResults++
		if len(p.workloadSet) == 0 || p.workloadSet[source.WorkloadID] {
			read.Observations = append(read.Observations, observation)
			read.Results++
		}
	}
	return ""
}

func ReadProtectionTaskReports(ctx context.Context, client *http.Client, endpoint string, options BackupTaskReportReadOptions) (BackupTaskReportRead, error) {
	read := BackupTaskReportRead{Start: options.Start, End: options.End}
	fail := func(code BackupMonitoringErrorCode, cause error) (BackupTaskReportRead, error) {
		read.Observations = nil
		read.Complete = false
		if !read.CollectionStartedAt.IsZero() {
			read.CollectionFinishedAt = time.Now().UTC()
		}
		return read, backupMonitoringFailure(code, cause)
	}
	plan, err := prepareTaskReportReadPlan(ctx, client, endpoint, options)
	read.Scope = plan.scope
	read.SourceScope = plan.sourceScope
	read.Statuses, read.TaskTypes = plan.statuses, plan.taskTypes
	if err != nil {
		return fail(ErrBackupMonitoringOptions, err)
	}
	const query = `query RSCProtectionTaskReports($first: Int!, $after: String, $filter: TaskDetailFilterInput!) {
		taskDetailConnection(first: $first, after: $after, filter: $filter, sortBy: EndTime) {
			nodes { id reportJobInstanceId objectFid clusterUuid taskCategory taskType status startTime endTime duration
				dataTransferred logicalBytes physicalBytes }
			pageInfo { endCursor hasNextPage }
		}
	}`
	ctx, cancel := context.WithTimeout(ctx, plan.limits.MaxDuration)
	defer cancel()
	read.CollectionStartedAt = time.Now().UTC()
	read.Observations = make([]BackupTaskReportObservation, 0)
	var after *string
	seenCursors, seenRows := make(map[string]bool), make(map[taskReportRowKey]bool)
	for {
		body, failCode, reqErr := fetchMonitoringPage(ctx, client, endpoint, query,
			map[string]any{"first": plan.limits.PageSize, "after": after, "filter": plan.filters},
			&read.Pages, &read.ResponseBytes, plan.limits.MaxPages)
		if failCode != "" {
			return fail(failCode, reqErr)
		}
		connection, ok := decodeMonitoringPage(body, plan.limits.PageSize, (*taskDetailPageResponse).connection)
		if !ok {
			return fail(ErrBackupMonitoringIncomplete, nil)
		}
		if code := plan.appendTaskReportPage(&read, *connection.Nodes, seenRows); code != "" {
			return fail(code, nil)
		}
		continuation, nextAfter, hasMore, validCursor := monitoringAdvanceCursor(seenCursors, connection.PageInfo)
		read.Continuation = continuation
		if !validCursor {
			return fail(ErrBackupMonitoringIncomplete, nil)
		}
		if !hasMore {
			break
		}
		after = nextAfter
	}
	if err := ctx.Err(); err != nil {
		return fail(ErrBackupMonitoringRequest, err)
	}
	read.Complete = true
	read.CollectionFinishedAt = time.Now().UTC()
	return read, nil
}
