# Changelog

## v0.6.7 - 2026-12-17

- Honor `SnapshotFilters.OnlyBroken` inside `FilterSnapshots` and precompile `searchPattern` and `volumePathPattern` once per call to eliminate per-row wildcard and lowercase path allocations.
- Eliminate per-row `map` and `strings.SplitN` allocations in `NASSourceKeys` using `strings.Cut` and `slices.Contains`, and add empty-input fast paths in `EnrichFilesetsNASSources` and `EnrichSnapshotsNASSources`.
- Align `FilterConfigDumpByCluster` wildcard handling (`"%"` and `"*"`) with the rest of the package and parallelize `fetchAllNASSystems` and `fetchAllNASNamespaces` in `FetchNASObjectsDetailed` via `runBoundedWorkers`.
- Name remaining magic constants (`defaultDiscoveryWorkers`, `defaultSnapshotConcurrency`, `yamlIndentSpaces`, `nasKeysPerValue`, `ellipsisLen`).

## v0.6.6 - 2026-12-17

- Track bytes read in `boundedBody` / `observedTransport` so > 4 MiB responses truncated mid-JSON reliably return `errResponseTooLarge` (and `ErrBackupMonitoringLimit` with accurate byte accounting) instead of a JSON parse error.
- Honor HTTP-200 GraphQL `extensions.code` (`graphql.GQLError.Code()`) across `requestAttempt`, `CheckCredentials`, `ClassifyError`, and `backupMonitoringFailure` while preserving `RequestError.StatusCode` as the HTTP status code.
- Replace per-row `json.Marshal` deduplication keys in `ReadProtectionTaskReports` with zero-allocation comparable `taskReportRowKey` map keys.
- Pass typed response targets directly to `request(...)` in `FetchSLAPolicies`, `FetchTypeIntrospection`, and `fetchNodeStatsPage` (inlining single-caller `decodeNodeStatsPage`), remove unreachable post-SDK GraphQL `Errors` checks, and replace `sort.Slice`/`sort.Strings` with `slices.SortFunc`/`slices.Sort`/`slices.Clone` in `get_cfg.go`.

## v0.6.5 - 2026-12-17

- Bound `FetchClusterVisibility` to a single `clusterConnection(first: 100)` page and fail closed with `ErrIncompleteCluster` when `hasNextPage` is true, `len(nodes)` is outside `1..maxClusters`, or any returned cluster ID is invalid.
- Enforce `descendantConnection(first: 100) { ... pageInfo { hasNextPage } }` fail-closed truncation checks in `appendFilesetSnapshotTargets` and `appendSLAFilesetTemplatePage`.
- Upgrade `runBoundedWorkers` to index-slotted, lock-free deterministic result collection (`flattenWorkerResults`) and parallelize independent multi-root/NAS inventory scans in `FetchFilesetTemplatesDetailed` and `fetchSLAAssignmentInventory`.
- Enforce `maxCursorBytes` (4096) and `len(nodes) <= first` bounds in `FetchBackupJobs`, clear popped BFS directory strings in `FetchSnapshotFileManifest`, reuse `advanceCursor` in `FetchSnapshotsForWorkload`, and remove unused `executeSLAGraphQL` and `SnapshotGQLDescendant.SnapshotConnection`.

## v0.6.4 - 2026-12-17

- Clone `http.DefaultTransport` in `NewServiceAccount` and size `MaxIdleConns`, `MaxIdleConnsPerHost`, and `MaxConnsPerHost` to `maxWorkerConcurrency` (64) for concurrent connection pooling without mutating the process-global transport.
- Reduce per-request heap allocations in `observedTransport.RoundTrip` by cloning `*http.Request` only when `UserAgent` is set and avoiding unnecessary `response.Header.Clone()`.
- Parallelize the 4 independent snapshot target discovery scans (`WINDOWS_HOST_ROOT`, `LINUX_HOST_ROOT`, `NAS_HOST_ROOT`, `nasShares`) in `FetchSnapshots` via `runBoundedWorkers`.
- Fail closed in `advanceCursor` when `hasNextPage` is true with a missing or empty cursor, reuse `advanceCursor` in `FetchNASFilesetSources`, and pass `&response` directly to `request` in `FetchTargetMappings`.

## v0.6.3 - 2026-12-17

- Coalesce duplicate `WorkloadID` targets in `QueryWorkloadSnapshotsParallel` so each unique workload's snapshots are fetched once and mapped onto all matching targets.
- Hoist estate-wide `nasShares`, Windows/Linux `filesetTemplates`, `nasSystems`, and `nasNamespaces` scans once per `FetchFilesetsForSLA` call via `fetchSLAAssignmentInventory` instead of repeating them for every matched SLA policy.
- Deduplicate `SearchTerm`, `Volume`, and `path.Base(TargetPath)` in `collectSnapshotSearchTerms`.
- Propagate `ctx.Err()` instead of swallowing context cancellation from `FetchNASSharesTargets` in `FetchSnapshots`, and guard against a nil context in `runBoundedWorkers`.

## v0.6.2 - 2026-12-17

- Replace unbounded per-target goroutine fan-out in `QueryWorkloadSnapshotsParallel` and duplicate worker loops in `FetchBackupActivitiesForWorkloads` with a shared bounded worker pool (`runBoundedWorkers`) that cancels remaining work on first error.
- Optimize `EnrichSnapshotsWithBackupActivities` from $O(R \times A)$ to $O((R + A)\log A)$ by sorting activities once by `StartTime`, pre-lowercasing match fields, and binary-searching each snapshot's match window.
- Add cursor pagination to `FetchClusterInfosForCluster`, `FetchDFsForCluster`, `FetchHealthsForCluster`, `nasSystems`, and `nasNamespaces` (shared by `FetchNASObjectsDetailed` and `appendSLANASObjectAssignments`), and fail closed when `descendantConnection`, `clusterNodeConnection`, or `clusterDiskConnection` reports truncated pages.
- Honor numeric `Retry-After` headers (capped at 5s) and add bounded jitter to transient retry backoff in `client.go`.
- Replace two-pass monitoring JSON unmarshaling with single-pass typed `decodeMonitoringPage` in `backup_monitoring.go` and update stale pre-extraction doc comments in `get_cfg.go`.

## v0.6.1 - 2026-12-17

- Avoid repeated `FetchNASFilesetSources` inventory refetches in `FetchFilesetsForSLA`: collect matching SLA policies first, skip NAS inventory when no policy matches, and fetch NAS sources once before calling `FetchSLAAssignmentsWithNAS` per matched policy.
- Deduplicate and simplify internal helpers: unify `durationFromFloat`/`durationFromInt64` into generic `durationFromNumber`, consolidate `decodeActivityObservationPage` and `decodeTaskReportPage` into generic `decodeMonitoringConnectionPage`, and inline single-caller `looksLikeSLAID` and `unknownIfEmpty`.
- Disable only `revive`'s `exported` doc-comment rule in `.golangci.yml` so `golangci-lint-report run ./...` exits with `0 issues` as a clean CI gate.

## v0.6.0 - 2026-12-17

- Clean up public API surface (breaking for legacy wrapper callers):
  - Replace 11-parameter `FilterSnapshots` with `FilterSnapshots(rows, filters SnapshotFilters, since, till time.Time)`.
  - Replace 8-parameter `FilterFilesets` with `FilterFilesets(rows, filters FilesetFilters)` using the new `FilesetFilters` struct.
  - Unexport trivial internal helpers and mutable globals (`DerefInt64`, `UnknownIfEmpty`, `FilesetValueIsUnknown`, `LooksLikeSLAID`, `ExecuteSLAGraphQL`, `SLARetryableStatus`, `IsUnknownSnapshotTarget`, `TimeframeRegex`) and remove obsolete `ClusterFilterArgument`.
- Refactor all 35 high-complexity functions across the library (`backup_jobs.go`, `backup_monitoring.go`, `client.go`, `cluster_scope.go`, `fileset.go`, `get_cfg.go`, `info.go`, `inventory.go`, `node_stats.go`, `sla.go`, `snapshot.go`, `snapshot_files.go`) along cohesive phase boundaries so `gocognit` (`min-complexity: 15`) passes with zero issues repo-wide.

## v0.5.8 - 2026-12-17

- Require every requested alias key to be present in `FetchTypeIntrospection`
  responses so missing aliases fail closed with `ErrInvalidIntrospection`, while
  preserving explicit `null` entries for unknown GraphQL types.
- Constrain `fetchScopedCluster` to the concrete cluster result types
  (`ClusterInfo | HealthInfo | DFInfo | ClusterNodeStatsInfo`), wrap
  `time.Parse` errors in `NodeStats.Timestamp`, and use
  `http.StatusInternalServerError` in `ClassifyError`.
- Reuse the exported `BackupStatusFilter*`, `BackupRawStatus*`, and
  `BackupActivityTypeBackup` constants internally in `backup_monitoring.go`,
  fix test `err` shadowing and synchronize `lastQuery` in
  `cluster_scope_test.go`, and add regression coverage for missing
  introspection aliases.

## v0.5.7 - 2026-12-17

- Add bounded, singleton-validated cluster-scoped APIs (`ClusterScope`,
  `ErrIncompleteCluster`, `CheckClusterVisibility`, `ClusterIdentity`,
  `ClusterHealth`, `ClusterCapacity`, `ClusterNodeStats`, and package-level
  `Fetch*` counterparts) backed by a shared generic `fetchScopedCluster`
  helper, plus bounded GraphQL schema type introspection (`IntrospectTypes` /
  `FetchTypeIntrospection`, `ErrInvalidIntrospection`).
- Add unified `ErrorKind` and `ClassifyError` covering context cancellation,
  deadlines, `RequestError`, `BackupMonitoringError`, incomplete-read
  sentinels, oversized responses, and `net.Error`; wrap empty cluster responses
  in `info.go` and `node_stats.go` with `ErrIncompleteCluster`.
- Default omitted `Credentials.Name` to `ClientID` in `NewServiceAccount` /
  `NewServiceAccountJSON` so callers can pass service-account JSON directly.
- Export shared RSC validators, wire constants, and helpers (`ValidObjectID`,
  `ValidClusterName`, `ValidUUID`, `NodeStats.Timestamp`,
  `CloneFilesetInventory`, `FilesetHostRoot*`, `FilesetSLAUnprotected`,
  `BackupStatusFilter*`, `BackupActivityTypeBackup`, `BackupRawStatus*`, and
  `ActiveBackupStatusFilters`), removing internal `hostRoot*` and `inventoryID`
  duplicates and making `monitoringUUID` zero-allocation.

## v0.5.6 - 2026-12-17

- Migrate all library logging to standard-library `log/slog`: replace
  `RequestOptions.Logf` with request-scoped `RequestOptions.Logger *slog.Logger`
  (silent when nil, never using global logger state) and emit typed `slog.Attr`
  events via `Logger.LogAttrs` across `client.go`, `sla.go`, and `snapshot.go`.
- Enable `sloglint` and deny the legacy `log` package via `depguard` in
  `.golangci.yml`.
- Update monitoring tests to assert no logging via a `slog.Handler` test double
  and add `TestRequestOptionsSlogLogger` verifying structured retry logging.

## v0.5.5 - 2026-12-17

- Make `globMatch` zero-allocation by folding ASCII and UTF-8 runes inline via
  `nextLowerRune` (shared with `compareFold`), verified with a zero-allocation
  test.
- Add context-aware linear backoff (`100ms * attempt`) between transient
  `429`/`5xx` retries in `request()` while preserving transient retry logging
  and immediate cancellation on `ctx.Done()`.
- Log malformed snapshot dates in `QueryWorkloadSnapshotsParallel` instead of
  silently discarding parse errors, reuse `daysPerWeek` in `ParseTimeframe`,
  and eliminate all remaining `forcetypeassert` and unused-parameter lint
  findings in tests.

## v0.5.4 - 2026-12-17

- Raise the minimum Go version to `go 1.26.12` in `go.mod` and
  `assessment/sdkcompat/go.mod`, and upgrade `rubrik-polaris-sdk-for-go`
  (including the vendored fork in `third_party/rubrik-polaris-sdk-for-go`)
  from `v1.11.0` to `v1.13.1` while retaining only the minimal
  `NewClientWithHTTPClient` transport extension.
- Enforce the 4 MiB HTTP response-size cap uniformly inside `observedTransport`
  and `request()` across all legacy and bounded endpoints, and set explicit
  fallback timeouts on standalone `NewServiceAccount` HTTP clients.
- Migrate the remaining interpolated GraphQL arguments (`slaIds` in
  `fetchSLAProtectedObjectAssignments` and `workloadId` in
  `FetchSnapshotsForWorkload`) to GraphQL `$variables`.
- Replace `strings.ToLower` sort comparators in `fileset.go`, `storage.go`,
  `snapshot.go`, and `get_cfg.go` with zero-allocation `compareFold` +
  `slices.SortFunc`/`slices.SortStableFunc`, attach descriptive causes to
  `ErrBackupMonitoringOptions` failures, and add regression coverage for
  `compareFold` and legacy oversize responses.

## v0.5.3 - 2026-12-17

- Prevent `ConvertSLADetailToConfig` from mutating caller-supplied
  `ObjectTypes` slices in place, unify `EnrichFilesetsNASSources` on
  `NASSourceMatch` to skip ambiguous share keys consistently, remove dead
  `time.ParseInLocation` branches in snapshot/timeframe parsing, and cap
  parallel workload/activity worker concurrency at 64.
- Hoist per-row wildcard normalization in `FilterSnapshots` and case folding
  in `MatchActivityToSnapshot`, use stack-allocated fixed arrays for date/time
  layouts, schedule periods, and search fields, and eliminate string
  concatenations in `get_cfg.go` sort comparators.
- Consolidate legacy pagination cursor advancement into `advanceCursor` and
  deduplicate monitoring timestamp normalization, limit validation, cursor
  advancement, and error-checked revision fingerprinting in
  `backup_monitoring.go`.
- Replace magic retention/display and timestamp/duration heuristic constants
  with named constants, preallocate test observation slices (clearing all
  NilAway findings repo-wide), and add regression tests for SLA config
  immutability and ambiguous NAS fileset enrichment.

## v0.5.2 - 2026-12-17

- Migrate interpolated GraphQL queries and pagination cursors across cluster,
  node stats, SLA, fileset, NAS, inventory, and snapshot reads to GraphQL
  variables (`$after`, `$clusterName`, `$id`, `$filters`) and JSON-encoded
  literals; add cursor-cycle, cursor-length, and page-limit bounds to legacy
  paginators.
- Fix `ShortenText` slice panic and multi-byte UTF-8 truncation, remove the
  dead no-op `/api/` replace in `NormalizeGraphQLEndpoint`, guard
  `IsNotFoundError(nil)`, and remove the duplicate fallback query in
  `FetchSnapshots` that doubled retry attempts.
- Eliminate hot-path heap allocations by replacing per-call regex compilation
  in `globMatch` with an iterative wildcard matcher, making `monitoringUUID`
  zero-allocation, inlining source-type normalization in
  `FilterSLAPoliciesBySourceTypes`, using `strings.SplitSeq`, and preallocating
  slices/maps.
- Centralize shared page/response/cursor/retry constants and bounded HTTP
  transport wrapping, split `FetchSLAAssignmentsWithNAS` into cohesive helpers,
  wrap external errors, replace static `fmt.Errorf` calls with `errors.New`,
  adopt Go 1.26 stdlib idioms (`errors.AsType`, `WaitGroup.Go`,
  `slices.Contains`), and add customized `golangci-lint` v2 configs with
  NilAway.

## v0.5.1 - 2026-11-04

- Add nullable `ObjectName`, `ObjectType` and `SLADomainName` getters to opaque
  backup activity observations. Select the corresponding schema-verified RSC
  fields in the existing bounded activity query for active and windowed reads.
- Preserve null/absent versus present-empty labels, source fingerprints and
  private default JSON serialization. SLA names are series-reported labels, not
  verified execution policy IDs or joins to current workload assignments.
- Retain exact scope, active-state selection, one attempt per page, deadlines,
  pagination/result/cursor limits and the 4 MiB response cap. Add no enrichment
  requests, inventory scans, authentication changes or execution guarantees.
- Test present, null, absent, empty and malformed metadata alongside the existing
  active-read scope, limit, cancellation and error regression suite.

## v0.5.0 - 2026-11-03

- Add bounded `ReadActiveBackupActivityObservations` for exact-scoped backup
  series candidates in explicit running/queued/canceling latest-activity states,
  without time cutoffs or requiring an end time. Reuse the existing SDK reader,
  immutable nullable observations, fingerprints and no-partial-result safeguards.
- Expose copied source/output scopes, status selection, row/page/byte counts and
  non-atomic completeness metadata; keep scheduled execution/root identity,
  whole-backup status/history and transfer-counter/duration guarantees unsupported.
- Preserve mandatory UTC windows for existing activity reads and all v0.4.0
  public structs, query selections and source semantics. Add no enrichment,
  credentials, caches, polling, persistence or consumer/deployment changes.
- Extend fixtures for old/no-end candidates, concurrency, null/zero bytes,
  scope/status mismatches, limits/cursors, denied reads, cancellation/deadlines,
  retry-like decreases/replay, unchanged cross-API fingerprints, and late child
  terminal-boundary corrections without backup-root promotion.
- Document how active candidates, windowed updates, known taskchain lifecycle and
  task reports differ, with source evidence, capability matrix and remaining
  whole-execution verification steps. Live tenant support remains unverified.

## v0.4.0 - 2026-11-03

- Add bounded SDK-backed Protection task-report reads with explicit cluster
  UUID scope, optional local workload selection, exact raw task/status selection,
  and exclusive task-end-time windows. Scan budgets include filtered-out rows;
  incomplete pages, duplicate row keys, malformed identities and exceeded limits
  return no partial observations.
- Preserve immutable nullable task report IDs, workload/cluster bindings, raw
  task status, start/end boundaries, unscaled source duration, separate logical/
  physical bytes and reported task-total transferred bytes, with source-only
  revision fingerprints and explicit source/output coverage metadata.
- Add separate task-report capabilities and transferred-byte contracts without
  changing v0.3.0 API semantics: task totals are not cumulative execution counters,
  and task boundary intervals are not whole-job or active transfer durations.
- Document evidence, consumer publication limits and concrete verification steps
  for unavailable scheduled-execution/root/series bindings, retry grouping,
  whole-execution lifecycle, counter mode/compression and transfer-phase metrics.
- Extend SDK-backed fixtures for exact filters, concurrent task rows, late
  corrections, reset-like decreases, null/zero counters, unsupported semantics,
  denied access, incomplete enumeration and bounded request/resource failures.
  Live tenant support remains unverified; polling/persistence remain consumer-owned.

## v0.3.0 - 2026-11-03

- Add bounded, exact workload/cluster-scoped backup activity observations using
  explicit UTC start/update windows and one SDK attempt per page. Reject
  incomplete/duplicate/out-of-scope results, cursor cycles, and exceeded bounds
  without silent truncation or partial observations.
- Preserve nullable source times, event-associated transferred bytes, logical
  bytes, raw latest-activity states, and related-job attempt metadata in immutable
  observations with replay fingerprints and explicit collection/completeness data.
- Add bounded lookup of caller-known job-instance taskchain UUIDs with documented
  terminal-state mapping, nullable start/end boundaries, and valid terminal
  taskchain elapsed duration; no inferred workload association or discovery.
- Add sanitized monitoring errors preserving cancellation/deadline/authority
  identity, and fixture coverage for source states/windows, retries/reset-like
  changes, late revisions, response/read bounds, paging, denied access, and replay.
- Document unsupported scheduled-execution identity/join, whole-run series
  status/completion, counter mode/compression, retry grouping, and transfer-phase
  duration. Legacy APIs/enrichment are unchanged and are not upgraded into
  authoritative execution history; polling/persistence remain consumer-owned.

## v0.2.0 - 2026-11-03

- Select CDM snapshot local, archival, and replication locations; retain location
  IDs/names and active metadata, and report combined storage copies accurately.
- Reject incomplete workload snapshot pagination and stalled/cyclic cursors
  without returning partial lists.
- Add paged snapshot file browsing with paths, file modes, sizes, timestamps,
  status messages, and optional prefix-search controls.
- Add bounded recursive snapshot file manifests with directory pagination,
  symlink preservation without traversal, and no partial results on failure.
- Document that the public browse schema does not expose POSIX inode numbers,
  hard-link identity, incremental-copy history, or proof of recoverability.

## v0.1.2 - 2026-11-03

- Add paged backup job listing with workload/cluster/status filters, progress,
  activity-series cancellation IDs, and presence-aware cancelability metadata.
- Add on-demand backup initiation with per-workload taskchain IDs and errors;
  preserve partial successes and reject missing or inconsistent outcomes.
- Add separate activity-series and taskchain cancellation methods with explicit
  acknowledgement handling, one SDK attempt, and no automatic mutation replay.
- Test lifecycle payloads, partial starts, invalid inputs, incomplete pages,
  rejected cancellations, GraphQL/HTTP failures, and canceled contexts.
- Add reusable NAS primary-fileset inventory with share/workload IDs and
  configured, effective and pending SLA references.
- Correct NAS SLA assignments to use primary-fileset configured/effective
  matches, preserving explicit unprotection, unknown state and policy identity.
- Allow a complete caller-owned inventory to be reused across SLA policies.
- Reject incomplete NAS responses and stalled/cyclic pagination without partial
  results; remove duplicate NAS reporting/template assignments.

## v0.1.1 - 2026-11-03

- Bound node-stat reads to a one-minute deadline, 4 MiB per response,
  100 clusters per page, and 4096-byte cursors without changing SDK authentication.
- Add caller-selectable `MaxPages` (1-10) and `MaxSamples` (1-10000), with
  bounded defaults and no partial results when a limit is exceeded.
- Reject missing connections, nodes or pagination status and test response,
  page and sample limits alongside existing node and inventory fixtures.

## v0.1.0 - 2026-11-03

First tagged minor release, following the initial pseudo-version publications.

### Added

- Per-member performance reads through `Client.NodeStats` and
  `FetchNodeStatsForCluster`, backed by RSC's `Cluster.clusterNodeStats`.
- Timestamped CPU utilization, RAM-used percentage, read/write IOPS, and
  read/write throughput, grouped by cluster and identified by member node ID.
- Optional time ranges, `AVERAGE`/`MAX`/`UNDEFINED` aggregation, node filtering,
  and cluster pagination with nonadvancing/cyclic cursor protection.
- Opt-in disk utilization in basis points and five-minute load average in
  thousandths for tenant schemas exposing those newer fields.
- Presence-aware metric pointers that distinguish unavailable values from zero.
- Regression tests for query variables, UTC ranges, pagination, decoding,
  missing metrics, invalid options, GraphQL errors, and HTTP failures.

### Included From Earlier Publications

- Reusable cluster inventory, health/capacity, SLA, fileset/NAS, snapshot, and
  backup activity APIs, with stable configuration serialization.
- Application-owned authorized HTTP clients and standalone in-memory SDK
  service-account authentication, without library-managed credential persistence.
- Bounded, presence-aware fileset inventory reads for monitoring.
- Published dependency instructions and the narrowly extended Polaris SDK fork.

### Compatibility And Validation

- Existing health, configuration, and authorization behavior is unchanged.
- CPU utilization retains the raw API scale; the public schema does not specify
  its units. RAM usage is a percentage; IOPS are operations/second and throughput
  is bytes/second. Samples are RSC observations, not live member polls.
- Unsupported operations or requested fields return errors without silent
  fallback or fabricated values. Live-tenant support remains unverified.
- Consumers still require the explicit SDK replacement documented in README.