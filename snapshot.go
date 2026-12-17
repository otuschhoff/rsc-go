package rsc

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	activityMatchWindow        = 30 * time.Minute
	defaultDiscoveryWorkers    = 4
	defaultSnapshotConcurrency = 10
	// Heuristic thresholds separating seconds, milliseconds, and nanoseconds
	// for untyped numeric timestamps/durations returned by GraphQL.
	unixMillisThreshold     = 1e11
	durationMillisThreshold = 100000
)

type SnapshotRow struct {
	ID                string        `json:"id"`
	WorkloadID        string        `json:"workload_id,omitempty"`
	Date              time.Time     `json:"date"`
	Size              int64         `json:"size"`
	Duration          time.Duration `json:"duration"`
	Storage           string        `json:"storage"`
	Path              string        `json:"path"`
	TargetHost        string        `json:"target_host"`
	SVM               string        `json:"svm"`
	Volume            string        `json:"volume"`
	SLAName           string        `json:"sla_name"`
	ConfiguredSLAName string        `json:"configured_sla_name"`
	EffectiveSLAName  string        `json:"effective_sla_name"`
	ShareType         string        `json:"share_type"`
	Template          string        `json:"template"`
	Instance          string        `json:"instance"`
	Cluster           string        `json:"cluster"`
	IsArchived        bool          `json:"is_archived"`
	IsLocal           bool          `json:"is_local"`
	IsOnDemand        bool          `json:"is_on_demand"`
	CloudState        string        `json:"cloud_state"`
	IndexState        string        `json:"index_state"`
	ArchivalLocations []string      `json:"archival_locations"`
}

type SnapshotFilters struct {
	SearchTerm string
	SLA        string
	Volume     string
	SVM        string
	Since      string
	Till       string
	Types      []string
	TargetPath string
	Storage    string
	Cluster    string
	OnlyBroken bool
}

func FilterBrokenSnapshots(rows []SnapshotRow) []SnapshotRow {
	broken := make([]SnapshotRow, 0, len(rows))
	for _, row := range rows {
		if isUnknownSnapshotTarget(row.TargetHost) || isUnknownSnapshotTarget(row.Volume) {
			broken = append(broken, row)
		}
	}
	return broken
}

func isUnknownSnapshotTarget(value string) bool {
	value = strings.TrimSpace(value)
	return value == "" || value == "-" || strings.EqualFold(value, "unknown")
}

type SnapshotGQLArchivalLocation struct {
	Name         string `json:"name"`
	LocationID   string `json:"locationId"`
	Status       string `json:"status"`
	TieringState string `json:"tieringState"`
}

type SnapshotDataLocation struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	ClusterID string `json:"clusterUuid"`
	Type      string `json:"type"`
	IsActive  *bool  `json:"isActive"`
}

type SnapshotGQLNode struct {
	SnapshotType         string                        `json:"__typename"`
	ID                   string                        `json:"id"`
	Date                 any                           `json:"date"`
	Size                 *int64                        `json:"size"`
	SnapshotDiskSize     *int64                        `json:"snapshotDiskSize"`
	ExpirationDate       any                           `json:"expirationDate"`
	IsOnDemand           bool                          `json:"isOnDemand"`
	IndexState           string                        `json:"indexState"`
	CloudState           string                        `json:"cloudState"`
	IsArchived           bool                          `json:"isArchived"`
	IsReplica            bool                          `json:"isReplica"`
	IsLocal              bool                          `json:"isLocal"`
	TimeTaken            any                           `json:"timeTaken"`
	BackupDuration       any                           `json:"backupDuration"`
	ArchivalLocationInfo []SnapshotGQLArchivalLocation `json:"archivalLocationInfo"`
	LocalLocations       []SnapshotDataLocation        `json:"localLocations"`
	ArchivalLocations    []SnapshotDataLocation        `json:"archivalLocations"`
	ReplicationLocations []SnapshotDataLocation        `json:"replicationLocations"`
	SLADomain            struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	} `json:"slaDomain"`
}

type SnapshotGQLDescendant struct {
	ID                  string         `json:"id"`
	Name                string         `json:"name"`
	PhysicalPath        []FilesetPath  `json:"physicalPath"`
	ConfiguredSLADomain FilesetSLA     `json:"configuredSlaDomain"`
	EffectiveSLADomain  FilesetSLA     `json:"effectiveSlaDomain"`
	Cluster             FilesetCluster `json:"cluster"`
}

type SnapshotGQLTemplate struct {
	Name                string         `json:"name"`
	Includes            []string       `json:"includes"`
	ShareType           string         `json:"shareType"`
	OSType              string         `json:"osType"`
	Cluster             FilesetCluster `json:"cluster"`
	ConfiguredSLADomain FilesetSLA     `json:"configuredSlaDomain"`
	EffectiveSLADomain  FilesetSLA     `json:"effectiveSlaDomain"`
	Descendants         struct {
		Nodes    []SnapshotGQLDescendant `json:"nodes"`
		PageInfo struct {
			EndCursor   *string `json:"endCursor"`
			HasNextPage bool    `json:"hasNextPage"`
		} `json:"pageInfo"`
	} `json:"descendantConnection"`
}

type WorkloadSnapshotTarget struct {
	WorkloadID   string
	TemplateName string
	InstanceName string
	Includes     []string
	PhysicalPath []FilesetPath
	Configured   FilesetSLA
	Effective    FilesetSLA
	Cluster      string
	ShareType    string
	HostAddress  string
	ExportPoint  string
	IsNASShare   bool
}

func appendFilesetSnapshotTargets(dst []WorkloadSnapshotTarget, template SnapshotGQLTemplate) ([]WorkloadSnapshotTarget, error) {
	if template.Descendants.PageInfo.HasNextPage {
		return nil, fmt.Errorf("RSC fileset template %q has more than 100 descendants; pagination is required", template.Name)
	}
	shareType := template.ShareType
	if shareType == "" {
		shareType = template.OSType
	}
	for _, descendant := range template.Descendants.Nodes {
		if strings.TrimSpace(descendant.ID) == "" {
			continue
		}
		configured, effective := descendant.ConfiguredSLADomain, descendant.EffectiveSLADomain
		if configured.ID == "" {
			configured = template.ConfiguredSLADomain
		}
		if effective.ID == "" {
			effective = template.EffectiveSLADomain
		}
		cluster := descendant.Cluster.Name
		if cluster == "" {
			cluster = template.Cluster.Name
		}
		dst = append(dst, WorkloadSnapshotTarget{
			WorkloadID:   descendant.ID,
			TemplateName: template.Name,
			InstanceName: descendant.Name,
			Includes:     template.Includes,
			PhysicalPath: descendant.PhysicalPath,
			Configured:   configured,
			Effective:    effective,
			Cluster:      cluster,
			ShareType:    shareType,
		})
	}
	return dst, nil
}

func appendFilesetSnapshotTargetPage(dst []WorkloadSnapshotTarget, templates []SnapshotGQLTemplate) ([]WorkloadSnapshotTarget, error) {
	for _, template := range templates {
		var err error
		dst, err = appendFilesetSnapshotTargets(dst, template)
		if err != nil {
			return nil, err
		}
	}
	return dst, nil
}

func fetchFilesetSnapshotTargetsForRoot(ctx context.Context, client *http.Client, endpoint, root string) ([]WorkloadSnapshotTarget, error) {
	const queryTemplate = `query OpsctlFilesetSnapshots($after: String) { filesetTemplates(hostRoot: %s, first: 100, after: $after) { nodes { name includes shareType osType cluster { name } configuredSlaDomain { id name } effectiveSlaDomain { id name } descendantConnection(first: 100) { nodes { id name physicalPath { name } configuredSlaDomain { id name } effectiveSlaDomain { id name } cluster { name } } pageInfo { hasNextPage } } } pageInfo { endCursor hasNextPage } } }`
	query := fmt.Sprintf(queryTemplate, root)
	var targets []WorkloadSnapshotTarget
	var after *string
	seenCursors := make(map[string]bool)
	for pages := 0; ; pages++ {
		if pages >= maxBoundedPages {
			return nil, errors.New("RSC fileset snapshot pagination exceeded page limit")
		}
		var response struct {
			Data struct {
				Filesets struct {
					Nodes    []SnapshotGQLTemplate `json:"nodes"`
					PageInfo struct {
						EndCursor   *string `json:"endCursor"`
						HasNextPage bool    `json:"hasNextPage"`
					} `json:"pageInfo"`
				} `json:"filesetTemplates"`
			} `json:"data"`
		}
		if _, _, err := request(ctx, client, endpoint, query, map[string]any{"after": after}, &response, slaRetryAttempts); err != nil {
			if IsNotFoundError(err) {
				logEvent(ctx, slog.LevelDebug, "rsc snapshot fileset source type not found", slog.String("host_root", root), slog.Any("error", err))
				return targets, nil
			}
			return nil, err
		}
		var err error
		targets, err = appendFilesetSnapshotTargetPage(targets, response.Data.Filesets.Nodes)
		if err != nil {
			return nil, err
		}
		pageInfo := response.Data.Filesets.PageInfo
		next, more, err := advanceCursor(seenCursors, pageInfo.HasNextPage, pageInfo.EndCursor, "fileset snapshot")
		if err != nil {
			return nil, err
		}
		if !more {
			return targets, nil
		}
		after = next
	}
}

func FetchSnapshots(ctx context.Context, client *http.Client, endpoint string, concurrency int) ([]SnapshotRow, error) {
	discoveryRoots := []string{FilesetHostRootWindows, FilesetHostRootLinux, FilesetHostRootNAS, "NAS_SHARES"}
	targets, err := runBoundedWorkers(ctx, discoveryRoots, min(clampConcurrency(concurrency, defaultDiscoveryWorkers), len(discoveryRoots)), func(ctx context.Context, root string) ([]WorkloadSnapshotTarget, error) {
		if root != "NAS_SHARES" {
			return fetchFilesetSnapshotTargetsForRoot(ctx, client, endpoint, root)
		}
		nasTargets, nasErr := FetchNASSharesTargets(ctx, client, endpoint)
		if nasErr != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			logEvent(ctx, slog.LevelDebug, "rsc snapshot NAS shares target fetch unavailable", slog.Any("error", nasErr))
			return nil, nil
		}
		return nasTargets, nil
	})
	if err != nil {
		return nil, err
	}

	logEvent(ctx, slog.LevelDebug, "rsc snapshot querying workload snapshots", slog.Int("workloads", len(targets)), slog.Int("concurrency", concurrency))
	return QueryWorkloadSnapshotsParallel(ctx, client, endpoint, targets, concurrency)
}

func FetchNASSharesTargets(ctx context.Context, client *http.Client, endpoint string) ([]WorkloadSnapshotTarget, error) {
	const query = `query OpsctlNASSharesSnapshots($after: String) { nasShares(first: 100, after: $after) { nodes { id name exportPoint hostAddress shareType primaryFileset { id name } cluster { name } configuredSlaDomain { id name } effectiveSlaDomain { id name } } pageInfo { endCursor hasNextPage } } }`
	var targets []WorkloadSnapshotTarget
	var after *string
	seenCursors := make(map[string]bool)
	for pages := 0; ; pages++ {
		if pages >= maxBoundedPages {
			return nil, errors.New("RSC NAS share snapshot pagination exceeded page limit")
		}
		var response struct {
			Data struct {
				Shares struct {
					Nodes []struct {
						ID             string `json:"id"`
						Name           string `json:"name"`
						ExportPoint    string `json:"exportPoint"`
						HostAddress    string `json:"hostAddress"`
						ShareType      string `json:"shareType"`
						PrimaryFileset struct {
							ID   string `json:"id"`
							Name string `json:"name"`
						} `json:"primaryFileset"`
						Cluster struct {
							Name string `json:"name"`
						} `json:"cluster"`
						ConfiguredSLA FilesetSLA `json:"configuredSlaDomain"`
						EffectiveSLA  FilesetSLA `json:"effectiveSlaDomain"`
					} `json:"nodes"`
					PageInfo struct {
						EndCursor   *string `json:"endCursor"`
						HasNextPage bool    `json:"hasNextPage"`
					} `json:"pageInfo"`
				} `json:"nasShares"`
			} `json:"data"`
		}
		if _, _, err := request(ctx, client, endpoint, query, map[string]any{"after": after}, &response, slaRetryAttempts); err != nil {
			return nil, err
		}
		for _, share := range response.Data.Shares.Nodes {
			if strings.TrimSpace(share.PrimaryFileset.ID) == "" {
				continue
			}
			targets = append(targets, WorkloadSnapshotTarget{
				WorkloadID:   share.PrimaryFileset.ID,
				TemplateName: share.PrimaryFileset.Name,
				InstanceName: share.Name,
				HostAddress:  share.HostAddress,
				ExportPoint:  share.ExportPoint,
				ShareType:    share.ShareType,
				Cluster:      share.Cluster.Name,
				Configured:   share.ConfiguredSLA,
				Effective:    share.EffectiveSLA,
				IsNASShare:   true,
			})
		}
		pageInfo := response.Data.Shares.PageInfo
		next, more, err := advanceCursor(seenCursors, pageInfo.HasNextPage, pageInfo.EndCursor, "NAS share snapshot")
		if err != nil {
			return nil, err
		}
		if !more {
			break
		}
		after = next
	}
	return targets, nil
}

func buildWorkloadSnapshotRow(ctx context.Context, t WorkloadSnapshotTarget, targetHost, targetPath string, snapNode SnapshotGQLNode) SnapshotRow {
	snapDate, dateErr := ParseSnapshotDate(snapNode.Date)
	if dateErr != nil {
		logEvent(ctx, slog.LevelWarn, "rsc snapshot ignoring malformed date", slog.String("snapshot_id", snapNode.ID), slog.Any("error", dateErr))
	}
	snapDuration := ParseDuration(snapNode.BackupDuration)
	if snapDuration == 0 {
		snapDuration = ParseDuration(snapNode.TimeTaken)
	}
	slaName := snapNode.SLADomain.Name
	if slaName == "" {
		slaName = t.Effective.Name
	}
	if slaName == "" {
		slaName = t.Configured.Name
	}
	var archLocs []string
	for _, loc := range snapNode.ArchivalLocationInfo {
		if loc.Name != "" {
			archLocs = append(archLocs, loc.Name)
		}
	}
	return SnapshotRow{
		ID:                strings.TrimSpace(snapNode.ID),
		WorkloadID:        strings.TrimSpace(t.WorkloadID),
		Date:              snapDate,
		Size:              GetSnapshotSize(snapNode),
		Duration:          snapDuration,
		Storage:           DetermineSnapshotStorage(snapNode),
		Path:              targetPath,
		TargetHost:        targetHost,
		SLAName:           strings.TrimSpace(slaName),
		ConfiguredSLAName: strings.TrimSpace(t.Configured.Name),
		EffectiveSLAName:  strings.TrimSpace(t.Effective.Name),
		ShareType:         strings.TrimSpace(t.ShareType),
		Template:          strings.TrimSpace(t.TemplateName),
		Instance:          strings.TrimSpace(t.InstanceName),
		Cluster:           strings.TrimSpace(t.Cluster),
		IsArchived:        snapNode.IsArchived,
		IsLocal:           snapNode.IsLocal,
		IsOnDemand:        snapNode.IsOnDemand,
		CloudState:        strings.TrimSpace(snapNode.CloudState),
		IndexState:        strings.TrimSpace(snapNode.IndexState),
		ArchivalLocations: archLocs,
	}
}

func buildWorkloadSnapshotRows(ctx context.Context, t WorkloadSnapshotTarget, snapshotNodes []SnapshotGQLNode) []SnapshotRow {
	var targetHost, targetPath string
	if t.IsNASShare {
		targetPath = strings.TrimSpace(t.ExportPoint)
		if targetPath == "" {
			targetPath = strings.TrimSpace(t.InstanceName)
		}
		targetHost = strings.TrimSpace(t.HostAddress)
	} else {
		_, targetHost, targetPath = SplitFilesetPhysicalPath(t.PhysicalPath, t.Includes)
	}
	rows := make([]SnapshotRow, 0, len(snapshotNodes))
	for _, snapNode := range snapshotNodes {
		rows = append(rows, buildWorkloadSnapshotRow(ctx, t, targetHost, targetPath, snapNode))
	}
	return rows
}

func clampConcurrency(value, fallback int) int {
	if value <= 0 {
		value = fallback
	}
	if value > maxWorkerConcurrency {
		return maxWorkerConcurrency
	}
	return value
}

func flattenWorkerResults[Out any](perItem [][]Out) []Out {
	total := 0
	for _, chunk := range perItem {
		total += len(chunk)
	}
	if total == 0 {
		return nil
	}
	results := make([]Out, 0, total)
	for _, chunk := range perItem {
		results = append(results, chunk...)
	}
	return results
}

func runBoundedWorkers[In, Out any](ctx context.Context, items []In, workers int, fn func(context.Context, In) ([]Out, error)) ([]Out, error) {
	if ctx == nil {
		return nil, errors.New("RSC worker pool requires context")
	}
	if len(items) == 0 {
		return nil, ctx.Err()
	}
	workers = min(workers, len(items))
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	jobs := make(chan int)
	perItem := make([][]Out, len(items))
	var wg sync.WaitGroup
	var errOnce sync.Once
	var firstErr error

	worker := func() {
		for idx := range jobs {
			out, err := fn(ctx, items[idx])
			if err != nil {
				errOnce.Do(func() {
					firstErr = err
					cancel()
				})
				continue
			}
			perItem[idx] = out
		}
	}
	for range workers {
		wg.Go(worker)
	}

dispatch:
	for idx := range items {
		select {
		case jobs <- idx:
		case <-ctx.Done():
			break dispatch
		}
	}
	close(jobs)
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return flattenWorkerResults(perItem), nil
}

type workloadTargetGroup struct {
	workloadID string
	targets    []WorkloadSnapshotTarget
}

func groupWorkloadTargets(targets []WorkloadSnapshotTarget) []workloadTargetGroup {
	groups := make([]workloadTargetGroup, 0, len(targets))
	index := make(map[string]int, len(targets))
	for _, target := range targets {
		workloadID := strings.TrimSpace(target.WorkloadID)
		if pos, ok := index[workloadID]; ok {
			groups[pos].targets = append(groups[pos].targets, target)
			continue
		}
		index[workloadID] = len(groups)
		groups = append(groups, workloadTargetGroup{
			workloadID: workloadID,
			targets:    []WorkloadSnapshotTarget{target},
		})
	}
	return groups
}

func QueryWorkloadSnapshotsParallel(ctx context.Context, client *http.Client, endpoint string, targets []WorkloadSnapshotTarget, concurrency int) ([]SnapshotRow, error) {
	groups := groupWorkloadTargets(targets)
	return runBoundedWorkers(ctx, groups, clampConcurrency(concurrency, defaultSnapshotConcurrency), func(ctx context.Context, group workloadTargetGroup) ([]SnapshotRow, error) {
		snapshotNodes, err := FetchSnapshotsForWorkload(ctx, client, endpoint, group.workloadID)
		if err != nil {
			return nil, err
		}
		rows := make([]SnapshotRow, 0, len(snapshotNodes)*len(group.targets))
		for _, target := range group.targets {
			rows = append(rows, buildWorkloadSnapshotRows(ctx, target, snapshotNodes)...)
		}
		return rows, nil
	})
}

type ActivitySeriesGQLNode struct {
	ID                 any       `json:"id"`
	ActivitySeriesID   string    `json:"activitySeriesId"`
	ObjectID           string    `json:"objectId"`
	ObjectName         string    `json:"objectName"`
	ObjectType         string    `json:"objectType"`
	StartTime          time.Time `json:"startTime"`
	LastUpdated        time.Time `json:"lastUpdated"`
	LastActivityType   string    `json:"lastActivityType"`
	LastActivityStatus string    `json:"lastActivityStatus"`
	DataTransferred    int64     `json:"dataTransferred"`
	LogicalSize        int64     `json:"logicalSize"`
	WorkloadID         string    `json:"-"`
}

func collectSnapshotSearchTerms(filters SnapshotFilters) []string {
	var searchTerms []string
	add := func(term string) {
		if term != "" && !slices.Contains(searchTerms, term) {
			searchTerms = append(searchTerms, term)
		}
	}
	add(filters.SearchTerm)
	add(filters.Volume)
	if filters.TargetPath != "" {
		add(path.Base(filters.TargetPath))
	}
	return searchTerms
}

func appendUniqueActivities(dst []ActivitySeriesGQLNode, seen map[string]struct{}, items []ActivitySeriesGQLNode) []ActivitySeriesGQLNode {
	for _, act := range items {
		actID := fmt.Sprintf("%v", act.ID)
		if actID == "" {
			actID = act.ActivitySeriesID
		}
		if _, exists := seen[actID]; !exists {
			seen[actID] = struct{}{}
			dst = append(dst, act)
		}
	}
	return dst
}

type indexedActivity struct {
	activity        ActivitySeriesGQLNode
	objectIDLower   string
	objectNameLower string
}

func indexBackupActivities(activities []ActivitySeriesGQLNode) []indexedActivity {
	indexed := make([]indexedActivity, 0, len(activities))
	for _, act := range activities {
		if act.StartTime.IsZero() {
			continue
		}
		indexed = append(indexed, indexedActivity{
			activity:        act,
			objectIDLower:   strings.ToLower(act.ObjectID),
			objectNameLower: strings.ToLower(act.ObjectName),
		})
	}
	slices.SortFunc(indexed, func(a, b indexedActivity) int {
		return a.activity.StartTime.Compare(b.activity.StartTime)
	})
	return indexed
}

func indexedActivityMatchesRow(entry *indexedActivity, workloadID string, idNeedles [2]string, nameNeedles [4]string) bool {
	if workloadID != "" && entry.activity.WorkloadID == workloadID {
		return true
	}
	for _, needle := range idNeedles {
		if needle != "" && strings.Contains(entry.objectIDLower, needle) {
			return true
		}
	}
	for _, needle := range nameNeedles {
		if needle != "" && strings.Contains(entry.objectNameLower, needle) {
			return true
		}
	}
	return false
}

func applyBestActivityToSnapshot(row *SnapshotRow, indexed []indexedActivity) {
	if row.Date.IsZero() || len(indexed) == 0 {
		return
	}
	windowStart := row.Date.Add(-activityMatchWindow)
	windowEnd := row.Date.Add(activityMatchWindow)
	startIdx, _ := slices.BinarySearchFunc(indexed, windowStart, func(entry indexedActivity, target time.Time) int {
		return entry.activity.StartTime.Compare(target)
	})
	idNeedles := [2]string{strings.ToLower(row.WorkloadID), strings.ToLower(row.ID)}
	nameNeedles := [4]string{strings.ToLower(row.Volume), strings.ToLower(row.Path), strings.ToLower(row.Instance), strings.ToLower(row.Template)}

	var bestAct *ActivitySeriesGQLNode
	var bestDiff time.Duration = math.MaxInt64
	for j := startIdx; j < len(indexed); j++ {
		entry := &indexed[j]
		if entry.activity.StartTime.After(windowEnd) {
			break
		}
		if !indexedActivityMatchesRow(entry, row.WorkloadID, idNeedles, nameNeedles) {
			continue
		}
		diff := entry.activity.StartTime.Sub(row.Date)
		if diff < 0 {
			diff = -diff
		}
		if diff < bestDiff {
			bestDiff = diff
			bestAct = &entry.activity
		}
	}
	if bestAct == nil {
		return
	}
	if bestAct.LastUpdated.After(bestAct.StartTime) {
		row.Duration = bestAct.LastUpdated.Sub(bestAct.StartTime)
	}
	if bestAct.LogicalSize > 0 {
		row.Size = bestAct.LogicalSize
	} else if bestAct.DataTransferred > 0 {
		row.Size = bestAct.DataTransferred
	}
}

func EnrichSnapshotsWithBackupActivities(ctx context.Context, client *http.Client, endpoint string, rows []SnapshotRow, filters SnapshotFilters, maxResults, concurrency int) ([]SnapshotRow, error) {
	if len(rows) == 0 {
		return rows, nil
	}

	searchTerms := collectSnapshotSearchTerms(filters)
	var allActivities []ActivitySeriesGQLNode
	seenIDs := make(map[string]struct{})

	if len(searchTerms) == 0 {
		workloadIDs := UniqueSnapshotWorkloadIDs(rows)
		switch {
		case len(workloadIDs) == 0:
			searchTerms = append(searchTerms, "")
		default:
			activities, err := FetchBackupActivitiesForWorkloads(ctx, client, endpoint, workloadIDs, maxResults, concurrency)
			if err != nil {
				return nil, err
			}
			allActivities = append(allActivities, activities...)
		}
	}

	for _, term := range searchTerms {
		activities, err := FetchBackupActivitySeries(ctx, client, endpoint, term, "", maxResults)
		if err != nil {
			return nil, fmt.Errorf("query backup activities for %q: %w", term, err)
		}
		allActivities = appendUniqueActivities(allActivities, seenIDs, activities)
	}

	logEvent(ctx, slog.LevelDebug, "rsc snapshot collected backup activity series", slog.Int("count", len(allActivities)))

	indexed := indexBackupActivities(allActivities)
	for i := range rows {
		applyBestActivityToSnapshot(&rows[i], indexed)
	}

	return rows, nil
}

func UniqueSnapshotWorkloadIDs(rows []SnapshotRow) []string {
	seen := make(map[string]struct{})
	var workloadIDs []string
	for _, row := range rows {
		workloadID := strings.TrimSpace(row.WorkloadID)
		if workloadID == "" {
			continue
		}
		if _, ok := seen[workloadID]; ok {
			continue
		}
		seen[workloadID] = struct{}{}
		workloadIDs = append(workloadIDs, workloadID)
	}
	return workloadIDs
}

func FetchBackupActivitiesForWorkloads(ctx context.Context, client *http.Client, endpoint string, workloadIDs []string, maxResults, concurrency int) ([]ActivitySeriesGQLNode, error) {
	return runBoundedWorkers(ctx, workloadIDs, clampConcurrency(concurrency, 1), func(ctx context.Context, workloadID string) ([]ActivitySeriesGQLNode, error) {
		workloadActivities, err := FetchBackupActivitySeries(ctx, client, endpoint, "", workloadID, maxResults)
		if err != nil {
			return nil, fmt.Errorf("query backup activities for workload %q: %w", workloadID, err)
		}
		for i := range workloadActivities {
			workloadActivities[i].WorkloadID = workloadID
		}
		return workloadActivities, nil
	})
}

func FetchBackupActivitySeries(ctx context.Context, client *http.Client, endpoint, searchTerm, workloadID string, maxResults int) ([]ActivitySeriesGQLNode, error) {
	const query = `query OpsctlBackupActivities($after: String, $filters: ActivitySeriesFilter) { activitySeriesConnection(first: 100, after: $after, filters: $filters) { nodes { id activitySeriesId objectId objectName objectType startTime lastUpdated lastActivityType lastActivityStatus dataTransferred logicalSize } pageInfo { endCursor hasNextPage } } }`

	filters := map[string]any{"lastActivityType": []string{"BACKUP"}}
	if term := strings.TrimSpace(searchTerm); term != "" {
		filters["searchTerm"] = term
	}
	if id := strings.TrimSpace(workloadID); id != "" {
		filters["objectFid"] = []string{id}
	}

	var activities []ActivitySeriesGQLNode
	var after *string
	seenCursors := make(map[string]bool)
	for pages := 0; ; pages++ {
		if pages >= maxBoundedPages {
			return nil, errors.New("RSC backup activity pagination exceeded page limit")
		}
		var response struct {
			Data struct {
				Activities struct {
					Nodes    []ActivitySeriesGQLNode `json:"nodes"`
					PageInfo struct {
						EndCursor   *string `json:"endCursor"`
						HasNextPage bool    `json:"hasNextPage"`
					} `json:"pageInfo"`
				} `json:"activitySeriesConnection"`
			} `json:"data"`
		}
		if _, _, err := request(ctx, client, endpoint, query, map[string]any{"after": after, "filters": filters}, &response, slaRetryAttempts); err != nil {
			return nil, err
		}
		activities = append(activities, response.Data.Activities.Nodes...)
		pageInfo := response.Data.Activities.PageInfo
		if maxResults > 0 && len(activities) >= maxResults {
			break
		}
		next, more, err := advanceCursor(seenCursors, pageInfo.HasNextPage, pageInfo.EndCursor, "backup activity")
		if err != nil {
			return nil, err
		}
		if !more {
			break
		}
		after = next
	}
	return activities, nil
}

func containsLowerAny(haystack string, needles ...string) bool {
	for _, needle := range needles {
		if needle != "" && strings.Contains(haystack, strings.ToLower(needle)) {
			return true
		}
	}
	return false
}

func MatchActivityToSnapshot(snap SnapshotRow, act ActivitySeriesGQLNode) bool {
	if snap.Date.IsZero() || act.StartTime.IsZero() {
		return false
	}
	diff := act.StartTime.Sub(snap.Date)
	if diff < 0 {
		diff = -diff
	}
	if diff > activityMatchWindow {
		return false
	}
	if snap.WorkloadID != "" && act.WorkloadID == snap.WorkloadID {
		return true
	}
	if containsLowerAny(strings.ToLower(act.ObjectID), snap.WorkloadID, snap.ID) {
		return true
	}
	return containsLowerAny(strings.ToLower(act.ObjectName), snap.Volume, snap.Path, snap.Instance, snap.Template)
}

func normalizeWorkloadSnapshotNode(node SnapshotGQLNode) SnapshotGQLNode {
	node.IsLocal = node.IsLocal || len(node.LocalLocations) > 0
	node.IsArchived = node.IsArchived || len(node.ArchivalLocations) > 0
	node.IsReplica = node.IsReplica || len(node.ReplicationLocations) > 0
	if len(node.ArchivalLocationInfo) == 0 {
		for _, location := range node.ArchivalLocations {
			node.ArchivalLocationInfo = append(node.ArchivalLocationInfo, SnapshotGQLArchivalLocation{
				Name: location.Name, LocationID: location.ID,
			})
		}
	}
	return node
}

func FetchSnapshotsForWorkload(ctx context.Context, client *http.Client, endpoint, workloadID string) ([]SnapshotGQLNode, error) {
	const query = `query OpsctlSnapshotsForWorkload($workloadID: String!, $after: String) { snapshotOfASnappableConnection(first: 100, after: $after, workloadId: $workloadID) { nodes { __typename id date expirationDate isOnDemand: isOnDemandSnapshot ... on CdmSnapshot { cloudState slaDomain { id name } localLocations { id name clusterUuid type isActive } archivalLocations { id name clusterUuid type isActive } replicationLocations { id name clusterUuid type isActive } } } pageInfo { endCursor hasNextPage } } }`
	snapshots := make([]SnapshotGQLNode, 0)
	var after *string
	seen := make(map[string]bool)
	for pages := 0; ; pages++ {
		if pages >= maxBoundedPages {
			return nil, errors.New("RSC workload snapshot pagination exceeded page limit")
		}
		var response struct {
			Data struct {
				Snapshots *struct {
					Nodes    []SnapshotGQLNode `json:"nodes"`
					PageInfo *struct {
						EndCursor   *string `json:"endCursor"`
						HasNextPage *bool   `json:"hasNextPage"`
					} `json:"pageInfo"`
				} `json:"snapshotOfASnappableConnection"`
			} `json:"data"`
		}
		if _, _, err := request(ctx, client, endpoint, query, map[string]any{"workloadID": workloadID, "after": after}, &response, slaRetryAttempts); err != nil {
			return nil, err
		}
		if response.Data.Snapshots == nil || response.Data.Snapshots.Nodes == nil || response.Data.Snapshots.PageInfo == nil || response.Data.Snapshots.PageInfo.HasNextPage == nil {
			return nil, errors.New("RSC workload snapshot response is incomplete")
		}
		for _, node := range response.Data.Snapshots.Nodes {
			snapshots = append(snapshots, normalizeWorkloadSnapshotNode(node))
		}
		pageInfo := response.Data.Snapshots.PageInfo
		next, more, err := advanceCursor(seen, *pageInfo.HasNextPage, pageInfo.EndCursor, "workload snapshot")
		if err != nil {
			return nil, err
		}
		if !more {
			break
		}
		after = next
	}
	return snapshots, nil
}

func GetSnapshotSize(node SnapshotGQLNode) int64 {
	if node.Size != nil && *node.Size > 0 {
		return *node.Size
	}
	if node.SnapshotDiskSize != nil && *node.SnapshotDiskSize > 0 {
		return *node.SnapshotDiskSize
	}
	if node.Size != nil {
		return *node.Size
	}
	if node.SnapshotDiskSize != nil {
		return *node.SnapshotDiskSize
	}
	return 0
}

func snapshotArchivalMigrating(infos []SnapshotGQLArchivalLocation) bool {
	for _, loc := range infos {
		for _, raw := range [2]string{loc.Status, loc.TieringState} {
			s := strings.ToLower(strings.TrimSpace(raw))
			if strings.Contains(s, "migrat") || strings.Contains(s, "tier") || strings.Contains(s, "progress") {
				return true
			}
		}
	}
	return false
}

func DetermineSnapshotStorage(node SnapshotGQLNode) string {
	cloudState := strings.ToUpper(strings.TrimSpace(node.CloudState))
	if cloudState == "MIGRATING" || cloudState == "TIERING" || cloudState == "TIER_IN_PROGRESS" || snapshotArchivalMigrating(node.ArchivalLocationInfo) {
		return "migrating"
	}

	isArchived := node.IsArchived || cloudState == "ARCHIVED" || cloudState == "TIERED" || len(node.ArchivalLocationInfo) > 0 || len(node.ArchivalLocations) > 0
	isLocal := node.IsLocal || len(node.LocalLocations) > 0

	var locations []string
	if isLocal {
		locations = append(locations, "rubrik")
	}
	if isArchived {
		locations = append(locations, "archiv")
	}
	if node.IsReplica || len(node.ReplicationLocations) > 0 {
		locations = append(locations, "replica")
	}
	if len(locations) > 0 {
		return strings.Join(locations, ", ")
	}
	if node.SnapshotType != "" || node.LocalLocations != nil || node.ArchivalLocations != nil || node.ReplicationLocations != nil {
		return "unknown"
	}
	return "rubrik"
}

func unixTimestamp(sec int64) time.Time {
	if sec > unixMillisThreshold {
		return time.UnixMilli(sec)
	}
	return time.Unix(sec, 0)
}

func ParseSnapshotDate(val any) (time.Time, error) {
	if val == nil {
		return time.Time{}, nil
	}
	switch v := val.(type) {
	case time.Time:
		return v, nil
	case string:
		return parseSnapshotDateString(v)
	case float64:
		return unixTimestamp(int64(v)), nil
	case int64:
		return unixTimestamp(v), nil
	case int:
		return unixTimestamp(int64(v)), nil
	default:
		return time.Time{}, nil
	}
}

func parseSnapshotDateString(v string) (time.Time, error) {
	v = strings.TrimSpace(v)
	if v == "" || v == "-" {
		return time.Time{}, nil
	}
	layouts := [...]string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02T15:04:05.999999999Z07:00",
		"2006-01-02T15:04:05.999999999",
		"2006-01-02T15:04:05",
		"2006-01-02 15:04:05",
		"2006-01-02 15:04",
		"2006-01-02",
	}
	for _, layout := range layouts {
		if t, err := time.Parse(layout, v); err == nil {
			return t, nil
		}
	}
	if sec, err := strconv.ParseInt(v, 10, 64); err == nil {
		return unixTimestamp(sec), nil
	}
	return time.Time{}, fmt.Errorf("unrecognized date format: %q", v)
}

func durationFromNumber[T ~int64 | ~float64](v T) time.Duration {
	if v > unixMillisThreshold {
		return time.Duration(v)
	}
	if v > durationMillisThreshold {
		return time.Duration(v * T(time.Millisecond))
	}
	return time.Duration(v * T(time.Second))
}

func ParseDuration(val any) time.Duration {
	switch v := val.(type) {
	case time.Duration:
		return v
	case float64:
		return durationFromNumber(v)
	case int64:
		return durationFromNumber(v)
	case int:
		return durationFromNumber(int64(v))
	case string:
		v = strings.TrimSpace(v)
		if v == "" || v == "-" {
			return 0
		}
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
		if sec, err := strconv.ParseFloat(v, 64); err == nil {
			return durationFromNumber(sec)
		}
	}
	return 0
}

var timeframeRegex = regexp.MustCompile(`^([+-]?\d+)\s*([a-zA-Z]+)?(?:\s+ago)?$`)

func ParseTimeframe(val string, now time.Time, isEnd bool) (time.Time, error) {
	val = strings.TrimSpace(val)
	if val == "" {
		return time.Time{}, nil
	}

	lower := strings.ToLower(val)
	if lower == "today" {
		return dayBound(now, isEnd), nil
	}
	if lower == "yesterday" {
		return dayBound(now.AddDate(0, 0, -1), isEnd), nil
	}

	if parsed, ok := parseRelativeTimeframe(lower, now); ok {
		return parsed, nil
	}

	cleanDur := strings.TrimSuffix(strings.TrimPrefix(lower, "-"), " ago")
	if dur, err := time.ParseDuration(cleanDur); err == nil {
		return now.Add(-dur), nil
	}

	dateOnlyLayouts := [...]string{
		"2006-01-02",
		"2006/01/02",
		"01/02/2006",
		"02-Jan-2006",
		"2006.01.02",
	}
	for _, layout := range dateOnlyLayouts {
		if t, err := time.Parse(layout, val); err == nil {
			return dayBound(t.UTC(), isEnd), nil
		}
	}

	dateTimeLayouts := [...]string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02T15:04:05.999999999Z07:00",
		"2006-01-02T15:04:05.999999999",
		"2006-01-02T15:04:05",
		"2006-01-02 15:04:05",
		"2006-01-02 15:04",
		"2006/01/02 15:04:05",
		"2006/01/02 15:04",
	}
	for _, layout := range dateTimeLayouts {
		if t, err := time.Parse(layout, val); err == nil {
			return t, nil
		}
	}

	return time.Time{}, fmt.Errorf("unable to parse timeframe %q (accepted formats: 7d, 24h, 2w, 30d, 2026-08-01, 2026-08-01 15:04:05)", val)
}

func dayBound(t time.Time, isEnd bool) time.Time {
	if isEnd {
		return time.Date(t.Year(), t.Month(), t.Day(), 23, 59, 59, 999999999, t.Location())
	}
	return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, t.Location())
}

func parseRelativeTimeframe(lower string, now time.Time) (time.Time, bool) {
	match := timeframeRegex.FindStringSubmatch(lower)
	if len(match) != 3 {
		return time.Time{}, false
	}
	n, err := strconv.Atoi(match[1])
	if err != nil {
		return time.Time{}, false
	}
	if n < 0 {
		n = -n
	}
	switch match[2] {
	case "d", "day", "days":
		return now.AddDate(0, 0, -n), true
	case "w", "week", "weeks":
		return now.AddDate(0, 0, -n*daysPerWeek), true
	case "mo", "month", "months":
		return now.AddDate(0, -n, 0), true
	case "y", "yr", "year", "years":
		return now.AddDate(-n, 0, 0), true
	case "h", "hr", "hour", "hours":
		return now.Add(-time.Duration(n) * time.Hour), true
	case "m", "min", "mins", "minute", "minutes":
		return now.Add(-time.Duration(n) * time.Minute), true
	case "s", "sec", "secs", "second", "seconds":
		return now.Add(-time.Duration(n) * time.Second), true
	default:
		return time.Time{}, false
	}
}

func EnrichSnapshotsNASSources(rows []SnapshotRow, sources []NASSource) []SnapshotRow {
	if len(rows) == 0 || len(sources) == 0 {
		return rows
	}
	index := make(map[string]NASSourceMatch, len(sources))
	for _, source := range sources {
		AddNASSource(index, source)
	}
	for i := range rows {
		if rows[i].TargetHost != "" && rows[i].Path != "" {
			continue
		}
		source, ok := LookupNASSource(index, NASSourceKeys(rows[i].Instance, rows[i].Template, rows[i].Path))
		if !ok {
			continue
		}
		if rows[i].TargetHost == "" {
			rows[i].TargetHost = source.HostAddress
		}
		if rows[i].ShareType == "" {
			rows[i].ShareType = source.ShareType
		}
		if rows[i].Path == "" {
			rows[i].Path = source.ExportPoint
		}
	}
	return rows
}

func MatchesSnapshotSearchTerm(row SnapshotRow, term string) bool {
	term = strings.TrimSpace(term)
	if term == "" || term == "*" || term == "%" {
		return true
	}
	return matchesSnapshotSearchPattern(row, normalizeWildcardFilter(term))
}

func matchesSnapshotSearchPattern(row SnapshotRow, pattern string) bool {
	fields := [...]string{
		row.Path,
		row.Volume,
		row.SVM,
		row.TargetHost,
		row.Template,
		row.Instance,
		row.SLAName,
		row.ConfiguredSLAName,
		row.EffectiveSLAName,
		row.ID,
		row.Storage,
		row.ShareType,
	}
	for _, field := range fields {
		if strings.TrimSpace(field) != "" && globMatch(pattern, field) {
			return true
		}
	}
	if row.Path == "" {
		return false
	}
	if globMatch(pattern, path.Base(row.Path)) {
		return true
	}
	for segment := range strings.SplitSeq(row.Path, "/") {
		if segment != "" && globMatch(pattern, segment) {
			return true
		}
	}
	return false
}

type compiledSnapshotFilters struct {
	searchPattern     string
	slaPattern        string
	volumePattern     string
	volumePathPattern string
	svmPattern        string
	typePatterns      []string
	pathPattern       string
	storagePattern    string
	clusterFilter     string
	since             time.Time
	till              time.Time
	onlyBroken        bool
}

func (f *compiledSnapshotFilters) matchesFields(row SnapshotRow) bool {
	if f.onlyBroken && !isUnknownSnapshotTarget(row.TargetHost) && !isUnknownSnapshotTarget(row.Volume) {
		return false
	}
	if f.searchPattern != "" && !matchesSnapshotSearchPattern(row, f.searchPattern) {
		return false
	}
	if f.slaPattern != "" && !globMatch(f.slaPattern, row.SLAName) &&
		!globMatch(f.slaPattern, row.EffectiveSLAName) &&
		!globMatch(f.slaPattern, row.ConfiguredSLAName) &&
		!globMatch(f.slaPattern, row.ID) {
		return false
	}
	if f.volumePattern != "" && !globMatch(f.volumePattern, row.Volume) &&
		!globMatch(f.volumePattern, path.Base(row.Path)) &&
		!globMatch(f.volumePathPattern, row.Path) {
		return false
	}
	if f.svmPattern != "" && !globMatch(f.svmPattern, row.SVM) {
		return false
	}
	return matchesAnyGlob(f.typePatterns, row.ShareType)
}

func (f *compiledSnapshotFilters) matches(row SnapshotRow) bool {
	if !f.matchesFields(row) {
		return false
	}
	if f.pathPattern != "" && !globMatch(f.pathPattern, row.Path) {
		return false
	}
	if f.storagePattern != "" && !globMatch(f.storagePattern, row.Storage) {
		return false
	}
	if f.clusterFilter != "" && !strings.EqualFold(strings.TrimSpace(row.Cluster), f.clusterFilter) {
		return false
	}
	if !f.since.IsZero() && row.Date.Before(f.since) {
		return false
	}
	return f.till.IsZero() || !row.Date.After(f.till)
}

func compileSnapshotFilters(filters SnapshotFilters, since, till time.Time) compiledSnapshotFilters {
	compiled := compiledSnapshotFilters{
		typePatterns: make([]string, 0, len(filters.Types)),
		since:        since,
		till:         till,
		onlyBroken:   filters.OnlyBroken,
	}
	for _, t := range filters.Types {
		compiled.typePatterns = append(compiled.typePatterns, normalizeWildcardFilter(t))
	}
	if term := strings.TrimSpace(filters.SearchTerm); term != "" && term != "*" && term != "%" {
		compiled.searchPattern = normalizeWildcardFilter(term)
	}
	if sla := strings.TrimSpace(filters.SLA); sla != "" {
		compiled.slaPattern = normalizeWildcardFilter(sla)
	}
	if vol := strings.TrimSpace(filters.Volume); vol != "" {
		compiled.volumePattern = normalizeWildcardFilter(vol)
		compiled.volumePathPattern = "*" + strings.ReplaceAll(vol, "%", "*") + "*"
	}
	if svm := strings.TrimSpace(filters.SVM); svm != "" {
		compiled.svmPattern = normalizeWildcardFilter(svm)
	}
	if p := strings.TrimSpace(filters.TargetPath); p != "" {
		compiled.pathPattern = normalizeWildcardFilter(p)
	}
	if st := strings.TrimSpace(filters.Storage); st != "" {
		compiled.storagePattern = normalizeWildcardFilter(st)
	}
	if cl := strings.TrimSpace(filters.Cluster); cl != "" && cl != "%" && cl != "*" {
		compiled.clusterFilter = cl
	}
	return compiled
}

func FilterSnapshots(rows []SnapshotRow, filters SnapshotFilters, since, till time.Time) []SnapshotRow {
	compiled := compileSnapshotFilters(filters, since, till)
	result := make([]SnapshotRow, 0, len(rows))
	for _, row := range rows {
		if compiled.matches(row) {
			result = append(result, row)
		}
	}
	return result
}

func SortSnapshots(rows []SnapshotRow) {
	slices.SortStableFunc(rows, func(a, b SnapshotRow) int {
		if pathCmp := compareFold(strings.TrimSpace(a.Path), strings.TrimSpace(b.Path)); pathCmp != 0 {
			return pathCmp
		}
		if !a.Date.Equal(b.Date) {
			if a.Date.After(b.Date) {
				return -1
			}
			return 1
		}
		return cmp.Compare(a.ID, b.ID)
	})
}
