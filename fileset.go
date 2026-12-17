package rsc

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
)

func filesetValueIsUnknown(value string) bool {
	value = strings.TrimSpace(value)
	return value == "" || strings.EqualFold(value, "unknown")
}

func normalizePolicyAssignments(rows []SLAAssignment, policy SLAPolicy) {
	for index := range rows {
		if rows[index].Kind == "NAS_FILESET" {
			continue
		}
		if strings.TrimSpace(rows[index].ConfiguredSLAName) == "" {
			rows[index].ConfiguredSLAName = policy.Name
		}
		if strings.TrimSpace(rows[index].EffectiveSLAName) == "" || strings.EqualFold(strings.TrimSpace(rows[index].EffectiveSLAName), strings.TrimSpace(policy.ID)) {
			rows[index].EffectiveSLAName = policy.Name
		}
		rows[index].SLAName = policy.Name
	}
}

func FetchFilesetsForSLA(ctx context.Context, client *http.Client, endpoint, filter string) ([]SLAAssignment, error) {
	policies, err := FetchSLAPolicies(ctx, client, endpoint)
	if err != nil {
		return nil, err
	}
	var matched []SLAPolicy
	for _, policy := range policies {
		if globMatch(filter, policy.Name) || globMatch(filter, policy.ID) {
			matched = append(matched, policy)
		}
	}
	if len(matched) == 0 {
		return nil, nil
	}
	inv, err := fetchSLAAssignmentInventory(ctx, client, endpoint, nil)
	if err != nil {
		return nil, err
	}
	var assignments []SLAAssignment
	for _, policy := range matched {
		policyAssignments, err := fetchSLAAssignmentsWithInventory(ctx, client, endpoint, policy.ID, policy.Name, inv)
		if err != nil {
			return nil, err
		}
		normalizePolicyAssignments(policyAssignments, policy)
		assignments = append(assignments, policyAssignments...)
	}
	return assignments, nil
}

func SortFilesetsByTarget(rows []SLAAssignment) {
	slices.SortStableFunc(rows, func(a, b SLAAssignment) int {
		if cmp := compareFold(FilesetTargetHost(a), FilesetTargetHost(b)); cmp != 0 {
			return cmp
		}
		return compareFold(strings.TrimSpace(a.Path), strings.TrimSpace(b.Path))
	})
}

func FilesetTargetHost(row SLAAssignment) string {
	if host := strings.TrimSpace(row.TargetHost); host != "" {
		return host
	}
	return strings.TrimSpace(row.Host)
}

type FilesetPath struct {
	Name string `json:"name"`
}
type FilesetSLA struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}
type FilesetCluster struct {
	Name string `json:"name"`
}
type FilesetDescendant struct {
	Name       string         `json:"name"`
	Paths      []FilesetPath  `json:"physicalPath"`
	Configured FilesetSLA     `json:"configuredSlaDomain"`
	Effective  FilesetSLA     `json:"effectiveSlaDomain"`
	Cluster    FilesetCluster `json:"cluster"`
}
type FilesetTemplate struct {
	Name        string         `json:"name"`
	Includes    []string       `json:"includes"`
	ShareType   string         `json:"shareType"`
	OSType      string         `json:"osType"`
	Cluster     FilesetCluster `json:"cluster"`
	Configured  FilesetSLA     `json:"configuredSlaDomain"`
	Effective   FilesetSLA     `json:"effectiveSlaDomain"`
	Descendants struct {
		Nodes    []FilesetDescendant `json:"nodes"`
		PageInfo struct {
			HasNextPage bool `json:"hasNextPage"`
		} `json:"pageInfo"`
	} `json:"descendantConnection"`
}

func appendFilesetTemplateAssignments(dst []SLAAssignment, root string, template FilesetTemplate) ([]SLAAssignment, error) {
	if template.Descendants.PageInfo.HasNextPage {
		return nil, fmt.Errorf("RSC fileset template %q has more than 100 descendants; pagination is required", template.Name)
	}
	kind := template.ShareType
	if kind == "" {
		kind = template.OSType
	}
	for _, child := range template.Descendants.Nodes {
		include, targetHost, targetPath := SplitFilesetPhysicalPath(child.Paths, template.Includes)
		configured, effective := child.Configured, child.Effective
		if configured.ID == "" {
			configured = template.Configured
		}
		if effective.ID == "" {
			effective = template.Effective
		}
		cluster := child.Cluster.Name
		if cluster == "" {
			cluster = template.Cluster.Name
		}
		dst = append(dst, SLAAssignment{
			Kind: root, Template: template.Name, Instance: child.Name, Include: include,
			TargetHost: targetHost, Path: targetPath, ShareType: kind, Cluster: cluster,
			SLAID: configured.ID, SLAName: effective.Name, ConfiguredSLAName: configured.Name, EffectiveSLAName: effective.Name,
		})
	}
	return dst, nil
}

func fetchFilesetsForRoot(ctx context.Context, client *http.Client, endpoint, root string) ([]SLAAssignment, error) {
	const queryTemplate = `query OpsctlFilesets($after: String) { filesetTemplates(hostRoot: %s, first: 100, after: $after) { nodes { name includes shareType osType cluster { name } configuredSlaDomain { id name } effectiveSlaDomain { id name } descendantConnection(first: 100) { nodes { name physicalPath { name } configuredSlaDomain { id name } effectiveSlaDomain { id name } cluster { name } } pageInfo { hasNextPage } } } pageInfo { endCursor hasNextPage } } }`
	query := fmt.Sprintf(queryTemplate, root)
	var rows []SLAAssignment
	var after *string
	seenCursors := make(map[string]bool)
	for pages := 0; ; pages++ {
		if pages >= maxBoundedPages {
			return nil, errors.New("RSC fileset pagination exceeded page limit")
		}
		var response struct {
			Data struct {
				Filesets struct {
					Nodes    []FilesetTemplate `json:"nodes"`
					PageInfo struct {
						EndCursor   *string `json:"endCursor"`
						HasNextPage bool    `json:"hasNextPage"`
					} `json:"pageInfo"`
				} `json:"filesetTemplates"`
			} `json:"data"`
		}
		if _, _, err := request(ctx, client, endpoint, query, map[string]any{"after": after}, &response, slaRetryAttempts); err != nil {
			return nil, err
		}
		for _, template := range response.Data.Filesets.Nodes {
			var err error
			rows, err = appendFilesetTemplateAssignments(rows, root, template)
			if err != nil {
				return nil, err
			}
		}
		pageInfo := response.Data.Filesets.PageInfo
		next, more, err := advanceCursor(seenCursors, pageInfo.HasNextPage, pageInfo.EndCursor, "fileset")
		if err != nil {
			return nil, err
		}
		if !more {
			return rows, nil
		}
		after = next
	}
}

func FetchFilesets(ctx context.Context, client *http.Client, endpoint string) ([]SLAAssignment, error) {
	all := []SLAAssignment{}
	for _, root := range []string{FilesetHostRootWindows, FilesetHostRootLinux, FilesetHostRootNAS} {
		rows, err := fetchFilesetsForRoot(ctx, client, endpoint, root)
		if err != nil {
			return nil, err
		}
		all = append(all, rows...)
	}
	return all, nil
}

func SplitFilesetPhysicalPath(paths []FilesetPath, includes []string) (string, string, string) {
	include := strings.Join(includes, ", ")
	targetHost, targetPath := "", ""
	for _, physicalPath := range paths {
		value := strings.TrimSpace(physicalPath.Name)
		if value == "" {
			continue
		}
		switch {
		case strings.HasPrefix(value, "/"):
			if targetPath == "" {
				targetPath = value
			}
		case strings.Contains(value, "."):
			if targetHost == "" {
				targetHost = value
			}
		default:
			if include == "" {
				include = value
			}
		}
	}
	return include, targetHost, targetPath
}

// FilesetFilters selects fileset assignments by type, SLA, SVM, LIF, volume,
// target path, and whether rows with unknown type and host are included.
type FilesetFilters struct {
	Types       []string
	SLA         string
	SVM         string
	LIFs        []string
	Volume      string
	TargetPath  string
	ShowUnknown bool
}

func matchesAnyGlob(patterns []string, value string) bool {
	if len(patterns) == 0 {
		return true
	}
	for _, pattern := range patterns {
		if globMatch(pattern, value) {
			return true
		}
	}
	return false
}

func FilterFilesets(rows []SLAAssignment, filters FilesetFilters) []SLAAssignment {
	patterns := make([]string, 0, len(filters.Types))
	for _, value := range filters.Types {
		patterns = append(patterns, normalizeWildcardFilter(value))
	}
	lifPatterns := make([]string, 0, len(filters.LIFs))
	for _, lif := range filters.LIFs {
		lifPatterns = append(lifPatterns, normalizeWildcardFilter(lif))
	}
	sla := normalizeWildcardFilter(filters.SLA)
	svm := normalizeWildcardFilter(filters.SVM)
	volume := normalizeWildcardFilter(filters.Volume)
	targetPath := normalizeWildcardFilter(filters.TargetPath)

	result := make([]SLAAssignment, 0, len(rows))
	for _, row := range rows {
		if !filters.ShowUnknown && filesetValueIsUnknown(row.ShareType) && filesetValueIsUnknown(FilesetTargetHost(row)) {
			continue
		}
		if !matchesAnyGlob(patterns, row.ShareType) || !matchesAnyGlob(lifPatterns, row.TargetHost) {
			continue
		}
		if !globMatch(sla, row.SLAName) && !globMatch(sla, row.SLAID) {
			continue
		}
		if !globMatch(svm, row.SVM) || !globMatch(volume, row.Volume) || !globMatch(targetPath, row.Path) {
			continue
		}
		result = append(result, row)
	}
	return result
}

func FetchNASSources(ctx context.Context, client *http.Client, endpoint string) ([]NASSource, error) {
	const query = `query OpsctlFilesetNASShares($after: String) { nasShares(first: 100, after: $after) { nodes { name exportPoint hostAddress shareType primaryFileset { name } } pageInfo { endCursor hasNextPage } } }`
	sources := []NASSource{}
	var after *string
	seenCursors := make(map[string]bool)
	for pages := 0; ; pages++ {
		if pages >= maxBoundedPages {
			return nil, errors.New("RSC NAS share pagination exceeded page limit")
		}
		var response struct {
			Data struct {
				Shares struct {
					Nodes []struct {
						Name        string `json:"name"`
						ExportPoint string `json:"exportPoint"`
						HostAddress string `json:"hostAddress"`
						ShareType   string `json:"shareType"`
						Primary     struct {
							Name string `json:"name"`
						} `json:"primaryFileset"`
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
			source := NASSource{Name: strings.TrimSpace(share.Name), HostAddress: strings.TrimSpace(share.HostAddress), ExportPoint: strings.TrimSpace(share.ExportPoint), ShareType: strings.TrimSpace(share.ShareType)}
			sources = append(sources, source)
			if name := strings.TrimSpace(share.Primary.Name); name != "" {
				source.Name = name
				sources = append(sources, source)
			}
		}
		pageInfo := response.Data.Shares.PageInfo
		next, more, err := advanceCursor(seenCursors, pageInfo.HasNextPage, pageInfo.EndCursor, "NAS share")
		if err != nil {
			return nil, err
		}
		if !more {
			break
		}
		after = next
	}
	return sources, nil
}

func EnrichFilesetsNASSources(rows []SLAAssignment, sources []NASSource) []SLAAssignment {
	if len(rows) == 0 || len(sources) == 0 {
		return rows
	}
	index := make(map[string]NASSourceMatch, len(sources))
	for _, source := range sources {
		AddNASSource(index, source)
	}
	for rowIndex := range rows {
		if source, ok := LookupNASSource(index, NASSourceLookupKeys(rows[rowIndex])); ok {
			rows[rowIndex].Host = source.HostAddress
			rows[rowIndex].ShareType = source.ShareType
		}
	}
	return rows
}
