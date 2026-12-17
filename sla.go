package rsc

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
)

type SLADuration struct {
	Duration int    `json:"duration"`
	Unit     string `json:"unit"`
}

type SLABackupWindow struct {
	DurationInHours int `json:"durationInHours"`
	Start           struct {
		Hour   int `json:"hour"`
		Minute int `json:"minute"`
	} `json:"startTimeAttributes"`
}

type SLADetailArchivalSpec struct {
	Threshold     int      `json:"threshold"`
	ThresholdUnit string   `json:"thresholdUnit"`
	Frequencies   []string `json:"frequencies"`
	LocationName  string   `json:"archivalLocationName"`
	LocationID    string   `json:"archivalLocationId"`
	Storage       struct {
		ID         string `json:"id"`
		Name       string `json:"name"`
		GroupType  string `json:"groupType"`
		TargetType string `json:"targetType"`
	} `json:"storageSetting"`
	Tier struct {
		ColdStorageClass            string `json:"coldStorageClass"`
		ShouldTierExistingSnapshots bool   `json:"shouldTierExistingSnapshots"`
		MinAccessibleDuration       int    `json:"minAccessibleDurationInSeconds"`
		InstantTiering              bool   `json:"isInstantTieringEnabled"`
	} `json:"archivalTieringSpec"`
}

type SLADetailReplication struct {
	Retention SLADuration `json:"retentionDuration"`
	Cluster   struct {
		ID      string `json:"id"`
		Name    string `json:"name"`
		Version string `json:"version"`
	} `json:"cluster"`
	TargetMapping struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	} `json:"targetMapping"`
	AWSTarget struct {
		AccountID   string `json:"accountId"`
		AccountName string `json:"accountName"`
		Region      string `json:"region"`
	} `json:"awsTarget"`
	AzureTarget struct {
		Region string `json:"region"`
	} `json:"azureTarget"`
}

type SLADetail struct {
	ID                string   `json:"id"`
	Name              string   `json:"name"`
	Version           string   `json:"version"`
	Type              string   `json:"__typename"`
	CDMID             string   `json:"cdmId"`
	Description       string   `json:"description"`
	IsDefault         bool     `json:"isDefault"`
	IsRetentionLocked bool     `json:"isRetentionLockedSla"`
	RetentionLockMode string   `json:"retentionLockMode"`
	ObjectTypes       []string `json:"objectTypes"`
	OwnerOrg          struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	} `json:"ownerOrg"`
	Cluster struct {
		ID      string `json:"id"`
		Name    string `json:"name"`
		Version string `json:"version"`
	} `json:"cluster"`
	BaseFrequency       SLADuration             `json:"baseFrequency"`
	SnapshotSchedule    SLASnapshotSchedule     `json:"snapshotSchedule"`
	LocalRetentionLimit SLADuration             `json:"localRetentionLimit"`
	BackupWindows       []SLABackupWindow       `json:"backupWindows"`
	FirstFullBackup     []SLABackupWindow       `json:"firstFullBackupWindows"`
	ArchivalSpecs       []SLADetailArchivalSpec `json:"archivalSpecs"`
	ArchivalSpec        SLADetailArchivalSpec   `json:"archivalSpec"`
	ReplicationSpecs    []SLADetailReplication  `json:"replicationSpecsV2"`
}

type SLAAssignment struct {
	Kind              string
	Template          string
	Instance          string
	Include           string
	TargetHost        string
	Path              string
	Host              string
	ShareType         string
	Cluster           string
	SLAID             string
	SLAName           string
	ConfiguredSLAName string
	EffectiveSLAName  string
	SVM               string
	Volume            string
}

type NASSource struct {
	Name        string
	HostAddress string
	ExportPoint string
	ShareType   string
}

type NASSourceMatch struct {
	source    NASSource
	ambiguous bool
}

func AddNASSource(index map[string]NASSourceMatch, source NASSource) {
	AddNASSourceKeys(index, source, NASSourceKeys(source.Name, source.ExportPoint))
}

func AddNASSourceKeys(index map[string]NASSourceMatch, source NASSource, keys []string) {
	for _, key := range keys {
		if existing, exists := index[key]; exists {
			if !strings.EqualFold(existing.source.HostAddress, source.HostAddress) || !strings.EqualFold(existing.source.ExportPoint, source.ExportPoint) || !strings.EqualFold(existing.source.ShareType, source.ShareType) {
				existing.ambiguous = true
				index[key] = existing
			}
		} else {
			index[key] = NASSourceMatch{source: source}
		}
	}
}

func LookupNASSource(index map[string]NASSourceMatch, keys []string) (NASSource, bool) {
	for _, key := range keys {
		if match, ok := index[key]; ok && !match.ambiguous {
			return match.source, true
		}
	}
	return NASSource{}, false
}

func FormatDuration(duration int, unit string) string {
	if duration == 0 && strings.TrimSpace(unit) == "" {
		return "unknown"
	}
	return fmt.Sprintf("%d %s", duration, strings.TrimSpace(unit))
}

func FetchSLADetail(ctx context.Context, client *http.Client, endpoint, id string) (SLADetail, error) {
	const query = `query OpsctlSLAShow($id: UUID!) { slaDomain(id: $id) { id name version __typename ... on GlobalSlaReply { description isDefault isRetentionLockedSla retentionLockMode objectTypes ownerOrg { id name } baseFrequency { duration unit } snapshotSchedule { minute { basicSchedule { frequency retention retentionUnit } } hourly { basicSchedule { frequency retention retentionUnit } } daily { basicSchedule { frequency retention retentionUnit } } weekly { basicSchedule { frequency retention retentionUnit } } monthly { basicSchedule { frequency retention retentionUnit } } quarterly { basicSchedule { frequency retention retentionUnit } } yearly { basicSchedule { frequency retention retentionUnit } } } localRetentionLimit { duration unit } backupWindows { durationInHours startTimeAttributes { hour minute } } firstFullBackupWindows { durationInHours startTimeAttributes { hour minute } } archivalSpecs { threshold thresholdUnit frequencies storageSetting { id name groupType targetType } archivalTieringSpec { coldStorageClass shouldTierExistingSnapshots minAccessibleDurationInSeconds isInstantTieringEnabled } } replicationSpecsV2 { retentionDuration { duration unit } cluster { id name version } targetMapping { id name } awsTarget { accountId accountName region } azureTarget { region } } } ... on ClusterSlaDomain { cdmId cluster { id name version } ownerOrg { id name } isRetentionLockedSla retentionLockMode baseFrequency { duration unit } snapshotSchedule { minute { basicSchedule { frequency retention retentionUnit } } hourly { basicSchedule { frequency retention retentionUnit } } daily { basicSchedule { frequency retention retentionUnit } } weekly { basicSchedule { frequency retention retentionUnit } } monthly { basicSchedule { frequency retention retentionUnit } } quarterly { basicSchedule { frequency retention retentionUnit } } yearly { basicSchedule { frequency retention retentionUnit } } } localRetentionLimit { duration unit } backupWindows { durationInHours startTimeAttributes { hour minute } } firstFullBackupWindows { durationInHours startTimeAttributes { hour minute } } archivalSpec { archivalLocationName archivalLocationId threshold thresholdUnit archivalTieringSpec { coldStorageClass shouldTierExistingSnapshots minAccessibleDurationInSeconds isInstantTieringEnabled } } archivalSpecs { archivalLocationName archivalLocationId threshold thresholdUnit frequencies archivalTieringSpec { coldStorageClass shouldTierExistingSnapshots minAccessibleDurationInSeconds isInstantTieringEnabled } } replicationSpecsV2 { retentionDuration { duration unit } cluster { id name version } targetMapping { id name } awsTarget { accountId accountName region } azureTarget { region } } } } }`
	var response struct {
		Data struct {
			SLADomain *SLADetail `json:"slaDomain"`
		} `json:"data"`
		Errors []GraphQLError `json:"errors"`
	}
	if _, _, err := request(ctx, client, endpoint, query, map[string]any{"id": id}, &response, slaRetryAttempts); err != nil {
		return SLADetail{}, err
	}
	if response.Data.SLADomain == nil {
		return SLADetail{}, fmt.Errorf("RSC SLA %q was not returned", id)
	}
	return *response.Data.SLADomain, nil
}

func executeSLAGraphQL(ctx context.Context, client *http.Client, endpoint, query string, result any) error {
	_, _, err := request(ctx, client, endpoint, query, nil, result, slaRetryAttempts)
	return err
}

func isRetryableStatus(status int) bool {
	return status == http.StatusTooManyRequests || status >= http.StatusInternalServerError
}

func FetchSLAAssignments(ctx context.Context, client *http.Client, endpoint, slaID, slaName string) ([]SLAAssignment, error) {
	sources, err := FetchNASFilesetSources(ctx, client, endpoint)
	if err != nil {
		return nil, err
	}
	return FetchSLAAssignmentsWithNAS(ctx, client, endpoint, slaID, slaName, sources)
}

// FetchSLAAssignmentsWithNAS uses primary-fileset configured/effective matches
// for NAS assignments. sources must be a complete inventory from
// FetchNASFilesetSources; nil fetches it rather than implying empty coverage.
func FetchSLAAssignmentsWithNAS(ctx context.Context, client *http.Client, endpoint, slaID, slaName string, sources []NASFilesetSource) ([]SLAAssignment, error) {
	if sources == nil {
		var err error
		sources, err = FetchNASFilesetSources(ctx, client, endpoint)
		if err != nil {
			return nil, err
		}
	}

	assignments, err := fetchSLAFilesetAssignments(ctx, client, endpoint, slaID)
	if err != nil {
		return nil, err
	}

	protected, err := fetchSLAProtectedObjectAssignments(ctx, client, endpoint, slaID)
	if err != nil {
		return nil, err
	}
	assignments = append(assignments, protected...)

	nasSources := make(map[string]NASSourceMatch)
	assignments = appendNASFilesetAssignments(assignments, nasSources, sources, slaID, slaName)

	assignments, err = appendSLANASObjectAssignments(ctx, client, endpoint, assignments, slaID, slaName)
	if err != nil {
		return nil, err
	}

	for index := range assignments {
		if assignments[index].Host != "" || !strings.EqualFold(assignments[index].Kind, "NAS_FILESET") {
			continue
		}
		if source, ok := LookupNASSource(nasSources, NASSourceLookupKeys(assignments[index])); ok {
			assignments[index].Host = source.HostAddress
			assignments[index].ShareType = source.ShareType
			if assignments[index].Path == "" {
				assignments[index].Path = source.ExportPoint
			}
		}
	}
	return assignments, nil
}

type slaFilesetTemplateGQL struct {
	ID                   string                `json:"id"`
	Name                 string                `json:"name"`
	Includes             []string              `json:"includes"`
	EffectiveSLA         FilesetSLA            `json:"effectiveSlaDomain"`
	ConfiguredSLA        FilesetSLA            `json:"configuredSlaDomain"`
	Cluster              FilesetCluster        `json:"cluster"`
	DescendantConnection slaFilesetDescendants `json:"descendantConnection"`
}

type slaFilesetDescendants struct {
	Nodes []struct {
		ID           string `json:"id"`
		Name         string `json:"name"`
		PhysicalPath []struct {
			Name string `json:"name"`
			FID  string `json:"fid"`
		} `json:"physicalPath"`
		EffectiveSLA  FilesetSLA     `json:"effectiveSlaDomain"`
		ConfiguredSLA FilesetSLA     `json:"configuredSlaDomain"`
		Cluster       FilesetCluster `json:"cluster"`
	} `json:"nodes"`
}

func resolveFilesetInstanceSLA(instanceEffective, instanceConfigured, templateEffective, templateConfigured FilesetSLA, slaID string) (FilesetSLA, bool) {
	effectiveSLA := instanceEffective
	if instanceConfigured.ID == slaID {
		effectiveSLA = instanceConfigured
	}
	if effectiveSLA.ID == "" || effectiveSLA.ID == FilesetSLAUnprotected {
		effectiveSLA = templateEffective
	}
	if templateConfigured.ID == slaID {
		effectiveSLA = templateConfigured
	}
	return effectiveSLA, effectiveSLA.ID == slaID
}

func appendSLAFilesetTemplateMatches(dst []SLAAssignment, root, slaID string, template slaFilesetTemplateGQL) []SLAAssignment {
	for _, instance := range template.DescendantConnection.Nodes {
		effectiveSLA, ok := resolveFilesetInstanceSLA(instance.EffectiveSLA, instance.ConfiguredSLA, template.EffectiveSLA, template.ConfiguredSLA, slaID)
		if !ok {
			continue
		}
		cluster := instance.Cluster.Name
		if cluster == "" {
			cluster = template.Cluster.Name
		}
		paths := make([]string, 0, len(instance.PhysicalPath))
		for _, p := range instance.PhysicalPath {
			if name := strings.TrimSpace(p.Name); name != "" {
				paths = append(paths, name)
			}
		}
		if len(paths) == 0 {
			paths = append(paths, template.Includes...)
		}
		dst = append(dst, SLAAssignment{
			Kind:              root,
			Template:          template.Name,
			Instance:          instance.Name,
			Path:              strings.Join(paths, ", "),
			ShareType:         root,
			Cluster:           cluster,
			SLAID:             effectiveSLA.ID,
			SLAName:           effectiveSLA.Name,
			ConfiguredSLAName: instance.ConfiguredSLA.Name,
			EffectiveSLAName:  effectiveSLA.Name,
		})
	}
	return dst
}

func fetchSLAFilesetAssignmentsForRoot(ctx context.Context, client *http.Client, endpoint, root, slaID string) ([]SLAAssignment, error) {
	const queryTemplate = `query OpsctlSLAAssignments($after: String) { filesetTemplates(hostRoot: %s, first: 100, after: $after) { nodes { id name includes excludes osType shareType cluster { name } configuredSlaDomain { id name } effectiveSlaDomain { id name } descendantConnection { nodes { id name physicalPath { name fid } configuredSlaDomain { id name } effectiveSlaDomain { id name } cluster { name } } } } pageInfo { endCursor hasNextPage } } }`
	query := fmt.Sprintf(queryTemplate, root)
	var assignments []SLAAssignment
	var after *string
	seenCursors := make(map[string]bool)
	for pages := 0; ; pages++ {
		if pages >= maxBoundedPages {
			return nil, errors.New("RSC SLA fileset assignment pagination exceeded page limit")
		}
		var response struct {
			Data struct {
				FilesetTemplates struct {
					Nodes    []slaFilesetTemplateGQL `json:"nodes"`
					PageInfo struct {
						EndCursor   string `json:"endCursor"`
						HasNextPage bool   `json:"hasNextPage"`
					} `json:"pageInfo"`
				} `json:"filesetTemplates"`
			} `json:"data"`
		}
		if _, _, err := request(ctx, client, endpoint, query, map[string]any{"after": after}, &response, slaRetryAttempts); err != nil {
			if IsNotFoundError(err) {
				logEvent(ctx, slog.LevelDebug, "rsc sla fileset source type not found", slog.String("host_root", root), slog.Any("error", err))
				return assignments, nil
			}
			return nil, err
		}
		for _, template := range response.Data.FilesetTemplates.Nodes {
			assignments = appendSLAFilesetTemplateMatches(assignments, root, slaID, template)
		}
		pageInfo := response.Data.FilesetTemplates.PageInfo
		next, more, err := advanceCursor(seenCursors, pageInfo.HasNextPage, &pageInfo.EndCursor, "SLA fileset assignment")
		if err != nil {
			return nil, err
		}
		if !more {
			return assignments, nil
		}
		after = next
	}
}

func fetchSLAFilesetAssignments(ctx context.Context, client *http.Client, endpoint, slaID string) ([]SLAAssignment, error) {
	var assignments []SLAAssignment
	for _, root := range []string{FilesetHostRootWindows, FilesetHostRootLinux} {
		rows, err := fetchSLAFilesetAssignmentsForRoot(ctx, client, endpoint, root, slaID)
		if err != nil {
			return nil, err
		}
		assignments = append(assignments, rows...)
	}
	return assignments, nil
}

type protectedObjectGQLNode struct {
	ID             string         `json:"id"`
	Name           string         `json:"name"`
	ObjectType     string         `json:"objectType"`
	EffectiveSLAID string         `json:"effectiveSlaFidOpt"`
	EffectiveSLA   string         `json:"effectiveSlaOpt"`
	IsArchived     bool           `json:"isArchived"`
	IsUnprotected  bool           `json:"isUnprotected"`
	Cluster        FilesetCluster `json:"cluster"`
}

func appendProtectedObjectMatches(dst []SLAAssignment, nodes []protectedObjectGQLNode, slaID string) []SLAAssignment {
	for _, object := range nodes {
		kind := strings.ToUpper(object.ObjectType)
		if kind == "NAS_FILESET" || kind == FilesetHostRootNAS || strings.HasPrefix(kind, "NAS_SHARE/") {
			continue
		}
		if object.IsArchived || object.IsUnprotected || object.EffectiveSLAID != slaID {
			continue
		}
		objectPath := strings.TrimSpace(object.ID)
		if strings.Contains(kind, "NAS") {
			objectPath = strings.TrimSpace(object.Name)
		}
		dst = append(dst, SLAAssignment{
			Kind:     strings.TrimSpace(object.ObjectType),
			Instance: strings.TrimSpace(object.Name),
			Path:     objectPath,
			Cluster:  strings.TrimSpace(object.Cluster.Name),
			SLAID:    strings.TrimSpace(object.EffectiveSLAID),
			SLAName:  strings.TrimSpace(object.EffectiveSLA),
		})
	}
	return dst
}

func fetchSLAProtectedObjectAssignments(ctx context.Context, client *http.Client, endpoint, slaID string) ([]SLAAssignment, error) {
	const query = `query OpsctlRSCProtectedObjects($slaIDs: [String!]!, $after: String) { protectedObjectsConnection(slaIds: $slaIDs, first: 100, after: $after) { nodes { id name objectType effectiveSlaFidOpt effectiveSlaOpt isArchived isUnprotected cluster { name } } pageInfo { endCursor hasNextPage } } }`
	var assignments []SLAAssignment
	var after *string
	seenCursors := make(map[string]bool)
	for pages := 0; ; pages++ {
		if pages >= maxBoundedPages {
			return nil, errors.New("RSC SLA protected objects pagination exceeded page limit")
		}
		var response struct {
			Data struct {
				ProtectedObjects struct {
					Nodes    []protectedObjectGQLNode `json:"nodes"`
					PageInfo struct {
						EndCursor   string `json:"endCursor"`
						HasNextPage bool   `json:"hasNextPage"`
					} `json:"pageInfo"`
				} `json:"protectedObjectsConnection"`
			} `json:"data"`
		}
		if _, _, err := request(ctx, client, endpoint, query, map[string]any{"slaIDs": []string{slaID}, "after": after}, &response, slaRetryAttempts); err != nil {
			if IsNotFoundError(err) {
				logEvent(ctx, slog.LevelDebug, "rsc sla protected objects unavailable", slog.Any("error", err))
				break
			}
			return nil, err
		}
		assignments = appendProtectedObjectMatches(assignments, response.Data.ProtectedObjects.Nodes, slaID)
		pageInfo := response.Data.ProtectedObjects.PageInfo
		next, more, err := advanceCursor(seenCursors, pageInfo.HasNextPage, &pageInfo.EndCursor, "SLA protected objects")
		if err != nil {
			return nil, err
		}
		if !more {
			break
		}
		after = next
	}
	return assignments, nil
}

func appendNASFilesetAssignments(assignments []SLAAssignment, nasSources map[string]NASSourceMatch, sources []NASFilesetSource, slaID, slaName string) []SLAAssignment {
	for _, share := range sources {
		source := NASSource{
			Name:        strings.TrimSpace(share.Name),
			HostAddress: strings.TrimSpace(share.HostAddress),
			ExportPoint: strings.TrimSpace(share.ExportPoint),
			ShareType:   strings.TrimSpace(share.ShareType),
		}
		AddNASSource(nasSources, source)
		fileset := share.PrimaryFileset
		if fileset == nil {
			continue
		}
		if primaryFileset := strings.TrimSpace(fileset.Name); primaryFileset != "" {
			AddNASSourceKeys(nasSources, source, NASSourceKeys(primaryFileset))
		}
		if !nasFilesetSLAMatches(fileset.ConfiguredSLA, slaID, slaName) && !nasFilesetSLAMatches(fileset.EffectiveSLA, slaID, slaName) {
			continue
		}
		protocol := strings.ToUpper(strings.TrimSpace(share.ShareType))
		if protocol == "SMB" {
			protocol = "CIFS"
		}
		effective := nasFilesetSLAName(fileset.EffectiveSLA, slaID, slaName)
		assignments = append(assignments, SLAAssignment{
			Kind:              "NAS_FILESET",
			Template:          strings.TrimSpace(fileset.Name),
			Instance:          strings.TrimSpace(share.Name),
			Path:              strings.TrimSpace(share.ExportPoint),
			Host:              strings.TrimSpace(share.HostAddress),
			TargetHost:        strings.TrimSpace(share.HostAddress),
			ShareType:         protocol,
			Cluster:           strings.TrimSpace(share.Cluster.Name),
			SLAID:             strings.TrimSpace(fileset.EffectiveSLA.ID),
			SLAName:           effective,
			ConfiguredSLAName: nasFilesetSLAName(fileset.ConfiguredSLA, slaID, slaName),
			EffectiveSLAName:  effective,
		})
	}
	return assignments
}

func appendSLANASObjectAssignments(ctx context.Context, client *http.Client, endpoint string, assignments []SLAAssignment, slaID, slaName string) ([]SLAAssignment, error) {
	const nasObjectQuery = `query OpsctlSLANASObjects { nasSystems(first: 100) { nodes { name id vendorType shareCount namespaceCount cluster { name } effectiveSlaDomain { id name } } } nasNamespaces(first: 100) { nodes { name id vendorType cluster { name } effectiveSlaDomain { id name } } } }`
	var nasObjectResponse struct {
		Data struct {
			NASSystems struct {
				Nodes []struct {
					Name           string `json:"name"`
					VendorType     string `json:"vendorType"`
					ShareCount     int    `json:"shareCount"`
					NamespaceCount int    `json:"namespaceCount"`
					Cluster        struct {
						Name string `json:"name"`
					} `json:"cluster"`
					EffectiveSLA struct{ ID, Name string } `json:"effectiveSlaDomain"`
				} `json:"nodes"`
			} `json:"nasSystems"`
			NASNamespaces struct {
				Nodes []struct {
					Name       string `json:"name"`
					VendorType string `json:"vendorType"`
					Cluster    struct {
						Name string `json:"name"`
					} `json:"cluster"`
					EffectiveSLA struct{ ID, Name string } `json:"effectiveSlaDomain"`
				} `json:"nodes"`
			} `json:"nasNamespaces"`
		} `json:"data"`
	}
	if err := executeSLAGraphQL(ctx, client, endpoint, nasObjectQuery, &nasObjectResponse); err != nil {
		if IsNotFoundError(err) {
			logEvent(ctx, slog.LevelDebug, "rsc sla NAS systems or namespaces unavailable", slog.Any("error", err))
			return assignments, nil
		}
		return nil, err
	}
	for _, system := range nasObjectResponse.Data.NASSystems.Nodes {
		if MatchesSLAReference(system.EffectiveSLA.ID, system.EffectiveSLA.Name, slaID, slaName) {
			assignments = append(assignments, SLAAssignment{
				Kind:             "NAS_SYSTEM/" + strings.TrimSpace(system.VendorType),
				Instance:         strings.TrimSpace(system.Name),
				Path:             fmt.Sprintf("%d shares, %d namespaces", system.ShareCount, system.NamespaceCount),
				ShareType:        strings.TrimSpace(system.VendorType),
				Cluster:          strings.TrimSpace(system.Cluster.Name),
				SLAID:            strings.TrimSpace(system.EffectiveSLA.ID),
				SLAName:          strings.TrimSpace(system.EffectiveSLA.Name),
				EffectiveSLAName: strings.TrimSpace(system.EffectiveSLA.Name),
			})
		}
	}
	for _, namespace := range nasObjectResponse.Data.NASNamespaces.Nodes {
		if MatchesSLAReference(namespace.EffectiveSLA.ID, namespace.EffectiveSLA.Name, slaID, slaName) {
			assignments = append(assignments, SLAAssignment{
				Kind:             "NAS_NAMESPACE/" + strings.TrimSpace(namespace.VendorType),
				Instance:         strings.TrimSpace(namespace.Name),
				Path:             strings.TrimSpace(namespace.Name),
				ShareType:        strings.TrimSpace(namespace.VendorType),
				Cluster:          strings.TrimSpace(namespace.Cluster.Name),
				SLAID:            strings.TrimSpace(namespace.EffectiveSLA.ID),
				SLAName:          strings.TrimSpace(namespace.EffectiveSLA.Name),
				EffectiveSLAName: strings.TrimSpace(namespace.EffectiveSLA.Name),
			})
		}
	}
	return assignments, nil
}

func NASSourceLookupKeys(assignment SLAAssignment) []string {
	values := []string{assignment.Instance, assignment.Template, assignment.Path}
	return NASSourceKeys(values...)
}

func NASSourceKeys(values ...string) []string {
	keys := make([]string, 0, len(values)*2)
	seen := make(map[string]struct{})
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		for _, candidate := range []string{value, strings.TrimSpace(strings.SplitN(value, ":", 2)[0])} {
			candidate = strings.ToLower(strings.Trim(strings.TrimSpace(candidate), "/"))
			candidate = strings.TrimSpace(strings.Trim(candidate, "*"))
			if candidate == "" {
				continue
			}
			if _, ok := seen[candidate]; !ok {
				seen[candidate] = struct{}{}
				keys = append(keys, candidate)
			}
		}
	}
	return keys
}

func MatchesSLAReference(referenceID, referenceName, slaID, slaName string) bool {
	if strings.TrimSpace(referenceID) == strings.TrimSpace(slaID) {
		return true
	}
	return strings.EqualFold(strings.TrimSpace(referenceName), strings.TrimSpace(slaName))
}

func IsNotFoundError(err error) bool {
	if err == nil {
		return false
	}
	message := strings.ToLower(err.Error())
	return strings.Contains(message, "not found") || strings.Contains(message, "does not exist") || strings.Contains(message, "could not find")
}

func FilterSLAAssignments(assignments []SLAAssignment, clusterName string) []SLAAssignment {
	clusterName = strings.TrimSpace(clusterName)
	if clusterName == "" || clusterName == "%" {
		return assignments
	}
	filtered := make([]SLAAssignment, 0, len(assignments))
	for _, assignment := range assignments {
		if strings.EqualFold(strings.TrimSpace(assignment.Cluster), clusterName) {
			filtered = append(filtered, assignment)
		}
	}
	return filtered
}
