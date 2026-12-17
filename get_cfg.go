package rsc

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"gopkg.in/yaml.v3"
)

// SLAConfig represents the serialized declarative SLA policy configuration.
type SLAConfig struct {
	ID                string                  `yaml:"id"`
	Name              string                  `yaml:"name"`
	Kind              string                  `yaml:"kind"`
	Cluster           string                  `yaml:"cluster,omitempty"`
	Description       string                  `yaml:"description,omitempty"`
	IsDefault         bool                    `yaml:"is_default,omitempty"`
	RetentionLocked   bool                    `yaml:"retention_locked,omitempty"`
	RetentionLockMode string                  `yaml:"retention_lock_mode,omitempty"`
	ObjectTypes       []string                `yaml:"object_types,omitempty"`
	Schedule          *SLAScheduleConfig      `yaml:"schedule,omitempty"`
	ArchivalSpecs     []SLAArchivalSpecConfig `yaml:"archival_specs,omitempty"`
	ReplicationSpecs  []SLAReplicationConfig  `yaml:"replication_specs,omitempty"`
	Assignments       []SLAAssignmentConfig   `yaml:"assignments,omitempty"`
}

// SLAScheduleConfig represents scheduled frequencies and retentions.
type SLAScheduleConfig struct {
	Minute    string `yaml:"minute,omitempty"`
	Hourly    string `yaml:"hourly,omitempty"`
	Daily     string `yaml:"daily,omitempty"`
	Weekly    string `yaml:"weekly,omitempty"`
	Monthly   string `yaml:"monthly,omitempty"`
	Quarterly string `yaml:"quarterly,omitempty"`
	Yearly    string `yaml:"yearly,omitempty"`
}

// SLAArchivalSpecConfig represents an archival policy target and tiering spec.
type SLAArchivalSpecConfig struct {
	LocationName     string   `yaml:"location_name,omitempty"`
	Threshold        int      `yaml:"threshold,omitempty"`
	ThresholdUnit    string   `yaml:"threshold_unit,omitempty"`
	Frequencies      []string `yaml:"frequencies,omitempty"`
	StorageName      string   `yaml:"storage_name,omitempty"`
	StorageType      string   `yaml:"storage_type,omitempty"`
	ColdStorageClass string   `yaml:"cold_storage_class,omitempty"`
	InstantTiering   bool     `yaml:"instant_tiering,omitempty"`
}

// SLAReplicationConfig represents replication targets and duration.
type SLAReplicationConfig struct {
	ClusterName   string `yaml:"cluster_name,omitempty"`
	Retention     string `yaml:"retention,omitempty"`
	TargetMapping string `yaml:"target_mapping,omitempty"`
	AWSAccount    string `yaml:"aws_account,omitempty"`
	AWSRegion     string `yaml:"aws_region,omitempty"`
	AzureRegion   string `yaml:"azure_region,omitempty"`
}

// SLAAssignmentConfig represents a protected object or fileset assignment.
type SLAAssignmentConfig struct {
	Kind              string `yaml:"kind"`
	Template          string `yaml:"template,omitempty"`
	Instance          string `yaml:"instance,omitempty"`
	Include           string `yaml:"include,omitempty"`
	TargetHost        string `yaml:"target_host,omitempty"`
	Path              string `yaml:"path,omitempty"`
	Host              string `yaml:"host,omitempty"`
	ShareType         string `yaml:"share_type,omitempty"`
	Cluster           string `yaml:"cluster,omitempty"`
	ConfiguredSLAName string `yaml:"configured_sla,omitempty"`
	EffectiveSLAName  string `yaml:"effective_sla,omitempty"`
	SVM               string `yaml:"svm,omitempty"`
	Volume            string `yaml:"volume,omitempty"`
}

// FilesetTemplateConfig represents a fileset template and its protected instances.
type FilesetTemplateConfig struct {
	Name          string                  `yaml:"name"`
	ShareType     string                  `yaml:"share_type,omitempty"`
	OSType        string                  `yaml:"os_type,omitempty"`
	Cluster       string                  `yaml:"cluster,omitempty"`
	Includes      []string                `yaml:"includes,omitempty"`
	ConfiguredSLA string                  `yaml:"configured_sla,omitempty"`
	EffectiveSLA  string                  `yaml:"effective_sla,omitempty"`
	Instances     []FilesetInstanceConfig `yaml:"instances,omitempty"`
}

// FilesetInstanceConfig represents a specific host / share fileset instance.
type FilesetInstanceConfig struct {
	Name          string   `yaml:"name"`
	Cluster       string   `yaml:"cluster,omitempty"`
	PhysicalPaths []string `yaml:"physical_paths,omitempty"`
	ConfiguredSLA string   `yaml:"configured_sla,omitempty"`
	EffectiveSLA  string   `yaml:"effective_sla,omitempty"`
}

// NASShareConfig represents an export/share registered in RSC.
type NASShareConfig struct {
	Name           string `yaml:"name"`
	ID             string `yaml:"id,omitempty"`
	ExportPoint    string `yaml:"export_point,omitempty"`
	HostAddress    string `yaml:"host_address,omitempty"`
	ShareType      string `yaml:"share_type,omitempty"`
	NASSystem      string `yaml:"nas_system,omitempty"`
	PrimaryFileset string `yaml:"primary_fileset,omitempty"`
	Cluster        string `yaml:"cluster,omitempty"`
	ConfiguredSLA  string `yaml:"configured_sla,omitempty"`
	EffectiveSLA   string `yaml:"effective_sla,omitempty"`
}

// NASSystemConfig represents a storage system array or namespace registered in RSC.
type NASSystemConfig struct {
	Name           string `yaml:"name"`
	ID             string `yaml:"id,omitempty"`
	VendorType     string `yaml:"vendor_type,omitempty"`
	ShareCount     int    `yaml:"share_count,omitempty"`
	NamespaceCount int    `yaml:"namespace_count,omitempty"`
	Cluster        string `yaml:"cluster,omitempty"`
	EffectiveSLA   string `yaml:"effective_sla,omitempty"`
}

// NASNamespaceConfig represents a NAS namespace.
type NASNamespaceConfig struct {
	Name         string `yaml:"name"`
	ID           string `yaml:"id,omitempty"`
	VendorType   string `yaml:"vendor_type,omitempty"`
	Cluster      string `yaml:"cluster,omitempty"`
	EffectiveSLA string `yaml:"effective_sla,omitempty"`
}

// ClusterNodeConfig represents an individual cluster node.
type ClusterNodeConfig struct {
	ID             string `yaml:"id,omitempty"`
	Hostname       string `yaml:"hostname,omitempty"`
	IPAddress      string `yaml:"ip_address,omitempty"`
	Status         string `yaml:"status,omitempty"`
	SubStatus      string `yaml:"sub_status,omitempty"`
	Classification string `yaml:"classification,omitempty"`
	Role           string `yaml:"role,omitempty"`
	HardwareHealth string `yaml:"hardware_health,omitempty"`
}

// ClusterDiskConfig represents an individual disk.
type ClusterDiskConfig struct {
	ID         string `yaml:"id,omitempty"`
	NodeID     string `yaml:"node_id,omitempty"`
	Path       string `yaml:"path,omitempty"`
	Status     string `yaml:"status,omitempty"`
	RaidType   string `yaml:"raid_type,omitempty"`
	RaidStatus string `yaml:"raid_status,omitempty"`
	DiskMode   string `yaml:"disk_mode,omitempty"`
	DiskType   string `yaml:"disk_type,omitempty"`
}

// ClusterMetricConfig represents storage capacity and data reduction metrics.
type ClusterMetricConfig struct {
	TotalCapacity           int64  `yaml:"total_capacity,omitempty"`
	UsedCapacity            int64  `yaml:"used_capacity,omitempty"`
	AvailableCapacity       int64  `yaml:"available_capacity,omitempty"`
	SnapshotCapacity        int64  `yaml:"snapshot_capacity,omitempty"`
	LiveMountCapacity       int64  `yaml:"live_mount_capacity,omitempty"`
	MiscellaneousCapacity   int64  `yaml:"miscellaneous_capacity,omitempty"`
	PendingSnapshotCapacity int64  `yaml:"pending_snapshot_capacity,omitempty"`
	CDPCapacity             int64  `yaml:"cdp_capacity,omitempty"`
	IngestedSnapshotStorage int64  `yaml:"ingested_snapshot_storage,omitempty"`
	PhysicalSnapshotStorage int64  `yaml:"physical_snapshot_storage,omitempty"`
	IngestedArchivalStorage int64  `yaml:"ingested_archival_storage,omitempty"`
	PhysicalArchivalStorage int64  `yaml:"physical_archival_storage,omitempty"`
	AverageDailyGrowth      int64  `yaml:"average_daily_growth,omitempty"`
	ImmutabilityOverhead    int64  `yaml:"immutability_overhead,omitempty"`
	LastUpdateTime          string `yaml:"last_update_time,omitempty"`
}

// ClusterConfig represents a connected Rubrik cluster.
type ClusterConfig struct {
	ID           string               `yaml:"id"`
	Name         string               `yaml:"name"`
	Version      string               `yaml:"version,omitempty"`
	APIVersion   string               `yaml:"api_version,omitempty"`
	Status       string               `yaml:"status,omitempty"`
	SubStatus    string               `yaml:"sub_status,omitempty"`
	Connectivity string               `yaml:"connectivity,omitempty"`
	Metric       *ClusterMetricConfig `yaml:"metric,omitempty"`
	Nodes        []ClusterNodeConfig  `yaml:"nodes,omitempty"`
	Disks        []ClusterDiskConfig  `yaml:"disks,omitempty"`
}

// TargetMappingConfig represents an archival/replication storage target configuration.
type TargetMappingConfig struct {
	ID            string   `yaml:"id,omitempty"`
	Name          string   `yaml:"name"`
	TargetType    string   `yaml:"target_type,omitempty"`
	Targets       []string `yaml:"targets,omitempty"`
	ConsumedBytes int64    `yaml:"consumed_bytes,omitempty"`
}

// ConfigDump is the root serialized YAML document containing full Rubrik configuration.
type ConfigDump struct {
	SchemaVersion  string                  `yaml:"schema_version"`
	GeneratedAt    string                  `yaml:"generated_at,omitempty"`
	Clusters       []ClusterConfig         `yaml:"clusters"`
	SLAPolicies    []SLAConfig             `yaml:"sla_policies"`
	Filesets       []FilesetTemplateConfig `yaml:"filesets,omitempty"`
	NASShares      []NASShareConfig        `yaml:"nas_shares,omitempty"`
	NASSystems     []NASSystemConfig       `yaml:"nas_systems,omitempty"`
	NASNamespaces  []NASNamespaceConfig    `yaml:"nas_namespaces,omitempty"`
	TargetMappings []TargetMappingConfig   `yaml:"target_mappings,omitempty"`
}

func filterByCluster[T any](items []T, clusterOf func(T) string, clusterName string) []T {
	var out []T
	for _, item := range items {
		if c := clusterOf(item); c == "" || strings.EqualFold(c, clusterName) {
			out = append(out, item)
		}
	}
	return out
}

// FilterConfigDumpByCluster filters dump elements to those belonging to clusterName or global.
func FilterConfigDumpByCluster(dump ConfigDump, clusterName string) ConfigDump {
	clusterName = strings.TrimSpace(clusterName)
	if clusterName == "" || clusterName == "%" || clusterName == "*" {
		return dump
	}

	filtered := ConfigDump{
		SchemaVersion:  dump.SchemaVersion,
		GeneratedAt:    dump.GeneratedAt,
		NASShares:      filterByCluster(dump.NASShares, func(s NASShareConfig) string { return s.Cluster }, clusterName),
		NASSystems:     filterByCluster(dump.NASSystems, func(s NASSystemConfig) string { return s.Cluster }, clusterName),
		NASNamespaces:  filterByCluster(dump.NASNamespaces, func(n NASNamespaceConfig) string { return n.Cluster }, clusterName),
		TargetMappings: append([]TargetMappingConfig(nil), dump.TargetMappings...),
	}

	for _, c := range dump.Clusters {
		if strings.EqualFold(c.Name, clusterName) || (c.ID != "" && strings.EqualFold(c.ID, clusterName)) {
			filtered.Clusters = append(filtered.Clusters, c)
		}
	}

	for _, p := range dump.SLAPolicies {
		if p.Cluster != "" && !strings.EqualFold(p.Cluster, clusterName) && !strings.EqualFold(p.Kind, "global") {
			continue
		}
		policyCopy := p
		policyCopy.Assignments = filterByCluster(p.Assignments, func(a SLAAssignmentConfig) string { return a.Cluster }, clusterName)
		filtered.SLAPolicies = append(filtered.SLAPolicies, policyCopy)
	}

	for _, f := range dump.Filesets {
		if f.Cluster != "" && !strings.EqualFold(f.Cluster, clusterName) {
			continue
		}
		filesetCopy := f
		filesetCopy.Instances = filterByCluster(f.Instances, func(inst FilesetInstanceConfig) string { return inst.Cluster }, clusterName)
		filtered.Filesets = append(filtered.Filesets, filesetCopy)
	}

	return filtered
}

func applyClusterHealthConfig(cfg *ClusterConfig, h HealthInfo) {
	cfg.Status = h.OverallStatus
	cfg.Connectivity = h.Connectivity
	cfg.Nodes = make([]ClusterNodeConfig, 0, len(h.Nodes))
	for _, n := range h.Nodes {
		cfg.Nodes = append(cfg.Nodes, ClusterNodeConfig{
			ID:             n.ID,
			Hostname:       n.Hostname,
			IPAddress:      n.IPAddress,
			Status:         n.Status,
			SubStatus:      n.SubStatus,
			Classification: n.Classification,
			Role:           n.Role,
			HardwareHealth: n.HardwareHealth,
		})
	}
	slices.SortFunc(cfg.Nodes, func(a, b ClusterNodeConfig) int {
		return compareFold(a.Hostname, b.Hostname)
	})
	cfg.Disks = make([]ClusterDiskConfig, 0, len(h.Disks))
	for _, d := range h.Disks {
		cfg.Disks = append(cfg.Disks, ClusterDiskConfig{
			ID:         d.ID,
			NodeID:     d.NodeID,
			Path:       d.Path,
			Status:     d.Status,
			RaidType:   d.RaidType,
			RaidStatus: d.RaidStatus,
			DiskMode:   d.DiskMode,
			DiskType:   d.DiskType,
		})
	}
	slices.SortFunc(cfg.Disks, func(a, b ClusterDiskConfig) int {
		if c := cmp.Compare(a.NodeID, b.NodeID); c != 0 {
			return c
		}
		return cmp.Compare(a.Path, b.Path)
	})
}

//nolint:ireturn // generic helper returns the caller-selected concrete cluster metadata struct
func lookupClusterEntry[T HealthInfo | DFInfo](index map[string]T, name, id string) (T, bool) {
	if value, ok := index[strings.ToLower(name)]; ok {
		return value, true
	}
	if id != "" {
		value, ok := index[strings.ToLower(id)]
		return value, ok
	}
	var zero T
	return zero, false
}

func BuildClusterConfigs(infos []ClusterInfo, healths []HealthInfo, dfs []DFInfo) []ClusterConfig {
	healthMap := make(map[string]HealthInfo, len(healths))
	for _, h := range healths {
		healthMap[strings.ToLower(h.ClusterName)] = h
		if h.ClusterID != "" {
			healthMap[strings.ToLower(h.ClusterID)] = h
		}
	}
	dfMap := make(map[string]DFInfo, len(dfs))
	for _, df := range dfs {
		dfMap[strings.ToLower(df.ClusterName)] = df
		if df.ClusterID != "" {
			dfMap[strings.ToLower(df.ClusterID)] = df
		}
	}

	configs := make([]ClusterConfig, 0, len(infos))
	for _, info := range infos {
		cfg := ClusterConfig{
			ID:         info.ClusterID,
			Name:       info.ClusterName,
			Version:    info.SoftwareVersion,
			APIVersion: info.APIVersion,
		}
		if h, ok := lookupClusterEntry(healthMap, info.ClusterName, info.ClusterID); ok {
			applyClusterHealthConfig(&cfg, h)
		}
		if df, ok := lookupClusterEntry(dfMap, info.ClusterName, info.ClusterID); ok {
			cfg.Metric = &ClusterMetricConfig{
				TotalCapacity:           derefInt64(df.Metric.TotalCapacity),
				UsedCapacity:            derefInt64(df.Metric.UsedCapacity),
				AvailableCapacity:       derefInt64(df.Metric.AvailableCapacity),
				SnapshotCapacity:        derefInt64(df.Metric.SnapshotCapacity),
				LiveMountCapacity:       derefInt64(df.Metric.LiveMountCapacity),
				MiscellaneousCapacity:   derefInt64(df.Metric.MiscellaneousCapacity),
				PendingSnapshotCapacity: derefInt64(df.Metric.PendingSnapshotCapacity),
				CDPCapacity:             derefInt64(df.Metric.CDPCapacity),
				IngestedSnapshotStorage: derefInt64(df.Metric.IngestedSnapshotStorage),
				PhysicalSnapshotStorage: derefInt64(df.Metric.PhysicalSnapshotStorage),
				IngestedArchivalStorage: derefInt64(df.Metric.IngestedArchivalStorage),
				PhysicalArchivalStorage: derefInt64(df.Metric.PhysicalArchivalStorage),
				AverageDailyGrowth:      derefInt64(df.Metric.AverageDailyGrowth),
				ImmutabilityOverhead:    derefInt64(df.Metric.ImmutabilityOverhead),
				LastUpdateTime:          df.Metric.LastUpdateTime,
			}
		}
		configs = append(configs, cfg)
	}

	slices.SortFunc(configs, func(a, b ClusterConfig) int {
		return compareFold(a.Name, b.Name)
	})
	return configs
}

func ConvertSLADetailToConfig(detail SLADetail, assignments []SLAAssignment) SLAConfig {
	kind := "global"
	if strings.TrimSpace(detail.CDMID) != "" {
		kind = "cluster"
	}
	cfg := SLAConfig{
		ID:                detail.ID,
		Name:              detail.Name,
		Kind:              kind,
		Cluster:           detail.Cluster.Name,
		Description:       detail.Description,
		IsDefault:         detail.IsDefault,
		RetentionLocked:   detail.IsRetentionLocked,
		RetentionLockMode: detail.RetentionLockMode,
		ObjectTypes:       slices.Clone(detail.ObjectTypes),
	}
	slices.Sort(cfg.ObjectTypes)

	sched := ConvertSLASnapshotSchedule(detail.SnapshotSchedule)
	if sched != nil {
		cfg.Schedule = sched
	}

	specs := detail.ArchivalSpecs
	if len(specs) == 0 && (detail.ArchivalSpec.LocationName != "" || detail.ArchivalSpec.Threshold != 0) {
		specs = []SLADetailArchivalSpec{detail.ArchivalSpec}
	}
	for _, spec := range specs {
		if spec.LocationName == "" && spec.Threshold == 0 && spec.Storage.Name == "" {
			continue
		}
		freqs := slices.Clone(spec.Frequencies)
		slices.Sort(freqs)
		cfg.ArchivalSpecs = append(cfg.ArchivalSpecs, SLAArchivalSpecConfig{
			LocationName:     spec.LocationName,
			Threshold:        spec.Threshold,
			ThresholdUnit:    spec.ThresholdUnit,
			Frequencies:      freqs,
			StorageName:      spec.Storage.Name,
			StorageType:      spec.Storage.TargetType,
			ColdStorageClass: spec.Tier.ColdStorageClass,
			InstantTiering:   spec.Tier.InstantTiering,
		})
	}
	slices.SortFunc(cfg.ArchivalSpecs, func(a, b SLAArchivalSpecConfig) int {
		return cmp.Compare(a.LocationName, b.LocationName)
	})

	for _, rep := range detail.ReplicationSpecs {
		cfg.ReplicationSpecs = append(cfg.ReplicationSpecs, SLAReplicationConfig{
			ClusterName:   rep.Cluster.Name,
			Retention:     FormatDuration(rep.Retention.Duration, rep.Retention.Unit),
			TargetMapping: rep.TargetMapping.Name,
			AWSAccount:    rep.AWSTarget.AccountName,
			AWSRegion:     rep.AWSTarget.Region,
			AzureRegion:   rep.AzureTarget.Region,
		})
	}
	slices.SortFunc(cfg.ReplicationSpecs, func(a, b SLAReplicationConfig) int {
		return cmp.Compare(a.ClusterName, b.ClusterName)
	})

	for _, a := range assignments {
		cfg.Assignments = append(cfg.Assignments, SLAAssignmentConfig{
			Kind:              a.Kind,
			Template:          a.Template,
			Instance:          a.Instance,
			Include:           a.Include,
			TargetHost:        a.TargetHost,
			Path:              a.Path,
			Host:              a.Host,
			ShareType:         a.ShareType,
			Cluster:           a.Cluster,
			ConfiguredSLAName: a.ConfiguredSLAName,
			EffectiveSLAName:  a.EffectiveSLAName,
			SVM:               a.SVM,
			Volume:            a.Volume,
		})
	}
	slices.SortFunc(cfg.Assignments, func(a, b SLAAssignmentConfig) int {
		if cmp := compareFold(a.TargetHost, b.TargetHost); cmp != 0 {
			return cmp
		}
		if cmp := compareFold(a.Path, b.Path); cmp != 0 {
			return cmp
		}
		return compareFold(a.Instance, b.Instance)
	})

	return cfg
}

func ConvertSLASnapshotSchedule(sched SLASnapshotSchedule) *SLAScheduleConfig {
	cfg := &SLAScheduleConfig{}
	hasAny := false

	checkPeriod := func(p SLASchedulePeriod) string {
		if p.BasicSchedule.Frequency != 0 || p.BasicSchedule.Retention != 0 {
			hasAny = true
			return fmt.Sprintf("every %d: keep %d %s", p.BasicSchedule.Frequency, p.BasicSchedule.Retention, p.BasicSchedule.RetentionUnit)
		}
		return ""
	}

	cfg.Minute = checkPeriod(sched.Minute)
	cfg.Hourly = checkPeriod(sched.Hourly)
	cfg.Daily = checkPeriod(sched.Daily)
	cfg.Weekly = checkPeriod(sched.Weekly)
	cfg.Monthly = checkPeriod(sched.Monthly)
	cfg.Quarterly = checkPeriod(sched.Quarterly)
	cfg.Yearly = checkPeriod(sched.Yearly)

	if !hasAny {
		return nil
	}
	return cfg
}

type detailedFilesetTemplateGQL struct {
	Name          string                `json:"name"`
	Includes      []string              `json:"includes"`
	ShareType     string                `json:"shareType"`
	OSType        string                `json:"osType"`
	Cluster       struct{ Name string } `json:"cluster"`
	ConfiguredSLA struct{ Name string } `json:"configuredSlaDomain"`
	EffectiveSLA  struct{ Name string } `json:"effectiveSlaDomain"`
	Descendants   struct {
		Nodes []struct {
			Name          string                `json:"name"`
			PhysicalPath  []FilesetPath         `json:"physicalPath"`
			ConfiguredSLA struct{ Name string } `json:"configuredSlaDomain"`
			EffectiveSLA  struct{ Name string } `json:"effectiveSlaDomain"`
			Cluster       struct{ Name string } `json:"cluster"`
		} `json:"nodes"`
		PageInfo struct {
			HasNextPage bool `json:"hasNextPage"`
		} `json:"pageInfo"`
	} `json:"descendantConnection"`
}

func convertDetailedFilesetTemplate(node detailedFilesetTemplateGQL) (FilesetTemplateConfig, error) {
	if node.Descendants.PageInfo.HasNextPage {
		return FilesetTemplateConfig{}, fmt.Errorf("RSC fileset template %q descendant inventory is truncated", node.Name)
	}
	includes := slices.Clone(node.Includes)
	slices.Sort(includes)
	t := FilesetTemplateConfig{
		Name:          node.Name,
		ShareType:     node.ShareType,
		OSType:        node.OSType,
		Cluster:       node.Cluster.Name,
		Includes:      includes,
		ConfiguredSLA: node.ConfiguredSLA.Name,
		EffectiveSLA:  node.EffectiveSLA.Name,
		Instances:     make([]FilesetInstanceConfig, 0, len(node.Descendants.Nodes)),
	}
	for _, d := range node.Descendants.Nodes {
		paths := make([]string, 0, len(d.PhysicalPath))
		for _, p := range d.PhysicalPath {
			if p.Name != "" {
				paths = append(paths, p.Name)
			}
		}
		slices.Sort(paths)
		t.Instances = append(t.Instances, FilesetInstanceConfig{
			Name:          d.Name,
			Cluster:       d.Cluster.Name,
			PhysicalPaths: paths,
			ConfiguredSLA: d.ConfiguredSLA.Name,
			EffectiveSLA:  d.EffectiveSLA.Name,
		})
	}
	slices.SortFunc(t.Instances, func(a, b FilesetInstanceConfig) int {
		return compareFold(a.Name, b.Name)
	})
	return t, nil
}

func appendDetailedFilesetTemplates(dst []FilesetTemplateConfig, nodes []detailedFilesetTemplateGQL) ([]FilesetTemplateConfig, error) {
	for _, node := range nodes {
		template, err := convertDetailedFilesetTemplate(node)
		if err != nil {
			return nil, err
		}
		dst = append(dst, template)
	}
	return dst, nil
}

func fetchFilesetTemplatesForRoot(ctx context.Context, client *http.Client, endpoint, root string) ([]FilesetTemplateConfig, error) {
	const queryTemplate = `query OpsctlFilesetTemplatesDetailed($after: String) { filesetTemplates(hostRoot: %s, first: 100, after: $after) { nodes { name includes shareType osType cluster { name } configuredSlaDomain { name } effectiveSlaDomain { name } descendantConnection(first: 100) { nodes { name physicalPath { name } configuredSlaDomain { name } effectiveSlaDomain { name } cluster { name } } pageInfo { hasNextPage } } } pageInfo { endCursor hasNextPage } } }`
	query := fmt.Sprintf(queryTemplate, root)
	var templates []FilesetTemplateConfig
	var after *string
	seenCursors := make(map[string]bool)
	for pages := 0; ; pages++ {
		if pages >= maxBoundedPages {
			return nil, errors.New("RSC fileset template pagination exceeded page limit")
		}
		var response struct {
			Data struct {
				Filesets struct {
					Nodes    []detailedFilesetTemplateGQL `json:"nodes"`
					PageInfo struct {
						EndCursor   *string `json:"endCursor"`
						HasNextPage bool    `json:"hasNextPage"`
					} `json:"pageInfo"`
				} `json:"filesetTemplates"`
			} `json:"data"`
		}
		if _, _, err := request(ctx, client, endpoint, query, map[string]any{"after": after}, &response, slaRetryAttempts); err != nil {
			if IsNotFoundError(err) {
				return templates, nil
			}
			return nil, err
		}
		var err error
		templates, err = appendDetailedFilesetTemplates(templates, response.Data.Filesets.Nodes)
		if err != nil {
			return nil, err
		}
		pageInfo := response.Data.Filesets.PageInfo
		next, more, err := advanceCursor(seenCursors, pageInfo.HasNextPage, pageInfo.EndCursor, "fileset template")
		if err != nil {
			return nil, err
		}
		if !more {
			return templates, nil
		}
		after = next
	}
}

func FetchFilesetTemplatesDetailed(ctx context.Context, client *http.Client, endpoint string) ([]FilesetTemplateConfig, error) {
	roots := []string{FilesetHostRootWindows, FilesetHostRootLinux, FilesetHostRootNAS}
	templates, err := runBoundedWorkers(ctx, roots, len(roots), func(ctx context.Context, root string) ([]FilesetTemplateConfig, error) {
		return fetchFilesetTemplatesForRoot(ctx, client, endpoint, root)
	})
	if err != nil {
		return nil, err
	}
	slices.SortFunc(templates, func(a, b FilesetTemplateConfig) int {
		return compareFold(a.Name, b.Name)
	})
	return templates, nil
}

func compareNASShareConfig(a, b NASShareConfig) int {
	if cmp := compareFold(a.HostAddress, b.HostAddress); cmp != 0 {
		return cmp
	}
	if cmp := compareFold(a.ExportPoint, b.ExportPoint); cmp != 0 {
		return cmp
	}
	return compareFold(a.Name, b.Name)
}

func FetchNASSharesDetailed(ctx context.Context, client *http.Client, endpoint string) ([]NASShareConfig, error) {
	const query = `query OpsctlNASSharesDetailed($after: String) { nasShares(first: 100, after: $after) { nodes { id name exportPoint hostAddress shareType nasSystem { name } primaryFileset { name } cluster { name } configuredSlaDomain { name } effectiveSlaDomain { name } } pageInfo { endCursor hasNextPage } } }`
	var shares []NASShareConfig
	var after *string
	seenCursors := make(map[string]bool)

	for pages := 0; ; pages++ {
		if pages >= maxBoundedPages {
			return nil, errors.New("RSC NAS share detail pagination exceeded page limit")
		}
		var response struct {
			Data struct {
				NASShares struct {
					Nodes []struct {
						ID             string                `json:"id"`
						Name           string                `json:"name"`
						ExportPoint    string                `json:"exportPoint"`
						HostAddress    string                `json:"hostAddress"`
						ShareType      string                `json:"shareType"`
						NASSystem      struct{ Name string } `json:"nasSystem"`
						PrimaryFileset struct{ Name string } `json:"primaryFileset"`
						Cluster        struct{ Name string } `json:"cluster"`
						ConfiguredSLA  struct{ Name string } `json:"configuredSlaDomain"`
						EffectiveSLA   struct{ Name string } `json:"effectiveSlaDomain"`
					} `json:"nodes"`
					PageInfo struct {
						EndCursor   *string `json:"endCursor"`
						HasNextPage bool    `json:"hasNextPage"`
					} `json:"pageInfo"`
				} `json:"nasShares"`
			} `json:"data"`
		}
		if _, _, err := request(ctx, client, endpoint, query, map[string]any{"after": after}, &response, slaRetryAttempts); err != nil {
			if IsNotFoundError(err) {
				break
			}
			return nil, err
		}
		for _, s := range response.Data.NASShares.Nodes {
			shares = append(shares, NASShareConfig{
				Name:           s.Name,
				ID:             s.ID,
				ExportPoint:    s.ExportPoint,
				HostAddress:    s.HostAddress,
				ShareType:      s.ShareType,
				NASSystem:      s.NASSystem.Name,
				PrimaryFileset: s.PrimaryFileset.Name,
				Cluster:        s.Cluster.Name,
				ConfiguredSLA:  s.ConfiguredSLA.Name,
				EffectiveSLA:   s.EffectiveSLA.Name,
			})
		}
		pageInfo := response.Data.NASShares.PageInfo
		next, more, err := advanceCursor(seenCursors, pageInfo.HasNextPage, pageInfo.EndCursor, "NAS share detail")
		if err != nil {
			return nil, err
		}
		if !more {
			break
		}
		after = next
	}

	slices.SortFunc(shares, compareNASShareConfig)
	return shares, nil
}

type nasSystemGQLNode struct {
	Name           string                `json:"name"`
	ID             string                `json:"id"`
	VendorType     string                `json:"vendorType"`
	ShareCount     int                   `json:"shareCount"`
	NamespaceCount int                   `json:"namespaceCount"`
	Cluster        struct{ Name string } `json:"cluster"`
	EffectiveSLA   FilesetSLA            `json:"effectiveSlaDomain"`
}

type nasNamespaceGQLNode struct {
	Name         string                `json:"name"`
	ID           string                `json:"id"`
	VendorType   string                `json:"vendorType"`
	Cluster      struct{ Name string } `json:"cluster"`
	EffectiveSLA FilesetSLA            `json:"effectiveSlaDomain"`
}

func fetchAllNASSystems(ctx context.Context, client *http.Client, endpoint string) ([]nasSystemGQLNode, error) {
	const query = `query OpsctlNASSystems($after: String) { nasSystems(first: 100, after: $after) { nodes { name id vendorType shareCount namespaceCount cluster { name } effectiveSlaDomain { id name } } pageInfo { endCursor hasNextPage } } }`
	var systems []nasSystemGQLNode
	var after *string
	seenCursors := make(map[string]bool)
	for pages := 0; ; pages++ {
		if pages >= maxBoundedPages {
			return nil, errors.New("RSC NAS system pagination exceeded page limit")
		}
		var response struct {
			Data struct {
				NASSystems struct {
					Nodes    []nasSystemGQLNode `json:"nodes"`
					PageInfo struct {
						EndCursor   *string `json:"endCursor"`
						HasNextPage bool    `json:"hasNextPage"`
					} `json:"pageInfo"`
				} `json:"nasSystems"`
			} `json:"data"`
		}
		if _, _, err := request(ctx, client, endpoint, query, map[string]any{"after": after}, &response, slaRetryAttempts); err != nil {
			if IsNotFoundError(err) {
				return systems, nil
			}
			return nil, err
		}
		systems = append(systems, response.Data.NASSystems.Nodes...)
		pageInfo := response.Data.NASSystems.PageInfo
		next, more, err := advanceCursor(seenCursors, pageInfo.HasNextPage, pageInfo.EndCursor, "NAS system")
		if err != nil {
			return nil, err
		}
		if !more {
			return systems, nil
		}
		after = next
	}
}

func fetchAllNASNamespaces(ctx context.Context, client *http.Client, endpoint string) ([]nasNamespaceGQLNode, error) {
	const query = `query OpsctlNASNamespaces($after: String) { nasNamespaces(first: 100, after: $after) { nodes { name id vendorType cluster { name } effectiveSlaDomain { id name } } pageInfo { endCursor hasNextPage } } }`
	var namespaces []nasNamespaceGQLNode
	var after *string
	seenCursors := make(map[string]bool)
	for pages := 0; ; pages++ {
		if pages >= maxBoundedPages {
			return nil, errors.New("RSC NAS namespace pagination exceeded page limit")
		}
		var response struct {
			Data struct {
				NASNamespaces struct {
					Nodes    []nasNamespaceGQLNode `json:"nodes"`
					PageInfo struct {
						EndCursor   *string `json:"endCursor"`
						HasNextPage bool    `json:"hasNextPage"`
					} `json:"pageInfo"`
				} `json:"nasNamespaces"`
			} `json:"data"`
		}
		if _, _, err := request(ctx, client, endpoint, query, map[string]any{"after": after}, &response, slaRetryAttempts); err != nil {
			if IsNotFoundError(err) {
				return namespaces, nil
			}
			return nil, err
		}
		namespaces = append(namespaces, response.Data.NASNamespaces.Nodes...)
		pageInfo := response.Data.NASNamespaces.PageInfo
		next, more, err := advanceCursor(seenCursors, pageInfo.HasNextPage, pageInfo.EndCursor, "NAS namespace")
		if err != nil {
			return nil, err
		}
		if !more {
			return namespaces, nil
		}
		after = next
	}
}

func FetchNASObjectsDetailed(ctx context.Context, client *http.Client, endpoint string) ([]NASSystemConfig, []NASNamespaceConfig, error) {
	var rawSystems []nasSystemGQLNode
	var rawNamespaces []nasNamespaceGQLNode
	tasks := []func(context.Context) error{
		func(ctx context.Context) error {
			var err error
			rawSystems, err = fetchAllNASSystems(ctx, client, endpoint)
			return err
		},
		func(ctx context.Context) error {
			var err error
			rawNamespaces, err = fetchAllNASNamespaces(ctx, client, endpoint)
			return err
		},
	}
	if _, err := runBoundedWorkers(ctx, tasks, len(tasks), func(ctx context.Context, task func(context.Context) error) ([]struct{}, error) {
		return nil, task(ctx)
	}); err != nil {
		return nil, nil, err
	}

	systems := make([]NASSystemConfig, 0, len(rawSystems))
	for _, sys := range rawSystems {
		systems = append(systems, NASSystemConfig{
			Name:           sys.Name,
			ID:             sys.ID,
			VendorType:     sys.VendorType,
			ShareCount:     sys.ShareCount,
			NamespaceCount: sys.NamespaceCount,
			Cluster:        sys.Cluster.Name,
			EffectiveSLA:   sys.EffectiveSLA.Name,
		})
	}
	slices.SortFunc(systems, func(a, b NASSystemConfig) int {
		return compareFold(a.Name, b.Name)
	})

	namespaces := make([]NASNamespaceConfig, 0, len(rawNamespaces))
	for _, ns := range rawNamespaces {
		namespaces = append(namespaces, NASNamespaceConfig{
			Name:         ns.Name,
			ID:           ns.ID,
			VendorType:   ns.VendorType,
			Cluster:      ns.Cluster.Name,
			EffectiveSLA: ns.EffectiveSLA.Name,
		})
	}
	slices.SortFunc(namespaces, func(a, b NASNamespaceConfig) int {
		return compareFold(a.Name, b.Name)
	})

	return systems, namespaces, nil
}

// SerializeConfigYAML serializes ConfigDump into git-diff friendly YAML format.
func SerializeConfigYAML(dump ConfigDump) ([]byte, error) {
	const yamlIndentSpaces = 2
	dump = StableConfig(dump)
	var buf bytes.Buffer
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(yamlIndentSpaces)
	if err := enc.Encode(dump); err != nil {
		return nil, fmt.Errorf("encode RSC config YAML: %w", err)
	}
	return buf.Bytes(), nil
}
