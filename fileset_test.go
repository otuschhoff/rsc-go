package rsc

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestFilterRSCFilesets(t *testing.T) {
	rows := []SLAAssignment{
		{ShareType: "NFS", TargetHost: "lif-a", Host: "other-host", Path: "/data", SVM: "svm1", Volume: "data", SLAID: "sla-1", SLAName: "Daily"},
		{ShareType: "SMB", TargetHost: "lif-b", Path: "/share", SVM: "svm2", Volume: "share", SLAID: "sla-2", SLAName: "Monthly"},
	}
	got := FilterFilesets(rows, FilesetFilters{
		Types: []string{"nfs"}, SLA: "daily", SVM: "svm1", LIFs: []string{"lif-a"}, Volume: "data", TargetPath: "/data",
	})
	if len(got) != 1 || got[0].Volume != "data" {
		t.Fatalf("combined filters = %#v", got)
	}
	if got := FilterFilesets(rows, FilesetFilters{SLA: "sla-2"}); len(got) != 1 || got[0].SLAName != "Monthly" {
		t.Fatalf("SLA ID filter = %#v", got)
	}
}

func TestFilterRSCFilesetsHidesUnknownTypeAndHostByDefault(t *testing.T) {
	rows := []SLAAssignment{
		{ShareType: "", TargetHost: "", Host: "", Path: "uuid-1", SLAID: "sla-1", SLAName: "VMware"},
		{ShareType: "unknown", TargetHost: "unknown", Host: "unknown", Path: "uuid-2", SLAID: "sla-2", SLAName: "VMware"},
		{ShareType: "NFS", TargetHost: "ncl1-1-vs-21.eu.socionext.com", Path: "/fme_ba", SVM: "ncl1-1-vs-20", Volume: "fme_ba_dest", SLAID: "sla-3", SLAName: "NFS_SLA"},
		{ShareType: "NFS", TargetHost: "", Host: "", Path: "/fme_tools", Volume: "fme_tools_dest", SLAID: "sla-4", SLAName: "NFS_SLA"},
		{ShareType: "", TargetHost: "host-only.example.com", Host: "host-only.example.com", Path: "/share", SLAID: "sla-5", SLAName: "SMB_SLA"},
	}

	defaultFiltered := FilterFilesets(rows, FilesetFilters{})
	if len(defaultFiltered) != 3 {
		t.Fatalf("expected 3 rows by default, got %d: %#v", len(defaultFiltered), defaultFiltered)
	}
	for _, r := range defaultFiltered {
		if r.Path == "uuid-1" || r.Path == "uuid-2" {
			t.Fatalf("row with unknown type and host should be hidden: %#v", r)
		}
	}

	allFiltered := FilterFilesets(rows, FilesetFilters{ShowUnknown: true})
	if len(allFiltered) != 5 {
		t.Fatalf("expected 5 rows with showUnknown=true, got %d", len(allFiltered))
	}
}

func TestSplitRSCFilesetPhysicalPath(t *testing.T) {
	include, host, targetPath := SplitFilesetPhysicalPath([]FilesetPath{{Name: "ALL_FILES_NFS"}, {Name: "/fme_app"}, {Name: "ncl1-3-vs-22.eu.socionext.com"}}, nil)
	if include != "ALL_FILES_NFS" || host != "ncl1-3-vs-22.eu.socionext.com" || targetPath != "/fme_app" {
		t.Fatalf("split fileset path = %q/%q/%q", include, host, targetPath)
	}
}

func TestSortRSCFilesetsByTarget(t *testing.T) {
	rows := []SLAAssignment{
		{TargetHost: "host-b", Path: "/z"},
		{TargetHost: "host-a", Path: "/z"},
		{TargetHost: "host-a", Path: "/a"},
		{Host: "host-c", Path: "/a"},
	}
	SortFilesetsByTarget(rows)
	got := []string{FilesetTargetHost(rows[0]) + rows[0].Path, FilesetTargetHost(rows[1]) + rows[1].Path, FilesetTargetHost(rows[2]) + rows[2].Path, FilesetTargetHost(rows[3]) + rows[3].Path}
	want := []string{"host-a/a", "host-a/z", "host-b/z", "host-c/a"}
	for index := range want {
		if got[index] != want[index] {
			t.Fatalf("sorted rows = %#v, want %#v", got, want)
		}
	}
}

func TestNormalizePolicyAssignments(t *testing.T) {
	policy := SLAPolicy{ID: "d50661a3-b4ac-46c2-aa1a-2e102e9417f7", Name: "NFS_DIRECT_ARCHIVE_4d_1y"}
	rows := []SLAAssignment{
		{EffectiveSLAName: "D50661A3-B4AC-46C2-AA1A-2E102E9417F7"},
		{EffectiveSLAName: "Custom_Effective_SLA", ConfiguredSLAName: "Custom_Configured"},
		{Kind: "NAS_FILESET", EffectiveSLAName: "D50661A3-B4AC-46C2-AA1A-2E102E9417F7"},
	}
	normalizePolicyAssignments(rows, policy)
	if rows[0].EffectiveSLAName != policy.Name || rows[0].ConfiguredSLAName != policy.Name || rows[0].SLAName != policy.Name {
		t.Fatalf("row[0] not normalized: %+v", rows[0])
	}
	if rows[1].EffectiveSLAName != "Custom_Effective_SLA" || rows[1].ConfiguredSLAName != "Custom_Configured" || rows[1].SLAName != policy.Name {
		t.Fatalf("row[1] unexpectedly altered: %+v", rows[1])
	}
	if rows[2].EffectiveSLAName != "D50661A3-B4AC-46C2-AA1A-2E102E9417F7" {
		t.Fatalf("NAS_FILESET row should not be overwritten: %+v", rows[2])
	}
}

func TestFetchFilesetsForSLAFetchesEstateInventoryOnce(t *testing.T) {
	var nasCalls, templateCalls, systemCalls, namespaceCalls, protectedCalls atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload struct {
			Query string `json:"query"`
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(payload.Query, "slaDomains"):
			_, _ = w.Write([]byte(`{"data":{"slaDomains":{"nodes":[{"id":"sla-1","name":"Gold_1"},{"id":"sla-2","name":"Gold_2"}],"pageInfo":{"hasNextPage":false}}}}`))
		case strings.Contains(payload.Query, "nasShares"):
			nasCalls.Add(1)
			_, _ = w.Write([]byte(`{"data":{"nasShares":{"nodes":[],"pageInfo":{"hasNextPage":false}}}}`))
		case strings.Contains(payload.Query, "filesetTemplates"):
			templateCalls.Add(1)
			_, _ = w.Write([]byte(`{"data":{"filesetTemplates":{"nodes":[],"pageInfo":{"hasNextPage":false}}}}`))
		case strings.Contains(payload.Query, "protectedObjectsConnection"):
			protectedCalls.Add(1)
			_, _ = w.Write([]byte(`{"data":{"protectedObjectsConnection":{"nodes":[],"pageInfo":{"hasNextPage":false}}}}`))
		case strings.Contains(payload.Query, "nasSystems"):
			systemCalls.Add(1)
			_, _ = w.Write([]byte(`{"data":{"nasSystems":{"nodes":[],"pageInfo":{"hasNextPage":false}}}}`))
		case strings.Contains(payload.Query, "nasNamespaces"):
			namespaceCalls.Add(1)
			_, _ = w.Write([]byte(`{"data":{"nasNamespaces":{"nodes":[],"pageInfo":{"hasNextPage":false}}}}`))
		default:
			http.Error(w, "unexpected query: "+payload.Query, http.StatusBadRequest)
		}
	}))
	defer server.Close()

	if _, err := FetchFilesetsForSLA(context.Background(), server.Client(), server.URL, "Gold_*"); err != nil {
		t.Fatalf("FetchFilesetsForSLA(Gold_*): %v", err)
	}
	if nasCalls.Load() != 1 || templateCalls.Load() != 2 || systemCalls.Load() != 1 || namespaceCalls.Load() != 1 || protectedCalls.Load() != 2 {
		t.Fatalf("calls = nas:%d templates:%d systems:%d namespaces:%d protected:%d, want 1/2/1/1/2",
			nasCalls.Load(), templateCalls.Load(), systemCalls.Load(), namespaceCalls.Load(), protectedCalls.Load())
	}

	nasCalls.Store(0)
	templateCalls.Store(0)
	systemCalls.Store(0)
	namespaceCalls.Store(0)
	protectedCalls.Store(0)
	if _, err := FetchFilesetsForSLA(context.Background(), server.Client(), server.URL, "NoMatch_*"); err != nil {
		t.Fatalf("FetchFilesetsForSLA(NoMatch_*): %v", err)
	}
	if nasCalls.Load() != 0 || templateCalls.Load() != 0 || systemCalls.Load() != 0 || namespaceCalls.Load() != 0 || protectedCalls.Load() != 0 {
		t.Fatalf("unexpected calls for 0 matching policies: nas:%d templates:%d systems:%d namespaces:%d protected:%d",
			nasCalls.Load(), templateCalls.Load(), systemCalls.Load(), namespaceCalls.Load(), protectedCalls.Load())
	}
}

func TestEnrichFilesetsNASSourcesSkipsAmbiguousMatches(t *testing.T) {
	rows := []SLAAssignment{
		{Instance: "/shared", Path: "/shared"},
		{Instance: "/unique", Path: "/unique"},
	}
	sources := []NASSource{
		{Name: "shared", ExportPoint: "/shared", HostAddress: "nas-a.example", ShareType: "NFS"},
		{Name: "shared", ExportPoint: "/shared", HostAddress: "nas-b.example", ShareType: "NFS"},
		{Name: "unique", ExportPoint: "/unique", HostAddress: "nas-c.example", ShareType: "CIFS"},
	}
	enriched := EnrichFilesetsNASSources(rows, sources)
	if enriched[0].Host != "" || enriched[0].ShareType != "" {
		t.Fatalf("ambiguous NAS source was applied: %+v", enriched[0])
	}
	if enriched[1].Host != "nas-c.example" || enriched[1].ShareType != "CIFS" {
		t.Fatalf("unambiguous NAS source was not applied: %+v", enriched[1])
	}
}
