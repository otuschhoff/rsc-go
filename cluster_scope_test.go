package rsc

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestServiceAccountAllowsOmittedName(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if req.URL.Path == "/api/client_token" {
			_ = json.NewEncoder(w).Encode(map[string]string{"access_token": "eyJhbGciOiJub25lIiwidHlwIjoiSldUIn0.eyJleHAiOjQxMDI0NDQ4MDB9.", "client_id": "client-1"})
			return
		}
		_, _ = io.WriteString(w, `{"data":{"ok":true}}`)
	}))
	defer server.Close()
	content, err := json.Marshal(map[string]string{
		"client_id":        "client-1",
		"client_secret":    "fixture-secret",
		"access_token_uri": server.URL + "/api/client_token",
	})
	if err != nil {
		t.Fatal(err)
	}
	client, err := NewServiceAccountJSON(content, "")
	if err != nil {
		t.Fatalf("NewServiceAccountJSON without name failed: %v", err)
	}
	var response struct {
		Data struct{ OK bool }
	}
	if err := client.GraphQL(t.Context(), "query Check { ok }", nil, &response); err != nil || !response.Data.OK {
		t.Fatalf("query failed: %v response=%+v", err, response)
	}
}

func TestValidationAndHelperExports(t *testing.T) {
	if !ValidUUID("11111111-1111-1111-1111-111111111111") || ValidUUID("00000000-0000-0000-0000-000000000000") || ValidUUID("11111111-1111-1111-1111-11111111111A") || ValidUUID("not-a-uuid") {
		t.Fatal("ValidUUID mismatch")
	}
	if !ValidObjectID("cluster-1") || ValidObjectID("") || ValidObjectID("bad id") || ValidObjectID(strings.Repeat("a", 129)) {
		t.Fatal("ValidObjectID mismatch")
	}
	if !ValidClusterName("lab-cluster") || ValidClusterName("") || ValidClusterName(" lab") || ValidClusterName("lab*") || ValidClusterName("lab%") {
		t.Fatal("ValidClusterName mismatch")
	}
	if len(ActiveBackupStatusFilters()) != 3 {
		t.Fatal("active backup status filters mismatch")
	}
	sla := FilesetSLAUnprotected
	original := []FilesetInventoryObject{{ID: "obj-1", ClusterID: "cluster-1", Root: FilesetHostRootWindows, EffectiveSLAID: &sla}}
	cloned := CloneFilesetInventory(original)
	*cloned[0].EffectiveSLAID = "mutated"
	if *original[0].EffectiveSLAID != FilesetSLAUnprotected {
		t.Fatal("CloneFilesetInventory did not deep-copy EffectiveSLAID")
	}
	sample := NodeStats{Time: "2026-11-03T12:30:00+02:00"}
	stamp, err := sample.Timestamp()
	if err != nil || !stamp.Equal(time.Date(2026, 11, 3, 10, 30, 0, 0, time.UTC)) || stamp.Location() != time.UTC {
		t.Fatalf("NodeStats.Timestamp mismatch: %v %v", stamp, err)
	}
	if _, err := (NodeStats{Time: "not-a-time"}).Timestamp(); err == nil {
		t.Fatal("invalid NodeStats timestamp accepted")
	}
}

func TestClassifyError(t *testing.T) {
	for _, test := range []struct {
		name string
		err  error
		want ErrorKind
	}{
		{"nil", nil, ErrorKindNone},
		{"canceled", context.Canceled, ErrorKindCancelled},
		{"deadline", context.DeadlineExceeded, ErrorKindTimeout},
		{"incomplete_cluster", ErrIncompleteCluster, ErrorKindInvalid},
		{"incomplete_inventory", ErrIncompleteInventory, ErrorKindInvalid},
		{"incomplete_node_stats", ErrIncompleteNodeStats, ErrorKindInvalid},
		{"monitoring_denied", &BackupMonitoringError{Code: ErrBackupMonitoringDenied}, ErrorKindDenied},
		{"monitoring_limit", &BackupMonitoringError{Code: ErrBackupMonitoringLimit}, ErrorKindInvalid},
		{"http_401", &RequestError{StatusCode: http.StatusUnauthorized, Err: errors.New("denied")}, ErrorKindDenied},
		{"http_403", &RequestError{StatusCode: http.StatusForbidden, Err: errors.New("denied")}, ErrorKindDenied},
		{"http_429", &RequestError{StatusCode: http.StatusTooManyRequests, Err: errors.New("rate")}, ErrorKindTransient},
		{"http_503", &RequestError{StatusCode: http.StatusServiceUnavailable, Err: errors.New("down")}, ErrorKindTransient},
		{"http_400", &RequestError{StatusCode: http.StatusBadRequest, Err: errors.New("bad")}, ErrorKindPermanent},
		{"transport_net", &RequestError{StatusCode: 0, Err: &net.DNSError{IsTimeout: true}}, ErrorKindTransient},
		{"transport_unknown", &RequestError{StatusCode: 0, Err: errors.New("token")}, ErrorKindTransport},
		{"generic", errors.New("boom"), ErrorKindPermanent},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := ClassifyError(test.err); got != test.want {
				t.Fatalf("ClassifyError(%v) = %q, want %q", test.err, got, test.want)
			}
		})
	}
}

func TestClusterScopeOperations(t *testing.T) {
	var lastQuery atomic.Value
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		var payload struct {
			Query string `json:"query"`
		}
		_ = json.NewDecoder(req.Body).Decode(&payload)
		lastQuery.Store(payload.Query)
		switch {
		case strings.Contains(payload.Query, "OpsctlRSCInfo"):
			_, _ = io.WriteString(w, `{"data":{"clusterConnection":{"nodes":[{"id":"cluster-1","name":"lab","version":"9.0"}]}}}`)
		case strings.Contains(payload.Query, "OpsctlRSCHealth"):
			_, _ = io.WriteString(w, `{"data":{"clusterConnection":{"nodes":[{"id":"cluster-1","name":"lab","status":"OK","passesConnectivityCheck":true}]}}}`)
		case strings.Contains(payload.Query, "OpsctlRSCDF"):
			_, _ = io.WriteString(w, `{"data":{"clusterConnection":{"nodes":[{"id":"cluster-1","name":"lab","metric":{"totalCapacity":100}}]}}}`)
		case strings.Contains(payload.Query, "RSCNodeStats"):
			_, _ = io.WriteString(w, `{"data":{"clusterConnection":{"nodes":[{"id":"cluster-1","name":"lab","clusterNodeStats":[{"clusterId":"cluster-1","nodeId":"node-1","time":"2026-11-03T10:30:00Z","cpuStat":10}]}],"pageInfo":{"hasNextPage":false}}}}`)
		case strings.Contains(payload.Query, "RSCTypeIntrospection"):
			_, _ = io.WriteString(w, `{"data":{"t0":{"name":"ActivitySeries"},"t1":{"name":"ActivitySeriesFilter"}}}`)
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer server.Close()

	client, err := NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	// Missing deadline must fail closed
	if _, checkErr := client.CheckClusterVisibility(t.Context(), 100); !errors.Is(checkErr, ErrIncompleteCluster) {
		t.Fatalf("missing deadline accepted: %v", checkErr)
	}
	count, err := client.CheckClusterVisibility(ctx, 100)
	if err != nil || count != 1 {
		t.Fatalf("CheckClusterVisibility = %d, %v", count, err)
	}
	if _, checkErr := client.CheckClusterVisibility(ctx, 0); !errors.Is(checkErr, ErrIncompleteCluster) {
		t.Fatalf("zero maxClusters accepted: %v", checkErr)
	}

	scope := ClusterScope{ID: "cluster-1", Name: "lab"}
	info, err := client.ClusterIdentity(ctx, scope)
	queryText, _ := lastQuery.Load().(string)
	if err != nil || info.ClusterID != "cluster-1" || strings.Contains(queryText, "clusterNodeConnection") {
		t.Fatalf("ClusterIdentity = %+v, %v", info, err)
	}
	if _, idErr := client.ClusterIdentity(ctx, ClusterScope{ID: "other", Name: "lab"}); !errors.Is(idErr, ErrIncompleteCluster) {
		t.Fatalf("wrong ID accepted: %v", idErr)
	}

	health, err := client.ClusterHealth(ctx, scope)
	if err != nil || health.ClusterID != "cluster-1" || health.OverallStatus != "OK" {
		t.Fatalf("ClusterHealth = %+v, %v", health, err)
	}
	discovered, err := client.ClusterHealth(ctx, ClusterScope{Name: "lab"})
	if err != nil || discovered.ClusterID != "cluster-1" {
		t.Fatalf("ClusterHealth discovery = %+v, %v", discovered, err)
	}

	capInfo, err := client.ClusterCapacity(ctx, scope)
	if err != nil || capInfo.ClusterID != "cluster-1" || capInfo.Metric.TotalCapacity == nil || *capInfo.Metric.TotalCapacity != 100 {
		t.Fatalf("ClusterCapacity = %+v, %v", capInfo, err)
	}

	nodeStats, err := client.ClusterNodeStats(ctx, scope, NodeStatsOptions{MaxPages: 1, MaxSamples: 100})
	if err != nil || nodeStats.ClusterID != "cluster-1" || len(nodeStats.Samples) != 1 {
		t.Fatalf("ClusterNodeStats = %+v, %v", nodeStats, err)
	}

	types, err := client.IntrospectTypes(ctx, []string{"ActivitySeries", "ActivitySeriesFilter"})
	if err != nil || len(types) != 2 || types["ActivitySeries"] == nil || types["ActivitySeriesFilter"] == nil {
		t.Fatalf("IntrospectTypes = %+v, %v", types, err)
	}
	if _, err := client.IntrospectTypes(ctx, []string{"bad name"}); !errors.Is(err, ErrInvalidIntrospection) {
		t.Fatalf("invalid GraphQL type name accepted: %v", err)
	}
	if ClassifyError(ErrInvalidIntrospection) != ErrorKindInvalid {
		t.Fatal("ErrInvalidIntrospection classification mismatch")
	}
}

func TestEmptyClusterResultClassifiesAsIncomplete(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"data":{"clusterConnection":{"nodes":[],"pageInfo":{"hasNextPage":false}}}}`)
	}))
	defer server.Close()
	client, err := NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	scope := ClusterScope{ID: "cluster-1", Name: "lab"}
	for _, call := range []error{
		func() error { _, err := client.ClusterIdentity(ctx, scope); return err }(),
		func() error { _, err := client.ClusterHealth(ctx, scope); return err }(),
		func() error { _, err := client.ClusterCapacity(ctx, scope); return err }(),
		func() error {
			_, err := client.ClusterNodeStats(ctx, scope, NodeStatsOptions{MaxPages: 1, MaxSamples: 10})
			return err
		}(),
	} {
		if !errors.Is(call, ErrIncompleteCluster) || ClassifyError(call) != ErrorKindInvalid {
			t.Fatalf("empty cluster error = %v (kind=%q), want ErrIncompleteCluster/%q", call, ClassifyError(call), ErrorKindInvalid)
		}
	}
}

func TestIntrospectTypesMissingAliasFailsClosed(t *testing.T) {
	for _, tc := range []struct {
		name      string
		body      string
		wantError bool
	}{
		{name: "missing_alias", body: `{"data":{}}`, wantError: true},
		{name: "explicit_null_unknown_type", body: `{"data":{"t0":null}}`, wantError: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, tc.body)
			}))
			defer server.Close()
			client, err := NewClient(server.URL, server.Client())
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			got, err := client.IntrospectTypes(ctx, []string{"MissingType"})
			if tc.wantError {
				if !errors.Is(err, ErrInvalidIntrospection) || got != nil {
					t.Fatalf("IntrospectTypes = %#v, %v; want nil, ErrInvalidIntrospection", got, err)
				}
				return
			}
			if err != nil || len(got) != 1 || got["MissingType"] != nil {
				t.Fatalf("IntrospectTypes = %#v, %v; want map with nil entry", got, err)
			}
		})
	}
}

func TestFetchClusterVisibilitySinglePageFailClosed(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"data":{"clusterConnection":{"nodes":[{"id":"cluster-1"}],"pageInfo":{"hasNextPage":true,"endCursor":"c2"}}}}`)
	}))
	defer server.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	count, err := FetchClusterVisibility(ctx, server.Client(), server.URL, 100)
	if !errors.Is(err, ErrIncompleteCluster) || count != 0 || calls.Load() != 1 {
		t.Fatalf("FetchClusterVisibility(hasNextPage=true) = %d, %v, calls=%d; want 0, ErrIncompleteCluster, 1", count, err, calls.Load())
	}
}
