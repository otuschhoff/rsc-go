package rsc

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fixtureTransport func(*http.Request) (*http.Response, error)

func (transport fixtureTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return transport(req)
}

type failLogHandler struct {
	t   *testing.T
	msg string
}

func (failLogHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h failLogHandler) Handle(context.Context, slog.Record) error {
	h.t.Error(h.msg)
	return nil
}
func (h failLogHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h failLogHandler) WithGroup(string) slog.Handler      { return h }

func TestServiceAccountInMemoryConcurrentRequests(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	cache := t.TempDir()
	t.Setenv("RUBRIK_TOKEN_CACHE", "true")
	t.Setenv("RUBRIK_TOKEN_CACHE_DIR", cache)
	t.Setenv("RUBRIK_SERVICEACCOUNT_NAME", "ignored")
	t.Setenv("RUBRIK_SERVICEACCOUNT_CLIENTID", "ignored")
	t.Setenv("RUBRIK_SERVICEACCOUNT_CLIENTSECRET", "ignored")
	t.Setenv("RUBRIK_SERVICEACCOUNT_ACCESSTOKENURI", "https://ignored.invalid/api/client_token")
	t.Setenv("RUBRIK_SERVICEACCOUNT_FILE", "/nonexistent/service-account.json")
	jwt := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"none","typ":"JWT"}`)) + "." +
		base64.RawURLEncoding.EncodeToString(fmt.Appendf(nil, `{"exp":%d}`, time.Now().Add(time.Hour).Unix())) + "."
	var tokens, queries atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if req.URL.Path == "/api/client_token" {
			tokens.Add(1)
			var body map[string]string
			if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
				t.Error(err)
			}
			if body["client_id"] != "client" || body["client_secret"] != "fixture-only-secret" || body["grant_type"] != "client_credentials" {
				t.Error("SDK did not receive the supplied in-memory credentials")
			}
			_ = json.NewEncoder(w).Encode(map[string]string{"access_token": jwt, "client_id": "client"})
			return
		}
		queries.Add(1)
		if req.URL.Path != "/api/graphql" || req.Header.Get("Authorization") != "Bearer "+jwt {
			t.Error("unexpected GraphQL endpoint or authentication")
		}
		_, _ = io.WriteString(w, `{"data":{"ok":true}}`)
	}))
	defer server.Close()
	content, err := json.Marshal(Credentials{
		Name: "test", ClientID: "client", ClientSecret: "fixture-only-secret",
		AccessTokenURI: server.URL + "/api/client_token",
	})
	if err != nil {
		t.Fatal(err)
	}
	client, err := NewServiceAccountJSON(content, "")
	if err != nil {
		t.Fatal(err)
	}
	if tokens.Load() != 0 || queries.Load() != 0 {
		t.Fatal("client construction accessed the network")
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			var response struct {
				Data struct{ OK bool }
			}
			if gqlErr := client.GraphQL(t.Context(), "query Check { ok }", nil, &response); gqlErr != nil || !response.Data.OK {
				t.Errorf("query failed: %v; response=%+v", gqlErr, response)
			}
		})
	}
	wg.Wait()
	if tokens.Load() != 1 || queries.Load() != 8 {
		t.Fatalf("token/API requests = %d/%d, want 1/8", tokens.Load(), queries.Load())
	}
	entries, err := os.ReadDir(cache)
	if err != nil || len(entries) != 0 {
		t.Fatalf("SDK wrote a disk cache: %v; entries=%v", err, entries)
	}
}

func TestClientValidation(t *testing.T) {
	for _, endpoint := range []string{"", "not a URL", "ftp://example.com/graphql", "http://example.com/graphql", "https://user:secret@example.com/graphql", "https://example.com/graphql#fragment", "https://example.com/graphql?token=secret"} {
		if _, err := NewClient(endpoint, http.DefaultClient); err == nil {
			t.Errorf("accepted invalid endpoint %q", endpoint)
		}
	}
	if _, err := NewClient("https://example.com/graphql", nil); err == nil {
		t.Fatal("accepted a nil HTTP client")
	}
	for _, content := range []string{`invalid`, `{}`, `{"access_token":"legacy-token"}`} {
		if _, err := NewServiceAccountJSON([]byte(content), ""); err == nil {
			t.Fatalf("accepted invalid service account %s", content)
		}
	}
	_, _, err := request(t.Context(), http.DefaultClient, "https://example.com/graphql", "query { ok }", nil, nil, 0)
	if err == nil {
		t.Fatal("zero attempts returned success")
	}
}

func TestServiceAccountBlocksTokenRedirects(t *testing.T) {
	var redirected atomic.Int32
	destination := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		redirected.Add(1)
		http.Error(w, "must not receive credentials", http.StatusUnauthorized)
	}))
	defer destination.Close()
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		http.Redirect(w, req, destination.URL+"/api/client_token", http.StatusTemporaryRedirect)
	}))
	defer source.Close()
	client, err := NewServiceAccount(Credentials{
		Name: "test", ClientID: "client", ClientSecret: "fixture-only-secret",
		AccessTokenURI: source.URL + "/api/client_token",
	}, source.URL+"/api/graphql")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := client.GraphQL(ctx, "query Check { ok }", nil, nil); err == nil {
		t.Fatal("redirected token exchange unexpectedly succeeded")
	}
	if redirected.Load() != 0 {
		t.Fatal("token credentials were forwarded through a redirect")
	}
}

func TestRequestRetryClassificationWithJSONErrors(t *testing.T) {
	for _, status := range []int{http.StatusTooManyRequests, http.StatusServiceUnavailable, http.StatusForbidden, http.StatusOK} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			attempts := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				attempts++
				w.Header().Set("Content-Type", "application/json")
				if attempts < 3 {
					w.WriteHeader(status)
					if status == http.StatusOK {
						_, _ = io.WriteString(w, `{"errors":[{"message":"fixture permanent denial"}]}`)
					} else {
						_, _ = io.WriteString(w, `{"message":"fixture error"}`)
					}
					return
				}
				_, _ = io.WriteString(w, `{"data":{"ok":true}}`)
			}))
			defer server.Close()
			var response struct{ Data struct{ OK bool } }
			_, _, err := request(t.Context(), server.Client(), server.URL, "query Check { ok }", nil, &response, slaRetryAttempts)
			if status == http.StatusTooManyRequests || status == http.StatusServiceUnavailable {
				if err != nil || attempts != 3 || !response.Data.OK {
					t.Fatalf("transient JSON failure was not retried: attempts=%d response=%v err=%v", attempts, response, err)
				}
			} else if err == nil || attempts != 1 {
				t.Fatalf("permanent failure was retried or hidden: attempts=%d err=%v", attempts, err)
			}
		})
	}
}

func TestAuthorizedClientPreservesErrorsAndOptions(t *testing.T) {
	denied := errors.New("fixture authorization denied")
	var requests int
	httpClient := &http.Client{Transport: fixtureTransport(func(req *http.Request) (*http.Response, error) {
		requests++
		if req.Header.Get("Authorization") != "" {
			t.Error("SDK added authentication to an application-owned transport")
		}
		if req.Header.Get("User-Agent") != "fixture/1" || req.URL.String() != "https://example.com/custom/graphql" {
			t.Error("SDK changed endpoint or discarded the request options")
		}
		return nil, denied
	})}
	client, err := NewClient("https://example.com/custom/graphql", httpClient)
	if err != nil {
		t.Fatal(err)
	}
	ctx := WithRequestOptions(t.Context(), RequestOptions{UserAgent: "fixture/1"})
	if err := client.GraphQL(ctx, "query Check { ok }", nil, nil); !errors.Is(err, denied) {
		t.Fatalf("authorization error identity lost: %v", err)
	}
	if requests != 1 {
		t.Fatal("custom GraphQL request retried an authorization failure")
	}
	ctx, cancel := context.WithCancel(ctx)
	cancel()
	if err := client.GraphQL(ctx, "query Check { ok }", nil, nil); !errors.Is(err, context.Canceled) || requests != 1 {
		t.Fatalf("canceled request reached transport: requests=%d error=%v", requests, err)
	}
}

func TestClientBlocksRedirects(t *testing.T) {
	var redirected atomic.Int32
	destination := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		redirected.Add(1)
		_, _ = io.WriteString(w, `{"data":{"ok":true}}`)
	}))
	defer destination.Close()
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		http.Redirect(w, req, destination.URL+"/outside", http.StatusTemporaryRedirect)
	}))
	defer source.Close()
	httpClient := source.Client()
	var callerRedirects atomic.Int32
	httpClient.CheckRedirect = func(*http.Request, []*http.Request) error { callerRedirects.Add(1); return nil }
	client, err := NewClient(source.URL+"/api/graphql", httpClient)
	if err != nil {
		t.Fatal(err)
	}
	var response any
	err = client.GraphQL(t.Context(), "query Check { ok }", nil, &response)
	var requestErr *RequestError
	if !errors.As(err, &requestErr) || requestErr.StatusCode != http.StatusTemporaryRedirect || redirected.Load() != 0 || callerRedirects.Load() != 0 {
		t.Fatalf("redirect was not blocked: %v; destination=%d", err, redirected.Load())
	}
}

func TestClustersPreserveHeaderVersionAndQuery(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		var body struct{ Query, OperationName string }
		if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		if !strings.Contains(body.Query, "clusterConnection(") || body.OperationName != "OpsctlRSCInfo" {
			t.Error("SDK changed the inventory operation or scope")
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Rubrik-API-Version", "fixture-version")
		_, _ = io.WriteString(w, `{"data":{"clusterConnection":{"nodes":[{"id":"cluster-id","name":"cluster","version":"9.0"}]}}}`)
	}))
	defer server.Close()
	client, err := NewClient(server.URL+"/api/graphql", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	rows, err := client.Clusters(t.Context(), "")
	if err != nil || len(rows) != 1 {
		t.Fatalf("clusters=%v error=%v", rows, err)
	}
	if rows[0].ClusterID != "cluster-id" || rows[0].SoftwareVersion != "9.0" || rows[0].APIVersion != "fixture-version" {
		t.Fatalf("cluster or API version fields lost: %+v", rows[0])
	}
}

func TestParallelCollectorsDoNotSucceedOnCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	rows, err := QueryWorkloadSnapshotsParallel(ctx, http.DefaultClient, "https://example.com/graphql",
		[]WorkloadSnapshotTarget{{WorkloadID: "workload"}}, 1)
	if !errors.Is(err, context.Canceled) || rows != nil {
		t.Fatalf("snapshot collector returned canceled partial success: %v, %v", rows, err)
	}
	activities, err := FetchBackupActivitiesForWorkloads(ctx, http.DefaultClient, "https://example.com/graphql", []string{"workload"}, 1, 1)
	if !errors.Is(err, context.Canceled) || activities != nil {
		t.Fatalf("activity collector returned canceled partial success: %v, %v", activities, err)
	}
}

func TestClientGraphQLErrorAndDeadline(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if _, err := io.Copy(io.Discard, req.Body); err != nil {
			t.Error(err)
			return
		}
		if req.URL.Path == "/slow" {
			select {
			case <-req.Context().Done():
			case <-time.After(time.Second):
				t.Error("server did not observe canceled request")
			}
			return
		}
		_, _ = io.WriteString(w, `{"errors":[{"message":"fixture permission denied"}]}`)
	}))
	defer server.Close()
	client, err := NewClient(server.URL+"/api/graphql", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	if gqlErr := client.GraphQL(t.Context(), "query Check { ok }", nil, nil); gqlErr == nil || !strings.Contains(gqlErr.Error(), "fixture permission denied") {
		t.Fatalf("GraphQL failure was hidden: %v", gqlErr)
	}
	client, err = NewClient(server.URL+"/slow", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if gqlErr := client.GraphQL(ctx, "query Check { ok }", nil, nil); !errors.Is(gqlErr, context.DeadlineExceeded) {
		t.Fatalf("deadline identity lost: %v", gqlErr)
	}
}

func TestGlobMatchEdgeCases(t *testing.T) {
	for _, tc := range []struct {
		pattern string
		value   string
		want    bool
	}{
		{"", "anything", true},
		{"*", "anything", true},
		{"**", "", true},
		{"foo*", "FOOBAR", true},
		{"*bar", "foobar", true},
		{"*o*b*", "foobar", true},
		{"a*b*c", "axxxbyyyc", true},
		{"a*b*c", "axxxbyyy", false},
		{"foo[0-9]+.bar", "foo[0-9]+.bar", true},
		{"foo[0-9]+.bar", "foo1.bar", false},
		{"  *Prod*  ", "  lab-prod-01  ", true},
		{"*ÄÖÜ*", "prefix-äöü-suffix", true},
		{"*äöü*", "PREFIX-ÄÖÜ-SUFFIX", true},
	} {
		if got := globMatch(tc.pattern, tc.value); got != tc.want {
			t.Errorf("globMatch(%q, %q) = %v, want %v", tc.pattern, tc.value, got, tc.want)
		}
	}
	if allocs := testing.AllocsPerRun(50, func() {
		if !globMatch("*Prod*01", "lab-PROD-server-01") {
			t.Fatal("expected match")
		}
	}); allocs != 0 {
		t.Errorf("globMatch allocated %v times, want 0", allocs)
	}
}

func TestRequestRetryRespectsContextCancelDuringBackoff(t *testing.T) {
	attempts := 0
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		attempts++
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, `{"message":"transient"}`)
		cancel()
	}))
	defer server.Close()
	_, _, err := request(ctx, server.Client(), server.URL, "query Check { ok }", nil, nil, slaRetryAttempts)
	if !errors.Is(err, context.Canceled) || attempts != 1 {
		t.Fatalf("canceled retry backoff: attempts=%d err=%v, want 1/context.Canceled", attempts, err)
	}
}

func TestRequestOptionsSlogLogger(t *testing.T) {
	attempts := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		attempts++
		w.Header().Set("Content-Type", "application/json")
		if attempts == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, `{"message":"transient"}`)
			return
		}
		_, _ = io.WriteString(w, `{"data":{"ok":true}}`)
	}))
	defer server.Close()

	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	ctx := WithRequestOptions(t.Context(), RequestOptions{Logger: logger})
	if _, _, err := request(ctx, server.Client(), server.URL, "query Check { ok }", nil, nil, slaRetryAttempts); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	logged := buf.String()
	if !strings.Contains(logged, `"msg":"rsc transient request failure"`) || !strings.Contains(logged, `"attempt":1`) || !strings.Contains(logged, `"attempts":3`) {
		t.Fatalf("expected structured slog retry record, got: %s", logged)
	}
}

func TestShortenTextAndNotFoundEdgeCases(t *testing.T) {
	if got := ShortenText("abcdef", 0); got != "" {
		t.Errorf("ShortenText(0) = %q, want empty", got)
	}
	if got := ShortenText("abcdef", 2); got != "ab" {
		t.Errorf("ShortenText(2) = %q, want ab", got)
	}
	if got := ShortenText("abcdef", 3); got != "abc" {
		t.Errorf("ShortenText(3) = %q, want abc", got)
	}
	if got := ShortenText("äöüéèê", 5); got != "äö..." {
		t.Errorf("ShortenText(utf8, 5) = %q, want äö...", got)
	}
	if IsNotFoundError(nil) {
		t.Error("IsNotFoundError(nil) = true, want false")
	}
	if !monitoringUUID("01234567-89ab-cdef-0123-456789ABCDEF") {
		t.Error("monitoringUUID rejected valid UUID")
	}
	for _, invalid := range []string{"", "00000000-0000-0000-0000-000000000000", "01234567-89ab-cdef-0123-456789abcdeg", "01234567_89ab-cdef-0123-456789abcdef"} {
		if monitoringUUID(invalid) {
			t.Errorf("monitoringUUID(%q) = true, want false", invalid)
		}
	}
}

func TestCompareFoldAndResponseSizeCap(t *testing.T) {
	if compareFold("Alpha", "alpha") != 0 || compareFold("alpha", "Beta") >= 0 || compareFold("beta", "Alpha") <= 0 || compareFold("ab", "abc") >= 0 {
		t.Fatal("compareFold produced unexpected ordering")
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"data":{"clusterConnection":{"nodes":[]}}}`+strings.Repeat(" ", maxResponseBytes))
	}))
	defer server.Close()
	if _, err := FetchClusterInfosForCluster(t.Context(), server.Client(), server.URL, ""); !errors.Is(err, errResponseTooLarge) {
		t.Fatalf("oversize legacy response error = %v, want errResponseTooLarge", err)
	}
}

func TestRetryDelayHonorsRetryAfterAndBoundsJitter(t *testing.T) {
	header := http.Header{"Retry-After": []string{"2"}}
	if got := retryDelay(1, header); got != 2*time.Second {
		t.Fatalf("retryDelay(Retry-After=2) = %v, want 2s", got)
	}
	capped := http.Header{"Retry-After": []string{"600"}}
	if got := retryDelay(1, capped); got != retryMaxDelay {
		t.Fatalf("retryDelay(Retry-After=600) = %v, want %v", got, retryMaxDelay)
	}
	for range 20 {
		got := retryDelay(2, nil)
		base := retryBaseDelay * 2
		if got < base || got > base+base/2 {
			t.Fatalf("retryDelay(2, nil) = %v, want within [%v, %v]", got, base, base+base/2)
		}
	}
}

func TestMidJSONOversizeCapAndGraphQLExtensionCodes(t *testing.T) {
	midJSONServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"data":{"clusterConnection":{"nodes":[{"id":"c1","name":"`+strings.Repeat("x", maxResponseBytes)+`"}]}}}`)
	}))
	defer midJSONServer.Close()

	if _, err := FetchClusterInfosForCluster(t.Context(), midJSONServer.Client(), midJSONServer.URL, ""); !errors.Is(err, errResponseTooLarge) {
		t.Fatalf("mid-JSON >4MiB error = %v, want errResponseTooLarge", err)
	}
	monRead, monErr := ReadActiveBackupActivityObservations(t.Context(), midJSONServer.Client(), midJSONServer.URL, BackupActiveActivityReadOptions{
		Scope:    BackupActivityScope{ClusterIDs: []string{"11111111-1111-1111-1111-111111111111"}},
		Statuses: ActiveBackupStatusFilters(),
		Limits:   BackupActivityReadLimits{PageSize: 10, MaxPages: 2, MaxResults: 10, MaxDuration: 5 * time.Second},
	})
	if !errors.Is(monErr, ErrBackupMonitoringLimit) || monRead.ResponseBytes <= maxResponseBytes {
		t.Fatalf("mid-JSON monitoring error = %v (bytes=%d), want ErrBackupMonitoringLimit (>4MiB)", monErr, monRead.ResponseBytes)
	}

	var gqlCode atomic.Int32
	var gqlCalls atomic.Int32
	gqlServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		gqlCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"errors":[{"message":"fixture gql failure","extensions":{"code":%d}}]}`, gqlCode.Load())
	}))
	defer gqlServer.Close()

	gqlCode.Store(http.StatusForbidden)
	_, _, deniedErr := request(t.Context(), gqlServer.Client(), gqlServer.URL, "query Check { ok }", nil, nil, slaRetryAttempts)
	if ClassifyError(deniedErr) != ErrorKindDenied || gqlCalls.Load() != 1 {
		t.Fatalf("HTTP-200 GQL 403 kind=%q calls=%d, want denied/1", ClassifyError(deniedErr), gqlCalls.Load())
	}
	if credErr := CheckCredentials(t.Context(), gqlServer.Client(), gqlServer.URL); credErr == nil || !strings.HasPrefix(credErr.Error(), "RSC authentication failed:") {
		t.Fatalf("CheckCredentials(GQL 403) = %v, want authentication failed", credErr)
	}
	if _, err := ReadActiveBackupActivityObservations(t.Context(), gqlServer.Client(), gqlServer.URL, BackupActiveActivityReadOptions{
		Scope:    BackupActivityScope{ClusterIDs: []string{"11111111-1111-1111-1111-111111111111"}},
		Statuses: ActiveBackupStatusFilters(),
		Limits:   BackupActivityReadLimits{PageSize: 10, MaxPages: 2, MaxResults: 10, MaxDuration: 5 * time.Second},
	}); !errors.Is(err, ErrBackupMonitoringDenied) {
		t.Fatalf("monitoring GQL 403 = %v, want ErrBackupMonitoringDenied", err)
	}

	gqlCalls.Store(0)
	gqlCode.Store(http.StatusServiceUnavailable)
	_, _, transientErr := request(t.Context(), gqlServer.Client(), gqlServer.URL, "query Check { ok }", nil, nil, slaRetryAttempts)
	var reqErr *RequestError
	if !errors.As(transientErr, &reqErr) || reqErr.StatusCode != http.StatusOK || ClassifyError(transientErr) != ErrorKindTransient || gqlCalls.Load() != slaRetryAttempts {
		t.Fatalf("HTTP-200 GQL 503 err=%v status=%d kind=%q calls=%d", transientErr, reqErr.StatusCode, ClassifyError(transientErr), gqlCalls.Load())
	}
	if credErr := CheckCredentials(t.Context(), gqlServer.Client(), gqlServer.URL); credErr == nil || !strings.HasPrefix(credErr.Error(), "RSC connection attempt failed:") {
		t.Fatalf("CheckCredentials(GQL 503) = %v, want connection attempt failed", credErr)
	}
}
