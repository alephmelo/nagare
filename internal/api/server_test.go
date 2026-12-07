package api

import (
	"bufio"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/alephmelo/nagare/internal/logbroker"
	"github.com/alephmelo/nagare/internal/models"
	"github.com/alephmelo/nagare/internal/scheduler"
)

// newTestServer creates a minimal Server with an in-memory store and broker.
func newTestServer(t *testing.T) (*Server, *models.Store, *logbroker.Broker) {
	t.Helper()
	store, err := models.NewStore(filepath.Join(t.TempDir(), "api.db"))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	t.Cleanup(func() { store.Close() })
	broker := logbroker.NewBroker()
	srv := NewServer(store, scheduler.NewScheduler(store), nil, broker, nil, "")
	return srv, store, broker
}

// newTestServerWithKey creates a Server configured with the given API key.
func newTestServerWithKey(t *testing.T, apiKey string) (*Server, *models.Store) {
	t.Helper()
	store, err := models.NewStore(filepath.Join(t.TempDir(), "api.db"))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	t.Cleanup(func() { store.Close() })
	srv := &Server{store: store, broker: logbroker.NewBroker(), apiKey: apiKey}
	return srv, store
}

// ----- apiKeyMiddleware tests -------------------------------------------------

// TestAPIKeyMiddleware_NoKey verifies that when no API key is configured,
// all requests pass through without requiring any Authorization header.
func TestAPIKeyMiddleware_NoKey(t *testing.T) {
	srv, _ := newTestServerWithKey(t, "")
	handler := srv.apiKeyMiddleware(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	req := httptest.NewRequest(http.MethodGet, "/api/stats", nil)
	w := httptest.NewRecorder()
	handler(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("expected 200 when no key configured, got %d", w.Code)
	}
}

// TestAPIKeyMiddleware_ValidKey verifies that a correct Bearer token is accepted.
func TestAPIKeyMiddleware_ValidKey(t *testing.T) {
	srv, _ := newTestServerWithKey(t, "test-key-abc")
	handler := srv.apiKeyMiddleware(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	req := httptest.NewRequest(http.MethodGet, "/api/stats", nil)
	req.Header.Set("Authorization", "Bearer test-key-abc")
	w := httptest.NewRecorder()
	handler(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("expected 200 with valid key, got %d", w.Code)
	}
}

// TestAPIKeyMiddleware_WrongKey verifies that an incorrect token returns 401.
func TestAPIKeyMiddleware_WrongKey(t *testing.T) {
	srv, _ := newTestServerWithKey(t, "test-key-abc")
	handler := srv.apiKeyMiddleware(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	req := httptest.NewRequest(http.MethodGet, "/api/stats", nil)
	req.Header.Set("Authorization", "Bearer wrong-key")
	w := httptest.NewRecorder()
	handler(w, req)

	if w.Code != http.StatusUnauthorized {
		t.Errorf("expected 401 with wrong key, got %d", w.Code)
	}
}

// TestAPIKeyMiddleware_MissingHeader verifies that a missing Authorization
// header returns 401 when a key is configured.
func TestAPIKeyMiddleware_MissingHeader(t *testing.T) {
	srv, _ := newTestServerWithKey(t, "test-key-abc")
	handler := srv.apiKeyMiddleware(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	req := httptest.NewRequest(http.MethodGet, "/api/stats", nil)
	w := httptest.NewRecorder()
	handler(w, req)

	if w.Code != http.StatusUnauthorized {
		t.Errorf("expected 401 with missing header, got %d", w.Code)
	}
}

// TestAPIKeyMiddleware_BadScheme verifies that a non-Bearer scheme with no
// query param returns 401.
func TestAPIKeyMiddleware_BadScheme(t *testing.T) {
	srv, _ := newTestServerWithKey(t, "test-key-abc")
	handler := srv.apiKeyMiddleware(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	req := httptest.NewRequest(http.MethodGet, "/api/stats", nil)
	req.Header.Set("Authorization", "Basic test-key-abc")
	w := httptest.NewRecorder()
	handler(w, req)

	if w.Code != http.StatusUnauthorized {
		t.Errorf("expected 401 with Basic scheme and no query param, got %d", w.Code)
	}
}

func TestProductionRouteAuthAndCORS(t *testing.T) {
	srv, _, _ := newTestServer(t)
	srv.apiKey = "dashboard-key"
	srv.allowedOrigins = []string{"http://localhost:3000"}
	handler := srv.routes(nil)

	preflight := httptest.NewRequest(http.MethodOptions, "/api/stats", nil)
	preflight.Header.Set("Origin", "http://localhost:3000")
	preflight.Header.Set("Access-Control-Request-Method", "GET")
	preflight.Header.Set("Access-Control-Request-Headers", "Authorization")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, preflight)
	if response.Code != http.StatusOK || response.Header().Get("Access-Control-Allow-Origin") != "http://localhost:3000" {
		t.Fatalf("preflight = %d, headers = %v", response.Code, response.Header())
	}

	for _, test := range []struct {
		name, path, auth string
		code             int
	}{
		{"missing header", "/api/stats", "", http.StatusUnauthorized},
		{"valid header", "/api/stats", "Bearer dashboard-key", http.StatusOK},
		{"obsolete query authentication", "/api/stats?token=dashboard-key", "", http.StatusUnauthorized},
		{"webhook routing", "/api/webhooks/missing", "", http.StatusNotFound},
	} {
		t.Run(test.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodGet, test.path, nil)
			request.Header.Set("Origin", "http://localhost:3000")
			request.Header.Set("Authorization", test.auth)
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			if response.Code != test.code || response.Header().Get("Access-Control-Allow-Origin") != "http://localhost:3000" {
				t.Fatalf("response = %d, headers = %v", response.Code, response.Header())
			}
		})
	}
}

func TestSignedWebhookCreatesRunWithInputsAndRedactsDAGSource(t *testing.T) {
	srv, store, _ := newTestServer(t)
	srv.apiKey = "dashboard-key"
	dir := t.TempDir()
	source := `
id: incoming
schedule: workflow_dispatch
trigger:
  type: webhook
  path: /api/webhooks/provider
  secret: a-test-signing-key
  extract_payload:
    REPOSITORY: .repository
tasks:
  - id: report
    command: echo "$REPOSITORY"
`
	if err := os.WriteFile(filepath.Join(dir, "incoming.yml"), []byte(source), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := srv.scheduler.LoadDAGs(dir); err != nil {
		t.Fatal(err)
	}
	payload := `{"repository":"owned-project","labels":["reviewed"]}`
	mac := hmac.New(sha256.New, []byte("a-test-signing-key"))
	_, _ = io.WriteString(mac, payload)
	request := httptest.NewRequest(http.MethodPost, "/api/webhooks/provider", strings.NewReader(payload))
	request.Header.Set("X-Hub-Signature-256", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	response := httptest.NewRecorder()
	handler := srv.routes(nil)
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusAccepted {
		t.Fatalf("signed webhook = %d %s", response.Code, response.Body)
	}
	var result struct {
		RunID string `json:"run_id"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	run, err := store.GetDagRun(result.RunID)
	if err != nil || run.Conf["REPOSITORY"] != "owned-project" || string(run.Inputs) != payload {
		t.Fatalf("stored webhook run = %+v, %v", run, err)
	}

	for _, path := range []string{"/api/dags", "/api/dags/incoming/yaml"} {
		request := httptest.NewRequest(http.MethodGet, path, nil)
		request.Header.Set("Authorization", "Bearer dashboard-key")
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != http.StatusOK || strings.Contains(response.Body.String(), "a-test-signing-key") ||
			!strings.Contains(response.Body.String(), "/api/webhooks/provider") {
			t.Fatalf("DAG view %s = %d %s", path, response.Code, response.Body)
		}
	}
}

// TestSSELogsCompletedTask verifies that a completed task's stored output is
// streamed as SSE data lines and the connection closes immediately.
func TestSSELogsCompletedTask(t *testing.T) {
	srv, store, _ := newTestServer(t)

	_ = store.CreateDagRun(&models.DagRun{ID: "run1", DAGID: "d1", Status: models.RunSuccess})
	_ = store.CreateTaskInstance(&models.TaskInstance{
		ID:     "run1_t1",
		RunID:  "run1",
		TaskID: "t1",
		Status: models.TaskSuccess,
		Output: "line one\nline two\nline three\n",
	})

	req := httptest.NewRequest(http.MethodGet, "/api/runs/run1/tasks/run1_t1/logs", nil)
	w := httptest.NewRecorder()

	srv.routes(nil).ServeHTTP(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.Contains(ct, "text/event-stream") {
		t.Errorf("expected text/event-stream content type, got %q", ct)
	}

	body := w.Body.String()
	for _, want := range []string{"line one", "line two", "line three"} {
		if !strings.Contains(body, "data: "+want) {
			t.Errorf("expected %q in SSE body, got:\n%s", want, body)
		}
	}
}

// TestSSELogsTaskNotFound verifies that a 404 is returned for unknown task IDs.
func TestSSELogsTaskNotFound(t *testing.T) {
	srv, _, _ := newTestServer(t)

	req := httptest.NewRequest(http.MethodGet, "/api/runs/run1/tasks/nonexistent/logs", nil)
	w := httptest.NewRecorder()

	srv.routes(nil).ServeHTTP(w, req)

	if w.Code != http.StatusNotFound {
		t.Errorf("expected 404, got %d", w.Code)
	}
}

// TestSSELogsRunningTask verifies that log lines published to the broker are
// streamed to a connected SSE client, and the stream closes when the broker
// closes the channel.
func TestSSELogsRunningTask(t *testing.T) {
	srv, store, broker := newTestServer(t)

	_ = store.CreateDagRun(&models.DagRun{ID: "run2", DAGID: "d1", Status: models.RunRunning})
	_ = store.CreateTaskInstance(&models.TaskInstance{
		ID:     "run2_t1",
		RunID:  "run2",
		TaskID: "t1",
		Status: models.TaskRunning,
	})

	server := httptest.NewServer(srv.routes(nil))
	t.Cleanup(server.Close)
	client := server.Client()
	client.Timeout = 2 * time.Second
	response, err := client.Get(server.URL + "/api/runs/run2/tasks/run2_t1/logs?exact=true")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body := bufio.NewReader(response.Body)
	if hello, err := body.ReadString('\n'); err != nil || hello != ": connected\n" {
		t.Fatalf("SSE connection = %q, %v", hello, err)
	}

	broker.Publish("run2_t1", "hello")
	broker.Publish("run2_t1", "world")
	broker.Cleanup("run2_t1")
	tail, err := io.ReadAll(body)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"hello", "world"} {
		if !strings.Contains(string(tail), "data: "+want) {
			t.Errorf("expected %q in SSE body, got %s", want, tail)
		}
	}
}
