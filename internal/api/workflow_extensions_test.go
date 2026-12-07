package api

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/alephmelo/nagare/internal/artifacts"
	"github.com/alephmelo/nagare/internal/models"
	"github.com/alephmelo/nagare/internal/runinspection"
)

func TestWaitingWorkflowPublishesEvidenceForExactAttempt(t *testing.T) {
	srv, store, _ := newTestServer(t)
	srv.apiKey = "dashboard-key"
	dir := t.TempDir()
	source := `
id: wait-for-review
schedule: workflow_dispatch
trigger:
  type: webhook
  path: /api/webhooks/review
  secret: a-test-signing-key
  event:
    source: reviews
    kind: decision
    correlation_field: item
    idempotency_field: delivery
tasks:
  - id: wait
    type: wait_event
    wait_for:
      source: reviews
      kind: decision
      correlation_input: item
      expires_after_seconds: 3600
  - id: conditional
    depends_on: [wait]
    when:
      input: mode
      equals: "apply"
    command: echo apply
  - id: depends-on-conditional
    depends_on: [conditional]
    command: echo followup
`
	if err := os.WriteFile(filepath.Join(dir, "wait.yml"), []byte(source), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := srv.scheduler.LoadDAGs(dir); err != nil {
		t.Fatal(err)
	}
	handler := srv.routes(nil)
	request := func(method, path, body string, status int) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer dashboard-key")
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, req)
		if response.Code != status {
			t.Fatalf("%s %s = %d %s, want %d", method, path, response.Code, response.Body, status)
		}
		return response
	}
	inputs := `{"item":"sample-42","mode":"review"}`
	response := request(http.MethodPost, "/api/dags/wait-for-review/runs", `{"inputs":`+inputs+`}`, http.StatusOK)
	var run models.DagRun
	if err := json.Unmarshal(response.Body.Bytes(), &run); err != nil {
		t.Fatal(err)
	}
	prefix := "/api/runs/" + run.ID
	if response := request(http.MethodGet, prefix+"/inputs", "", http.StatusOK); strings.TrimSpace(response.Body.String()) != inputs {
		t.Fatalf("stored inputs = %s", response.Body)
	}
	inspection := func() runinspection.RunInspection {
		t.Helper()
		response := request(http.MethodGet, prefix+"/inspection?include_output=false", "", http.StatusOK)
		var data runinspection.RunInspection
		if err := json.Unmarshal(response.Body.Bytes(), &data); err != nil {
			t.Fatal(err)
		}
		return data
	}
	current := inspection().LogicalTasks[0].CurrentAttempt
	if current == nil || current.Status != models.TaskWaiting || current.Wait == nil || current.Wait.CorrelationKey != "sample-42" || current.Output != nil {
		t.Fatalf("expected a metadata-only waiting attempt: %+v", current)
	}
	if queued, err := store.GetQueuedTasks(); err != nil || len(queued) != 0 {
		t.Fatalf("wait consumed a worker slot: %+v %v", queued, err)
	}

	body := `{"item":"sample-42","delivery":"sample-event","decision":"reviewed"}`
	signature := hmac.New(sha256.New, []byte("a-test-signing-key"))
	_, _ = signature.Write([]byte(body))
	req := httptest.NewRequest(http.MethodPost, "/api/webhooks/review", strings.NewReader(body))
	req.Header.Set("X-Hub-Signature-256", "sha256="+hex.EncodeToString(signature.Sum(nil)))
	response = httptest.NewRecorder()
	handler.ServeHTTP(response, req)
	if response.Code != http.StatusCreated {
		t.Fatalf("signed event webhook = %d %s", response.Code, response.Body)
	}
	if err := srv.scheduler.Progress(); err != nil {
		t.Fatal(err)
	}
	completed := inspection()
	if completed.Run.Status != models.RunSuccess {
		t.Fatalf("run after event = %s", completed.Run.Status)
	}
	wantStatuses := []models.TaskStatus{models.TaskSuccess, models.TaskSkipped, models.TaskSkipped}
	for i, task := range completed.LogicalTasks {
		if task.CurrentAttempt.Status != wantStatuses[i] {
			t.Fatalf("task %s = %s, want %s", task.ID, task.CurrentAttempt.Status, wantStatuses[i])
		}
	}
	wait := completed.LogicalTasks[0].CurrentAttempt
	if wait.ID != current.ID || wait.Wait == nil || wait.Wait.EventID == nil {
		t.Fatalf("event resumed the wrong attempt: %+v", wait)
	}
	receipt := request(http.MethodGet, fmt.Sprintf("/api/events/%d", *wait.Wait.EventID), "", http.StatusOK)
	if !strings.Contains(receipt.Body.String(), `"decision":"reviewed"`) {
		t.Fatalf("event receipt = %s", receipt.Body)
	}
	content := "reviewed sample"
	artifact := artifacts.Record{
		ID: "review-receipt", Kind: "review", MediaType: "text/plain",
		Digest: fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(content))), SizeBytes: int64(len(content)),
		Producer: artifacts.Producer{RunID: run.ID, TaskAttemptID: wait.ID},
		Location: artifacts.Location{Kind: "inline", Content: &content},
		Metadata: map[string]json.RawMessage{"decision": json.RawMessage(`"reviewed"`)},
	}
	raw, err := json.Marshal(artifact)
	if err != nil {
		t.Fatal(err)
	}
	artifactsPath := prefix + "/artifacts"
	created := request(http.MethodPost, artifactsPath, string(raw), http.StatusCreated)
	replayed := request(http.MethodPost, artifactsPath, string(raw), http.StatusOK)
	if created.Body.String() != replayed.Body.String() {
		t.Fatalf("artifact replay changed its representation: %s vs %s", created.Body, replayed.Body)
	}
	list := request(http.MethodGet, artifactsPath, "", http.StatusOK).Body.String()
	if strings.Contains(list, content) || !strings.Contains(list, artifact.Digest) {
		t.Fatalf("artifact summary = %s", list)
	}
	details := request(http.MethodGet, artifactsPath+"/"+artifact.ID, "", http.StatusOK).Body.String()
	if !strings.Contains(details, content) || !strings.Contains(details, `"decision":"reviewed"`) {
		t.Fatalf("artifact details = %s", details)
	}
}
