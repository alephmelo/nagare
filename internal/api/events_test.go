package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/alephmelo/nagare/internal/events"
)

func TestEventIngestionReturnsAnImmutableReceipt(t *testing.T) {
	server, _ := newTestServerWithKey(t, "event-operator-key")
	handler := server.routes(nil)
	send := func(body, key string) *httptest.ResponseRecorder {
		t.Helper()
		request := httptest.NewRequest(http.MethodPost, "/api/events", strings.NewReader(body))
		if key != "" {
			request.Header.Set("Authorization", "Bearer "+key)
		}
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		return response
	}

	body := `{"source":"ci","kind":"build.finished","correlation_key":"release/42",
		"idempotency_key":"delivery-1","observed_at":"2020-01-01T10:00:00Z",
		"payload":{"revision":"0abc","passed":true}}`
	if response := send(body, ""); response.Code != http.StatusUnauthorized {
		t.Fatalf("anonymous status = %d, want 401", response.Code)
	}
	start := time.Now()
	firstResponse := send(body, "event-operator-key")
	if firstResponse.Code != http.StatusCreated {
		t.Fatalf("first receipt status = %d, %s", firstResponse.Code, firstResponse.Body)
	}
	var first events.Event
	if err := json.Unmarshal(firstResponse.Body.Bytes(), &first); err != nil {
		t.Fatal(err)
	}
	if first.ID == 0 || first.ObservedAt.Before(start) || first.ObservedAt.Location() != time.UTC {
		t.Fatalf("receipt did not use a server ID and timestamp: %+v", first)
	}
	replayed := send(body, "event-operator-key")
	if replayed.Code != http.StatusOK || replayed.Body.String() != firstResponse.Body.String() {
		t.Fatalf("replayed receipt = %d, %s", replayed.Code, replayed.Body)
	}

	conflict := send(strings.Replace(body, `"passed":true`, `"passed":false`, 1), "event-operator-key")
	if conflict.Code != http.StatusConflict {
		t.Fatalf("conflict status = %d, want 409", conflict.Code)
	}
	oversized := send(`{"payload":"`+strings.Repeat("x", events.MaxRequestBytes)+`"}`, "event-operator-key")
	if oversized.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized request status = %d, want 413", oversized.Code)
	}
}
