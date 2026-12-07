package api

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"

	"github.com/alephmelo/nagare/internal/events"
	"github.com/alephmelo/nagare/internal/models"
	"github.com/itchyny/gojq"
)

func (s *Server) handleWebhook(w http.ResponseWriter, r *http.Request) {
	matchedDAG, ok := s.scheduler.WebhookDAG(r.Method, r.URL.Path)
	if !ok {
		http.Error(w, "No matching webhook trigger found", http.StatusNotFound)
		return
	}
	trigger := matchedDAG.Trigger
	secret := trigger.Secret
	if trigger.SecretEnv != "" {
		secret = os.Getenv(trigger.SecretEnv)
	}
	if secret == "" {
		http.Error(w, "Webhook signature verification is not configured", http.StatusForbidden)
		return
	}

	// Read the raw body once so we can both verify the HMAC signature and
	// decode the JSON payload without consuming the reader twice.
	rawBody, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		writeBodyError(w, err)
		return
	}

	if !validWebhookSignature(r, trigger, secret, rawBody) {
		http.Error(w, "Invalid or missing signature", http.StatusForbidden)
		return
	}

	if trigger.Event != nil {
		s.handleWebhookEvent(w, r, *trigger.Event, rawBody)
		return
	}

	// Parse JSON payload
	var payload interface{}
	if len(rawBody) > 0 {
		if err := json.Unmarshal(rawBody, &payload); err != nil {
			http.Error(w, "Invalid JSON payload", http.StatusBadRequest)
			return
		}
	}

	// Extract Payload using gojq
	conf := make(map[string]string)
	if payload != nil && matchedDAG.Trigger.ExtractPayload != nil {
		for envKey, jqQuery := range matchedDAG.Trigger.ExtractPayload {
			if !models.ValidWebhookEnvKey(envKey) {
				continue
			}
			query, err := gojq.Parse(jqQuery)
			if err != nil {
				log.Printf("Invalid webhook extraction query for DAG %q field %q", matchedDAG.ID, envKey) //nolint:gosec // G706: validated workflow names and environment keys are quoted.
				continue
			}

			iter := query.RunWithContext(r.Context(), payload)
			v, ok := iter.Next()
			if !ok {
				continue
			}
			if _, isErr := v.(error); isErr {
				log.Printf("Webhook extraction failed for DAG %q field %q", matchedDAG.ID, envKey) //nolint:gosec // G706: validated workflow names and environment keys are quoted.
				continue
			}

			// Format value as string for environment variable
			switch val := v.(type) {
			case string:
				if !strings.ContainsRune(val, 0) {
					conf[envKey] = val
				}
			case float64:
				// format floats without trailing zeroes if possible
				conf[envKey] = strconv.FormatFloat(val, 'f', -1, 64)
			case bool:
				conf[envKey] = strconv.FormatBool(val)
			case nil:
				conf[envKey] = ""
			default:
				// For objects/arrays, marshal back to JSON string
				b, _ := json.Marshal(val)
				conf[envKey] = string(b)
			}
		}
	}

	// Trigger the DAG
	run, err := s.scheduler.TriggerDAGWithInputs(matchedDAG.ID, "webhook", conf, rawBody)
	if err != nil {
		http.Error(w, "Failed to trigger DAG", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	writeJSON(w, map[string]string{
		"message": "Webhook received, DAG triggered",
		"run_id":  run.ID,
	})
}

func validWebhookSignature(r *http.Request, trigger *models.TriggerDef, secret string, body []byte) bool {
	header := trigger.SignatureHeader
	if header == "" {
		header = "X-Hub-Signature-256"
	}
	signature, err := hex.DecodeString(strings.TrimPrefix(r.Header.Get(header), "sha256="))
	if err != nil {
		return false
	}
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(body)
	return hmac.Equal(signature, mac.Sum(nil))
}

func (s *Server) handleWebhookEvent(w http.ResponseWriter, r *http.Request, def models.WebhookEventDef, body []byte) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		http.Error(w, "event webhook requires a JSON object", http.StatusBadRequest)
		return
	}
	event := events.Event{Source: def.Source, Kind: def.Kind, Payload: body}
	if err := json.Unmarshal(fields[def.CorrelationField], &event.CorrelationKey); err != nil {
		http.Error(w, "event webhook requires a string correlation field", http.StatusBadRequest)
		return
	}
	if err := json.Unmarshal(fields[def.IdempotencyField], &event.IdempotencyKey); err != nil {
		http.Error(w, "event webhook requires a string idempotency field", http.StatusBadRequest)
		return
	}
	s.recordEvent(w, r, event)
}
