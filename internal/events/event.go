// Package events defines durable workflow event publications and wait bindings.
package events

import (
	"bytes"
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	MaxPayloadBytes = 64 << 10
	MaxRequestBytes = MaxPayloadBytes + (8 << 10)
	TimeoutFailed   = "failed"
	TimeoutSkipped  = "skipped"
)

var ErrConflict = errors.New("event source and idempotency key already identify a different publication")

type ValidationError struct {
	Field  string
	Reason string
}

func (e *ValidationError) Error() string { return e.Field + ": " + e.Reason }

type ArtifactRef struct {
	RunID  string `json:"run_id"`
	ID     string `json:"id"`
	Digest string `json:"digest"`
}

type Event struct {
	ID             int64           `json:"id"`
	Source         string          `json:"source"`
	Kind           string          `json:"kind"`
	CorrelationKey string          `json:"correlation_key"`
	IdempotencyKey string          `json:"idempotency_key"`
	Payload        json.RawMessage `json:"payload,omitempty"`
	Artifact       *ArtifactRef    `json:"artifact,omitempty"`
	ObservedAt     time.Time       `json:"observed_at"`
}

type Binding struct {
	Source         string    `json:"source"`
	Kind           string    `json:"kind"`
	CorrelationKey string    `json:"correlation_key"`
	ExpiresAt      time.Time `json:"expires_at"`
	OnTimeout      string    `json:"on_timeout"`
}

type Wait struct {
	AttemptID string `json:"task_attempt_id"`
	Binding
	StartedAt   time.Time  `json:"started_at"`
	CompletedAt *time.Time `json:"completed_at,omitempty"`
	EventID     *int64     `json:"event_id,omitempty"`
	Outcome     string     `json:"outcome,omitempty"`
}

var (
	eventIdentifier = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]*$`)
	runtimeID       = regexp.MustCompile(`^[A-Za-z0-9._:@\[\]-]+$`)
	artifactDigest  = regexp.MustCompile(`^sha256:[a-f0-9]{64}$`)
)

// New snapshots a candidate and applies the server's receipt timestamp.
func New(candidate Event, now time.Time) (Event, error) {
	if err := ValidateSelector(candidate.Source, candidate.Kind, candidate.CorrelationKey); err != nil {
		return Event{}, err
	}
	if !validKey(candidate.IdempotencyKey) {
		return Event{}, &ValidationError{"idempotency_key", "must be a non-empty UTF-8 key of at most 255 bytes"}
	}
	if !validTime(now) {
		return Event{}, &ValidationError{"observed_at", "must be a server timestamp"}
	}
	if candidate.Artifact != nil && len(candidate.Payload) > 0 {
		return Event{}, &ValidationError{"payload", "choose a payload or an artifact reference"}
	}
	if candidate.Artifact != nil {
		ref := *candidate.Artifact
		if !validArtifactRef(ref) {
			return Event{}, &ValidationError{"artifact", "requires a run ID, artifact ID, and SHA-256 digest"}
		}
		candidate.Artifact = &ref
	}
	payload, err := canonicalPayload(candidate.Payload)
	if err != nil {
		return Event{}, err
	}
	candidate.ID = 0
	candidate.ObservedAt = now.UTC()
	candidate.Payload = payload
	return candidate, nil
}

// SamePublication compares normalized publications independently of their
// server-owned ID and receipt timestamp.
func (e Event) SamePublication(other Event) bool {
	if e.Source != other.Source || e.Kind != other.Kind ||
		e.CorrelationKey != other.CorrelationKey || e.IdempotencyKey != other.IdempotencyKey ||
		!bytes.Equal(e.Payload, other.Payload) {
		return false
	}
	if e.Artifact == nil || other.Artifact == nil {
		return e.Artifact == other.Artifact
	}
	return *e.Artifact == *other.Artifact
}

func ValidateSelector(source, kind, correlationKey string) error {
	if len(source) > 128 || !eventIdentifier.MatchString(source) {
		return &ValidationError{"source", "must be a non-empty identifier of at most 128 characters"}
	}
	if len(kind) > 128 || !eventIdentifier.MatchString(kind) {
		return &ValidationError{"kind", "must be a non-empty identifier of at most 128 characters"}
	}
	if !validKey(correlationKey) {
		return &ValidationError{"correlation_key", "must be a non-empty UTF-8 key of at most 255 bytes"}
	}
	return nil
}

func validKey(key string) bool {
	return len(key) <= 255 && utf8.ValidString(key) &&
		strings.TrimSpace(key) != "" && !strings.ContainsAny(key, "\x00\r\n")
}

func validArtifactRef(ref ArtifactRef) bool {
	return len(ref.RunID) <= 1024 && ref.RunID != "." && ref.RunID != ".." &&
		runtimeID.MatchString(ref.RunID) && len(ref.ID) >= 2 && len(ref.ID) <= 128 &&
		eventIdentifier.MatchString(ref.ID) && artifactDigest.MatchString(ref.Digest)
}

func validTime(value time.Time) bool {
	return !value.IsZero() && value.UTC().Year() >= 0 && value.UTC().Year() <= 9999
}

func (b Binding) Normalize(now time.Time) (Binding, error) {
	if err := ValidateSelector(b.Source, b.Kind, b.CorrelationKey); err != nil {
		return Binding{}, err
	}
	if !validTime(now) || !validTime(b.ExpiresAt) || !b.ExpiresAt.After(now) {
		return Binding{}, &ValidationError{"expires_at", "must be after the wait starts"}
	}
	switch b.OnTimeout {
	case "":
		b.OnTimeout = TimeoutFailed
	case TimeoutFailed, TimeoutSkipped:
	default:
		return Binding{}, &ValidationError{"on_timeout", "must be failed or skipped"}
	}
	b.ExpiresAt = b.ExpiresAt.UTC()
	return b, nil
}

func canonicalPayload(payload json.RawMessage) (json.RawMessage, error) {
	if len(payload) == 0 {
		return nil, nil
	}
	if len(payload) > MaxPayloadBytes {
		return nil, &ValidationError{"payload", "must be at most 65536 bytes"}
	}
	if !utf8.Valid(payload) || !json.Valid(payload) {
		return nil, &ValidationError{"payload", "must be valid UTF-8 JSON"}
	}
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.UseNumber()
	var data any
	if err := decoder.Decode(&data); err != nil {
		return nil, &ValidationError{"payload", "must be valid JSON"}
	}
	var encoded bytes.Buffer
	encoder := json.NewEncoder(&encoded)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(data); err != nil {
		return nil, &ValidationError{"payload", "must be valid JSON"}
	}
	canonical := bytes.TrimSuffix(encoded.Bytes(), []byte{'\n'})
	if len(canonical) > MaxPayloadBytes {
		return nil, &ValidationError{"payload", "canonical payload must be at most 65536 bytes"}
	}
	return canonical, nil
}
