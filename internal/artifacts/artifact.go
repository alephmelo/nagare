// Package artifacts defines Nagare's immutable v1 Artifact records.
package artifacts

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"time"
	"unicode/utf8"
)

const (
	Version          = "1.0"
	MaxInlineBytes   = 1 << 20
	MaxRecordBytes   = 100 << 20
	MaxRecordsPerRun = 128
	// MaxRequestBytes allows for JSON escaping of inline content and metadata.
	MaxRequestBytes = 8 << 20
)

var (
	ErrConflict         = errors.New("artifact already exists with different contents")
	ErrLimit            = errors.New("artifact capacity exceeded")
	ErrNotFound         = errors.New("artifact not found")
	ErrProducerNotFound = errors.New("artifact producer does not belong to this run")
)

type ValidationError struct {
	Field  string
	Reason string
}

func (e *ValidationError) Error() string { return e.Field + ": " + e.Reason }

type Producer struct {
	RunID         string `json:"run_id"`
	TaskAttemptID string `json:"task_attempt_id"`
	AssignmentID  string `json:"assignment_id,omitempty"`
}

type Location struct {
	Kind    string  `json:"kind"`
	Content *string `json:"content,omitempty"`
	URI     string  `json:"uri,omitempty"`
}

type Record struct {
	SchemaVersion string                     `json:"schema_version"`
	ID            string                     `json:"id"`
	Kind          string                     `json:"kind"`
	MediaType     string                     `json:"media_type"`
	Digest        string                     `json:"digest"`
	SizeBytes     int64                      `json:"size_bytes"`
	Producer      Producer                   `json:"producer"`
	CreatedAt     time.Time                  `json:"created_at"`
	Location      Location                   `json:"location"`
	Metadata      map[string]json.RawMessage `json:"metadata,omitempty"`
}

// Summary contains metadata for a run's Artifact list. Inline content is
// available through the detail representation.
type Summary struct {
	SchemaVersion string          `json:"schema_version"`
	ID            string          `json:"id"`
	Kind          string          `json:"kind"`
	MediaType     string          `json:"media_type"`
	Digest        string          `json:"digest"`
	SizeBytes     int64           `json:"size_bytes"`
	Producer      Producer        `json:"producer"`
	CreatedAt     time.Time       `json:"created_at"`
	Location      LocationSummary `json:"location"`
}

type LocationSummary struct {
	Kind string `json:"kind"`
	URI  string `json:"uri,omitempty"`
}

// New validates and snapshots a publication with a server-supplied timestamp.
func New(candidate Record, now time.Time) (Record, error) {
	candidate.CreatedAt = now.UTC()
	if candidate.SchemaVersion == "" {
		candidate.SchemaVersion = Version
	}
	metadata, err := candidate.validate()
	if err != nil {
		return Record{}, err
	}
	candidate.Metadata = metadata
	if candidate.Location.Content != nil {
		content := *candidate.Location.Content
		candidate.Location.Content = &content
	}
	return candidate, nil
}

func (r Record) Summary() Summary {
	return Summary{
		SchemaVersion: r.SchemaVersion, ID: r.ID, Kind: r.Kind, MediaType: r.MediaType,
		Digest: r.Digest, SizeBytes: r.SizeBytes, Producer: r.Producer, CreatedAt: r.CreatedAt,
		Location: LocationSummary{Kind: r.Location.Kind, URI: r.Location.URI},
	}
}

// SamePublication compares validated publications using their canonical
// metadata. Replays keep the original receipt time.
func (r Record) SamePublication(other Record) bool {
	if r.SchemaVersion != other.SchemaVersion || r.ID != other.ID || r.Kind != other.Kind ||
		r.MediaType != other.MediaType || r.Digest != other.Digest || r.SizeBytes != other.SizeBytes ||
		r.Producer != other.Producer || r.Location.Kind != other.Location.Kind ||
		r.Location.URI != other.Location.URI || len(r.Metadata) != len(other.Metadata) {
		return false
	}
	if r.Location.Content == nil || other.Location.Content == nil {
		if r.Location.Content != other.Location.Content {
			return false
		}
	} else if *r.Location.Content != *other.Location.Content {
		return false
	}
	for key, value := range r.Metadata {
		if !bytes.Equal(value, other.Metadata[key]) {
			return false
		}
	}
	return true
}

var (
	identifier     = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{1,127}$`)
	coreIdentifier = regexp.MustCompile(`^[A-Za-z0-9._:@\[\]-]+$`)
	mediaType      = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9!#$&^_.+-]*/[A-Za-z0-9][A-Za-z0-9!#$&^_.+-]*$`)
	digest         = regexp.MustCompile(`^sha256:[a-f0-9]{64}$`)
	reference      = regexp.MustCompile(`^(?:artifact|fixture)://[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]+)*(?:/[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]+)*)*$`)
)

func (r Record) Validate() error {
	_, err := r.validate()
	return err
}

func (r Record) validate() (map[string]json.RawMessage, error) {
	if r.SchemaVersion != Version {
		return nil, &ValidationError{"schema_version", "must be " + Version}
	}
	for _, field := range []struct{ name, value string }{{"id", r.ID}, {"kind", r.Kind}} {
		if !identifier.MatchString(field.value) {
			return nil, &ValidationError{field.name, "must be a v1 identifier"}
		}
	}
	for _, field := range []struct{ name, value string }{
		{"producer.run_id", r.Producer.RunID}, {"producer.task_attempt_id", r.Producer.TaskAttemptID},
	} {
		if len(field.value) > 1024 || !coreIdentifier.MatchString(field.value) ||
			field.value == "." || field.value == ".." {
			return nil, &ValidationError{field.name, "must be a Nagare runtime identifier"}
		}
	}
	if r.Producer.AssignmentID != "" && !identifier.MatchString(r.Producer.AssignmentID) {
		return nil, &ValidationError{"producer.assignment_id", "must be a v1 identifier"}
	}
	if len(r.MediaType) > 255 || !mediaType.MatchString(r.MediaType) {
		return nil, &ValidationError{"media_type", "must be a media type without parameters"}
	}
	if !digest.MatchString(r.Digest) {
		return nil, &ValidationError{"digest", "must be a lowercase SHA-256 digest prefixed by sha256:"}
	}
	if r.SizeBytes < 0 || r.SizeBytes > MaxRecordBytes {
		return nil, &ValidationError{"size_bytes", "must be between 0 and 104857600"}
	}
	if _, err := r.CreatedAt.MarshalText(); err != nil || r.CreatedAt.IsZero() {
		return nil, &ValidationError{"created_at", "must be a valid server timestamp"}
	}
	if err := r.validateLocation(); err != nil {
		return nil, err
	}
	return canonicalMetadata(r.Metadata)
}

func (r Record) validateLocation() error {
	location := r.Location
	switch location.Kind {
	case "inline":
		if location.Content == nil || location.URI != "" {
			return &ValidationError{"location", "inline artifacts require content only"}
		}
		content := *location.Content
		if len(content) > MaxInlineBytes || !utf8.ValidString(content) {
			return &ValidationError{"location.content", "must be valid UTF-8 of at most 1048576 bytes"}
		}
		if r.SizeBytes != int64(len(content)) {
			return &ValidationError{"size_bytes", "must match the UTF-8 content length"}
		}
		if r.Digest != fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(content))) {
			return &ValidationError{"digest", "does not match the inline content"}
		}
	case "external":
		if location.Content != nil || len(location.URI) > 2048 || !reference.MatchString(location.URI) {
			return &ValidationError{"location", "external artifacts require an artifact:// or fixture:// reference only"}
		}
	default:
		return &ValidationError{"location.kind", "must be inline or external"}
	}
	return nil
}

func canonicalMetadata(metadata map[string]json.RawMessage) (map[string]json.RawMessage, error) {
	if len(metadata) == 0 {
		return nil, nil
	}
	if len(metadata) > 32 {
		return nil, &ValidationError{"metadata", "may contain at most 32 entries"}
	}
	result := make(map[string]json.RawMessage, len(metadata))
	total := 0
	for name, raw := range metadata {
		if name == "" || !utf8.ValidString(name) || utf8.RuneCountInString(name) > 64 {
			return nil, &ValidationError{"metadata", "keys must be valid UTF-8 of 1 to 64 characters"}
		}
		if !utf8.Valid(raw) || !json.Valid(raw) {
			return nil, &ValidationError{"metadata", "values must be valid JSON"}
		}
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.UseNumber()
		var value any
		if err := decoder.Decode(&value); err != nil {
			return nil, &ValidationError{"metadata", "values must be valid JSON"}
		}
		switch scalar := value.(type) {
		case nil, bool, json.Number:
		case string:
			if utf8.RuneCountInString(scalar) > 4096 {
				return nil, &ValidationError{"metadata", "strings may contain at most 4096 characters"}
			}
		default:
			return nil, &ValidationError{"metadata", "values must be strings, numbers, booleans, or null"}
		}
		encoded, err := json.Marshal(value)
		if err != nil {
			return nil, &ValidationError{"metadata", "values must be valid JSON"}
		}
		total += len(encoded)
		if total > MaxInlineBytes {
			return nil, &ValidationError{"metadata", "encoded values may use at most 1048576 bytes"}
		}
		result[name] = encoded
	}
	return result, nil
}
