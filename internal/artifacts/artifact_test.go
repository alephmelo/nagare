package artifacts_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/alephmelo/nagare/internal/artifacts"
)

func TestArtifactSnapshotsAnInlinePublication(t *testing.T) {
	content := "résumé ✓"
	candidate := inlineArtifact(content)
	candidate.Producer.TaskAttemptID = "report-run_render[0]@g2_2"
	candidate.Metadata = map[string]json.RawMessage{"rows": json.RawMessage(" 2 ")}
	candidate.CreatedAt = time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	now := time.Date(2026, 9, 15, 13, 30, 0, 0, time.FixedZone("local", 3600))

	record, err := artifacts.New(candidate, now)
	if err != nil {
		t.Fatal(err)
	}
	if !record.CreatedAt.Equal(now) || record.CreatedAt.Location() != time.UTC {
		t.Fatalf("created_at = %v, want the server time in UTC", record.CreatedAt)
	}
	if record.SchemaVersion != artifacts.Version || record.SizeBytes != int64(len(content)) {
		t.Fatalf("artifact version = %q, size = %d", record.SchemaVersion, record.SizeBytes)
	}
	*candidate.Location.Content = "changed"
	candidate.Metadata["rows"][1] = '3'
	if *record.Location.Content != content || string(record.Metadata["rows"]) != "2" {
		t.Fatal("snapshot changed after modifying the publication input")
	}

	replay := inlineArtifact(content)
	replay.Producer = record.Producer
	replay.Metadata = map[string]json.RawMessage{"rows": json.RawMessage("2")}
	later, err := artifacts.New(replay, now.Add(time.Minute))
	if err != nil || !record.SamePublication(later) {
		t.Fatalf("identical publication did not match: %v", err)
	}
	later.Metadata["rows"] = json.RawMessage("3")
	if record.SamePublication(later) {
		t.Fatal("publication matched different metadata")
	}

	summary, err := json.Marshal(record.Summary())
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(summary, []byte(`"content"`)) || bytes.Contains(summary, []byte(`"metadata"`)) {
		t.Fatalf("summary contains detail fields: %s", summary)
	}
}

func TestArtifactValidatesV1FixtureReferences(t *testing.T) {
	for _, name := range []string{"software-change", "ml-experiment"} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join("..", "..", "contracts", "v1", "fixtures", name, "artifact.json")
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			var record artifacts.Record
			if err := json.Unmarshal(data, &record); err != nil {
				t.Fatal(err)
			}
			if err := record.Validate(); err != nil {
				t.Fatal(err)
			}
			if !strings.HasPrefix(record.Summary().Location.URI, "fixture://") {
				t.Fatal("reference was not retained")
			}
		})
	}
}

func TestArtifactChecksInlineDigestAndByteLimit(t *testing.T) {
	oversized := inlineArtifact(strings.Repeat("é", artifacts.MaxInlineBytes/2+1))
	for _, test := range []struct {
		name   string
		record artifacts.Record
		field  string
	}{
		{"empty content", inlineArtifact(""), ""},
		{"inline byte limit", oversized, "location.content"},
		{"byte size", editInline(func(record *artifacts.Record) { record.SizeBytes-- }), "size_bytes"},
		{"different digest", editInline(func(record *artifacts.Record) {
			record.Digest = "sha256:" + strings.Repeat("0", 64)
		}), "digest"},
		{"metadata type", editInline(func(record *artifacts.Record) {
			record.Metadata = map[string]json.RawMessage{"units": json.RawMessage(`["rows"]`)}
		}), "metadata"},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := artifacts.New(test.record, time.Now())
			if test.field == "" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			var invalid *artifacts.ValidationError
			if !errors.As(err, &invalid) || invalid.Field != test.field {
				t.Fatalf("got %v, want a validation error for %s", err, test.field)
			}
		})
	}
}

func inlineArtifact(content string) artifacts.Record {
	return artifacts.Record{
		ID: "report", Kind: "summary", MediaType: "text/plain",
		Digest: fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(content))), SizeBytes: int64(len(content)),
		Producer: artifacts.Producer{RunID: "report-run", TaskAttemptID: "report-run_render"},
		Location: artifacts.Location{Kind: "inline", Content: &content},
	}
}

func editInline(edit func(*artifacts.Record)) artifacts.Record {
	record := inlineArtifact("résumé")
	edit(&record)
	return record
}
