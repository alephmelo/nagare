package cli

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

var softwareChangePack = filepath.Join("..", "..", "contracts", "v1", "fixtures", "software-change")

func TestPackCommandsExportTheReferencePack(t *testing.T) {
	var out, stderr bytes.Buffer
	invoke := func(wantCode int, args ...string) string {
		t.Helper()
		out.Reset()
		stderr.Reset()
		if code := RunPacks(args, "dev", &out, &stderr); code != wantCode {
			t.Fatalf("packs %v exited %d, want %d: %s", args, code, wantCode, &stderr)
		}
		return out.String()
	}
	var info struct {
		BindingStatus    string `json:"binding_status"`
		CapabilityStatus string `json:"capability_status"`
		Compatibility    struct{ Status string }
		Workflows        []struct{ ID, Path, Digest string }
	}
	printed := invoke(0, "inspect", softwareChangePack)
	if err := json.Unmarshal([]byte(printed), &info); err != nil {
		t.Fatal(err)
	}
	if info.BindingStatus != "unresolved" || info.CapabilityStatus != "declared" || info.Compatibility.Status != "unresolved" {
		t.Fatalf("unexpected offline inspection: %s", printed)
	}
	if len(info.Workflows) != 1 || info.Workflows[0].ID != "software-change-fixture" {
		t.Fatalf("unexpected pinned workflows: %+v", info.Workflows)
	}
	invoke(1, "validate", softwareChangePack)
	if !strings.Contains(stderr.String(), "--nagare-version") {
		t.Fatalf("missing development compatibility guidance: %s", &stderr)
	}
	invoke(0, "validate", filepath.Join(softwareChangePack, "pack.json"), "--nagare-version", "v0.5.0+build")
	parent := t.TempDir()
	first, second := filepath.Join(parent, "first"), filepath.Join(parent, "second")
	invoke(0, "render", softwareChangePack, first, "--nagare-version", "0.10.0")
	invoke(0, "render", softwareChangePack, second, "--nagare-version", "0.10.0")
	invoke(0, "validate", first, "--nagare-version", "0.10.0")
	for _, name := range []string{"pack.json", "dags/software-change.yaml", "roles/implementer.md"} {
		original := readPackTestFile(t, softwareChangePack, name)
		if rendered := readPackTestFile(t, first, name); !bytes.Equal(original, rendered) {
			t.Fatalf("render changed pinned file %s", name)
		}
	}
	lock := readPackTestFile(t, first, "pack.lock.json")
	if !bytes.Equal(lock, readPackTestFile(t, second, "pack.lock.json")) {
		t.Fatal("equivalent exports produced different locks")
	}
	digest := fmt.Sprintf("sha256:%x", sha256.Sum256(readPackTestFile(t, softwareChangePack, "pack.json")))
	if !bytes.Contains(lock, []byte(digest)) || !bytes.Contains(lock, []byte(info.Workflows[0].Digest)) {
		t.Fatalf("lock is missing manifest or Workflow digest: %s", lock)
	}
	if _, err := os.Stat(filepath.Join(first, "test-report.json")); !os.IsNotExist(err) {
		t.Fatalf("unexpected unpinned file in export: %v", err)
	}
	invoke(1, "render", softwareChangePack, first, "--nagare-version", "0.10.0")
	if !bytes.Equal(lock, readPackTestFile(t, first, "pack.lock.json")) {
		t.Fatal("render overwrote the existing destination")
	}
}

func TestPackRenderRejectsChangedAssetAndUnmetMinimum(t *testing.T) {
	root := t.TempDir()
	source, destination := filepath.Join(root, "pack"), filepath.Join(root, "rendered")
	if err := os.CopyFS(source, os.DirFS(softwareChangePack)); err != nil {
		t.Fatal(err)
	}
	var out, stderr bytes.Buffer
	args := []string{"render", source, destination}
	if code := RunPacks(args, "0.5.0-rc.1", &out, &stderr); code == 0 || !strings.Contains(stderr.String(), "requires Nagare 0.5.0") {
		t.Fatalf("render with a prerelease below the minimum: status=%d stderr=%s", code, &stderr)
	}
	asset := filepath.Join(source, "roles", "implementer.md")
	if err := os.WriteFile(asset, []byte("Changed implementation guidance.\n"), 0600); err != nil {
		t.Fatal(err)
	}
	stderr.Reset()
	if code := RunPacks(args, "0.5.0", &out, &stderr); code == 0 || !strings.Contains(stderr.String(), "digest mismatch") {
		t.Fatalf("render with a changed asset: status=%d stderr=%s", code, &stderr)
	}
	if _, err := os.Stat(destination); !os.IsNotExist(err) {
		t.Fatalf("failed render left a destination: %v", err)
	}
}

func TestPackValidationIdentifiesConflictingWorkflowIDs(t *testing.T) {
	source := filepath.Join(t.TempDir(), "pack")
	if err := os.CopyFS(source, os.DirFS(softwareChangePack)); err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := json.Unmarshal(readPackTestFile(t, source, "pack.json"), &doc); err != nil {
		t.Fatal(err)
	}
	data := readPackTestFile(t, source, "dags/software-change.yaml")
	const second = "dags/second.yml"
	if err := os.WriteFile(filepath.Join(source, second), data, 0600); err != nil {
		t.Fatal(err)
	}
	doc["workflows"].(map[string]any)[second] = fmt.Sprintf("sha256:%x", sha256.Sum256(data))
	manifest, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "pack.json"), manifest, 0600); err != nil {
		t.Fatal(err)
	}
	var out, stderr bytes.Buffer
	if code := RunPacks([]string{"validate", source}, "0.5.0", &out, &stderr); code == 0 || !strings.Contains(stderr.String(), "duplicate Workflow ID") {
		t.Fatalf("validate duplicate workflow IDs: status=%d stderr=%s", code, &stderr)
	}
}

func readPackTestFile(t *testing.T, dir, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		t.Fatal(err)
	}
	return data
}
