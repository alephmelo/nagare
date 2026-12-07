// Package packs validates and renders local Workflow Packs without activating them.
package packs

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"github.com/alephmelo/nagare/contracts/v1"
	"github.com/alephmelo/nagare/internal/config"
	"github.com/alephmelo/nagare/internal/models"
)

const (
	manifestName     = "pack.json"
	lockName         = "pack.lock.json"
	maxManifestBytes = 1 << 20
	maxWorkflowBytes = 1 << 20
	maxPackBytes     = 64 << 20
)

type manifest struct {
	SchemaVersion string `json:"schema_version"`
	ID            string `json:"id"`
	Version       string `json:"version"`
	Nagare        struct {
		MinimumVersion string `json:"minimum_version"`
	} `json:"nagare"`
	Workflows map[string]string `json:"workflows"`
	Assets    map[string]string `json:"assets"`
}

// WorkflowPin ties an executable Workflow ID to reviewed source bytes.
type WorkflowPin struct {
	ID     string `json:"id"`
	Path   string `json:"path"`
	Digest string `json:"digest"`
}

// Inspection describes the manifest and the local validation result.
type Inspection struct {
	Manifest         json.RawMessage `json:"manifest"`
	ManifestDigest   string          `json:"manifest_digest"`
	Workflows        []WorkflowPin   `json:"workflows"`
	Compatibility    Compatibility   `json:"compatibility"`
	BindingStatus    string          `json:"binding_status"`
	CapabilityStatus string          `json:"capability_status"`
}

type fileSnapshot struct {
	name string
	data []byte
}

// Pack holds the verified file bytes used to render a consistent export.
type Pack struct {
	ID         string
	Version    string
	manifest   manifest
	inspection Inspection
	files      []fileSnapshot
}

// Load reads a local pack directory or an explicit JSON manifest file.
func Load(source, nagareVersion string) (*Pack, error) {
	info, err := os.Lstat(source)
	if err != nil {
		return nil, err
	}
	directory, name := source, manifestName
	if !info.IsDir() {
		if !info.Mode().IsRegular() {
			return nil, fmt.Errorf("pack source %q must be a regular file or directory", source)
		}
		directory, name = filepath.Dir(source), filepath.Base(source)
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	data, err := readRegularFile(root, name, maxManifestBytes)
	if err != nil {
		return nil, fmt.Errorf("read pack manifest: %w", err)
	}
	if err := contracts.ValidatePackManifest(data); err != nil {
		return nil, fmt.Errorf("invalid pack manifest: %w", err)
	}
	var m manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("decode pack manifest: %w", err)
	}
	if _, err := parseVersion(m.Version); err != nil {
		return nil, fmt.Errorf("invalid pack version: %w", err)
	}
	compat, err := compatibility(nagareVersion, m.Nagare.MinimumVersion)
	if err != nil {
		return nil, err
	}
	if err := validatePinLayout(m); err != nil {
		return nil, err
	}
	p := &Pack{
		ID:       m.ID,
		Version:  m.Version,
		manifest: m,
		inspection: Inspection{
			Manifest:         data,
			ManifestDigest:   digest(data),
			Compatibility:    compat,
			BindingStatus:    "unresolved",
			CapabilityStatus: "declared",
		},
		files: []fileSnapshot{{name: manifestName, data: data}},
	}
	if err := p.loadPinnedFiles(root); err != nil {
		return nil, err
	}
	return p, nil
}

func validatePinLayout(m manifest) error {
	files := map[string]string{manifestName: manifestName, lockName: lockName}
	workflowDirs := make(map[string]bool)
	for name := range m.Workflows {
		workflowDirs[path.Dir(strings.ToLower(name))] = true
	}
	for _, pins := range []map[string]string{m.Workflows, m.Assets} {
		for _, name := range slices.Sorted(maps.Keys(pins)) {
			key := strings.ToLower(name)
			if previous, exists := files[key]; exists {
				return fmt.Errorf("pack path %q conflicts with %q", name, previous)
			}
			files[key] = name
		}
	}
	for _, name := range slices.Sorted(maps.Keys(m.Assets)) {
		key := strings.ToLower(name)
		if workflowDirs[path.Dir(key)] && (path.Ext(key) == ".yaml" || path.Ext(key) == ".yml") {
			return fmt.Errorf("YAML file %q in a Workflow directory must be declared under workflows", name)
		}
	}
	directories := make(map[string]string)
	for _, name := range slices.Sorted(maps.Values(files)) {
		for dir := path.Dir(name); dir != "."; dir = path.Dir(dir) {
			key := strings.ToLower(dir)
			if previous, exists := files[key]; exists {
				return fmt.Errorf("pack directory %q conflicts with file %q", dir, previous)
			}
			if previous, exists := directories[key]; exists && previous != dir {
				return fmt.Errorf("pack directory %q conflicts with %q", dir, previous)
			}
			directories[key] = dir
		}
	}
	return nil
}

func (p *Pack) loadPinnedFiles(root *os.Root) error {
	remaining := maxPackBytes - len(p.inspection.Manifest)
	workflowIDs := make(map[string]string)
	webhooks := make(map[[2]string]string)
	for _, name := range slices.Sorted(maps.Keys(p.manifest.Workflows)) {
		pin := p.manifest.Workflows[name]
		data, err := readPinnedFile(root, name, pin, min(remaining, maxWorkflowBytes))
		if err != nil {
			return err
		}
		dag, err := models.ParseDAGWithItemLimit(data, config.DefaultMaxMapItems)
		if err != nil {
			return fmt.Errorf("parse Workflow %q: %w", name, err)
		}
		if err := dag.Validate(); err != nil {
			return fmt.Errorf("invalid Workflow %q: %w", name, err)
		}
		if previous, exists := workflowIDs[dag.ID]; exists {
			return fmt.Errorf("duplicate Workflow ID %q in %q and %q", dag.ID, previous, name)
		}
		workflowIDs[dag.ID] = name
		if trigger := dag.Trigger; trigger != nil && trigger.Type == "webhook" {
			if trigger.Secret != "" {
				return fmt.Errorf("workflow %q must reference its webhook secret with secret_env", name)
			}
			route := [2]string{trigger.RequestMethod(), trigger.Path}
			if previous, exists := webhooks[route]; exists {
				return fmt.Errorf("duplicate webhook route %s %s in %q and %q", route[0], route[1], previous, name)
			}
			webhooks[route] = name
		}
		p.inspection.Workflows = append(p.inspection.Workflows, WorkflowPin{ID: dag.ID, Path: name, Digest: pin})
		p.files = append(p.files, fileSnapshot{name: name, data: data})
		remaining -= len(data)
	}
	for _, name := range slices.Sorted(maps.Keys(p.manifest.Assets)) {
		data, err := readPinnedFile(root, name, p.manifest.Assets[name], remaining)
		if err != nil {
			return err
		}
		p.files = append(p.files, fileSnapshot{name: name, data: data})
		remaining -= len(data)
	}
	return nil
}

// Inspect returns the verified manifest and local compatibility information.
func (p *Pack) Inspect() Inspection {
	result := p.inspection
	result.Manifest = slices.Clone(result.Manifest)
	result.Workflows = slices.Clone(result.Workflows)
	return result
}

// Validate requires the verified pack to meet the current Nagare version.
func (p *Pack) Validate() error {
	switch p.inspection.Compatibility.Status {
	case "compatible":
		return nil
	case "unresolved":
		return fmt.Errorf("compatibility is unresolved for a development build; provide --nagare-version")
	default:
		c := p.inspection.Compatibility
		return fmt.Errorf("pack requires Nagare %s or newer; current version is %s", c.MinimumVersion, c.NagareVersion)
	}
}

func readPinnedFile(root *os.Root, name, pin string, limit int) ([]byte, error) {
	data, err := readRegularFile(root, name, limit)
	if err != nil {
		return nil, err
	}
	if actual := digest(data); actual != pin {
		return nil, fmt.Errorf("digest mismatch for %q: expected %s, got %s", name, pin, actual)
	}
	return data, nil
}

func readRegularFile(root *os.Root, name string, limit int) ([]byte, error) {
	local, err := filepath.Localize(name)
	if err != nil {
		return nil, fmt.Errorf("invalid pack path %q: %w", name, err)
	}
	for dir := filepath.Dir(local); dir != "."; dir = filepath.Dir(dir) {
		info, err := root.Lstat(dir)
		if err != nil {
			return nil, err
		}
		if !info.IsDir() {
			return nil, fmt.Errorf("pack path %q must use regular directories", name)
		}
	}
	info, err := root.Lstat(local)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("pack path %q must be a regular file", name)
	}
	if info.Size() > int64(limit) {
		return nil, fmt.Errorf("pack file %q exceeds the %d byte limit", name, limit)
	}
	file, err := root.Open(local)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	opened, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if !opened.Mode().IsRegular() || !os.SameFile(info, opened) {
		return nil, fmt.Errorf("pack file %q changed while opening", name)
	}
	data, err := io.ReadAll(io.LimitReader(file, int64(limit)+1))
	if err != nil {
		return nil, err
	}
	if len(data) > limit {
		return nil, fmt.Errorf("pack file %q exceeds the %d byte limit", name, limit)
	}
	return data, nil
}

func digest(data []byte) string {
	return fmt.Sprintf("sha256:%x", sha256.Sum256(data))
}
