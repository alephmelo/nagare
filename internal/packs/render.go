package packs

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

type lockfile struct {
	SchemaVersion  string            `json:"schema_version"`
	PackID         string            `json:"pack_id"`
	PackVersion    string            `json:"pack_version"`
	ManifestDigest string            `json:"manifest_digest"`
	Compatibility  Compatibility     `json:"compatibility"`
	Workflows      []WorkflowPin     `json:"workflows"`
	Assets         map[string]string `json:"assets"`
}

// Render exports the exact verified bytes. It reserves a new destination and
// writes the lockfile last so a reader can identify a complete export.
func (p *Pack) Render(destination string) (err error) {
	if err := p.Validate(); err != nil {
		return err
	}
	lock, err := json.MarshalIndent(lockfile{
		SchemaVersion:  p.manifest.SchemaVersion,
		PackID:         p.manifest.ID,
		PackVersion:    p.manifest.Version,
		ManifestDigest: p.inspection.ManifestDigest,
		Compatibility:  p.inspection.Compatibility,
		Workflows:      p.inspection.Workflows,
		Assets:         p.manifest.Assets,
	}, "", "  ")
	if err != nil {
		return err
	}
	if err := os.Mkdir(destination, 0750); err != nil {
		return fmt.Errorf("create new render destination: %w", err)
	}
	defer func() {
		if err != nil {
			if cleanupErr := os.RemoveAll(destination); cleanupErr != nil {
				err = errors.Join(err, fmt.Errorf("clean incomplete render: %w", cleanupErr))
			}
		}
	}()
	root, err := os.OpenRoot(destination)
	if err != nil {
		return err
	}
	defer root.Close()
	for _, file := range p.files {
		if err := writeFile(root, file.name, file.data); err != nil {
			return err
		}
	}
	return writeFile(root, lockName, append(lock, '\n'))
}

func writeFile(root *os.Root, name string, data []byte) error {
	components := strings.Split(name, "/")
	for i := 1; i < len(components); i++ {
		dir := filepath.Join(components[:i]...)
		if err := root.Mkdir(dir, 0750); err != nil && !errors.Is(err, os.ErrExist) {
			return err
		}
	}
	local, err := filepath.Localize(name)
	if err != nil {
		return err
	}
	f, err := root.OpenFile(local, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0640)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	return errors.Join(err, f.Close())
}
