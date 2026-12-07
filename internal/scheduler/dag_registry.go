package scheduler

import (
	"fmt"
	"log"
	"maps"
	"os"
	"path/filepath"
	"time"

	"github.com/alephmelo/nagare/internal/models"
	"github.com/robfig/cron/v3"
	"gopkg.in/yaml.v3"
)

type cachedDAGFile struct {
	info     os.FileInfo
	dag      *models.DAGDef
	source   string
	schedule cron.Schedule
	err      error
}

type webhookRoute struct {
	method string
	path   string
}

// GetDAGs returns a snapshot of loaded, immutable DAG definitions.
func (s *Scheduler) GetDAGs() map[string]*models.DAGDef {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return maps.Clone(s.dags)
}

// GetDAG looks up a single loaded, immutable DAG definition.
func (s *Scheduler) GetDAG(id string) (*models.DAGDef, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	dag, ok := s.dags[id]
	return dag, ok
}

// DAGSource returns the source captured at the last successful load.
func (s *Scheduler) DAGSource(id string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	source, ok := s.sources[id]
	return source, ok
}

// WebhookDAG looks up the unique loaded DAG for this webhook route.
func (s *Scheduler) WebhookDAG(method, path string) (*models.DAGDef, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	dag, ok := s.webhooks[webhookRoute{method, path}]
	return dag, ok
}

func (s *Scheduler) IsDAGPaused(dagID string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.pausedDAGs[dagID]
}

// PauseDAG pauses the schedule while allowing manual runs.
func (s *Scheduler) PauseDAG(dagID string) error { return s.setDAGPaused(dagID, true) }

// ActivateDAG resumes a previously paused schedule.
func (s *Scheduler) ActivateDAG(dagID string) error { return s.setDAGPaused(dagID, false) }

func (s *Scheduler) setDAGPaused(dagID string, paused bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.dags[dagID]; !ok {
		return fmt.Errorf("DAG %s not found", dagID)
	}
	if err := s.store.SetDAGPaused(dagID, paused); err != nil {
		return err
	}
	if paused {
		s.pausedDAGs[dagID] = true
	} else {
		delete(s.pausedDAGs, dagID)
	}
	return nil
}

func (s *Scheduler) GetDAGErrors() map[string]string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return maps.Clone(s.dagErrors)
}

// LoadDAGs reloads added or changed definitions and atomically publishes the
// resulting registry. Unchanged files reuse their last parse result.
func (s *Scheduler) LoadDAGs(dirPath string) error {
	s.loadMu.Lock()
	defer s.loadMu.Unlock()
	entries, err := os.ReadDir(dirPath)
	if err != nil {
		return err
	}
	dags := make(map[string]*models.DAGDef)
	sources := make(map[string]string)
	schedules := make(map[string]cron.Schedule)
	webhooks := make(map[webhookRoute]*models.DAGDef)
	failures := make(map[string]string)
	files := make(map[string]cachedDAGFile)

	for _, entry := range entries {
		ext := filepath.Ext(entry.Name())
		if entry.IsDir() || (ext != ".yaml" && ext != ".yml") {
			continue
		}
		path := filepath.Join(dirPath, entry.Name())
		info, err := entry.Info()
		if err != nil {
			failures[entry.Name()] = err.Error()
			continue
		}
		if !info.Mode().IsRegular() {
			continue
		}
		file, ok := s.dagFiles[path]
		if !ok || !sameDAGFile(file.info, info) {
			file = s.loadDAGFile(path, info)
		}
		files[path] = file
		if file.err != nil {
			failures[entry.Name()] = file.err.Error()
			continue
		}
		dag := file.dag
		if _, exists := dags[dag.ID]; exists {
			failures[entry.Name()] = fmt.Sprintf("Conflict: DAG ID '%s' is already defined by another loaded file.", dag.ID)
			continue
		}
		if trigger := dag.Trigger; trigger != nil && trigger.Type == "webhook" {
			route := webhookRoute{trigger.RequestMethod(), trigger.Path}
			if previous := webhooks[route]; previous != nil {
				failures[entry.Name()] = fmt.Sprintf("webhook route %s %s is already defined by DAG %s", route.method, route.path, previous.ID)
				continue
			}
			webhooks[route] = dag
		}
		dags[dag.ID] = dag
		sources[dag.ID] = file.source
		schedules[dag.ID] = file.schedule
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	for file, message := range failures {
		if s.dagErrors[file] != message {
			log.Printf("DAG %s: %s", file, message)
		}
	}
	for id, dag := range dags {
		if _, exists := s.lastExec[id]; exists {
			continue
		}
		start := time.Now()
		if dag.Catchup != nil && *dag.Catchup {
			latest, err := s.store.LastScheduledExecution(id)
			if err != nil {
				return err
			}
			if !latest.IsZero() {
				start = latest
			}
		}
		s.lastExec[id] = start
	}

	s.dagFiles = files
	s.dags = dags
	s.sources = sources
	s.cronSchedules = schedules
	s.webhooks = webhooks
	s.dagErrors = failures
	return nil
}

func sameDAGFile(a, b os.FileInfo) bool {
	return a.Size() == b.Size() && a.ModTime().Equal(b.ModTime()) && os.SameFile(a, b)
}

func (s *Scheduler) loadDAGFile(path string, info os.FileInfo) cachedDAGFile {
	file := cachedDAGFile{info: info}
	data, err := os.ReadFile(path)
	if err != nil {
		file.err = fmt.Errorf("failed to read: %w", err)
		return file
	}
	dag, err := models.ParseDAGWithItemLimit(data, s.maxMapItems)
	if err != nil {
		file.err = fmt.Errorf("failed to parse YAML: %w", err)
		return file
	}
	if err := dag.Validate(); err != nil {
		file.err = fmt.Errorf("validation failed: %w", err)
		return file
	}
	if dag.Schedule != "" && dag.Schedule != "workflow_dispatch" {
		file.schedule, err = schedulerCronParser.Parse(dag.Schedule)
		if err != nil {
			file.err = err
			return file
		}
	}
	source, err := publicDAGSource(data, dag)
	file.dag, file.source, file.err = dag, source, err
	return file
}

// publicDAGSource strips legacy inline secrets while keeping the unexpanded
// source. Decode aliases and merges before redacting the resolved field.
func publicDAGSource(data []byte, dag *models.DAGDef) (string, error) {
	if dag.Trigger == nil || dag.Trigger.Secret == "" {
		return string(data), nil
	}
	var raw map[string]any
	if err := yaml.Unmarshal(data, &raw); err != nil {
		return "", err
	}
	if trigger, ok := raw["trigger"].(map[string]any); ok {
		delete(trigger, "secret")
	}
	redacted, err := yaml.Marshal(raw)
	return string(redacted), err
}

func (s *Scheduler) validateDefinition(dag *models.DAGDef) error {
	s.mu.RLock()
	_, loaded := s.sources[dag.ID]
	loaded = loaded && s.dags[dag.ID] == dag
	s.mu.RUnlock()
	if loaded {
		return nil
	}
	return dag.Validate()
}
