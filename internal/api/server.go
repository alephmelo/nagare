package api

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io/fs"
	"log"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/alephmelo/nagare/internal/autoscaler"
	"github.com/alephmelo/nagare/internal/cluster"
	"github.com/alephmelo/nagare/internal/logbroker"
	"github.com/alephmelo/nagare/internal/models"
	"github.com/alephmelo/nagare/internal/scheduler"
	"github.com/alephmelo/nagare/internal/worker"
)

// Server encapsulates the dependencies for the HTTP API
type Server struct {
	store          *models.Store
	scheduler      *scheduler.Scheduler
	pool           *worker.Pool
	broker         *logbroker.Broker
	coordinator    *cluster.Coordinator   // optional; nil in standalone mode
	as             *autoscaler.Autoscaler // optional; nil when autoscaler not wired in
	allowedOrigins []string
	// apiKey is the shared secret that protects all /api/* routes except
	// /api/webhooks/.  Empty string disables API key enforcement.
	apiKey string
}

// NewServer creates a new API Server instance
func NewServer(store *models.Store, sched *scheduler.Scheduler, pool *worker.Pool, broker *logbroker.Broker, allowedOrigins []string, apiKey string) *Server {
	return &Server{
		store:          store,
		scheduler:      sched,
		pool:           pool,
		broker:         broker,
		allowedOrigins: allowedOrigins,
		apiKey:         apiKey,
	}
}

// WithCoordinator attaches a cluster Coordinator so that /api/workers/* routes
// are served alongside the normal API. Call this before Start().
func (s *Server) WithCoordinator(c *cluster.Coordinator) {
	s.coordinator = c
}

// WithAutoscaler attaches an Autoscaler so that /api/autoscaler/* routes are
// served.  Call this before Start().
func (s *Server) WithAutoscaler(a *autoscaler.Autoscaler) {
	s.as = a
}

// corsMiddleware applies CORS headers based on the server's allowed-origins list.
//
// If allowedOrigins is non-empty, the incoming Origin header is matched against
// the list.  A matching origin is echoed back in Access-Control-Allow-Origin so
// that browsers accept the response.  Non-matching origins receive no CORS
// headers and are therefore blocked by the browser.
//
// If allowedOrigins is empty the middleware falls back to the wildcard "*" so
// that the server is usable out of the box without configuration (a warning is
// emitted at construction time via NewServer — see Start()).
func (s *Server) corsMiddleware(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		origin := r.Header.Get("Origin")
		w.Header().Add("Vary", "Origin")

		allowedOrigin := ""
		if len(s.allowedOrigins) == 0 {
			// Wildcard fallback — no allowlist configured.
			allowedOrigin = "*"
		} else {
			for _, o := range s.allowedOrigins {
				if o == origin {
					allowedOrigin = o
					break
				}
			}
		}

		if allowedOrigin != "" {
			w.Header().Set("Access-Control-Allow-Origin", allowedOrigin)
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")
			// Tell the browser it may cache the preflight result for 10 minutes.
			w.Header().Set("Access-Control-Max-Age", "600")
		}

		if r.Method == http.MethodOptions && r.Header.Get("Access-Control-Request-Method") != "" {
			w.WriteHeader(http.StatusOK)
			return
		}

		next.ServeHTTP(w, r)
	}
}

// apiKeyMiddleware enforces Bearer token authentication on API routes.
// When apiKey is empty the middleware is a no-op (open access).
func (s *Server) apiKeyMiddleware(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.apiKey == "" {
			next(w, r)
			return
		}

		token, bearer := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !bearer || subtle.ConstantTimeCompare([]byte(token), []byte(s.apiKey)) != 1 {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next(w, r)
	}
}

// writeJSON writes v as JSON to the response body.
func writeJSON(w http.ResponseWriter, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v) //nolint:errcheck
}

func queryInt(r *http.Request, name string, fallback, maximum int) int {
	value, err := strconv.Atoi(r.URL.Query().Get(name))
	if err != nil || value < 1 {
		return fallback
	}
	return min(value, maximum)
}

// routes builds the production route tree. Keeping construction separate from
// listening lets route registration and middleware composition be tested
// without opening a real socket.
func (s *Server) routes(frontendFS fs.FS) http.Handler {
	auth := s.apiKeyMiddleware

	mux := http.NewServeMux()

	// DAG endpoints
	mux.HandleFunc("GET /api/stats", auth(s.handleGetStats))
	mux.HandleFunc("POST /api/events", auth(s.handleIngestEvent))
	mux.HandleFunc("GET /api/events/{id}", auth(s.handleGetEvent))
	mux.HandleFunc("GET /api/dags", auth(s.handleGetDAGs))
	mux.HandleFunc("GET /api/dags/errors", auth(s.handleGetDAGErrors))
	mux.HandleFunc("POST /api/dags/{id}/runs", auth(s.handleTriggerDAG))
	mux.HandleFunc("GET /api/dags/{id}/yaml", auth(s.handleGetDAGYAML))
	mux.HandleFunc("POST /api/dags/{id}/pause", auth(s.handlePauseDAG))
	mux.HandleFunc("POST /api/dags/{id}/activate", auth(s.handleActivateDAG))

	// Webhooks are exempt from API key auth — they use per-DAG HMAC-SHA256.
	mux.HandleFunc("/api/webhooks/", s.handleWebhook)

	// Run endpoints
	mux.HandleFunc("GET /api/runs", auth(s.handleGetRuns))
	mux.HandleFunc("GET /api/runs/{id}", auth(s.handleGetRun))
	mux.HandleFunc("GET /api/runs/{runID}/inspection", auth(s.handleGetRunInspection))
	mux.HandleFunc("GET /api/runs/{runID}/inputs", auth(s.handleRunInputs))
	mux.HandleFunc("GET /api/runs/{runID}/artifacts", auth(s.handleListArtifacts))
	mux.HandleFunc("POST /api/runs/{runID}/artifacts", auth(s.handlePublishArtifact))
	mux.HandleFunc("GET /api/runs/{runID}/artifacts/{artifactID}", auth(s.handleGetArtifact))
	mux.HandleFunc("GET /api/runs/{runID}/tasks", auth(s.handleGetRunTasks))
	mux.HandleFunc("GET /api/runs/{runID}/tasks/{taskID}/logs", auth(s.handleTaskLogs))
	mux.HandleFunc("GET /api/runs/{runID}/tasks/{taskID}/attempts", auth(s.handleGetTaskAttempts))
	mux.HandleFunc("POST /api/runs/{runID}/tasks/{taskID}/retry", auth(s.handleRetryTask))
	mux.HandleFunc("POST /api/runs/{runID}/tasks/{taskID}/kill", auth(s.handleKillTask))
	mux.HandleFunc("POST /api/runs/{id}/kill", auth(s.handleKillRun))

	// Metrics endpoints
	mux.HandleFunc("GET /api/metrics/overview", auth(s.handleGetMetricsOverview))
	mux.HandleFunc("GET /api/metrics/timeseries", auth(s.handleGetMetricsTimeSeries))
	mux.HandleFunc("GET /api/metrics/tasks/{id}", auth(s.handleGetTaskMetrics))
	mux.HandleFunc("GET /api/metrics/runs/{id}", auth(s.handleGetRunMetrics))
	mux.HandleFunc("GET /api/metrics/dags/{id}", auth(s.handleGetDAGMetrics))

	// Autoscaler endpoints
	mux.HandleFunc("GET /api/autoscaler/status", auth(s.handleAutoscalerStatus))
	mux.HandleFunc("GET /api/autoscaler/costs", auth(s.handleAutoscalerCosts))

	if frontendFS != nil {
		mux.Handle("/", http.FileServer(http.FS(frontendFS)))
	}

	// Mount cluster worker endpoints when running as a master node.
	if s.coordinator != nil {
		mux.HandleFunc("GET /api/workers", auth(func(w http.ResponseWriter, _ *http.Request) {
			workers := s.coordinator.ListWorkers()
			if workers == nil {
				workers = []cluster.WorkerInfo{}
			}
			writeJSON(w, workers)
		}))
		mux.Handle("/api/workers/", s.coordinator.Handler())
	}

	return s.corsMiddleware(mux.ServeHTTP)
}

// Start launches the HTTP server
func (s *Server) Start(ctx context.Context, addr string, frontendFS fs.FS) error {
	if len(s.allowedOrigins) == 0 {
		log.Println("WARNING: cors.allowed_origins is not configured — CORS is open to all origins (*). Set allowed_origins in nagare.yaml for production use.")
	}
	if s.apiKey == "" {
		log.Println("WARNING: api_key is not configured — all API routes are unauthenticated. Set api_key in nagare.yaml or use --api-key for production use.")
	}

	log.Printf("Starting Nagare API on %s", addr)
	srv := &http.Server{
		Addr:        addr,
		Handler:     s.routes(frontendFS),
		BaseContext: func(net.Listener) context.Context { return ctx },
		// Prevent slow-loris / header-flooding attacks and stale keepalive
		// connections from exhausting goroutines. WriteTimeout is intentionally
		// absent so that long-lived SSE streams (handleTaskLogs) are not killed.
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
	stopped := make(chan error, 1)
	stop := context.AfterFunc(ctx, func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err := srv.Shutdown(shutdownCtx)
		if err != nil {
			_ = srv.Close()
		}
		stopped <- err
	})
	err := srv.ListenAndServe()
	if !stop() {
		if shutdownErr := <-stopped; shutdownErr != nil {
			return shutdownErr
		}
	}
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
