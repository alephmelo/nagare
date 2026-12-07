package main

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/alephmelo/nagare/internal/api"
	"github.com/alephmelo/nagare/internal/autoscaler"
	"github.com/alephmelo/nagare/internal/cli"
	"github.com/alephmelo/nagare/internal/cluster"
	"github.com/alephmelo/nagare/internal/config"
	"github.com/alephmelo/nagare/internal/logbroker"
	"github.com/alephmelo/nagare/internal/models"
	"github.com/alephmelo/nagare/internal/scheduler"
	"github.com/alephmelo/nagare/internal/tasklifecycle"
	"github.com/alephmelo/nagare/internal/worker"
)

var (
	version = "dev"
	commit  = ""
	date    = ""
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "packs" {
		if status := cli.RunPacks(os.Args[2:], version, os.Stdout, os.Stderr); status != 0 {
			os.Exit(status)
		}
		return
	}

	// Dispatch CLI subcommands (e.g. "nagare dags", "nagare trigger ...") before
	// falling through to the server flag parsing. This keeps the existing
	// --worker / default-master interface completely untouched.
	if len(os.Args) > 1 && cli.IsCommand(os.Args[1]) {
		cli.Run(os.Args[1:])
		return
	}

	// ----- CLI flags ---------------------------------------------------------
	workerMode := flag.Bool("worker", false, "Run in worker-only mode (connect to a master)")
	joinAddr := flag.String("join", "", "Master address for worker mode (e.g. http://host:8080)")
	poolsFlag := flag.String("pools", "default", "Comma-separated pool names this worker serves")
	token := flag.String("token", "", "Shared secret for master-worker authentication")
	port := flag.String("port", ":8080", "Listen address for the master API server")
	masterAddr := flag.String("master-addr", "", "Public address of this master, passed to cloud workers via --join (e.g. http://1.2.3.4:8080). Defaults to http://localhost<port>.")
	dbPath := flag.String("db", "nagare.db", "SQLite database path")
	dagsDir := flag.String("dags", "dags", "Directory containing DAG definitions")
	configPath := flag.String("config", "nagare.yaml", "Server configuration path")
	showVersion := flag.Bool("version", false, "Print the Nagare version")
	apiKey := flag.String("api-key", "", "API key to protect all /api/* routes (overrides nagare.yaml and NAGARE_API_KEY env var)")
	flag.Parse()

	if *showVersion {
		fmt.Printf("nagare %s", version)
		if commit != "" {
			fmt.Printf(" (%s, %s)", commit, date)
		}
		fmt.Println()
		return
	}

	if *workerMode {
		if err := runWorker(*joinAddr, *poolsFlag, workerToken(*token)); err != nil {
			log.Fatal(err)
		}
		return
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	err := runMaster(ctx, *port, *masterAddr, *dbPath, *dagsDir, *configPath, workerToken(*token), *apiKey)
	stop()
	if err != nil {
		log.Fatalf("Master stopped with error: %v", err)
	}
}

func workerToken(flagValue string) string {
	if flagValue != "" {
		return flagValue
	}
	return os.Getenv("NAGARE_WORKER_TOKEN")
}

// runMaster starts the full Nagare master node: scheduler + local worker pool +
// optional cluster coordinator for remote workers + HTTP API.
func runMaster(ctx context.Context, addr, masterAddr, dbPath, dagsDir, configPath, token, apiKeyFlag string) error {
	log.Println("Booting up Nagare: Lean Airflow in Go")

	// Ensure dags directory exists.
	if err := os.MkdirAll(dagsDir, 0750); err != nil {
		return fmt.Errorf("create DAG directory: %w", err)
	}

	// 0. Load configuration.
	cfg, err := config.LoadConfig(configPath)
	if err != nil {
		return fmt.Errorf("load configuration: %w", err)
	}
	log.Printf("Loaded configuration with %d worker pools", len(cfg.WorkerPools))

	// Resolve API key: flag > NAGARE_API_KEY env var > nagare.yaml api_key.
	resolvedAPIKey := cfg.APIKey
	if envKey := os.Getenv("NAGARE_API_KEY"); envKey != "" {
		resolvedAPIKey = envKey
	}
	if apiKeyFlag != "" {
		resolvedAPIKey = apiKeyFlag
	}

	// 1. Initialize SQLite database.
	store, err := models.NewStore(dbPath)
	if err != nil {
		return fmt.Errorf("initialize database: %w", err)
	}
	defer store.Close()

	// 2. Initialize scheduler and load DAGs.
	lifecycle := tasklifecycle.New(store)
	sched := scheduler.NewSchedulerWithLifecycle(store, lifecycle)
	wake := make(chan struct{}, 1)
	notify := func() {
		select {
		case wake <- struct{}{}:
		default:
		}
	}
	lifecycle.SetProgressNotifier(notify)
	sched.SetProgressNotifier(notify)
	sched.SetMaxMapItems(cfg.MaxMapItems)
	if err := sched.LoadDAGs(dagsDir); err != nil {
		return fmt.Errorf("load DAGs: %w", err)
	}

	getDAG := sched.GetDAG

	// 3. Initialize log broker and local worker pool.
	broker := logbroker.NewBroker()
	sched.SetBroker(broker)
	pool := worker.NewPoolWithLifecycle(store, lifecycle, getDAG, sched.TriggerDAG, cfg.WorkerPools, broker)
	pool.EnableRemotePools()
	pool.SetLocalEnvAllowlist(cfg.LocalTaskEnv)
	pool.SetDispatchNotifier(notify)
	pool.SetGuardedTrigger(sched.TriggerDAGForAttempt)
	sched.SetTaskStopper(pool)

	// 4. Initialize cluster coordinator (always-on; only used when remote
	//    workers connect — zero overhead when no workers register).
	coord := cluster.NewCoordinatorWithLifecycle(store, lifecycle, getDAG, 60*time.Second, token)
	coord.SetBroker(broker)

	if resolvedAPIKey != "" {
		coord.RequireWorkerToken()
		if cfg.Autoscaler.Enabled && token == "" {
			return errors.New("autoscaling with dashboard authentication requires a worker token")
		}
	}

	// 5. Initialize autoscaler when enabled.
	//    The coordinator implements StatsSource; a storeAdapter translates
	//    models.Store into the autoscaler's InstanceStore interface.
	var as *autoscaler.Autoscaler
	if cfg.Autoscaler.Enabled {
		provider, err := autoscaler.NewProvider(cfg.Autoscaler)
		if err != nil {
			return fmt.Errorf("initialize autoscaler provider %q: %w", cfg.Autoscaler.Provider, err)
		}
		storeAdapt := autoscaler.NewStoreAdapter(store)
		as = autoscaler.New(cfg.Autoscaler, provider, coord, storeAdapt, sched.GetDAGs)
		coord.SetAutoscaler(as)
		log.Printf("Autoscaler: initialized (provider=%s, max=%d)", cfg.Autoscaler.Provider, cfg.Autoscaler.MaxCloudWorkers)
	} else {
		// Disabled autoscaler: pass a no-op instance store so coordinator still works.
		as = autoscaler.New(cfg.Autoscaler, nil, coord, autoscaler.NewStoreAdapter(store), sched.GetDAGs)
	}

	// 6. Initialize API server and attach coordinator and autoscaler.
	apiServer := api.NewServer(store, sched, pool, broker, cfg.CORS.AllowedOrigins, resolvedAPIKey)
	apiServer.WithCoordinator(coord)
	apiServer.WithAutoscaler(as)

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// 7. Recover persisted orchestration before workers can claim queued work.
	//    Map setup remains replayable; stale executor-owned running attempts are
	//    completed through the lifecycle so their configured retry policy wins.
	if n, err := recoverStartupState(store, lifecycle, sched); err != nil {
		log.Printf("Warning: startup recovery encountered errors: %v", err)
	} else if n > 0 {
		log.Printf("Startup: reconciled %d stale running task attempt(s)", n)
	}

	// 8. Start local workers, autoscaler, and API server.
	pool.Start(ctx)

	// Start the autoscaler background loop (no-op when disabled).
	// masterAddr is the address cloud workers will use to connect back to this
	// master via --join.  It defaults to http://localhost<port> (works for
	// Docker provider) but must be set to a publicly reachable address when
	// using the AWS provider.
	effectiveMasterAddr := masterAddr
	if effectiveMasterAddr == "" {
		effectiveMasterAddr = defaultMasterURL(addr)
	}
	var services sync.WaitGroup
	services.Add(2)
	go func() {
		defer services.Done()
		as.Run(ctx, 30*time.Second, effectiveMasterAddr, token)
	}()

	go func() {
		defer services.Done()
		t := time.NewTicker(30 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				coord.ExpireStaleWorkersContext(ctx)
			}
		}
	}()

	serverDone := make(chan error, 1)
	go func() { serverDone <- apiServer.Start(ctx, addr, frontendFS()) }()

	notify() // Recover queued work promptly, including work saved before shutdown.
	serverErr := runSchedulingLoop(ctx, sched, pool, dagsDir, wake, serverDone)
	cancel()
	poolErr := pool.Stop()
	services.Wait()
	if !serverErr.serverStopped {
		serverErr.err = <-serverDone
	}
	return errors.Join(serverErr.err, poolErr)
}

func defaultMasterURL(addr string) string {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return "http://" + addr
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "localhost"
	}
	return "http://" + net.JoinHostPort(host, port)
}

type schedulingResult struct {
	err           error
	serverStopped bool
}

func runSchedulingLoop(ctx context.Context, sched *scheduler.Scheduler, pool *worker.Pool, dagsDir string, wake <-chan struct{}, serverDone <-chan error) schedulingResult {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	log.Println("Nagare is running. Press Ctrl+C to exit.")
	for {
		select {
		case <-ctx.Done():
			return schedulingResult{}
		case err := <-serverDone:
			return schedulingResult{err: err, serverStopped: true}
		case <-wake:
			if err := sched.Progress(); err != nil {
				log.Printf("Scheduler progression error: %v", err)
			}
		case <-ticker.C:
			if err := sched.LoadDAGs(dagsDir); err != nil {
				log.Printf("Scheduler DAG reload error: %v", err)
			}
			if err := sched.Tick(); err != nil {
				log.Printf("Scheduler tick error: %v", err)
			}
		}
		if err := pool.Dispatch(); err != nil {
			log.Printf("Worker dispatch error: %v", err)
		}
	}
}

func recoverStartupState(
	store *models.Store,
	lifecycle *tasklifecycle.Lifecycle,
	sched *scheduler.Scheduler,
) (int, error) {
	running, err := store.GetTasksByStatus(models.TaskRunning)
	if err != nil {
		return 0, fmt.Errorf("load stale running attempts: %w", err)
	}

	reconciled := 0
	var recoveryErrs []error
	for _, attempt := range running {
		run, runErr := store.GetDagRun(attempt.RunID)
		if runErr != nil {
			recoveryErrs = append(recoveryErrs,
				fmt.Errorf("load run for stale attempt %s: %w", attempt.ID, runErr))
			continue
		}
		dag, _ := sched.GetDAG(run.DAGID)
		var taskDef *models.TaskDef
		if dag != nil {
			taskDef = dag.FindTaskForInstance(attempt.TaskID)
		}
		if taskDef != nil && taskDef.Type == "map" && taskDef.ID == attempt.TaskID {
			setup, setupErr := store.GetMapSetup(attempt.ID)
			if setupErr == nil && attempt.StartedAt != nil && attempt.StartedAt.Equal(setup.StartedAt) {
				// Only a durable binding with the same lifecycle watermark
				// proves scheduler ownership. It is replayed below.
				continue
			}
			if setupErr != nil && !errors.Is(setupErr, sql.ErrNoRows) {
				recoveryErrs = append(recoveryErrs,
					fmt.Errorf("load map setup for stale attempt %s: %w", attempt.ID, setupErr))
				continue
			}
		}

		retries := 0
		if taskDef != nil {
			retries = taskDef.Retries
		}
		disposition, completeErr := lifecycle.Complete(tasklifecycle.Completion{
			AttemptID:   attempt.ID,
			Output:      "task interrupted by master restart",
			Retries:     retries,
			CompletedAt: time.Now().UTC(),
		})
		if completeErr != nil {
			recoveryErrs = append(recoveryErrs,
				fmt.Errorf("complete stale attempt %s: %w", attempt.ID, completeErr))
			continue
		}
		if disposition == tasklifecycle.Applied {
			reconciled++
		}
	}
	if err := sched.PromotePendingTasks(); err != nil {
		recoveryErrs = append(recoveryErrs, fmt.Errorf("replay scheduler setup: %w", err))
	}
	return reconciled, errors.Join(recoveryErrs...)
}

// runWorker starts a worker-only node that registers with and polls a master.
func runWorker(masterAddr, poolsFlag, token string) error {
	if masterAddr == "" {
		return errors.New("--join is required in worker mode (e.g. --join http://master:8080)")
	}

	pools := strings.Split(poolsFlag, ",")
	for i, p := range pools {
		pools[i] = strings.TrimSpace(p)
	}

	hostname, _ := os.Hostname()
	log.Printf("Starting Nagare worker (host=%s, pools=%v, master=%s)", hostname, pools, masterAddr)

	cfg := cluster.RemoteWorkerConfig{
		MasterAddr:          masterAddr,
		Pools:               pools,
		Hostname:            hostname,
		MaxTasks:            4,
		Token:               token,
		PollInterval:        2 * time.Second,
		HeartbeatInterval:   10 * time.Second,
		CancelCheckInterval: 5 * time.Second,
	}

	rw := cluster.NewRemoteWorker(cfg)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := rw.RegisterContext(ctx); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("register with master: %w", err)
	}

	rw.Run(ctx)
	log.Println("Worker stopped")
	return nil
}
