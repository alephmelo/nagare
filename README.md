# Nagare (流れ)

Nagare (Japanese for "flow" or "stream") is a single-binary DAG orchestrator and workflow engine.

SQLite stores workflow state locally. Nagare runs command tasks on the host or in Docker and supports native cron schedules, remote workers, and a web dashboard.

## Features

- YAML workflows with cron schedules, dependency ordering, and dynamic fan-out.
- SQLite persistence for run, attempt, and execution metrics.
- Local and remote worker pools with task timeouts and cancellation.
- Docker tasks with resource limits, GPU passthrough, and volume mounts.
- An embedded dashboard for run status, live logs, and metrics.

---

## Quick Start

### 1. Download and Run
Download a [release binary](https://github.com/alephmelo/nagare/releases) for your operating system and architecture. Run it from a working directory where Nagare can create its database and DAG directory.

```bash
chmod +x nagare
./nagare
```

To build the release-style binary from source, install the frontend dependencies and build both components.

```bash
(cd web && npm ci)
make build
```

For an API-only binary, run `CGO_ENABLED=1 go build -o nagare .`. Both builds can run remote workers. See the [autoscaler guide](docs/autoscaler.md#docker-provider) for the worker image.

On boot, Nagare will automatically:
- Create the `nagare.db` SQLite database if it doesn't exist.
- Provision the schema.
- Create a `dags/` folder if it doesn't exist.
- Start the master API, scheduler, and local workers on `http://localhost:8080`. Binaries built with the dashboard serve it at the same address.

### 2. Create your first DAG
Put a YAML file in `dags/`. Nagare picks up new or updated DAG definitions on its periodic reload. Use `--dags examples/dags` to try the separate [example workflows](examples/dags/), which use manual triggers.

Create `dags/hello.yaml`:
```yaml
id: hello_world
description: "A fast test pipeline"
schedule: "* * * * *" # Run every minute
tasks:
  - id: t1
    type: command
    command: "echo 'Step 1 complete'"

  - id: t2
    type: command
    command: "echo 'Step 2 complete'"
    depends_on:
      - t1
```
The scheduler checks cron schedules every 5 seconds. When the rule matches, Nagare queues `t1`. Its completion wakes the scheduler so it can queue `t2` promptly.

### 3. Environment Variables
Set per-task environment variables through `env`. Nagare also provides `NAGARE_EXECUTION_DATE` and `NAGARE_SCHEDULED_TIME`.

```yaml
id: env_test
schedule: workflow_dispatch
tasks:
  - id: print_region
    type: command
    env:
      REGION: eu-central-1
    command: 'printf "%s\n" "$REGION"'
```

Local command tasks inherit `PATH`, `HOME`, `TMPDIR`, `LANG`, `LC_ALL`, `LC_CTYPE`, and `TZ` when present. Add other approved host variables to `local_task_env` in `nagare.yaml`, such as `local_task_env: [MY_TOOL_CACHE]`. Names prefixed with `NAGARE_` and `AWS_` stay out of host inheritance. Remote assignments and containers receive scoped task variables and execution metadata.

### 4. Managing Execution
If a step takes too long or you need to cancel a DAG run:
- Navigate to the **Dashboard** (`http://localhost:8080`) to see active runs.
- Click the stop icon next to any `RUNNING` workflow to kill the entire run.
- Click the Run ID to view individual step logs.
- Click a running step’s stop icon to cancel it. A run that transitions to cancelled also stops its remaining active tasks.

### 5. Dynamic Map Tasks
Nagare allows you to dynamically fan-out a pipeline using the standard output of a previous task. If a task outputs a JSON array of strings, you can iterate over it using a `type: map` task.

```yaml
id: map_reduce
description: "Dynamic map-reduce"
schedule: "workflow_dispatch"
tasks:
  - id: get_files
    type: command
    command: "echo '[\"a.csv\", \"b.csv\"]'"

  - id: process_file
    type: map
    map_over: get_files
    command: |
      printf 'Processing %s\n' "$NAGARE_MAP_ITEM"
```
Nagare passes each item in `NAGARE_MAP_ITEM` and leaves the command text unchanged. This works for dynamic map tasks and `with_items` lists. Migrate existing `{{item}}` templates to quoted shell expansions. Downstream tasks wait for the mapped group. Dynamic maps are bounded by `max_map_items` in `nagare.yaml`.

### 6. Signed Webhooks

A DAG can receive a webhook under `/api/webhooks/`. Set the named signing secret in the master environment and configure the sender with the same secret. Nagare verifies an HMAC-SHA256 signature over the raw body before applying the jq expressions in `extract_payload`. The default signature header is `X-Hub-Signature-256` in the format `sha256=<hex digest>`. The request body limit is 1 MiB.

```yaml
id: webhook_demo
schedule: workflow_dispatch
trigger:
  type: webhook
  path: /api/webhooks/github
  method: POST
  secret_env: NAGARE_WEBHOOK_GITHUB_SECRET
  extract_payload:
    COMMIT_AUTHOR: .pusher.name
    COMMIT_HASH: .head_commit.id
tasks:
  - id: print_payload
    type: command
    command: |
      echo "Author: $COMMIT_AUTHOR"
      echo "Commit: $COMMIT_HASH"
```

The [example webhook DAG](examples/dags/webhook_example.yaml) can be copied into an explicitly configured DAG directory.

### 7. Distributed Workers
Nagare can scale horizontally by running the same binary as a **worker-only node** that connects to a master over HTTP. No external broker or coordination service is needed.

Configure the same `NAGARE_WORKER_TOKEN` on the master and each remote worker. The `--token` flag overrides that environment variable. The standard master starts with `./nagare`. On each worker, supply the master address and pool names.

```bash
./nagare --worker --join https://nagare.example.com --pools gpu,cpu
```

Workers register on startup and again when the master loses their registration. They fill available slots in a burst, poll every 2 seconds when idle, send heartbeats every 10 seconds, and check running tasks for cancellation every 5 seconds. The master expires workers after 60 seconds of silence and applies the DAG attempt’s retry policy to work those workers owned.

#### Master and worker flags

| Flag | Default | Description |
|---|---|---|
| `--worker` | `false` | Run in worker mode |
| `--join` | — | Master address for worker mode |
| `--pools` | `default` | Comma-separated pool names this worker serves |
| `--token` | `NAGARE_WORKER_TOKEN` | Shared Bearer credential for worker protocol requests |
| `--port` | `:8080` | Master API listen address |
| `--master-addr` | Local master address | Address provisioned workers use to join |
| `--db` | `nagare.db` | SQLite database path |
| `--dags` | `dags` | Directory containing DAG definitions |
| `--config` | `nagare.yaml` | Master configuration path |
| `--api-key` | Configured API key | Overrides `NAGARE_API_KEY` and YAML `api_key` |
| `--version` | `false` | Print version and exit |

#### Routing tasks to specific workers
Use `pool:` in your DAG task definition alongside the `--pools` flag on worker nodes:
```yaml
tasks:
  - id: train_model
    type: command
    command: "python train.py"
    pool: gpu          # only dispatched to workers started with --pools gpu
```

Set a pool’s local size to `0` to leave its tasks for remote workers. Tasks in unlisted pools also remain queued for matching remote workers. The master handles `trigger_dag` tasks on its own control-plane queue.

### 8. Container Executor
Add an `image` field to run a command task in a Docker container. Nagare pulls the image automatically if it is not present locally and streams pull progress to the task log. The container is removed after execution.

```yaml
id: container_demo
description: "Run a Python step inside a Docker container"
schedule: "workflow_dispatch"
tasks:
  - id: run_python
    type: command
    image: "python:3.12-slim"          # Docker image — triggers the container executor
    workdir: "/data"                   # Working directory inside the container
    network_mode: none
    read_only_rootfs: true
    volumes:
      - "/tmp/input:/data:ro"          # host_path:container_path[:ro|rw]
      - "/tmp/output:/out:rw"
    resources:
      cpus: "1.0"                      # Fractional CPU limit (maps to --cpus)
      memory: "512m"                   # Memory limit: b / k / m / g suffix
      gpus: "all"                      # GPU passthrough
      pids_limit: 256
    command: |
      python3 process.py
```

#### Container field reference

| Field | Required | Description |
|---|---|---|
| `image` | yes (to opt in) | Docker image name, e.g. `python:3.12-slim`, `nvidia/cuda:12.3.1-base-ubuntu22.04` |
| `workdir` | no | Working directory set inside the container (`WORKDIR`) |
| `volumes` | no | List of bind mounts in `host_path:container_path[:ro\|rw]` format |
| `resources.cpus` | no | Fractional CPU count, e.g. `"0.5"`, `"4"` |
| `resources.memory` | no | Memory limit with suffix: `"256m"`, `"2g"`, `"1073741824"` |
| `resources.gpus` | no | A positive integer string, `"all"`, or `"0"` for no GPU |
| `resources.pids_limit` | no | Maximum processes, default 256 |
| `network_mode` | no | `default` for standard Docker networking or `none` |
| `read_only_rootfs` | no | Mount the container root filesystem read-only |

Container tasks use `command`, run with Linux capabilities dropped and use the no-new-privileges setting. GPU passthrough requires the [NVIDIA Container Toolkit](https://docs.nvidia.com/datacenter/cloud-native/container-toolkit/install-guide.html) on the host.

See the [container example](examples/dags/container_example.yaml) for a runnable workflow.

## CLI commands

Use `nagare <command> --help` for command flags. Commands support `--api URL` and `--api-key KEY` before or after positional arguments. Their environment defaults are `NAGARE_API_URL` (defaults to `http://localhost:8080`) and `NAGARE_API_KEY`. Use `--json` on listing and inspection commands for machine-readable output.

| Command | Purpose |
|---|---|
| `dags` | List DAGs |
| `trigger <dag_id> [--inputs FILE]` | Start a manual run and optionally supply a JSON input file |
| `pause <dag_id>` / `activate <dag_id>` | Pause or resume a schedule |
| `runs [--dag ID] [--status STATUS] [--limit N]` | List recent runs |
| `run <run_id>` / `tasks <run_id>` | Inspect a run or its tasks |
| `logs <run_id> <task_id>` | Stream task output |
| `retry <run_id> <task_id>` | Retry a task |
| `kill <run_id> [task_id]` | Cancel a run or task |
| `stats` / `workers` | Inspect the control plane and connected workers |

For the pinned architecture swarm, use [the operator guide](.agents/skills/run-nagare-swarm/references/operations.md). The master seals the launch key after triggering. Use `scripts/nagare-swarm status` for local progress, or supply the retained key through `SWARM_OPERATOR_API_KEY` for authenticated swarm CLI commands.

---
## Observability

Nagare automatically collects resource metrics for every task execution — no configuration required. Metrics are stored in the embedded SQLite database and exposed via a dedicated dashboard page and REST API.

### What is collected

| Metric | Local process | Docker container |
|---|---|---|
| Wall-clock duration (ms) | yes | yes |
| Peak memory usage (bytes) | yes (`rusage.Maxrss`) | yes (Docker Stats API) |
| CPU user time (ms) | yes | yes (total CPU delta) |
| CPU kernel time (ms) | yes | — |
| Exit code | yes | yes |
| Executor type | `local` | `docker` |

> On Linux, `rusage.Maxrss` is in kilobytes; on macOS it is in bytes. Nagare normalises both to bytes automatically.

### Metrics Dashboard (`/metrics`)

The **Observability → Metrics** page in the web UI provides:

- **Overview stat cards** — total tasks tracked, average duration, peak memory, overall success rate for the selected time window.
- **Duration trend** — area chart of average task duration over time.
- **Memory trend** — bar chart of peak memory usage over time.
- **CPU trend** — area chart of CPU consumption over time.
- **Per-DAG breakdown** — success-rate progress bars and a DAG performance summary table.
- **Slowest tasks** and **recent task executions** tables.

Use the time-window selector (1 h / 6 h / 24 h / 7 d / 30 d) and the DAG filter to narrow the view.

### Inline task metrics

In the **Runs → Run Detail** view, each completed task row displays its duration and peak memory consumption directly next to the task name as small badges — no need to navigate to the metrics page for a quick sanity check.

### Metrics API

| Endpoint | Description |
|---|---|
| `GET /api/metrics/overview?since=24h` | Aggregate stats for the given window |
| `GET /api/metrics/timeseries?since=24h` | Time-series data points (duration, memory, CPU) |
| `GET /api/metrics/tasks/{taskInstanceID}` | Metrics for a specific task instance |
| `GET /api/metrics/runs/{runID}` | All task metrics for a run |
| `GET /api/metrics/dags/{dagID}?since=24h&limit=50` | Per-task metrics for a DAG |

`since` accepts `1h`, `6h`, `24h`, `7d`, or `30d`.

---
## Authentication

Set an API key to protect dashboard and operator requests. Nagare checks these sources in priority order.

1. The `--api-key` flag.
2. The `NAGARE_API_KEY` environment variable.
3. The `api_key` field in `nagare.yaml`.

Operator routes, including `GET /api/workers`, use `Authorization: Bearer <key>`. The dashboard prompts for the key and keeps it in the current page’s memory. Reloading the page prompts again. **Disconnect** clears the in-memory key.

Worker protocol routes under `/api/workers/` use a separate worker token. When
dashboard authentication is enabled, set `NAGARE_WORKER_TOKEN` on both the
master and remote workers. Autoscaling requires this worker token in an
authenticated deployment. Webhook routes use the
[DAG’s signing secret](#6-signed-webhooks).

---
## Workflow data and packs

See [Run inputs, Artifacts, and event waits](docs/workflow-data.md) for immutable
input JSON, typed Artifact publication, and durable event triggers. See
[Workflow Packs](docs/workflow-packs.md) for local validation and rendering.

## Development

If you want to contribute to the Nagare codebase and run the Next.js React frontend and Go API backend simultaneously with hot-reloading:

### Prerequisites

- Go 1.24 or newer and a C compiler for SQLite
- Node.js LTS and npm
- `mprocs` and `air` for the development launcher

### Running the Dev Environment
We use `mprocs` to multiplex the frontend and backend into a single readable terminal, and `air` to hot-reload the Go binary.

```bash
(cd web && npm ci)
make dev
```

Open `http://localhost:3000` for the hot-reloading Next.js dashboard. It proxies API requests to the Go development server on `http://localhost:8080`. Run `make test` for the Go race tests and `make lint` for Go lint, frontend lint, and TypeScript checks.


### Exiting the Dev Environment
Inside the `mprocs` TUI:
- Press `<C-a> + q` (Control+A, then Q) to safely kill both the frontend and backend processes and exit the multiplexer.
- You can navigate between the running Frontend and Backend logs using the `↑` and `↓` arrow keys.

---
*For information on how Nagare works under the hood, or if you wish to contribute to the Go codebase, please see [ARCHITECTURE.md](ARCHITECTURE.md).*
