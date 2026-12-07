# Nagare architecture

Nagare runs YAML Workflows with a Go scheduler, SQLite state, and local or remote
executors. The code calls Workflow definitions DAGs. Product terminology lives in
[CONTEXT.md](CONTEXT.md). The design boundary between Core, Agent Kit, and Workflow
Packs is recorded in [ADR 0001](docs/adr/0001-agentic-workflows-above-the-core.md).

## Control plane

The master in [main.go](main.go) opens the store, loads Workflow definitions,
recovers incomplete orchestration, then starts the HTTP API and executors.
Completions, new runs, new events, and newly vacant worker slots wake the
scheduler. A periodic tick reloads changed definitions, checks cron schedules,
and reconciles due retries. Catchup resumes from the latest persisted scheduled
execution and processes a bounded number of intervals per tick.

[The DAG registry](internal/scheduler/dag_registry.go) validates YAML and caches
unchanged files. Each loaded webhook is indexed by method and path. The registry
publishes a new snapshot when files change. API callers can read the source that
was loaded, with inline webhook signing secrets removed.

[Task lifecycle](internal/tasklifecycle/lifecycle.go) owns exact-attempt claim,
completion, cancellation, and retry transitions. Each retry creates a separate
attempt row. [Run progression](internal/runprogression/evaluator.go) evaluates
dependencies and run outcomes from a read snapshot. The
[scheduler](internal/scheduler/progression.go) applies the plan through guarded
writes, reloading on a stale snapshot. Different runs have separate orchestration
locks. Ready tasks and each mapped generation become claimable in batches.

A dynamic map binds one parent attempt to the successful source attempt and its
output. Reconciliation uses that binding across restarts. The source must produce
a JSON string array within the configured item cap. Both static and dynamic
mapped commands receive each item in `NAGARE_MAP_ITEM`. Storage identities retain
map generations while API projections present stable logical IDs. See
[map orchestration](internal/scheduler/map_orchestration.go) and
[map identities](internal/mapid/mapid.go).

## Persistence and inspection

[Store construction](internal/models/store.go) enables WAL and configures a busy
timeout and foreign keys for each connection. [Migrations](internal/models/store_migrations.go)
use SQLite's schema version and commit in one transaction. Run creation and
initial attempt materialization also share a transaction. Guarded progression
checks status, attempt identity, timing, item binding, and output revision without
copying every log body under the write lock.

[Run inspection](internal/runinspection/query.go) builds a read model from one
SQLite snapshot. It includes logical tasks, historical attempts, exact log IDs,
metrics, and wait state. The dashboard requests metadata with
`include_output=false` and loads logs for the current selection. The
[log broker](internal/logbroker/logbroker.go) bounds live history. The
[SSE handler](internal/api/logs.go) replays persisted output when an attempt finishes.

Run input JSON is frozen at creation. Manual triggers and signed webhooks can
supply inputs. The existing string-valued `Conf` still supplies explicitly
declared task environment data. A child trigger can map named parent input fields
into its child run. [Artifact publication](internal/models/store_artifacts.go)
validates producer identity, inline bytes, digest, and per-run limits. Identical
publication returns the original record. The run timeline loads metadata without
inline content. See [the workflow data API](docs/workflow-data.md).

[External events](internal/models/store_events.go) persist a source, kind,
correlation key, idempotency key, receipt timestamp, and a bounded payload or
Artifact reference. A `wait_event` Task registers an exact scheduler-owned
attempt with an expiry and consumes zero worker slots. A transaction matches
each event to one eligible wait. Events observed by a wait's deadline remain
eligible after a restart. Cancellation prevents later event consumption.
Input conditions and expiry can produce `skipped`. Tasks that require success
propagate a skipped dependency without running.

## Executors and workers

The [local pool](internal/worker/worker.go) only claims tasks when it has capacity.
A zero-sized pool leaves executable tasks queued for remote workers. Child
Workflow triggers execute on the control plane. The scheduler checks that the
parent attempt remains active before it creates the child.

[Executor assignment](internal/worker/exec.go) prepares explicit task metadata and
configuration. Native executors use a minimal host environment with operator
opt-in allowlisted variables. Container and remote assignment payloads carry
task-scoped variables. The shell reads mapped data through the environment.
Local execution terminates a process group on cancellation and collects bounded
output. [Docker execution](internal/worker/exec_docker.go) applies declared
resource and isolation settings.

[The coordinator](internal/cluster/master.go) registers workers, reserves slots,
claims exact attempts, checks ownership on result and log requests, and
reconciles expired assignments through the same lifecycle. Workers can
re-register after the master restarts. Completion retries are idempotent and
preserve the attempt's configured retry policy. Worker tokens and dashboard keys
are independently configured. A protected master requires an explicit worker
token before it accepts remote worker traffic.

[Autoscaling](internal/autoscaler/autoscaler.go) tracks cloud instances in SQLite
and provisions workers for queued pools. It issues provider calls outside its
state mutex. The [autoscaler guide](docs/autoscaler.md) covers Docker and AWS
configuration. The `noaws` build omits the AWS SDK, including in the worker image.

## API and dashboard

[API routes](internal/api/server.go) use method and path patterns. Dashboard API
authentication uses an Authorization header, including for streaming logs.
CORS preflight is handled before route authentication. Webhooks use a per-route
HMAC signing key, and authenticated event ingestion uses the dashboard API key.
The dashboard retains its key in memory for the current page session.

[The web application](web/src) has a static Next.js production export. It shares
route construction, polling, task status, and workflow controls across views.
`make build` embeds the export in the production binary. Source-only Go builds
serve the API and command-line client. The repository checks are listed in
[AGENTS.md](AGENTS.md).

## Workflow Packs and the guarded runner

The [v1 contracts](contracts/v1/schemas) define Workflows' surrounding records and
include verifiable example fixtures. The offline Pack commands inspect local
manifests, verify pinned definitions and assets, and render deterministic bundles.
The [workflow plan](docs/agentic-workflows-plan.md) tracks the generic Agent Kit,
Work Ledger, and delivery adapters.

The [Nagare swarm skill](.agents/skills/run-nagare-swarm/SKILL.md) operates a
pinned control plane and guarded local refactor runner. Its
[operations guide](.agents/skills/run-nagare-swarm/references/operations.md)
describes the release verification, sandbox, evaluator checks, and recovery path.
