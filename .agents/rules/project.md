# Nagare

Nagare coordinates durable workflows using a Go control plane and embedded SQLite. Operators define workflows in YAML and run tasks in local processes, Docker containers, or remote worker pools. Scheduling, retries, cancellation, logs, and inspection belong to Nagare Core.

Use the language in [CONTEXT.md](../../CONTEXT.md) and follow [ARCHITECTURE.md](../../ARCHITECTURE.md) for runtime boundaries. The [agentic workflows plan](../../docs/agentic-workflows-plan.md) places model adapters, Work Item policy, and reusable packs above Core.
