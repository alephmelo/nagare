# Run inputs, Artifacts, and event waits

Configure `NAGARE_API_KEY` for the dashboard API and CLI. CLI flags can appear
before or after positional arguments.

## Run inputs

Pass a JSON file when starting a Workflow. The JSON is stored on the run and is
available throughout retries and restarts.

```bash
nagare trigger review-work --inputs review-input.json --json
nagare inputs RUN_ID
```

The HTTP equivalent is `POST /api/dags/{id}/runs` with
`{"inputs":{"item":"work-42"},"conf":{"BUILD_MODE":"review"}}`. The request limit
is 1 MiB. `conf` accepts task environment values as strings and rejects reserved
keys. A signed Workflow webhook stores its JSON payload as inputs.

A task can use an exact string condition over a top-level input field.

```yaml
- id: compile
  command: make build
  when:
    input: mode
    equals: "build"
```

A missing or nonmatching value produces a skipped task. A dependency on the
skipped task also skips. Child triggers can project named parent inputs by
declaring `child_inputs: {branch: source_branch}`.

## Artifacts

Authorized publishers submit an [Artifact v1](../contracts/v1/schemas/artifact.schema.json)
record for an exact producer attempt. Nagare records the creation time. Inline
content must match its declared byte count and SHA-256 digest. The server stores
external references as metadata. An identical publication returns the original
record, and conflicting publication of the same ID in a run returns HTTP 409.

```bash
nagare publish-artifact RUN_ID artifact.json
nagare artifacts RUN_ID
nagare artifacts RUN_ID ARTIFACT_ID
```

List endpoints and the dashboard timeline omit the inline body. An individual
inline artifact is limited to 1 MiB, and each run is limited to 128 records and 8
MiB of combined inline data.

## External events

An event wait becomes active after its dependencies succeed and uses no worker
slots. A matching event can be observed before or after the wait is registered.

```yaml
- id: review
  type: wait_event
  wait_for:
    source: reviews
    kind: decision
    correlation_input: item
    expires_after_seconds: 3600
    on_expiry: failed
```

Specify either `correlation_input` for a string-valued run input or
`correlation_key` for a literal. `expires_after_seconds` is required.
`on_expiry` accepts `failed` and `skipped`, with `failed` as the default.

Send the event to `POST /api/events` with a dashboard Authorization header and
an envelope such as

```json
{
  "source": "reviews",
  "kind": "decision",
  "correlation_key": "work-42",
  "idempotency_key": "review-42-v1",
  "payload": {"decision": "approved"}
}
```

The idempotency key is scoped to the source. Event JSON payloads are limited to
64 KiB. An event matches one waiting attempt. The attempt's output records the
event receipt ID. Run inspection shows its correlation, deadline, and outcome.

A Workflow can also declare a signed event webhook. The requested JSON fields
provide the correlation and idempotency keys, and the raw accepted JSON becomes
the event payload.

```yaml
trigger:
  type: webhook
  path: /api/webhooks/reviews
  secret_env: NAGARE_REVIEW_WEBHOOK_SECRET
  event:
    source: reviews
    kind: decision
    correlation_field: item
    idempotency_field: delivery_id
```
