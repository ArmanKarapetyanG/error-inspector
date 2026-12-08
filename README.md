# Error Inspector

A recovery console for Kafka dead-letter queues, written in Go.

Every backend has a drawer where the broken messages go. Nobody opens it on a good day. This project is a desk lamp and a set of tools for that drawer: a quiet place to see what failed, understand why, and put each message back where it belongs.

![Messages screen](docs/assets/messages.png)

When a consumer gives up on a message and routes it to a DLQ, the message usually sits there until someone writes a one-off script. Error Inspector consumes the DLQ, stores every message byte for byte in PostgreSQL, and gives operators a UI and an API to search, group, resend, transform or acknowledge failed messages, one at a time or by filter across hundreds of thousands of rows.

## Run it

You need Docker with Compose v2.

```sh
task up        # or: make up
```

One command builds the Go binaries and the React UI, starts PostgreSQL 18 and a Kafka-compatible broker (Redpanda), applies migrations, creates topics, starts the inspector, waits until it is ready, and publishes 60 sample failed messages.

| | |
| --- | --- |
| UI and API | http://127.0.0.1:8083 |
| River UI (job queue) | http://127.0.0.1:8083/river/ |
| Readiness | http://127.0.0.1:9203/ready |
| Prometheus metrics | http://127.0.0.1:9203/metrics |

`task seed` publishes more messages. `task down` stops the stack and keeps its data. `task clean` also deletes the volumes.

## What it does

- **Messages.** Search by topic, service, key, status or a substring of the payload. Group errors by service and cause to see what is actually broken.
- **Resend.** Send a message back to the topic it came from. The original bytes go out unchanged, including binary payloads, tombstones and empty values.
- **Transform.** Apply a JSONata expression to the payload or headers of the outgoing copy, to fix a bad field before the retry.
- **Mark OK / Revert.** Acknowledge a message without resending it, or undo that.
- **Bulk actions.** Run Resend or Mark OK over everything a filter matches.
- **History.** One feed of operator actions and queue events, with the current state of every request.

## How it works

```mermaid
flowchart LR
    dlq[(Kafka DLQ)] --> consumer[Consumer<br/>franz-go]
    consumer --> service[Service]
    api[REST API<br/>OpenAPI] --> service
    service --> repo[Repository<br/>pgx]
    repo --> pg[(PostgreSQL 18<br/>records · JSONB · history<br/>River queue)]
    workers[River workers<br/>resend · mark OK · bulk] --> repo
    workers --> producer[Producer<br/>franz-go]
    producer --> retry[(Origin topic)]
    ui[React UI] --> api
```

### Correctness decisions

- **Nothing is lost on ingestion.** The consumer handles one record at a time and commits its offset only after the row is stored. A failed save rewinds the fetch position instead of skipping. Replays are deduplicated by `(dlq_topic, partition, offset)`.
- **The original bytes are the source of truth.** `raw_payload BYTEA` holds the Kafka value as received. A separate `payload JSONB` column is only a search projection; if PostgreSQL rejects it, the row is stored anyway with a `NULL` projection, inside a savepoint when the caller already has a transaction.
- **An API request and its job commit together.** Creating a task locks the message row and writes the task, the audit entry and the River job in one transaction. A partial unique index allows one active task per message, so two operators cannot resend the same message at once.
- **Workers are fenced by attempt number.** A worker pins the River attempt to the task before acting and checks it again on completion, so a stale worker cannot finish a task that was already retried or rescued.
- **Bulk actions have a fixed boundary.** A bulk action records the highest offset of every partition when it starts, then pages by cursor in batches of 1,000, one transaction per batch. Messages that arrive later are not swept in, and memory use does not depend on the size of the selection.
- **River UI stays consistent with the application.** Cancel, retry and delete issued from River UI update the inspector's own state in the same transaction, through a wrapped River driver. A background reconciler repairs anything that changed while the process was down.
- **Delivery is at least once, and says so.** Between the Kafka acknowledgement and the commit of the result there is a window in which a crash leads to a second send. The window is documented rather than hidden.
- **Ordered shutdown.** HTTP stops accepting work first; the database and the producer stay available until River workers and the Kafka subscription finish what is in flight.

More detail: [record storage and transactions](docs/architecture/record-storage.md) · [backend diagram](docs/architecture/technical-flow.puml) · [OpenAPI contract](swagger.yaml).

## Layout

```
cmd/inspector        service entry point
cmd/migrator         River and application migrations under one advisory lock
cmd/seed             sample DLQ traffic for a local stack
internal/adapters    Kafka consumer and producer, PostgreSQL repository
internal/api         generated OpenAPI server and REST handlers
internal/service     use cases: records, recovery, history
internal/workers     River workers for single and bulk tasks
internal/platform    logging, lifecycle, config, tracing, diagnostics
migrations           SQL schema
test                 integration suite against real PostgreSQL and Kafka
webui/frontend       React, TypeScript, Vite, Tailwind
```

## Development

Outside containers you need Go (see `go.mod`), Node.js 22.12 or newer and [Task](https://taskfile.dev).

```sh
task infra-up     # PostgreSQL and Kafka only
task migrate
task run-app      # builds the UI and runs the inspector on :8083
task run-web      # optional: Vite dev server on :5173
```

`config/local.yaml` holds the settings. `CONFIG_PATH` selects another file, and environment variables override individual fields (`POSTGRES_HOST_PRIMARY`, `KAFKA_HOSTS`, `HTTP_ADDRESS`, ...).

Failing consumers are expected to attach a `fail_op` header with a JSON document naming the origin: `origin_topic`, `origin_retry_topic`, `origin_group_id`, `service_name`, `cause`. Resend routes by `origin_retry_topic`. A message without this header is still stored and can be inspected, but not resent.

## Checks

```sh
task build vet lint gen-check
go test ./...
task test
```

`task test` starts a separate PostgreSQL and Kafka, applies migrations, runs the inspector and executes the integration suite: byte-exact round trips, a retry after a Kafka acknowledgement, cancellation, rescue of stuck jobs, manual retry from River UI, and the race between a child retry and the completion of its bulk action. The runner removes only its own temporary Compose project.

## Stack

Go · PostgreSQL 18 · Kafka (franz-go) · [River](https://riverqueue.com) job queue · pgx · Squirrel · oapi-codegen · JSONata · OpenTelemetry · Prometheus · OIDC/JWKS · React · TypeScript

---

Made with care, strong coffee and a healthy distrust of "exactly once", in Limassol, Cyprus. If you run it and something feels off, open an issue. I read them.
