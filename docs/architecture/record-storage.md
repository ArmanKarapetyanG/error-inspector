# Record storage

PostgreSQL 18 holds the message, its processing state, the operator audit trail and the River job queue. A delivery is identified by `(dlq_topic, partition, offset)`. A repeated `INSERT` keeps the first row and its current status, so consumer replays are harmless.

| `error_records` column | Contents |
| --- | --- |
| `raw_payload BYTEA` | The Kafka value exactly as received. SQL `NULL` is a tombstone; zero bytes is an empty value. |
| `payload JSONB` | Search projection of the message. JSON `null` is searchable as the text `null`. SQL `NULL` means no projection exists. |
| `message_key BYTEA` | The original key, including `NULL` and the empty key. |
| `headers JSONB` | Ordered array. Names and values are stored as bytes, which keeps duplicate names, arbitrary values and empty headers. |

Go passes the original Kafka bytes and the search value as separate `INSERT` parameters. For bytes that are not valid UTF-8 or contain a zero byte, Go sends SQL `NULL` for `payload` straight away. For messages shorter than 20,002 bytes Go also checks JSON syntax. A longer message may exceed Go's nesting limit, so PostgreSQL validates it on JSONB input. If PostgreSQL rejects the search value, `Save` repeats the `INSERT` with SQL `NULL`. Inside a caller's transaction, the first attempt runs in a savepoint.

For supported JSON, PostgreSQL produces the canonical JSONB text. Search uses `strpos(lower(payload::text), lower($n)) > 0`, so `%` and `_` match themselves. The list, the exact count, the summary and bulk actions all share one predicate. See [JSON types in PostgreSQL 18](https://www.postgresql.org/docs/18/datatype-json.html).

Resend reads `raw_payload` together with the route, key and headers. JSONata changes an outgoing copy only. The worker strips retry markers when sending. After Kafka acknowledges, the worker finishes the attempt and writes history in a separate transaction. If that transaction fails, Kafka may receive the message again: delivery is at least once.

## Transactions and recovery

A single action locks the `error_records` row, checks for an active task, and in one transaction writes `async_tasks`, the request history and the River job. A partial unique index allows one active task per message. Completion checks the attempt number and the task state, which protects history from being finished twice while still recording a separate entry for a new successful Resend.

A bulk action records the highest offset of every partition when it is created. Each following page is limited in SQL by those boundaries, the filter and the cursor. The handler waits for busy rows, then checks for active tasks. Changes, counters and the new cursor commit together. Bulk Mark OK writes statuses and history directly in PostgreSQL without touching Kafka.

Before doing any work, a worker pins the current River attempt to the task. Cancel, delete and retry issued from River UI update the queue and the application state in one transaction. After a restart, or when River rescues a stuck job, a background reconciler repairs differences in batches. A manual retry of a child Resend can reopen a bulk action that finished with an error and schedule a recount.

History shows the current state of a request from `async_tasks` and `bulk_jobs`. `dlq_history` records accepted requests and the results of actions on messages, including a permanent error recorded by a worker. The combined feed `/api/history?kind=activity` reads operator actions from `dlq_history` and inspector job events from `river_job`. The operator filter uses the initiator of the original request. The message-ID filter includes events of its single and child tasks.

Go merges the two sources by time and unique event ID. Each source returns at most one page plus one row. The cursor marks the page boundary in a live feed.

River stores the enqueue time, the last start, the current finalization and the attempt errors. After a manual retry an earlier finalization may disappear, and after a job is purged all of its events go with it. The operator audit trail is stored independently.

## Schema

The migrator prepares River's schema first, then applies the single application file `001_postgres.sql`, both under one advisory lock. The inspector defines no SQL functions or triggers of its own. The index `inspector_river_job_kind_work_id_idx` finds the latest River job by kind and task ID. The partial index `bulk_jobs_active_idx` contains only pending and running bulk actions.
