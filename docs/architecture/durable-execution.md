# Durable execution

One execution groups the worker dispatches needed for an implementation or a
review revision. A queue claim may replay an existing outcome or publish an
artifact without adding a dispatch.

| Owner | Durable state |
| --- | --- |
| Queue | Pinned requirements, configuration, decisions, feedback, active execution ID and publication intent, outputs and receipts |
| [Execution Service](../../crates/execution-service/src/lib.rs) | Request reference, execution ID and ordered attempts, including decision IDs, timestamps, cleanup failure and outcome |
| [Artifact Store](verified-artifacts.md) | Verified bundle and validation manifest |

## Lifecycle

1. Intake pins requirements. The queue persists a reservation key before calling the service. The service reserves an execution with this
   ID and a request reference containing the job ID, output index, repository
   and base. Submitting the same ID and reference is idempotent. A changed
   reference fails. The queue binds the ID and publish flag before dispatch.
2. The [store](../../crates/execution-store/src/lib.rs) locks the execution
   across the synchronous call and saves a running attempt before process
   launch. The dispatch ID identifies that attempt. The client streams
   observations and decision receipts to the daemon.
3. The service checks the supervisor report, process exit and acknowledgements
   and records a verdict before the queue consumes it. The last attempt
   determines the [execution state](../../crates/execution-protocol/src/lifecycle.rs).
   A question replays until a new decision ID arrives. A retry after failure
   adds a fresh dispatch. The execution service signals active cancellation through a host-only marker.
4. On completion the local execution adapter verifies the artifact and target. The queue moves the
   execution ID onto the output in the same queue write. Publication retries
   reuse that output. A new review revision reserves a fresh execution.
   Existing queue rows without execution links remain readable.

## Recovery

| Last confirmed fact | Action |
| --- | --- |
| Pending reservation or no launch | Use the saved reservation key. A failed process start or confirmed preparation failure with clean release allows three retries after 5, 10 and 20 seconds. |
| Running without an outcome, missing binding record or invalid report | Block for inspection. An operator requeue after checking the writer and retained resources authorizes another attempt. |
| Question | Replay the question until a fresh decision arrives. The notification carries job and decision IDs. Routing a message never consumes the answer. |
| Export pending | The supervisor already observed a successful workload exit. Retain the checked evidence. Reopen the matching workspace and verify and save the exact bundle without running the workload again. Use the bounded retry budget. |
| Completed execution | Validate the stored artifact and commit the output. Retry a pending publication using target and head lookup. A failed or ambiguous publication stays blocked until operator requeue. |
| Release failed | On review ticks the adapter asks the supervisor to reconcile the recorded dispatch. A live lease, foreign owner or missing identity prevents automatic cleanup. Failed cleanup stays visible independently of the outcome. |
| Cancellation | Save intent in the queue. The service marks the execution, and the supervisor stops the container by ID. A confirmed receipt takes precedence over a racing cancellation. |

The [local adapter](../../crates/local-execution/src/lib.rs) owns worker selection,
the delivery payload, process settings and artifact verification. Its maintenance
commands are `export` and `reconcile-release`. Upgrade the daemon and worker
together. The single execution slot runs on a scoped thread, leaving the scheduler
available for notifications, review polling and cancellation. A synchronous
external call can still delay the next poll.

Records live at `$PIPELINE_DAEMON_STATE/executions/<id>.json`. Writes use a
temporary file, sync and atomic rename. The CLI reads the last committed
snapshot without waiting for the worker. Times are Unix seconds. Records
omit the request body and raw supervisor report. Pending exports retain validation evidence. Questions and failure
descriptions may contain private information. Restrict access to the state
directory and retain it alongside the queue and artifact store.
