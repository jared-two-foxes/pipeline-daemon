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

1. Intake pins requirements. The service reserves an execution with a random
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
   adds a fresh dispatch. Local cancellation is available for idle handles only.
4. On completion the daemon verifies the artifact and target, then moves the
   execution ID onto the output in the same queue write. Publication retries
   reuse that output. A new review revision reserves a fresh execution.
   Existing queue rows without execution links remain readable.

## Recovery

After restart, inspect interrupted jobs and requeue them as before. A saved
completion or question is replayed even if the daemon lost the queue update.
A missing or malformed bound record blocks dispatch. Restore the record from
backup. If the service stopped during a running attempt, inspect the worker
and retained locks before requeueing. The next claim records the interruption
and starts a fresh attempt. A bundle alone cannot prove successful process
exit, cleanup and decision acknowledgement.

Records live at `$PIPELINE_DAEMON_STATE/executions/<id>.json`. Writes use a
temporary file, sync and atomic rename. The CLI reads the last committed
snapshot without waiting for the worker. Times are Unix seconds. Records
omit the request body and raw supervisor report. Questions and failure
descriptions may contain private information. Restrict access to the state
directory and retain it alongside the queue and artifact store.
