# Daemon and execution service acceptance review

This review follows the [daemon loop](daemon-loop.md) and the [execution sequence](execution-service.md). The local deployment runs one implementation at a time. A delivery spans linked jobs. One execution record groups a job's dispatches, including continuations. Each new workload invocation receives a new dispatch ID.

## Passes and evidence

| Pass | Design question | Implementation and check |
| --- | --- | --- |
| Execution boundary | Can the daemon issue work without selecting a delivery implementation? | The [local adapter](../../crates/local-execution/src/lib.rs) projects a problem onto the worker protocol. CI checks direct dependencies and delivery-specific imports. The daemon integration tests substitute a supervisor. |
| Ownership | Does publication fulfill the original obligation? | [Publication tests](../../crates/daemon/tests/publication.rs) check implementation-only completion, receipts, recovery and feedback. A revision inherits the delivery key, workspace and inputs. Its parent retains the verified output and receipt. |
| Scheduling | Can the scheduler make progress while the worker runs? | A scoped thread owns the active slot. [Decision tests](../../crates/daemon/src/scheduler.rs) cover saved output, cancellation, exhausted retries and review deadlines. Active execution still excludes a second worker. |
| Interrupted execution | What can safely run again? | Reservation precedes dispatch. Restart reads the durable record. Publication tests remove the worker and roll the queue back to the pre-handoff state. The recorded completion is sufficient. A running attempt without a verdict requires inspection. |
| Preservation | Can a verified head survive a storage failure? | The [smoke test](../../worker/work-source-smoke.py) keeps an edit across a question, acknowledges the answer, forces an export failure and removes the fake runner. The supervisor exports the original head, then the test moves the workspace and clones the stored bundle. |
| Release | Can teardown run independently of delivery? | [Integration tests](../../crates/daemon/tests/diagnostics.rs) recover a failed release while preserving a pending question. [Lease tests](../../crates/workspace-manager/src/lib.rs) reject a live writer and foreign dispatch. A missing or invalid ownership record requires inspection. |
| Cancellation and interaction | Do commands and acknowledgements have distinct effects? | The smoke test uses authenticated API requests and a simulated container engine to cancel an active job. Notification events carry decision IDs. A delivery receipt for an answer and a routing receipt for a notification remain separate. |

## Operational limits

- The delivery key is the originating queue job ID, local to the queue. The retained workspace ID anchors continuity across worker invocations. Delivery Pipeline keeps its design and task history inside the workspace.
- The daemon can recover a durable supervisor verdict. It cannot reattach to an arbitrary running process or reconstruct an unreported successful exit. Inspect uncertain writers before authorizing a retry.
- Cancellation is cooperative. External operations already in progress can finish. A matching publication receipt is preserved. A custom supervisor must implement the control marker and maintenance commands described in [durable execution](durable-execution.md).
- Legacy rows lacking a publication receipt follow the earlier in-place review path. New receipt-backed jobs use linked revisions. The operator CLI and authenticated API share a decision ledger. Slack routes outbound messages to the configured webhook.
- Live Docker and PostgreSQL lifecycle tests are separate from the simulated smoke test. Run them on a Docker host with room for the service and client containers.
