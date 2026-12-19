# Daemon subsystems

The [daemon loop](daemon-loop.md) runs one job at a time. The daemon owns the submission across attempts. The execution service owns each dispatch. The delivery adapter owns the implementation loop inside a dispatch.

| Owner | Input | Retained state or output |
| --- | --- | --- |
| [Scheduler](../../crates/daemon/src/scheduler.rs) | Shutdown signal, poll intervals and eligible jobs | In-memory review deadline and the current claim |
| [Queue](../../crates/pipeline-core/src/queue.rs) | Submission, command or attempt outcome | Jobs, claim cursor and notification events in one snapshot |
| [Job](../../crates/pipeline-core/src/queue/job.rs) | Claim, answer, execution binding, verified output or publication receipt | Job state, attempts and references needed to resume |
| [Continuation](../../crates/continuation/src/lib.rs) | Questions, answers and acknowledgements | Decision history embedded in each job and pending answers for dispatch |
| [Queue store](../../crates/queue-store/src/lib.rs) | Snapshot or transaction callback | Local locks and atomic replacement of queue.json |
| [Environment manager](../../crates/environment-manager/src/lib.rs) | Submitted configuration or baseline manifest, plus native tool pins | Host service requirements and a serializable worker plan |

## Claim and commit

The scheduler checks notifications and due reviews during the active attempt. Idle sleep observes the polling interval, review deadline and next retry. See the [acceptance review](acceptance.md) for the recovery cases and remaining operational limits.

Under an exclusive lock the queue selects the lowest queued ID above the last claim, wrapping to the lowest queued ID when necessary. It commits the cursor with the claim. Older snapshots start with a zero cursor. A requeued low ID therefore waits behind higher IDs, including new arrivals. This policy assumes a finite backlog.

The daemon releases the transaction lock before calling external systems. A result must match the running job, workspace and attempt. A verified artifact is recorded before publication. A retry with a pending output resumes publication. A stale attempt cannot complete a later retry. Job changes and their notification events commit together.

Readers take a shared lock on a stable lock file. An idle claim or rejected transition leaves the snapshot untouched. Writers sync a temporary file, rename it and sync the directory. This requires a local filesystem with locking and atomic rename. The daemon lock permits one scheduler per queue.

## Continuation and preparation

An answer targets the outstanding question. Each dispatch gets a fresh nonce while unconsumed answers retain their IDs. The ledger checks the entire acknowledgement batch before consuming answers. A duplicate or unknown ID leaves the batch pending. The ledger serializes as the existing decisions array.

The supervisor resolves configuration once against the checkout baseline. The runtime manager receives PostgreSQL settings. The worker receives tool requirements and optional migration instructions. Environment preparation reports tool readiness before running configured migrations. The worker translates readiness into execution events. The daemon has no dependency on the provisioning implementation.
