# Workspace and runtime lifecycle

A workspace holds the checkout and Scaffold state across dispatches. A runtime
hosts one worker invocation and its disposable dependencies. The supervisor
coordinates both. The daemon consumes their release report through the
[execution record](durable-execution.md).

## Identity and acquisition

New jobs receive a random 32-character hexadecimal workspace ID at admission.
It stays stable across answers, retries and review revisions. The execution
request reference, supervisor submission, container request and retained
snapshot must agree. Existing jobs and standalone runs without an ID can
continue using a matching legacy snapshot without an ID.

The [workspace manager](../../crates/workspace-manager/src/lib.rs) acquires
an exclusive sibling directory named `REFERENCE.lock` and records the
dispatch ID there. The worker mounts only the job directory. A retained lock
prevents another writer even after supervisor death.

The manager captures the initial Git baseline in `job.json` and checks the
workspace ID, repository, base, branch, reference, requirements and settings
on reuse. It checks the actual branch and baseline ancestry before handing
the checkout to Docker. Review synchronization can only fast-forward. Changes
in a retained checkout are never automatically reset or deleted.

## Runtime and release

The [runtime manager](../../crates/runtime-manager/src/lib.rs) records the
generated PostgreSQL container and network names before startup. Credentials
remain outside this record. The supervisor supplies the image, deadline,
environment policy and prepared input. A runtime accepts one launch.

As soon as the worker exits, the supervisor checks dispatch ownership and
releases the runtime before bundle verification or standalone publication.
The workspace stays locked through artifact capture and result export.
Early returns also trigger cleanup. The runtime confirms the
worker has stopped before removing the database and network. An attached
auto-remove worker returning success or the pause code confirms exit. Other
exits require Docker removal or confirmed absence by full container ID.
The workspace manager removes the lock only after runtime cleanup and an
ownership check. The checkout remains available for continuation.

| Attempt release | Meaning |
| --- | --- |
| `released` | Runtime cleanup and lock release succeeded. |
| `runtime_unconfirmed` | Dispatch ownership, worker removal or service cleanup could not be confirmed. The lock is retained. |
| `workspace_retained` | Runtime cleanup succeeded but the lock could not be released. |
| Absent | No detailed receipt, including older reports and interruptions before handoff. |

## Operator recovery

Inspect `pipeline-daemon status JOB_ID` and `pipeline-daemon execution EXECUTION_ID`.
Compare the dispatch ID with the lock's `dispatch` file. Inspect `cid`, Docker
bind mounts, recorded service names and ownership labels. Confirm the worker
has stopped, then check the database and network before clearing a stale lock.
Never remove another dispatch's resources. Requeue after resolving the cause.
A valid artifact or question remains recoverable independently of cleanup.

For a new job with the same ticket, archive the previous checkout after
verifying release. Back up the artifact store separately. Workspace eviction remains manual.
During active cancellation the supervisor stops the recorded container and waits
for the attached client. A failed release can be retried through the original
dispatch, using the locked owner file, recorded container ID and PostgreSQL
resource names and labels. A launch marker without a container ID requires
inspection. See [durable execution](durable-execution.md).
