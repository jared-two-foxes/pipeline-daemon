# Execution Service

Exploratory design · [Daemon baseline](daemon-loop.md) · [Observed flows](current/02-flows.md)

The [implemented lifecycle](durable-execution.md) groups retries and answers under a single execution ID. In the original proposal below, “execution” refers to a single attempt. Its responsibility ends when the outcome is recoverable and its resource obligations are settled. A delivery can span many executions. A single execution may implement many tasks.

Start with a logical module inside the existing host. A network service, separate queue and new database are unnecessary to test this boundary.

The worker bridge writes a `Delivery metrics` JSON summary to stderr for
each engine run. Counts cover engine activity and exclude model token usage
inside Pi subprocesses. The bridge reports a failed Pi process as blocked
and interrupts delivery on a valid question marker so the daemon can handle
the question. Publication still requires verified evidence.

## Workload interface

Cargo dependencies for the implemented path point from the binary to both libraries. CI checks the transitive build and runtime dependencies for forbidden edges.

```mermaid
flowchart TD
    B[linear-ticket-worker] --> H[execution-host]
    B --> A[delivery-adapter]
    B --> P[workload-protocol]
    B --> X[execution-protocol]
    D[pipeline-daemon] --> X
    X --> P
    H --> P
    A --> P
    A --> C[pipeline-core]
    B --> C
```

The dependency-free [workload protocol](../../crates/workload-protocol/src/lib.rs) defines the borrowed workspace, typed outcomes and invocation trait. Both host and adapter import it directly. The [worker host](../../crates/execution-host/src/lib.rs) supplies a prepared workspace and invokes a workload once. Each implementation carries its own inputs and chooses its output type. The host keeps the environment alive through the call.

| Contract | Meaning |
|---|---|
| Completed(output) | The caller receives the workload's typed result. Its meaning belongs to that workload. |
| NeedsInput(question) | Return control to the caller so it can route the question. Resume with a fresh invocation against retained state. |
| Blocked { reason } | An external condition prevents progress. |
| Failed { reason } | The workload explicitly reports failure. |
| Cancelled | The workload confirms cancellation. |
| Invocation error | Propagate the cause. The host cannot infer whether work is safe to repeat. |

The [Delivery Pipeline adapter](../../crates/delivery-adapter/src/lib.rs) is the first implementation. It owns model selection inputs, decision transport, Pi setup, session execution and bundle creation.
Delivery-pipeline chooses the skill and verifies the result through its public
`src/delivery.mjs` module. The bridge exposes `step`, `run`, `decisions`, `last-checkpoint`
and `verify`. A step requests preparation, execution or verification. After preparation, the `run` operation calls
`runDeliverySessions` with the ticket, branch and baseline. It starts Pi
once per assigned action, streams output, and stops on a question marker,
failure or handoff. Rust validates the marker and controls bundle creation. The host stops if preparation is still required. Pending decisions
and review revisions force fresh execution. Only successful verification can
lead to bundle creation. The [worker composition root](../../crates/worker/src/composition.rs) reads the job, constructs the adapter, supplies tool and migration setup to the host and records the typed outcome for the worker process. The worker host has no dependency on those formats. A second workload can use a different output without inventing a ticket or validation record.

The current adapter produces completion, a question or an invocation error. The [execution result contract](execution-result.md) carries all five outcomes across process boundaries. The sections below describe the target service and its first workload. The [durable service](durable-execution.md) stores [workspace and runtime release reports](workspace-runtime.md). Live cancellation remains a proposal. Delivery-specific fields in the daemon request belong to the adapter input.

## What moves behind the interface?

| Current location | Proposed split |
|---|---|
| [Supervisor](../../crates/worker/src/supervisor.rs) | The supervisor coordinates workspace and runtime leases, verifies bundle identity and hands off to the artifact store. |
| [Service runtime](../../crates/runtime-manager/src/postgres.rs) and [migrations](../../crates/environment-manager/src/migrations.rs) | Runtime Manager owns disposable PostgreSQL and readiness. The worker runs authorized migrations. |
| [Delivery adapter](../../crates/delivery-adapter/src/lib.rs) and [verification bridge](../../verification.mjs) | Delivery derives progression and authenticates evidence. The adapter runs the requested session and packages the checked Git commit. |

## Internal boundaries

See [Execution data flows](execution-data.md) for the proposed contracts, retention rules and worked example.

```mermaid
flowchart TD
    D[Daemon] <-->|Dispatch and status| C[Execution coordinator]
    C <-->|Lease and baseline| W[Workspace Manager]
    C <-->|Requirements and bindings| E[Environment Manager]
    C <-->|Allocation and release| R[Runtime Manager]
    C <-->|Invoke in allocated runtime| P[Delivery adapter]
    P <-->|Problem and outcome| L[Delivery Pipeline]
    C <-->|Store and recover result| A[(Artifact Store)]
```

| Owner | Authoritative facts | Lifetime |
|---|---|---|
| Execution coordinator | Dispatch to execution mapping, accepted request, resource handles, observed outcome and outstanding cleanup | One execution plus its recovery history |
| Workspace Manager | Workspace identity, selected baseline, exclusive writer and restoration point | Across executions of the same delivery |
| Environment Manager | Resolved requirements, tools, service readiness and release | Service lifetime under the requested policy |
| Runtime Manager | Compute allocation, isolation, process liveness and confirmed removal | One execution by default |
| Delivery Pipeline | Delivery identity, resumable implementation state, decisions and validity of the result | Across executions and revisions |
| Artifact Store | Stored bytes, digest, availability and retention | Independent of workspace and runtime |

The coordinator sequences these owners. It never selects a task, schedules a replacement job, contacts an operator or publishes a branch.

## Contract with the daemon

| Operation | Meaning |
|---|---|
| Start | Accept a dispatch ID, stable creation key, problem snapshot, repository, submitted configuration and policy. Persist the request before allocating resources. Return an execution ID. |
| Resume | Accept a fresh dispatch ID and opaque continuation reference, plus any correlated answer or feedback. Use the same run path as start. |
| Status | Look up by execution ID or dispatch ID after a lost acknowledgement. Return the last confirmed facts, pending obligations and optional progress. |
| Cancel | Record the stop request, prevent further launch, stop active writers and reconcile their effects. Repeated requests are safe. |

Replaying an identical dispatch returns its original execution. Reject conflicting input under that ID. Associate the initial workspace with the creation key until Delivery assigns its ID. Never infer continuity solely from a ticket name.

## Execution sequence

1. **Accept.** Record the dispatch and check for existing work. Persist resource acquisition intent before each external call so a restart can locate resources by execution ID.
2. **Acquire.** Claim exclusive access to the workspace. On resume, confirm the baseline and recover local edits and delivery state. Refuse competing writers.
3. **Prepare.** Allocate compute and services using the captured configuration. Record observed readiness. A failed setup returns the failing operation and diagnostic reference before Delivery starts.
4. **Invoke.** Pass workspace, environment, problem and optional continuation to Delivery once. Record its response durably. A missing response requires lookup even if the process exited successfully.
5. **Preserve.** Stop writes before capturing state. For a question or interruption, retain the working tree and Delivery's continuation. For a verified result, check that the exported artifact matches the declared baseline and head, then persist its digest, revision and evidence reference. Expose readiness only after storage acknowledges the artifact.
6. **Release.** Tear down temporary resources and release the workspace lease once previous writers are excluded and state is safe. Record each release independently. Retry outstanding cleanup without repeating implementation.

## Recovery is part of the contract

Keep three facts separate in status. Delivery reports what it achieved. Execution reports whether the result or continuation is durable. Runtime, environment and workspace receipts establish whether resources can be reused. A single success flag would lose information.

| Interruption | Recovery decision |
|---|---|
| Supervisor restarts after launch | Find the existing allocation by execution ID. Reattach or recover the outcome. If liveness is unknown, retain exclusivity. |
| SA-733 requests fixture choices | Persist the question and continuation. Release compute. A new execution resumes the same workspace with the answer. |
| Worker exits with partial edits and no outcome | Preserve edits and ask Delivery to reconcile. Expose uncertainty until safe resumption is confirmed. |
| Artifact write fails after validation | Retain the verified source and retry export for that exact head. Withhold the publishable reference. |
| Cleanup fails after export | Return the durable result with release pending. Keep affected capacity reserved and reconcile cleanup separately. |
| Cancellation races with completion | Retain any confirmed result and report cancellation timing. The daemon decides whether any further action is authorized. |

## First design test

Use a fake Delivery implementation that edits a file, asks a question and exits. Destroy the runtime, restart the coordinator and resume with an answer. Verify the edit survives, a replayed dispatch starts no second writer, and the exported result remains readable after workspace removal. Repeat with a lost storage acknowledgement and a failed teardown.

The first open decision is **what must survive runtime destruction**. Start with a retained local checkout and durable Delivery state. Inventory untracked edits, evidence and service data before promising recovery on another host. A fresh database is safe only when its required state can be reconstructed. Keep credentials out of retained artifacts.
