# 04 · State ownership and transitions

[Atlas](README.md) / [Next · Storage and communication](05-contracts.md)

A single status field cannot reconstruct a delivery. For example, the daemon can be `blocked` while Scaffold is in `implement`, the last task has a valid checkpoint, feature validation has failed, and GitHub has no branch. Each observation answers a different question.

## Queue lifecycle

```mermaid
stateDiagram-v2
    [*] --> queued : submit
    queued --> running : claim
    running --> blocked : failure or interrupted dispatch
    blocked --> queued : operator requeues
    running --> awaiting_input : exit 75
    awaiting_input --> queued : operator answers
    running --> awaiting_review : success and PR found
    running --> done : success and no PR found or lookup error
    awaiting_review --> queued : feedback within limit
    awaiting_review --> awaiting_input : revision limit reached with feedback
    awaiting_review --> done : PR merged or closed
    done --> [*]
```

Queue mutations are serialized by the shared Rust library. The daemon owns dispatch. CLI and HTTP clients can change queue state through authorized operations. `ticket` and `revision` are job kinds. There is no separate `revising` state in this revision. The older [PR feedback design notes](../../pr-feedback.md) contain historical proposals.

| Transition | Writer and guard | Side effects |
|---|---|---|
| Submit and claim | Queue validates repository, source, reference, base and supplied config. Daemon claims the first queued job. | Assign ID on submission. Increment attempts on claim. |
| Running to blocked | Worker failure, missing expected acknowledgements on success, or startup recovery of a running job | Retain history and enqueue a blocked event. Startup recovery cannot reconstruct the exact stage. |
| Running to awaiting input | Supervisor exits 75 | Store question, create requested decision, notify. The queue can also request a decision at the revision limit. |
| Answer | Job awaits input and the supplied decision ID, if present, matches the active question | Save answer and reference, mark pending, clear detail, reset revision counter and enqueue. |
| Requeue | Only blocked jobs | Clear detail and set queued. No reset of Delivery receipts, working tree, checkout config or task retry policy. |
| Running to awaiting review or done | Successful supervisor and all pending decisions acknowledged, followed by PR discovery | Save attempt, clear feedback, restore ticket kind and emit a PR or completion event. |
| Review feedback | Awaiting review with new eligible GitHub items or direct operator feedback | Append feedback, increment revisions and enqueue revision within budget. At limit keep feedback and request input. |
| Review closure | GitHub reports merged or closed | Mark done with different detail for each disposition. Human approval by itself has no such effect. |

Queue states describe daemon tracking. In particular, `done` is insufficient evidence of merge. The [publication experiment](03-sequences.md) explains one other way to reach it.

## State ownership matrix

| Question | Authoritative record or decision | Other readers and limits |
|---|---|---|
| Can another dispatch start? | Daemon lock, queue state and supervisor ticket lock | Queue claim occurs before the ticket lock. Lock acquisition may still fail. |
| Which source is being delivered? | Work source, saved job baseline and Git checkout | A live Linear issue can change independently. Submission settings and resolved toolchain are distinct. |
| Is design complete? | Scaffold issue graph and `workflow.phase` | Delivery guides design and validates transitions. Worker requires matching branch, baseline and `implement`. A feature-direction record alone is insufficient. |
| Which task can run? | Scaffold dependencies, task state, design and requirement assignments | Pi chooses operations through Delivery. Delivery checks binding and retained handoff or attempt before edits. |
| What edits occurred? | Working tree, index, Git HEAD and Executor results | Completion counters describe an invocation. Partial changes can exist without a checkpoint. |
| Can a task resume? | Delivery receipt chain, source snapshot and retry policy | Conductor stops a list. The daemon schedules another attempt but cannot waive receipt or design checks. |
| Did independent review pass? | Review result and obligation assessments checked by Delivery | A review checkpoint records resumable work. It is distinct from an approved verdict or a Git checkpoint. |
| Is a task complete and committed? | Scaffold task completion and checkpoint records plus Git commit and Delivery evidence | A task receipt can precede commit. A task checkpoint does not cover final feature validation. |
| Is a feature ready to publish? | Scaffold validation association, Delivery evidence and preconditions, bridge and host bundle checks | The worker's shortcut uses fewer conditions than the bridge. The host checks the bundle separately. |
| Was an answer consumed? | Delivery retains a tagged summary. Worker matches it and daemon persists acknowledgement. | Consumption confirms a retained reference. It cannot establish whether the summary interpreted the decision correctly. |
| Was the result published? | GitHub ref and PR state | Supervisor performs publication. Daemon separately derives the PR number and review state. |
| Why did a job stop? | Exit code, worker output, queue attempt diagnostics, task and validation records | Diagnostic stages and text hints are observations. They cannot authorize a transition to a verified commit. |

## Nested lifecycles

**Scaffold.** A feature starts in design. Completing the dependency graph and requirement plan permits the implement phase. A design return can reopen planning. Tasks have their own statuses, including pending, decomposed, in progress and completed. Parent tasks also need completion evidence and checkpoints. Final validation checks satisfaction of the requirement mappings.

**Delivery and Conductor.** A daemon attempt can contain a new task invocation, several corrections, a resumed review and checkpoint recovery. Conductor returns `PASSED`, `FAILED` or `BLOCKED` for a command list. Delivery interprets stage results, including `NEEDS_DESIGN` and `DIAGNOSIS_REQUIRED`. Repeated equivalent substantive failures or cycling states can pause progress. Three daemon attempts alone do not establish that condition.

**Feature validation.** With no current validation, Scaffold derives `implementing` or `awaiting_validation` from task completion. Recorded validation starts at `validating`. A passing checks-only result yields `checked`. Passing reviewed validation yields `verified`. Other results include `failed` and `blocked`. Explicit acceptance can produce `accepted`. Invalidation clears the current association while retaining history.

**Decisions.** The ordinary sequence is `requested → pending → consumed`. `archived` also exists for historical decisions. Each acknowledgement is persisted independently of attempt completion. Interrupting the worker after it records an answer but before acknowledgement can leave a pending answer that the next attempt reconciles before prompting.

## Where decisions can diverge

1. **Validation shortcut, inferred.** With no review or pending answers, the worker can skip implementation on `checked` or `verified`. The bridge subsequently tests HEAD, baseline, branch, task revision, result, evidence and feature preconditions. A stale association can therefore lead to a repeated rejection if the same state is retried unchanged.
2. **Accepted features, source.** Delivery protects an existing `accepted` result from checks-only replacement. The worker shortcut and publication bridge list only `checked` and `verified`. Whether a daemon-managed feature reaches acceptance before publication depends on the external workflow.
3. **Authorization scope, reproduced with stubs.** In one polling pass, `poll_reviews` shares a map keyed by author login. `has_write_access` queries a specific repository. An author with different access across two repositories may have eligible feedback ignored or ineligible feedback queued depending on order. See the [two-repository experiment](03-sequences.md). No production incident was established. It concerns feedback eligibility, not GitHub merge permission.
4. **Crash boundaries, source.** Checkout writes, ledger append, queue replacement, branch push and PR creation occur independently. Recovery marks running jobs blocked. It does not undo earlier durable effects.

**Source anchors** · [Queue](https://github.com/jared-two-foxes/pipeline-daemon/blob/f1543bea37c8cac69d4d0a38a1af4954cf384e1e/crates/pipeline-core/src/queue.rs) · [Polling scope](https://github.com/jared-two-foxes/pipeline-daemon/blob/f1543bea37c8cac69d4d0a38a1af4954cf384e1e/crates/daemon/src/main.rs#L204-L265) · [Scaffold validation](https://github.com/jared-two-foxes/scaffold/blob/75807fe911bac9e2e715c19bdc2b6035a1c5bae2/src/ticket_pipeline/lib/feature_validation.py) · [Retry policy](https://github.com/jared-two-foxes/delivery-pipeline/blob/0984ecb66a9ad20600e2ce09a7df69f423bc3740/src/tools/execute-and-review/retry-policy.mjs#L63-L85) · [Delivery checks](https://github.com/jared-two-foxes/delivery-pipeline/blob/0984ecb66a9ad20600e2ce09a7df69f423bc3740/src/tools/feature-validation/feature.mjs#L343-L362) · [Bridge](https://github.com/jared-two-foxes/pipeline-daemon/blob/f1543bea37c8cac69d4d0a38a1af4954cf384e1e/verification.mjs)
