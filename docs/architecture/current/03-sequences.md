# 03 · Execution sequences

[Atlas](README.md) / [Next · State ownership](04-state.md)

Read each diagram from top to bottom. Sequences describe the current main branches. The SA-733 notes distinguish historical failures from present behavior. Diagrams use representative paths and omit progress logging.

## S1 · New submission through publication

```mermaid
sequenceDiagram
    participant Q as Queue
    participant D as Daemon
    participant H as Supervisor
    participant W as Worker
    participant A as Pi and Delivery
    participant L as Scaffold
    participant G as GitHub
    D->>Q: Claim queued job and increment attempts
    D->>H: Dispatch ticket, source, config and policy
    H->>H: Lock, prepare checkout and start services
    H->>W: Start container with job mount
    W->>W: Prepare tools and optional database schema
    W->>A: init-feature when design is needed
    A->>L: Record design and finish issue graph
    W->>L: Read feature via bridge and check implement phase
    W->>A: feature-delivery
    loop Each eligible task
        A->>A: Execute, check, review and finalize
        A->>L: Retain receipts and task checkpoint
    end
    A->>L: Run and record final feature checks
    W->>L: Bridge verifies current bound evidence
    W-->>H: Exit 0 with result.json and checked.bundle
    H->>H: Clean services and check bundle ancestry
    opt Publication enabled
        H->>G: Reuse or push branch and create draft PR
    end
    H-->>D: Exit 0
    D->>G: Look up PR independently
    D->>Q: Record awaiting_review if found, otherwise done
```

For retained jobs, design can be skipped. Validation status and pending review or operator input influence the implementation branch. Final verification still runs. The queue transition shown assumes all required decision acknowledgements arrived.

## S2 · Incomplete execution and compensation

```mermaid
sequenceDiagram
    participant W as Worker
    participant P as Pi
    participant D as Delivery
    participant C as Conductor
    participant L as Scaffold
    W->>P: Run feature-delivery
    P->>D: execute_and_review
    D->>L: Read task and bind current design
    D->>C: Send ordered command list
    C->>C: Apply edits through Executor
    alt A check fails or Review requests changes
        C-->>D: Stage outputs and unsuccessful result
        D->>L: Retain attempt evidence when available
        D-->>P: Failure category and recovery information
        opt Valid correction available
            P->>D: continue_execution with prior receipt or handoff
            D->>D: Check binding, drift and retry policy
        end
    else Checks and review pass but commit fails
        C-->>D: Finalization failed after evidence was sealed
        D-->>P: Checkpoint recovery when eligible
    end
    P-->>W: Skill ends with no completed feature
    alt Pi failed without a question
        W-->>W: Propagate skill failure
    else Pi exited successfully
        W->>W: Verify HEAD and current evidence
        W-->>W: Refuse bundle if guard fails
    end
```

The worker's nonzero failure normally becomes `blocked`. The retained checkout can contain edits without a commit, a task commit without a passing feature validation, or valid evidence awaiting checkpoint recovery. These require different Delivery operations. The daemon's `requeue` operation changes the queue state only.

**Observed in separate SA-733 logs**

| Last successful step | Earlier cause visible in the log | Later failure visible to the daemon |
|---|---|---|
| Implementation checkpoint | SQLx compilation could not find `tenants` | No current passing validation. Startup SQLx provisioning is now configurable. |
| Partial CLI changes and focused test | Review requested the scenario builder. The agent reported a repair-tool conflict. | HEAD still at baseline. The old schema allowed ambiguous inputs. The exact deployed provider request was unavailable. |
| Partial feature design | The agent asked for fixture details in prose without persisting a question. | No prepared feature. The current worker adds the tool in S3. |

These incidents do not establish a single continuous checkout history. A stage name identifies where the failure was detected, which can differ from where it originated.

## S3 · Request, answer, resume

```mermaid
sequenceDiagram
    participant U as Operator
    participant D as Daemon and queue
    participant H as Supervisor
    participant W as Worker
    participant P as Pi
    participant L as Scaffold
    P->>P: request_human_input records one question and aborts
    P-->>W: Pi returns, possibly nonzero
    W->>W: Read marker before interpreting skill exit
    W-->>H: Exit 75
    H->>H: Clean services and read retained question
    H-->>D: JSON question marker and exit 75
    D->>D: Record requested decision and awaiting_input
    D-->>U: Status or notification with question
    U->>D: Answer job and decision ID
    D->>D: Mark pending, assign reference, queue again
    D->>H: New attempt with decisions and nonce on stdin
    H->>H: Clear stale marker before worker launch
    H->>W: Forward decision payload
    W->>L: Check retained references through bridge
    opt Answer still pending
        W->>P: Prompt with answer and reference
        P->>L: Persist effect with decision reference via Delivery
        W->>L: Reconcile retained references again
    end
    W-->>D: Acknowledge matched ID and nonce via supervisor
    D->>D: Persist consumption before attempt finishes
```

The supervisor must confirm cleanup. A cleanup failure can prevent normal pause propagation. A question supplied only as prose is absent from the protocol. A stale answer ID is rejected. A later question can coexist with an earlier unconsumed answer.

## S4 · PR feedback, interruption and retry

```mermaid
sequenceDiagram
    participant G as GitHub
    participant D as Daemon
    participant Q as Queue
    participant H as Supervisor
    D->>Q: Load awaiting_review jobs
    D->>G: Read PR status
    alt Merged or closed
        D->>Q: Complete with disposition in detail
    else Open
        D->>G: Fetch reviews, inline comments and permissions
        D->>Q: Persist handled keys and eligible feedback
        alt Revision budget reached
            Q->>Q: Ask operator and await input
        else New eligible feedback
            Q->>Q: Queue revision and increment count
            D->>H: Dispatch feedback on next claim
            H->>G: Fetch implementation branch
            alt Remote and local diverged
                H-->>D: Stop before applying edits
                D->>Q: Record blocked attempt
            else Compatible history
                H->>H: Fast-forward if needed and resume S1
            end
        end
    end
```

Approval alone leaves the daemon polling. With no eligible feedback, the job remains in review. If the daemon dies while a job is running, startup recovery marks it blocked and records an interrupted attempt. Neither a remote push nor a recorded local checkpoint is rolled back. The supervisor may retain the ticket lock when cleanup is uncertain. A retry can encounter that lock before reading the checkout.

## Publication experiment · Two unexpected terminal decisions

The preceding architecture review used a temporary queue, the actual daemon, a supervisor stub returning zero, and a stub `gh`. It exercised the daemon decision after dispatch only. It did not publish anything.

| Setup | Observed queue result | Consequence |
|---|---|---|
| `PIPELINE_PUBLISH=0` and lookup returned PR 42 | `awaiting_review` | Existing remote history can attach to a local-only attempt. |
| `PIPELINE_PUBLISH=1` and lookup returned an error | `done` | The error is logged. Review polling excludes the job, even if the supervisor already created a PR. |

To reproduce safely, create a fresh temporary state directory for each row, set `LINEAR_TICKET_WORKER` to an absolute stub path and put the stub `gh` first on a private PATH. Disable Slack. Submit `owner/repo main SA-733`, run `run --once`, then inspect `status 1`. The first stub response is `[{"number":42}]`. The second writes an error to stderr and exits 1. This isolates the decision from real GitHub credentials and network calls.

## Review authorization experiment · Repository order changes the decision

**Observed with the local daemon binary and simulated GitHub responses.** Two temporary queues contained the same two jobs in opposite order. Each job started in `awaiting_review` with an open PR. The same reviewer submitted a nonempty change request in both repositories. The stub returned write access for Alpha and read access for Beta. A separate bot identity polled reviews. No live accounts were used.

| Poll order | Repository permission calls | Feedback retained for Alpha | Feedback retained for Beta |
|---|---|---|---|
| Alpha then Beta | Alpha only | Yes | Yes, despite read-only access |
| Beta then Alpha | Beta only | No, despite write access | No |

Each test ran one daemon pass with a failing worker stub to preserve any queued feedback for inspection. The first pass dispatched Alpha and left Beta queued. The reverse pass dispatched neither. The observation concerns the eligibility of review feedback to start work. It does not show that a merge or remote write occurred.

**Source anchors** · [Skill dispatch and verification](https://github.com/jared-two-foxes/pipeline-daemon/blob/f1543bea37c8cac69d4d0a38a1af4954cf384e1e/crates/worker/src/worker.rs#L145-L255) · [Daemon outcome and polling](https://github.com/jared-two-foxes/pipeline-daemon/blob/f1543bea37c8cac69d4d0a38a1af4954cf384e1e/crates/daemon/src/main.rs#L170-L355) · [Task recovery](https://github.com/jared-two-foxes/delivery-pipeline/blob/0984ecb66a9ad20600e2ce09a7df69f423bc3740/src/tools/execute-and-review/RECOVERY.md) · [Worker question tool](https://github.com/jared-two-foxes/pipeline-daemon/blob/f1543bea37c8cac69d4d0a38a1af4954cf384e1e/worker/delivery-ready.js)
