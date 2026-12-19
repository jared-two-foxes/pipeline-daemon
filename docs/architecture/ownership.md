# Delivery · Component and data ownership

**Working proposal for domain modelling** · [Current system](current/README.md) · [Observed state ownership](current/04-state.md) · [Existing messages and stores](current/05-contracts.md)

The agreed starting point is **a delivery**. A delivery is an effort to solve a code problem and produce an implementation that satisfies the agreed requirements. The allocations below are proposals. They describe logical responsibilities and do not require a service, database or repository per row.

**Ownership test.** If two copies disagree, whose answer do we accept? The owner defines what makes a fact valid and controls changes to it. Other components can propose, store, validate, relay or display that fact. A shared identifier does not confer the right to change the record it identifies.

## 1. Component inventory

The middle column describes the current path at the [six reviewed revisions](current/06-dependencies.md). The final column assigns one authority per fact. A dash means the component has no independent delivery-domain record.

| Component | Data handled today | Proposed authority |
|---|---|---|
| Linear or document source | Issue, source reference, description, edits, attachments or local text | Original work item and its external revisions |
| Operator | Submitted problem, configuration, answers, approvals and direct feedback | Human intent, answers and approval decisions |
| CLI and HTTP API | Submission and control requests, status and history views | Interface encoding and request authentication where applicable. No independent job state |
| Daemon scheduler and shared queue library | Job ID, queue state, attempts, configuration snapshot, decision inbox, history and notifications | Submission record, job, dispatch attempt, scheduling policy and operator message delivery |
| Review poller | Remote review items, access checks, handled keys, revision count | Feedback admission and deduplication per repository and PR, revision scheduling budget |
| Host supervisor | Ticket directory, locks, checkout baseline, Docker resources, bundle and PR handling | Checkout allocation, execution lease, selected runtime and cleanup outcome |
| Provisioning code and Docker | Resolved tools, image, service configuration, credentials, migrations | Supervisor owns the requested execution environment. Provisioner owns observed readiness and migration outcome. Docker owns live resource identity |
| Container worker | Prompts, stage selection, feature state, verification invocation, result files and bundle | Process invocation outcome and packaging of the returned artifact |
| Worker Pi extension | Active tools and a question marker | Transport of a question only |
| Pi and model | Requirements, design ideas, file operations, tool calls, diagnoses and questions | Proposed actions and model conversation. Proposals have no automatic approval effect |
| MCP server and Delivery CLI | Tool schemas, invocation arguments and results | Interface encoding and dispatch. Delivery operations define the underlying semantics |
| Delivery Pipeline | Feature progress, active task, attempts, corrections, receipts, validation and finalization | Delivery identity and lifecycle, requirements revision in force, next operation, task attempt history, recovery policy, evidence interpretation and implementation result |
| Scaffold | Feature instances, requirements, design, dependency graph, task transitions, checkpoints, artifacts and validation history | Versioned design and requirement mappings, task eligibility and state, task-to-checkpoint associations, ledger integrity |
| Conductor | Ordered commands, evaluator outcomes, logs and return codes | Command-list execution record and stop position |
| Executor | Proposed operations, filesystem changes, applied counts and errors | File-operation result, including partial application |
| Project build, format and test tools | Source, dependencies, database, output and status | Raw result of each individual tool invocation |
| PostgreSQL | Disposable schema, migration history and test rows | Actual database contents for this environment |
| Independent Review | Review context, obligations, findings, verdict and resume state | Review assessment and its own continuation checkpoint |
| Git and working filesystem | Working files, index, trees, commits and local refs | Filesystem for uncommitted bytes, Git for index and committed history |
| Verification bridge | Reads Scaffold and Delivery internals, derives status and evidence applicability | No independent domain facts. Delivery owns the applicability decision |
| Host publisher | Bundle checks, branch updates, PR creation and reuse | Local publication attempt and the recorded link from a delivery result to its remote publication |
| GitHub | Remote refs, PRs, permissions, reviewer comments, merge and closure | Current remote facts, including repository-specific permission |
| Diagnostics and Slack integration | Status projections, raw output, summaries, queued events and webhook responses | Diagnostics owns observations. Notification dispatcher owns send attempts and acknowledgement |

Several rows describe responsibilities currently implemented in the same executable. In particular, the host supervisor, container worker and publisher are roles of the existing worker package. Splitting their authority does not imply splitting their deployment.

## 2. Resolve overlapping representations

The key distinction is between **the same fact copied twice** and **different facts about the same thing**. The following choices resolve the conflicts exposed by the [data flows](current/02-flows.md).

| Overlap today | Authority and allowed copies | When records disagree |
|---|---|---|
| Ticket text, submitted requirements, prompts, Scaffold requirements and task obligations | Source owns live text. [Daemon intake](work-source.md) pins the first successful capture in the queue. Scaffold stores the resulting versioned requirements and design. Prompts and review requests are projections. | A source edit becomes a candidate revision. It cannot silently change what existing evidence covers. |
| Queue job, worker directory and Scaffold feature all identified with a ticket | Delivery owns delivery ID. Daemon owns job and dispatch IDs. Scaffold owns feature instance and task IDs. Persist their association explicitly. | Never infer a fresh delivery from a new job number or infer identity solely from a matching branch. |
| Pi chooses work, Scaffold selects tasks, worker checks phase | Scaffold determines eligible tasks. Delivery chooses when to claim one, run an operation, pause or finish. | A stale claim is rejected against the current graph revision. Delivery refreshes its view. |
| Task status, operation result, working copy and commit | Executor reports edits. Git identifies a commit. Delivery authenticates its evidence. Scaffold alone records task completion and checkpoint association. | Preserve edits after failure. Reconcile the receipt and tree before reapplying anything. |
| Conductor result, check result and review verdict | Each tool owns its observation. Delivery evaluates the combined evidence against the required coverage. | A zero exit cannot override unresolved review findings or missing coverage. |
| Scaffold validation status, worker shortcut and bridge checks | Delivery alone decides applicability for an exact revision and head. Scaffold stores the bound record. The worker may relay a summary. | A cached label cannot authorize publication. Delivery identifies what must be revalidated. |
| Agent question, marker, queue decision and retained summary | Delivery owns the need for clarification and whether it was applied. The operator owns the answer. The daemon owns routing, receipt and dispatch. Scaffold retains the design effect. | Received and applied are distinct. Reconcile by decision ID before asking again or consuming an answer twice. |
| Dispatch retry, task correction, review resume and PR revision | Daemon owns scheduling attempts. Delivery owns substantive corrections. Review owns review-session counters. Poller owns PR revision rounds. | A daemon retry cannot erase task history or replenish a review budget. |
| Submitted configuration, manifest, runtime defaults and actual tools | Scheduler preserves submitted settings. Supervisor resolves the execution plan. Provisioner reports observed versions and readiness. | Keep the requested and observed records separately. A successful earlier environment cannot certify a new database. |
| Checked result, Git bundle, PR lookup and queue completion | Delivery owns implementation readiness. Publisher verifies bundle identity and records publication. GitHub owns remote state. Daemon displays the associated outcome. | If remote publication is uncertain, reconcile it before declaring a PR open or claiming delivery through GitHub. |
| Log text, stage markers and operation failure | The component performing an operation reports its failure. Delivery classifies whether work can continue. Daemon records the resulting scheduling decision. | Preserve the first actionable failure alongside any later guard rejection. |

## 3. Test the boundary with one task

**Scaffold is the authoritative record of the plan. Delivery runs the loop.** Claiming a step keeps it in the graph so an interrupted attempt can resume. A graph can have parallel eligible tasks, unfinished parents, dependencies and a changed design. An empty selection can mean waiting, blocked or complete.

1. Delivery asks Scaffold for the current design revision, unfinished work and eligible tasks. It resumes any outstanding attempt before starting fresh work.
2. Delivery selects a task and requests a guarded transition to in progress. Scaffold checks the task and revision. One task at a time is the initial execution policy for this discussion.
3. Pi proposes a change. Delivery validates it and prepares the command list. Conductor runs Executor, checks and independent review through the existing stage wrappers.
4. Delivery assesses the outcome. If verification or finalization fails, it retains the attempt and chooses recovery. Scaffold keeps the task and its history visible.
5. On success, Delivery binds evidence to the task and Git checkpoint. Scaffold records the resulting task state and association. If interrupted between writes, Delivery checks which effects already occurred before continuing.
6. Delivery repeats until the graph and requirement coverage permit final validation. It returns an implementation result bound to the exact revision and commit, or explains what prevents progress.

The daemon can display optional task progress. It should still work if Scaffold changes its task statuses or Delivery replaces Pi. The host independently checks the returned artifact, baseline and publication authorization.

## 4. What crosses the daemon boundary?

The [daemon baseline](daemon-loop.md) groups the execution exchanges below behind the Execution Service. Directions indicate the original producer and final consumer of each fact. The daemon communicates with Delivery through that service.

| Direction | Minimum information for the caller | Private to the implementation loop |
|---|---|---|
| Daemon → Delivery | Delivery ID, work reference and captured input, repository and baseline, environment handle, execution policy, pending answers or feedback | Task selection, skill choice, receipt hydration |
| Delivery → daemon, waiting | Delivery ID, question ID, question and context needed by the operator | Which task or design field will incorporate the answer |
| Delivery → daemon, stopped | Delivery ID, operation reference, cause, safe recovery options and diagnostic reference | Retry signatures, evaluator repair and review continuation rules |
| Delivery → host, ready | Delivery ID, requirements revision, baseline, head, artifact reference, validation scope and evidence reference | Ledger layout and how the graph reached completion |
| Host → daemon | Dispatch outcome, cleanup certainty, publication attempt and remote identity when applicable | Docker commands and Git transport details |

The wire format remains open. Delivery may transport a question through the existing worker extension. The scheduling layer does not need to understand that mechanism.

### Applying the boundary to SA-733

| Observation | Delivery outcome | Daemon action |
|---|---|---|
| Planning needs fixture choices | Waiting with a durable question ID, even before a feature is prepared | Route the question and park the job. Resume with the answer under the same ID. |
| Repair schema rejects the required command | Stopped with the conflicting tool contract and retained attempt reference | Surface the tooling failure. Skip publication and preserve the workspace for recovery. |
| SQLx reports a missing relation at a checkpoint | Validation failed with the database diagnostic and affected commit | Withhold publication. Route environment recovery to the host if authorized. |

If the worker disappears before reporting an outcome, the daemon knows only that dispatch was interrupted. It must reconcile with Delivery before retrying. Neither a missing marker nor an unchanged HEAD establishes why work stopped.

## 5. Decisions still open

- **Continuity.** Proposed default is one delivery ID across corrections, operator answers and infrastructure retries. A deliberately independent implementation of the same problem gets a new ID. Whether a material requirements change starts a new delivery or a revision remains open.
- **End condition.** Proposed default is a verified implementation as the output of Delivery Pipeline. Publishing and monitoring are separately tracked obligations. Which of these the submitter requires for overall completion remains a policy decision.
- **Recovery.** Before choosing storage, trace an interruption after file edits, after commit but before ledger update, and after PR creation but before local acknowledgement. For each, identify the record used to resume and the operation that must not be repeated.

The existing [execution sequences](current/03-sequences.md) and [communication inventory](current/05-contracts.md) provide the baseline for testing these decisions.
