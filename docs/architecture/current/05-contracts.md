# 05 · Storage and communication inventory

[Atlas](README.md) / [Next · Dependencies](06-dependencies.md)

The identifiers on this page are documentation references. They are not wire fields. Paths use `Q` for the required `PIPELINE_DAEMON_STATE` directory, `J` for `$TICKET_WORKER_STATE/<owner>/<repo>/<ticket>` and `R` for `J/repo`. Worker state defaults to `.ticket-worker`. Inside Docker, `J` is `/job` and `R` is `/job/repo`.

## Records and resources

| ID | Location and contents | Producer → consumer | Lifetime and consistency |
|---|---|---|---|
| P01 | `Q/queue.json` with jobs, configuration, attempts, decision history, PR numbers, feedback, handled keys, event IDs and delivery status | Core queue operations → daemon, API and CLI | Shared exclusive `queue.lock` for reads and writes. Rewrites use a synced temporary file, replacement and directory sync. `daemon.lock` protects the runner. Reads deserialize the entire file. |
| P02 | `J/job.json` with repository, base, ticket, implementation branch, baseline, optional text and config | Supervisor → supervisor and worker | Created at first checkout. Reuse checks equality after restoring baseline. Stored outside Git and inside the writable mount. |
| P03 | Sibling `<ticket>.lock/` with `cid` and optional `services` | Supervisor and Docker → cleanup and operator | Created per dispatch. Holds resource identifiers. Retained when termination or service cleanup cannot be confirmed. |
| P04 | `R` with working files, index, local refs, original baseline and `.git/info/exclude` | Git, Executor, application tools and checkpoint operations → later attempts and publisher | Retained across attempts. Uncommitted work may survive. Git history excludes the ignored `.scaffold` records. |
| P05 | `R/.scaffold/features/<feature-id>.<instance-id>/ledger.jsonl` and `artifacts/<sha256>` | Scaffold CLI on behalf of Delivery → reconstructed feature, task, decision and validation views | Append-only hash chain under `.scaffold/.tasks.lock`. Artifact references use `sha256:<digest>`. Checks detect many edits but cannot establish the truth of supplied evidence or detect every tail removal. |
| P06 | `R/.scaffold/work/` and operation output directories with command plans, logs, stage files, review checkpoint and handoff material | Delivery, Conductor and Review → recovery and diagnostics | Working data can be needed for a continuation. A log or temporary stage receipt alone is insufficient to prove completed validation. |
| P07 | `R/.scaffold/needs-input.md` | Worker Pi extension → worker and supervisor | One nonempty question up to 8192 UTF-8 bytes. Exclusive publication protects an existing entry. Supervisor clears the marker before the next dispatch. Durable question history is in P01. |
| P08 | `J/requirements.md`, `J/review-feedback.md` and legacy `J/operator-answer.md` | Supervisor → worker skill prompt | Staged or removed for each dispatch. Normal daemon answers use stdin. Files may contain sensitive requirements and feedback. |
| P09 | `J/result.json` and `J/checked.bundle` | Worker → host supervisor | Published from temporary files separately. Result is removed before a new run. An old bundle can remain. Validate the current result and checkout binding together. |
| P10 | Docker worker, temporary tool installations, optional PostgreSQL container, bridge and database storage | Supervisor and worker → project checks | Per attempt. A retry creates fresh managed database state even when the Git checkout persists. Cleanup follows confirmed worker termination. |
| P11 | Remote branch, pull requests, reviews, inline comments and collaborator permissions | GitHub, publisher and humans → daemon polling | Remote effects can outlive an interrupted dispatch. The PR number in P01 is a local association. |
| P12 | Linear issue or `PIPELINE_TEXT_SOURCE_DIR/<reference>.md`, plus worker image and runtime settings | External operators and build systems → supervisor and Pi | These inputs have separate lifetimes. A queue config snapshot alone does not pin a complete runtime or historical Linear response. |

P01 retains at most 1,000 feed events when sufficient delivered entries can be pruned. Undelivered events are protected from pruning. Job history is separate from feed retention. Delivery task and feature evidence share P05 with Scaffold state. Copying the Git bundle alone omits that ledger, uncommitted files and queue decisions.

## Communication inventory

| ID | Direction | Transport and payload | Consumer behavior and failure signal |
|---|---|---|---|
| C01 | Operator → API or CLI | Bearer-authenticated HTTP JSON under `/v1/jobs` or local CLI arguments and optional configuration file | Submit, status, decisions, answer, feedback or requeue. Queue validates state and rejects stale decision IDs. |
| C02 | API, CLI, daemon ↔ Core | Rust calls and locked queue file P01 | Mutation and associated events are committed through one queue replacement. No shared transaction with Git or Scaffold. |
| C03 | Daemon → supervisor | Child process `run OWNER/REPO BASE REFERENCE`, `--source`, optional `--config-json`, `--publish` and `TICKET_WORKER_REVIEW` | Validated snapshot goes in arguments. Feedback is rendered into the environment. Daemon removes legacy `TICKET_WORKER_ANSWER`. |
| C04 | Daemon → supervisor → worker | `--decisions`, JSON stdin with nonce and pending records, Docker interactive stdin to `worker-decisions` | Carries ID, reference, question and answer. Ordinary worker mode has no pending payload. Nonce is withheld from Pi. |
| C05 | Local source → supervisor | Bounded requirements file read by reference | Text goes to P02 and P08. Missing or changed inputs can stop preparation. Linear supplies no local requirements body. |
| C06 | Supervisor ↔ Git and checkout | Git CLI clone, switch, fetch, compare ancestry and fast-forward, plus P02–P04 | Divergence stops revision. A changed saved job definition prevents reuse. |
| C07 | Supervisor → Docker worker | Image, bind mount, UID/GID, selected environment, model arguments, optional serialized tools and migrations | Docker process status and streams return to supervisor. Worker timeout wraps the container invocation. Service setup has separate limits. |
| C08 | Supervisor and worker ↔ PostgreSQL | Docker service setup, generated role, `DATABASE_URL`, SQLx CLI and database connections | Server readiness, role creation and migrations are separate gates. A migration failure or timeout stops planning. Raw migration output is suppressed. |
| C09 | Worker ↔ Pi and extension | `pi --no-session --model … -p` with skill prompt on stdin. `request_human_input` takes one `question` | Worker waits for Pi. A recorded marker P07 wins over a nonzero Pi exit. Ordinary errors propagate. |
| C10 | Pi ↔ source and model providers | Linear integration and model-provider APIs with configured credentials | External reasoning and issue data enter the skill. Credentials are not part of the queue config. |
| C11 | Pi ↔ Delivery | Delivery MCP server over stdio. Tool discovery exposes JSON schemas. Calls include `scaffold_tasks`, `execute_and_review`, `continue_execution` and `run_feature_checks` | Registry validation precedes operation-specific checks. A valid tool call can still return a blocked result. |
| C12 | Delivery or bridge ↔ Scaffold | CLI arguments, JSON input and stdout, failure details on stderr. `artifact-put` and `artifact-get` access P05 | Adapter checks operation responses. The image's Python launcher also normalizes design shorthand for initialization. |
| C13 | Delivery ↔ Conductor | `conductor run --request -` with `conductor.request/v2` on stdin, `conductor.result/v2` on stdout | Delivery validates the command list and exit/status pairing. Passed 0, failed 1, blocked 2. These codes are local to Conductor. |
| C14 | Conductor → stage wrappers → tools | Delivery plan and stage files, `executor apply <file>`, project argv, optional evaluators, Review requests and finalization | Child logs and receipts captured separately. Executor success and operation count, review obligations and source bindings have independent checks. |
| C15 | Worker ↔ verifier | Node `verification.mjs` with operations `state`, `decisions`, `last-checkpoint` and `verify` | Returns JSON or a commit line depending on operation. Verification failure prevents result packaging. Checkpoint reporting is best effort. |
| C16 | Worker → supervisor | P09 and container exit status | Host checks ticket, branch, baseline, status and head, imports bundle to temporary bare Git and verifies ancestry. |
| C17 | Supervisor and daemon ↔ GitHub | Git transport, `gh pr` and `gh api` | Supervisor pushes or reuses a branch and PR. Daemon separately queries by owner, branch and base, then polls state, reviews and access. |
| C18 | Worker → supervisor → daemon | Exit codes, forwarded output, question and acknowledgement markers | See framing below. Pending decisions can prevent a successful daemon outcome even after worker exit 0. |
| C19 | Queue → API clients and Slack | Cursor-based `GET /v1/events` and optional incoming webhook | Failed sends retry with backoff. Without a configured webhook, pending events are marked delivered and remain available subject to pruning. |

## C18 · What changes state and what only describes it

| Signal | Interpretation |
|---|---|
| `pipeline-stage "execution"`, `pipeline-checkpoint design prepared`, `pipeline-task-commit <sha>` | Diagnostic stage, progress or commit observation. No publication authority. |
| `pipeline-decision-ack <nonce> <id>` | Daemon checks nonce and pending ID, then acknowledges against the current attempt. |
| `needs-input: "<JSON-escaped question>"` with supervisor exit 75 | Daemon requests input. A missing question receives fallback text. The marker alone does not pause a successful job. |
| Supervisor exit 0 | Successful dispatch if no pending acknowledgements remain. The daemon still performs PR lookup. |
| Other supervisor failures | Blocked attempt. Trace hints can refine the displayed explanation. |

The daemon forwards raw streams and inspects bounded lines. Its stderr reader recognizes control markers and its stdout reader collects diagnostic hints. Lines reaching the 64 KiB inspection limit are still forwarded but skipped by the parser. Structured daemon logging changes log formatting, not this transport.

**Source anchors** · [Core input framing](https://github.com/jared-two-foxes/pipeline-daemon/blob/f1543bea37c8cac69d4d0a38a1af4954cf384e1e/crates/pipeline-core/src/input.rs) · [Daemon stream processing](https://github.com/jared-two-foxes/pipeline-daemon/blob/f1543bea37c8cac69d4d0a38a1af4954cf384e1e/crates/daemon/src/main.rs#L62-L182) · [Scaffold storage](https://github.com/jared-two-foxes/scaffold/blob/75807fe911bac9e2e715c19bdc2b6035a1c5bae2/README.md#ledger-storage) · [Evidence store](https://github.com/jared-two-foxes/delivery-pipeline/blob/0984ecb66a9ad20600e2ce09a7df69f423bc3740/src/lib/evidence/store.mjs) · [Conductor result contract](https://github.com/jared-two-foxes/conductor/blob/8d1805d0ddc3601e95e9baa4d9cb343eda8fa234/README.md#result-and-exit-codes)
