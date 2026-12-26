# Pipeline worker

[Run one isolated ticket locally or in Codex Cloud](integration/README.md)

[Delivery architecture · Phase 1](docs/architecture/current/README.md) maps the current components, data flows, state, contracts and dependencies.

[Component and data ownership](docs/architecture/ownership.md) records the proposed boundaries for a delivery.

[Daemon execution loop](docs/architecture/daemon-loop.md) records the four external boundaries and scheduling policy.
[Daemon subsystems](docs/architecture/daemon-subsystems.md) describes job transitions, queue transactions, scheduling and worker preparation.

[Execution Service](docs/architecture/execution-service.md) explores how to run and recover one dispatch. [Execution data flows](docs/architecture/execution-data.md) traces inputs, retained state and outputs across a pause and resume.

See [Production deployment](deploy/README.md) for the Compose stack, HTTPS, WSL setup and recovery.

A standalone Rust prototype that runs one unit of work through Pi in Docker. Work comes from one of two sources, Linear issues (the default) or requirements documents kept in a local directory. The Rust supervisor keeps a checkout and Scaffold state per ticket, and can publish the checked commit as a draft PR. The worker requires a delivery-pipeline revision exporting `runDeliverySessions`. It prepares the feature with `init-feature` and launches fresh Pi sessions for implementation, recovery and final checks. The worker asks delivery-pipeline for its next step and verifies the result through its public delivery API.

## Try one ticket

Use a Linux host with Rust, Git, Docker and GNU `timeout`. Run from the root of this repository.

```sh
./build-worker.sh
cargo run --locked -p linear-ticket-worker -- run OWNER/REPO main SA-123 PROVIDER/MODEL
```

Before either skill runs, the worker waits up to 60 seconds for Pi to expose `mcp__delivery__scaffold_tasks` from `/opt/delivery/mcp/start.mjs`. If registration times out, the worker exits with an error before sending the prompt. Check the worker log for Pi extension and MCP startup errors.

For Linear work, export a read-only `LINEAR_API_KEY`. Export the keys for the selected Pi and independent review providers. The launcher forwards `ANTHROPIC_API_KEY`, `OPENAI_API_KEY`, and `OPENCODE_API_KEY` when set. Authenticate host Git for private clones. For optional publication, authenticate host Git and `gh`, then append `--publish`. GitHub write credentials stay on the host.

### Build and inspect the worker

Build against a delivery-pipeline revision that includes `src/delivery.mjs`
and the `delivery_next` tool. Deploy that revision first. The worker smoke test
exercises the step contract during image construction.

Each invocation of `./build-worker.sh` resolves the current `delivery-pipeline` main branch to a commit before Docker checks its cache. Rebuild to pick up upstream changes. An existing image stays on the commit it was built with.

```sh
docker image inspect linear-ticket-worker --format '{{ index .Config.Labels "io.github.jared-two-foxes.delivery-pipeline.revision" }}'
# To rebuild with a specific delivery commit, pass its full SHA and an optional image tag.
DELIVERY_REV=c871811cd0ac77152dcd7b6f0faa9ab7fc33e253 ./build-worker.sh linear-ticket-worker:rollback
```

Direct `docker build` defaults to `DELIVERY_REV=main` and can reuse a cached checkout. Use the script for automatic refresh and the revision label.

### Choose the models

```sh
export IMPLEMENTATION_MODEL='PI-PROVIDER/IMPLEMENTATION-MODEL'
export REVIEW_MODEL='REVIEW-PROVIDER/REVIEW-MODEL'
cargo run --locked -p linear-ticket-worker -- run OWNER/REPO main SA-123
```

`IMPLEMENTATION_MODEL` selects the Pi model for implementation, recovery and final checks. The optional positional Pi model selects the design model and is also the implementation fallback when the environment variable is unset. When only the environment variable is supplied, both phases use it.

`REVIEW_MODEL` sets the default for independent reviews. For new task reviews, the worker routes nonempty review requirements to this model. Delivery-pipeline can still use an explicit tool-level selection or a retained model on a continuation. When the environment variable is unset, the existing review defaults and routing apply. Set the keys for both providers before running.

To retry incomplete task reviews with stronger models, set `REVIEW_ESCALATION_MODELS` to a comma-separated list of up to five fallback models, in order:

```sh
export REVIEW_MODEL=opencode/gpt-6-luna
export REVIEW_ESCALATION_MODELS=opencode/gpt-6.2-sol,opencode/gpt-6.2-astra
```

The chain is used when delivery-pipeline starts a continuation after an eligible incomplete review, such as a review that exhausted its budget. Completed verdicts and infrastructure failures do not trigger escalation. An explicit tool chain or the chain saved in the task receipt takes precedence. Rebuild the worker image after updating.

Use a small ticket with clear acceptance criteria and a target repository you trust to build and test. The container can access the network, and its build and test processes can see the worker's model and Linear credentials. For dependencies outside the supported worker tools, use a derived image and set `TICKET_WORKER_IMAGE`.

## Worker tools and services

Supply a version 1 worker manifest when submitting a job. The target repository
doesn't need a daemon configuration file. You can reuse a YAML or JSON file
outside the checkout or pipe the contents directly into the CLI.

```sh
pipeline-daemon submit OWNER/REPO main SA-123 --config ~/worker-configs/rust.yml
printf '%s\n' '{"version":1,"tools":{"node":{"version":"22","install":"npm-ci"}}}' \
  | pipeline-daemon submit OWNER/REPO main SA-124 --config -
```

The CLI accepts up to 8 KiB of UTF-8 input. Combine `--config` with
`--source` in either order. HTTP clients can send an inline `config` object
through [the submission API](#submit-a-ticket-remotely).

You can request tools, a service, or both. For example, save the following
as `~/worker-configs/rust.yml` to request a Rust formatter.

```yaml
version: 1
tools:
  rust:
    version: "1.100.1"
    components: [rustfmt]
```

The CLI and API validate the settings before enqueueing. The queue stores a
snapshot of those settings. You can edit or delete the original file after
submission. Retries, operator answers and review revisions reuse the snapshot.
Keep secrets out of the manifest. The local status command shows the settings,
and the daemon passes them to the supervisor as an argument.

You can also include a delivery policy in the submitted config. This example
expects a project with a test named `checkout_rejects_expired_token`. Adjust the
commands, literal output marker and branches for the repository.

```yaml
version: 1
delivery:
  approval: required
  defaultBranch: main
  protectedBranches: [release]
  buildCommand: [cargo, build, --locked]
  testCommand: [cargo, test, --locked]
  testSuccessPattern: 'test checkout_rejects_expired_token ... ok'
  maxRetries: 0
  maxRecoveries: 2
```

Only an operator submission can supply `delivery`. A repository manifest
containing that key is rejected. Commands run in the worker. They are argument
arrays, so specify each argument separately. Setting a budget never authorizes
a retry or waives approval. The worker does not supply a retry receipt.
The recovery budget applies to one engine run. Without a delivery policy,
the existing skill sessions handle validation and checkpoint recovery.

The supervisor uses the following rules when preparing the checkout.

1. A submitted config replaces the entire `.daemon/services.yml` for that job.
   Include all required tools and services in the submission.
2. Without an explicit config, the supervisor uses `.daemon/services.yml` from
   the recorded baseline if present. Older jobs keep this behavior.
3. In either case the supervisor reads native `rust-toolchain.toml` and
   `.bazelversion` pins from the recorded baseline. It checks for conflicts
   before starting the worker. Each repository file must be a regular UTF-8
   file of at most 8 KiB.

The supervisor rejects a changed configuration for a retained checkout.
Requeue an existing job to preserve its setup. To run with different settings,
use a fresh checkout and state directory. Upgrade the API, daemon, supervisor
and worker image together before submitting configured jobs.

### Rust

- `tools.rust.version` accepts a release such as `1.100.1` or `1.100`, or
  `stable`, `beta` or `nightly`. Pin a full version for repeatable builds.
  The worker uses the TOML channel when the manifest omits the version,
  falling back to `stable` when only components are requested.
- `tools.rust.components` supports `rustfmt` and `clippy`. Supply a version,
  components, or both. The worker uses rustup with a minimal installation
  plus the requested tools. Arbitrary install commands are unsupported.
- A root `rust-toolchain.toml` works even without a manifest. The supported
  `[toolchain]` fields are `channel` (required), `components` and `profile`.
  The default profile includes both tools. Use `profile = "minimal"` for
  explicit component selection. The worker combines both component lists
  and rejects conflicting versions, custom paths and unsupported fields.

Before starting Pi, the worker checks the selected compiler, Cargo and each
requested tool. If any are missing it installs the toolchain into a private
temporary rustup home inside the container and checks again. This requires
network access to Rust distribution servers and counts against the worker
timeout. Setup failures stop the job before any model calls. The installation
lasts for that container only. Without either Rust declaration, the image's
normal toolchain remains active.

Rebuild both the supervisor and the worker image with
`cargo build --locked --release -p linear-ticket-worker` and `./build-worker.sh`.
The image includes rustfmt and Clippy for its bundled toolchain, so a job
retaining a baseline without a manifest can use those tools after a rebuild.
A new repository manifest only applies to jobs using that new baseline without a submitted config.

### Node.js and SvelteKit

For a SvelteKit project with a root npm lockfile, use the following manifest.

```yaml
version: 1
tools:
  node:
    version: "22"
    install: npm-ci
```

The worker selects Node 22 or 24 and verifies npm 12.2.3 on both versions
before starting Pi. The selection applies to Pi skills and their checks.
Omit `install` to verify Node and npm without changing dependencies.

`install: npm-ci` runs `npm ci --include=dev --ignore-scripts --no-audit --no-fund`
in the checkout before Pi starts. Each attempt uses the current `package.json`
and `package-lock.json` and replaces the ignored `node_modules` directory.
The worker rejects npm workspaces because cleanup can remove nested dependencies.
It also rejects a root `npm-shrinkwrap.json`, which would override the lockfile.
The worker refuses symlinked manifests, symlinked dependency directories,
tracked dependencies and unignored dependency directories. Lifecycle scripts
in the project and its dependencies are disabled. Include `node_modules/.bin/svelte-kit sync`
in the project checks if they need generated types before the first build.
Use project scripts for testing and building. Browser binaries for Playwright,
environment files and deployment credentials are outside this setup.

### C++ and Bazel

Commit a root `.bazelversion` containing an exact release such as `8.4.2`,
or declare it in the manifest.

```yaml
version: 1
tools:
  bazel:
    version: "8.4.2"
```

Both pins must agree when present. The Linux worker selects GCC and G++ 14
through `CC` and `CXX`, checks SDL2 and OpenGL development packages with
`pkg-config`, and uses Bazelisk to download and verify the requested release.
Preflight resolves Bazel outside the checkout and puts the verified binary
first on Pi's `PATH` so project `.bazeliskrc` settings and launch wrappers
cannot change the selection. Downloads require network access
and count against the job timeout. Configure C++ flags and test targets in
the project. Windows SDK and MSVC targets require a Windows build environment.

### PostgreSQL

To request a disposable PostgreSQL database, add `services` alongside
`tools` or use this standalone manifest.

```yaml
version: 1
services:
  postgres:
    type: postgres
    version: 16
    database: ordna_test
    allow_create_database: true
    migrations:
      provider: sqlx
      directory: migrations
      timeout_seconds: 120
```

Without a PostgreSQL declaration, the worker runs without a managed service.
The earlier root-level `.pipeline-worker.yml` path is ignored. Database names are lowercase
ASCII identifiers (up to 63 characters, with digits and underscores after the
first letter) and must not be reserved names. `allow_create_database` defaults
to `false`; set it to `true` for tests such as `#[sqlx::test]` that create their
own databases. The generated login owns the named database but is not a
Postgres superuser.

Each attempt gets a new PostgreSQL 16 instance and a dedicated Docker bridge.
The service publishes no host port, uses temporary database storage, and does
not use host database credentials or your existing database. The supervisor
waits for PostgreSQL to accept TCP connections and prepares the login before
launching the worker. Tests should use the supplied `DATABASE_URL` with
hostname `postgres`, not `localhost`. The service is limited to two CPUs, 1 GiB
of memory without additional swap, 128 processes, and 768 MiB of temporary
database storage. The file can’t set an arbitrary image, Docker options, or
shell commands.

Omit `migrations` for an empty database. When present, all three fields are
required. The worker runs SQLx CLI 0.8.6 against the disposable database after
tool provisioning and before planning, once per attempt. Use a checkout-relative
directory of SQLx migration files, with at least one forward migration. Each
path component may contain ASCII letters, digits, underscores, dots and hyphens.
Symlinks, absolute paths and traversal are rejected. Only `sqlx` is supported.
Choose a timeout from 1 to 600 seconds. Failures stop provisioning. Raw SQLx
output is suppressed because it can include sensitive data.

Keep project validation commands in place to apply any migrations introduced
during execution. Rebuild the worker image (`./build-worker.sh`) and host
supervisor (`cargo build --locked --release -p linear-ticket-worker`) and
upgrade services that parse submitted configuration before enabling migrations.
Run `sh worker/migrations-smoke.sh linear-ticket-worker` to check a successful
migration, invalid SQL and timeout handling with disposable PostgreSQL 16.
Optionally pass a second argument pointing to a trusted SQLx migration directory
that creates a `tenants` table.

An existing job keeps its recorded base: adding
the manifest to the base branch does not change a blocked job's checkout. To
try the new baseline, submit with fresh state paths rather than replacing the
existing queue or checkout.

The supervisor stops the worker before removing the database and network. If
it cannot confirm cleanup, it retains the job's `.lock` directory; its
`services` file lists only the owned network and Postgres container names.
Before removing any retained lock, verify that no worker is active (see `cid`
or look for the job directory bind mount), then remove only the recorded
service container and network once you have confirmed their ownership.

The following opt-in smoke
test uses the local Docker engine to verify connectivity, test-role privileges,
and teardown without using a running development database:

```sh
cargo test --locked -p runtime-manager docker_ -- --ignored --test-threads=1
```

## Inspect and retry

New queue jobs have a stable workspace ID across attempts and review revisions.
Upgrade the daemon, supervisor and worker image together. A fresh submission for
the same ticket cannot adopt an earlier checkout. After confirming that no
worker or service still owns it, archive the old job directory before retrying
the fresh submission. See [workspace and runtime recovery](docs/architecture/workspace-runtime.md).

The default job directory is `.ticket-worker/OWNER/REPO/REFERENCE/`. It contains the dedicated checkout and, on a passed run, `result.json` and `checked.bundle`. Use `TICKET_WORKER_STATE` to choose a different root. The default worker timeout is one hour. Set `TICKET_WORKER_TIMEOUT` in seconds to override it.

Repeat the same command to resume from persisted Scaffold state or to reuse a current passing result. Stop and inspect a blocked run before changing scope or baseline. If cleanup cannot confirm the container has stopped, it keeps the lock and any recorded `cid`. Before removing the lock, verify in Docker that no worker is still using the checkout. If the container ID is unavailable, inspect containers for the job directory bind mount. A failed invocation may retain an older bundle for inspection. The supervisor checks the worker report and Git bundle before exporting `result.json`. See the [execution result contract](docs/architecture/execution-result.md).

Use `--publish` to exercise draft PR creation. A retry reuses an existing PR for the same branch, base, and commit. The publisher only advances an existing branch by fast-forward.

### Recover from an invalid Scaffold design reference

If a worker reports `Approved design digest mismatch` and the saved design
reference is the literal `sha256:context`, rebuild the worker image and submit
a fresh job. The new image resolves the shorthand during initialization only;
it does not repair existing ledgers. Do not edit `.scaffold` or requeue the old
job for this error. If you already answered a question, use `pipeline-daemon decisions JOB_ID`
to read its history before switching state directories.

For an isolated daemon retry, use a new image tag and new state paths. From the
repository root in the same shell you use for daemon settings and credentials:

```sh
./build-worker.sh linear-ticket-worker:design-ref-fix
STATE="$(mktemp -d "$HOME/pipeline-retry.XXXXXX")"
export TICKET_WORKER_IMAGE=linear-ticket-worker:design-ref-fix
export PIPELINE_DAEMON_STATE="$STATE/queue"
export TICKET_WORKER_STATE="$STATE/jobs"
export PIPELINE_PUBLISH=0
target/release/pipeline-daemon submit OWNER/REPO BASE SA-123
target/release/pipeline-daemon run --once
```

If the new job asks the same question, submit the preserved answer to its new
job ID, then run the daemon again. The original queue and checkout remain intact.

## Run the queue on a dedicated server

Build with Rust 1.89 or newer and configure Docker, the worker image,
credentials, and model settings as above. The repository is a Cargo workspace
with three binaries that share the `pipeline-core` library:

- `linear-ticket-worker`: the ticket supervisor and the in-container worker.
- `pipeline-daemon`: the queue runner and the operator CLI.
- `pipeline-api`: the REST API. It reads and writes the queue and never runs jobs.

The daemon starts `linear-ticket-worker` from the same directory. Set
`LINEAR_TICKET_WORKER` to use a different path.

```sh
cargo build --locked --release
export PIPELINE_DAEMON_STATE=/var/lib/pipeline-daemon/queue
export TICKET_WORKER_STATE=/var/lib/pipeline-daemon/jobs
export IMPLEMENTATION_MODEL='PI-PROVIDER/IMPLEMENTATION-MODEL'

target/release/pipeline-daemon submit OWNER/REPO main SA-123
target/release/pipeline-daemon status
target/release/pipeline-daemon run
```

Instead of exporting settings each time, run `cp .env.example .env` and fill in
`.env`. Every `pipeline-daemon` command loads `.env` from its current working
directory, if present. It does not search parent directories. For a different
file, put `--env-file` before the subcommand:

```sh
target/release/pipeline-daemon --env-file /path/to/.env.production run
```

An explicit file replaces the default, and missing explicit or invalid files
fail startup. Exported variables take precedence, even if empty. The daemon
loads the file at startup; restart it after editing settings. Relative state
paths are resolved from the working directory, not the file's directory.
The separate `pipeline-api` and standalone worker commands still use their
process environment.

Use only trusted env files and restrict access to those containing secrets
(e.g. `chmod 600 .env` on Linux). Keep private files named `.env` or `.env.*`
so the Git and Docker ignore rules apply; `.env.example` is a public template.
To use a separate GitHub identity, point `GH_CONFIG_DIR` at its configuration
and authenticate `gh` and Git once as that account; the file does not log in
for you.

Give the service account exclusive write access to both state directories
and use a persistent local filesystem that supports file locking and atomic
rename. The queue stores jobs in `queue.json` and allows one unfinished job per
repository and ticket. The Rust supervisor owns checkout reuse, container
timeouts, cleanup, and result verification. A queue job requires a confirmed completion report, matching successful exit and acknowledged decisions. Upgrade the daemon, supervisor and worker image together. Custom workers must support the `dispatch` command, read the versioned request on stdin and return its dispatch ID in the result. Older workers will block the job. Successful dispatches must also return a [verified artifact](docs/architecture/verified-artifacts.md).
The daemon saves its reference before asking the publisher to create a draft PR.
Set `PIPELINE_PUBLISH=0` to disable publication for new outputs.
If publication blocks, inspect `pipeline-daemon status JOB_ID`, resolve the
GitHub or storage issue and run `pipeline-daemon requeue JOB_ID`. A pending
output resumes publication without running the worker again. Preserve both the
queue and `$TICKET_WORKER_STATE/artifacts` across restarts. Artifacts include
repository history and are retained until manually removed.
Publishing needs host Git push access and `gh` write access to the repository.

Use `pipeline-daemon execution EXECUTION_ID` to inspect a [durable execution](docs/architecture/durable-execution.md).
Find the ID in `pipeline-daemon status JOB_ID` under `execution.id` while work
is active or `outputs[].execution_id` after handoff. Back up the entire daemon
state directory, including `executions/`, alongside the artifact store.

When the model needs a human decision, a structured question and exit status 75
move the job into `awaiting_input`. The daemon logs the question, stores it in
`pipeline-daemon status JOB_ID`, and continues with the next queued job. Answer it with:

```sh
target/release/pipeline-daemon answer JOB_ID 'Use the release branch.'
```

### Operator decisions

Each question has an ID within its job. Status shows the current question in
`detail`, its ID in `pending_input`, the total `decision_count` and any
`pending_decision_ids` awaiting acknowledgement. Answer text is available
only through explicit history reads. Protect the queue directory and history
like other sensitive job data. Never put secrets in an answer.

```sh
target/release/pipeline-daemon status 1
target/release/pipeline-daemon decisions 1
# Answer question 2 of job 1. A stale question ID fails without requeueing.
target/release/pipeline-daemon answer 1 2 'Return IDs only.'
```

The original `answer JOB_ID TEXT` form answers the current question. Prefer
the ID form in clients. Answering moves the decision from `requested` to
`pending` and requeues the job. A failed startup or an unacknowledged run
leaves it pending. More questions can coexist with earlier pending answers.

The daemon uses the [execution client](docs/architecture/execution-client.md) to send the [execution request](docs/architecture/execution-request.md) through stdin. It includes only pending decisions. The worker
checks the current Scaffold design and recorded task contexts before prompting
and after each skill. Delivery records the decision reference alongside a
summary of its effect. Continuations use structured `contextUpdates`.
The worker sends an [input receipt](docs/architecture/input-receipts.md) for each retained reference. The daemon
immediately records `consumed_at_attempt` and stops sending that answer, even
if later checks fail. Acknowledgement confirms the presence of a tagged
summary. It cannot establish semantic correctness or authorize publication.
Missing acknowledgement blocks a successful delivery. During planning and execution,
Pi calls the worker's `request_human_input` tool with a single `question` string
(up to 8192 UTF-8 bytes). Include enough context to answer and omit secrets.
The tool records the first question at `.scaffold/needs-input.md` and stops Pi.
The worker treats this intentional abort as a pause. The next dispatch clears
the marker before resuming with pending decisions. Rebuild the worker image
with `./build-worker.sh` to install the tool. For an older job already blocked
without a recorded question, requeue it on the updated worker to ask again.

Upgrade Delivery first, then rebuild the worker image, daemon and API together.
Stop older queue writers before upgrading. Existing unanswered questions are
imported. Old answers with no known question have null question and request
attempt. Jobs already done or awaiting review archive those answers. Other
legacy answers remain pending until acknowledged. Keep a backup before
downgrading because older binaries cannot preserve decision history.

Run the daemon in the foreground under a service manager. SIGTERM and SIGINT
stop dispatch and drain the current job when sent to the daemon process.
Under systemd, use `KillMode=mixed` and give `TimeoutStopSec` enough time for
the worker and its cleanup. On restart, the daemon looks up interrupted work. It resumes saved
questions, verified outputs and unfinished exports. If the last execution
was running without a confirmed outcome, inspect logs, retained locks and
Docker state before using `pipeline-daemon requeue JOB_ID`.

Use `pipeline-daemon cancel JOB_ID` to request cancellation. The built-in
supervisor checks for cancellation before starting Docker and stops an active
worker by its recorded container ID. A request may race with completion.
Check job status and the execution release receipt before reusing resources.
Custom supervisors must watch `PIPELINE_CANCEL_FILE` and report cancellation
after stopping the writer. See [recovery](docs/architecture/durable-execution.md).

### Diagnosing a stopped attempt

Run `pipeline-daemon status JOB_ID` to see `detail` and `attempt_history`.
For example, inspect just the most recent dispatch with

```sh
target/release/pipeline-daemon status 1 | jq '.[0] | {state, detail, latest: .attempt_history[-1]}'
```

Each attempt records its number, outcome, stage, reason, recovery guidance,
whether the worker requested operator input, and a short event log. The
`last_checkpoint` field is the last worker milestone reported.
`last_task_commit` is the most recent Scaffold ledger checkpoint observed
after Delivery, or null when unavailable. It does not authorize publication.
Use the current job state to choose between answering and requeueing.
The HTTP status endpoints include `last_attempt` and omit operator answers.

The daemon saves up to 32 diagnostic events plus the outcome per attempt
in the queue, atomically with the state transition. Requeueing retains them.
Older attempts have no backfilled log. A daemon crash before that write
leaves only an interruption record on recovery. Rebuild the worker image and
host binaries together to enable [execution event reporting](docs/architecture/execution-events.md).

Only known events and recognized failure descriptions are retained in the log.
Messages inferred from worker output are hints. If the cause is unknown,
inspect the daemon terminal or service journal for the original output.
Keep those streams private. They can contain sensitive data, as can the
decision history and input questions.

Use `submit OWNER/REPO BASE REFERENCE --publish true` to require a PR or
`--publish false` for an implementation only. API submissions accept an optional
boolean `publish`. If omitted, the daemon records its default at first claim.
Setting `PIPELINE_PUBLISH=0` also prevents an existing PR obligation from
publishing until re-enabled. An implementation-only job finishes after artifact
verification without contacting GitHub for PR discovery.

A matching [publication receipt](docs/architecture/publication-target.md)
completes the job. Open PRs have `monitoring: true` and stay protected against
duplicate submissions. The daemon checks them every `PIPELINE_REVIEW_POLL_MS`
(60000 by default) using the host's `gh` login. Review feedback creates a new
job with the same `delivery_id` and workspace. Follow `parent_job` to the
previous result. Existing `awaiting_review` jobs without a receipt retain the
legacy revision path.

The [review policy](docs/architecture/review-policy.md) checks write access separately for each repository. Only change requests and inline
review comments from eligible authors start a revision. The daemon's own
comments are ignored. The revision run pushes a fast-forward commit to the PR
branch and records its own receipt. Reviewers may push commits too.
If the branch has diverged from the last checked commit, the job blocks. Each delivery
gets `PIPELINE_REVISION_LIMIT` revision rounds (default 3, up to 20). After that,
the job waits in `awaiting_input` with the pending feedback. An operator answer
starts a fresh round budget.

To see how a job's PR feedback is being handled, run
`pipeline-daemon reviews JOB_ID`. It shows the round count, the pending feedback,
and each review or comment on the PR with its status: `pending`, `handled`, or
ignored, with the reason.

`pipeline-daemon run --once` processes at most one queued job. Set
`PIPELINE_DAEMON_POLL_MS` to change the idle poll interval (2,000 ms by default).
Submit jobs explicitly through the CLI or the submission API. Linear polling
and webhooks are future work.

### Control endpoints

All endpoints need `Authorization: Bearer $PIPELINE_API_TOKEN`.

| Method and path | Purpose |
| --- | --- |
| `GET /v1/jobs?state=awaiting_input` | Jobs, optionally filtered by state. |
| `GET /v1/jobs/{id}` | One job's status. |
| `GET /v1/jobs/{id}/decisions` | Read full decision history, including answer text, with the API bearer token. |
| `POST /v1/jobs/{id}/answer` | Answer a question (`{"answer": "..."}`). |
| `POST /v1/jobs/{id}/feedback` | Direct feedback while a PR is open (`{"feedback": "..."}`). |
| `GET /v1/jobs/{id}/feedback` | Pending feedback and the review item keys already handled. |
| `POST /v1/jobs/{id}/cancel` | Request cancellation. Check status separately for the terminal outcome. |
| `POST /v1/jobs/{id}/requeue` | Requeue a blocked job. Returns 409 for any other state. |
| `GET /v1/events?after=ID&limit=N` | Notification events after a cursor, oldest first. Limit 1–500, default 100. Use `next` as the following cursor. |

Events stay in the log after delivery so the feed can return them. The log keeps the newest
1,000 delivered events. Undelivered events are never pruned.

### Feedback sources

Feedback for a job from every source goes into one inbox, and a revision run receives all
pending items together. Each item records its source and author.

- **GitHub:** review comments and reviews on the job's pull request. Only authors with write
  access count, and the daemon's own comments are ignored.
- **Direct:** an operator sends feedback while the pull request is open, with
  `pipeline-daemon feedback JOB_ID 'TEXT'` or `POST /v1/jobs/{id}/feedback` with
  `{"feedback": "..."}`. Feedback is refused while a run is active. Direct input uses the same
  revision limit as review comments.

Slack thread replies are planned as a third source. They need a Slack bot token and an inbound
endpoint, so they are not included yet.

### Work sources

The [work source and intake flow](docs/architecture/work-source.md) captures the
problem on the first successful claim. Both the CLI and API submit references.
The daemon saves the requirements before dispatch. Retries, operator answers
and review revisions reuse that snapshot even if the original changes.

- `linear` is the default. The daemon reads the issue title and description
  with a read-only `LINEAR_API_KEY`. Comments and attachments are excluded.
- `text` reads `PIPELINE_TEXT_SOURCE_DIR/REFERENCE.md` on the daemon host.
  Supply a regular UTF-8 file of at most 64 KiB. References such as
  `cache-spec` must not resemble a Linear ID because both sources share
  branch and directory names.

```sh
pipeline-daemon submit OWNER/REPO BASE SA-123
pipeline-daemon submit OWNER/REPO BASE cache-spec --source text
```

The API accepts an optional `"source"` field. Configure source access on
the daemon or standalone worker host. Standalone runs reuse the requirements
in the retained workspace. Protect the queue and workspaces as sensitive data.

**Upgrade together.** The API, daemon, supervisor and worker image share the
new snapshot contract. Older jobs capture on the next claim. Legacy checkouts
without saved requirements need a fresh workspace. See the
[upgrade steps](docs/architecture/work-source.md#upgrade).

### Slack notifications

Set `PIPELINE_SLACK_WEBHOOK_URL` to an incoming webhook URL (https only) to receive a
Slack message when a job needs an answer, is blocked, opens a PR, or finishes. The
daemon records each event in the queue and keeps it until Slack accepts it. The
[notification delivery service](docs/architecture/notification-delivery.md)
schedules retries from each failed send, starting at 10 seconds and backing
off to five minutes. Without a webhook, pending events remain in the feed
and are marked delivered without sending.

Model output in messages is escaped and quoted. The webhook URL is a secret: it is
never printed, and errors report only the HTTP status.

### Submit a ticket remotely

Run the API as a second service using the same absolute
`PIPELINE_DAEMON_STATE` as the daemon. The API needs access to the queue
directory and Git. The worker credentials stay in the daemon's environment.

```sh
export PIPELINE_DAEMON_STATE=/var/lib/pipeline-daemon/queue
export PIPELINE_API_TARGETS='OWNER/REPO@main,OWNER/OTHER@release'
# Provide PIPELINE_API_TOKEN through your service manager or secret store.
target/release/pipeline-api
```

Generate a dedicated random bearer token, for example with
`openssl rand -hex 32`, and give it to authorized submitters. Each token holder
can submit jobs for any configured repository and base branch pair.

The API listens on `127.0.0.1:8787` by default. You can set
`PIPELINE_API_BIND` to another loopback address and port. For remote access,
route `/v1/jobs` through an HTTPS reverse proxy on the server. Have the proxy
forward the Authorization header and apply its connection and rate limits.

```sh
curl --fail-with-body https://pipeline.example.com/v1/jobs \
  -H "Authorization: Bearer ${PIPELINE_API_TOKEN}" \
  -H 'Content-Type: application/json' \
  --data '{"repository":"OWNER/REPO","base":"main","ticket":"SA-124","source":"linear"}'
```

A web client can include an optional `config` object in the same request.
The API accepts the settings directly and rejects file paths, invalid
settings and explicit `null`. The entire submission body is limited to 4 KiB.

```json
{
  "repository": "OWNER/REPO",
  "base": "main",
  "ticket": "SA-125",
  "config": {
    "version": 1,
    "tools": { "node": { "version": "22", "install": "npm-ci" } },
    "services": {
      "postgres": { "type": "postgres", "version": 16, "database": "app_test" }
    }
  }
}
```

A successful request returns HTTP 202 with the persistent job ID and
`"state":"queued"`. HTTP 409 means an unfinished job already exists for the
same repository and ticket. Use `pipeline-daemon status JOB_ID` on the server to check
progress. HTTP submission uses the same queue and processing order as the CLI.

Check queue status over the same API with the same bearer token. Both routes
are read-only and omit operator answers:

```sh
curl --fail-with-body https://pipeline.example.com/v1/jobs \
  -H "Authorization: Bearer ${PIPELINE_API_TOKEN}"
curl --fail-with-body https://pipeline.example.com/v1/jobs/124 \
  -H "Authorization: Bearer ${PIPELINE_API_TOKEN}"
```

`GET /v1/jobs` returns `{"jobs": [...]}` in queue order. `GET /v1/jobs/{id}`
returns one job, or HTTP 404 if it does not exist. Each job includes `id`,
`repository`, `base`, `ticket`, `source`, `state`, `attempts`, and `detail`. A job in
`awaiting_input` has the model's question in `detail`.

Answer a question with `POST /v1/jobs/{id}/answer`. The body is a JSON object
with an optional numeric `decision_id` matching `pending_input` and a non-empty
`answer` string of at most 8 KiB. The request must use
`Content-Type: application/json`. A successful answer returns HTTP 200 with
`"state":"queued"`, and the job is retried with the answer. Responses:

- 404: no job has that ID.
- 409: the job is not `awaiting_input`, or the supplied question ID is stale.
- 400: the body is malformed, has unknown fields, or the answer is empty or too long.

```sh
curl --fail-with-body https://pipeline.example.com/v1/jobs/124/answer \
  -H "Authorization: Bearer ${PIPELINE_API_TOKEN}" \
  -H 'Content-Type: application/json' \
  --data '{"answer":"Use the release branch."}'
```

The CLI command `pipeline-daemon answer JOB_ID TEXT` does the same thing on the server.
