# Linear ticket worker

A standalone Rust prototype that runs one Linear ticket through Pi in Docker. The Rust supervisor keeps a checkout and Scaffold state per ticket, and can publish the checked commit as a draft PR. The worker loads the existing `init-feature` and `feature-delivery` skills from a pinned delivery-pipeline revision. A small Node adapter calls delivery-pipeline's existing evidence verifier.

## Try one ticket

Use a Linux host with Rust, Git, Docker and GNU `timeout`. Run from the root of this repository.

```sh
docker build -t linear-ticket-worker .
cargo run --locked -- run OWNER/REPO main SA-123 PROVIDER/MODEL
```

Export a read-only `LINEAR_API_KEY` and the keys for the selected Pi and independent review providers. The launcher forwards `ANTHROPIC_API_KEY`, `OPENAI_API_KEY`, and `OPENCODE_API_KEY` when set. Authenticate host Git for private clones. For optional publication, authenticate host Git and `gh`, then append `--publish`. GitHub write credentials stay on the host.

### Choose the models

```sh
export IMPLEMENTATION_MODEL='PI-PROVIDER/IMPLEMENTATION-MODEL'
export REVIEW_MODEL='REVIEW-PROVIDER/REVIEW-MODEL'
cargo run --locked -- run OWNER/REPO main SA-123
```

`IMPLEMENTATION_MODEL` selects the Pi model for `feature-delivery`. The optional positional Pi model selects the design model and is also the implementation fallback when the environment variable is unset. When only the environment variable is supplied, both phases use it.

`REVIEW_MODEL` sets the default for independent reviews. For new task reviews, the worker routes nonempty review requirements to this model. Delivery-pipeline can still use an explicit tool-level selection or a retained model on a continuation. When the environment variable is unset, the existing review defaults and routing apply. Set the keys for both providers before running.

To retry incomplete task reviews with stronger models, set `REVIEW_ESCALATION_MODELS` to a comma-separated list of up to five fallback models, in order:

```sh
export REVIEW_MODEL=opencode/gpt-6-luna
export REVIEW_ESCALATION_MODELS=opencode/gpt-6.2-sol,opencode/gpt-6.2-astra
```

The chain is used when delivery-pipeline starts a continuation after an eligible incomplete review, such as a review that exhausted its budget. Completed verdicts and infrastructure failures do not trigger escalation. An explicit tool chain or the chain saved in the task receipt takes precedence. Rebuild the worker image after updating. The bundled image applies a small compatibility patch to expose this setting to task reviews in the pinned delivery-pipeline revision.

Use a small ticket with clear acceptance criteria and a target repository you trust to build and test. The container can access the network, and its build and test processes can see the worker's model and Linear credentials. For target-specific dependencies, use a derived image and set `TICKET_WORKER_IMAGE`.

## Inspect and retry

The default job directory is `.ticket-worker/OWNER/REPO/LINEAR-ID/`. It contains the dedicated checkout and, on a passed run, `result.json` and `checked.bundle`. Use `TICKET_WORKER_STATE` to choose a different root. The default worker timeout is one hour. Set `TICKET_WORKER_TIMEOUT` in seconds to override it.

Repeat the same command to resume from persisted Scaffold state or to reuse a current passing result. Stop and inspect a blocked run before changing scope or baseline. If cleanup cannot confirm the container has stopped, it keeps the lock and any recorded `cid`. Before removing the lock, verify in Docker that no worker is still using the checkout. If the container ID is unavailable, inspect containers for the job directory bind mount. A failed invocation may retain an older bundle for inspection. Use the exit status and the current `result.json` to identify a successful run.

Use `--publish` to exercise draft PR creation. A retry reuses an existing PR for the same branch, base, and commit. A remote branch at another commit blocks publication.

## Run the queue on a dedicated server

Build the worker on a Linux server with its normal Docker setup. The queue
runner also requires Node.js 24 and util-linux `flock`. Configure the worker
credentials and model settings in the service environment.

```sh
cargo build --locked --release
export PIPELINE_DAEMON_DB=/var/lib/pipeline-daemon/queue.sqlite
export TICKET_WORKER_STATE=/var/lib/pipeline-daemon/jobs
export IMPLEMENTATION_MODEL='PI-PROVIDER/IMPLEMENTATION-MODEL'

scripts/pipeline-daemon submit OWNER/REPO main SA-123
scripts/pipeline-daemon status
scripts/pipeline-daemon run
```

Use a persistent local disk for the queue and worker state. Run the queue in
the foreground under a service manager. A single daemon dispatches one ticket
at a time, and the Rust supervisor owns checkout reuse, container timeouts,
cleanup and result verification. The queue marks a ticket done when the
supervisor reports success. Daemon dispatch does not pass the worker's
`--publish` flag.

SIGTERM stops dispatch and drains the current job when sent to the daemon
process. Allow enough time for the worker to complete or hit its own timeout.
After a failure or daemon interruption, the job is blocked. Inspect the
worker's logs, checkout and Docker state before requeueing with
`scripts/pipeline-daemon requeue JOB_ID`. The queue accepts one unfinished job
per repository and ticket. `run --once` handles at most one queued job.
`PIPELINE_DAEMON_POLL_MS` sets the idle polling interval (2,000 ms by default),
and `PIPELINE_DAEMON_WORKER` optionally selects an absolute path to a different
build of the worker executable.

Tickets are submitted explicitly. Linear polling and webhooks are future work.
