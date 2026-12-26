# Run one isolated delivery

Use a trusted Linux checkout and a trusted target. This runs the actual daemon
once. It can spend model credits, clone private code and execute repository
commands with network access and model credentials. Publication is disabled
on submission and at runtime. Each invocation has a new queue and workspace.
No API server or persistent scheduler is needed.

## Prepare the machine

Install Git, curl, Bash, Python 3.9+, a C build toolchain, Rust 1.89+ with
Cargo (or rustup), and a working local Docker engine. On Debian with Docker
and rustup already installed, the remaining packages can be installed with
`sudo apt-get install -y git curl bash python3 build-essential pkg-config libssl-dev`.
Run from the daemon repository root.

```sh
./integration/setup.sh
```

Setup builds locked release binaries and the worker image with the existing
build script. Set `DELIVERY_REV` to a full delivery-pipeline SHA for a repeatable
checkout. The default follows main. Set `TICKET_WORKER_IMAGE` consistently at
setup and runtime to override the integration tag. The 2048 MiB free space
guard is a warning threshold enforced before building and before a run.
Override with `INTEGRATION_MIN_FREE_MB`. Allow considerably more space for
Rust, image layers, Docker storage and the target build. Check `docker system df`
and the filesystem backing Docker separately.

## Codex Cloud

Use a dedicated environment with this repository, enough storage and a
local Docker engine. Use the setup command above in the environment setup
script after installing the prerequisites. Check that the image still exists
in the task session. Rebuild if the environment does not preserve Docker layers.
Allow outbound access for the dependencies in the [Dockerfile](../Dockerfile),
GitHub and the target's package registries. The worker needs provider access
from inside Docker. A host proxy or Codex sign-in alone may be insufficient.

Supply runtime variables through the environment's credential controls.
The harness starts the daemon in a private directory and does not load a
repository .env. Never put keys in prompts, checked-in manifests or images.

- Set `IMPLEMENTATION_MODEL` and `REVIEW_MODEL` to provider/model identifiers.
  The harness checks `openai`, `anthropic` and `opencode` against
  `OPENAI_API_KEY`, `ANTHROPIC_API_KEY` and `OPENCODE_API_KEY` respectively.
  Only expose keys needed for this run. Use short-lived scoped credentials.
- Configure noninteractive host Git for private GitHub repositories.
  Supply a read-only `LINEAR_API_KEY` for Linear tickets.
- If runtime secrets or working bind mounts are unavailable, use another
  configured Linux host. Keep the same CLI and manifest.

## Run

Edit [the Rust example](configs/rust.yml) to match the target. It only
selects a toolchain. Add the target's [checks, services and approval
policy](../README.md#worker-tools-and-services) when needed. The supplied
manifest replaces repository configuration for the job.

```sh
./integration/run-ticket.sh --repo OWNER/REPO --base main --ticket SA-733 \
    --config integration/configs/rust.yml --preflight-only
```

Preflight checks storage, binaries, key presence, the remote branch, image,
worker mount writes and endpoint reachability. It makes no model request
and cannot verify quota, key validity or model access. The daemon validates
the manifest at submission. A rootless engine may map the worker UID to a
different host user. On a mount failure inspect daemon.log and use a compatible
Docker host rather than relaxing checkout permissions.

Remove `--preflight-only` to submit. To test without Linear, set
`PIPELINE_TEXT_SOURCE_DIR` to an absolute directory containing a trusted
`fixture.md` and pass `--source text --ticket fixture`. This still uses real
models. For a local test without network calls or model costs, run
`cargo build --locked -p pipeline-daemon && python3 integration/test_harness.py`.
The test uses a real queue and simulated Git remote, Docker and supervisor.
It also checks successful status handling with a CLI fixture.

## Inspect results

The command prints the report path. Use `--results DIR` to change the parent
from `~/.pipeline-integration`. Choose a private location outside the checkout
and Docker build context. Keep the whole directory private. Logs, questions,
artifacts and metrics may include sensitive or untrusted worker output.

- Exit 0 means the requested preflight passed or the daemon exited successfully
  with job state `done`. Exit 1 means an incomplete delivery. Exit 2 indicates
  setup, submission or reporting failure.
- `report.json` includes elapsed time, daemon run time, host child CPU time,
  log size, image ID, observed branch tip, models, status, attempt checkpoints,
  output references and available delivery metrics. The branch may advance
  between preflight and checkout. Host CPU excludes Docker workloads. Empty
  metrics mean no readable engine report was seen. Metrics never grant success.
- `daemon.log` captures diagnostics. `status.json` retains the daemon response.
  Preserve the directory before discarding a Cloud session. To inspect an
  existing job, export `PIPELINE_DAEMON_STATE` and `TICKET_WORKER_STATE` as
  the absolute queue and jobs subdirectories and use the daemon's
  [operator commands](../README.md#inspect-and-retry) with the same image,
  credentials and `PIPELINE_PUBLISH=0`. Rerunning the harness creates a new job.

Suggested Codex prompt

> Use the integration harness to preflight OWNER/REPO on main for SA-733 with
> integration/configs/rust.yml. If it passes, execute once with publication
> disabled. Report the outcome, timings, checkpoints and available process
> counts. Summarize any blocker without exposing private logs. Leave human
> decisions and retries pending.
