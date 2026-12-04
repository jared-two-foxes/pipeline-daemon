# Linear ticket worker

A standalone Rust prototype that runs one Linear ticket through Pi in Docker. The Rust supervisor keeps a checkout and Scaffold state per ticket, and can publish the checked commit as a draft PR. The worker loads the existing `init-feature` and `feature-delivery` skills from a pinned delivery-pipeline revision. A small Node adapter calls delivery-pipeline's existing evidence verifier.

## Try one ticket

Use a Linux host with Rust, Git, Docker and GNU `timeout`. Run from the root of this repository.

```sh
docker build -t linear-ticket-worker .
cargo run --locked -- run OWNER/REPO main SA-123 PROVIDER/MODEL
```

Export a read-only `LINEAR_API_KEY` and the keys for the selected Pi and independent review providers. The launcher forwards `ANTHROPIC_API_KEY`, `OPENAI_API_KEY`, and `OPENCODE_API_KEY` when set. Authenticate host Git for private clones. For optional publication, authenticate host Git and `gh`, then append `--publish`. GitHub write credentials stay on the host.

Use a small ticket with clear acceptance criteria and a target repository you trust to build and test. The container can access the network, and its build and test processes can see the worker's model and Linear credentials. For target-specific dependencies, use a derived image and set `TICKET_WORKER_IMAGE`.

## Inspect and retry

The default job directory is `.ticket-worker/OWNER/REPO/LINEAR-ID/`. It contains the dedicated checkout and, on a passed run, `result.json` and `checked.bundle`. Use `TICKET_WORKER_STATE` to choose a different root. The default worker timeout is one hour. Set `TICKET_WORKER_TIMEOUT` in seconds to override it.

Repeat the same command to resume from persisted Scaffold state or to reuse a current passing result. Stop and inspect a blocked run before changing scope or baseline. If cleanup cannot confirm the container has stopped, it keeps the lock and any recorded `cid`. Before removing the lock, verify in Docker that no worker is still using the checkout. If the container ID is unavailable, inspect containers for the job directory bind mount. A failed invocation may retain an older bundle for inspection. Use the exit status and the current `result.json` to identify a successful run.

Use `--publish` to exercise draft PR creation. A retry reuses an existing PR for the same branch, base, and commit. A remote branch at another commit blocks publication. This prototype uses explicit manual dispatch. It has no background poller or webhook endpoint.
