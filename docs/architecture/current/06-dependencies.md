# 06 · Repository dependencies and source index

[Atlas](README.md) / [Previous · Contracts](05-contracts.md)

## Revision register

These are the source snapshots inspected for Phase 1. The daemon and Delivery checkouts were compared with the fetched main branches. The four supporting repositories were read at their default-branch heads. Links identify source versions, not a certified compatible release or the contents of a particular production image.

| Repository | Revision | Primary evidence |
|---|---|---|
| [pipeline-daemon](https://github.com/jared-two-foxes/pipeline-daemon/tree/f1543bea37c8cac69d4d0a38a1af4954cf384e1e) | `f1543be` | Rust queue, worker, supervisor, API, Docker build, Node bridge and Pi extension |
| [delivery-pipeline](https://github.com/jared-two-foxes/delivery-pipeline/tree/0984ecb66a9ad20600e2ce09a7df69f423bc3740) | `0984ecb` | Skill instructions, Pi registration, MCP, evidence handling, command assembly and feature checks |
| [scaffold](https://github.com/jared-two-foxes/scaffold/tree/75807fe911bac9e2e715c19bdc2b6035a1c5bae2) | `75807fe` | Python CLI, issue lifecycle, ledger, validation associations |
| [conductor](https://github.com/jared-two-foxes/conductor/tree/8d1805d0ddc3601e95e9baa4d9cb343eda8fa234) | `8d1805d` | Ordered command protocol, evaluators, logs and exit codes |
| [executor](https://github.com/jared-two-foxes/executor/tree/23e02c35ac3e2ad2fe97f792e111dd284f65f02c) | `23e02c3` | Operations input, partial application and outcomes |
| [review](https://github.com/jared-two-foxes/review/tree/7ce91845cbb9d043c76b03b1df323d172e4b82b5) | `7ce9184` | Review CLI, obligations, bounded inspection and resumption |

## Dependency direction

An arrow points from a consumer to something it requires. Dotted arrows are build or packaging dependencies. Conductor executes caller-selected programs and has no compiled dependency on Executor or Review.

```mermaid
flowchart TD
    Build[Worker Dockerfile] -.-> Pi[Pi runtime]
    Build -.-> D[Delivery Pipeline]
    Build -.-> S[Scaffold]
    Build -.-> C[Conductor]
    Build -.-> E[Executor]
    Build -.-> R[Review]
    H[Daemon and supervisor] --> Core[Pipeline Core]
    H --> W[Container worker]
    W --> Core
    W --> Pi
    W --> B[Daemon verification bridge]
    B -->|Internal imports| D
    Pi -->|Skills and MCP| D
    D -->|CLI and ledger contract| S
    D -->|Command list v2| C
    D -->|Plans operations| E
    D -->|Plans review requests| R
    C -->|Runs supplied commands| Wrappers[Delivery stage programs]
    Wrappers --> E
    Wrappers --> R
    Wrappers --> Tools[Application tools and Git]
```

## Cross-repository change map

| If this changes | Inspect both sides of the boundary |
|---|---|
| Tool names, discovery, schemas or active tools | [Worker extension](https://github.com/jared-two-foxes/pipeline-daemon/blob/f1543bea37c8cac69d4d0a38a1af4954cf384e1e/worker/delivery-ready.js), [Pi registration](https://github.com/jared-two-foxes/delivery-pipeline/blob/0984ecb66a9ad20600e2ce09a7df69f423bc3740/pi/delivery-mcp/index.ts), [Delivery server](https://github.com/jared-two-foxes/delivery-pipeline/blob/0984ecb66a9ad20600e2ce09a7df69f423bc3740/mcp/server.mjs), [tool definitions](https://github.com/jared-two-foxes/delivery-pipeline/blob/0984ecb66a9ad20600e2ce09a7df69f423bc3740/src/tools/execute-and-review/tools.mjs) and [runtime update checks](https://github.com/jared-two-foxes/delivery-pipeline/blob/0984ecb66a9ad20600e2ce09a7df69f423bc3740/src/lib/delivery-state/delivery-context.mjs#L327-L340) |
| Scaffold commands or response shape | [Image launcher](https://github.com/jared-two-foxes/pipeline-daemon/blob/f1543bea37c8cac69d4d0a38a1af4954cf384e1e/worker/scaffold-launcher.py), [Delivery CLI client](https://github.com/jared-two-foxes/delivery-pipeline/blob/0984ecb66a9ad20600e2ce09a7df69f423bc3740/src/lib/scaffold/client.mjs), [Scaffold issue workflow](https://github.com/jared-two-foxes/scaffold/blob/75807fe911bac9e2e715c19bdc2b6035a1c5bae2/src/ticket_pipeline/lib/issue_workflow.py) and [ledger](https://github.com/jared-two-foxes/scaffold/blob/75807fe911bac9e2e715c19bdc2b6035a1c5bae2/src/ticket_pipeline/lib/ledger.py) |
| Validation status, checkpoint or artifact structure | [Worker](https://github.com/jared-two-foxes/pipeline-daemon/blob/f1543bea37c8cac69d4d0a38a1af4954cf384e1e/crates/worker/src/worker.rs), [verification bridge](https://github.com/jared-two-foxes/pipeline-daemon/blob/f1543bea37c8cac69d4d0a38a1af4954cf384e1e/verification.mjs), [feature checks](https://github.com/jared-two-foxes/delivery-pipeline/blob/0984ecb66a9ad20600e2ce09a7df69f423bc3740/src/tools/feature-validation/feature.mjs), [Scaffold validation](https://github.com/jared-two-foxes/scaffold/blob/75807fe911bac9e2e715c19bdc2b6035a1c5bae2/src/ticket_pipeline/lib/feature_validation.py) |
| Command list, evaluator or logging | [Conductor protocol](https://github.com/jared-two-foxes/conductor/blob/8d1805d0ddc3601e95e9baa4d9cb343eda8fa234/README.md#contract), [Delivery client](https://github.com/jared-two-foxes/delivery-pipeline/blob/0984ecb66a9ad20600e2ce09a7df69f423bc3740/src/lib/conductor/client.mjs), [stage wrapper](https://github.com/jared-two-foxes/delivery-pipeline/blob/0984ecb66a9ad20600e2ce09a7df69f423bc3740/src/tools/execute-and-review/command-stage.mjs) and [commit stage](https://github.com/jared-two-foxes/delivery-pipeline/blob/0984ecb66a9ad20600e2ce09a7df69f423bc3740/src/tools/execute-and-review/commit-task.mjs) |
| Operation counts or partial edits | [Executor contract](https://github.com/jared-two-foxes/executor/blob/23e02c35ac3e2ad2fe97f792e111dd284f65f02c/README.md) and [Delivery outcome validation](https://github.com/jared-two-foxes/delivery-pipeline/blob/0984ecb66a9ad20600e2ce09a7df69f423bc3740/src/lib/executor/client.mjs) |
| Review obligations or resumption | [Review CLI](https://github.com/jared-two-foxes/review/blob/7ce91845cbb9d043c76b03b1df323d172e4b82b5/README.md), [request and result validation](https://github.com/jared-two-foxes/delivery-pipeline/blob/0984ecb66a9ad20600e2ce09a7df69f423bc3740/src/lib/review/client.mjs) and [checkpoint eligibility](https://github.com/jared-two-foxes/delivery-pipeline/blob/0984ecb66a9ad20600e2ce09a7df69f423bc3740/src/lib/review/checkpoint.mjs) |
| Publication or feedback | [Bundle and PR handling](https://github.com/jared-two-foxes/pipeline-daemon/blob/f1543bea37c8cac69d4d0a38a1af4954cf384e1e/crates/worker/src/supervisor.rs#L376-L512), [GitHub queries](https://github.com/jared-two-foxes/pipeline-daemon/blob/f1543bea37c8cac69d4d0a38a1af4954cf384e1e/crates/daemon/src/github.rs), [daemon loop](https://github.com/jared-two-foxes/pipeline-daemon/blob/f1543bea37c8cac69d4d0a38a1af4954cf384e1e/crates/daemon/src/main.rs#L269-L355) and [queue](https://github.com/jared-two-foxes/pipeline-daemon/blob/f1543bea37c8cac69d4d0a38a1af4954cf384e1e/crates/pipeline-core/src/queue.rs) |
| Submission, answers and notifications | [HTTP routes](https://github.com/jared-two-foxes/pipeline-daemon/blob/f1543bea37c8cac69d4d0a38a1af4954cf384e1e/crates/api/src/main.rs#L424-L430), [configuration](https://github.com/jared-two-foxes/pipeline-daemon/blob/f1543bea37c8cac69d4d0a38a1af4954cf384e1e/crates/pipeline-core/src/config.rs), [notifications](https://github.com/jared-two-foxes/pipeline-daemon/blob/f1543bea37c8cac69d4d0a38a1af4954cf384e1e/crates/daemon/src/notify.rs) and [retained answers](https://github.com/jared-two-foxes/delivery-pipeline/blob/0984ecb66a9ad20600e2ce09a7df69f423bc3740/src/lib/evidence/operator-decisions.mjs) |

## Build and runtime coupling

[build-worker.sh](https://github.com/jared-two-foxes/pipeline-daemon/blob/f1543bea37c8cac69d4d0a38a1af4954cf384e1e/build-worker.sh) resolves Delivery main or takes an explicit SHA. The [Dockerfile](https://github.com/jared-two-foxes/pipeline-daemon/blob/f1543bea37c8cac69d4d0a38a1af4954cf384e1e/Dockerfile) fetches that revision and copies the daemon bridge into the Delivery root so its relative imports resolve. It also installs the Scaffold launcher and worker Pi extension. Changing an internal Delivery path can therefore break an otherwise unchanged worker.

The image installs Conductor, Executor and Review from Git without explicit revisions, Scaffold from Git, and Pi without an exact version. SQLx CLI is pinned to 0.8.6. Base image tags can move. Docker cache reuse can preserve older layers. The Delivery revision by itself cannot identify all these inputs.

The installed Pi runtime, model providers, GitHub, Linear, Docker, Slack, PostgreSQL and target project are external dependencies. The map describes their observed interfaces. It does not infer their internal designs.

## Evidence checks for future readers

The following tests provide starting points when comparing a later revision with this snapshot.

- [Daemon diagnostics and decision history](https://github.com/jared-two-foxes/pipeline-daemon/blob/f1543bea37c8cac69d4d0a38a1af4954cf384e1e/crates/daemon/tests/diagnostics.rs) cover interrupted work, questions and answers using simulated workers.
- [Worker extension tests](https://github.com/jared-two-foxes/pipeline-daemon/blob/f1543bea37c8cac69d4d0a38a1af4954cf384e1e/worker/delivery-ready.test.mjs) exercise readiness, question publication and unsafe paths.
- [MCP tests](https://github.com/jared-two-foxes/delivery-pipeline/blob/0984ecb66a9ad20600e2ce09a7df69f423bc3740/tests/mcp/server.test.mjs) inspect exposed schemas. [Task integration tests](https://github.com/jared-two-foxes/delivery-pipeline/blob/0984ecb66a9ad20600e2ce09a7df69f423bc3740/tests/delivery/automatic-commit.test.mjs) exercise checkpoints and recovery.
- [Migration smoke test](https://github.com/jared-two-foxes/pipeline-daemon/blob/f1543bea37c8cac69d4d0a38a1af4954cf384e1e/worker/migrations-smoke.sh) covers the disposable database boundary. It stops before actual planning.

Open evidence gaps include the exact image and model request used in the historical incidents, the original retained SA-733 checkout, and whether the reproduced authorization issue has affected any production review. No secrets or private ticket data are required to follow the diagrams.
