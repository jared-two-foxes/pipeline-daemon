# 01 · Components and trust boundaries

[Atlas](README.md) / [Next · Data flows](02-flows.md)

There are two nested loops. The daemon schedules a ticket and waits for a worker process. Inside the worker, Pi invokes Delivery repeatedly to advance tasks. Conductor runs a finite command list within a Delivery operation. A daemon attempt can contain many task attempts.

## Responsibility map

| Component and location | Responsibility and output | Boundary of authority |
|---|---|---|
| CLI and HTTP API · host services | Authenticate where applicable, validate submissions, read status, submit decisions and feedback via queue operations | An accepted submission establishes a queue record. It says nothing about Git availability or feasibility. |
| Pipeline Core · Rust library | Shared configuration, input contracts, queue locking, state changes, attempt diagnostics and event retention | Both CLI and API can mutate the same queue. No daemon RPC is required. |
| Daemon · host process | Claims jobs, dispatches one supervisor synchronously, interprets results, polls PRs, delivers alerts | Owns scheduling and job disposition. It does not run application checks itself. |
| Supervisor · host mode of `linear-ticket-worker` | Resolve source and settings, lock and prepare checkout, start services and worker, clean up, verify bundle, optionally push and open PR | Holds host Git and GitHub access. Delegates semantic checks to the worker. |
| Docker and service runtime | Create worker container and optional PostgreSQL 16 service on a dedicated bridge per attempt | Service readiness proves connectivity. Migration success is a separate worker operation. |
| Worker · container mode of the same binary | Provision tools, run configured SQLx migrations, choose skills, reconcile answers, invoke bridge, package result | Reads feature state to choose a stage. A successful Pi exit alone does not authorize a bundle. |
| Pi and worker extension · container | Host reasoning, expand skills, call tools, wait for live tool readiness, capture an operator question | Model selects operations. The extension exposes one fixed question destination. |
| Delivery Pipeline · JavaScript through MCP | Validate contracts, bind work to tasks, assemble operation lists, evaluate retry policy, authenticate evidence and coordinate checkpoints | Determines applicability of evidence. Depends on Scaffold for persisted feature state. |
| Scaffold · Python CLI | Validate feature and issue transitions, track design, requirements, dependency graph, validation history and artifacts | Records supplied evidence and associations. Ledger integrity alone cannot prove a test ran. |
| Conductor · Rust CLI | Execute commands in order with exit codes or success evaluators, retain logs and command results | Stops on failure. Delivery chooses the list and interprets its meaning. |
| Executor · Rust CLI | Apply ordered operations to a Git working tree, report success and operation counts | Earlier operations may survive failure. Does not choose recovery or authorize commits. |
| Project tools and PostgreSQL | Build, format and test against provisioned resources | Results become evidence through Delivery. A successful focused test covers only its own scope. |
| Review · Rust CLI and model | Assess changes against supplied context and obligations with bounded read-only tools | May request changes or return an indeterminate result. GitHub human review is a later process. |
| Worker verification bridge · Node | Load Delivery internals, inspect retained decisions and checkpoints, verify evidence and emit JSON | Maintained in the daemon repository, executed inside the Delivery installation. |
| Git and GitHub | Local branch, commit graph and bundles, remote refs, PRs, reviews and permissions | A local commit, remote branch, open PR and merge are four different facts. |
| Linear, text source and Slack | Linear supplies issue data, local files supply alternative requirements, Slack receives optional notifications | Text is read by the host. Linear is queried through the agent integration. Slack delivery does not decide job success. |

## Execution and trust

```mermaid
flowchart TB
    subgraph Host["Host authority"]
      D[Daemon] --> S[Supervisor]
      S --> G[Host Git and gh]
      S --> X["Job directory"]
    end
    subgraph Worker["Worker container"]
      W[Rust worker] --> P[Pi]
      P --> M[Delivery MCP]
      M --> F[Scaffold CLI]
      M --> C[Conductor]
      C --> J[Delivery stage wrappers]
      J --> E[Executor]
      J --> T[Project tools]
      J --> R[Review CLI]
      W --> V[Node verifier]
    end
    S -->|Docker run| W
    X <-->|Writable bind mount| W
    S -->|Create and clean| DB[(PostgreSQL)]
    T -->|DATABASE_URL| DB
    P --> Providers[Model providers]
    R --> Providers
    G --> GH[GitHub]
```

The supervisor drops container capabilities, sets no-new-privileges, limits PIDs and uses the host UID/GID. GitHub publication credentials stay on the host in the intended configuration. The worker receives selected model credentials and the Linear key when needed. Project processes share the worker environment and network access. The repository must therefore be trusted to build and test.

The job directory is mounted writable at `/job`, including metadata alongside the checkout. The host fetches the branch from the returned bundle into a temporary bare repository and checks its head and ancestry. It does not independently re-execute the checks. Component separation inside the worker is a process boundary, not a separate security sandbox for each tool.

The API and daemon share queue state. The source of a question can be model output, and its text can reach status, history, logs and Slack. Treat those surfaces as sensitive. Answers have a dedicated history interface and are omitted from ordinary status views.

**Source anchors** · [Host dispatch](https://github.com/jared-two-foxes/pipeline-daemon/blob/f1543bea37c8cac69d4d0a38a1af4954cf384e1e/crates/daemon/src/main.rs#L94-L182) · [Docker boundary](https://github.com/jared-two-foxes/pipeline-daemon/blob/f1543bea37c8cac69d4d0a38a1af4954cf384e1e/crates/worker/src/supervisor.rs#L234-L335) · [Stage assembly](https://github.com/jared-two-foxes/delivery-pipeline/blob/0984ecb66a9ad20600e2ce09a7df69f423bc3740/src/tools/execute-and-review/pipeline.mjs#L475-L550) · [Dependency map](06-dependencies.md)
