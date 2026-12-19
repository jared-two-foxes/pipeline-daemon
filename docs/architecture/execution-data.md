# Execution Service data flows

Design proposal · [Service boundaries](execution-service.md) · [Daemon loop](daemon-loop.md) · [Current communication mechanisms](current/05-contracts.md)

The daemon submits a workload and its constraints. Execution returns a handle, observations and a recoverable result. **The coordinator owns the history of an invocation. The workload owns the meaning of its output.** A caller can resume work without knowing how the adapter stores its progress.

The daemon uses the [durable execution service](durable-execution.md), which calls the [local execution client](execution-client.md) for supervisor dispatch. The [execution host](../../crates/execution-host/src/lib.rs) accepts a workload, workspace and preparation callback. The [in-process contract](../../crates/workload-protocol/src/lib.rs) distinguishes five workload outcomes from invocation errors. The [worker composition root](../../crates/worker/src/composition.rs) constructs the [Delivery Pipeline adapter](../../crates/delivery-adapter/src/lib.rs) and bridges job files and the existing pause convention. The [execution request](execution-request.md), [execution events](execution-events.md) and [execution result](execution-result.md) describe the implemented process handoffs. The following contracts describe a target design. The examples illustrate data shapes without choosing a transport or storage engine.

## 1. From request to result

```mermaid
flowchart TD
    D[Daemon] -->|ExecutionRequest| C[Execution coordinator]
    C -->|Accepted request and confirmed facts| R[(Execution record)]
    C -->|WorkspaceSpec| W[Workspace Manager]
    C -->|Workload input| A[Workload adapter]
    A -->|Declared requirements| C
    C -->|EnvironmentSpec, requirements and policy| E[Environment Manager]
    C -->|Resource limits and isolation| T[Runtime Manager]
    T -->|Runtime handle and liveness| C
    W -->|Leased working directory| X[ExecutionContext]
    E -->|Ready tools and service bindings| X
    C -->|Output writer, events and cancellation| X
    X -->|Within allocated runtime| A
    A -->|Output bytes via writer| S[(Artifact Store)]
    S -->|Immutable references| C
    A -->|Events and workload outcome| C
    C -->|Handle, events and ExecutionResult| D
```

1. **Accept.** Store the immutable request and assign an execution ID before acquiring resources. An identical replay of a dispatch returns the existing execution. Reject different input under the same dispatch ID.
2. **Resolve.** The adapter interprets its input and declares capabilities. The Environment Manager reconciles them with submitted settings and authorized limits. Report conflicts before starting the workload. Record resolved versions and the actual checkout baseline separately from requested values.
3. **Prepare.** Acquire exclusive workspace access and allocate isolated compute. Prepare dependencies, including any authorized setup inside the runtime. Record each resource handle and readiness observation. A live PostgreSQL process alone cannot establish that migrations succeeded.
4. **Invoke.** Pass the adapter its input and a scoped context. The coordinator retains the runtime handle for supervision. The workload receives only the capabilities it needs.
5. **Preserve and release.** Record the outcome, preserve outputs or resumable state and collect release receipts from each owner. Report outstanding obligations through status. An independent cleanup retry must never restart the workload.

## 2. What crosses the boundary?

| Type | Producer → consumer | Contents and use |
|---|---|---|
| ExecutionRequest | Daemon → coordinator | Dispatch ID, optional job correlation, workspace and environment specifications, workload kind and input, execution policy. Resume supplies a continuation and new input. |
| WorkspaceSpec | Daemon → Workspace Manager via coordinator | Source repository, requested reference and retention for new work. Resume resolves the retained workspace internally. |
| EnvironmentSpec | Daemon → Environment Manager via coordinator | Submitted tool versions, supporting services and initialization requirements. Policy bounds credentials, network, compute, time and retention. |
| ExecutionContext | Host → workload | Bound working directory, ready dependencies, scoped credential access, output and event writers, cancellation signal. Valid for this invocation. |
| ExecutionRecord | Coordinator → recovery and status handlers | Execution and dispatch IDs, request reference, timestamps, resource associations, observed outcome, preservation state, diagnostics and release receipts. |
| ExecutionEvent | Coordinator → observers | Execution ID, sequence, activity and optional progress or diagnostic reference. Deduplicate by ID and sequence. Query status after gaps. |
| ExecutionResult | Coordinator → daemon | IDs, workload outcome when known, infrastructure incidents, preservation status, artifact or continuation references, diagnostics and cleanup status. |
| ContinuationRef | Coordinator → daemon → coordinator | Opaque reference to a retained execution, workspace and adapter continuation. The daemon supplies it with a fresh dispatch and correlated input. |

### Example initial request

```yaml
dispatch_id: dispatch-1
correlation_id: job-1
workspace:
  source: {type: git, repository: jared-two-foxes/ordna-backend, reference: main}
  retention: persistent
environment:
  tools:
    rust: {version: "1.100.1", components: [rustfmt, clippy]}
  services:
    postgres: {version: "17", migrations: {path: migrations}}
workload:
  type: delivery-pipeline
  input:
    problem: {reference: SA-733, description: "Implement scenario generation"}
policy:
  timeout_seconds: 3600
  network: restricted
  credential_refs: [model-provider]
```

The coordinator routes by workload type. Only the adapter interprets the problem, models and workload-specific continuation. Capture immutable input revisions where possible. A moving branch or live issue reference alone cannot reproduce a run.

## 3. What survives, and who owns it?

| Owner | Retained facts | Lifetime and disposal |
|---|---|---|
| Daemon | Submission snapshot, configuration, dispatch history, question and answer routing, result references | Job history. Keep answers until application is acknowledged. |
| Coordinator | Accepted requests, execution records, continuation mappings and unresolved effects | Execution history. Preserve outstanding obligations across restarts. |
| Workspace Manager | Identity, baseline, checkout, uncommitted edits and lease status | Across executions under retention policy. Release the writer lease only after confirming writers stopped. |
| Environment Manager | Resolved specification, observed versions, migration results and service handles | Keep preparation evidence with execution history. Recreate disposable services only when required state is reproducible. |
| Runtime Manager | Compute allocation, process status and removal receipt | Processes and temporary files normally end with the invocation. Retain evidence until release is confirmed. |
| Credential Provider | Credential material and access policy | Issue short-lived bindings. Exclude secrets from snapshots, logs and artifacts. |
| Delivery Pipeline and Scaffold | Delivery owns implementation decisions and validation meaning. Scaffold owns design, task graph and checkpoint associations. | Delivery lifetime. Workspace storage preserves these records without interpreting them. |
| Artifact Store | Immutable bytes, digest, size, kind and retention metadata | Independent of compute and workspace. Keep referenced outputs available for authorized consumers. |
| Publisher | Publication attempts and receipts | Publication history. Resolve the artifact reference directly when publication is requested. |

The coordinator records references to resources and copies of confirmed observations. Resource owners remain authoritative for live status. Retention durations and cross-host restoration guarantees remain open.

## 4. Interpreting outputs

Progress and heartbeats support observation. A result carries the confirmed decision. Artifacts carry the material output, such as a Git bundle, evidence or a diagnostic report.

| Workload outcome | Caller action |
|---|---|
| Completed | Consume the typed output once required artifacts are durable. Publication also requires authorization. |
| NeedsInput | Route the question by ID. Resume using the continuation after the answer arrives. |
| Blocked | Surface the cause and permitted recovery options. |
| Failed | Record the definitive failure and diagnostics. |
| Cancelled | Record confirmed termination. Preserve any effects that already occurred. |

Track **workload outcome, preservation and cleanup independently**. A provisioning error before launch leaves the workload unstarted. Lost contact after launch leaves the outcome unknown. Look up the existing execution before considering another invocation. If export fails after successful validation, retry export against the same verified revision. If cleanup fails after export, preserve the successful result and keep affected capacity reserved.

## 5. SA-733 across two executions

This hypothetical trace follows one job, delivery and workspace through two distinct dispatches.

```mermaid
sequenceDiagram
    participant D as Daemon
    participant E as Execution Service
    participant W as Workspace Manager
    participant P as Delivery adapter
    participant S as Artifact Store
    D->>E: dispatch-1 with captured problem
    E->>W: Acquire W1
    E->>P: Run in R1
    P-->>E: Q1 asking which fixtures to create
    E->>W: Preserve W1 and release writer
    E->>E: Save continuation C1 and release R1
    E-->>D: execution-1 needs input Q1, C1
    D->>E: dispatch-2 with C1 and answer to Q1
    E->>W: Reacquire W1
    E->>P: Resume same delivery in R2
    P->>S: Store bundle and evidence
    S-->>E: Confirm artifact references
    P-->>E: Completed with verified head
    E->>E: Record result and release resources
    E-->>D: execution-2 completed with artifact references
```

### Resume request

```yaml
dispatch_id: dispatch-2
continuation: C1
input:
  answers:
    - question_id: Q1
      answer: "Create two users and one client."
```

Resolve C1 under the caller's authorization. Check that Q1 is pending and the workspace can be reacquired. Record the new request against the original snapshot. Reject stale or concurrent use and report expired state explicitly. Replaying dispatch-2 returns execution-2 even after the continuation has been consumed.

### Result after resume

```yaml
execution_id: execution-2
dispatch_id: dispatch-2
outcome:
  type: completed
  output:
    type: delivery-pipeline
    delivery_id: delivery-733
    revision: 3
    baseline: a8d99ec4
    head: fa64a5af
preservation: confirmed
artifacts:
  - {id: artifact-456, kind: git-bundle}
  - {id: artifact-457, kind: validation-evidence}
cleanup: complete
```

Commit IDs are abbreviated for illustration. Bind real evidence and exported content to the exact revision and full commit identity. The daemon can now pass the references to the Publisher without reopening W1 or interpreting Scaffold state.
