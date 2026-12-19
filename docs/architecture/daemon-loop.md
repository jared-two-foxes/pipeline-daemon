# Daemon execution loop

[Acceptance review](acceptance.md) · [Implemented subsystems](daemon-subsystems.md) · [Work source](work-source.md) · [Notification delivery](notification-delivery.md) · [Review policy](review-policy.md) · [Ownership](ownership.md) · [Current flows](current/02-flows.md)

The daemon answers one question each time it wakes up. **Given the submission and the last confirmed outcome, what action is due now?** A job is the daemon's obligation to fulfil a submission. Delivery Pipeline owns the effort to produce the implementation. A job can span several dispatches of the same delivery.

## The loop from the daemon's point of view

```mermaid
flowchart TD
    E[Submission, reply, result, timer or restart] --> Q[Load job and pending action]
    Q --> U{Previous action uncertain?}
    U -->|Yes| L[Ask its owner for status]
    L --> R[Record observation and schedule next wake]
    U -->|No| N{What is due?}
    N -->|Nothing| W[Wait for another event]
    N -->|Implementation| D[Request execution]
    N -->|Human decision| H[Route the question]
    N -->|Publication| P[Request publication of the saved result]
    N -->|Obligations met| F[Close job with receipt]
    D --> R
    H --> R
    P --> R
    R --> W
    F --> W
    W --> E
```

Each request above starts with saving its intent. Acknowledgement may arrive immediately or on a later wake. While one job waits, the daemon can schedule others. A restart uses the same loop.

## Black boxes

The daemon owns submissions, scheduling, dispatch history and the decision to close a job. Its queue holds durable work, its scheduler decides when work is eligible, and its orchestrator chooses one action per wake. These are logical roles within one scheduling policy.

```mermaid
flowchart LR
    W[Work Source] -->|Problem or revision| D[Daemon]
    D <-->|Run and outcome| E[Execution Service]
    D <-->|Question and answer| I[Interaction Gateway]
    D <-->|Result reference and receipt| P[Publisher]
    E -->|Write| A[(Artifact Store)]
    A -->|Read| P
```

| Boundary | Request | Response | Private concerns |
|---|---|---|---|
| Work Source | Source reference or publication to monitor, admission policy | Captured problem or authorized revision with stable source identity | Source formats, polling, permissions and feedback deduplication |
| Execution Service | Dispatch ID, creation key or delivery ID, problem, repository, submitted configuration, policy and optional answer or feedback | Execution handle, health, release status, question, stopped outcome, verified artifact reference or infrastructure failure | Workspace, runtime, delivery invocation and artifact retention |
| Interaction Gateway | Question, approval request or notification with recipient and correlation ID | Routing receipt and separately an authenticated response | UI, transport and message retries |
| Publisher | Publication key, authorized target and verified result reference | Receipt with remote identity and head, rejection or uncertain outcome | Integrity checks, Git operations and remote reconciliation |

The Artifact Store is shared infrastructure. The daemon passes references. Execution preserves the bytes and the Publisher retrieves them. The daemon keeps the submitted configuration and requested output alongside the captured input.

The [Execution Service](execution-service.md) is the only execution interface the daemon calls. It relays Delivery Pipeline's decision. Progress text, counters and diagnostic logs are available for display. Only explicit outcomes drive implementation decisions. A process exit or a full progress bar cannot authorize publication.

## One place for scheduling decisions

Keep one durable job record with submission reference, requested output, delivery ID when known, pending action and key, dispatch history, last confirmed outcome, outstanding question or result reference, retry allowance and next wake. Retain receipts for actions already handled. Derive operator status from these facts. Avoid a second copy of delivery progress.

```text
on wake(job, observation):
    atomically:
        load the current job version
        correlate and deduplicate the observation
        record any confirmed facts
        choose the next action using the rules below
        save the updated job and any outgoing request together
    send saved requests outside the transaction
    feed replies back through the same entry point
```

Serialize decisions per job. A sender can replay a saved request using its original key. Receivers must support deduplication or lookup before replay. If neither is available, hold the job for reconciliation. A new dispatch ID represents a fresh run. Repeating a send uses the existing ID.

| Confirmed observation | Daemon decision | Next wake |
|---|---|---|
| Submission accepted | Preserve the submitted configuration and output policy. Queue the first run using the job ID as a stable creation key so Delivery can return the same identity after a lost reply. | Capacity available |
| Run accepted | Save handle and delivery ID when assigned. Reserve capacity until release is confirmed. | Result or liveness deadline |
| Delivery requests input | Persist the question before routing it. Park the job. Execution preserves resumable state and reports release. | Matching answer or notification retry |
| Answer received | Save once against the open question. Resume the same delivery when released. Retain the answer until Delivery acknowledges application. | Run outcome |
| Delivery stopped | Keep the cause and permitted recovery options. Schedule a retry only if allowed by both Delivery and dispatch policy. Otherwise expose the blocker or close a definitive failure. | Retry deadline or authorized intervention |
| Infrastructure failed before work began | Retry with bounded backoff after release. Report exhaustion with the original cause. | Retry deadline |
| Lost contact, timeout or restart with pending request | Query the responsible owner by key. If the run ended, recover any recorded delivery outcome. Require confirmation that resumption is safe before another run. | Recovered outcome, later lookup or operator intervention |
| Verified result received | Save the immutable artifact reference, revision, baseline, head and evidence reference. Close an implementation-only job or queue publication. | Publication response if requested |
| Publication uncertain or failed | Look up the publication key and target head. Retry only publication if safe. Keep the implementation available. | Receipt, retry deadline or intervention |
| Matching publication confirmed | Close the requested publication with its receipt. | Optional feedback arrives separately |
| Authorized cancellation | Stop issuing new work. Request termination of active work and reconcile outstanding effects. Preserve any publication receipt. | Confirmed stop and release, or reconciliation |

A late reply belongs to its original action. Keep it for reconciliation without allowing it to overwrite a newer result. A question routing receipt never counts as an answer. A dispatch retry never resets Delivery's internal attempt history. Track resource release independently so a completed job cannot hide a leaked allocation.

## Walkthrough with SA-733

1. The daemon accepts the problem and configuration. The first dispatch returns delivery D1 and question Q1 about scenario fixtures. The daemon parks the job even if no implementation exists yet.
2. The operator answers Q1. After release, the daemon sends a second dispatch for D1 with that answer. A duplicate reply cannot start a third run.
3. D1 stops because validation encountered a missing database relation. The daemon displays the diagnostic. It can request a corrected environment only within the supplied recovery policy. It never chooses a migration from log text.
4. After authorized recovery, D1 returns a verified artifact. Assume publication was requested. The daemon saves the artifact and requests publication.
5. The daemon restarts after the remote PR was created. It asks the publisher for the existing receipt, confirms the expected head and closes the job. No implementation run is repeated.

This combines earlier incidents into a hypothetical recovery test. The final successful steps illustrate the proposed behaviour.

## Boundary tests and assumptions

- Replace Delivery with a fake returning a question followed by a result. The daemon must complete the job without a checkout, task graph, stage markers or access to validation files when runtime and publisher are also simulated.
- Return a successful process exit with no delivery outcome. The only safe next action is reconciliation. Return a verified result with uncertain cleanup and the daemon must retain the result while withholding reuse of the allocation.
- Proposed completion policy follows the requested output. A verified artifact satisfies implementation-only work. A requested PR also requires a publication receipt. Later admitted feedback creates a linked job for the same delivery and leaves the old receipt intact.
- The design assumes durable outcome lookup, resumable work and artifacts that survive compute release. These are requirements for the proposed interfaces. Verify them against the [current contracts](current/05-contracts.md) before implementation.
