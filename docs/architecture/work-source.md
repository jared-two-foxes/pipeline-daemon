# Work source and intake

A submission identifies a problem. The daemon captures its contents on the
first claim that can read the source and save the result. An edit before that
point can affect the job. After capture, source edits, deletion and credential
expiry do not change that job's input.

```mermaid
sequenceDiagram
    participant S as CLI or API
    participant Q as Queue
    participant D as Daemon intake
    participant P as Work source
    participant W as Supervisor
    participant A as Delivery adapter
    S->>Q: Submit repository, base, source, reference and configuration
    Q->>D: Claim job and attempt
    opt No requirements saved
        D->>P: Resolve validated reference
        P-->>D: Bounded requirements
        D->>Q: Save once against the current claim
        Q-->>D: Authoritative requirements
    end
    D->>W: Dispatch with requirements, pending decisions and feedback
    W->>W: Check retained workspace identity and requirements
    W->>A: Prepared input through the execution host
    A-->>D: Existing execution result path
```

## Ownership

| Component | Owns |
| --- | --- |
| [Work source protocol](../../crates/work-source-protocol/src/lib.rs) | Source names, reference validation, branch-safe identities and the validated requirements type. |
| [Work source](../../crates/work-source/src/lib.rs) | Host-side retrieval, credentials, response bounds and normalization. |
| [Daemon intake](../../crates/daemon/src/intake.rs) | Choosing a retained snapshot or capturing a missing one before dispatch. |
| [Queue](../../crates/pipeline-core/src/queue.rs) | Durable snapshot, claim identity, pending answers and revision feedback. |
| Supervisor | Consistency between the dispatched problem and the retained checkout. |
| Delivery adapter | Supplying captured requirements as data to planning and implementation. Scaffold retains the resulting design and evidence. |

The CLI and HTTP API accept the same reference fields as before. Neither
submission path needs provider access. The API does not accept caller-supplied
paths, endpoints, credentials or replacement requirements. The work source
protocol is independent of the host providers. CI checks the dependency direction.

## Capture rules

- Linear uses a read-only API key on the host and a fixed GraphQL endpoint.
  The requested identifier must match the returned issue. Capture includes
  title and description only. Comments, attachments and related issues are
  outside this snapshot. A missing description is allowed. GraphQL errors,
  partial failures and oversized responses block capture.
- Text reads one regular `REFERENCE.md` file under the operator-configured
  directory. It refuses symlinks, invalid UTF-8 and oversized documents.
- Both produce nonempty UTF-8 text up to 64 KiB with no NUL bytes. The same
  bounds apply when loading queue records and decoding execution requests.
- Treat queue files, retained workspaces, prompts and backups as sensitive.
  Status responses omit the snapshot. The daemon removes provider settings
  from the supervisor environment. The container receives the requirements
  through stdin and needs no source credentials.

## Failures and recovery

Retrieval happens outside the queue lock. The queue checks the running attempt
and work identity before saving. The first saved value wins. A failed capture
blocks at intake before worker launch. Correct the source or its credentials
and requeue. If a crash interrupts retrieval before storage, the next claim
can read the source again. Once saved, the same value is used for retries,
operator answers and review revisions. Answers and feedback remain separate.

Direct `linear-ticket-worker run` has no queue. It resolves the source on a
fresh run and reuses the retained `job.json` on subsequent runs. A retained
checkout with different requirements blocks before delivery.

## Upgrade

Stop queue writers, back up the queue and workspaces, and upgrade the daemon,
API, supervisor and worker image together. Older queue records without
requirements capture on their next claim. The [execution request](execution-request.md)
now requires `requirements` in the delivery input. Update custom workers as well.
An old API writer could discard the new queue field.

A legacy Linear workspace may have no recorded text. Its existing validation
cannot be tied to the new capture. Preserve that workspace for inspection
and use a fresh worker state directory after confirming no active writer.
A changed document also requires a fresh checkout. Do not edit retained job
metadata to bypass these checks.

## Verification

After building the workspace, run `python3 worker/work-source-smoke.py`.
It uses the real API, daemon and supervisor with a local Git checkout and a
simulated container runner. It removes the document during a pause and verifies
the resumed request includes the original requirements and the operator answer.
