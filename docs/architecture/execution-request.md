# Execution request v1

[Execution Service](execution-service.md) · [Execution result](execution-result.md) · [Rust contract](../../crates/execution-protocol/src/request.rs)

The daemon and supervisor each send one JSON document through stdin and close the pipe. Both use the same envelope. The supervisor resolves workspace and environment requirements before building the container payload. The public submit CLI and HTTP API keep their existing inputs. The queue supplies a stable optional `workspace.id` for [checkout reuse](workspace-runtime.md).

```mermaid
sequenceDiagram
    participant D as Daemon
    participant S as Supervisor
    participant W as Container worker
    participant A as Delivery adapter
    D->>D: Capture or reuse saved requirements
    D->>S: dispatch with submitted request
    S->>S: Validate source, acquire checkout, resolve services
    S->>W: invoke with prepared request
    W->>W: Check workspace identity and provision tools
    W->>A: Typed delivery inputs and workspace
    A-->>W: Workload outcome
    W-->>S: Report with dispatch ID
    S-->>D: Verified report with same ID and cleanup status
```

## Submitted request

```json
{
  "version": "1",
  "dispatch_id": "0123456789abcdef0123456789abcdef",
  "workspace": {"repository": "owner/repo", "base": "main"},
  "environment": {"version": 1, "tools": {"node": {"version": "22", "install": "npm-ci"}}},
  "workload": {
    "delivery_pipeline": {
      "source": "linear",
      "ticket": "SA-733",
      "requirements": "Build the UTC scenario fixtures.",
      "decisions": {"nonce": "", "pending": []},
      "answer": null,
      "feedback": null
    }
  },
  "policy": {"timeout_seconds": 3600}
}
```

## Ownership and transformation

| Input | Owner and lifetime | Container handoff |
|---|---|---|
| Dispatch ID | The daemon or standalone CLI generates 32 hexadecimal characters per invocation. A retry gets a new ID. | Both processes echo the ID. It correlates results and provides no authorization or durable deduplication. |
| Repository and base | The daemon retains submitted intent. The supervisor owns the retained checkout and its baseline. | The worker compares repository, base, ticket, branch, baseline and requirements with the retained job before provisioning. |
| Environment | The queue retains the validated configuration snapshot. A null environment selects the existing baseline fallback. | The supervisor supplies resolved tools and optional migrations. It manages service lifetime and binds the generated database URL separately. |
| Work source and ticket | The daemon [captures the problem](work-source.md) before dispatch. The standalone CLI resolves it locally. | The delivery input requires the same saved requirements on both hops. |
| Decisions and feedback | The queue owns pending answers, references and review feedback. A separate nonce binds [input receipts](input-receipts.md). | Only pending decisions travel with the input. The adapter receives feedback and answers in memory. Old staging files are removed. |
| Models | Supervisor settings select implementation and review models. The standalone command can specify a design model. | The prepared payload carries model names. The adapter sets the Pi review route. |
| Timeout | The caller reads TICKET_WORKER_TIMEOUT, defaulting to one hour. | The supervisor enforces 1–86400 seconds around Docker. |
| Publication | The daemon or standalone caller supplies the supervisor-only flag `--publish`. | No publication permission travels in the payload. The supervisor retains the existing publication implementation. |
| Credentials | Source access ends at capture. The supervisor configures model providers and managed services. | No credential fields in the protocol. Treat free text, decision proofs and the full request as sensitive. |

The [local execution adapter](../../crates/local-execution/src/request.rs) sends a submitted payload to `linear-ticket-worker dispatch`. The standalone `run` command builds the same typed submission locally. Its legacy answer and review environment inputs apply only to standalone runs. The [supervisor](../../crates/worker/src/supervisor.rs) passes a [prepared payload](../../crates/worker/src/request.rs) to `linear-ticket-worker invoke`. Both payloads use the [delivery input](../../crates/pipeline-core/src/delivery.rs). The protocol crate has no dependency on these concrete types.

## Compatibility and failure handling

Roll out the daemon, supervisor and worker image together. Internal positional worker arguments and the separate decision-only stdin mode have been removed. Custom supervisors must consume the request before returning a correlated result. The standalone command and public submission interfaces remain available.

Each document is limited to 8 MiB. Invalid envelopes, unknown versions and malformed inputs fail closed. Decode errors omit raw input. A missing or mismatched report cannot authorize completion or a pause. The private result path and decision acknowledgements remain separate channels. This change introduces no new request store or automatic retry policy.
