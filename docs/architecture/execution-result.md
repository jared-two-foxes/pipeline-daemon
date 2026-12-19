# Execution result v1

[Execution Service](execution-service.md) · [Proposed data flows](execution-data.md) · [Rust contract](../../crates/execution-protocol/src/lib.rs)

Upgrade the daemon, supervisor and container image together. Both handoffs must echo the [request dispatch ID](execution-request.md). Missing or mismatched IDs block acceptance. Custom workers must write the supervisor report to the private path supplied in `PIPELINE_EXECUTION_RESULT`. A missing report blocks completion even on exit zero. The standalone CLI still reports failures and prints the question marker for humans and older scripts.

## One report at each boundary

1. The execution client creates a fresh temporary directory per dispatch. Only the supervisor receives its result path. The supervisor clears the previous `/job/execution.json` under the workspace lock before launching the container.
2. The worker atomically writes `/job/execution.json` with cleanup pending. Preparation failures leave the workload unstarted. Invocation errors leave its outcome unknown. A reported outcome carries the workload's typed value or question.
3. The supervisor requires a matching exit and validates a completed delivery against the expected ticket, branch, baseline, status, head and bundle. It saves a [verified artifact](verified-artifacts.md) and exports the checked payload to `result.json` for CLI consumers. Only standalone `run --publish` requests publication inside the supervisor.
4. The supervisor records cleanup independently and writes the final report to the daemon's private path. The execution client reads it after process exit. The service saves the [execution verdict](durable-execution.md) before the daemon updates the queue. The daemon retains the queue decision, bounded diagnostics and cleanup flag in attempt history. The full report is temporary. Progress and stderr markers cannot authorize completion or a pause.

Example supervisor report after a question and a resource release failure:

```json
{
  "version": "1",
  "dispatch_id": "0123456789abcdef0123456789abcdef",
  "outcome": {"reported": {"type": "needs_input", "data": "Which fixtures?"}},
  "incident": null,
  "cleanup": "failed"
}
```

| Field | Interpretation |
|---|---|
| artifact | Required on successful supervisor completion. Contains `id`, `dispatch_id` and `head`. Container reports cannot supply this field. |
| outcome | `not_started`, `unknown` or `reported`. Report types are `completed`, `needs_input`, `blocked`, `failed` and `cancelled`. |
| incident | Optional infrastructure or integration failure during preparation, invocation, transport, verification or publication. Any incident blocks the job. |
| release | Optional [resource release report](workspace-runtime.md) supplied by the supervisor after acquisition. |
| cleanup | `pending` inside the container. The supervisor reports `complete` or `failed`. A pending final state blocks acceptance. |

Completion requires exit zero and acknowledgement of all pending decisions. A question requires exit 75 and nonempty text. Other outcomes block the current queue job. Missing, malformed, unsupported, oversized (over 8 MiB) and nonregular reports fail closed. A failed cleanup preserves the primary outcome and sets `attempt_history[].cleanup_failed`. Inspect the retained lock and resources before reusing that workspace. Cleanup alone never warrants repeating a verified implementation.

This contract does not supply durable result lookup after daemon restart. Durable deduplication, cancellation commands and resumable resource management remain separate design work.
