# Local execution client

The [execution service](durable-execution.md) calls
[Supervisor::dispatch](../../crates/execution-client/src/lib.rs) once per
new execution attempt. Replaying a saved result bypasses the client.

| Owner | Responsibility |
| --- | --- |
| Daemon | Select the executable and publication policy, project a job into a typed [request](execution-request.md), supply the nonce and pending IDs, persist acknowledgements and decide the job transition. |
| Execution Service | Own the execution identity, attempts and durable verdict. |
| Client | Encode the request, launch the supervisor in its own process group, own the pipes and temporary report directory, and correlate incoming messages with this dispatch. |
| Supervisor | Manage the execution environment and write the [execution result](execution-result.md). |

## During a dispatch

The client writes stdin and drains stdout concurrently while inspecting stderr.
It forwards raw output and limits inspection to bounded lines. Stdout can supply
diagnostic hints only. On stderr the client decodes [events](execution-events.md)
and verifies [input receipts](input-receipts.md). The daemon supplies the event
type and a callback that records consumption in the queue. An ID stays pending
until that callback succeeds. A later receipt can retry a failed write.

## On return

The client returns a matching report, the process exit code and whether all
pending IDs were acknowledged. An exit code alone cannot stand in for a report.
Transport errors and missing, invalid or mismatched reports block the attempt.
The service checks cleanup, incidents, exit status and acknowledgements.
The [daemon](../../crates/daemon/src/result.rs) projects the saved verdict onto the job.

The client retains no history between calls. The daemon owns the durable queue.
CI checks that the client stays independent of the queue, adapter, worker and
execution host.
