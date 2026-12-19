# Execution events

A dispatch can report progress before it returns an [execution result](execution-result.md).
The supervisor reports checkout, provisioning, bundle checks and publication.
The worker reports environment readiness and passes a typed observation callback
to the delivery adapter for workload progress. The adapter never handles dispatch
IDs, sequence numbers or stream framing.

## Wire format

Each producer writes one JSON object per event to stderr. For example, after
tool provisioning the worker can emit the following line.

```text
pipeline-event {"version":"1","dispatch_id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","producer":"worker","sequence":1,"observation":{"checkpoint":"tools_ready"}}
```

The [protocol](../../crates/execution-protocol/src/event.rs) owns framing and
ordering. Writers terminate any partial line before emitting a frame of at most
2 KiB. Each producer starts at sequence 1 for the [request](execution-request.md).
The daemon tracks the highest accepted sequence separately for each producer
within the active dispatch. It accepts gaps and ignores duplicates, older events,
other dispatches, unsupported versions and malformed frames. A rejected frame
does not advance the sequence. There is no global ordering or replay service.

## State ownership

[Pipeline diagnostics](../../crates/pipeline-core/src/diagnostics.rs) defines
the allowed stages, checkpoints and Git commit IDs. The daemon saves their
bounded projection with the attempt outcome. Raw frames remain in the forwarded
output. Legacy progress markers no longer update the trace. Ordinary output
can still supply recognized failure hints.

Dispatch IDs correlate output but cannot authenticate a process sharing stderr.
Events are advisory. Losing all events must leave the job outcome unchanged.
The execution result carries the verdict and a separate [input receipt](input-receipts.md)
confirms consumption of operator input. Neither can be synthesized from progress.
