# Input receipts

A receipt tells the daemon that the workload retained one pending answer.
This can happen before a later step fails or asks another question. Waiting
for the final [execution result](execution-result.md) would lose that fact if
the worker crashed.

## Responsibilities

1. The daemon includes a fresh nonce and pending decisions in the
   [request](execution-request.md) when answers are available.
2. The worker keeps the nonce and gives the delivery adapter a callback.
   The adapter checks for retained references before prompting and after
   each skill. It reports only matching decision IDs through the callback.
3. The worker uses the [receipt protocol](../../crates/execution-protocol/src/receipt.rs)
   to emit one stderr line per retained input. For example, decision 7
   produces a line like this.

```text
pipeline-input-receipt {"version":"1","dispatch_id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","nonce":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","id":7}
```

4. The daemon accepts only a supported frame of at most 512 bytes with the
   current dispatch ID, matching nonempty nonce and a pending decision ID.
   It records consumption against the current job and attempt before removing
   the ID from the pending set. Duplicate receipts then have no effect.

## Failure and compatibility

A lost receipt or failed queue write leaves the answer pending and prevents
successful completion. The next dispatch can rediscover the retained reference
and send a fresh receipt. [Progress events](execution-events.md) cannot consume
answers. Receipts cannot authorize publication or prove the answer was applied
correctly.

Upgrade the daemon, supervisor and worker image together. Custom workers must
replace the old space-separated acknowledgement with the JSON frame above.
The nonce correlates a receipt with a request. It cannot authenticate a process
that can read both streams. Keep forwarded logs private.
