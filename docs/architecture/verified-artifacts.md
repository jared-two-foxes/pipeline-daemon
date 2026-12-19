# Verified artifacts and publication

The [protocol](../../crates/artifact-protocol/src/lib.rs) separates execution
evidence from publication receipts. The daemon can resume publication with the
queue and artifact store alone. No checkout, provider credentials for intake,
model session or Scaffold database is required for that retry.

1. Delivery validates Scaffold evidence against the branch, baseline and head.
   The supervisor checks the result against its job and imports a private copy
   of the bundle into a fresh bare Git repository. The branch must resolve to
   the reported commit and descend from a distinct baseline.
2. The [store](../../crates/artifact-store/src/lib.rs) writes a manifest and
   bundle under a temporary directory and atomically renames it to
   `$TICKET_WORKER_STATE/artifacts/<id>`. The default root is `.ticket-worker`.
   The ID is SHA-256 over the exact manifest bytes. The manifest binds the
   bundle digest, dispatch, repository, base, creation time in Unix seconds,
   ticket, branch, commits, validation status, evidence reference and check
   summaries. Full Scaffold evidence remains in the retained workspace.
3. After successful execution and decision acknowledgement the daemon checks
   the dispatch, target and digests. It persists a pending entry in `outputs`
   with the artifact reference and publication intent before any push.
   Queues without this field load with an empty history.
4. The [publisher](../../crates/publisher/src/lib.rs) verifies the stored copy
   again, including Git ancestry, then checks the [target](publication-target.md).
   New branches use a lease requiring absence. Existing branches only advance
   by fast-forward. An exact match can be reused even after PR closure.
   A confirmed receipt binds the artifact ID, PR number, URL and head.
5. The queue commits the receipt, attempt and review state together. A later
   revision appends another output. When publishing is disabled the daemon
   can still track a discovered PR and leaves the receipt empty.

## Recovery and retention

A failed publication or interrupted running job blocks for inspection.
Requeue resumes the last pending output, including after a push or PR creation.
An outstanding publish request stays blocked while publishing is disabled.
A missing or corrupt snapshot requires restoration from backup. The [execution record](durable-execution.md) lets the daemon replay a confirmed
completion before the queue handoff. A crash before the service saves that
verdict can still leave an unreferenced snapshot and require another dispatch. The queue never selects a snapshot solely by ticket or branch.

Keep the host state private and on persistent storage supporting atomic rename.
Digests detect changes relative to a trusted queue. They do not authenticate a
compromised supervisor. Each snapshot includes a full Git bundle. There is no
automatic garbage collection. Back up the store with the queue and retain
snapshots for every output that may need recovery.
