# Publication target discovery

The [publication-target crate](../../crates/publication-target/src/lib.rs) owns
the ticket branch convention and read-only GitHub lookup. The worker and daemon
derive the same target from repository, base and ticket. Discovery queries all
PR states with the host's authenticated GitHub CLI and checks every page.
The head repository must match the target repository and both branch names must
match exactly. Forks are excluded. Multiple matches are ambiguous even if only
one is open.

## Ownership

The worker checks the bundle and compares the checked head to any existing PR.
It owns Git writes and draft creation. The daemon independently looks up the
target after successful execution and [decides the job state](../../crates/daemon/src/publication.rs).
It keeps the PR number in the existing queue record.

| Discovery | Publication requested | Publication disabled |
| --- | --- | --- |
| One open PR | Await review | Await review |
| One merged or closed PR | Finish with its status | Finish with its status |
| No matching PR | Block | Finish |
| Ambiguous history or lookup failure | Block | Log the error and finish |

A lookup failure can follow a successful push or draft creation. Inspect GitHub
and the host's CLI access before requeueing. The daemon never retries publication
during lookup. Discovery gives a snapshot of the target. Durable publication receipts remain future work.
The remote branch may have advanced since the worker checked the commit.
