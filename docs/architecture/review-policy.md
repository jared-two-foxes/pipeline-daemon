# Review policy

The daemon uses the same [review policy](../../crates/review-policy/src/lib.rs)
for background polling and the read-only `reviews JOB_ID` command.

| Component | Responsibility |
| --- | --- |
| GitHub adapter | Read the current login, normalize change requests and inline comments, and look up repository permissions through `gh`. |
| Review policy | Classify each item in order and return the reason for ignoring it or the requested change. |
| Daemon | Poll open pull requests, display assessments to operators and submit new keys and eligible feedback to the queue. |
| Queue | Persist handled keys, apply the delivery revision budget and link a revision job to the completed parent. |

## Scope and lifetime

Each poll starts with an empty permission cache. A successful lookup applies
only to that repository and author for the current poll. The policy checks
handled keys within each job and suppresses duplicates within a batch.
Comments from the daemon, items without a requested change and items without
an identifiable author skip permission lookup. Only an author with write
access to the job's repository can request a revision.

If a lookup fails, the daemon leaves that job's batch untouched and continues
polling other jobs. A later poll retries the lookup. A confirmed denial counts
as handled, so granting access later does not replay old feedback.
The CLI never marks items handled.
