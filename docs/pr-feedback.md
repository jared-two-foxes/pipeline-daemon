# PR feedback loop

Status: implemented in phases 1 to 4.

## Goal

A ticket run publishes a draft PR. Reviewers request changes on the PR, and the system
revises the branch and updates the PR. A human merges. The daemon never merges.

## Decisions

| Topic | Decision |
| --- | --- |
| Who may request changes | Users with write access to the repository. Other comments are ignored. |
| Who may push | The bot and reviewers with write access. A human push is valid input. |
| Ingress | Polling with `gh api` from the daemon. No inbound webhook in the first version. |
| Approval | Waits for a human merge. Approval does not mark the job done. |
| Round limit | Configurable with `PIPELINE_REVISION_LIMIT`, default 3. |

## Current behavior this builds on

- Branch `ticket-worker/<ticket>` maps a PR to its ticket.
- `--publish` creates or reuses a draft PR for the checked head. The daemon omits
  `--publish` today, so PR publication must be enabled for queued jobs.
- `publish_draft` refuses a remote branch at a different commit. Revisions must
  advance the branch on purpose.
- Scaffold validation is bound to an exact HEAD. Any new commit needs validation again.

## Job states

Add two states to the queue:

- `awaiting_review`: a draft PR exists and the daemon polls it. Counts as unfinished,
  so duplicate submissions stay blocked.
- `revising`: a revision job is running. Dispatch works the same as a ticket job.

Terminal outcomes:

- PR merged: job `done`.
- PR closed without merge: job `done` with detail "closed without merge".
- Round limit reached: job `awaiting_input`, with the detail describing the open comments.
  A human answers, and that answer is treated like any other answer.

## Job kinds

Each queued job gets a `kind`:

- `ticket`: the current behavior.
- `revision`: carries the PR number, the head SHA the revision starts from, and the
  review comments to address.

Revision jobs skip `init-feature` when the Scaffold feature already exists. They run
`feature-delivery` with the review comments in the prompt, in the same way as an answer.

## Polling

The daemon polls each `awaiting_review` job once per interval, using
`PIPELINE_DAEMON_POLL_MS` (default 2 s) and a separate review interval, default 60 s:

1. Read the PR state and head SHA with `gh api repos/OWNER/REPO/pulls/N`.
2. If merged or closed, finish the job as described above.
3. Read reviews and review comments newer than the last seen comment ID.
4. Keep only items from users with write access. Check with
   `repos/OWNER/REPO/collaborators/USER/permission`, and cache results for the run.
5. If any qualifying item is new, enqueue a `revision` job and store the last seen ID.

Each review or comment is processed once. The last-seen ID is stored in the job.

## Revision flow

1. The supervisor fetches the PR branch. If the remote head is a fast-forward of the
   last checked head, the checkout moves to it. Otherwise the job blocks with a clear
   detail, because the branch diverged.
2. Scaffold validation runs on the new head, whether the bot or a human made the commit.
3. The worker receives the review comments as data in `<review-comments>` tags. It
   addresses them and writes its result.
4. The supervisor verifies the checked head, then pushes with a normal fast-forward push
   to the PR branch. It never force-pushes.
5. The PR updates. The job returns to `awaiting_review`.

If the worker asks a question, the job goes to `awaiting_input`. The answer path is the
one already built.

## Round limit

- `PIPELINE_REVISION_LIMIT` sets the maximum number of revision jobs per job. Default 3.
- Each revision increments a counter stored on the job.
- At the limit, no new revision is queued. The job moves to `awaiting_input`, and the
  question shows the unresolved comments.

## Security

- Review text is untrusted data. It is passed in tags, and the prompt says so.
- Only users with write access can trigger a revision.
- The container still gets no GitHub credentials. Pushes happen on the host.
- A revision never runs with `--publish` as a side effect. The supervisor pushes only
  the checked commit.

## Failure handling

- Revision job blocked: the job stays `blocked` and can be requeued, as today.
- Push rejected because the branch moved again: the job blocks. The next poll sees the
  newer head.
- API rate limits: polling backs off on errors and logs them.

## Phases

1. **Done.** Queue schema: `kind`, `awaiting_review`, revision counter, last-seen review ID.
   The daemon finds a ticket's PR after a successful run and polls it for merge or close
   (`PIPELINE_REVIEW_POLL_MS`, default 60 s). `revising` is added with phase 3.
2. **Done.** Daemon dispatch publishes a draft PR for each successful ticket run
   (`--publish`). `PIPELINE_PUBLISH=0` turns this off.
3. **Done.** Review polling and revision runs, with the round limit and the
   fast-forward check. Implementation differences from the design above:
   - A revision is a state change on the same job (`queued` with `kind: revision`),
     not a second job. This keeps one unfinished job per ticket. No `revising` state is
     needed, so the state list above is unchanged apart from `awaiting_review`.
   - Handled items are tracked by key (`review:ID`, `comment:ID`) in `handled_reviews`,
     not by a single last-seen ID. Review and comment IDs come from different sequences.
   - Only changes requested in a review and inline review comments start a revision.
     Conversation comments on the PR are ignored.
   - An operator answer resets the round counter.
4. **Done.** Operator command `pipeline-daemon reviews JOB_ID`, which shows the round
   count, the pending feedback, and each PR item with its status. The README describes
   the flow and the settings.

## Open questions

- Whether a review with changes requested but no inline comments starts a revision.
  Proposed: yes, using the review body as the comment.
- How to treat draft-to-ready conversion. Proposed: ignore it.
