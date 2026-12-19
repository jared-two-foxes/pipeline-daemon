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
| Approval | Only a human merges. Publication already completed the job. |
| Round limit | Configurable with `PIPELINE_REVISION_LIMIT`, default 3. |

## Completion and monitoring

The publication receipt completes its job. While the PR is open, the daemon
monitors the most recent published job. A new batch of eligible feedback moves
the monitoring responsibility to a linked revision after it publishes. The
parent retains its original receipt and outcome. The revision inherits the
delivery, workspace, pinned requirements, configuration, handled review keys
and round count. It has its own attempt history and decisions. When the round
limit is reached, the revision awaits operator input before execution.

## Job kinds

Each queued job gets a `kind`:

- `ticket`: the current behavior.
- `revision`: carries the PR number, the head SHA the revision starts from, and the
  review comments to address.

Revision jobs skip `init-feature` when the Scaffold feature already exists. They run
`feature-delivery` with the review comments in the prompt, in the same way as an answer.

## Polling

The daemon polls each monitored publication once per interval, using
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
4. The supervisor verifies the checked head. The publisher pushes with a normal fast-forward push
   to the PR branch. It never force-pushes.
5. The receipt completes the revision. Monitoring resumes on the new job.

If the worker asks a question, the job goes to `awaiting_input`. The answer path is the
one already built.

## Round limit

- `PIPELINE_REVISION_LIMIT` sets the maximum number of revision jobs per delivery. Default 3.
- Each revision increments a counter stored on the job.
- At the limit, the new revision waits in `awaiting_input`, and the
  question shows the unresolved comments.

## Security

- Review text is untrusted data. It is passed in tags, and the prompt says so.
- Only users with write access can trigger a revision.
- The container still gets no GitHub credentials. Pushes happen on the host.
- A revision never runs with `--publish` as a side effect. The publisher pushes only
  the checked commit.

## Failure handling

A failed push leaves the verified output pending. Inspect the branch before
requeueing. Publishing checks the target head and rejects divergent history.
Use `pipeline-daemon reviews JOB_ID` to inspect the revision count and the
review and comment keys already handled. An operator answer resets the budget.
