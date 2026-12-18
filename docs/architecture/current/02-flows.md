# 02 · Data flows and identity

[Atlas](README.md) / [Next · Sequences](03-sequences.md)

The three diagrams trace different data. Labels C01–C19 resolve to the [communication inventory](05-contracts.md). An arrow follows the payload, including replies. The diagrams do not imply that all stores commit together.

## A · Work request to prepared checkout

```mermaid
flowchart TD
    Operator -->|C01 CLI or HTTP| Q[(Queue P01)]
    Q -->|C02 claim| D[Daemon]
    D -->|C03 arguments and feedback| S[Host supervisor]
    D -->|C04 pending decisions| S
    Text[Requirements file] -->|C05 text source| S
    Remote[Remote Git base] -->|C06 clone| Repo[Retained working tree P04]
    S -->|C06 identity and lock| Job[Job directory P02]
    Repo -->|baseline files| Config[Effective configuration]
    S -->|submission snapshot| Config
    Config -->|C07 tools and service spec| W[Worker]
    Job -->|C07 mount| W
    S -->|C08 service login| PG[(Temporary database)]
    W -->|C08 migrations| PG
    W -->|C09 skill prompt| Pi
    Linear -->|C10 issue data| Pi
```

1. CLI and API validate a work reference and optional configuration. The queue assigns a numeric job ID. The daemon claims it, increments the daemon attempt count and invokes the supervisor with the stored inputs.
2. The supervisor resolves the work source, acquires a ticket lock, creates a checkout on first use and records the baseline. On reuse it compares the saved job identity, including submitted configuration and staged requirements. A review revision also fetches the remote implementation branch and only advances locally when safe.
3. Submitted configuration replaces the service manifest when present. Otherwise the supervisor reads `.daemon/services.yml` from the recorded baseline. Native Rust and Bazel pins from that baseline still participate. A changed baseline file on the remote branch does not change a retained job.
4. The supervisor starts any managed database and passes the generated connection to the container. The worker prepares tools and optionally runs SQLx migrations from the current checkout before planning. New migrations authored later in the same attempt are outside this startup step.
5. Text requirements are staged before Pi starts. Linear requirements may be retrieved during planning. The daemon's submission record alone cannot reconstruct the exact Linear response.

## B · Task edits to a verified branch

```mermaid
flowchart TD
    Pi -->|C11 tool arguments| Delivery
    Delivery <-->|C12 feature and artifact operations| Ledger[(Scaffold P05)]
    Delivery -->|C13 command list| Conductor
    Conductor -->|C14 stage wrappers| Exec[Executor]
    Exec -->|operations| Tree[Git working tree]
    Tree --> Checks[Project checks]
    Tree --> Review[Review CLI]
    Conductor -->|C14| Checks
    Conductor -->|C14| Review
    Exec --> Results[Stage results P06]
    Checks --> Results
    Review --> Results
    Results --> Seal[Delivery finalization]
    Conductor -->|last command when eligible| Seal
    Seal -->|C12 task receipt and checkpoint| Ledger
    Seal -->|commit| Tree
    Delivery -->|final feature checks| Validation[Feature result]
    Validation -->|C12 validation record| Ledger
    Ledger -->|C15 current evidence| Bridge[Worker verifier]
    Tree -->|branch and HEAD| Bridge
    Bridge -->|C16 checked result| Host[Host bundle checks]
    Tree -->|C16 branch bundle| Host
    Host -->|C17 optional publication| GitHub
```

The ordinary task path runs ordered stages. Delivery creates stage files, invokes Conductor and interprets captured results. A stage wrapper runs the relevant tool. The last command seals evidence and attempts the verified checkpoint. A failed finalization can leave a usable receipt without a commit. A commit on its own does not establish final feature validation.

After task completion the normal feature skill requests whole-project checks. The validation binding covers feature ID, design reference, baseline, head, tree, branch, task revision and plan digest. Delivery retains the record in Scaffold. The bridge compares the current result with the retained evidence and repository state. Rust creates a branch bundle and the supervisor checks it in a separate bare repository before publication.

## C · Decisions, reviews and external observers

```mermaid
flowchart TD
    Pi -->|C09 question| Marker[Question P07]
    Marker -->|C18 exit 75 and question| D[Daemon]
    D -->|C02 requested decision| Q[(Queue)]
    Q -->|C01 status and history| User[Operator]
    User -->|C01 answer with decision ID| Q
    Q -->|C04 pending answers| W[Next worker attempt]
    W -->|C09 prompt with references| Pi
    Pi -->|C11 and C12 retained summary| Ledger[(Scaffold)]
    Ledger -->|C15 matching references| W
    W -->|C18 acknowledgement| D
    GH[GitHub] -->|C17 reviews and comments| D
    D -->|C02 feedback and revision count| Q
    Q -->|C03 staged feedback| W
    Q -->|C19 event feed| Client[API consumer]
    Q -->|C19 notification delivery| Slack
```

The supervisor relays pending decisions to Docker stdin. The diagram condenses that hop. Reconciliation can acknowledge an already retained decision before prompting. A later failure can leave that answer consumed. A revision-limit question originates directly in the queue, bypassing Pi and the marker.

## Follow one identity across boundaries

| Layer | Example or key | Where correlation can break |
|---|---|---|
| Submission | `owner/repo`, `main`, `linear`, `SA-733` → job `1` | Duplicate check compares repository case-insensitively, source and ticket for unfinished jobs. Base and config are absent from this comparison. |
| Dispatch | Job `1`, daemon attempt `3` | An interrupted attempt still counts. No fixed equivalence to three Delivery attempts. |
| Checkout | `owner/repo/SA-733/repo` under worker state | Numeric job ID is absent. A subsequent submission after completion may reuse the directory or fail the job snapshot comparison. |
| Git | `ticket-worker/sa-733`, original baseline and changing HEAD | The branch name alone identifies neither a validation nor an implementation under a developer's different branch. |
| Feature | Ticket as feature ID plus Scaffold instance ID | Evidence must resolve in the appropriate feature instance. Losing the ignored ledger breaks continuity even if Git survives. |
| Task | Feature, task ID, design reference and prior receipt | One skill can execute several tasks or retry one task. The design or working tree can change between attempts. |
| Validation | Current validation attempt ID, bound result and `sha256:…` reference | A later commit or task revision can supersede applicability. |
| Decision | Per-job question ID, retained reference, per-dispatch nonce | The nonce authenticates an acknowledgement for this dispatch. It is excluded from the model prompt. |
| Publication | Repository, base, branch, checked head, then remote PR number | The daemon discovers the number independently. It does not resolve every PR linked to the Linear issue. |

**Source anchors** · [Queue submission](https://github.com/jared-two-foxes/pipeline-daemon/blob/f1543bea37c8cac69d4d0a38a1af4954cf384e1e/crates/pipeline-core/src/queue.rs#L420-L457) · [Configuration resolution](https://github.com/jared-two-foxes/pipeline-daemon/blob/f1543bea37c8cac69d4d0a38a1af4954cf384e1e/crates/worker/src/service_manifest.rs#L10-L28) · [Feature binding](https://github.com/jared-two-foxes/delivery-pipeline/blob/0984ecb66a9ad20600e2ce09a7df69f423bc3740/src/tools/feature-validation/feature.mjs#L343-L412) · [Decision handling](https://github.com/jared-two-foxes/pipeline-daemon/blob/f1543bea37c8cac69d4d0a38a1af4954cf384e1e/crates/worker/src/decisions.rs)
