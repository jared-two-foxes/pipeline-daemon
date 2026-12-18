# Delivery architecture · Phase 1

**Current system | Source snapshot | Six repositories**

Start with a single question. When the dashboard says a job is done, what happened to the code? The queue can answer whether the daemon has finished tracking the job. Git answers which commit exists. Delivery and Scaffold together establish which checks apply to it. GitHub answers whether that commit went through a pull request. These answers can disagree.

This atlas follows a submitted ticket through the Linux worker implementation. It describes source behavior at the [recorded revisions](06-dependencies.md). No particular deployed image, live queue or customer checkout was inspected. Examples use SA-733 as a running identifier. The incidents came from separate attempts.

## Reading paths

| Question | Document |
|---|---|
| Who performs each operation, and with whose authority? | [01 · Components and trust boundaries](01-components.md) |
| Where does the data move, and how does its identity change? | [02 · Data flows](02-flows.md) |
| What happens first, including when an operation fails halfway? | [03 · Execution sequences](03-sequences.md) |
| Who decides what can happen next? | [04 · State ownership and transitions](04-state.md) |
| Which records survive and which messages connect the processes? | [05 · Storage and communication inventory](05-contracts.md) |
| What must agree across repositories and releases? | [06 · Dependencies and source index](06-dependencies.md) |

For an incident, start with the [sequences](03-sequences.md), identify the last successful handoff, then use its **C** identifier in the [communication inventory](05-contracts.md). **P** identifiers refer to persisted records there. For a design review, start with ownership and compare the decisions made on either side of a boundary.

## System at a glance

```mermaid
flowchart TB
    U["Operator or API client"] --> Q["Queue on disk"]
    Q <--> D["Daemon"]
    D --> S["Host supervisor"]
    S --> W["Docker worker"]
    W --> A["Pi and Delivery MCP"]
    A --> L["Scaffold ledger"]
    A --> C["Conductor and stage processes"]
    C --> T["Working tree and checks"]
    C --> R["Independent Review"]
    W --> V["Verification bridge"]
    V --> L
    W --> B["Result and Git bundle"]
    B --> S
    S --> G["GitHub"]
    G --> D
    D --> N["Slack"]
```

Arrows summarize responsibility for moving data. The API and CLI use the shared queue library. The GitHub return path is polling. The diagrams below separate process invocation, persistent records and decisions.

## Evidence and limits

- **Source** means control flow or a data contract inspected at the linked revisions. No claim that every path ran in production.
- **Observed** means a supplied incident log or an isolated experiment, identified alongside the finding.
- **Inferred** means a consequence of the source that still needs a targeted reproduction. It is separate from a confirmed incident.

Scope includes daemon submission, work sources, provisioning, the Pi and MCP path, task execution, evidence, human decisions, retries, validation, publication, feedback and notifications. Standalone use is covered where it changes these boundaries. Provider internals, deployment-specific networking and unrelated product features are outside the trace.

## Findings to carry into domain modelling

| Boundary | Current discrepancy | Evidence |
|---|---|---|
| Delivery to worker | A skill can end before an implementation checkpoint. The caller may surface a later readiness error. | SA-733 logs and [failure sequences](03-sequences.md) |
| Worker to Delivery | Rust decides whether to skip implementation from a status label. The bridge checks a broader set of bindings. | [State decisions](04-state.md), source |
| Supervisor to daemon | The supervisor publishes, then the daemon independently discovers a PR. Those operations can yield different outcomes. | [Publication experiment](03-sequences.md), observed with stubs |
| Queue to checkout | A new job ID can select a previous ticket directory. Job ID does not identify a fresh working tree. | [Identity trace](02-flows.md), source |
| GitHub to review poller | A repository-specific permission result is cached by login across the poll batch. | [Authorization scope](04-state.md), observed with simulated GitHub permissions |

Phase 1 ends with this record of responsibilities and disagreements. Proposed owners, replacement protocols and migration decisions belong in subsequent work.
