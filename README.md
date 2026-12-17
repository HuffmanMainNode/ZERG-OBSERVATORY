# Zerg Observatory

Execution observability and evidence ledger for Zerg Coding.

Observatory answers: what did the swarm actually do, distinct from what its workers say they did?

## Responsibilities

- Worker lifecycle and heartbeat events
- Task state transitions and timelines
- Tool invocation metadata and outcomes
- Artifact and patch provenance
- Blocker and dependency visibility
- Duplicate work and conflict signals
- Resource consumption records
- Verification status and reviewer findings
- Exportable tamper-evident history

## Status vocabulary

- CLAIMED: worker reported the action.
- OBSERVED: runtime event or artifact was captured.
- VERIFIED: an independent check supports the claim.
- NOT_ASSESSED: adequate evidence is absent.
- DISPUTED: evidence conflicts or review challenges the claim.

Hashes alone do not prove authorship, factual truth, or trusted time. Identity and timestamp assurance require separate mechanisms.

## Status

Event taxonomy and data model proposal. No live telemetry collection is claimed.