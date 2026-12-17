# Zerg Observatory

**Execution observability, provenance, and evidence ledger for Zerg Coding.**  
Core question: what did the system actually observe, distinct from what a worker claims?

## Purpose

Observatory defines the event and evidence model used to inspect multi-agent execution. It makes task transitions, tool actions, worker lifecycle, artifacts, resource use, blockers, reviews, and verification visible and exportable.

## Event domains

- Project, repository, branch, and commit context.
- Worker identity and concrete execution instance.
- Task creation, validation, admission, dispatch, and lease transitions.
- Tool invocation metadata, authorization decision, and outcome.
- Workspace allocation, changed paths, patch digest, and rollback.
- Checkpoints, handoffs, cancellation, retries, and recovery.
- Resource measurements and unavailable metrics.
- Review findings, test results, acceptance, rejection, and disputes.

## Evidence vocabulary

| State | Meaning |
|---|---|
| CLAIMED | Worker reported an action or result |
| OBSERVED | Runtime or artifact collector captured an event |
| VERIFIED | Independent check supports a specific claim |
| NOT_ASSESSED | Evidence is absent or insufficient |
| DISPUTED | Evidence conflicts or a reviewer challenges the claim |

Evidence must be scoped. A passing unit test verifies only the behavior covered by that test in the recorded environment. It does not prove broad correctness or security.

## Event envelope

A canonical event should include event_id, event_type, schema_version, event_time, time_source, project_id, task_id, worker_id, execution_instance_id, actor, source_adapter, correlation_id, causation_id, payload, evidence_refs, integrity metadata, and privacy classification.

Use UTC timestamps and record clock source/uncertainty where available. Do not infer trusted time from a timestamp string.

## Data flow

Adapters emit observations -> event validation -> policy/privacy filtering -> append-oriented event store -> correlation and timeline projection -> human/agent query -> export and continuity archive.

Events must preserve source attribution and distinguish missing telemetry from proof that an event did not happen.

## Integrity model

Hash chaining can detect later alteration of recorded bytes. It does not prove authorship, trusted time, truth, or completeness. Stronger guarantees require authenticated identities, signatures, trusted timestamping where available, protected keys, and independently controlled storage.

## Privacy

Capture minimum necessary data. Redact credentials and personal information. Record metadata instead of raw prompt or screen content when possible. Define retention, export, access, and deletion behavior before collecting sensitive telemetry.

## Operational requirements

Events should be idempotently ingested, versioned, correlatable, exportable, and robust to partial delivery. Unavailable metrics must be explicitly unavailable, never fabricated. Failed ingestion must not silently become a successful audit record.

## Working local ledger

A local append-only JSONL event ledger and rebuildable SQLite WAL index are implemented in the `src/zerg_observatory` package.

Install and run:

```bash
python -m pip install .
zerg-observatory append --ledger .zerg/events.jsonl --event-type TASK_DISPATCHED --actor zerg-hive --source-adapter local --privacy INTERNAL --payload-json '{"task_id":"task-001"}'
zerg-observatory verify --ledger .zerg/events.jsonl
zerg-observatory rebuild-index --ledger .zerg/events.jsonl
```

The JSONL stream is authoritative. Records use canonical JSON, payload SHA-256 digests, previous-event hashes, and event hashes. Appends are serialized with an OS file lock and fsynced. SQLite is a query projection that can be rebuilt from the verified stream.

The local unit suite has passed 9 tests. Hosted CI execution is pending confirmation. The hash chain detects in-stream modification but does not prove authorship, trusted time, completeness, or resistance to an administrator rewriting the entire log. Signed external checkpoints remain separate work.

This is a working ledger component, not yet a full telemetry collector, signed verification-receipt engine, or production dashboard.
## Machine-readable evidence assets

- [Event envelope schema](schemas/event-envelope.schema.json).
- [Evidence claim schema](schemas/evidence-claim.schema.json).
- [Event envelope example](examples/event-envelope.example.json).
- [Evidence claim example](examples/evidence-claim.example.json).
- [Architecture](docs/ARCHITECTURE.md), [repository descriptor](zerg-repository.json), [agent contract](AGENTS.md), and [LLM index](llms.txt).
