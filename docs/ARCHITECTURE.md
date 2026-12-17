# Observatory Architecture

## Purpose
Provide a common event and evidence model for multi-agent execution, with a distinction between reported activity and independently supported results.

## Event pipeline
Runtime adapters and artifact collectors -> event validation -> privacy filtering -> append-oriented storage -> correlation and timeline projection -> query/export -> continuity archive.

## Event envelope
Stable event ID, schema version, event type, timestamp, time source, project/task/worker/execution IDs, actor, adapter, correlation and causation IDs, payload, evidence references, integrity metadata, and privacy classification.

## Evidence model
CLAIMED, OBSERVED, VERIFIED, NOT_ASSESSED, and DISPUTED are separate states. Every VERIFIED label must identify the specific claim and verification method.

## Reliability
Support idempotent ingestion, partial delivery, retry-safe event IDs, ordering metadata, and explicit gaps. A missing event is not proof that an action did not occur.

## Integrity
Hash chaining detects some post-capture alteration but does not prove authorship, trusted time, or truth. Signatures require authenticated identities and protected keys.

## Privacy
Minimize raw prompt and media capture. Redact secrets. Define retention, access, export, and deletion semantics before collecting sensitive content.

## Status
Event taxonomy and architecture proposal. No production event collector or tamper-proof ledger is claimed.