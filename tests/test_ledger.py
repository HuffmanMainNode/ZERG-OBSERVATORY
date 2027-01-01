import json
from pathlib import Path

import pytest

from zerg_observatory.ledger import EventLedger, LedgerError


def event(**overrides):
    base = {
        "event_type": "TASK_DISPATCHED",
        "actor": "test-runner",
        "source_adapter": "pytest",
        "privacy_classification": "INTERNAL",
        "payload": {"task_id": "task-1", "attempt": 1},
    }
    base.update(overrides)
    return base


def test_append_and_verify_chain(tmp_path: Path):
    ledger = EventLedger(tmp_path / "events.jsonl")
    first = ledger.append(event())
    second = ledger.append(event(event_type="TASK_FINISHED", payload={"exit_code": 0}))
    assert second["integrity"]["prev_event_hash"] == first["integrity"]["event_hash"]
    result = ledger.verify()
    assert result["valid"] is True
    assert result["event_count"] == 2


def test_rejects_supplied_integrity(tmp_path: Path):
    ledger = EventLedger(tmp_path / "events.jsonl")
    with pytest.raises(LedgerError, match="generated"):
        ledger.append(event(integrity={}))


def test_rejects_non_object_payload(tmp_path: Path):
    ledger = EventLedger(tmp_path / "events.jsonl")
    with pytest.raises(LedgerError, match="schema"):
        ledger.append(event(payload=["not", "object"]))


def test_detects_payload_tampering(tmp_path: Path):
    path = tmp_path / "events.jsonl"
    ledger = EventLedger(path)
    ledger.append(event())
    record = json.loads(path.read_text())
    record["payload"]["task_id"] = "tampered"
    path.write_text(json.dumps(record) + "\n")
    with pytest.raises(LedgerError, match="payload digest"):
        ledger.verify()


def test_detects_truncated_final_line(tmp_path: Path):
    path = tmp_path / "events.jsonl"
    ledger = EventLedger(path)
    ledger.append(event())
    path.write_bytes(path.read_bytes().rstrip(b"\n"))
    with pytest.raises(LedgerError, match="incomplete"):
        ledger.verify()


def test_rebuilds_sqlite_projection(tmp_path: Path):
    ledger = EventLedger(tmp_path / "events.jsonl")
    ledger.append(event())
    result = ledger.rebuild_index()
    assert result["index_rebuilt"] is True
    assert result["event_count"] == 1


def test_concurrent_appends_preserve_a_single_chain(tmp_path: Path):
    from concurrent.futures import ThreadPoolExecutor
    ledger = EventLedger(tmp_path / "events.jsonl")
    with ThreadPoolExecutor(max_workers=6) as pool:
        list(pool.map(lambda number: ledger.append(event(payload={"n": number})), range(18)))
    result = ledger.verify()
    assert result["valid"] is True
    assert result["event_count"] == 18
    assert result["index_consistent"] is True


def test_detects_sqlite_projection_tampering_and_rebuilds(tmp_path: Path):
    import sqlite3
    ledger = EventLedger(tmp_path / "events.jsonl")
    ledger.append(event())
    connection = sqlite3.connect(ledger.database_path)
    connection.execute("UPDATE events SET event_json='{}' WHERE seq=1")
    connection.commit()
    connection.close()
    assert ledger.verify()["index_consistent"] is False
    assert ledger.rebuild_index()["index_rebuilt"] is True
    assert ledger.verify()["index_consistent"] is True


def test_rejects_duplicate_event_id_before_appending(tmp_path: Path):
    import uuid
    ledger = EventLedger(tmp_path / "events.jsonl")
    event_id = str(uuid.uuid4())
    ledger.append(event(event_id=event_id))
    with pytest.raises(LedgerError, match="duplicate event_id"):
        ledger.append(event(event_id=event_id))
    assert ledger.verify()["event_count"] == 1


def test_append_idempotent_returns_existing_identical_event(tmp_path: Path):
    import uuid

    ledger = EventLedger(tmp_path / "events.jsonl")
    stable = event(
        event_id=str(uuid.uuid4()),
        schema_version="0.2.0",
        occurred_at="2026-12-31T20:00:00+00:00",
        time_source="SYSTEM_CLOCK",
    )
    first = ledger.append_idempotent(stable)
    second = ledger.append_idempotent(stable)
    assert second == first
    assert ledger.verify()["event_count"] == 1


def test_append_idempotent_rejects_changed_content_for_same_event_id(tmp_path: Path):
    import uuid

    ledger = EventLedger(tmp_path / "events.jsonl")
    event_id = str(uuid.uuid4())
    stable = event(
        event_id=event_id,
        schema_version="0.2.0",
        occurred_at="2026-12-31T20:00:00+00:00",
        time_source="SYSTEM_CLOCK",
    )
    ledger.append_idempotent(stable)
    with pytest.raises(LedgerError, match="different content"):
        ledger.append_idempotent({**stable, "payload": {"task_id": "changed"}})
    assert ledger.verify()["event_count"] == 1


def test_idempotent_duplicate_repairs_sqlite_projection(tmp_path: Path):
    import sqlite3
    import uuid

    ledger = EventLedger(tmp_path / "events.jsonl")
    stable = event(
        event_id=str(uuid.uuid4()),
        schema_version="0.2.0",
        occurred_at="2026-12-31T20:00:00+00:00",
        time_source="SYSTEM_CLOCK",
    )
    ledger.append_idempotent(stable)
    connection = sqlite3.connect(ledger.database_path)
    connection.execute("UPDATE events SET event_json='{}' WHERE seq=1")
    connection.commit()
    connection.close()
    assert ledger.verify()["index_consistent"] is False
    ledger.append_idempotent(stable)
    assert ledger.verify()["index_consistent"] is True
