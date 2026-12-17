"""Append-only JSONL event ledger with a rebuildable SQLite WAL index.

The JSONL stream is authoritative. SQLite is a query projection and can be
rebuilt from a verified stream. A hash chain detects modification within the
stream, but does not by itself prove authorship, trusted time, or completeness.
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

from jsonschema import Draft202012Validator, FormatChecker

SCHEMA_PATH = Path(__file__).resolve().parent / "schemas" / "event-envelope-v0.2.schema.json"
GENESIS_HASH = "0" * 64
MAX_EVENT_BYTES = 1_048_576


class LedgerError(ValueError):
    """Raised when an event cannot safely be appended or verified."""


def canonical_json(value: Any) -> bytes:
    try:
        return json.dumps(
            value, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise LedgerError(f"event contains non-canonical JSON data: {exc}") from exc


def strict_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise LedgerError(f"duplicate JSON key: {key!r}")
        result[key] = value
    return result


@contextmanager
def _exclusive_lock(lock_path: Path) -> Iterator[None]:
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open("a+b") as handle:
        if os.name == "nt":
            import msvcrt
            handle.seek(0, os.SEEK_END)
            if handle.tell() == 0:
                handle.write(b"\\0")
                handle.flush()
            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_LOCK, 1)
            try:
                yield
            finally:
                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


class EventLedger:
    def __init__(self, ledger_path: str | Path, database_path: str | Path | None = None):
        self.ledger_path = Path(ledger_path)
        self.database_path = Path(database_path) if database_path else self.ledger_path.with_suffix(".sqlite3")
        self.lock_path = self.ledger_path.with_suffix(self.ledger_path.suffix + ".lock")
        schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
        Draft202012Validator.check_schema(schema)
        self.validator = Draft202012Validator(schema, format_checker=FormatChecker())
        self.ledger_path.parent.mkdir(parents=True, exist_ok=True)
        self.database_path.parent.mkdir(parents=True, exist_ok=True)

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.database_path, timeout=30)
        connection.execute("PRAGMA journal_mode=WAL")
        connection.execute("PRAGMA synchronous=FULL")
        connection.execute("""CREATE TABLE IF NOT EXISTS events (
            seq INTEGER PRIMARY KEY,
            event_id TEXT NOT NULL UNIQUE,
            event_hash TEXT NOT NULL UNIQUE,
            event_type TEXT NOT NULL,
            occurred_at TEXT NOT NULL,
            event_json TEXT NOT NULL
        )""")
        return connection

    def _read_verified_unlocked(self) -> tuple[list[dict[str, Any]], str]:
        events: list[dict[str, Any]] = []
        previous_hash = GENESIS_HASH
        seen_ids: set[str] = set()
        if not self.ledger_path.exists():
            return events, previous_hash
        with self.ledger_path.open("rb") as stream:
            for line_number, raw_line in enumerate(stream, start=1):
                if not raw_line.endswith(b"\\n"):
                    raise LedgerError(f"line {line_number}: incomplete trailing record")
                if len(raw_line) > MAX_EVENT_BYTES:
                    raise LedgerError(f"line {line_number}: event exceeds size limit")
                try:
                    event = json.loads(raw_line.decode("utf-8"), object_pairs_hook=strict_object)
                except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                    raise LedgerError(f"line {line_number}: invalid JSON: {exc}") from exc
                if not isinstance(event, dict):
                    raise LedgerError(f"line {line_number}: event must be an object")
                errors = sorted(self.validator.iter_errors(event), key=lambda error: error.message)
                if errors:
                    raise LedgerError(f"line {line_number}: schema rejection: {errors[0].message}")
                event_id = event["event_id"]
                if event_id in seen_ids:
                    raise LedgerError(f"line {line_number}: duplicate event_id {event_id}")
                seen_ids.add(event_id)
                integrity = event["integrity"]
                if integrity["prev_event_hash"] != previous_hash:
                    raise LedgerError(f"line {line_number}: previous hash does not match chain")
                payload_hash = hashlib.sha256(canonical_json(event["payload"])).hexdigest()
                if integrity["payload_sha256"] != payload_hash:
                    raise LedgerError(f"line {line_number}: payload digest mismatch")
                core = {key: value for key, value in event.items() if key != "integrity"}
                expected_hash = hashlib.sha256(canonical_json({
                    "event": core,
                    "payload_sha256": payload_hash,
                    "prev_event_hash": previous_hash,
                })).hexdigest()
                if integrity["event_hash"] != expected_hash:
                    raise LedgerError(f"line {line_number}: event hash mismatch")
                previous_hash = expected_hash
                events.append(event)
        return events, previous_hash

    def _index_matches(self, events: list[dict[str, Any]]) -> bool:
        if not self.database_path.exists():
            return False
        connection = self._connect()
        try:
            rows = connection.execute(
                "SELECT seq,event_id,event_hash,event_json FROM events ORDER BY seq"
            ).fetchall()
            if len(rows) != len(events):
                return False
            for expected_seq, (row, event) in enumerate(zip(rows, events), start=1):
                expected = (
                    expected_seq,
                    event["event_id"],
                    event["integrity"]["event_hash"],
                    canonical_json(event).decode("utf-8"),
                )
                if tuple(row) != expected:
                    return False
            return True
        finally:
            connection.close()

    def _sync_index(self, events: list[dict[str, Any]]) -> None:
        if self._index_matches(events):
            return
        connection = self._connect()
        try:
            with connection:
                connection.execute("DELETE FROM events")
                connection.executemany(
                    "INSERT INTO events(seq,event_id,event_hash,event_type,occurred_at,event_json) VALUES(?,?,?,?,?,?)",
                    [(
                        index, event["event_id"], event["integrity"]["event_hash"],
                        event["event_type"], event["occurred_at"],
                        canonical_json(event).decode("utf-8"),
                    ) for index, event in enumerate(events, start=1)],
                )
        finally:
            connection.close()

    def append(self, event: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(event, dict):
            raise LedgerError("event must be an object")
        if "integrity" in event:
            raise LedgerError("integrity metadata is generated by the ledger")
        record = dict(event)
        record.setdefault("schema_version", "0.2.0")
        record.setdefault("event_id", str(uuid.uuid4()))
        record.setdefault("occurred_at", datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z"))
        record.setdefault("time_source", "SYSTEM_CLOCK")
        with _exclusive_lock(self.lock_path):
            existing, previous_hash = self._read_verified_unlocked()
            if any(item["event_id"] == record.get("event_id") for item in existing):
                raise LedgerError(f"duplicate event_id: {record.get('event_id')}")
            try:
                self._sync_index(existing)
            except sqlite3.Error as exc:
                raise LedgerError(f"SQLite projection is unavailable before append: {exc}") from exc
            errors = sorted(self.validator.iter_errors({**record, "integrity": {
                "algorithm": "sha256-chain-v1", "payload_sha256": GENESIS_HASH,
                "prev_event_hash": previous_hash, "event_hash": GENESIS_HASH,
            }}), key=lambda error: error.message)
            if errors:
                raise LedgerError(f"event rejected by schema: {errors[0].message}")
            payload_hash = hashlib.sha256(canonical_json(record["payload"])).hexdigest()
            event_hash = hashlib.sha256(canonical_json({
                "event": record,
                "payload_sha256": payload_hash,
                "prev_event_hash": previous_hash,
            })).hexdigest()
            record["integrity"] = {
                "algorithm": "sha256-chain-v1",
                "payload_sha256": payload_hash,
                "prev_event_hash": previous_hash,
                "event_hash": event_hash,
            }
            encoded = canonical_json(record)
            if len(encoded) + 1 > MAX_EVENT_BYTES:
                raise LedgerError("event exceeds size limit")
            with self.ledger_path.open("ab") as stream:
                stream.write(encoded + b"\\n")
                stream.flush()
                os.fsync(stream.fileno())
            try:
                self._sync_index(existing + [record])
            except sqlite3.Error as exc:
                raise LedgerError(
                    f"event {record['event_id']} is durable in JSONL, but SQLite projection sync failed; run rebuild-index: {exc}"
                ) from exc
            return record

    def verify(self) -> dict[str, Any]:
        with _exclusive_lock(self.lock_path):
            events, tail = self._read_verified_unlocked()
            try:
                index_consistent = self._index_matches(events)
            except sqlite3.Error as exc:
                raise LedgerError(f"SQLite projection cannot be checked: {exc}") from exc
            return {
                "valid": True,
                "event_count": len(events),
                "last_event_hash": tail,
                "index_consistent": index_consistent,
            }

    def rebuild_index(self) -> dict[str, Any]:
        with _exclusive_lock(self.lock_path):
            events, tail = self._read_verified_unlocked()
            try:
                connection = self._connect()
            except sqlite3.Error as exc:
                raise LedgerError(f"cannot open SQLite projection: {exc}") from exc
            try:
                with connection:
                    connection.execute("DELETE FROM events")
                    connection.executemany(
                        "INSERT INTO events(seq,event_id,event_hash,event_type,occurred_at,event_json) VALUES(?,?,?,?,?,?)",
                        [(
                            index, event["event_id"], event["integrity"]["event_hash"],
                            event["event_type"], event["occurred_at"],
                            canonical_json(event).decode("utf-8"),
                        ) for index, event in enumerate(events, start=1)],
                    )
            finally:
                connection.close()
            return {"valid": True, "event_count": len(events), "last_event_hash": tail, "index_rebuilt": True}
