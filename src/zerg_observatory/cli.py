"""CLI for appending and verifying Zerg Observatory events."""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from .ledger import EventLedger, LedgerError


def parser() -> argparse.ArgumentParser:
    root = argparse.ArgumentParser(prog="zerg-observatory")
    sub = root.add_subparsers(dest="command", required=True)
    append = sub.add_parser("append", help="append one event to the local ledger")
    append.add_argument("--ledger", type=Path, default=Path("events.jsonl"))
    append.add_argument("--event-type", required=True)
    append.add_argument("--actor", required=True)
    append.add_argument("--source-adapter", required=True)
    append.add_argument("--privacy", choices=["PUBLIC", "INTERNAL", "CONFIDENTIAL", "RESTRICTED"], default="INTERNAL")
    append.add_argument("--payload-json", required=True)
    verify = sub.add_parser("verify", help="verify the complete event hash chain")
    verify.add_argument("--ledger", type=Path, default=Path("events.jsonl"))
    rebuild = sub.add_parser("rebuild-index", help="rebuild SQLite projection from verified JSONL")
    rebuild.add_argument("--ledger", type=Path, default=Path("events.jsonl"))
    return root


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    ledger = EventLedger(args.ledger)
    try:
        if args.command == "append":
            try:
                payload = json.loads(args.payload_json)
            except json.JSONDecodeError as exc:
                raise LedgerError(f"payload is invalid JSON: {exc}") from exc
            if not isinstance(payload, dict):
                raise LedgerError("payload must decode to a JSON object")
            event = ledger.append({
                "event_type": args.event_type,
                "actor": args.actor,
                "source_adapter": args.source_adapter,
                "privacy_classification": args.privacy,
                "payload": payload,
            })
            print(json.dumps({"event_id": event["event_id"], "event_hash": event["integrity"]["event_hash"]}, sort_keys=True))
            return 0
        result = ledger.verify() if args.command == "verify" else ledger.rebuild_index()
        print(json.dumps(result, sort_keys=True))
        return 0
    except LedgerError as exc:
        print(f"REJECT: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
