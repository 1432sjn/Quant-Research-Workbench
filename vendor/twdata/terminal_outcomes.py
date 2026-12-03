"""Load reviewed official cash settlement evidence for fixed-horizon outcome labels.

Only a locally reviewed version in the research root is accepted. The public
pool API cannot submit facts, paths, or a review. Originals remain immutable;
this index neither verifies market-wide coverage nor changes selection or prices.
"""
from collections import defaultdict
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
import json
from pathlib import Path

import pyarrow as pa

from .core import TAIPEI
from .research_history import SHA, SYMBOL, aware, child, official_url, read_verified


KIND = "cash_settlements_v1"
SCHEMA = "twdata.reviewed_cash_settlements.v1"
DIRECTORY = "official-cash-settlements"
TABLE = pa.schema([
    ("date", pa.date32()), ("security_id", pa.string()), ("last_trading_date", pa.date32()),
    ("settled_at", pa.timestamp("us", tz="UTC")), ("available_at", pa.timestamp("us", tz="UTC")),
    ("cash_per_old_share", pa.decimal128(28, 8)), ("currency", pa.string()), ("status", pa.string()),
    ("event_id", pa.string()), ("source", pa.string()), ("source_revision", pa.string()),
])
REQUIRED = set(TABLE.names) | {"market", "symbol", "captured_at", "evidence_location"}
MAX_INDEX_BYTES, MAX_ORIGINAL_BYTES = 8 * 1024 * 1024, 32 * 1024 * 1024


def calendar_day(text):
    value = date.fromisoformat(text)
    if text != value.isoformat():
        raise ValueError("Use YYYY-MM-DD for a civil date.")
    return value


def limited_read(root, relative, sha=None, *, limit=MAX_INDEX_BYTES):
    path = child(root, relative)
    if not 0 < path.stat().st_size <= limit:
        raise ValueError("Invalid evidence file size.")
    return path.read_bytes() if sha is None else read_verified(root, relative, sha)


def parse_record(row, original, check):
    if (set(row) != REQUIRED or row["market"] not in {"TWSE", "TPEx"} or not SYMBOL.fullmatch(row["symbol"])
            or any(not isinstance(row[key], str) or not 1 <= len(row[key].strip()) <= 240
                   for key in ("security_id", "event_id", "evidence_location"))
            or not official_url(row["source"]) or not SHA.fullmatch(row["source_revision"])):
        raise ValueError("Invalid official source, security, or evidence locator.")
    effective = calendar_day(row["date"])
    last = calendar_day(row["last_trading_date"]) if row["last_trading_date"] is not None else None
    captured, available = aware(row["captured_at"]), aware(row["available_at"])
    if available > captured or last is not None and last >= effective:
        raise ValueError("Evidence dates are inconsistent.")
    status, settled, cash = row["status"], row["settled_at"], row["cash_per_old_share"]
    if status == "verified_final_cash":
        if last is None or not isinstance(settled, str) or not isinstance(cash, str) or row["currency"] != "TWD":
            raise ValueError("Cash settlement requires a last trade, completed settlement, and TWD per old share.")
        settled, cash = aware(settled), Decimal(cash)
        if (not cash.is_finite() or cash < 0 or cash >= Decimal("1e20") or cash != cash.quantize(Decimal(".00000001"))
                or settled > available or settled.astimezone(TAIPEI).date() < effective):
            raise ValueError("Cash payout or settlement timing is invalid.")
    elif status not in {"unresolved", "cancelled"} or settled is not None or cash is not None:
        raise ValueError("An uncertain or cancelled outcome cannot include cash terms.")
    check()
    original(row["source_revision"])
    clean = {name: row[name] for name in TABLE.names}
    return (row["market"], row["symbol"], row["security_id"]), {
        **clean, "date": effective, "last_trading_date": last, "available_at": available,
        "settled_at": settled, "cash_per_old_share": cash,
    }


def load(output_root, check=lambda: None):
    """Return an immutable reviewed index and parsed rows; missing index is supported."""
    root = Path(output_root).resolve() / "metadata" / DIRECTORY
    try:
        pointer = child(root, Path("current.json"))
        if not pointer.exists():
            return None, []
        marker = json.loads(limited_read(root, Path("current.json"), limit=4096))
        revision = marker["revision"]
        if marker["schema"] != SCHEMA or not SHA.fullmatch(revision):
            raise ValueError("Review pointer schema differs.")
        document = json.loads(limited_read(root, Path("indexes") / f"{revision}.json", revision))
        if document["schema"] != SCHEMA or not isinstance(document["rows"], list):
            raise ValueError("Review index schema differs.")
        verified, versions, identities = set(), {}, {}

        def original(sha):
            if sha not in verified:
                limited_read(root, Path("captures") / sha, sha, limit=MAX_ORIGINAL_BYTES)
                verified.add(sha)

        for row in document["rows"]:
            identity, entry = parse_record(row, original, check)
            event = entry["event_id"]
            key = event, entry["available_at"]
            if identities.setdefault(event, identity) != identity or key in versions:
                raise ValueError("Conflicting event identity or duplicate reviewed edition.")
            versions[key] = (identity, entry)
        return revision, sorted(versions.values(), key=lambda item: (item[1]["date"], item[0],
                                                                     item[1]["event_id"], item[1]["available_at"]))
    except (OSError, ValueError, AttributeError, TypeError, KeyError, InvalidOperation) as error:
        raise ValueError("官方現金結算證據無法通過原件或版本校驗。") from error


def partition_review(rows, members, windows):
    """Keep all editions of any in-window event, even if a correction moves it outside."""
    events, output = defaultdict(list), defaultdict(list)
    for identity, row in rows:
        if identity in members:
            events[row["event_id"]].append(row)
    for editions in events.values():
        def physical_partition(row):
            effective = row["date"].isoformat()
            return next((key for key, first, last in windows if first <= effective <= last), None)

        partitions = [physical_partition(row) for row in editions]
        anchor = next((key for key in partitions if key is not None), None)
        if anchor is not None:
            for key, row in zip(partitions, editions, strict=True):
                output[key or anchor].append(row)
    return {key: pa.Table.from_pylist(part, schema=TABLE) for key, part in output.items()}
