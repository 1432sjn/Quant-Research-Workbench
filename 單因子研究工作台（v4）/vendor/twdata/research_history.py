"""Audited historical stock-pool evidence, separate from eligibility observations."""

import json
import re
from datetime import date, datetime, time
from pathlib import Path
from urllib.parse import urlsplit

from .core import TAIPEI
from .storage import digest


SCHEMA = "twdata.historical_stock_pool_evidence.v1"
DIRECTORY = "historical-stock-pool"
MARKETS = {"TWSE", "TPEx"}
SYMBOL = re.compile(r"[0-9A-Z]{2,12}")
SHA = re.compile(r"[0-9a-f]{64}")
OFFICIAL_DOMAINS = ("twse.com.tw", "tpex.org.tw")


class HistoryIntegrity(ValueError):
    """The installed evidence cannot be read or verified."""


def official_url(value):
    url = urlsplit(value)
    return (url.scheme == "https" and url.netloc == url.hostname and url.hostname
            and any(url.hostname == root or url.hostname.endswith("." + root) for root in OFFICIAL_DOMAINS))


def aware(value):
    stamp = datetime.fromisoformat(value)
    if stamp.utcoffset() is None:
        raise ValueError("歷史證據的時間必須包含時區。")
    return stamp


def child(root, relative):
    """Read evidence only from the selected root without following filesystem aliases."""
    path = root / relative
    if not path.is_relative_to(root) or path.resolve() != path:
        raise HistoryIntegrity("歷史證據檔案路徑不符。")
    return path


def read_verified(root, path, sha):
    if not isinstance(sha, str) or not SHA.fullmatch(sha):
        raise HistoryIntegrity("歷史證據識別碼不符。")
    body = child(root, path).read_bytes()
    if digest(body) != sha:
        raise HistoryIntegrity("歷史證據檔案校驗失敗。")
    return body


def validate_lookup(day, market, symbol):
    if type(day) is str:
        canonical = date.fromisoformat(day)
        if canonical.isoformat() != day:
            raise ValueError("日期請使用 YYYY-MM-DD。")
        day = canonical
    if type(day) is not date or not isinstance(market, str) or market not in MARKETS or not isinstance(symbol, str) or not SYMBOL.fullmatch(symbol):
        raise ValueError("請提供日期、TWSE 或 TPEx，以及 2–12 碼證券代號。")
    return day


def candidate_as_of(index, ticker, day):
    if not index["baseline_date"] <= day <= index["end"]:
        return "outside_evidence_window"
    state = "candidate" if ticker.get("baseline") else "no_candidate_record"
    disputed = False
    for move in ticker.get("movements", ()):
        if move.get("alternate_effective_date"):
            left, right = sorted((move["effective_date"], move["alternate_effective_date"]))
            disputed |= left <= day < right
        if move["effective_date"] <= day and move["candidate_effect"]:
            state = "candidate" if move["kind"] == "entry" else "removed_from_candidates"
    return "effective_date_disputed" if disputed else state


def present(root, revision, index, day, market, symbol):
    text_day = day.isoformat()
    cutoff = datetime.combine(day, time(9), TAIPEI)
    ticker = index["tickers"].get(market, {}).get(symbol, {})
    observations = [item for item in ticker.get("observations", ()) if item["report_date"] <= text_day]
    movements = [item for item in ticker.get("movements", ())
                 if min(item["effective_date"], item.get("alternate_effective_date") or item["effective_date"]) <= text_day]
    historical, by_cutoff = [], []
    for event in ticker.get("events", ()):
        effective = event["effective_date"]
        published = aware(event["published_at"]) if event.get("published_at") else None
        if effective <= text_day:
            historical.append(event)
        if published is not None and published <= cutoff:
            if effective != text_day:
                at_open = effective < text_day
            else:
                at_open = aware(event["effective_at"]) <= cutoff if event.get("effective_at") else None
            by_cutoff.append({**event, "effective_by_open": at_open})
    ids = {ref["source"] for items in (observations, movements, historical, by_cutoff)
           for item in items for ref in item["references"]}
    sources = {}
    for key in sorted(ids):
        source = index["sources"][key]
        if not official_url(source["url"]):
            raise HistoryIntegrity("歷史證據含未核准的官方來源網址。")
        stamp = aware(source["captured_at"])
        payload = read_verified(root, Path("captures") / source["sha256"], source["sha256"])
        if len(payload) != source["bytes"]:
            raise HistoryIntegrity("歷史證據原件長度不符。")
        sources[key] = {**source, "captured_at": stamp.isoformat()}
    return {"status": "available", "revision": revision, "scope": {"start": index["baseline_date"], "end": index["end"]},
            "candidate_status": candidate_as_of(index, ticker, text_day), "observations": observations,
            "movements": movements, "retrospective_events": historical, "announcements_by_open": by_cutoff, "sources": sources}


def lookup(output_root, day, market, symbol):
    day = validate_lookup(day, market, symbol)
    root = Path(output_root).resolve() / "metadata" / DIRECTORY
    try:
        pointer_path = child(root, Path("current.json"))
        if not pointer_path.exists():
            result = {"status": "not_installed", "announcements_by_open": [], "retrospective_events": [],
                      "observations": [], "movements": [], "sources": {}}
        else:
            pointer = json.loads(pointer_path.read_bytes())
            revision = pointer["revision"]
            if pointer["schema"] != SCHEMA or not isinstance(revision, str) or not SHA.fullmatch(revision):
                raise HistoryIntegrity("歷史證據版本格式不符。")
            index = json.loads(read_verified(root, Path("indexes") / f"{revision}.json", revision))
            if index["schema"] != SCHEMA or index["formal_eligible"] is not False:
                raise HistoryIntegrity("歷史證據不能作為正式成員資格的來源。")
            result = present(root, revision, index, day, market, symbol)
    except HistoryIntegrity:
        raise
    except (OSError, KeyError, TypeError, ValueError) as error:
        raise HistoryIntegrity("歷史股票池證據無法驗證。") from error
    return {"date": day.isoformat(), "market": market, "symbol": symbol,
            "cutoff": datetime.combine(day, time(9), TAIPEI).isoformat(),
            "formal_eligible": False, "membership_status": "unverified", **result}
