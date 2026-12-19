"""Generate a clearly marked offline fixture for local integration tests."""

import argparse
import json
import math
import sys
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

import pyarrow as pa

from .corporate_actions import PRICE_SCHEMA
from .research_api import fingerprint, sha256_file
from .research_pool import COVERAGE_SCHEMA, FILTER_SCHEMA, MAIN_SCHEMA, coverage_row, rule_from, stamp
from .storage import write_json, write_table


FIXTURE = "twdata-synthetic-research-v1"
PRICE_START = date(2019, 12, 2)
START = date(2020, 3, 2)
END = date(2020, 7, 31)
PRICE_END = date(2020, 9, 15)
STOCK_COUNT = 10


def weekday_dates(start, end):
    for offset in range((end - start).days + 1):
        current = start + timedelta(days=offset)
        if current.weekday() < 5:
            yield current


def decimal_value(value):
    return Decimal(f"{value:.8f}")


def fixture_tables():
    main_pool, filtered_pool, prices, coverage = [], [], [], []
    last_close = [50.0 + member * 7 for member in range(STOCK_COUNT)]
    for session, day in enumerate(weekday_dates(PRICE_START, PRICE_END)):
        coverage.append(coverage_row(day, "TWSE", "calendar", "complete", FIXTURE))
        if START <= day <= END:
            coverage.extend(coverage_row(day, "TWSE", layer, "complete", FIXTURE, included=STOCK_COUNT)
                            for layer in ("main", "filtered", "prices", "events"))
        for member in range(STOCK_COUNT):
            identity = {"date": day, "market": "TWSE", "symbol": f"DEMO{member:02d}",
                        "security_id": f"fixture-security-{member:02d}"}
            if START <= day <= END:
                candidate = {**identity, "name": f"合成測試證券 {member + 1}", "listing_date": PRICE_START,
                             "product": "common", "industry": "半導體業", "source": FIXTURE, "reason": FIXTURE}
                main_pool.append({**candidate, "status": "tradable", "trade_observation": "positive",
                                  "partial_halt": False, "known_at": stamp(day, 8)})
                filtered_pool.append({**candidate, "status": "included", "cutoff": stamp(day, 9),
                                      "sector_evidence_date": day - timedelta(days=1)})
            change = .0005 + .00018 * member + .009 * math.sin(session * .17 + member * .49)
            open_price = last_close[member] * (1 + .002 * math.sin(session * .29 + member))
            close = last_close[member] * (1 + change)
            last_close[member] = close
            volume = 1000 + member * 80 + 11 * (session % 19)
            quote = {"open": decimal_value(open_price), "close": decimal_value(close),
                     "high": decimal_value(max(close, open_price) * 1.01),
                     "low": decimal_value(min(close, open_price) * .99)}
            prices.append({**identity, **quote, **{f"adjusted_{field}": value for field, value in quote.items()},
                           "volume": volume, "adjusted_volume": decimal_value(volume), "known_at": stamp(day, 13, 30),
                           "source": FIXTURE, "quality": "synthetic", "segment": 0, "basis_date": PRICE_END,
                           "events": "", "amount": decimal_value(volume * close), "share_factor": decimal_value(1),
                           "total_return": decimal_value(change)})
    return {kind: pa.Table.from_pylist(rows, schema=schema) for kind, rows, schema in (
        ("main_pool", main_pool, MAIN_SCHEMA), ("filtered_pool", filtered_pool, FILTER_SCHEMA),
        ("prices", prices, PRICE_SCHEMA), ("coverage", coverage, COVERAGE_SCHEMA),
    )}


def seed(root):
    root = Path(root).expanduser().resolve()
    root.mkdir(parents=True, exist_ok=True)
    marker = root / ".twdata-fixture.json"
    if marker.exists():
        if json.loads(marker.read_text(encoding="utf-8")) != {"fixture": FIXTURE}:
            raise ValueError("目錄含其他測試資料；請選一個新的合成測試目錄")
    elif any(root.iterdir()):
        raise ValueError("為避免混入正式資料，只能寫入空目錄或既有合成測試目錄")
    else:
        write_json(marker, {"fixture": FIXTURE})
    rule = rule_from("technology").document()
    part = {"start": START.isoformat(), "end": END.isoformat(), "price_start": PRICE_START.isoformat(),
            "price_end": PRICE_END.isoformat(), "gaps": [], "status": "complete"}
    partition_id = fingerprint({"fixture": FIXTURE, "rule": rule, "partition": part})
    base = root / "processed" / "research-v53"
    directory = base / "partitions" / str(START.year) / partition_id
    artifacts = {}
    for kind, table in fixture_tables().items():
        path = directory / f"{kind}.feather"
        write_table(path, table)
        artifacts[kind] = {"path": path.relative_to(root).as_posix(), "sha": sha256_file(path), "rows": table.num_rows}
    path = directory / "inputs.json"
    write_json(path, {"fixture": FIXTURE, "source": "synthetic"})
    artifacts["inputs"] = {"path": path.relative_to(root).as_posix(), "sha": sha256_file(path), "rows": 0}
    part |= {"key": partition_id, "artifacts": artifacts}
    write_json(directory / "manifest.json", part)
    run_id = fingerprint({"fixture": FIXTURE, "partition": partition_id})
    report = {"run_id": run_id, "start": START.isoformat(), "end": END.isoformat(), "mode": "adjusted", "rule": rule,
              "warmup_days": (START - PRICE_START).days, "tail_days": (PRICE_END - END).days,
              "status": "complete", "fixture": True, "partitions": [part]}
    write_json(base / "runs" / f"{run_id}.json", report)
    return {"research_run": run_id, "start": report["start"], "end": report["end"], "fixture": True}


def main():
    parser = argparse.ArgumentParser(description="生成不連網、不使用實際證券的整合測試資料")
    parser.add_argument("--research-root", required=True, type=Path, help="空目錄或本指令版本相同的測試目錄")
    args = parser.parse_args()
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    try:
        result = seed(args.research_root)
    except (OSError, ValueError) as error:
        parser.exit(2, f"{error}\n")
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
