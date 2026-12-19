import re
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone
from pathlib import Path

from .core import Unit
from .parsing import as_date, parse
from .storage import digest, write_json


TRANSIENT = re.compile(rb"<script>\(function\(\)\{function c\(\)\{var b=a\.contentDocument[^<]*?window\.__CF\$cv\$params=.*?</script>", re.DOTALL)


def canonical(payload):
    return TRANSIENT.sub(b"", payload)


def candidates(root, dataset):
    if dataset == "tpex_legacy_market_day":
        for path in (root / "legacy").glob("*.html"):
            if re.fullmatch(r"\d{8}", path.stem):
                yield Unit(dataset, "TPEx", as_date(path.stem)), path
    elif dataset == "tpex_ohlc":
        for path in (root / "otc_monthly").glob("*.json"):
            match = re.fullmatch(r"(\d{6})_([1-9]\d{3})", path.stem)
            if match:
                yield Unit(dataset, "TPEx", as_date(match[1] + "01"), match[2]), path
        for path in (root / "january").glob("otc_*.json"):
            match = re.fullmatch(r"otc_([1-9]\d{3})", path.stem)
            if match:
                yield Unit(dataset, "TPEx", date(2000, 1, 1), match[1]), path
    else:
        raise ValueError("僅支援已知來源的上櫃官方舊日報或逐股月報快取")


def import_cache(client, dataset, root):
    root = Path(root).resolve(strict=True)
    source = client.source(dataset, "TPEx")
    collected = dict(candidates(root, dataset))
    accepted = defaultdict(list)
    for record in client.coverage(dataset, "TPEx"):
        if record["status"] != "complete" or record.get("reason") or not record["raw"]:
            continue
        unit = Unit(dataset, "TPEx", as_date(record["anchor"]), record["code"])
        local = collected.get(unit)
        official = client.store.checked(record["raw"], record["sha"])
        if not local or not official:
            continue
        local_bytes, official_bytes = local.read_bytes(), official.read_bytes()
        left, right = canonical(local_bytes), canonical(official_bytes)
        match = left == right
        if not match:
            try:
                stamp = datetime.fromisoformat(record["observed"])
                match = parse(left, source, unit, stamp).equals(parse(right, source, unit, stamp))
            except ValueError:
                match = False
        if match:
            accepted[unit.anchor.year].append({"unit": unit.key, "official_sha": record["sha"],
                                               "cache_sha": digest(local_bytes), "method": "bytes" if left == right else "parsed_table"})
    if not accepted:
        raise ValueError("沒有任何年度的快取通過比對；請先從官方端點取得同日期樣本")
    selected = [(unit, path) for unit, path in collected.items() if unit.anchor.year in accepted]

    def reuse(pair):
        unit, path = pair
        if not path.resolve().is_relative_to(root) or path.stat().st_size > 2_000_000:
            return "skipped"
        row, _ = client.run_unit(None, unit, source, cache=path,
                                 cache_evidence="既有官方回應快取；同年度樣本重新核對，逐檔驗證內容")
        return row["status"]

    with ThreadPoolExecutor(max_workers=client.workers) as pool:
        result = dict(Counter(pool.map(reuse, selected)))
    report = {"dataset": dataset, "matched_live_samples": dict(accepted), "statuses": result,
              "unaudited_years": sorted({unit.anchor.year for unit in collected} - accepted.keys())}
    write_json(client.store.meta / "cache_verification" / f"{dataset}.json", report)
    return report
