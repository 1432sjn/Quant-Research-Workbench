"""Read official cache without running a research or adjusted-price pipeline.

No current roster, annual candidate list or after-close quote is promoted to a
historical pre-open membership proof. Source gaps remain first-class records.
"""

from collections import Counter, defaultdict, deque
from datetime import date, datetime, timedelta, timezone
import json
import pyarrow as pa

from .catalog import DATASETS
from .core import TAIPEI
from .corporate_actions import SOURCE_KINDS
from .research import Inputs, SNAPSHOTS, read_actions
from .research_pool import PoolRule, pool_rows, raw
from .products import classification
from .security_tags import PRODUCTS, labels


SOURCES = tuple(dict.fromkeys(("twse_calendar", "twse_market_day", "tpex_market_day", "tpex_legacy_market_day",
                              "twse_institutional", *SNAPSHOTS, *SOURCE_KINDS)))
ESB_START = date(2002, 1, 2)


def dates(start, end):
    start, end = date.fromisoformat(start), date.fromisoformat(end)
    for offset in range((end - start).days + 1):
        yield start + timedelta(days=offset)


def text_row(row):
    return json.loads(json.dumps(row, default=lambda value: value.isoformat() if hasattr(value, "isoformat") else str(value)))


class OfficialEvidence:
    fixture = False

    def __init__(self, client):
        self.client = client

    def index(self):
        sources = []
        for dataset in (*SOURCES, "esb_isin", "twse_historical_industry", "tpex_historical_industry"):
            config = DATASETS.get(dataset, {})
            records = self.client.coverage(dataset) if config else []
            # The inventory is metadata, not a full rehash of many GB of raw
            # responses on every page load. Artifacts are checksum-checked by
            # Inputs when actually consumed in a build.
            valid = [r for r in records if r["status"] in {"complete", "official_no_data"} and r.get("sha")]
            sources.append({"dataset": dataset, "market": config.get("market"), "url": config.get("url"),
                            "declared_start": config.get("declared_start"), "declared_end": config.get("declared_end"),
                            "cached_units": len(valid), "cached_start": min((r["anchor"] for r in valid), default=None),
                            "cached_end": max((r["anchor"] for r in valid), default=None),
                            "revisions": sorted({r["sha"] for r in valid}), "inventory_only": True,
                            "preopen_coverage_verified": False})
        return {"sources": sources, "policy": "free-official-only", "complete": False,
                "note": "來源清單顯示已索引快取；事後重建以同日市場報表和同月官方產業對照核驗，缺少完整市場證據仍列缺口。"}

    def collect(self, start, end, check, progress, *, prices=False, max_requests=100, retrospective=False):
        """Cache only registered official routes; collecting does not grant eligibility."""
        # Snapshot endpoints contain current observations. Capture them once;
        # never issue one current-roster request for every historical day.
        today = self.client.clock().isoformat()
        sources = (["twse_market_day", "tpex_market_day", *SOURCE_KINDS] if prices else
                   ["twse_calendar", *SNAPSHOTS, "tpex_delisting", "esb_isin"])
        if retrospective:
            from .retrospective import INDUSTRY, QUOTES
            sources = [*INDUSTRY, *QUOTES, *sources]
        sources = list(dict.fromkeys(source for source in sources if source in DATASETS))
        pending = deque()
        for source in sources:
            check()
            config = DATASETS[source]
            first = max(start, config.get("declared_start", start))
            last = min(end, config.get("declared_end", end))
            if first > last:
                continue
            if config["unit"] == "snapshot":
                first = last = today
            planned = self.client.plan(source, first, last, market=config["market"])
            if retrospective:
                # Fill recent gaps first, but remain deterministic when rerun.
                planned.reverse()
            units = deque(u["unit"] for u in planned if u["action"] in {"download", "rebuild"})
            if units:
                pending.append((source, config["market"], first, last, units, Counter(), 0))

        failures = []
        budget = min(max_requests, sum(len(item[4]) for item in pending))
        for attempt in range(budget):
            if not pending:
                break
            check()
            source, market, first, last, units, bad, strikes = pending.popleft()
            progress("fetching_pool", attempt, budget, "requests", source)
            result = self.client.fetch(source, first, last, market=market, unit_keys={units.popleft()},
                                       notice=lambda *_: check(), progress=lambda *_: check())
            problems = Counter(r["status"] for r in result["units"] if r["status"] not in {"complete", "official_no_data"})
            bad.update(problems)
            strikes = strikes + 1 if problems else 0
            # A failing source stops locally; each other source still gets a turn.
            if strikes < 3 and units:
                pending.append((source, market, first, last, units, bad, strikes))
            elif bad:
                failure = {"dataset": source, "statuses": dict(bad)}
                if units:
                    failure.update(reason="consecutive_source_failures", remaining_units=len(units))
                failures.append(failure)
        for source, _, _, _, units, bad, _ in pending:
            gap = {"dataset": source, "reason": "bounded_batch_limit", "remaining_units": len(units)}
            if bad:
                gap["statuses"] = dict(bad)
            failures.append(gap)
        return failures

    def membership(self, start, end, check, progress):
        rows, coverage, references = [], [], {}
        for year in range(int(start[:4]), int(end[:4]) + 1):
            check()
            first, last = max(start, f"{year}-01-01"), min(end, f"{year}-12-31")
            left, right = date.fromisoformat(first), date.fromisoformat(last)
            # Previous-session identity/sector observations can support the open.
            lower = left - timedelta(days=15)
            inputs = Inputs(self.client, SOURCES, lower, right)
            for source in SOURCES:
                for record in inputs.records(source, revisions=True):
                    if record.get("sha") and inputs.path(record):
                        references[record["sha"]] = {"dataset": source, "url": record["url"], "sha256": record["sha"],
                                                      "retrieved_at": record["observed"]}
            # Without even a roster capture known by this year's end, the
            # entire pre-open universe is unverified. Scanning millions of
            # after-close quotes cannot fix that; retain the date-level gap
            # instead of manufacturing millions of unknown member identities.
            roster_sources = ("twse_isin", "twse_products", "tpex_isin", "tpex_products")
            roster_days = [datetime.fromisoformat(r["observed"]).astimezone(TAIPEI).date()
                           for source in roster_sources for r in inputs.records(source, revisions=True)
                           if r["status"] == "complete" and inputs.path(r)]
            evaluation_start = max(left, min(roster_days, default=date.max))
            if evaluation_start <= right:
                _, candidates, native_coverage, _ = pool_rows(inputs, evaluation_start, right,
                    PoolRule("management", products=tuple(PRODUCTS)), lower, right)
            else:
                candidates, native_coverage = [], []
            # The roster only gates membership. Keep historical closure evidence
            # for the dates skipped by the candidate scan, even in a year with
            # a usable roster captured late in the year.
            sessions = {r["年月日"] for _, r, _ in inputs.rows("twse_calendar")}
            months = inputs.calendar_window()
            report_days = {"TWSE": inputs.anchors("twse_market_day"), "TPEx": inputs.anchors("tpex_market_day")}
            complete = {(r["market"], r["date"], r["product"]) for r in native_coverage
                        if r["layer"] == "filtered" and r["status"] == "complete"}
            for row in candidates:
                if row.get("product") is not None and row["product"] not in PRODUCTS:
                    continue
                value = dict(row)
                if row["status"] == "included" and (row["market"], row["date"], row.get("product")) not in complete:
                    value.update(status="unknown", reason="missing_preopen_status_coverage")
                value["tags"] = labels(value)
                value["issuer_id"] = None  # Not derivable by trimming a preferred-share code.
                rows.append(text_row(value))
            # The registered emerging-market ISIN capture is an observation,
            # not proof of an exhaustive historical pre-open trading universe.
            esb = Inputs(self.client, ("esb_isin",), left, right)
            for record, row, known in esb.rows("esb_isin", revisions=True):
                observed_day = known.astimezone(TAIPEI).date()
                if not left <= observed_day <= right:
                    continue
                terms = raw(row)
                product = classification(terms.get("CFI", ""), terms.get("官方品項", "").replace("興櫃", ""))
                if product not in PRODUCTS:
                    continue
                cutoff = datetime.combine(observed_day, datetime.min.time().replace(hour=9), TAIPEI)
                visible = known <= cutoff
                rows.append({"date": str(observed_day), "market": "ESB", "symbol": row["代號"],
                    "security_id": terms.get("ISIN") if visible else None, "issuer_id": None,
                    "name": row.get("個股名稱"), "product": product if visible else None,
                    "industry": terms.get("產業類別") if visible else None, "status": "unknown",
                    "reason": "missing_preopen_status_coverage", "cutoff": cutoff.isoformat(),
                    "source": record["url"], "tags": []})
                references[record["sha"]] = {"dataset": "esb_isin", "url": record["url"], "sha256": record["sha"], "retrieved_at": record["observed"]}
            calendar = {(r["market"], str(r["date"])): r for r in native_coverage if r["layer"] == "calendar"}
            for day in dates(first, last):
                for market in ("TWSE", "TPEx", "ESB"):
                    native = calendar.get((market, str(day)))
                    closed = native is not None and native["status"] == "closed"
                    if native is None and market in report_days:
                        closed = (day not in sessions and day not in report_days[market]
                                  and day < min(inputs.today, months.get(day.replace(day=1), date.min)))
                    state = "not_established" if market == "ESB" and day < ESB_START else (
                        "closed" if closed else "complete"
                        if all((market, day, product) in complete for product in PRODUCTS) else "unknown")
                    coverage.append({"date": str(day), "market": market, "status": state,
                                     "reason": "market_not_established" if state == "not_established" else
                                     "official_sources_verified" if state == "complete" else
                                     "official_calendar" if state == "closed" else "missing_preopen_universe_evidence"})
            progress("building_pool", year - int(start[:4]) + 1, int(end[:4]) - int(start[:4]) + 1, "years")
        return {"rows": rows, "coverage": coverage, "references": list(references.values()), "fixture": False}

    def prices(self, start, end, securities, check, progress):
        if not securities:
            return {"prices": {}, "events": {}, "event_coverage": {}, "fixture": False}
        inputs = Inputs(self.client, SOURCES, date.fromisoformat(start), date.fromisoformat(end))
        wanted = defaultdict(set)
        for row in securities:
            wanted[row["market"], row["symbol"]].add(row["security_id"])
        prices = defaultdict(list)
        for source in ("twse_market_day", "tpex_market_day", "tpex_legacy_market_day"):
            for record, row, known in inputs.rows(source, revisions=True):
                check()
                if not start <= str(row["年月日"]) <= end:
                    continue
                identities = wanted.get((row["市場"], row["代號"]), set())
                if len(identities) != 1:
                    continue  # A reused code needs a dated identity, never a guess.
                security = next(iter(identities))
                prices[security].append({"date": str(row["年月日"]), "security_id": security,
                    "market": row["市場"], "symbol": row["代號"], "available_at": known.isoformat(),
                    "open": row.get("開盤價"), "high": row.get("最高價"), "low": row.get("最低價"),
                    "close": row.get("收盤價"), "volume": row.get("成交股數"),
                    "source": record["url"], "source_revision": record["sha"], "retrieved_at": record["observed"]})
        events = defaultdict(list)
        for action in read_actions(inputs, (), date.fromisoformat(start), date.fromisoformat(end)):
            identities = wanted.get((action.market, action.symbol), set())
            if len(identities) != 1:
                continue
            terms = json.loads(action.terms)
            events[next(iter(identities))].append({"event_id": action.event_id, "version": action.version,
                "date": str(action.effective_date), "available_at": action.available_at.isoformat(),
                "kind": action.kind, "status": action.status, "before": terms.get("_事件前價格"),
                "reference": terms.get("_事件參考價"), "verified": bool(action.reference_factor), "source": action.source,
                "cash_per_old_share": action.cash_per_old_share, "share_ratio": action.share_ratio})
        # Annual event reports with known omissions cannot prove that no other
        # rights, merger, correction or distribution exists in the interval.
        return text_row({"prices": dict(prices), "events": dict(events), "event_coverage": {}, "fixture": False})

    def observations(self, start, end, members, fields, check, progress, *, fetch=False, retain_unverified=False):
        """Reuse existing native-frequency official field parsers, not forward-fill."""
        from .pool_fields import (FIELDS, DURATION, catalog, dated_identity, field_groups,
                                  historical_rows, plan_group, source_units)
        if not fields:
            return {"rows": [], "gaps": []}
        eligible = [r for r in members if start <= r["date"] <= end and r["market"] in {"TWSE", "TPEx"}]
        if not eligible:
            return {"rows": [], "gaps": [{"layer": "fields", "field": f, "reason": "no_verified_identity"} for f in fields]}
        markets = sorted({r["market"] for r in eligible})
        groups = field_groups(fields, markets, "native")
        candidates = defaultdict(dict)
        for row in eligible:
            day = date.fromisoformat(row["date"])
            first, last = candidates[row["market"]].get(row["symbol"], (day, day))
            candidates[row["market"]][row["symbol"]] = min(first, day), max(last, day)
        report = {"partitions": [{"start": start, "end": end, "price_start": start, "price_end": end}]}
        request = {"start": start, "end": end, "grain": "native"}
        requests = 0
        for group in groups:
            plan_group(self.client, group, request, report, candidates, check)
            if fetch:
                from .pool_fields import required_columns
                for batch in group["requests"]:
                    for unit, action in batch["units"].items():
                        if action not in {"download", "rebuild"} or requests >= 100:
                            continue
                        check()
                        requests += 1
                        self.client.fetch(group["dataset"], batch["start"], batch["end"], code=batch["code"],
                            market=group["market"], unit_keys={unit}, notice=lambda *_: check(),
                            progress=lambda *_: check(), required_fields=required_columns(group))
        records = source_units(self.client, groups, check)
        table = pa.Table.from_pylist([{**r, "date": date.fromisoformat(r["date"])} for r in eligible])
        resolve_native = dated_identity(table, table, membership_window=(date.fromisoformat(start), date.fromisoformat(end)))
        products = {(r["market"], r["symbol"], r["date"]): r for r in eligible}
        preferred_without_issuer = {(r["market"], r["symbol"]) for r in eligible
                                    if r["product"] == "preferred" and not r.get("issuer_id")}
        def resolve(market, symbol, day, *, exact):
            row = products.get((market, symbol, str(day)))
            # Issuer fields for preferred shares require an evidenced issuer
            # mapping. A common-stock numeric code must not be guessed.
            if (market, symbol) in preferred_without_issuer:
                return None
            return resolve_native(market, symbol, day, exact=exact)
        issues = Counter()
        observed = list(historical_rows(self.client, catalog(fields), groups, records, resolve,
            date.fromisoformat(start), date.fromisoformat(end), issues, check, strict_daily_publication=True, retain_unverified=retain_unverified))
        gaps = [{"layer": "fields", "field": f, "market": m, "reason": reason, "count": count}
                for (f, m, reason), count in issues.items() if count]
        # Verify expected native periods rather than declaring complete after
        # merely finding one observation in a multi-year request.
        keys = set()
        for row in observed:
            native = FIELDS[row["field_id"]].native
            period = str(row["date"]) if native == "day" else str(row["date"])[:7] if native == "month" else f"{row['date'].year}-Q{(row['date'].month-1)//3+1}"
            keys.add((row["field_id"], row["security_id"], period))
        missing = Counter()
        expected = set()
        for row in eligible:
            for field in fields:
                if row["product"] not in FIELDS[field].products:
                    continue
                native = FIELDS[field].native
                day = date.fromisoformat(row["date"])
                period = row["date"] if native == "day" else row["date"][:7] if native == "month" else f"{day.year}-Q{(day.month-1)//3+1}"
                expected.add((field, row["security_id"], period))
        for field, security, period in expected - keys:
            missing[field] += 1
        gaps.extend({"layer": "fields", "field": f, "reason": "missing_native_period", "count": count} for f, count in missing.items())
        return text_row({"rows": observed, "gaps": gaps})
