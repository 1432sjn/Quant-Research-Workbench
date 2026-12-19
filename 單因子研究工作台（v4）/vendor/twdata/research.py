"""V5.3 batch service shared by the CLI, workbench and research consumers."""

import json
import re
from collections import Counter, defaultdict
from dataclasses import asdict, replace
from datetime import date, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.feather as feather
import httpx

from .core import START, SUCCESS, TAIPEI, Unit
from .corporate_actions import SOURCE_KINDS, Action, action_from, effective_versions, event_table, normalize, process_prices
from .products import REGISTRY
from .research_history import lookup as historical_lookup
from .research_pool import (CLOUD_START, COVERAGE_SCHEMA, FILTER_SCHEMA, MAIN_SCHEMA, MARKETS, SECTORS,
                            coverage_row, pool_rows, rule_from)
from .storage import Store, digest, write_json, write_table
from .universe import halt_intervals

FIRST = date(2020, 1, 1)
SNAPSHOTS = tuple(dict.fromkeys(source for sources in REGISTRY.values() for source in sources)) + (
    "twse_delisting", "twse_halts", "tpex_halts", "twse_etf_split_notice",
)
BASIC = ("twse_calendar", "twse_market_day", "tpex_market_day", "tpex_delisting")
UNCONNECTED = {"merger", "acquisition", "spinoff", "liquidation", "symbol_change", "rights_issue", "stock_dividend"}
TABLES = ("main_pool", "filtered_pool", "coverage", "events", "prices")
ENGINE = digest(b"".join(Path(__file__).with_name(name).read_bytes() for name in (
    "research.py", "research_pool.py", "corporate_actions.py", "sources.toml",
)))


def fingerprint(value):
    return digest(json.dumps(value, sort_keys=True, ensure_ascii=False, default=str).encode("utf-8"))


def time_of(record):
    return datetime.fromisoformat(record["observed"])


class Inputs:
    def __init__(self, client, sources, start, end):
        self.client, self.today = client, client.clock()
        self.current, self.history, self.by_unit = {}, {}, defaultdict(list)
        self.issues, self._halt_cache, self._paths = [], {}, {}
        self.tokens = []
        for source in sources:
            if source in SNAPSHOTS:
                lower, upper = START, self.today
            elif source in {"twse_calendar", "tpex_delisting"}:
                lower, upper = START, end
            elif source in SOURCE_KINDS:
                lower, upper = start.replace(month=1, day=1), end
            else:
                lower, upper = start, end

            def within(row):
                return lower.isoformat() <= row["anchor"] <= upper.isoformat() and (
                    source != "twse_institutional" or row["unit"].rpartition("-sector-")[2] in SECTORS)

            self.current[source] = [row for row in client.coverage(source) if within(row)]
            history = [row for row in client.revisions(source) if within(row)]
            seen = {(row["market"], row["unit"], row["sha"]) for row in history}
            history.extend(row for row in self.current[source] if row["status"] in SUCCESS
                           and (row["market"], row["unit"], row["sha"]) not in seen)
            self.history[source] = sorted(history, key=time_of)
            observed_keys = {(row["unit"], row["observed"], row["sha"]) for row in self.history[source]}
            for row in self.history[source]:
                self.by_unit[source, row["market"], row["unit"]].append(row)
            for row in self.current[source] + self.history[source]:
                product = row.get("product")
                path = client.store.root / product if product else None
                stat = path.stat() if path and path.is_file() else None
                self.tokens.append((source, row["unit"], row["status"], row["observed"] if (row["unit"], row["observed"], row["sha"]) in observed_keys else None,
                                    row["sha"], row["product_sha"], stat.st_size if stat else None, stat.st_mtime_ns if stat else None))

    def anchors(self, source):
        return {date.fromisoformat(row["anchor"]) for row in self.current.get(source, ())
                if row["status"] == "complete" and self.path(row) is not None}

    def calendar_window(self):
        return {date.fromisoformat(row["anchor"]): time_of(row).astimezone(TAIPEI).date()
                for row in self.current.get("twse_calendar", ()) if row["status"] == "complete" and self.path(row)}

    def path(self, record):
        expected = record.get("product_sha")
        key = (record.get("product"), expected)
        if key not in self._paths:
            self._paths[key] = self.client.store.checked(*key)
        path = self._paths[key]
        if path is None:
            issue = (record["dataset"], record["unit"], "missing_or_damaged_input")
            if issue not in self.issues:
                self.issues.append(issue)
        return path

    def records(self, source, revisions=False, cutoff=None):
        if not revisions:
            rows = self.current.get(source, ())
            if source in SNAPSHOTS:
                rows = [max(rows, key=time_of)] if rows else []
            return rows
        rows = self.history.get(source, ())
        if cutoff is not None:
            rows = [row for row in rows if time_of(row) <= cutoff]
            if source in SNAPSHOTS:
                rows = [rows[-1]] if rows else []
        return rows

    def rows(self, source, revisions=False, cutoff=None):
        for record in self.records(source, revisions, cutoff):
            if record["status"] != "complete":
                continue
            path = self.path(record)
            if path is None:
                continue
            observed = time_of(record)
            versions = self.by_unit.get((source, record["market"], record["unit"]), ())
            first = bool(versions and versions[0]["observed"] == record["observed"])
            for row in feather.read_table(path).to_pylist():
                published = row.get("發布時間")
                known = published if first and published and source not in SNAPSHOTS else max(observed, published or observed)
                if cutoff is None or known <= cutoff:
                    yield record, row, known

    def is_current(self, record, cutoff, known):
        return known <= cutoff and not any(time_of(record) < time_of(other) <= cutoff for other in
            self.by_unit[record["dataset"], record["market"], record["unit"]])

    def halts(self, source, cutoff):
        records = self.records(source, revisions=True, cutoff=cutoff)
        key = (source, tuple((row["unit"], row["observed"], row["sha"], row["product_sha"]) for row in records))
        if key not in self._halt_cache:
            self._halt_cache[key] = halt_intervals(row for _, row, _ in self.rows(source, revisions=True, cutoff=cutoff))
        return self._halt_cache[key]

    def snapshot(self, source, day, *, cutoff=None):
        anchor = str(day.replace(month=1, day=1)) if source == "tpex_delisting" else str(day)
        # History is chronological. Select the latest capture within the relevant evidence window.
        for record in reversed(self.history.get(source, ())):
            if record["anchor"] != anchor or record["status"] not in SUCCESS:
                continue
            observed = time_of(record)
            if observed.astimezone(TAIPEI).date() == day and (cutoff is None or observed <= cutoff):
                return observed if self.path(record) else None
        return None


def read_actions(inputs, supplied, start, end):
    actions = list(supplied)
    for source in SOURCE_KINDS:
        by_unit = defaultdict(dict)
        for record, row, known in inputs.rows(source, revisions=True):
            action = normalize(source, record, row, known)
            if action and start <= action.effective_date <= end:
                key = (record["unit"], record["observed"])
                prior = by_unit[key].get(action.event_id)
                if prior and action != prior:
                    action = replace(action, kind="unclassified_rights", share_ratio=None, cash_per_old_share=None,
                                     terms=json.dumps({"conflict": [prior.terms, action.terms]}, ensure_ascii=False))
                by_unit[key][action.event_id] = action
        prior_units = defaultdict(dict)
        for record in inputs.records(source, revisions=True):
            if record["status"] not in SUCCESS or inputs.path(record) is None:
                continue
            unit = record["unit"]
            content = by_unit[unit, record["observed"]]
            previous = prior_units[unit]
            actions.extend(replace(item, status="cancelled", available_at=time_of(record), version=record["sha"])
                           for event_id, item in previous.items() if event_id not in content)
            actions.extend(content.values())
            prior_units[unit] = content
    return [item for item in actions if start <= item.effective_date <= end]


class Research:
    def __init__(self, client, *, output_root=None):
        self.client = client
        self.output = Store(output_root) if output_root is not None else client.store
        self.base = self.output.root / "processed" / "research-v53"

    def settings(self, start, end, rule, mode, warmup_days, tail_days):
        client = self.client
        start, end = client.bounds(start or FIRST, end)
        if mode not in {"adjusted", "raw"} or any(type(value) is not int or not 0 <= value <= 3650 for value in (warmup_days, tail_days)):
            raise ValueError("處理口徑或前後保留天數不符（0–3650）")
        rule = rule_from(rule)
        lookback = max(warmup_days, 14, rule.liquidity_sessions * 2 + 14)
        return start, end, rule, max(START, start - timedelta(days=lookback)), min(client.clock(), end + timedelta(days=tail_days))

    def dependencies(self, rule, mode):
        datasets = BASIC + SNAPSHOTS
        if mode == "adjusted":
            datasets += tuple(SOURCE_KINDS)
        if rule.industries:
            datasets += ("twse_institutional",)
        return tuple(dict.fromkeys(datasets))

    def acquire(self, datasets, start, end, *, fetch=False, progress=None, unit_progress=None):
        client = self.client
        output = []
        for dataset in datasets:
            lower, upper = (client.clock(), client.clock()) if dataset in SNAPSHOTS else (start, end)
            if dataset == "twse_institutional":
                coverage = {(row["unit"]): row for row in client.coverage(dataset)}
                sessions = {row["年月日"] for row in client.table("twse_calendar", start, end, skip_damaged=True).to_pylist()}
                wanted = [Unit(dataset, "TWSE", day, scope=sector) for day in sorted(sessions)
                          for sector in SECTORS if sector != "36" or day >= CLOUD_START]
                operations = Counter(client.action(unit, client.source(dataset), coverage.get(unit.key)) for unit in wanted)
                output.append({"dataset": dataset, "operations": dict(operations), "sessions": len(sessions)})
                if fetch:
                    downloads = 0
                    source = client.source(dataset)
                    with httpx.Client(timeout=client.timeout, transport=client.transport, follow_redirects=False) as http:
                        for index, unit in enumerate(wanted, 1):
                            if progress and index % 50 == 1:
                                progress(f"取得歷史產業日報 {index}/{len(wanted)}")
                            row, count = client.run_unit(http, unit, source)
                            if unit_progress:
                                unit_progress(dataset, index, len(wanted))
                            downloads += count
                            if row.get("paused"):
                                break
                    output[-1]["downloads"] = downloads
            else:
                planned = client.plan(dataset, lower, upper)
                output.append({"dataset": dataset, "operations": dict(Counter(row["action"] for row in planned))})
                if fetch:
                    if progress:
                        progress(f"取得 {dataset}")
                    session_keys = None
                    if dataset in {"twse_market_day", "tpex_market_day"}:
                        calendar = Inputs(client, ("twse_calendar",), lower, upper)
                        sessions = {row["年月日"] for _, row, _ in calendar.rows("twse_calendar")}
                        closed_months = calendar.calendar_window()
                        session_keys = {row["unit"] for row in planned if (day := date.fromisoformat(row["date"])) in sessions
                                        or day >= closed_months.get(day.replace(day=1), date.min)}
                    total = len(planned) if session_keys is None else len(session_keys)
                    completed = 0

                    def update(row, _downloads):
                        nonlocal completed
                        if row:
                            completed += 1
                        unit_progress(dataset, completed, total)

                    if unit_progress:
                        unit_progress(dataset, 0, total)
                    result = client.fetch(dataset, lower, upper, unit_keys=session_keys, progress=update if unit_progress else None)
                    output[-1]["downloads"] = result["downloads"]
        return output

    def preview(self, start=None, end=None, *, rule="technology", mode="adjusted", warmup_days=180, tail_days=70):
        start, end, rule, lower, upper = self.settings(start, end, rule, mode, warmup_days, tail_days)
        return {"start": str(start), "end": str(end), "input_start": str(lower), "input_end": str(upper), "mode": mode,
                "rule": rule.document(), "dependencies": self.acquire(self.dependencies(rule, mode), lower, upper),
                "unconnected_events": sorted(UNCONNECTED)}

    def run(self, start=None, end=None, *, rule="technology", mode="adjusted", warmup_days=180, tail_days=70,
            actions=(), fetch=False, progress=None, unit_progress=None):
        start, end, rule, lower, upper = self.settings(start, end, rule, mode, warmup_days, tail_days)
        sources = self.dependencies(rule, mode)
        acquisitions = self.acquire(sources, lower, upper, fetch=True, progress=progress, unit_progress=unit_progress) if fetch else []
        supplied = tuple(action_from(item) if isinstance(item, dict) else item for item in actions)
        if any(not isinstance(item, Action) for item in supplied):
            raise ValueError("事件須為 Action 或已核對的事件物件")
        partitions = []
        for year in range(start.year, end.year + 1):
            first, last = max(start, date(year, 1, 1)), min(end, date(year, 12, 31))
            history_days = max(warmup_days, 14, rule.liquidity_sessions * 2 + 14)
            from_day = max(START, first - timedelta(days=history_days))
            to_day = min(self.client.clock(), last + timedelta(days=tail_days))
            inputs = Inputs(self.client, sources, from_day, to_day)
            local_actions = [item for item in supplied if from_day <= item.effective_date <= to_day]
            key = fingerprint({"engine": ENGINE, "start": first, "end": last, "from": from_day, "to": to_day, "mode": mode,
                               "rule": rule.document(), "sources": inputs.tokens, "actions": [asdict(item) for item in local_actions],
                               "pending_date": self.client.clock() if last >= self.client.clock().replace(day=1) else None})
            with self.output.lock(f"research-v53:{key}"):
                directory = self.base / "partitions" / str(year) / key
                manifest = directory / "manifest.json"
                if manifest.exists():
                    saved = json.loads(manifest.read_text(encoding="utf-8"))
                    if all(self.output.checked(artifact["path"], artifact["sha"]) for artifact in saved["artifacts"].values()):
                        partitions.append(saved)
                        continue
                if progress:
                    progress(f"建立 {year} 年股票池與處理成果")
                data, gaps = self.partition(inputs, first, last, rule, mode, from_day, to_day, local_actions)
                artifacts = {}
                for label, table in data.items():
                    path = directory / f"{label}.feather"
                    write_table(path, table)
                    artifacts[label] = {"path": path.relative_to(self.output.root).as_posix(), "sha": digest(path.read_bytes()), "rows": table.num_rows}
                provenance = directory / "inputs.json"
                write_json(provenance, {"engine": ENGINE, "rule": rule.document(), "mode": mode,
                    "columns": ["dataset", "unit", "status", "observed", "raw_sha", "product_sha", "file_size", "file_mtime_ns"],
                    "units": inputs.tokens, "supplied_actions_sha": fingerprint([asdict(item) for item in local_actions])})
                artifacts["inputs"] = {"path": provenance.relative_to(self.output.root).as_posix(),
                                       "sha": digest(provenance.read_bytes()), "rows": len(inputs.tokens)}
                saved = {"key": key, "start": str(first), "end": str(last), "price_start": str(from_day), "price_end": str(to_day),
                         "artifacts": artifacts, "gaps": gaps, "status": "partial" if gaps else "complete"}
                write_json(manifest, saved)
                partitions.append(saved)
        run_id = fingerprint(([row["key"] for row in partitions], warmup_days, tail_days))
        run = {"run_id": run_id, "start": str(start), "end": str(end), "rule": rule.document(), "mode": mode,
               "warmup_days": warmup_days, "tail_days": tail_days, "status": "partial" if any(
                   part["status"] == "partial" for part in partitions) else "complete", "partitions": partitions}
        manifest = self.base / "runs" / f"{run_id}.json"
        rule_path = self.base / "rules" / f"{rule.name}-{fingerprint(rule.document())}.json"
        with self.output.lock(f"research-publish:{self.base}"):
            for path, value in ((rule_path, run["rule"]), (manifest, run)):
                normalized = json.loads(json.dumps(value, ensure_ascii=False))
                try:
                    existing = json.loads(path.read_text(encoding="utf-8"))
                except (FileNotFoundError, ValueError):
                    existing = None
                if existing != normalized:
                    write_json(path, normalized)
            with self.output.connection(write=True) as db:
                db.execute("CREATE TABLE IF NOT EXISTS research_runs (run_id TEXT PRIMARY KEY, manifest TEXT NOT NULL, status TEXT NOT NULL)")
                db.execute("""INSERT INTO research_runs VALUES (?, ?, ?)
                    ON CONFLICT(run_id) DO UPDATE SET manifest=excluded.manifest, status=excluded.status
                    WHERE research_runs.manifest != excluded.manifest OR research_runs.status != excluded.status""",
                    (run_id, manifest.relative_to(self.output.root).as_posix(), run["status"]))
        return {**run, "output": str(manifest), "downloads": acquisitions}

    def partition(self, inputs, start, end, rule, mode, price_start, price_end, supplied):
        facts, filtered, coverage, prices = pool_rows(inputs, start, end, rule, price_start, price_end)
        actions = read_actions(inputs, supplied, price_start, price_end) if mode == "adjusted" else []
        selected = {row["security_id"] for row in filtered if row["status"] == "included"}
        sessions = {row["年月日"] for _, row, _ in inputs.rows("twse_calendar")} | {row["date"] for row in prices}
        adjusted, unresolved = process_prices(prices, actions, selected, sessions, mode)
        if selected:
            session_coverage = {market: inputs.anchors(prefix + "_market_day") for market, prefix in MARKETS.items()
                                if market in rule.markets}
            for day, market in sorted({(row["date"], row["market"]) for row in coverage
                                       if row["layer"] == "calendar" and row["status"] == "complete"
                                       and row["market"] in session_coverage}):
                if day not in session_coverage[market]:
                    coverage.append(coverage_row(day, market, "prices", "unverified", "missing_market_report"))
        for row in adjusted.select(["date", "market", "quality"]).to_pylist():
            if row["quality"] != "computed":
                coverage.append(coverage_row(row["date"], row["market"], "prices", "unverified", row["quality"], unknown=1))
        if mode == "adjusted":
            for market, prefix in MARKETS.items():
                if market not in rule.markets:
                    continue
                required = {source for source in SOURCE_KINDS if source.startswith(prefix) and source not in SNAPSHOTS}
                for source in sorted(required):
                    anchors = {date.fromisoformat(row["anchor"]) for row in inputs.current[source]
                               if row["status"] in SUCCESS and inputs.path(row)}
                    for year in range(price_start.year, price_end.year + 1):
                        if date(year, 1, 1) not in anchors:
                            coverage.append(coverage_row(max(start, date(year, 1, 1)), market, "events", "unverified", f"missing_event_report:{source}:{year}"))
                for kind in sorted(UNCONNECTED):
                    coverage.append(coverage_row(start, market, "events", "unverified", f"unproven_event_coverage:{kind}"))
            for action in actions:
                if action.event_id in unresolved:
                    coverage.append(coverage_row(action.effective_date, action.market, "events", "unverified", f"unresolved:{action.kind}"))
        counts = Counter((row["layer"], row["market"], row["status"], row["reason"]) for row in coverage if row["status"] not in {"closed", "complete"})
        gaps = [{"layer": layer, "market": market, "status": status, "reason": reason, "rows": count}
                for (layer, market, status, reason), count in sorted(counts.items())]
        gaps.extend({"dataset": source, "unit": unit, "reason": reason} for source, unit, reason in inputs.issues)
        return {"main_pool": pa.Table.from_pylist(facts, schema=MAIN_SCHEMA), "filtered_pool": pa.Table.from_pylist(filtered, schema=FILTER_SCHEMA),
                "coverage": pa.Table.from_pylist(coverage, schema=COVERAGE_SCHEMA), "events": event_table(actions), "prices": adjusted}, gaps

    def report(self, run_id):
        if not isinstance(run_id, str) or not re.fullmatch(r"[a-f0-9]{64}", run_id):
            raise ValueError("執行 ID 格式不符")
        path = self.base / "runs" / f"{run_id}.json"
        if not path.is_file():
            raise ValueError("找不到 V5.3 執行成果")
        return json.loads(path.read_text(encoding="utf-8"))

    def historical_evidence(self, day, market, symbol):
        return historical_lookup(self.output.root, day, market, symbol)

    def main_pool(self, run_id, *, strict=True, members_only=True, **bounds):
        return self.table(run_id, "main_pool", strict=strict, members_only=members_only, **bounds)

    def filtered_pool(self, run_id, *, strict=True, members_only=True, **bounds):
        return self.table(run_id, "filtered_pool", strict=strict, members_only=members_only, **bounds)

    def events_as_of(self, run_id, as_of, **bounds):
        if not isinstance(as_of, datetime) or as_of.utcoffset() is None:
            raise ValueError("as_of 必須是含時區的 datetime")
        versions = self.table(run_id, "events", strict=False).to_pylist()
        active = effective_versions((action_from(row) for row in versions), as_of)
        lower, upper = (date.fromisoformat(value) if isinstance(value, str) else value or default
                        for value, default in ((bounds.get("start"), date.min), (bounds.get("end"), date.max)))
        return event_table(action for action in active if lower <= action.effective_date <= upper)

    def table(self, run_id, kind, *, strict=True, members_only=False, start=None, end=None, partition=None):
        if kind not in TABLES:
            raise ValueError("未知的 V5.3 成果類型")
        run = self.report(run_id)
        lower = date.fromisoformat(start) if isinstance(start, str) else start
        upper = date.fromisoformat(end) if isinstance(end, str) else end
        if lower and upper and lower > upper:
            raise ValueError("起日不可晚於迄日")
        tables = []
        for part in run["partitions"]:
            if partition is not None and part["key"] != partition:
                continue
            if lower and lower > date.fromisoformat(part["end"]) or upper and upper < date.fromisoformat(part["start"]):
                continue
            relevant = {"main_pool": {"main", "calendar"}, "filtered_pool": {"filtered", "calendar"},
                        "prices": {"filtered", "calendar", "events", "prices"}}
            if strict and kind in relevant and part["gaps"]:
                invariant_gaps = any("dataset" in gap for gap in part["gaps"])
                coverage_file = part["artifacts"]["coverage"]
                checked = self.output.checked(coverage_file["path"], coverage_file["sha"])
                if checked is None:
                    raise ValueError("研究覆蓋成品損壞，請重跑相同設定")
                uncovered = any(row["layer"] in relevant[kind] and row["status"] not in {"closed", "complete"}
                                and (kind == "prices" or (not lower or lower <= row["date"]) and (not upper or row["date"] <= upper))
                                for row in feather.read_table(checked).to_pylist())
                if invariant_gaps or uncovered:
                    raise ValueError(f"{part['start']}–{part['end']} 的覆蓋尚未核實；請查詢 coverage，或明確使用非嚴格模式")
            artifact = part["artifacts"][kind]
            path = self.output.checked(artifact["path"], artifact["sha"])
            if path is None:
                raise ValueError("研究成品損壞，請重跑相同設定")
            table = feather.read_table(path)
            day = "effective_date" if kind == "events" else "date"
            if partition is None and kind in {"prices", "events", "coverage"} and len(run["partitions"]) > 1:
                if part != run["partitions"][0] or kind != "prices":
                    table = table.filter(pc.greater_equal(table[day], date.fromisoformat(part["start"])))
                if part != run["partitions"][-1] or kind != "prices":
                    table = table.filter(pc.less_equal(table[day], date.fromisoformat(part["end"])))
            if lower:
                table = table.filter(pc.greater_equal(table[day], lower))
            if upper:
                table = table.filter(pc.less_equal(table[day], upper))
            if members_only and kind in {"main_pool", "filtered_pool"}:
                table = table.filter(pc.equal(table["status"], "tradable" if kind == "main_pool" else "included"))
            tables.append(table)
        if not tables:
            raise ValueError("日期未涵蓋任何已建置區段")
        return pa.concat_tables(tables)
