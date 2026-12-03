import json
from collections import Counter, defaultdict
from datetime import date, timedelta

import pyarrow as pa
import pyarrow.feather as feather

from .capabilities import ALL_FIELDS, BY_NAME, GRAIN_OPTIONS, ISSUER_CATEGORIES, PRODUCT_ROUTES, ROUTES, concept, institutional_value, pending_fields, signed, unit_for
from .catalog import DATASETS, VERIFICATION, inventory
from .core import START, SUCCESS, TAIPEI, days
from .governance import IDENTITY_DAY as GOVERNANCE_IDENTITY_DAY
from .parsing import as_date
from .product_data import output_values
from .products import PRODUCTS
from .request import (Batch, aggregate, bucket, describe, execute, field_names, identity_plan, normalize_spans,
                      preview, refresh_identity, requests, select_identity, source_rows, symbols, limit_spans)
from .reit import DISTRIBUTION_FIELDS
from .storage import commit_export, digest, recover_export
from .universe import full_halts, halt_intervals, session


SNAPSHOT_IDENTITY_DAY = {**GOVERNANCE_IDENTITY_DAY, "trading_disposition": "處置公布日", "issuer_enforcement": "裁罰發函日",
                         "tpex_controls": "來源觀測日", "governance_index": "來源觀測日"}


def source_range(client, span, dataset, category):
    source = client.source(dataset, span.market)
    first = max(span.start, as_date(source.get("declared_start", START)))
    last = min(span.end, as_date(source.get("declared_end", client.clock())))
    if source.get("rolling_months"):
        month = client.clock().year * 12 + client.clock().month - source["rolling_months"]
        first = max(first, date(month // 12, month % 12 + 1, 1))
    if category in {"revenue", "financial"}:
        period = "month" if category == "revenue" else "quarter"
        last = min(last, bucket(client.clock(), period)[0] - timedelta(days=1))
        if bucket(first, period)[0] < first:
            first = bucket(first, period)[1] + timedelta(days=1)
        if bucket(last, period)[1] > last:
            last = bucket(last, period)[0] - timedelta(days=1)
    return first, last


def group_batches(client, category, spans, code, grain, *, bounded=False):
    batches, gaps = [], []
    for span in spans:
        route = ROUTES[category].get(span.market)
        if not route:
            gaps.append({"market": span.market, "start": str(span.start), "end": str(span.end), "reason": "此市場來源尚未接通"})
            continue
        for dataset in route if isinstance(route, tuple) else (route,):
            source = client.source(dataset, span.market)
            if source.get("symbols") and code not in source["symbols"]:
                gaps.append({"dataset": dataset, "market": span.market, "reason": "來源尚未核對這檔基金或證券"})
                continue
            if source["grain"] == "snapshot":
                gaps.append({"dataset": dataset, "market": span.market, "reason": "來源只供當期快照；歷史僅涵蓋本機已留存的觀測"})
            first, last = source_range(client, span, dataset, category)
            if category == "etn_ended" and not bounded:
                batches.append(Batch(dataset, span.market, client.clock(), client.clock(), code))
                continue
            if first > span.start:
                gaps.append({"dataset": dataset, "start": str(span.start), "end": str(min(span.end, first - timedelta(days=1))),
                             "reason": "來源不涵蓋或首期的發行人身分未能核實"})
            if last < span.end and max(first, last + timedelta(days=1)) <= span.end:
                gaps.append({"dataset": dataset, "start": str(max(first, last + timedelta(days=1))), "end": str(span.end),
                             "reason": "報告期尚未結束或來源不涵蓋"})
            if first <= last:
                batches.append(Batch(dataset, span.market, first, last, code))
                if category == "institutional" and grain != "day":
                    calendar = "twse_calendar" if span.market == "TWSE" else "tpex_market_day"
                    batches.append(Batch(calendar, span.market, first, last))
    return batches, gaps


def catalog_status():
    integrated = {name for item in ALL_FIELDS for name in item.describe()["sources"]}
    candidates = list(inventory())
    represented = {row["adapter"] for row in candidates}
    candidates.extend({"id": dataset, "status": "implemented", "reason": "官方專用下載器", "adapter": dataset, **source}
                      for dataset, source in DATASETS.items() if dataset not in represented)
    return [{**row, "get": (row["adapter"] in integrated), "official_sample": VERIFICATION.get(row["adapter"]),
             "next": ("查標的與來源覆蓋" if row["adapter"] in integrated else "保留底層命令；核對欄位及適用品項"
                      if row["adapter"] else row["reason"])} for row in candidates]


def options(client, code=None, fields=None, isin=None, *, product=None, products=False, include_other=True):
    if products:
        return {"products": [{"id": key, "name": value} for key, value in PRODUCTS.items()]}
    if product and product not in PRODUCTS:
        raise ValueError("未知品項；請用 twdata options --products")
    if not code:
        found = symbols(client)
        entries = []
        for ticker, identities in sorted(found.items()):
            selected = {key: value for key, value in identities.items() if not product or value["product"] == product}
            if selected:
                entries.append({"symbol": ticker, "identities": {key: value["name"] for key, value in selected.items()},
                                "products": {key: value["product"] for key, value in selected.items()}})
        return {"market": "台股", "product": product, "symbols": entries,
                "status": "已取得本機證據" if entries else "待驗證"}
    if not symbols(client, code).get(code):
        return {"symbol": code, "status": "待驗證", "fields": [], "grains": []}
    chosen, identity = select_identity(client, code, isin)
    spans, gaps = normalize_spans(identity["spans"], identity["competing"])
    rows = []
    source_coverage = {}
    for item in ALL_FIELDS:
        applicable = identity["product"] in item.products
        batches, missing = ((requests(client, code, spans, (item.field,), "day") if item.category == "price" else
                             group_batches(client, item.category, spans, code, item.native)) if applicable else ([], []))
        ranges = []
        for batch in batches:
            source = client.source(batch.dataset, batch.market)
            key = batch.dataset, batch.market
            if key not in source_coverage:
                source_coverage[key] = client.coverage(*key)
            records = [record for record in source_coverage[key] if record["code"] in {"", code} and
                       bucket(batch.start, "month")[0] <= as_date(record["anchor"]) <= batch.end]
            ranges.append({**describe(batch), "declared_start": source.get("declared_start"), "declared_end": source.get("declared_end"),
                           "official_sample": VERIFICATION.get(batch.dataset),
                           "indexed_units": dict(Counter(row["status"] for row in records)),
                           "latest_complete_unit": max((row["anchor"] for row in records if row["status"] == "complete"), default=None)})
        rows.append({**item.describe(), "unit": unit_for(item, identity["product"]), "status": "可使用" if batches else "待驗證" if applicable else "不適用",
                     "get": bool(batches), "ranges": ranges, "gaps": missing})
    selected = [BY_NAME[name] for name in field_names(fields)] if fields is not None else []
    ready = {row["field"] for row in rows if row["get"]}
    grains = []
    if selected and all(item.field in ready for item in selected):
        grains = [grain for grain in GRAIN_OPTIONS if all(grain in item.grains for item in selected)] + ["native"]
    other = []
    if include_other:
        other = pending_fields(identity["product"])
    return {"symbol": code, "isin": chosen, "name": identity["name"], "product": identity["product"],
            "fields": rows, "other": other, "grains": grains, "identity_gaps": gaps}


def plan_get(client, code, fields, grain, isin=None, *, apply_universe=False, start=None, end=None):
    if apply_universe:
        raise ValueError("get 保留官方資料；請先取數，再用 export 或 split --apply-universe 進行研究匯出")
    lower, upper = client.bounds(start, end)
    bounded = start is not None or end is not None
    fields = field_names(fields if isinstance(fields, str) else ",".join(fields))
    chosen, identity = select_identity(client, code, isin)
    invalid = [name for name in fields if identity["product"] not in BY_NAME[name].products]
    if invalid:
        raise ValueError(f"{PRODUCTS[identity['product']]} 不適用：" + "、".join(invalid))
    if grain != "native" and any(grain not in BY_NAME[name].grains for name in fields):
        raise ValueError("粒度不相容；請使用 --grain native，或按照 options 的原生粒度把欄位分開取數")
    categories = defaultdict(list)
    for name in fields:
        categories[BY_NAME[name].category].append(name)
    if list(categories) == ["price"] and grain != "native":
        plan, _, _ = preview(client, code, fields, grain, isin, keep_partial=True, start=start, end=end)
        return {**plan, "apply_universe": apply_universe}
    spans, gaps = normalize_spans(identity["spans"], identity["competing"])
    if not spans:
        raise ValueError("官方身分區間衝突；沒有可安全取數的區間")
    last = max(span.end for span in spans)
    spans, gaps = limit_spans(spans, gaps, lower, upper, explicit=bounded)
    if not bounded and last < upper:
        gaps.append({"start": str(last + timedelta(days=1)), "end": str(upper), "reason": "本機尚無較新的官方身分證據"})
    groups = []
    units = {}
    ranges = []
    for category, names in categories.items():
        period = BY_NAME[names[0]].native if grain == "native" else grain
        if category == "price":
            batches, missing = requests(client, code, spans, names, period, keep_partial=not apply_universe)
        else:
            batches, missing = group_batches(client, category, spans, code, period, bounded=bounded)
        group_units = {}
        for batch in batches:
            provider = client.source(batch.dataset, batch.market)["provider"]
            required = raw_field_groups(names) if batch.dataset == "twse_institutional" else ()
            for unit in client.plan(*batch.args, required_fields=required):
                group_units[batch.dataset, batch.market, unit["unit"]] = {**unit, "dataset": batch.dataset, "provider": provider}
            if bounded and period == "snapshot":
                for record in client.coverage(batch.dataset, batch.market):
                    if (str(batch.start) <= record["anchor"] <= str(batch.end) and record["anchor"] < str(client.clock())
                            and record["code"] in {"", code} and record["status"] == "complete"):
                        if client.store.checked(record["product"], record["product_sha"]):
                            group_units[batch.dataset, batch.market, record["unit"]] = {
                                "dataset": batch.dataset, "market": batch.market, "unit": record["unit"], "date": record["anchor"],
                                "provider": provider, "action": "read", "local_snapshot": True}
                        else:
                            missing.append({"dataset": batch.dataset, "date": record["anchor"], "reason": "本機歷史快照損壞，請離線重建"})
        units.update(group_units)
        group_ranges = [{**describe(batch), "code": batch.code} for batch in batches]
        ranges.extend(group_ranges)
        groups.append({"category": category, "grain": period, "fields": names, "ranges": group_ranges,
                       "units": list(group_units.values()), "gaps": missing})
    if not bounded and not units and not any(group["ranges"] for group in groups):
        reasons = sorted({gap["reason"] for group in groups for gap in group["gaps"]})
        reason = "；".join(reasons) or "所選欄位在已驗證的標的區間沒有可用來源"
        raise ValueError(f"{code} 沒有可規劃的工作：{reason}")
    return {"symbol": code, "isin": chosen, "name": identity["name"], "product": identity["product"], "grain": grain,
            "fields": list(fields), "requested_from": str(lower), "requested_to": str(upper), "bounded": bounded, "instrument": PRODUCTS[identity["product"]], "country_market": "台股",
            "groups": groups, "gaps": gaps, "units": list(units.values()), "ranges": ranges, "apply_universe": apply_universe,
            "pool_support": None,
            "identity_intervals": [{"market": span.market, "start": str(span.start), "end": str(span.end)} for span in spans],
            "actions": dict(Counter(unit["action"] for unit in units.values())), "identity_refresh": identity_plan(client) if last < upper and upper == client.clock() else []}


def filing_rows(rows, fields, isin):
    concepts = {code: field for field in fields for code in BY_NAME[field].raw}
    seen = {}
    for row in rows:
        raw = json.loads(row["原始欄位"])
        field = concepts.get(concept(raw))
        if not field or raw.get("nil") or raw.get("value") is None:
            continue
        value = signed(raw["value"])
        if value is None:
            continue
        facts = {key: raw.get(key) for key in ("QName", "context", "entity", "unit", "dimensions", "period_start", "period_end_exclusive",
                                              "instant_exclusive", "statement", "version_sha256", "decimals", "fact_index", "raw_value")}
        key = (row["年月日"], row["市場"], row["代號"], *(json.dumps(facts[key], sort_keys=True) for key in
               ("QName", "context", "entity", "unit", "dimensions", "period_start", "period_end_exclusive", "instant_exclusive", "statement", "version_sha256")))
        row = {**row, "ISIN": isin, "發行人代號": row["代號"], "科目": field, "數值": str(value), **facts}
        for label in ("entity", "unit", "dimensions"):
            row[label] = json.dumps(row[label], ensure_ascii=False, sort_keys=True)
        prior = seen.get(key)
        if prior and prior["數值"] != row["數值"]:
            raise ValueError(f"同一 XBRL 主鍵有不同值：{field}，{facts['context']}")
        if not prior:
            seen[key] = row
    return [seen[key] for key in sorted(seen)]


def financial_facts(client, code, fields, start=None, end=None, *, isin=None, as_of=None):
    fields = field_names(fields if isinstance(fields, str) else ",".join(fields))
    if any(BY_NAME[field].category != "financial" for field in fields):
        raise ValueError("financial_facts 只接受財報科目")
    chosen, identity = select_identity(client, code, isin)
    if any(identity["product"] not in BY_NAME[field].products for field in fields):
        raise ValueError("所選財報科目不適用於此品項")
    spans, _ = normalize_spans(identity["spans"], identity["competing"])
    lower, upper = client.bounds(start, end)
    rows = []
    for span in spans:
        first, last = source_range(client, span, ROUTES["financial"][span.market], "financial")
        first, last = max(first, lower), min(last, upper)
        if first > last:
            continue
        dataset = ROUTES["financial"][span.market]
        table = client.table(dataset, first, last, code, span.market, as_of=as_of, scoped=False)
        rows.extend(table.to_pylist())
    return pa.Table.from_pylist(filing_rows(rows, fields, chosen), schema=schema_for("financial", fields))


def schema_for(category, fields):
    base = [("年月日", pa.date32()), ("代號", pa.string()), ("市場", pa.string()), ("ISIN", pa.string()),
            ("發布時間", pa.timestamp("us", tz="UTC")), ("取得時間", pa.timestamp("us", tz="UTC")), ("原始欄位", pa.string())]
    if category in ISSUER_CATEGORIES:
        base.append(("發行人代號", pa.string()))
    if category == "financial":
        return pa.schema(base + [(name, pa.string()) for name in ("科目", "數值", "QName", "context", "entity", "unit", "dimensions",
            "period_start", "period_end_exclusive", "instant_exclusive", "statement", "version_sha256", "decimals", "raw_value")] + [("fact_index", pa.int64())])
    if category in PRODUCT_ROUTES:
        if BY_NAME[fields[0]].native == "snapshot":
            base.append(("快照擷取日", pa.date32()))
        from .regulatory import KEYS
        key_types = {"date32": pa.date32(), "string": pa.string(), "int64": pa.int64()}
        base.extend((label, key_types[kind]) for label, kind in KEYS.get(category, ()) if label not in fields)
        if category == "daytrade_restrictions":
            base.extend((label, pa.date32()) for label in ("暫停先賣後買起日", "暫停先賣後買迄日") if label not in fields)
            if "暫停先賣後買原因" not in fields:
                base.append(("暫停先賣後買原因", pa.string()))
        if category in {"valuation_snapshot", "index_members"}:
            base.append(("來源觀測日", pa.date32()))
        if category == "recurring_rank":
            base.append(("排行類別", pa.string()))
        if category in {"etn_values", "etf_indicative"}:
            base.append(("來源觀測時刻", pa.string()))
        dimensions = {"preferred_terms": ("發行期別",), "reit_assets": ("資產編號",), "reit_reports": ("公告序號", "公告類別"),
                      "reit_documents": ("文件名稱",), "reit_latest_pdf": ("文件名稱",)}
        base.extend((label, pa.string()) for label in dimensions.get(category, ()))
        if category in {"reit_documents", "reit_latest_pdf"}:
            base.extend((("報告期間原文", pa.string()), ("官方上傳日期", pa.date32())))
        if category == "reit_latest_pdf":
            base.append(("PDF_SHA256", pa.string()))
        if category == "reit_reports" and "除息交易日" not in fields:
            base.append(("除息交易日", pa.date32()))
        if category == "etf_holdings":
            base.extend((label, pa.string()) for label in ("成分證券代號", "成分證券名稱"))
        if category == "holding_tiers":
            base.append(("持股分級", pa.string()))
        if category.startswith("event_") or category in {"tpex_rights", "etf_split_notice"}:
            base.append(("事件類型", pa.string()))
        if category in {"etf_distribution", "reit_reports"}:
            base.extend((label, pa.date32()) for label in ("收益分配基準日", "收益分配發放日"))
        if category == "etf_split_notice":
            base.extend((label, pa.date32()) for label in ("停止買賣日期", "恢復買賣日期"))
        types = {"int64": pa.int64(), "bool": pa.bool_(), "binary": pa.binary(), "string": pa.string(), "date32": pa.date32(), "decimal128(24, 8)": pa.decimal128(24, 8), "decimal128(28, 12)": pa.decimal128(28, 12)}
        return pa.schema(base + [(name, types[BY_NAME[name].type]) for name in fields])
    kind = pa.int64() if category == "institutional" else pa.decimal128(24, 4)
    return pa.schema(base + [(field, kind) for field in fields])


def fetch_group(client, plan, group, progress):
    category, grain, fields = [group[key] for key in ("category", "grain", "fields")]
    code, isin = plan["symbol"], plan["isin"]
    identity_date = SNAPSHOT_IDENTITY_DAY.get(category)
    records = {}
    gaps = [*plan["gaps"], *group["gaps"]]
    downloads = 0
    precision = Counter()
    progress.start(group["units"], f"取得與重建：{category}")
    spans = []
    rows = {}
    work = []
    for entry in group["ranges"]:
        batch = Batch(entry["dataset"], entry["market"], as_date(entry["start"]), as_date(entry["end"]), entry["code"])
        keys = {unit.key for unit in client.units(*batch.args) if (batch.dataset, batch.market, unit.key) not in records}
        if keys:
            field_groups = raw_field_groups(fields) if batch.dataset == "twse_institutional" else ()
            def notice(stage, items, _metrics):
                if stage == "daily":
                    progress.refine(batch.dataset, items)

            report = client.fetch(*batch.args, progress=progress.unit, unit_keys=keys, required_fields=field_groups, notice=notice)
            downloads += report["downloads"]
            precision.update(report.get("precision", {}))
            for record in report["units"]:
                if record.get("skipped") and record["status"] in SUCCESS:
                    continue
                records[record["dataset"], record["market"], record["unit"]] = record
                if record["status"] not in SUCCESS:
                    gaps.append({"dataset": batch.dataset, "market": batch.market, "date": record["anchor"], "status": record["status"], "reason": record["reason"]})
        if batch.dataset in {"twse_calendar", "tpex_market_day"}:
            continue
        if plan.get("bounded") and grain == "snapshot":
            cached = {item["unit"] for item in group["units"] if item.get("local_snapshot") and item["dataset"] == batch.dataset and item["market"] == batch.market and str(batch.start) <= item["date"] <= str(batch.end)}
            for record in client.coverage(batch.dataset, batch.market):
                key = record["dataset"], record["market"], record["unit"]
                if record["unit"] in cached and key not in records:
                    records[key] = record
                    progress.unit(record, 0)
        work.append(batch)
    progress.stage("整理官方報表")
    for batch in work:
        source_rows_in_span = client.table(batch.dataset, batch.start, batch.end, code, market=batch.market, scoped=False, gaps=gaps,
                                                snapshot_by_capture=plan.get("bounded", False) and grain == "snapshot",
                                                skip_damaged=plan.get("bounded", False) and grain == "snapshot").to_pylist()
        if category == "financial":
            active = {record["unit"]: record["sha"] for record in records.values() if record["dataset"] == batch.dataset}
            for recorded in client.revisions(batch.dataset, batch.market):
                if (recorded["status"] != "complete" or recorded["code"] != code or recorded["unit"] not in active or
                        recorded["sha"] == active[recorded["unit"]] or not batch.start <= as_date(recorded["anchor"]) <= batch.end):
                    continue
                path = client.store.checked(recorded["product"], recorded["product_sha"])
                if path:
                    source_rows_in_span.extend(feather.read_table(path).to_pylist())
                else:
                    gaps.append({"date": recorded["anchor"], "dataset": batch.dataset, "version": recorded["sha"], "reason": "缺少財報版本成品"})
        spans.append(batch)
        by_day = defaultdict(list)
        for row in source_rows_in_span:
            by_day[row["年月日"]].append(row)
        for day, day_rows in by_day.items():
            try:
                if category == "financial":
                    values = filing_rows(day_rows, fields, isin)
                    present = {row["科目"] for row in values}
                    if values:
                        rows[batch.market, day] = values
                elif category in PRODUCT_ROUTES:
                    product_rows, present = {}, set()
                    for row in sorted(day_rows, key=lambda item: item["取得時間"]):
                        raw = json.loads(row["原始欄位"])
                        if category == "reit_reports" and set(fields) <= DISTRIBUTION_FIELDS and raw.get("公告類別") != "收益分配":
                            continue
                        if category == "reit_distribution" and raw.get("權/息") not in {"息", "除息"}:
                            continue
                        if category == "reit_assets" and raw.get("ISIN") != isin:
                            gaps.append({"date": str(day), "dataset": batch.dataset, "reason": "REIT 報表 ISIN 與請求不符"})
                            continue
                        if category == "etn_ended" and not any(
                            interval["market"] == batch.market and as_date(interval["start"]) <= as_date(raw["終止交易日期"]) <=
                            as_date(interval["end"]) + timedelta(days=1) for interval in plan["identity_intervals"]
                        ):
                            gaps.append({"dataset": batch.dataset, "market": batch.market, "reason": "終止交易日期無法與指定 ISIN 的歷史區間核對"})
                            continue
                        if identity_date:
                            reference = raw[identity_date] or (raw.get("股利決議股東會日期") if category == "dividend_decisions" else None)
                            evidence_day = as_date(reference) if reference else None
                            if evidence_day is None or not any(interval["market"] == batch.market and as_date(interval["start"]) <= evidence_day <= as_date(interval["end"])
                                       for interval in plan["identity_intervals"]):
                                gaps.append({"dataset": batch.dataset, "date": str(evidence_day) if evidence_day else None, "reason": "資料日期無法對應指定證券的有效期間"})
                                continue
                        values, extra = output_values(category, fields, raw, batch.market)
                        if grain == "snapshot":
                            extra["快照擷取日"] = row["取得時間"].astimezone(TAIPEI).date()
                        key = (extra["成分證券代號"], extra.get("快照擷取日")) if category == "etf_holdings" else tuple(extra.values())
                        data = {**row, "ISIN": isin, **extra, **values}
                        if category in ISSUER_CATEGORIES:
                            data["發行人代號"] = code
                        if category == "reit_latest_pdf":
                            data["原始欄位"] = json.dumps({label: value for label, value in raw.items() if label != "PDF原始內容"}, ensure_ascii=False)
                        if key in product_rows and (product_rows[key] is None or any(product_rows[key][name] != values[name] for name in fields)):
                            product_rows[key] = None
                            gaps.append({"date": str(day), "dataset": batch.dataset, "reason": "同一事件或明細主鍵數值衝突，保留原始證據"})
                            continue
                        product_rows[key] = data
                    valid_rows = []
                    for row in product_rows.values():
                        if row is None:
                            continue
                        available = {name for name in fields if row[name] is not None}
                        if available:
                            valid_rows.append(row)
                        expected_fields = set(fields)
                        if category == "reit_reports" and row["公告類別"] != "收益分配":
                            expected_fields.difference_update(DISTRIBUTION_FIELDS)
                        if expected_fields - available:
                            gaps.append({"date": str(day), "dataset": batch.dataset, "fields": sorted(expected_fields - available),
                                         "reason": "官方明細缺少所選欄位或無法計算事件因子"})
                        present.update(available)
                    if valid_rows:
                        rows.setdefault((batch.market, day), []).extend(valid_rows)
                else:
                    if len(day_rows) != 1:
                        raise ValueError("來源回傳同一市場、期別及代號的多筆明細")
                    row = day_rows[0]
                    raw = json.loads(row["原始欄位"])
                    values = {name: (institutional_value(BY_NAME[name], raw, batch.market) if category == "institutional" else
                                     next((signed(raw[label]) for label in BY_NAME[name].raw if label in raw), None)) for name in fields}
                    present = {name for name, value in values.items() if value is not None}
                    if present and (grain == BY_NAME[fields[0]].native or len(present) == len(fields)):
                        issuer = {"發行人代號": code} if category == "revenue" else {}
                        rows[batch.market, day] = [{**row, "ISIN": isin, **issuer, **values}]
                if category != "reit_reports" and set(fields) != present:
                    gaps.append({"date": str(day), "market": batch.market, "fields": sorted(set(fields) - present),
                                 "reason": "官方資料缺欄位或沒有對應財報概念"})
            except ValueError as error:
                gaps.append({"date": str(day), "market": batch.market, "reason": str(error)})
        if category in PRODUCT_ROUTES:
            if not source_rows_in_span and grain == "snapshot":
                gaps.append({"dataset": batch.dataset, "market": batch.market, "reason": "此標的沒有可核對的當期快照列"})
            if category in {"valuation", "etf_nav"}:
                gaps.append({"dataset": batch.dataset, "market": batch.market, "reason": "僅提供官方回傳觀測；未逐日核對交易日與發布完整性"})
            continue
        for record in records.values():
            if record["dataset"] == batch.dataset and record["status"] == "complete" and batch.start <= as_date(record["anchor"]) <= batch.end:
                if as_date(record["anchor"]) not in by_day:
                    gaps.append({"date": record["anchor"], "dataset": batch.dataset, "reason": "官方報表有資料，但未列出此標的"})
    if category == "institutional" and grain != "day":
        halted = defaultdict(set)
        for venue in {span.market for span in spans}:
            events = halt_intervals(source_rows(client, "twse_halts" if venue == "TWSE" else "tpex_halts", code=code)).get(code, [])
            for span in spans:
                if span.market == venue:
                    halted[venue].update(day for day in days(span.start, span.end) if full_halts(events, day, session(venue, day)))
        accepted, missing = aggregate(client, spans, {key: values[0] for key, values in rows.items()}, halted, fields, grain, include_market=True)
        gaps.extend(missing)
        output = [{**row, "ISIN": isin} for row in accepted]
    else:
        output = [row for key in sorted(rows, key=lambda key: (key[1], key[0])) for row in rows[key]]
    progress.stage(f"匯出：{category}")
    signature = digest(json.dumps([code, isin, category, sorted(fields), grain, False, *([plan["requested_from"], plan["requested_to"]] if plan.get("bounded") else [])], ensure_ascii=False).encode())[:16]
    folder = client.store.root / "exports" / f"get-{code}-{signature}"
    path, manifest = folder / "data.feather", folder / "coverage.json"
    status = ("partial" if gaps else "complete") if output else ("failed" if any(gap.get("status") == "failed" for gap in gaps) else "no_data")
    verified = defaultdict(list)
    for record in records.values():
        if record["status"] == "complete":
            verified[record["dataset"]].append(record["anchor"])
    result = {"category": category, "grain": grain, "status": status, "rows": len(output), "downloads": downloads, "apply_universe": False,
              **({"precision": dict(precision)} if precision else {}),
              "field_units": {name: unit_for(BY_NAME[name], plan["product"]) for name in fields},
              "last_verified_by_source": {dataset: max(dates) for dataset, dates in verified.items()},
              "gap_count": len(gaps), "output": str(path) if output else None, "coverage": str(manifest)}
    with client.store.lock("exports"):
        for record in records.values():
            if record["status"] in SUCCESS:
                active = client.store.read(record["dataset"], record["market"], record["unit"])
                if not active or (active[0]["sha"], active[0]["status"]) != (record["sha"], record["status"]):
                    raise ValueError("取數期間來源資料已變更，請重新執行 get")
        recover_export(path, manifest)
        commit_export(path, manifest, pa.Table.from_pylist(output, schema=schema_for(category, fields)) if output else None,
                      {**result, "symbol": code, "isin": isin, "fields": sorted(fields), "gaps": gaps, "units": list(records.values()),
                       "identity_intervals": plan["identity_intervals"]})
    return result


def raw_field_groups(fields):
    output = []
    for field in fields:
        item = BY_NAME.get(field)
        if not item or item.category != "institutional":
            output.append((field.removesuffix("_整數"),))
        elif item.dimensions[0] == "dealer" and item.dimensions[1] != "net":
            output.extend((f"{item.raw[0]}({kind})", item.raw[0]) for kind in ("自行買賣", "避險"))
        else:
            output.append((item.raw[0],))
    return tuple(output)


def run_get(client, plan, progress, *, explicit_isin=None):
    code, fields, grain = (plan[key] for key in ("symbol", "fields", "grain"))
    dates = {"start": plan["requested_from"], "end": plan["requested_to"]} if plan.get("bounded") else {}
    identity_downloads = 0
    if plan["identity_refresh"]:
        refresh_identity(client, plan["identity_refresh"], progress)
        identity_downloads = progress.downloads
        plan = plan_get(client, code, fields, grain, explicit_isin, **dates)
        progress.downloads = 0
    if "groups" not in plan:
        price_plan, spans, batches = preview(client, code, fields, grain, plan["isin"], keep_partial=True, **dates)
        result = execute(client, price_plan, spans, batches, progress, apply_universe=False)
        result["downloads"] += identity_downloads
        return result
    results = []
    for group in sorted(plan["groups"], key=lambda item: item["category"] != "price"):
        if group["category"] == "price":
            price_plan, spans, batches = preview(client, code, group["fields"], group["grain"], plan["isin"], keep_partial=True, **dates)
            result = {**execute(client, price_plan, spans, batches, progress, apply_universe=False), "category": "price", "grain": group["grain"]}
        else:
            result = fetch_group(client, plan, group, progress)
        results.append(result)
        progress.downloads = 0
    outputs = [result["output"] for result in results if result["output"]]
    status = (("complete" if all(result["status"] == "complete" for result in results) else "partial") if outputs else
              ("failed" if any(result["status"] == "failed" for result in results) else "no_data"))
    return {"status": status, "downloads": identity_downloads + sum(result["downloads"] for result in results),
            "output": outputs[0] if len(outputs) == 1 else None, "outputs": outputs, "groups": results,
            "pool_coverage": None, "apply_universe": False,
            "rows": sum(result["rows"] for result in results), "gap_count": sum(result["gap_count"] for result in results)}
