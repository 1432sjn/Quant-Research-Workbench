"""Official observations, independent eligibility and immutable research snapshots."""
from collections import Counter
from contextlib import contextmanager
from datetime import date, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from zoneinfo import ZoneInfo
import json
import math
import shutil
import sqlite3

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pyarrow.compute as pc

from .config import SOURCE_ROOT, LIMITATIONS
from .store import digest, file_sha, write_json, now
from .cache import QueryCache
from .fields import BASE_FIELDS, CATALOG, REQUIRED, specification
from .field_data import source_summary, extra_fields
from twdata.core import Client
from twdata.storage import Store as OfficialStore
from twdata.security_tags import taxonomy, labels, match, conditions
from twdata.retrospective import official_rows
from twdata.reconciled_returns import build as build_returns
from twdata.research import Inputs
from twdata.stock_evidence import OfficialEvidence

FIELDS = BASE_FIELDS
DEFAULT_CONDITIONS = [{"tags": ["market:TWSE"]}, {"tags": ["product:stock"]}, {"tags": ["technology"]}]


class ReadOnlyStore(OfficialStore):
    @contextmanager
    def connection(self, write=False):
        if write:
            raise PermissionError("v3 官方來源唯讀")
        if not self.database.exists():
            yield None
            return
        con = sqlite3.connect(self.database.as_uri() + "?mode=ro", uri=True, timeout=30)
        con.row_factory = sqlite3.Row
        try:
            yield con
        finally:
            con.close()


class OverlayStore(OfficialStore):
    def __init__(self, root, source):
        super().__init__(root)
        self.source = ReadOnlyStore(source)

    def read(self, dataset, market=None, unit=None):
        rows = {(r["dataset"], r["market"], r["unit"]): r for r in self.source.read(dataset, market, unit)}
        rows.update({(r["dataset"], r["market"], r["unit"]): r for r in super().read(dataset, market, unit)})
        return sorted(rows.values(), key=lambda r: (r["anchor"], r["unit"]))

    def revisions(self, dataset, market=None):
        rows = self.source.revisions(dataset, market) + super().revisions(dataset, market)
        return list({(r["market"], r["unit"], r["observed"], r["sha"]): r for r in rows}.values())

    def checked(self, path, expected):
        return super().checked(path, expected) or self.source.checked(path, expected)


def interval(start, end):
    a, b = date.fromisoformat(start), date.fromisoformat(end)
    if str(a) != start or str(b) != end or not date(1998, 1, 1) <= a <= b <= min(date(2026, 12, 31), datetime.now(ZoneInfo("Asia/Taipei")).date()):
        raise ValueError("請選擇 1998 至 2026 已發生日期內的有效區間。")
    return a, b


def split_dates(dates, ratios=(6, 2, 2)):
    if len(ratios) != 3 or any(type(x) not in (int, float) or not math.isfinite(x) or x <= 0 for x in ratios):
        raise ValueError("切分比例需要三個正數。")
    dates = sorted(set(dates))
    n, total = len(dates), sum(ratios)
    n1, n2 = int(n * ratios[0] / total), int(n * ratios[1] / total)
    parts = [dates[:n1], dates[n1:n1+n2], dates[n1+n2:]]
    if any(not p for p in parts):
        raise ValueError("交易日不足，無法形成訓練、驗證與測試三段。")
    return {k: {"start": p[0], "end": p[-1], "days": len(p), "dates": p} for k, p in zip(("train", "validation", "test"), parts)}


class DataService:
    def __init__(self, store):
        self.store = store
        self.client = Client(root=store.root / "official-data")
        self.client.store = OverlayStore(store.root / "official-data", SOURCE_ROOT)
        self.client.rate_store = OfficialStore(store.root / "rate-limits")
        self._frames = {}
        self.query_cache = QueryCache()
        self.verified_cache = QueryCache(max_entries=256, max_bytes=64*1024)

    def _verified_pool_path(self, identifier):
        item = self.store.get("pools", identifier, omit=("references",))
        path = self.store.directory("pools", identifier) / "members.parquet"
        expected = item["files"].get("members.parquet")
        if not path.exists():
            raise ValueError("快照缺失或雜湊不符；請先還原工作資料。")
        stat = path.stat()
        stamp = (identifier, expected, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns)
        def verify():
            if file_sha(path) != expected:
                raise ValueError("快照缺失或雜湊不符；請先還原工作資料。")
            return True
        self.verified_cache.get(stamp, verify)
        return path, stamp

    def frame(self, kind, identifier, filename="members.parquet"):
        item = self.store.get(kind, identifier)
        path = self.store.directory(kind, identifier) / filename
        if not path.exists() or file_sha(path) != item["files"].get(filename):
            raise ValueError("快照缺失或雜湊不符；請先還原工作資料。")
        return pd.read_parquet(path)

    def pool_slice(self, identifier, start, end, status=None, securities=None):
        # Research reads always verify actual bytes. Push row selection into Arrow
        # before constructing pandas objects (especially nested tags/references).
        item = self.store.get("pools", identifier, omit=("references",))
        path = self.store.directory("pools", identifier) / "members.parquet"
        if not path.exists() or file_sha(path) != item["files"].get("members.parquet"):
            raise ValueError("快照缺失或雜湊不符；請先還原工作資料。")
        filters = [("date", ">=", start), ("date", "<=", end)]
        if status is not None:
            filters.append(("status", "==", status))
        if securities is not None:
            filters.append(("security_id", "in", list(securities)))
        return pq.read_table(path, filters=filters).to_pandas()

    def _publish(self, kind, identity, frames, extra=None, check=lambda:None):
        with TemporaryDirectory(dir=self.store.root, prefix="stage-") as tmp:
            stage = Path(tmp)
            for name, frame in frames.items():
                if isinstance(frame, Path):
                    shutil.copyfile(frame, stage / name)
                else:
                    frame.to_parquet(stage / name, index=False)
            files = {p.name: file_sha(p) for p in stage.iterdir()}
            identifier = digest({**identity, "files": files})
            body={**identity, **(extra or {}), "files":files, "id":identifier, "created_at":now()}
            try:
                body=self.store.get(kind,identifier)
                body.pop("archived",None)
            except KeyError:
                pass
            write_json(stage/"manifest.json",body)
            if kind=="datasets":
                import zipfile
                with zipfile.ZipFile(stage/"snapshot.zip","w",zipfile.ZIP_DEFLATED) as z:
                    for name in [*files,"manifest.json"]:z.write(stage/name,name)
            check()
            destination = self.store.directory(kind, identifier)
            destination.mkdir(parents=True, exist_ok=True)
            for p in stage.iterdir():
                check()
                target=destination/p.name
                if not target.exists() or file_sha(target)!=file_sha(p):
                    temporary=target.with_suffix(target.suffix+".staging")
                    shutil.copyfile(p,temporary)
                    temporary.replace(target)
            with self.store.lock:
                check()
                # Successful explicit creation may reproduce an archived immutable
                # version. Restore visibility without changing its snapshot.
                item = self.store.put(kind, body, identifier, immutable=True, reactivate=True)
            return item

    def create_base(self, request, check, progress):
        start, end = request.get("start", "2025-01-01"), request.get("end", "2025-12-31")
        interval(start, end)
        refs, rows, coverage = {}, [], []
        if request.get("fetch"):
            progress("下載官方歷史來源")
            issues = OfficialEvidence(self.client).collect(start, end, check,
                lambda stage,done=0,total=0,unit="",source="":progress("下載官方來源 "+source,done,total,unit),
                retrospective=True,max_requests=max(1,min(100,int(request.get("max_requests",100)))))
        else:
            issues = []
        progress("從官方行情重建每日成分")
        for i, (observations, daily) in enumerate(official_rows(self.client, start, end, check, refs)):
            check()
            for row in observations:
                row["tags"] = labels(row)
            rows.extend(observations)
            coverage.extend(daily)
            if i % 20 == 0:
                progress("重建每日成分", i, (date.fromisoformat(end)-date.fromisoformat(start)).days+1, "日")
        if not rows:
            raise ValueError("此區間沒有可重建的官方行情；請下載來源或選擇已覆蓋期間。")
        df = pd.DataFrame(rows)
        tree = taxonomy(df.industry.dropna().unique())
        identity = {"name": request.get("name") or f"基礎股票池 {start} — {end}", "kind": "base", "start": start, "end": end,
                    "parent_id": None, "root_id": None, "conditions": [], "manual_ids": None, "taxonomy": tree,
                    "references": sorted(refs.values(), key=lambda r:r["sha256"]), "limitations": LIMITATIONS,
                    "quality": "incomplete", "counts": dict(Counter(df.status)), "securities": int(df.security_id.nunique()),
                    "fetch_issues": issues, "mode": "retrospective", "engine": "v4-universe-1"}
        check()
        return self._publish("pools", identity, {"members.parquet": df, "coverage.parquet": pd.DataFrame(coverage)},check=check)

    def filter_pool(self, request, check=lambda:None, progress=lambda *args:None):
        check()
        parent = self.store.get("pools", request["parent_id"])
        start, end = request.get("start", parent["start"]), request.get("end", parent["end"])
        interval(start, end)
        if not parent["start"] <= start <= end <= parent["end"]:
            raise ValueError("篩選期間超出來源股票池。")
        filters = conditions(request.get("conditions", DEFAULT_CONDITIONS), parent["taxonomy"])
        path, _ = self._verified_pool_path(parent["id"])
        selected = request.get("manual_ids")
        if selected is not None and (not isinstance(selected, list) or any(not isinstance(s, str) for s in selected)):
            raise ValueError("人工清單包含非來源股票池的證券。")
        selected_set = set(selected) if selected is not None else None
        known, included, counts, memo = set(), set(), Counter(), {}
        parquet = pq.ParquetFile(path)
        total, done = parquet.metadata.num_rows, 0
        progress("分批套用證券標籤與手動條件", 0, total, "股日")
        with TemporaryDirectory(dir=self.store.root, prefix="filter-") as tmp:
            filtered = Path(tmp) / "members.parquet"
            writer = None
            try:
                for batch in parquet.iter_batches(batch_size=32768):
                    check()
                    table = pa.Table.from_batches([batch])
                    table = table.filter(pc.and_(pc.greater_equal(table["date"], start), pc.less_equal(table["date"], end)))
                    frame = table.to_pandas()
                    statuses, reasons = frame.status.tolist(), frame.reason.tolist()
                    # Many millions of observations share a few hundred label sets.
                    # Evaluate each unique combination once; keep memory batch-bounded.
                    for i, (sid, market, product, industry, tags) in enumerate(frame[["security_id","market","product","industry","tags"]].itertuples(index=False, name=None)):
                        known.add(sid)
                        if statuses[i] != "included":
                            continue
                        market, product, industry = (None if pd.isna(v) else v for v in (market,product,industry))
                        signature = (market, product, industry, tuple(tags))
                        result = memo.get(signature)
                        if result is None:
                            result = memo[signature] = match({"market":market,"product":product,"industry":industry,"tags":tags}, filters, parent["taxonomy"])
                        status, reason = result
                        if status == "included" and selected_set is not None and sid not in selected_set:
                            status, reason = "excluded", "manual_selection"
                        statuses[i], reasons[i] = status, reason
                    check()
                    table = table.set_column(table.schema.get_field_index("status"), "status", pa.array(statuses, type=pa.string()))
                    table = table.set_column(table.schema.get_field_index("reason"), "reason", pa.array(reasons, type=pa.string()))
                    if writer is None:
                        writer = pq.ParquetWriter(filtered, table.schema)
                    writer.write_table(table)
                    counts.update(statuses)
                    included.update(sid for sid,status in zip(frame.security_id,statuses) if status=="included")
                    done += batch.num_rows
                    progress("分批套用證券標籤與手動條件", done, total, "股日")
            finally:
                if writer is not None:
                    writer.close()
            if selected_set is not None and not selected_set <= known:
                raise ValueError("人工清單包含非來源股票池的證券。")
            if not filtered.exists():
                pq.write_table(pa.Table.from_batches([], schema=parquet.schema_arrow), filtered)
            check()
            progress("保存篩選股票池版本", done, total, "股日")
            identity = {"name": request.get("name") or "篩選股票池", "kind": "filtered", "start": start, "end": end,
                        "parent_id": parent["id"], "root_id": parent.get("root_id") or parent["id"],
                        "conditions": filters, "manual_ids": selected, "taxonomy": parent["taxonomy"],
                        "references": parent["references"], "limitations": LIMITATIONS, "quality": "incomplete",
                        "counts": dict(counts), "securities": len(included),
                        "mode": "retrospective", "engine": "v4-universe-1"}
            return self._publish("pools", identity, {"members.parquet": filtered}, check=check)

    def preview(self, identifier, day=None, limit=500, offset=0, status="included"):
        if status not in {"included", "excluded", "unknown", "all"}:
            raise ValueError("未知成分狀態")
        path, stamp = self._verified_pool_path(identifier)
        cols = ["date", "security_id", "symbol", "name", "market", "product", "industry", "status", "reason", "tags"]
        def collect():
            dates, latest, rows = set(), {}, []
            for batch in pq.ParquetFile(path).iter_batches(batch_size=65536, columns=cols):
                table = pa.Table.from_batches([batch])
                dates.update(pc.unique(table['date']).to_pylist())
                if status != 'all':
                    table = table.filter(pc.equal(table['status'], status))
                if day:
                    rows.extend(table.filter(pc.equal(table['date'], day)).to_pylist())
                elif table.num_rows:
                    # Convert only two scalar columns for last-observation selection;
                    # materialize names and nested tags for the selected rows only.
                    keys = table.select(['date', 'security_id']).to_pandas()
                    indices = keys.sort_values('date', kind='stable').drop_duplicates('security_id', keep='last').index
                    for row in table.take(pa.array(indices, type=pa.int64())).to_pylist():
                        old = latest.get(row['security_id'])
                        if old is None or row['date'] >= old['date']:
                            latest[row['security_id']] = row
            if not day:
                rows = sorted(latest.values(), key=lambda row:(row['date'], row['security_id']))
            return {'rows': rows, 'dates': sorted(dates)}
        result = self.query_cache.get(('preview', stamp, day or '', status), collect)
        return {'total':len(result['rows']), 'rows':result['rows'][offset:offset+limit], 'dates':result['dates']}

    def fields(self, identifier):
        path, stamp = self._verified_pool_path(identifier)
        existing={f['id']:f for f in self.query_cache.get(('fields', stamp),lambda:self._field_counts(path))}
        pool=self.store.get('pools',identifier,omit=('references',))
        databases=[self.client.store.database,self.client.store.source.database]
        signature=tuple((str(p),p.stat().st_mtime_ns,p.stat().st_size) for p in databases if p.exists())
        start,end=pool.get('start','1998-01-01'),pool.get('end','2026-12-31')
        summary=self.query_cache.get(('source-catalog',signature,start,end),lambda:source_summary(self.client,start,end))
        return [{**f,**existing.get(key,{}),'type':f['dtype'],
                 'available':existing.get(key,{}).get('available'),'total':next(iter(existing.values()))['total'],
                 'source_coverage':summary.get(f['category']),
                 'coverage_note':'沿用股票池固定行情版本，建立時統計。' if f['category']=='quote_extra' else
                     ('本機已有來源；建立時核對欄位與標的覆蓋。' if summary.get(f['category'],{}).get('cached_reports') else '本機尚無此期間來源；可勾選下載缺少來源。') if key not in existing else ''}
                for key,f in CATALOG.items()]

    def _field_counts(self, path):
        # Do not materialize millions of taxonomy arrays, names and source
        # references merely to display six field choices. Read numeric columns
        # in bounded Arrow batches and cache counts for this immutable snapshot.
        parquet = pq.ParquetFile(path)
        names = set(parquet.schema_arrow.names)
        raw_columns = [v[2] for v in FIELDS.values() if v[2] and v[2] in names]
        counts = {column: 0 for column in raw_columns}
        total = 0
        for batch in parquet.iter_batches(batch_size=65536, columns=["status", *raw_columns]):
            frame = batch.to_pandas()
            eligible = frame[frame.status == "included"]
            total += len(eligible)
            for column in raw_columns:
                counts[column] += int(pd.to_numeric(eligible[column], errors="coerce").notna().sum())
        result = [{"id":k,"label":v[0],"type":"float64","unit":v[1],"frequency":"day",
                 "adjustment":"raw" if k.startswith("raw.") else "reconciled_total_return" if k=="adjusted.total_return" else "none",
                 "available":counts.get(v[2]),
                 "total":total,"required_for_evaluation":k in REQUIRED} for k,v in FIELDS.items()]
        return result

    def build_dataset(self, request, check, progress, parent=None):
        pool = self.store.get("pools", request["pool_id"])
        start, end = request["start"], request["end"]
        interval(start, end)
        if not pool["start"] <= start <= end <= pool["end"]:
            raise ValueError("資料期間不得超過股票池。")
        fields = list(dict.fromkeys(request.get("fields", REQUIRED)))
        if not fields or any(f not in CATALOG for f in fields):
            raise ValueError("未知或空白欄位選擇。")
        progress("讀取研究期間與合格成分")
        members = self.pool_slice(pool["id"], start, end, status="included")
        check()
        if members.empty:
            raise ValueError("此期間沒有合格股票池成分。")
        root_id = pool.get("root_id") or pool["id"]
        root = self.store.get("pools", root_id)
        base = self.pool_slice(root_id, start, end, securities=members.security_id.unique())
        check()
        # Eligibility does not truncate price histories when a security exits the filter.
        keys = set(zip(members.date, members.security_id))
        base["eligible"] = [(d,s) in keys for d,s in zip(base.date,base.security_id)]
        calendar_inputs = Inputs(self.client, ("twse_calendar",), date.fromisoformat(start), date.fromisoformat(end))
        calendar = sorted({str(r["年月日"]) for _,r,_ in calendar_inputs.rows("twse_calendar") if start <= str(r["年月日"]) <= end})
        if parent:
            calendar = parent["calendar"]
        if not calendar:
            raise ValueError("缺少官方交易日曆，不能以有價格日期壓縮報酬期間。")
        base = base[base.date.isin(calendar)]
        progress("核對公司行動與含息報酬", 0, len(base), "股日")
        returns, evidence = ({}, {})
        calculate_returns = "adjusted.total_return" in fields and (not parent or "adjusted.total_return" not in parent["fields"])
        if calculate_returns:
            returns, evidence = build_returns(self.client, base.to_dict("records"), {"references":root["references"]}, start, end, check)
        cols = ["date", "security_id", "symbol", "name", "market", "status", "reason", "source_revision", "quote_known", "eligible"]
        panel = base[cols].copy()
        for f in fields:
            if parent and f in parent["fields"]:continue
            if f not in FIELDS:continue
            raw = FIELDS[f][2]
            panel[f] = pd.to_numeric(base[raw], errors="coerce") if raw else [float(returns[d,s][0]) if returns.get((d,s),(None,))[0] is not None else float("nan") for d,s in zip(base.date,base.security_id)]
        panel["return_reason"] = [returns.get((d,s),(None,"not_requested"))[1] for d,s in zip(base.date,base.security_id)]
        # First-day trade units must be explicit. Unknown entitlements cannot be filled.
        blocked_reasons = {"ambiguous_combined_action","unresolved_entitlement","unresolved_ex_action","pinned_quote_mismatch"}
        panel["entry_units_ok"] = ~panel.return_reason.isin(blocked_reasons) & (panel.status == "included")
        positions = {d:i for i,d in enumerate(calendar)}
        prior = {}
        for idx,row in panel.sort_values(["date","security_id"]).iterrows():
            sid,d = row.security_id,row.date
            if calculate_returns and (sid not in prior or positions[d] != positions[prior[sid]]+1):
                panel.at[idx,"adjusted.total_return"] = float("nan")
                panel.at[idx,"return_reason"] = "nonconsecutive_market_session"
            prior[sid] = d
        with TemporaryDirectory(dir=self.store.root,prefix="fields-") as temporary:
            extra=[f for f in fields if f not in FIELDS and (not parent or f not in parent["fields"])]
            observations=Path(temporary)/"field-observations.parquet"
            additional,refs,native_counts,gaps=extra_fields(self.client,base,extra,start,end,check,progress,observations,
                fetch=bool(request.get('fetch_extra',False))) if extra else ({},[],{},[])
            for field,values in additional.items():panel[field]=values
            if parent:
                original = self.frame("datasets", parent["id"], "prices.parquet")
                keys = ["date", "security_id"]
                added = [f for f in fields if f not in parent["fields"]]
                metadata = ["return_reason","entry_units_ok"] if "adjusted.total_return" in added else []
                # Preserve every original row, retained value and eligibility flag.
                panel = original.drop(columns=[f for f in parent["fields"] if f not in fields]+metadata).merge(
                    panel[keys+added+metadata], on=keys, how="left", validate="one_to_one", sort=False)
                members = self.frame("datasets", parent["id"])
                if "field-observations.parquet" in parent["files"]:
                    old_obs = self.frame("datasets", parent["id"], "field-observations.parquet")
                    if observations.exists():
                        old_obs = pd.concat([old_obs, pd.read_parquet(observations)], ignore_index=True)
                    old_obs[old_obs.field_id.isin(fields)].to_parquet(observations, index=False)
            counts = {f:int(panel.loc[panel.eligible,f].notna().sum()) for f in fields}
            specs = {f:specification(f) for f in fields}
            quality={f:{'native_observations':native_counts.get(f),'valid_daily_values':counts[f],
                        'factor_available':counts[f]>0} for f in extra}
            references=list({r['sha256']:r for r in [*root["references"],*refs]}.values())
            identity = {"name": request.get("name") or f"研究資料 {start} — {end}", "pool_id":pool["id"], "start":start,"end":end,
                        "fields":specs,"calendar":calendar,"quality":"incomplete","limitations":LIMITATIONS,"mode":"retrospective",
                        "rows":len(panel),"eligible_rows":int(panel.eligible.sum()),"securities":int(panel.security_id.nunique()),
                        "valid_counts":counts,"return_evidence":evidence,"references":references,"engine":"v4-data-2",
                        "field_quality":quality,"field_gaps":gaps}
            if parent:
                identity.update(parent_dataset_id=parent["id"], engine="v4-field-edit-1")
                identity["references"] = list({r['sha256']:r for r in [*parent["references"],*references]}.values())
                if "adjusted.total_return" not in added:
                    identity["return_evidence"] = parent["return_evidence"]
                identity["fields"].update({f:v for f,v in parent["fields"].items() if f in fields})
                identity["field_quality"].update({f:v for f,v in parent.get("field_quality",{}).items() if f in fields})
                identity["field_gaps"] = [*parent.get("field_gaps",[]),*gaps]
            check()
            frames={"prices.parquet":panel,"members.parquet":members}
            if observations.exists():frames["field-observations.parquet"]=observations
            return self._publish("datasets", identity, frames, check=check)

    def edit_fields(self, identifier, request, check, progress):
        if set(request) - {"fields", "fetch_extra"}:
            raise ValueError("只能增刪欄位，不能變更期間、股票池或分割。")
        parent = self.store.get("datasets", identifier)
        fields = request.get("fields")
        if not isinstance(fields,list) or not fields or any(not isinstance(f,str) or f not in CATALOG for f in fields):
            raise ValueError("請選擇有效欄位。")
        if set(fields) == set(parent["fields"]):
            raise ValueError("欄位未變更。")
        splits = [s for s in self.store.listing("splits") if s["dataset_id"] == identifier]
        if not splits:
            raise ValueError("原資料沒有分割設定，無法建立固定分割版本。")
        result = self.build_dataset({"name":parent["name"], "pool_id":parent["pool_id"],
            "start":parent["start"],"end":parent["end"],**request},check,progress,parent=parent)
        copies = []
        for split in splits:
            body = {k:v for k,v in split.items() if k not in {"id","created_at","archived"}}
            body.update(dataset_id=result["id"], parent_split_id=split["id"])
            copies.append(self.store.put("splits",body,immutable=True,reactivate=True)["id"])
        # Switch list visibility only after the new snapshot and all splits exist.
        # Publish visibility and study bindings in one catalog transaction.
        self.store.sync_study_datasets(replaced_dataset=identifier)
        return {"dataset_id":result["id"],"split_id":copies[0],"split_ids":copies}

    def split(self, request, save=True):
        dataset = self.store.get("datasets",request["dataset_id"])
        ratios = request.get("ratios",[6,2,2])
        parts = split_dates(dataset["calendar"],ratios)
        label = ":".join(f"{float(value):g}" for value in ratios)
        result = {"name":request.get("name") or dataset["name"]+" · "+label, "dataset_id":dataset["id"],"ratios":ratios,"parts":parts,"warmup":"within_partition","engine":"v4-split-1"}
        return self.store.put("splits",result,immutable=True,reactivate=True) if save else result

    def restore(self, identifier):
        import zipfile
        item = self.store.get("datasets",identifier)
        folder = self.store.directory("datasets",identifier)
        with zipfile.ZipFile(folder/"snapshot.zip") as z:
            verified={}
            for name,sha in item["files"].items():
                content = z.read(name)
                import hashlib
                if hashlib.sha256(content).hexdigest()!=sha:
                    raise ValueError("快照校驗失敗")
                verified[name]=content
            for name,content in verified.items():
                (folder/name).write_bytes(content)
        return {"id":identifier,"restored":True,"files":item["files"]}
