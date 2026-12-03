"""Local, rebuildable index for browsing verified processed Feather without exporting first."""
from collections import defaultdict
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import ExitStack, closing, contextmanager
from dataclasses import dataclass
from functools import lru_cache
from hashlib import file_digest
from itertools import islice
import json
import os
import sqlite3
import stat
import threading
import zlib
from datetime import datetime
from pathlib import Path
from time import monotonic

import pyarrow as pa
import pyarrow.ipc as ipc
from filelock import Timeout as FileLockTimeout

from .capabilities import ALL_FIELDS, BY_NAME
from .catalog import DATASETS, inventory
from .core import TAIPEI
from .parsing import SCHEMA, as_date, number
from .products import candidate_code
from .reit import ASSET_FIELDS, asset_evidence, distribution_dates
from .storage import commit_export, digest, recover_export

BASIC = ("年月日", "代號", "個股名稱", "市場")
TRACK = ("發布時間", "取得時間", "來源資料集", "下載單位")
EXCLUDE = {"原始欄位", "PDF原始內容"}
NOTES = {"day": "報表資料日", "week": "報表週期", "month": "報告月", "quarter": "報告季",
         "year": "報告年", "event": "事件日期", "snapshot": "保留報表日期與取得時間；快照不能回填歷史"}
CACHE_SCHEMA = 1
CACHE_BUSY = object()
DEFAULT_CACHE_WORKERS = 8
MAX_CACHE_WORKERS = 16
STAMP_SUFFIXES = {"twse_reit_assets": ":reit-v2", "twse_reit_reports": ":reit-v2", "twse_calendar": ":calendar-v1"}
CHECKPOINT_FILES = 32
CHECKPOINT_SECONDS = 5
FIRST_SNAPSHOT_FILES = 48
BATCH_STAT_FILES = 128
BULK_INDEX_FILES = 512
LOOKUPS = {"lookup": "locations(code,day,key,batch,offset)", "unit_field_lookup": "unit_fields(code,key)"}


@dataclass
class UnitScan:
    key: str
    record: sqlite3.Row
    stamp: str | None = None
    data: tuple | None = None
    warning: str | None = None
    resumed: bool = False


def database_busy(error):
    code = getattr(error, "sqlite_errorcode", None)
    return isinstance(error, FileLockTimeout) or (
        isinstance(error, sqlite3.Error) and code is not None and (code & 255) in {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED})


def json_raw(row, dataset):
    raw = json.loads(row.get("原始欄位") or "{}")
    if not isinstance(raw, dict):
        return {}
    if dataset == "twse_reit_assets":
        details = {**raw, **asset_evidence(raw)}
        return {**details, **{field: details.get(label) for field, label in ASSET_FIELDS.items()}}
    if dataset == "twse_reit_reports":
        return {**raw, **distribution_dates(raw)}
    return raw


def cell(row, raw, name):
    value = row.get(name)
    return raw.get(name) if value is None else value


def present(value):
    return value is not None and (not isinstance(value, str) or value.strip() not in {"", "-", "--", "---", "N/A"})


def scalar(value):
    if value is None or isinstance(value, (str, bool, int, float)):
        return value
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False, default=str)
    return str(value)


class LocalLibrary:
    def __init__(self, client, *, cache_workers=DEFAULT_CACHE_WORKERS, research_root=None):
        if type(cache_workers) is not int or not 1 <= cache_workers <= MAX_CACHE_WORKERS:
            raise ValueError(f"盤點執行緒數須為 1–{MAX_CACHE_WORKERS}")
        self.client = client
        self.research_root = Path(research_root or client.store.root).resolve()
        self.cache_workers = cache_workers
        folder = client.store.meta
        if client.ui_cache_root is not None:
            folder = client.ui_cache_root / digest(str(client.store.root).encode())[:24]
        self.path = folder / "browse-v1.sqlite3"
        self.state_lock = threading.Lock()
        self.refresh_state = {"status": "indexing", "processed": 0, "total": 0}
        self.wake = threading.Event()
        self.stop = threading.Event()
        self.worker = None
        self.sources = {row["id"]: row for row in inventory()}
        self.units = defaultdict(lambda: defaultdict(set))
        for field in ALL_FIELDS:
            for dataset in field.describe()["sources"]:
                for label in (field.field, *field.raw):
                    if isinstance(label, str):
                        self.units[dataset][label].add(field.unit)

    def start(self, interval=30):
        self.worker = threading.Thread(target=self.refresh_background, args=(interval,), name="twdata-cache", daemon=True)
        self.worker.start()

    def close(self):
        self.stop.set()
        self.wake.set()
        if self.worker is not None:
            self.worker.join()

    def refresh_background(self, interval):
        db = None
        try:
            while not self.stop.is_set():
                self.wake.clear()
                with self.state_lock:
                    self.refresh_state = {"status": "indexing", "processed": 0, "total": 0}
                delay = interval
                try:
                    if db is None:
                        db = self.open_writer(timeout=1)
                    self.refresh_snapshot(db, timeout=1, progressive=True)
                    state = {"status": "ready"}
                except Exception as error:
                    if database_busy(error):
                        state = {"status": "busy"}
                        delay = min(interval, 2)
                    else:
                        state = {"status": "error", "error": f"背景盤點失敗：{error}"}
                        if db is not None and isinstance(error, sqlite3.Error):
                            db.close()
                            db = None
                with self.state_lock:
                    self.refresh_state = state
                if not self.stop.is_set():
                    self.wake.wait(delay)
        finally:
            if db is not None:
                db.close()

    def refresh_snapshot(self, db=None, *, timeout=25, max_files=None, progressive=False):
        from .workbench_cache import local_inputs

        if max_files is not None and (type(max_files) is not int or max_files < 1):
            raise ValueError("每階段盤點檔案數至少為 1")
        if db is None:
            with closing(self.open_writer(timeout=timeout)) as connection:
                return self.refresh_snapshot(connection, timeout=timeout, max_files=max_files, progressive=progressive)
        with self.client.store.lock("browse-v1:inventory").acquire(timeout=timeout):
            previous = self.saved(db, "snapshot") or {}
            expected, coverage, revisions, gaps = local_inputs(self, timeout=timeout)
            if progressive and not previous and max_files is None:
                existing = dict(db.execute("SELECT key,stamp FROM units"))
                if existing:
                    self.publish_snapshot(db, previous, existing, set(existing), set(), coverage, revisions, gaps, partial=True)
                elif len(expected) > FIRST_SNAPSHOT_FILES:
                    first = sorted(expected, key=lambda row: (row["anchor"], row["dataset"], row["unit"]), reverse=True)
                    seed = self.refresh(db, expected=first[:FIRST_SNAPSHOT_FILES], max_files=None)
                    self.publish_snapshot(db, previous, *seed, coverage, revisions, gaps, partial=True)
                previous = self.saved(db, "snapshot") or {}
            existing, active, updates = self.refresh(db, expected=expected, max_files=max_files)
            if len(active) < len(expected):
                with self.state_lock:
                    return {**self.refresh_state, "status": "paused"}
            self.check_running()
            return self.publish_snapshot(db, previous, existing, active, updates, coverage, revisions, gaps)

    def publish_snapshot(self, db, previous, existing, active, updates, coverage, revisions, gaps, *, partial=False):
        from .workbench_cache import refresh_summaries

        db.set_progress_handler(self.stop.is_set, 10_000)
        try:
            with self.state_lock:
                self.refresh_state["phase"] = "summarizing"
            with db:
                db.execute("BEGIN IMMEDIATE")
                # Rebuild summaries with one sequential scan when many units changed.
                rebuild = previous.get("schema") != CACHE_SCHEMA or (previous.get("partial") and len(updates) > FIRST_SNAPSHOT_FILES)
                changed = self.publish(db, existing, active, updates, rebuild=rebuild)
                summaries, other_changed = refresh_summaries(self, db, coverage, revisions, gaps)
                self.check_running()
                snapshot = {"updated_at": datetime.now(TAIPEI).isoformat(timespec="seconds"), "schema": CACHE_SCHEMA,
                            "partial": partial,
                            "revision": previous.get("revision", 0) + int(changed or other_changed or partial != previous.get("partial", False))}
                self.save(db, "snapshot", snapshot)
                if partial:
                    db.executemany("DELETE FROM browse_pending_v1 WHERE key=?", ((key,) for key in updates))
                else:
                    db.execute("DELETE FROM browse_pending_v1")
                return {**snapshot, "status": "ready", "workers": self.cache_workers,
                        "symbols": db.execute("SELECT COUNT(*) FROM browse_symbols").fetchone()[0], **summaries}
        finally:
            db.set_progress_handler(None, 0)

    @staticmethod
    def saved(db, key):
        if db is None or db is CACHE_BUSY:
            return None
        row = db.execute("SELECT value FROM browse_cache WHERE key=?", (key,)).fetchone()
        return json.loads(row[0]) if row else None

    @staticmethod
    def save(db, key, value):
        db.execute("INSERT OR REPLACE INTO browse_cache VALUES (?,?)", (key, json.dumps(value, ensure_ascii=False)))

    def status(self, db):
        if db is CACHE_BUSY:
            return {"status": "busy", "available": False}
        snapshot = self.saved(db, "snapshot")
        if snapshot and snapshot.get("schema") != CACHE_SCHEMA:
            snapshot = None
        with self.state_lock:
            state = dict(self.refresh_state)
        return {**state, "available": snapshot is not None, **(snapshot or {})}

    def browse_async(self, payload):
        if payload.get("refresh") is True:
            self.wake.set()
        with self.database() as db:
            state = self.status(db)
            if payload.get("kind") == "status" or not state["available"]:
                return state
            if state.get("partial") and payload.get("kind") == "export":
                raise ValueError("首次盤點尚未完成；完整快照發布後即可匯出")
            return {**self.browse(db, payload), "cache": state}

    def source_info(self, dataset, market):
        definition = DATASETS.get(dataset, {})
        record = self.sources.get(definition.get("catalog_id", dataset), {})
        title = record.get("title") or dataset
        try:
            grain = self.client.source(dataset, market)["grain"]
        except (ValueError, KeyError):
            grain = "unknown"
        return {"title": title, "category": record.get("category") or ({"day": "日資料", "month": "月報", "quarter": "財報", "event": "事件", "snapshot": "快照"}.get(grain, "其他")),
                "grain": grain, "date_note": NOTES.get(grain, "原始報表日期")}

    @contextmanager
    def database(self):
        if not self.path.is_file():
            yield None
            return
        db = None
        try:
            try:
                db = sqlite3.connect(f"{self.path.as_uri()}?mode=ro", uri=True, timeout=0.25)
                db.execute("BEGIN")
                ready = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='browse_cache'").fetchone()
            except sqlite3.Error as error:
                if not database_busy(error):
                    raise
                if db is not None:
                    db.close()
                    db = None
                yield CACHE_BUSY
            else:
                yield db if ready else None
        finally:
            if db is not None:
                db.close()

    def open_writer(self, *, timeout):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        db = sqlite3.connect(self.path, timeout=timeout)
        try:
            mode = db.execute("PRAGMA journal_mode").fetchone()[0]
            if mode != "wal" and db.execute("PRAGMA journal_mode=WAL").fetchone()[0] != "wal":
                raise ValueError("瀏覽索引無法啟用 WAL；請確認資料目錄可寫入")
            db.executescript('''
                PRAGMA foreign_keys=ON;
                PRAGMA synchronous=NORMAL;
                PRAGMA cache_size=-65536;
                CREATE TABLE IF NOT EXISTS units(key TEXT PRIMARY KEY, dataset TEXT NOT NULL, market TEXT NOT NULL,
                    unit TEXT NOT NULL, anchor TEXT NOT NULL, product TEXT NOT NULL, hash TEXT NOT NULL,
                    stamp TEXT NOT NULL, warning TEXT);
                CREATE TABLE IF NOT EXISTS locations(key TEXT NOT NULL REFERENCES units ON DELETE CASCADE,
                    code TEXT NOT NULL, day TEXT NOT NULL, name TEXT, batch INTEGER NOT NULL, offset INTEGER NOT NULL,
                    PRIMARY KEY(key,batch,offset));
                CREATE TABLE IF NOT EXISTS fields(key TEXT NOT NULL REFERENCES units ON DELETE CASCADE,
                    code TEXT NOT NULL, label TEXT NOT NULL, PRIMARY KEY(key,code,label));
                CREATE INDEX IF NOT EXISTS field_lookup ON fields(code,key);
                CREATE TABLE IF NOT EXISTS field_sets(id INTEGER PRIMARY KEY, labels TEXT NOT NULL UNIQUE);
                CREATE TABLE IF NOT EXISTS unit_fields(key TEXT NOT NULL REFERENCES units ON DELETE CASCADE,
                    code TEXT NOT NULL, field_set INTEGER NOT NULL REFERENCES field_sets,
                    PRIMARY KEY(key,code)) WITHOUT ROWID;
                CREATE INDEX IF NOT EXISTS browse_warnings ON units(dataset,market,anchor) WHERE warning IS NOT NULL;
                CREATE TABLE IF NOT EXISTS browse_cache(key TEXT PRIMARY KEY, value TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS browse_symbols(code TEXT PRIMARY KEY, name TEXT,
                    first TEXT NOT NULL, last TEXT NOT NULL, records INTEGER NOT NULL);
                CREATE TABLE IF NOT EXISTS browse_groups(code TEXT NOT NULL, dataset TEXT NOT NULL, market TEXT NOT NULL,
                    first TEXT NOT NULL, last TEXT NOT NULL, records INTEGER NOT NULL, PRIMARY KEY(code,dataset,market));
                CREATE TABLE IF NOT EXISTS browse_sessions(key TEXT NOT NULL REFERENCES units ON DELETE CASCADE,
                    day TEXT NOT NULL, PRIMARY KEY(key,day));
                CREATE INDEX IF NOT EXISTS browse_session_days ON browse_sessions(day);
                CREATE TABLE IF NOT EXISTS browse_gaps(dataset TEXT,market TEXT,anchor TEXT,unit TEXT,code TEXT,status TEXT,reason TEXT,
                    PRIMARY KEY(dataset,market,anchor,unit));
                CREATE TABLE IF NOT EXISTS browse_pending_v1(key TEXT PRIMARY KEY, stamp TEXT NOT NULL, payload BLOB NOT NULL);
                CREATE TEMP TABLE dirty_codes(code TEXT PRIMARY KEY);
                CREATE TEMP TABLE group_rollup(code TEXT, dataset TEXT, market TEXT, name TEXT,
                    first TEXT, last TEXT, records INTEGER);
            ''')
            for name, target in LOOKUPS.items():
                db.execute(f"CREATE INDEX IF NOT EXISTS {name} ON {target}")
            return db
        except Exception:
            db.close()
            raise

    def resolved(self, product):
        path = (self.client.store.root / product).resolve()
        if not path.is_relative_to((self.client.store.root / "processed").resolve()):
            raise ValueError("成品路徑不在資料目錄")
        return path

    @staticmethod
    def stat_stamp(info):
        return f"{info.st_size}:{info.st_mtime_ns}:{info.st_ctime_ns}"

    def stamp(self, path):
        return self.stat_stamp(path.stat())

    def refresh(self, db, *, expected, max_files):
        existing = dict(db.execute("SELECT key,stamp FROM units"))
        staged = dict(db.execute("SELECT key,stamp FROM browse_pending_v1"))
        active = set()
        updates = set()
        new_scans = uncommitted = 0
        last_checkpoint = monotonic()
        with self.state_lock:
            self.refresh_state.update(phase="scanning", processed=0, total=len(expected), staged=len(staged),
                                      workers=min(self.cache_workers, len(expected)))
        staged_keys = set(staged)
        try:
            with closing(self.scan_units(expected, existing, staged)) as scans:
                for position, result in enumerate(scans, 1):
                    self.check_running()
                    active.add(result.key)
                    if result.stamp is not None:
                        updates.add(result.key)
                        if not result.resumed:
                            self.stage_scan(db, result)
                            staged_keys.add(result.key)
                            new_scans += 1
                            uncommitted += 1
                    if uncommitted >= CHECKPOINT_FILES or (uncommitted and monotonic() - last_checkpoint >= CHECKPOINT_SECONDS):
                        db.commit()
                        uncommitted = 0
                        last_checkpoint = monotonic()
                    with self.state_lock:
                        self.refresh_state["processed"] = position
                        if not uncommitted:
                            self.refresh_state["staged"] = len(staged_keys)
                    if max_files is not None and new_scans >= max_files:
                        break
            db.commit()
        except (InterruptedError, KeyboardInterrupt):
            db.commit()
            raise
        except BaseException:
            db.rollback()
            raise
        with self.state_lock:
            self.refresh_state.update(staged=len(staged_keys), new_scans=new_scans)
            if len(active) == len(expected):
                self.refresh_state["phase"] = "summarizing"
        return existing, active, updates

    def publish(self, db, existing, active, updates, *, rebuild):
        db.execute("DELETE FROM dirty_codes")
        changed = rebuild or bool(updates)
        field_sets = {}
        merged = 0
        # Sorting each lookup once avoids random index writes for large initial imports.
        rebuild_lookups = rebuild and len(updates) >= BULK_INDEX_FILES
        if rebuild_lookups:
            for name in LOOKUPS:
                db.execute(f"DROP INDEX IF EXISTS {name}")
        with self.state_lock:
            self.refresh_state.update(phase="publishing", published=0, publishing=len(updates))
        pending = db.execute("SELECT key,stamp,payload FROM browse_pending_v1") if updates else ()
        for key, stamp, payload in pending:
            if key not in updates:
                continue
            self.check_running()
            if key in existing:
                if not rebuild:
                    self.mark_dirty(db, key)
                db.execute("DELETE FROM units WHERE key=?", (key,))
            self.write_scan(db, key, stamp, payload, field_sets, track_dirty=not rebuild)
            merged += 1
            if merged % CHECKPOINT_FILES == 0 or merged == len(updates):
                with self.state_lock:
                    self.refresh_state["published"] = merged
        for key in existing.keys() - active:
            self.check_running()
            changed = True
            if not rebuild:
                self.mark_dirty(db, key)
            db.execute("DELETE FROM units WHERE key=?", (key,))
        if rebuild:
            db.execute("DELETE FROM browse_symbols")
            db.execute("DELETE FROM browse_groups")
        elif changed:
            db.execute("DELETE FROM browse_symbols WHERE code IN (SELECT code FROM dirty_codes)")
            db.execute("DELETE FROM browse_groups WHERE code IN (SELECT code FROM dirty_codes)")
        if changed:
            with self.state_lock:
                self.refresh_state["phase"] = "summarizing"
            db.execute("DELETE FROM group_rollup")
            locations = "locations l NOT INDEXED" if rebuild else "dirty_codes d CROSS JOIN locations l ON l.code=d.code"
            db.execute(f"""INSERT INTO group_rollup SELECT l.code,u.dataset,u.market,MAX(l.name),MIN(l.day),MAX(l.day),COUNT(*)
                           FROM {locations} CROSS JOIN units u USING(key) GROUP BY l.code,u.dataset,u.market""")
            db.execute("""INSERT INTO browse_symbols SELECT code,MAX(name),MIN(first),MAX(last),SUM(records)
                          FROM group_rollup GROUP BY code""")
            db.execute("""INSERT INTO browse_groups SELECT code,dataset,market,first,last,records FROM group_rollup""")
        if rebuild_lookups:
            for name, target in LOOKUPS.items():
                db.execute(f"CREATE INDEX {name} ON {target}")
        return changed

    def check_running(self):
        if self.stop.is_set():
            raise InterruptedError("盤點已停止")

    def scan_units(self, expected, existing, staged):
        processed_root = (self.client.store.root / "processed").resolve()

        @lru_cache(maxsize=256)
        def resolve_parent(path):
            return path.resolve()

        file_stats = self.directory_stamps(expected, processed_root, resolve_parent)

        def scan(record):
            return self.scan_unit(record, existing, staged, processed_root, resolve_parent, file_stats)

        workers = min(self.cache_workers, len(expected))
        if workers <= 1:
            yield from map(scan, expected)
            return
        records = iter(expected)
        with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="twdata-scan") as pool:
            pending = {pool.submit(scan, record) for record in islice(records, workers)}
            while pending:
                self.check_running()
                done, pending = wait(pending, return_when=FIRST_COMPLETED)
                while done:
                    yield done.pop().result()
                    if (record := next(records, None)) is not None:
                        pending.add(pool.submit(scan, record))

    def directory_stamps(self, expected, processed_root, resolve_parent):
        # Windows supplies regular-file size and timestamps with its directory listing.
        if os.name != "nt" or len(expected) < BATCH_STAT_FILES:
            return {}
        folders = defaultdict(set)
        for record in expected:
            candidate = self.client.store.root / record["product"]
            folders[candidate.parent].add(candidate.name)
        file_stats = {}
        for parent, names in folders.items():
            self.check_running()
            try:
                resolved = resolve_parent(parent)
                if not resolved.is_relative_to(processed_root):
                    continue
                with os.scandir(resolved) as entries:
                    for entry in entries:
                        if entry.name not in names:
                            continue
                        try:
                            info = entry.stat(follow_symlinks=False)
                        except OSError:
                            continue
                        if stat.S_ISREG(info.st_mode) and not info.st_file_attributes & stat.FILE_ATTRIBUTE_REPARSE_POINT:
                            file_stats[parent / entry.name] = self.stat_stamp(info)
            except (OSError, RuntimeError):
                continue  # Per-file probing still produces the correct warning or resolves links.
        return file_stats

    def scan_unit(self, record, existing, staged, processed_root, resolve_parent, file_stats):
        self.check_running()
        dataset, market, unit, product, sha = (record[name] for name in ("dataset", "market", "unit", "product", "product_sha"))
        key = digest(json.dumps([dataset, market, unit, product, sha]).encode())
        stamp = "missing"
        try:
            candidate = self.client.store.root / product
            path = resolve_parent(candidate.parent) / candidate.name
            listed_stamp = file_stats.get(candidate)
            if listed_stamp is None and path.is_symlink():
                path = path.resolve()
            if not path.is_relative_to(processed_root):
                raise ValueError("成品路徑不在資料目錄")
            file_stamp = listed_stamp if listed_stamp is not None else self.stamp(path)
            stamp = file_stamp + STAMP_SUFFIXES.get(dataset, "")
            if stamp == existing.get(key):
                return UnitScan(key, record)
            if stamp == staged.get(key):
                return UnitScan(key, record, stamp, resumed=True)
            if listed_stamp is not None and (path.is_symlink() or self.stamp(path) != file_stamp):
                raise ValueError("成品在盤點期間變更；將於下次盤點重新核對")
            with path.open("rb") as stream:
                if file_digest(stream, "sha256").hexdigest() != sha:
                    raise ValueError("成品雜湊校驗失敗；可嘗試離線重建")
            data = self.index_file(path, dataset, record["anchor"])
            if self.stamp(path) != file_stamp:
                raise ValueError("成品在盤點期間變更；將於下次盤點重新核對")
            return UnitScan(key, record, stamp, data)
        except InterruptedError:
            raise
        except (OSError, ValueError, KeyError, RuntimeError, pa.ArrowException) as error:
            if stamp == existing.get(key):
                return UnitScan(key, record)
            if stamp == staged.get(key):
                return UnitScan(key, record, stamp, resumed=True)
            warning = "成品不存在；可嘗試離線重建" if isinstance(error, FileNotFoundError) else str(error)
            return UnitScan(key, record, stamp, warning=warning)

    @staticmethod
    def mark_dirty(db, key):
        db.execute("INSERT OR IGNORE INTO dirty_codes SELECT DISTINCT code FROM locations WHERE key=?", (key,))

    @staticmethod
    def stage_scan(db, result):
        identity = tuple(result.record[name] for name in ("dataset", "market", "unit", "anchor", "product", "product_sha"))
        data = None
        if result.data is not None:
            positions, fields, sessions = result.data
            data = (positions, {code: sorted(labels) for code, labels in fields.items()}, sessions)
        payload = json.dumps((identity, result.warning, data), ensure_ascii=False, separators=(",", ":")).encode()
        db.execute("INSERT OR REPLACE INTO browse_pending_v1 VALUES (?,?,?)", (result.key, result.stamp, zlib.compress(payload, level=1)))

    @staticmethod
    def write_scan(db, key, stamp, payload, field_sets, *, track_dirty):
        identity, warning, data = json.loads(zlib.decompress(payload))
        db.execute("INSERT INTO units VALUES (?,?,?,?,?,?,?,?,?)", (key, *identity, stamp, warning))
        if data is not None:
            positions, fields, sessions = data
            db.executemany("INSERT INTO locations VALUES (?,?,?,?,?,?)", ((key, *position) for position in positions))
            packed = []
            for code, labels in fields.items():
                label_set = tuple(labels)
                if label_set not in field_sets:
                    serialized = json.dumps(labels, ensure_ascii=False, separators=(",", ":"))
                    db.execute("INSERT INTO field_sets(labels) VALUES (?) ON CONFLICT(labels) DO NOTHING", (serialized,))
                    field_sets[label_set] = db.execute("SELECT id FROM field_sets WHERE labels=?", (serialized,)).fetchone()[0]
                packed.append((key, code, field_sets[label_set]))
            db.executemany("INSERT INTO unit_fields VALUES (?,?,?)", packed)
            db.executemany("INSERT INTO browse_sessions VALUES (?,?)", ((key, day) for day in sessions))
            if track_dirty:
                db.executemany("INSERT OR IGNORE INTO dirty_codes VALUES (?)", ((code,) for code in fields))

    def index_file(self, path, dataset, anchor):
        positions, available, days = [], defaultdict(set), set()
        calendar = dataset == "twse_calendar"
        with pa.memory_map(str(path), "r") as handle:
            reader = ipc.open_file(handle)
            if calendar and "年月日" not in reader.schema.names:
                raise ValueError("交易日曆成品缺少年月日欄位")
            labels = [i for i, f in enumerate(reader.schema) if not (pa.types.is_binary(f.type) or pa.types.is_large_binary(f.type))]
            reader = ipc.open_file(handle, options=ipc.IpcReadOptions(included_fields=labels))
            for batch in range(reader.num_record_batches):
                self.check_running()
                for offset, row in enumerate(reader.get_batch(batch).to_pylist()):
                    code, when = row.get("代號"), row.get("年月日")
                    if calendar:
                        days.add(when)
                    if not candidate_code(code) or when is None:
                        continue
                    positions.append((code, str(when), row.get("個股名稱"), batch, offset))
                    for source in (row, json_raw(row, dataset)):
                        available[code].update(label for label, value in source.items() if label not in EXCLUDE and present(value))
        month = as_date(anchor) if days else None
        sessions = tuple(map(str, days)) if days and all(day is not None and day.replace(day=1) == month for day in days) else ()
        return positions, available, sessions

    @staticmethod
    def warnings(db, dataset=None, market=None):
        if dataset:
            return [{"dataset": d, "market": m, "unit": u, "reason": reason} for d,m,u,reason in db.execute(
                "SELECT dataset,market,unit,warning FROM units WHERE warning IS NOT NULL AND dataset=? AND market=? ORDER BY anchor,unit LIMIT 40", (dataset,market))]
        return [{"dataset": d, "market": m, "unit": u, "reason": reason} for d,m,u,reason in db.execute(
            "SELECT dataset,market,unit,warning FROM units WHERE warning IS NOT NULL ORDER BY anchor,dataset,market,unit LIMIT 40")]

    def browse(self, db, payload):
        action = payload.get("kind", "symbols")
        if action not in {"symbols", "groups", "rows", "export"}:
            raise ValueError("未知的本機資料瀏覽方式")
        if action == "symbols":
            query = str(payload.get("search") or "").strip()[:80]
            code_query = query.upper()
            args = (query, code_query, query)
            condition = "WHERE ?='' OR instr(code,?)>0 OR instr(name,?)>0"
            total = db.execute(f"SELECT COUNT(*) FROM browse_symbols {condition}", args).fetchone()[0]
            rows = db.execute(f"SELECT code,name,first,last,records FROM browse_symbols {condition} ORDER BY code=? DESC, code LIMIT 60",
                              (*args, code_query))
            return {"total": total, "symbols": [{"code": code, "name": name, "from": first, "to": last, "rows": count} for code,name,first,last,count in rows], "warnings": self.warnings(db)}
        code = payload.get("code")
        if not candidate_code(code):
            raise ValueError("請選擇有效標的")
        if action == "groups":
            results = db.execute("SELECT dataset,market,first,last,records FROM browse_groups WHERE code=? ORDER BY dataset,market", (code,))
            groups = [{"dataset": d, "market": m, "from": first, "to": last, "rows": count, **self.source_info(d,m)}
                      for d,m,first,last,count in results]
            return {"groups": groups, "warnings": self.warnings(db)}
        return self.rows(db, payload, code, export=action == "export")

    def daily_price_gaps(self, db, dataset, market, code, lower, upper):
        if dataset not in {"daily_ohlc", "tpex_ohlc", "twse_close_history", "twse_market_day", "tpex_market_day", "tpex_legacy_market_day"}:
            return []
        limits = db.execute("SELECT first,last FROM browse_groups WHERE code=? AND dataset=? AND market=?",
                            (code, dataset, market)).fetchone()
        if not limits:
            return []
        # Only report internal gaps evidenced by an official trading session.
        start, end = max(lower, as_date(limits[0])), min(upper, as_date(limits[1]))
        if start > end:
            return []
        observed = {row[0] for row in db.execute("""SELECT DISTINCT l.day FROM locations l JOIN units u USING(key)
                    WHERE l.code=? AND u.dataset=? AND u.market=? AND l.day BETWEEN ? AND ?""",
                    (code, dataset, market, str(start), str(end)))}
        if market == "TWSE":
            sessions = {as_date(day) for (day,) in db.execute("SELECT DISTINCT day FROM browse_sessions WHERE day BETWEEN ? AND ?",
                                                            (str(start), str(end)))}
        else:
            sessions = {as_date(anchor) for (anchor,) in db.execute("""SELECT anchor FROM units WHERE market=? AND dataset IN
                        ('tpex_market_day','tpex_legacy_market_day') AND warning IS NULL AND anchor BETWEEN ? AND ?""",
                        (market, str(start), str(end)))}
        return [{"dataset": dataset, "market": market, "unit": str(day), "reason": "官方交易日曆或市場日報確認開市；本機這個來源缺少該標的資料列"}
                for day in sorted(sessions) if start <= day <= end and str(day) not in observed][:40]

    def rows(self, db, payload, code, *, export):
        dataset, market = payload.get("dataset"), payload.get("market")
        if not isinstance(dataset, str) or market not in {"TWSE", "TPEx"}:
            raise ValueError("請選擇資料類別與來源")
        for key in ("start", "end"):
            if export or key in payload:
                value = payload.get(key)
                if not isinstance(value, str) or not value.strip():
                    raise ValueError("請填寫起始與結束日期")
        lower, upper = self.client.bounds(payload.get("start"), payload.get("end"))
        window = code,dataset,market,str(lower),str(upper)
        where = "l.code=? AND u.dataset=? AND u.market=? AND l.day BETWEEN ? AND ?"
        group = db.execute("SELECT first,last,records FROM browse_groups WHERE code=? AND dataset=? AND market=?", window[:3]).fetchone()
        if group is None or group[1] < window[3] or group[0] > window[4]:
            total = 0
        elif window[3] <= group[0] and group[1] <= window[4]:
            total = group[2]
        else:
            total = db.execute(f"SELECT COUNT(*) FROM locations l JOIN units u USING(key) WHERE {where}", window).fetchone()[0]
        fields = {r[0] for r in db.execute('''SELECT DISTINCT f.label FROM fields f JOIN units u USING(key)
                                              WHERE f.code=? AND u.dataset=? AND u.market=?''', window[:3])}
        for (labels,) in db.execute('''SELECT labels FROM field_sets WHERE id IN (
                SELECT f.field_set FROM unit_fields f JOIN units u USING(key)
                WHERE f.code=? AND u.dataset=? AND u.market=?)''', window[:3]):
            fields.update(json.loads(labels))
        wanted = payload.get("fields")
        if wanted is not None and (not isinstance(wanted,list) or len(wanted)>100 or any(not isinstance(x,str) or x not in fields for x in wanted)):
            raise ValueError("請選擇此資料集實際提供的欄位")
        candidates = self.units[dataset]
        sorted_fields = sorted(fields-set(BASIC)-set(TRACK), key=lambda name: (name not in BY_NAME, name not in candidates, name))
        defaults = [f for f in ("開盤價", "最高價", "最低價", "收盤價", "成交股數", "成交金額") if f in fields]
        view_fields = list(dict.fromkeys([*BASIC, *(wanted if wanted is not None else (defaults or sorted_fields[:6])), *TRACK]))
        page = payload.get("page", 1)
        if type(page) is not int or not 1 <= page <= 1_000_000:
            raise ValueError("頁碼不合法")
        stmt = f"SELECT u.product,l.batch,l.offset,u.unit,u.stamp FROM locations l JOIN units u USING(key) WHERE {where} ORDER BY l.day,u.unit,l.key,l.batch,l.offset"
        gaps = self.warnings(db, dataset, market)
        scope = self.client.source(dataset, market)["unit"]
        compare = 7 if scope.endswith("_month") else 4 if scope.endswith("_year") else 10
        if len(gaps) < 40:
            gaps.extend({"unit": unit, "reason": reason or status} for unit, reason, status in db.execute(
                """SELECT unit,reason,status FROM browse_gaps WHERE dataset=? AND market=? AND anchor BETWEEN ? AND ?
                   AND code IN ('',?) ORDER BY anchor,unit LIMIT ?""",
                (dataset, market, str(lower)[:compare], str(upper)[:compare].ljust(10, "9"), code, 40-len(gaps))))
        if len(gaps) < 40:
            gaps.extend(self.daily_price_gaps(db, dataset, market, code, lower, upper)[:40-len(gaps)])
        if not export:
            result = list(self.read_rows(db.execute(stmt+" LIMIT 50 OFFSET ?", (*window,(page-1)*50)), view_fields, dataset))
            return {"total":total,"page":page,"columns":view_fields,"rows":result,
                    "fields":[{"name": label,"unit":next(iter(candidates[label])) if len(candidates[label])==1 else ""} for label in sorted_fields],
                    "warnings":gaps, **self.source_info(dataset,market)}
        if not total:
            return {"status":"no_data","rows":0,"output":None}
        return self.export(db.execute(stmt,window), view_fields, dataset, market, code, lower, upper, gaps)

    def read_rows(self, locations, labels, dataset, *, preview=True):
        saved = {}
        with ExitStack() as scope:
            for product, batch, offset, unit, stamp in locations:
                if product not in saved:
                    if len(saved) >= 8:
                        scope.close()
                        saved.clear()
                    path = self.resolved(product)
                    try:
                        handle = scope.enter_context(pa.memory_map(str(path), "r"))
                        unchanged = self.stamp(path) == ":".join(stamp.split(":", 3)[:3])
                    except OSError:
                        unchanged = False
                    if not unchanged:
                        self.wake.set()
                        raise ValueError("索引中的成品已變更，請等背景更新後再查詢")
                    reader = ipc.open_file(handle)
                    keep = set(labels) | {"原始欄位"}
                    select = [i for i, field in enumerate(reader.schema) if field.name in keep and not (pa.types.is_binary(field.type) or pa.types.is_large_binary(field.type))]
                    saved[product] = [ipc.open_file(handle, options=ipc.IpcReadOptions(included_fields=select)), -1, None]
                state = saved[product]
                if state[1] != batch:
                    state[1:] = [batch, state[0].get_batch(batch)]
                row = state[2].slice(offset,1).to_pylist()[0]
                raw = json_raw(row, dataset)
                row.update({"來源資料集":dataset,"下載單位":unit})
                out = {label:cell(row,raw,label) for label in labels}
                if preview:
                    out = {k: scalar(v) for k,v in out.items()}
                    out = {k: v[:1200] if isinstance(v,str) and len(v)>1200 else v for k,v in out.items()}
                yield out

    def export(self, locations, labels, dataset, market, code, lower, upper, gaps):
        identity = [dataset, market, code, str(lower), str(upper), sorted(labels)]
        folder = self.client.store.root / "exports" / ("browse-" + digest(json.dumps(identity, ensure_ascii=False).encode())[:20])
        path, report = folder / "data.feather", folder / "data.json"
        rows = list(self.read_rows(locations, labels, dataset, preview=False))
        columns = {}
        for name in labels:
            values = [row[name] for row in rows]
            field_type = SCHEMA.field(name).type if name in SCHEMA.names else pa.string()
            if dataset == "twse_reit_reports" and name == "除息交易日":
                field_type = pa.date32()
            try:
                if pa.types.is_string(field_type):
                    values = [None if value is None else str(scalar(value)) for value in values]
                elif pa.types.is_decimal(field_type) or pa.types.is_integer(field_type):
                    normalized = [number(v) if isinstance(v, str) else v for v in values]
                    if pa.types.is_integer(field_type):
                        if any(v is not None and int(v) != v for v in normalized):
                            raise ValueError("數量包含小數")
                        normalized = [None if v is None else int(v) for v in normalized]
                    values = normalized
                elif pa.types.is_date(field_type):
                    values = [as_date(v) if v is not None else None for v in values]
                columns[name] = pa.array(values, type=field_type)
            except (ValueError, TypeError, OverflowError, pa.ArrowException):
                # 原報表文字與標準欄位同名時，保留原值而非丟掉無法轉型的資料。
                columns[name] = pa.array([None if row[name] is None else str(scalar(row[name])) for row in rows], type=pa.string())
        table = pa.table(columns)
        result = {"status": "partial" if gaps else "complete", "rows": table.num_rows, "output": str(path), "coverage": str(report),
                  "dataset": dataset, "market": market, "code": code, "start": str(lower), "end": str(upper), "fields": labels, "gaps": gaps,
                  "note": "本機官方成品選欄匯出；不宣稱時間範圍連續覆蓋"}
        with self.client.store.lock("exports"):
            recover_export(path, report)
            # Align the manifest with the regular export invalidation mechanism.
            coverage = [{"dataset": dataset, "market": market, "unit":unit} for unit in sorted({row["下載單位"] for row in rows})]
            commit_export(path, report, table, {**result,"coverage":coverage})
        return result
