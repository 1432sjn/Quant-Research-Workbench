import hashlib
import json
import os
import sqlite3
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from uuid import uuid4

import pyarrow.feather as feather
from filelock import FileLock


def digest(payload):
    return hashlib.sha256(payload).hexdigest()


def atomic(path, write):
    path.parent.mkdir(parents=True, exist_ok=True)
    staged = path.with_name(f".{path.name}.{uuid4().hex}.tmp")
    try:
        write(staged)
        with staged.open("rb+") as handle:
            os.fsync(handle.fileno())
        staged.replace(path)
    finally:
        staged.unlink(missing_ok=True)


def write_table(path, table):
    def write(staged):
        feather.write_feather(table, staged, compression="zstd", version=2)
        if not feather.read_table(staged).equals(table, check_metadata=True):
            raise ValueError("Feather 讀回不一致")
    atomic(path, write)


def write_json(path, value):
    atomic(path, lambda staged: staged.write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding="utf-8"))


def recover_export(output, manifest):
    staged = output.with_name(output.name + ".pending")
    journal = manifest.with_name(manifest.name + ".pending")
    if not journal.exists():
        return
    sha = json.loads(journal.read_text(encoding="utf-8"))["product_sha"]
    if sha is None:
        output.unlink(missing_ok=True)
        staged.unlink(missing_ok=True)
    elif staged.exists() and digest(staged.read_bytes()) == sha:
        staged.replace(output)
    elif not output.exists() or digest(output.read_bytes()) != sha:
        raise ValueError(f"匯出尚未完成且暫存校驗失敗：{output}")
    journal.replace(manifest)


def commit_export(output, manifest, table, metadata):
    staged = output.with_name(output.name + ".pending")
    journal = manifest.with_name(manifest.name + ".pending")
    recover_export(output, manifest)
    if table is not None:
        write_table(staged, table)
    write_json(journal, {**metadata, "product_sha": digest(staged.read_bytes()) if table is not None else None})
    recover_export(output, manifest)


class Store:
    def __init__(self, root):
        self.root = Path(root).expanduser().resolve()
        self.meta = self.root / "metadata"
        self.database = self.meta / "coverage.sqlite3"

    @contextmanager
    def connection(self, write=False):
        if not write and not self.database.exists():
            yield None
            return
        self.meta.mkdir(parents=True, exist_ok=True)
        db = sqlite3.connect(self.database, timeout=30)
        db.row_factory = sqlite3.Row
        try:
            with db:
                if write:
                    db.execute("""CREATE TABLE IF NOT EXISTS units (
                      dataset TEXT NOT NULL, market TEXT NOT NULL, unit TEXT NOT NULL,
                      anchor TEXT NOT NULL, code TEXT NOT NULL, observed TEXT NOT NULL,
                      status TEXT NOT NULL, reason TEXT, url TEXT, raw TEXT, sha TEXT,
                      product TEXT, product_sha TEXT, rows INTEGER NOT NULL,
                      PRIMARY KEY(dataset, market, unit))""")
                    db.execute("""CREATE TABLE IF NOT EXISTS revisions (
                      dataset TEXT NOT NULL, market TEXT NOT NULL, unit TEXT NOT NULL,
                      sha TEXT NOT NULL, entry TEXT NOT NULL,
                      PRIMARY KEY(dataset, market, unit, sha))""")
                    db.execute("""CREATE TABLE IF NOT EXISTS observations (
                      dataset TEXT NOT NULL, market TEXT NOT NULL, unit TEXT NOT NULL,
                      observed TEXT NOT NULL, sha TEXT NOT NULL, entry TEXT NOT NULL,
                      PRIMARY KEY(dataset, market, unit, observed, sha))""")
                yield db
        finally:
            db.close()

    def lock(self, key):
        folder = self.meta / "locks"
        folder.mkdir(parents=True, exist_ok=True)
        return FileLock(folder / f"{digest(key.encode())}.lock", timeout=120)

    def read(self, dataset, market=None, unit=None):
        conditions = {key: value for key, value in locals().items() if key in {"dataset", "market", "unit"} and value is not None}
        clause = " AND ".join(f"{key}=?" for key in conditions)
        with self.connection() as db:
            if db is None:
                return []
            return [dict(row) for row in db.execute(f"SELECT * FROM units WHERE {clause} ORDER BY anchor, unit", tuple(conditions.values()))]

    def save(self, row):
        with self.connection(write=True) as db:
            successful = row["sha"] and row["status"] in {"complete", "official_no_data"}
            if successful:
                prior = db.execute("SELECT sha, status FROM units WHERE dataset=:dataset AND market=:market AND unit=:unit", row).fetchone()
                key = row["dataset"], row["market"], row["unit"]
                entry = json.dumps(row, ensure_ascii=False)
                # Hashes identify content, whereas observation events also preserve A → B → A.
                db.execute("INSERT OR IGNORE INTO revisions VALUES (?,?,?,?,?)", (*key, row["sha"], entry))
                if prior is None or tuple(prior) != (row["sha"], row["status"]):
                    db.execute("INSERT OR IGNORE INTO observations VALUES (?,?,?,?,?,?)", (*key, row["observed"], row["sha"], entry))
            db.execute("INSERT OR REPLACE INTO units VALUES (:dataset,:market,:unit,:anchor,:code,:observed,:status,:reason,:url,:raw,:sha,:product,:product_sha,:rows)", row)

    def revisions(self, dataset, market=None):
        with self.connection() as db:
            if db is None or not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='revisions'").fetchone():
                return []
            where = "dataset=?" if market is None else "dataset=? AND market=?"
            args = (dataset,) if market is None else (dataset, market)
            query = f"SELECT entry FROM revisions WHERE {where}"
            if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='observations'").fetchone():
                query += f" UNION ALL SELECT entry FROM observations WHERE {where}"
                args += args
            rows = {}
            for entry in db.execute(query, args):
                row = json.loads(entry[0])
                rows[row["market"], row["unit"], row["observed"], row["sha"]] = row
            return sorted(rows.values(), key=lambda row: (row["market"], row["unit"], datetime.fromisoformat(row["observed"])))

    def original(self, unit, sha):
        with self.connection() as db:
            row = db.execute("SELECT entry FROM revisions WHERE dataset=? AND market=? AND unit=? AND sha=?",
                             (unit.dataset, unit.market, unit.key, sha)).fetchone()
            return json.loads(row[0]) if row else None

    def invalidate(self, row):
        with self.connection(write=True) as db:
            db.execute("DELETE FROM units WHERE dataset=:dataset AND market=:market AND unit=:unit", row)
            db.execute("DELETE FROM revisions WHERE dataset=:dataset AND market=:market AND unit=:unit", row)
            db.execute("DELETE FROM observations WHERE dataset=:dataset AND market=:market AND unit=:unit", row)

    def checked(self, path, expected):
        if not path or not expected:
            return None
        resolved = (self.root / path).resolve()
        if not resolved.is_relative_to(self.root):
            raise ValueError("索引路徑超出資料目錄")
        if resolved.is_file() and digest(resolved.read_bytes()) == expected:
            return resolved
        return None
