"""Small SQLite catalog plus immutable content-addressed snapshot manifests."""
from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sqlite3
import threading
import uuid


def now():
    return datetime.now(timezone.utc).isoformat()


def canonical(obj):
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, allow_nan=False, separators=(",", ":"))


def digest(obj):
    return hashlib.sha256(canonical(obj).encode()).hexdigest()


def file_sha(path):
    h = hashlib.sha256()
    with Path(path).open("rb") as f:
        for block in iter(lambda: f.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def write_json(path, obj):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    stage = path.with_name(path.name + "." + uuid.uuid4().hex + ".tmp")
    stage.write_text(canonical(obj), encoding="utf-8")
    stage.replace(path)


class Store:
    def __init__(self, root):
        self.root = Path(root).resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        self.db = self.root / "catalog.sqlite3"
        self.lock = threading.RLock()
        with self.connection() as con:
            con.execute("CREATE TABLE IF NOT EXISTS objects(kind TEXT,id TEXT,name TEXT,created TEXT,archived INTEGER DEFAULT 0,body TEXT,PRIMARY KEY(kind,id))")
            con.execute("CREATE TABLE IF NOT EXISTS events(seq INTEGER PRIMARY KEY AUTOINCREMENT,owner TEXT,at TEXT,body TEXT)")
            con.execute("CREATE TABLE IF NOT EXISTS catalog_revisions(kind TEXT PRIMARY KEY, revision INTEGER NOT NULL)")
            con.execute("INSERT OR IGNORE INTO catalog_revisions SELECT DISTINCT kind,1 FROM objects")
            # Persisted, transactional counters also detect writes from other processes.
            for action, row, condition in (("INSERT", "NEW", ""), ("DELETE", "OLD", ""),
                    ("UPDATE", "NEW", "WHEN OLD.body IS NOT NEW.body OR OLD.archived IS NOT NEW.archived")):
                con.execute(f"""CREATE TRIGGER IF NOT EXISTS catalog_revision_{action.lower()}
                    AFTER {action} ON objects {condition} BEGIN
                    INSERT INTO catalog_revisions(kind,revision) VALUES({row}.kind,1)
                    ON CONFLICT(kind) DO UPDATE SET revision=revision+1;
                    END""")

    @contextmanager
    def connection(self):
        with self.lock:
            con = sqlite3.connect(self.db, timeout=30)
            con.row_factory = sqlite3.Row
            try:
                with con:
                    yield con
            finally:
                con.close()

    def put(self, kind, obj, identifier=None, immutable=False, reactivate=False):
        identifier = identifier or (digest(obj) if immutable else uuid.uuid4().hex)
        body = {**obj, "id": identifier}
        body.setdefault("created_at", now())
        with self.connection() as con:
            old = con.execute("SELECT body FROM objects WHERE kind=? AND id=?", (kind, identifier)).fetchone()
            if old and immutable:
                if reactivate:
                    con.execute("UPDATE objects SET archived=0 WHERE kind=? AND id=?", (kind, identifier))
                return json.loads(old[0])
            con.execute("INSERT INTO objects(kind,id,name,created,body) VALUES(?,?,?,?,?) ON CONFLICT(kind,id) DO UPDATE SET name=excluded.name,body=excluded.body",
                        (kind, identifier, body.get("name", identifier[:12]), body["created_at"], canonical(body)))
        return body

    def get(self, kind, identifier, omit=()):
        expression = 'json_remove(body,'+','.join('?' for _ in omit)+')' if omit else 'body'
        with self.connection() as con:
            row = con.execute("SELECT "+expression+",archived FROM objects WHERE kind=? AND id=?", (*['$.'+key for key in omit],kind,identifier)).fetchone()
        if not row:
            raise KeyError("找不到指定版本：" + kind)
        return {**json.loads(row[0]), "archived": bool(row[1])}

    def listing(self, kind, archived=False, omit=()):
        expression = 'json_remove(body,'+','.join('?' for _ in omit)+')' if omit else 'body'
        with self.connection() as con:
            rows = con.execute("SELECT "+expression+",archived FROM objects WHERE kind=? AND (? OR archived=0) ORDER BY created DESC,rowid DESC", (*['$.'+key for key in omit],kind,int(archived))).fetchall()
        return [{**json.loads(r[0]), "archived": bool(r[1])} for r in rows]

    def archive(self, kind, identifier):
        self.get(kind, identifier)
        with self.connection() as con:
            con.execute("UPDATE objects SET archived=1 WHERE kind=? AND id=?", (kind, identifier))
        return {"id": identifier, "archived": True}

    def updates(self):
        """Read catalog versions and compact job status from the same snapshot."""
        with self.connection() as con:
            con.execute("BEGIN")
            revisions = dict(con.execute("SELECT kind,revision FROM catalog_revisions"))
            rows = con.execute("SELECT json_remove(body,'$.result') FROM objects WHERE kind='jobs' AND archived=0 ORDER BY created DESC,rowid DESC").fetchall()
        return {"revisions": revisions, "jobs": [{**json.loads(r[0]), "archived": False} for r in rows]}

    def sync_study_datasets(self, replaced_dataset=None):
        """Follow field-edit split lineage; retain run snapshots and study identity."""
        changed = 0
        with self.connection() as con:
            if replaced_dataset:
                con.execute("UPDATE objects SET archived=1 WHERE kind='datasets' AND id=?", (replaced_dataset,))
            datasets = {r['id']: json.loads(r['body']) for r in con.execute("SELECT id,body FROM objects WHERE kind='datasets' AND archived=0")}
            splits = {r['id']: json.loads(r['body']) for r in con.execute("SELECT id,body FROM objects WHERE kind='splits'")}
            replacements = {}
            for split in splits.values():
                if split['dataset_id'] not in datasets:
                    continue
                ancestor = splits.get(split.get('parent_split_id'))
                seen = {split['id']}
                while ancestor and ancestor['id'] not in seen:
                    seen.add(ancestor['id'])
                    if ancestor['parts'] == split['parts'] and ancestor['ratios'] == split['ratios']:
                        replacements[ancestor['id']] = split
                    ancestor = splits.get(ancestor.get('parent_split_id'))
            for row in con.execute("SELECT id,body FROM objects WHERE kind='studies' AND archived=0").fetchall():
                study = json.loads(row['body'])
                split = replacements.get(study['split_id'])
                if not split:
                    continue
                study.update(dataset_id=split['dataset_id'], split_id=split['id'])
                study['limitations'] = datasets[split['dataset_id']].get('limitations', study.get('limitations', []))
                con.execute("UPDATE objects SET body=? WHERE kind='studies' AND id=?", (canonical(study), row['id']))
                changed += 1
        return changed

    def archive_runs(self, study_id, identifiers):
        if not isinstance(identifiers,list) or not 1<=len(identifiers)<=100 or any(not isinstance(i,str) for i in identifiers):
            raise ValueError('請選擇 1 至 100 個分析結果。')
        ids=list(dict.fromkeys(identifiers))
        with self.lock, self.connection() as con:
            rows=con.execute('SELECT id,json_extract(body,\'$.study_id\') FROM objects WHERE kind=? AND id IN ('+','.join('?' for _ in ids)+')',('runs',*ids)).fetchall()
            if len(rows)!=len(ids):raise ValueError('分析結果不存在，請重新整理。')
            if any(r[1]!=study_id for r in rows):raise ValueError('只能刪除目前研究的分析結果。')
            con.executemany('UPDATE objects SET archived=1 WHERE kind=? AND id=?',[('runs',i) for i in ids])
        return {'ids':ids,'archived':True}

    def event(self, owner, value):
        with self.connection() as con:
            con.execute("INSERT INTO events(owner,at,body) VALUES(?,?,?)", (owner, now(), canonical(value)))

    def events(self, owner, after=0):
        with self.connection() as con:
            rows = con.execute("SELECT seq,at,body FROM events WHERE owner=? AND seq>? ORDER BY seq LIMIT 1000", (owner, after)).fetchall()
        return [{"seq": r[0], "at": r[1], **json.loads(r[2])} for r in rows]

    def directory(self, kind, identifier):
        import re
        if not re.fullmatch(r"[a-z_]+", kind) or not re.fullmatch(r"[a-f0-9]{32,64}", identifier):
            raise ValueError("不合法的版本路徑")
        path = self.root / kind / identifier
        if not path.resolve().is_relative_to(self.root):
            raise ValueError("路徑超出 v4 狀態目錄")
        return path
