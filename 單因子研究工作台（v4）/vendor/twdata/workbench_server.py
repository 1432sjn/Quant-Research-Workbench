"""Local-only HTTP interface over the existing twdata CLI and file formats."""
import json
import os
import re
import secrets
import sqlite3
import subprocess
import sys
import threading
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import datetime
from functools import partial
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib.resources import files
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from .acquisition import catalog_status
from .catalog import DATASETS, inventory
from .products import PRODUCTS
from .library import DEFAULT_CACHE_WORKERS, LocalLibrary
from .workbench_cache import METHODS, coverage_view, research_report

DATA_COMMANDS = {"plan", "fetch", "export", "coverage", "validate", "rebuild", "split", "delete"}
LABELS = {"get": "取得並匯出", "options": "查可用欄位", "inventory": "來源盤點", "fields": "查看資料集欄位",
          "plan": "預覽下載", "fetch": "取得官方報表", "export": "匯出資料", "coverage": "涵蓋與版本",
          "validate": "校驗檔案", "rebuild": "離線重建", "split": "研究分割", "delete": "預覽刪除",
          "delete-confirm": "執行刪除", "refresh": "更新證券名冊", "pool-export": "匯出股票池",
          "pool-coverage": "股票池狀態", "import-cache": "匯入官方舊快取", "audit": "研究資料稽核", "tree-check": "官方驗收"}
TEXT = {"code": "code", "symbol": "symbol", "isin": "isin", "fields": "fields", "grain": "grain", "market": "market",
        "start": "start", "end": "end", "product": "product"}
FLAGS = {"dry_run": "dry-run", "apply_universe": "apply-universe", "update": "update", "allow_empty": "allow-empty",
         "refresh_download": "refresh", "revisions": "revisions", "live": "live"}
CACHE_INPUTS = {"get", "fetch", "rebuild", "delete-confirm", "refresh", "import-cache"}
CACHE_VIEWS = {"coverage", "pool-coverage", "inventory"}


def command_args(action, payload):
    if not isinstance(action, str) or action not in LABELS or action == "delete-confirm":
        raise ValueError("不支援的操作")
    dataset = payload.get("dataset")
    if action in DATA_COMMANDS or action in {"fields", "import-cache"}:
        if not isinstance(dataset, str) or not re.fullmatch(r"[\w][\w:/.-]{0,150}", dataset):
            raise ValueError("請選擇有效資料集")
        args = [action, dataset]
    else:
        args = [action]
    if action in {"refresh", "import-cache"}:
        args = ["universe", {"refresh": "refresh-identities"}.get(action, action), *args[1:]]
    if action == "import-cache":
        directory = payload.get("directory")
        if dataset not in {"tpex_legacy_market_day", "tpex_ohlc"} or not isinstance(directory, str) or not Path(directory).is_absolute():
            raise ValueError("請選擇支援的舊快取類型，並輸入絕對路徑")
        args += ["--", directory]
    if action.startswith("pool-"):
        args = [action.split("-")[1], "universe"]
    allowed = {
        "options": ("symbol", "isin", "fields", "product"), "get": ("symbol", "isin", "fields", "grain", "start", "end", "dry_run"),
        "plan": ("start", "end", "code", "market", "fields"), "fetch": ("start", "end", "code", "market", "fields", "refresh_download"),
        "export": ("start", "end", "code", "market", "fields", "grain", "update", "allow_empty"),
        "rebuild": ("start", "end", "code", "market"), "coverage": ("market", "revisions"), "validate": ("market",),
        "split": ("code", "market", "apply_universe"), "delete": ("start", "end", "code", "market"),
        "pool-export": ("start", "end"), "audit": ("start", "end", "code"),
        "tree-check": ("live",),
    }.get(action, ())
    for key in allowed:
        value = payload.get(key)
        if key in TEXT and value not in (None, ""):
            if not isinstance(value, str) or len(value) > 3000 or any(ch in value for ch in "\x00\r\n"):
                raise ValueError("參數格式不符")
            args.append(f"--{TEXT[key]}={value}")
        elif key in FLAGS and value is True:
            args.append(f"--{FLAGS[key]}")
    if action == "get" and not all(payload.get(key) for key in ("symbol", "fields", "grain")):
        raise ValueError("請選擇標的、欄位和粒度")
    if action in {"delete", "pool-export", "audit", "plan", "fetch", "rebuild", "export"} and not all(payload.get(key) for key in ("start", "end")):
        raise ValueError("請指定起日與迄日")
    if action == "tree-check" and payload.get("case"):
        if not isinstance(payload["case"], str) or len(payload["case"]) > 3000:
            raise ValueError("驗證案例格式不符")
        for case in payload["case"].split(","):
            case = case.strip()
            if not re.fullmatch(r"[a-z0-9-]{1,50}", case):
                raise ValueError("驗證案例格式不符")
            args.append(f"--case={case}")
    return args


def fetch_process(args, root, update):
    env = {**os.environ, "PYTHONUTF8": "1", "PYTHONUNBUFFERED": "1", "TWDATA_UI_PROGRESS": "1"}
    proc = subprocess.Popen([sys.executable, "-m", "twdata.cli", "--data-root", str(root), *args], stdin=subprocess.DEVNULL,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8", errors="replace",
                            env=env, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    tail = []

    def read_progress():
        for line in proc.stderr:
            if line.strip():
                tail[:] = [line.strip()]
                update(tail[0])

    reader = threading.Thread(target=read_progress, daemon=True)
    reader.start()
    try:
        output = proc.stdout.read()
        code = proc.wait()
        reader.join()
    finally:
        proc.stdout.close()
        proc.stderr.close()
    try:
        return code, json.loads(output), None
    except ValueError:
        return code, None, tail[-1] if tail else output.strip() or "作業未回傳資料"


def artifacts(value, key=None):
    if isinstance(value, dict):
        for name, item in value.items():
            yield from artifacts(item, name)
    elif isinstance(value, list):
        for item in value:
            yield from artifacts(item, key)
    elif isinstance(value, str) and key in {"output", "outputs", "coverage", "path", "pool_coverage"}:
        yield value


class Workbench:
    def __init__(self, client, runner=fetch_process, *, cache_workers=DEFAULT_CACHE_WORKERS, research_root=None):
        self.client = client
        self.library = LocalLibrary(client, cache_workers=cache_workers, research_root=research_root)
        self.root = client.store.root.resolve()
        self.runner = runner
        self.token = secrets.token_urlsafe(32)
        self.jobs = OrderedDict()
        self.lock = threading.RLock()
        self.workers = ThreadPoolExecutor(max_workers=1, thread_name_prefix="twdata-workbench")
        self.source_summary = [{key: row.get(key) for key in ("id", "title", "status", "get")} for row in catalog_status()]
        catalog = {row["id"]: row for row in inventory()}
        self.datasets = [{"id": name, "title": catalog.get(entry.get("catalog_id"), {}).get("title", name)}
                         for name, entry in DATASETS.items()] + [{"id": "ohlc", "title": "日開高低收（依歷史路由）"}] + [
                             {"id": row["id"], "title": row["title"]} for row in catalog.values() if row["status"] == "configured"]

    def symbols(self, payload):
        if payload.get("symbol"):
            return self.client.options(payload["symbol"], isin=payload.get("isin") or None, include_other=False)
        with self.library.database() as db:
            return {"symbols": self.library.saved(db, "identities") or [], "cache": self.library.status(db)}

    def research(self, payload):
        if "run_id" in payload:
            return research_report(self.library, payload["run_id"])
        with self.library.database() as db:
            recent = self.library.saved(db, "research") or {}
            return {"methods": METHODS, "runs": [entry["summary"] for entry in recent.values()],
                    "cache": self.library.status(db)}

    def close(self):
        self.workers.shutdown(cancel_futures=True)
        self.library.close()

    def submit(self, action, payload):
        with self.lock:
            if action == "delete-confirm":
                preview = self.jobs.get(payload.get("preview"))
                if not preview or preview["action"] != "delete" or preview["state"] != "finished" or not isinstance(preview["result"], dict):
                    raise ValueError("請先預覽刪除清單")
                plan = preview["result"].get("plan_id")
                if not plan or payload.get("plan_id") != plan:
                    raise ValueError("請確認預覽的 plan_id")
                args = [*preview["args"], "--execute", f"--plan-id={plan}"]
            else:
                args = command_args(action, payload)
            from_cache = action in CACHE_VIEWS
            if not from_cache and sum(j["state"] in {"queued", "running"} for j in self.jobs.values()) >= 12:
                raise ValueError("佇列已滿，請等待工作完成")
            if len(self.jobs) >= 45:
                old = next((key for key, job in self.jobs.items() if job["state"] in {"finished", "error"}), None)
                if old:
                    del self.jobs[old]
            key = secrets.token_urlsafe(12)
            label = "取數計畫" if action == "get" and payload.get("dry_run") is True else LABELS[action]
            self.jobs[key] = {"id": key, "action": action, "label": label, "args": args, "state": "queued",
                              "created": datetime.now().isoformat(timespec="seconds"), "progress": "等候中", "result": None}
            if not from_cache:
                self.workers.submit(self.run, key)
        if from_cache:
            self.run(key)
        return key

    def run(self, key):
        with self.lock:
            row = self.jobs[key]
            row.update(state="running", progress="處理中")
        def update(line):
            with self.lock:
                row["progress"] = line
        try:
            if row["action"] == "inventory":
                exit_code, result, message = 0, {"sources": self.source_summary}, None
            elif row["action"] in {"coverage", "pool-coverage"}:
                with self.library.database() as db:
                    exit_code, result, message = 0, coverage_view(self.library, db, row["args"]), None
            else:
                exit_code, result, message = self.runner(row["args"], self.root, update)
        except (OSError, ValueError, sqlite3.Error) as error:
            exit_code, result, message = 2, None, str(error)
        if row["action"] in CACHE_INPUTS and "--dry-run" not in row["args"]:
            self.library.wake.set()
        with self.lock:
            row.update(state="finished" if result is not None else "error", exit_code=exit_code, result=result, error=message)
            if row["progress"] == "處理中":
                row["progress"] = "已回傳結果" if result is not None else "未取得結果"
            row["artifacts"] = [str(path) for value in dict.fromkeys(artifacts(result)) if (path := self.allowed_artifact(value))]

    def allowed_artifact(self, value):
        try:
            path = Path(value).resolve()
            if (any(path.is_relative_to(root) for root in (self.root / "exports", self.root / "metadata",
                                                            self.library.research_root / "processed/research-v53"))
                    and path.is_file() and path.suffix in {".feather", ".json"}):
                return path
        except (OSError, ValueError, RuntimeError):
            pass
        return None

    def inspect(self, key, index):
        with self.lock:
            saved = self.jobs.get(key, {}).get("artifacts", [])
            if type(index) is not int or not 0 <= index < len(saved):
                raise ValueError("未找到此任務的匯出檔")
            path = self.allowed_artifact(saved[index])
        if not path:
            raise ValueError("匯出檔不存在")
        if path.suffix == ".json":
            if path.stat().st_size > 4_000_000:
                return {"kind": "file", "message": "報告較大，請使用路徑開啟原檔"}
            return {"kind": "report", "data": json.loads(path.read_text(encoding="utf-8"))}
        # Read the first record batches only; do not deserialize binary attachments.
        import pyarrow as pa
        import pyarrow.ipc as ipc
        with pa.memory_map(str(path), "r") as handle:
            reader = ipc.open_file(handle)
            schema = reader.schema
            selected = [i for i, f in enumerate(schema) if not (pa.types.is_binary(f.type) or pa.types.is_large_binary(f.type))]
            if selected and len(selected) != len(schema):
                reader = ipc.open_file(handle, options=ipc.IpcReadOptions(included_fields=selected))
            sample = []
            for i in range(reader.num_record_batches if selected else 0):
                sample.extend(reader.get_batch(i).slice(0, 40 - len(sample)).to_pylist())
                if len(sample) >= 40:
                    break
        total = None
        for candidate in (path.with_suffix(".json"), path.with_name("coverage.json")):
            report = self.allowed_artifact(candidate)
            if report and report.stat().st_size < 4_000_000:
                total = json.loads(report.read_text(encoding="utf-8")).get("rows")
                if total is not None:
                    break
        def display(value):
            if isinstance(value, bytes):
                return f"二進位附件 · {len(value)} bytes"
            return value if value is None or isinstance(value, bool) else str(value)[:700]
        return {"kind": "table", "total": total, "schema": {f.name: str(f.type) for f in schema},
                "rows": [{name: display(value) for name, value in row.items()} for row in sample]}


def workbench_handler(app, *, transform=None, pool_dispatch=None):
    static = files("twdata").joinpath("workbench")
    bound = getattr(pool_dispatch, "args", ())
    demo = bool(bound and getattr(bound[0], "demo_fixture", None))
    page_name = ("pool.html" if demo else "management.html") if pool_dispatch is not None else "index.html"
    script_name = ("pool.js" if demo else "management.js") if pool_dispatch is not None else "app.js"
    styles = static.joinpath("style.css").read_bytes()
    if pool_dispatch is not None:
        styles += b"\n" + static.joinpath("pool.css").read_bytes()
    assets = {
        "/": (static.joinpath(page_name).read_bytes().replace(b"__SESSION_TOKEN__", app.token.encode()), "text/html"),
        "/app.js": (static.joinpath(script_name).read_bytes(), "text/javascript"),
        "/style.css": (styles, "text/css"),
    }

    if transform:
        assets = {path: (transform(path, body), kind) for path, (body, kind) in assets.items()}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def send_body(self, data, kind, status=200):
            self.send_response(status)
            self.send_header("Content-Type", kind)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Content-Security-Policy", "default-src 'none'; style-src 'self'; script-src 'self'; connect-src 'self'; img-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'")
            self.end_headers()
            self.wfile.write(data)

        def reply(self, data, status=200):
            self.send_body(json.dumps(data, ensure_ascii=False, default=str).encode(), "application/json; charset=utf-8", status)

        def host_ok(self):
            return self.headers.get("Host") in {f"127.0.0.1:{self.server.server_port}", f"localhost:{self.server.server_port}"}

        def pools(self, target, payload=None):
            from .research_api import ApiError, send_zip

            origin = self.headers.get("Origin")
            if (not self.host_ok() or (origin and origin != f"http://{self.headers.get('Host')}")
                    or not secrets.compare_digest(self.headers.get("X-Twdata-Token", ""), app.token)):
                return self.reply({"error": "本機工作台驗證失敗"}, 403)
            try:
                if pool_dispatch is not None:
                    result = pool_dispatch(self.command, target.path, payload, self.headers.get("Idempotency-Key"),
                                           query=parse_qs(target.query))
                    if result is not None:
                        status, document = result
                        return send_zip(self, document) if isinstance(document, Path) else self.reply(document, status)
                return self.reply({"error": "找不到功能"}, 404)
            except ApiError as error:
                return self.reply({"error": error.document}, error.status)
            except (ValueError, TypeError, UnicodeError):
                return self.reply({"error": "股票池請求格式不符，請核對設定。"}, 400)
            except (OSError, sqlite3.Error):
                return self.reply({"error": "數據管理暫時無法存取本機資料。"}, 503)

        def do_GET(self):
            target = urlsplit(self.path)
            path = target.path
            if not self.host_ok():
                return self.reply({"error": "僅限本機存取"}, 403)
            if pool_dispatch is not None and path.startswith("/api/v1/"):
                return self.pools(target)
            if path not in assets:
                return self.reply({"error": "找不到頁面"}, 404)
            content, kind = assets[path]
            self.send_body(content, kind + "; charset=utf-8")

        def do_POST(self):
            origin = self.headers.get("Origin")
            if not self.host_ok() or (origin and origin != f"http://{self.headers.get('Host')}") or not secrets.compare_digest(self.headers.get("X-Twdata-Token", ""), app.token):
                return self.reply({"error": "本機工作台驗證失敗"}, 403)
            try:
                size = int(self.headers.get("Content-Length", 0))
                if not 1 <= size <= 20000:
                    raise ValueError("請求大小不符")
                body = json.loads(self.rfile.read(size))
                if not isinstance(body, dict):
                    raise ValueError("請求格式不符")
                target = urlsplit(self.path)
                if pool_dispatch is not None and target.path.startswith("/api/v1/"):
                    return self.pools(target, body)
                if self.path == "/api/info":
                    return self.reply({"root": str(app.root), "today": app.client.clock(), "products": PRODUCTS, "datasets": app.datasets})
                if self.path == "/api/jobs":
                    with app.lock:
                        if body.get("id"):
                            job = app.jobs.get(body["id"])
                            return self.reply(dict(job) if job else {"error": "找不到任務"}, 200 if job else 404)
                        return self.reply([{k: v for k, v in job.items() if k not in {"result", "artifacts"}} for job in reversed(app.jobs.values())])
                if self.path == "/api/run":
                    return self.reply({"id": app.submit(body.get("action"), body)}, 202)
                if self.path == "/api/symbols":
                    return self.reply(app.symbols(body))
                if self.path == "/api/library":
                    return self.reply(app.library.browse_async(body))
                if self.path == "/api/research":
                    return self.reply(app.research(body))
                if self.path == "/api/inspect":
                    return self.reply(app.inspect(body.get("id"), body.get("index")))
                return self.reply({"error": "找不到功能"}, 404)
            except (ValueError, OSError, TypeError, KeyError, UnicodeError, sqlite3.Error) as error:
                return self.reply({"error": str(error)}, 400)

    return Handler


def make_server(client, port, runner=fetch_process, *, refresh_interval=30, cache_workers=DEFAULT_CACHE_WORKERS):
    app = Workbench(client, runner, cache_workers=cache_workers)
    try:
        server = ThreadingHTTPServer(("127.0.0.1", port), workbench_handler(app))
        app.library.start(refresh_interval)
    except BaseException:
        app.close()
        raise
    return server, app


def serve(client, port, open_browser, *, cache_workers=DEFAULT_CACHE_WORKERS):
    server, app = make_server(client, port, cache_workers=cache_workers)
    address = f"http://127.0.0.1:{server.server_port}/"
    print(f"台股資料工作台：{address}\n資料目錄：{app.root}\n按 Ctrl+C 關閉；已開始的工作會安全結束。", flush=True)
    if open_browser:
        import webbrowser
        webbrowser.open(address)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        app.close()


def serve_pools(client, port, open_browser, *, state_root=None, allow_fetch=False):
    from filelock import Timeout

    from .research_api import DatasetExchange, DatasetJobs, pool_workbench_request

    state = (state_root or client.store.root / ".stock-pool-workbench").expanduser().resolve()
    with ExitStack() as stack:
        research = client.research(output_root=state / "research")
        exchange = DatasetExchange(research, state / "exchange", allow_fetch=allow_fetch)
        try:
            jobs = DatasetJobs(exchange)
        except Timeout as exc:
            raise ValueError("此資料工作目錄已有服務在使用。請到原工作台的「數據管理」查看，或另設 --state-root。") from exc
        stack.callback(jobs.close)
        app = Workbench(client, research_root=research.output.root)
        stack.callback(app.close)
        handler = workbench_handler(app, pool_dispatch=partial(pool_workbench_request, exchange, jobs))
        server = stack.enter_context(ThreadingHTTPServer(("127.0.0.1", port), handler))
        address = f"http://127.0.0.1:{server.server_port}/"
        print(f"台股資料工作台：{address}\n工作目錄：{state}\n按 Ctrl+C 關閉。", flush=True)
        if open_browser:
            import webbrowser
            webbrowser.open(address)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
