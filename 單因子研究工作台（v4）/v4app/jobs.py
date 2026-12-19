import threading
from concurrent.futures import ThreadPoolExecutor
from .store import now


class Cancelled(Exception):
    pass


class Jobs:
    def __init__(self, store):
        self.store, self.flags = store, {}
        self.pool = ThreadPoolExecutor(max_workers=5, thread_name_prefix="v4")
        for job in store.listing("jobs", True):
            if job["status"] in {"queued", "running", "cancelling"}:
                store.put("jobs", {**job, "status": "interrupted", "error": "服務重啟；可重試。"}, job["id"])

    def start(self, name, task, scope=None, *, reuse_completed=False):
        with self.store.lock:
            for job in self.store.listing("jobs", omit=('result',)):
                if scope and job.get("scope") == scope:
                    if reuse_completed and job["status"] == "completed":
                        return {**self.store.get("jobs", job['id']), "cache_hit": True}
                    if job["status"] in {"queued", "running", "cancelling"}:
                        return job
            job = self.store.put("jobs", {"name": name, "scope": scope, "status": "queued", "progress": {}})
            stop = threading.Event()
            self.flags[job["id"]] = stop

        def check():
            if stop.is_set():
                raise Cancelled("已取消")

        def progress(stage, done=0, total=0, unit=""):
            check()
            current = self.store.get("jobs", job["id"])
            self.store.put("jobs", {**current, "progress": {"stage": stage, "done": done, "total": total, "unit": unit}}, job["id"])
            self.store.event(job["id"], {"type": "progress", "stage": stage, "done": done, "total": total})

        def run():
            with self.store.lock:
                current = self.store.get("jobs", job["id"])
                if current["status"] == "cancelled":
                    return
                self.store.put("jobs", {**current, "status": "running"}, job["id"])
            try:
                check()
                result = task(check, progress, job["id"])
                # The task checks immediately before publishing. A cancellation arriving
                # after the commit must not relabel a successfully published artifact.
                status, error = "completed", None
            except Cancelled:
                result, status, error = None, "cancelled", None
            except Exception as e:
                # API clients must sanitize provider failures before they reach this boundary.
                result, status, error = None, "failed", str(e)[:600]
            current = self.store.get("jobs", job["id"])
            self.store.put("jobs", {**current, "status": status, "result": result, "error": error, "finished_at": now()}, job["id"])
            self.store.event(job["id"], {"type": "finished", "status": status, "error": error})
            self.flags.pop(job["id"], None)

        self.pool.submit(run)
        return job

    def cancel(self, identifier):
        with self.store.lock:
            job = self.store.get("jobs", identifier)
            if job["status"] in {"queued", "running", "cancelling"}:
                flag = self.flags.get(identifier)
                if flag:
                    flag.set()
                    if job["status"] == "queued":
                        self.store.put("jobs", {**job, "status": "cancelled", "finished_at": now()}, identifier)
                        self.store.event(identifier, {"type": "finished", "status": "cancelled", "error": None})
                        self.flags.pop(identifier, None)
                    else:
                        self.store.put("jobs", {**job, "status": "cancelling"}, identifier)
        return self.store.get("jobs", identifier)
