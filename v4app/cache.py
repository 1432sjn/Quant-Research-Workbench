"""Bounded LRU for small immutable query results, with concurrent miss sharing."""
from collections import OrderedDict
from concurrent.futures import Future
import json
import threading


class QueryCache:
    def __init__(self, max_entries=96, max_bytes=32*1024*1024):
        self.max_entries, self.max_bytes = max_entries, max_bytes
        self.entries, self.inflight = OrderedDict(), {}
        self.bytes = 0
        self.lock = threading.RLock()
        self.hits = self.misses = 0

    def get(self, key, factory):
        with self.lock:
            if key in self.entries:
                self.hits += 1
                value, _ = self.entries[key]
                self.entries.move_to_end(key)
                return value
            pending = self.inflight.get(key)
            owner = pending is None
            if owner:
                pending = self.inflight[key] = Future()
                self.misses += 1
        if not owner:
            return pending.result()
        try:
            value = factory()
            size = len(json.dumps(value, ensure_ascii=False, default=str).encode('utf-8'))
            with self.lock:
                if size <= self.max_bytes:
                    self.entries[key] = (value, size)
                    self.bytes += size
                    while len(self.entries)>self.max_entries or self.bytes>self.max_bytes:
                        _, (_, weight) = self.entries.popitem(last=False)
                        self.bytes -= weight
                self.inflight.pop(key, None)
                pending.set_result(value)
            return value
        except BaseException as error:
            with self.lock:
                self.inflight.pop(key, None)
                pending.set_exception(error)
            raise

    def stats(self):
        with self.lock:
            return {'entries': len(self.entries), 'bytes': self.bytes,
                    'max_entries': self.max_entries, 'max_bytes': self.max_bytes,
                    'hits': self.hits, 'misses': self.misses, 'inflight': len(self.inflight)}
