import os
import sys
from collections import Counter
from math import ceil
from time import monotonic
from unicodedata import combining, east_asian_width

import typer

from .catalog import PROVIDERS
from .core import SUCCESS


class Progress:
    def __init__(self):
        self.terminal = sys.stderr.isatty()
        self.stream = os.environ.get("TWDATA_UI_PROGRESS") == "1" and not self.terminal
        self.last_rendered = ""
        self.downloads = 0
        self.label = ""
        self.width = 0
        self.summary = ""
        self.detail = ""

    def stage(self, label):
        self.label = label
        self.update()

    def finish(self):
        if self.width:
            typer.echo(err=True)
        elif self.summary:
            typer.echo(self.summary, err=True)
        self.width = 0
        self.summary = ""
        self.detail = ""

    def update(self):
        self.summary = f"{self.label}｜{self.detail}" if self.detail else self.label
        self.render(self.summary)

    def render(self, line):
        if self.stream and line and line != self.last_rendered:
            typer.echo(line, err=True)
            self.last_rendered = line
        if not self.terminal:
            return
        try:
            limit = max(1, os.get_terminal_size(sys.stderr.fileno()).columns - 1)
        except (AttributeError, OSError):
            limit = 79
        size = 0
        parts = []
        for char in line:
            cells = 0 if combining(char) else 2 if east_asian_width(char) in {"W", "F"} else 1
            if size + cells > limit:
                break
            parts.append(char)
            size += cells
        padding = max(0, min(self.width, limit) - size)
        typer.echo("\r" + "".join(parts) + " " * padding, nl=False, err=True)
        self.width = size

    def start(self, units, label="取得與重建"):
        self.label = label
        self.downloads = 0
        self.done = 0
        self.cached = 0
        self.rebuilt = 0
        self.gaps = 0
        self.closed = 0
        self.total = len(units)
        self.actions = {(item["dataset"], item["market"], item["unit"]): (item["action"], item["provider"]) for item in units}
        self.pending = Counter(item["provider"] for item in units if item["action"] == "download")
        self.rate = dict.fromkeys(self.pending)
        self.started = monotonic()
        self.last = 0
        self.show(force=True)

    def unit(self, row, downloaded):
        if row is not None:
            self.done += 1
            self.downloads += downloaded
            incomplete = row["status"] not in SUCCESS
            self.gaps += incomplete
            action, provider = self.actions[(row["dataset"], row["market"], row.get("progress_unit", row["unit"]))]
            actual = row.get("progress_action", action)
            self.closed += actual == "skip_closed"
            if action == "download":
                self.pending[provider] -= 1
                if downloaded:
                    previous, throughput = self.rate[provider] or (self.started, PROVIDERS[provider]["interval"])
                    now = monotonic()
                    self.rate[provider] = now, max(PROVIDERS[provider]["interval"], throughput * 0.7 + (now - previous) * 0.3)
            if not incomplete and not downloaded:
                self.cached += actual == "read"
                self.rebuilt += actual == "rebuild"
        self.show(force=self.done == self.total)

    def refine(self, dataset, items):
        for item in items:
            key = dataset, item["market"], item["unit"]
            old, provider = self.actions[key]
            new = item["action"]
            self.pending[provider] += (new == "download") - (old == "download")
            self.rate.setdefault(provider, None)
            self.actions[key] = new, provider
        self.show(force=True)

    def show(self, *, force=False):
        now = monotonic()
        if (self.terminal or self.stream) and not force and now - self.last < 0.25:
            return
        self.last = now
        elapsed = now - self.started
        if self.done == self.total:
            eta = "完成"
        elif any(self.pending.values()):
            estimates = []
            for provider, count in self.pending.items():
                if count > 0:
                    last, interval = self.rate[provider] or (self.started, PROVIDERS[provider]["interval"])
                    estimates.append(max(0, count * interval - (now - last)))
            expected = ceil(max(estimates, default=0))
            eta = f"約 {expected} 秒" if expected else "估算中"
        elif self.done:
            eta = f"約 {ceil(elapsed / self.done * (self.total - self.done))} 秒"
        else:
            eta = "估算中"
        line = (f"{self.done}/{self.total} 工作單位｜{eta}"
                f"｜下載 {self.downloads}｜快取 {self.cached}｜缺口 {self.gaps}")
        if self.rebuilt:
            line += f"｜重建 {self.rebuilt}"
        if self.closed:
            line += f"｜休市 {self.closed}"
        self.detail = line
        self.update()
