import json
import time
from dataclasses import dataclass
from datetime import timezone
from email.utils import parsedate_to_datetime

import httpx

from .catalog import PROVIDERS
from .storage import atomic


@dataclass(frozen=True)
class RequestPolicy:
    minimum_interval: float
    pause_on_redirect: bool = False


class SourcePaused(httpx.TransportError):
    reason = "source_paused"


class SourceRedirected(SourcePaused):
    reason = "source_redirected"


def retry_delay(header, now):
    if not header:
        return 0
    if header.isdigit():
        return int(header)
    try:
        value = parsedate_to_datetime(header)
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return max(0, value.timestamp() - now)
    except (TypeError, ValueError, OverflowError):
        return 0


def request(http, url, provider, shared, metrics=None, *, request_policy=None):
    provider_policy = PROVIDERS[provider]
    interval = max(provider_policy["interval"], request_policy.minimum_interval if request_policy else 0)
    pause_on_redirect = request_policy is not None and request_policy.pause_on_redirect
    quota = provider_policy.get("quota")
    if quota and quota.get("requests"):
        interval = max(interval, quota["window_seconds"] / quota["requests"])
    path = shared.meta / "limits" / f"{provider}.json"
    while True:
        with shared.lock(f"rate:{provider}"):
            now = time.time()
            state = json.loads(path.read_text()) if path.exists() else {}
            if state.get("paused_until", 0) > now:
                raise SourcePaused(f"{provider} 已暫停，約 {int(state['paused_until'] - now + 1)} 秒後可重試")
            delay = state.get("next", 0) - now
            if delay <= 0:
                state["next"] = now + interval
                atomic(path, lambda staged: staged.write_text(json.dumps(state)))
                if metrics is not None:
                    metrics["http_requests"] += 1
                response = http.get(url, follow_redirects=False) if pause_on_redirect else http.get(url)
                if metrics is not None:
                    metrics["response_bytes"] += len(response.content)
                    metrics["wire_bytes"] += response.num_bytes_downloaded
                if pause_on_redirect and 300 <= response.status_code < 400:
                    now = time.time()
                    state["paused_until"] = max(state["next"], now + 900, now + retry_delay(response.headers.get("Retry-After"), now))
                    state["next"] = state["paused_until"]
                    atomic(path, lambda staged: staged.write_text(json.dumps(state)))
                    raise SourceRedirected(f"{provider} 回傳 HTTP {response.status_code} 轉址；未跟隨，已暫停後續請求")
                excerpt = response.content[:8192].lower()
                blocked = response.status_code == 403 or (excerpt.lstrip().startswith((b"<!doctype html", b"<html"))
                           and any(marker in excerpt for marker in (b"access denied", b"request rejected", b"ip blocked", b"request blocked")))
                if blocked or response.status_code in {429, 503}:
                    errors = state.get("throttles", 0) + 1
                    now = time.time()
                    cooldown = max(max(interval, 1) * 2 ** min(errors, 5), retry_delay(response.headers.get("Retry-After"), now))
                    state.update(throttles=errors, next=max(state["next"], now + cooldown))
                    if blocked or errors >= 3 or cooldown > 120:
                        state["paused_until"] = max(state["next"], now + 900)
                    atomic(path, lambda staged: staged.write_text(json.dumps(state)))
                    if state.get("paused_until", 0) > now:
                        raise SourcePaused(f"{provider} 回傳限流或封鎖，已暫停後續請求")
                elif state.get("throttles"):
                    state.update(throttles=0, paused_until=0)
                    atomic(path, lambda staged: staged.write_text(json.dumps(state)))
                return response
        time.sleep(delay)
