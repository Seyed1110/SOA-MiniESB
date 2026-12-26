"""Quality of Service (QoS) layer: Security, Caching, Throttling, Reliable Messaging."""

from __future__ import annotations

import hashlib
import json
import threading
import time
from collections import defaultdict, deque
from typing import Any, Callable

from message import MessageContext


class SecurityPolicy:
    """Local demonstration of an API key check."""

    def __init__(self, valid_keys: set[str], enforce: bool = True) -> None:
        self.valid_keys = valid_keys
        self.enforce = enforce

    def verify(self, ctx: MessageContext) -> tuple[bool, str]:
        if not self.enforce:
            ctx.add_trace("QoS:Security(bypass)")
            return True, "ok"
        lower_headers = {k.lower(): v for k, v in ctx.headers.items()}
        token = lower_headers.get("x-api-key", "")
        if token in self.valid_keys:
            ctx.add_trace("QoS:Security(ok)")
            return True, "authenticated"
        ctx.add_trace("QoS:Security(denied)")
        return False, "Unauthorized: missing or invalid X-API-Key"


class ResponseCache:
    """In-memory TTL response cache keyed by proxy + payload hash."""

    def __init__(self, ttl_seconds: float = 30.0) -> None:
        self.ttl = ttl_seconds
        self._store: dict[str, tuple[float, Any]] = {}
        self._lock = threading.Lock()
        self.hits = 0
        self.misses = 0

    @staticmethod
    def make_key(ctx: MessageContext) -> str:
        raw = json.dumps(
            {"proxy": ctx.proxy_name, "payload": ctx.payload},
            sort_keys=True,
            default=str,
        )
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()

    def get(self, ctx: MessageContext) -> tuple[str, Any | None]:
        key = self.make_key(ctx)
        with self._lock:
            entry = self._store.get(key)
            if entry and (time.time() - entry[0]) < self.ttl:
                self.hits += 1
                ctx.add_trace("QoS:Cache(HIT)")
                return key, entry[1]
            self.misses += 1
            ctx.add_trace("QoS:Cache(MISS)")
            return key, None

    def put(self, key: str, value: Any) -> None:
        with self._lock:
            self._store[key] = (time.time(), value)


class Throttler:
    """Sliding-window rate limiter per client key."""

    def __init__(self, max_requests: int = 10, window_seconds: float = 10.0) -> None:
        self.max_requests = max_requests
        self.window = window_seconds
        self._buckets: dict[str, deque[float]] = defaultdict(deque)
        self._lock = threading.Lock()

    def allow(self, ctx: MessageContext) -> bool:
        lower = {k.lower(): v for k, v in ctx.headers.items()}
        client = lower.get("x-client-id", lower.get("x-api-key", "anon"))
        now = time.time()
        with self._lock:
            dq = self._buckets[client]
            while dq and (now - dq[0]) > self.window:
                dq.popleft()
            if len(dq) >= self.max_requests:
                ctx.add_trace("QoS:Throttling(BLOCKED)")
                return False
            dq.append(now)
            ctx.add_trace(f"QoS:Throttling(ok {len(dq)}/{self.max_requests})")
            return True


class ReliableMessaging:
    """Deduplication + retry with linear backoff."""

    def __init__(self, max_retries: int = 3, base_delay: float = 0.05) -> None:
        self.max_retries = max_retries
        self.base_delay = base_delay
        self._seen: dict[str, Any] = {}
        self._lock = threading.Lock()

    def execute_with_retry(self, ctx: MessageContext, fn: Callable[[], Any]) -> Any:
        # Idempotency check using X-Idempotency-Key if provided
        lower = {k.lower(): v for k, v in ctx.headers.items()}
        idem_key = lower.get("x-idempotency-key")
        if idem_key:
            with self._lock:
                if idem_key in self._seen:
                    ctx.add_trace("QoS:RM(dedup-hit)")
                    return self._seen[idem_key]

        last_err: Exception | None = None
        for attempt in range(1, self.max_retries + 1):
            try:
                result = fn()
                ctx.add_trace(f"QoS:RM(ok attempt={attempt})")
                if idem_key:
                    with self._lock:
                        self._seen[idem_key] = result
                return result
            except Exception as exc:  # pragma: no cover - retry path
                last_err = exc
                ctx.add_trace(f"QoS:RM(retry attempt={attempt} err={exc})")
                if attempt < self.max_retries:
                    time.sleep(self.base_delay * attempt)

        raise RuntimeError(f"ReliableMessaging exhausted retries: {last_err}")


class QoSManager:
    """Aggregates all four QoS controls from the Synapse diagram."""

    def __init__(
        self,
        valid_keys: set[str] | None = None,
        cache_ttl: float = 30.0,
        rate_limit: int = 20,
        rate_window: float = 10.0,
        max_retries: int = 3,
        enforce_security: bool = True,
    ) -> None:
        self.security = SecurityPolicy(valid_keys if valid_keys is not None else set(), enforce=enforce_security)
        self.cache = ResponseCache(ttl_seconds=cache_ttl)
        self.throttler = Throttler(max_requests=rate_limit, window_seconds=rate_window)
        self.reliable = ReliableMessaging(max_retries=max_retries)
