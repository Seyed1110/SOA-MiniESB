"""Mediation Engine + Registry: Mediators, Sequences, Proxy Services, Event Sources, Endpoints, Tasks."""

from __future__ import annotations

import threading
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, Callable

from builders_formatters import MessageBuilder, MessageFormatter
from message import MessageContext
from qos import QoSManager
from storage import JMXMonitor, MessageDatabase, generate_service_doc


# ---------------------------------------------------------------------------
# Registry
# ---------------------------------------------------------------------------
class Registry:
    """Central metadata registry connected to the Mediation Engine."""

    def __init__(self) -> None:
        self._items: dict[str, Any] = {}

    def put(self, key: str, value: Any) -> None:
        self._items[key] = value

    def get(self, key: str, default: Any = None) -> Any:
        return self._items.get(key, default)

    def keys(self) -> list[str]:
        return sorted(self._items.keys())


# ---------------------------------------------------------------------------
# Mediators
# ---------------------------------------------------------------------------
class Mediator(ABC):
    """Atomic processing step inside a sequence."""

    name: str = "Mediator"

    @abstractmethod
    def mediate(self, ctx: MessageContext) -> bool:
        """Process message context. Return False to halt the sequence."""


class LogMediator(Mediator):
    def __init__(self, label: str = "LOG", sink: list[str] | None = None) -> None:
        self.label = label
        self.sink = sink

    def mediate(self, ctx: MessageContext) -> bool:
        line = f"[{self.label}] id={ctx.message_id[:8]} transport={ctx.transport} proxy={ctx.proxy_name}"
        ctx.add_trace(f"Mediator:Log({self.label})")
        if self.sink is not None:
            self.sink.append(line)
        return True


class EnrichMediator(Mediator):
    def __init__(self, extra_fields: dict[str, Any]) -> None:
        self.extra_fields = extra_fields

    def mediate(self, ctx: MessageContext) -> bool:
        if isinstance(ctx.payload, dict):
            for k, v in self.extra_fields.items():
                ctx.payload.setdefault(k, v)
        ctx.add_trace("Mediator:Enrich")
        return True


class FilterMediator(Mediator):
    def __init__(self, predicate: Callable[[MessageContext], bool], on_fail_msg: str = "Filtered out") -> None:
        self.predicate = predicate
        self.on_fail_msg = on_fail_msg

    def mediate(self, ctx: MessageContext) -> bool:
        if self.predicate(ctx):
            ctx.add_trace("Mediator:Filter(PASS)")
            return True
        ctx.fault = self.on_fail_msg
        ctx.status_code = 400
        ctx.add_trace(f"Mediator:Filter(DROP:{self.on_fail_msg})")
        return False


class TransformMediator(Mediator):
    def __init__(self, transformer: Callable[[Any], Any], label: str = "custom") -> None:
        self.transformer = transformer
        self.label = label

    def mediate(self, ctx: MessageContext) -> bool:
        try:
            ctx.payload = self.transformer(ctx.payload)
        except ValueError as exc:
            ctx.status_code = 400
            ctx.fault = str(exc)
            ctx.add_trace(f"Mediator:Transform({self.label}) rejected")
            return False
        ctx.add_trace(f"Mediator:Transform({self.label})")
        return True


# ---------------------------------------------------------------------------
# Sequences
# ---------------------------------------------------------------------------
class Sequence:
    """Ordered pipeline of mediators."""

    def __init__(self, name: str, mediators: list[Mediator] | None = None) -> None:
        self.name = name
        self.mediators: list[Mediator] = list(mediators or [])

    def execute(self, ctx: MessageContext) -> bool:
        ctx.add_trace(f"Sequence:{self.name}")
        for m in self.mediators:
            if not m.mediate(ctx):
                return False
        return True


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------
class Endpoint:
    """Target backend service invoked after mediation."""

    def __init__(self, name: str, handler: Callable[[MessageContext], Any]) -> None:
        self.name = name
        self.handler = handler

    def send(self, ctx: MessageContext) -> Any:
        ctx.add_trace(f"Endpoint:{self.name}")
        return self.handler(ctx)


# ---------------------------------------------------------------------------
# Proxy Services
# ---------------------------------------------------------------------------
@dataclass
class ProxyService:
    name: str
    sequence_name: str
    endpoint_name: str
    transports: list[str] = field(default_factory=lambda: ["HTTP"])
    out_sequence_name: str | None = None
    require_security: bool = True
    use_cache: bool = True


# ---------------------------------------------------------------------------
# Event Sources
# ---------------------------------------------------------------------------
class EventSource:
    """Lightweight pub/sub topic routed through the Mediation Engine."""

    def __init__(self, name: str) -> None:
        self.name = name
        self.subscribers: list[Callable[[MessageContext], None]] = []

    def subscribe(self, callback: Callable[[MessageContext], None]) -> None:
        self.subscribers.append(callback)

    def publish(self, ctx: MessageContext) -> int:
        ctx.add_trace(f"EventSource:{self.name}({len(self.subscribers)} subs)")
        for cb in self.subscribers:
            cb(ctx)
        return len(self.subscribers)


# ---------------------------------------------------------------------------
# Tasks (Scheduled Jobs)
# ---------------------------------------------------------------------------
class ScheduledTask:
    """Runs a callable periodically inside the Mediation Engine."""

    def __init__(self, name: str, interval_seconds: float, action: Callable[[], None]) -> None:
        self.name = name
        self.interval = interval_seconds
        self.action = action
        self.run_count = 0
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None

    def _loop(self) -> None:
        while not self._stop_event.wait(self.interval):
            self.action()
            self.run_count += 1

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(target=self._loop, name=f"task-{self.name}", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        if self._thread:
            self._thread.join(timeout=2.0)


# ---------------------------------------------------------------------------
# Mediation Engine
# ---------------------------------------------------------------------------
class MediationEngine:
    """Orchestrates Builders/Formatters, QoS, Registry, Sequences, Proxies, DB & JMX."""

    def __init__(
        self,
        qos: QoSManager | None = None,
        db: MessageDatabase | None = None,
        jmx: JMXMonitor | None = None,
    ) -> None:
        self.registry = Registry()
        self.qos = qos or QoSManager()
        self.db = db or MessageDatabase()
        self.jmx = jmx or JMXMonitor()
        self.sequences: dict[str, Sequence] = {}
        self.endpoints: dict[str, Endpoint] = {}
        self.proxies: dict[str, ProxyService] = {}
        self.event_sources: dict[str, EventSource] = {}
        self.tasks: dict[str, ScheduledTask] = {}

    def register_sequence(self, seq: Sequence) -> None:
        self.sequences[seq.name] = seq
        self.registry.put(f"sequence:{seq.name}", seq)

    def register_endpoint(self, ep: Endpoint) -> None:
        self.endpoints[ep.name] = ep
        self.registry.put(f"endpoint:{ep.name}", ep)

    def register_proxy(self, proxy: ProxyService) -> None:
        self.proxies[proxy.name] = proxy
        self.registry.put(f"proxy:{proxy.name}", proxy)

    def register_event_source(self, source: EventSource) -> None:
        self.event_sources[source.name] = source
        self.registry.put(f"event:{source.name}", source)

    def register_task(self, task: ScheduledTask) -> None:
        self.tasks[task.name] = task
        self.registry.put(f"task:{task.name}", task)

    def get_doc(self) -> dict[str, Any]:
        return generate_service_doc(self.proxies, self.endpoints)

    def dispatch(
        self,
        proxy_name: str,
        raw_body: bytes | str,
        content_type: str = "application/json",
        accept_type: str | None = None,
        transport: str = "HTTP",
        headers: dict[str, str] | None = None,
    ) -> tuple[bytes, int, MessageContext]:
        """Full Synapse pipeline: Build -> QoS -> InSequence -> Endpoint(RM) -> OutSequence -> Format -> DB/JMX."""
        hdrs = dict(headers or {})
        out_type = accept_type or content_type

        # 1. Message Builder
        try:
            payload = MessageBuilder.build(raw_body, content_type)
        except Exception as exc:
            ctx = MessageContext(
                payload={"error": f"MessageBuilder failed: {exc}"},
                content_type=content_type,
                transport=transport,
                proxy_name=proxy_name,
                headers=hdrs,
                fault=str(exc),
                status_code=400,
            )
            self._finalize(ctx)
            return MessageFormatter.format(ctx.payload, "application/json"), 400, ctx

        ctx = MessageContext(
            payload=payload,
            content_type=content_type,
            transport=transport,
            proxy_name=proxy_name,
            headers=hdrs,
        )
        ctx.add_trace(f"Transport:{transport}")
        ctx.add_trace(f"Builder:{content_type}")

        proxy = self.proxies.get(proxy_name)
        if not proxy:
            ctx.fault = f"Unknown proxy service: {proxy_name}"
            ctx.status_code = 404
            ctx.payload = {"error": ctx.fault}
            self._finalize(ctx)
            return MessageFormatter.format(ctx.payload, out_type), 404, ctx

        # 2. QoS: Security
        if proxy.require_security:
            ok, reason = self.qos.security.verify(ctx)
            if not ok:
                ctx.fault = reason
                ctx.status_code = 401
                ctx.payload = {"error": reason}
                self._finalize(ctx)
                return MessageFormatter.format(ctx.payload, out_type), 401, ctx

        # 3. QoS: Throttling
        if not self.qos.throttler.allow(ctx):
            ctx.fault = "Rate limit exceeded"
            ctx.status_code = 429
            ctx.payload = {"error": ctx.fault}
            self._finalize(ctx)
            return MessageFormatter.format(ctx.payload, out_type), 429, ctx

        # 4. In Sequence
        in_seq = self.sequences.get(proxy.sequence_name)
        if in_seq and not in_seq.execute(ctx):
            ctx.direction = "FAULT"
            ctx.payload = {"error": ctx.fault or "Rejected by sequence"}
            self._finalize(ctx)
            return MessageFormatter.format(ctx.payload, out_type), ctx.status_code, ctx

        # 5. QoS: Cache lookup
        cache_key: str | None = None
        cached: Any | None = None
        if proxy.use_cache:
            cache_key, cached = self.qos.cache.get(ctx)
        if cached is not None:
            ctx.payload = cached
            ctx.direction = "OUT"
        else:
            # 6. Endpoint call wrapped in QoS Reliable Messaging
            endpoint = self.endpoints.get(proxy.endpoint_name)
            if not endpoint:
                ctx.fault = f"Endpoint not found: {proxy.endpoint_name}"
                ctx.status_code = 502
                ctx.payload = {"error": ctx.fault}
                self._finalize(ctx)
                return MessageFormatter.format(ctx.payload, out_type), 502, ctx
            try:
                response = self.qos.reliable.execute_with_retry(ctx, lambda: endpoint.send(ctx))
                ctx.payload = response
                if proxy.use_cache and cache_key is not None:
                    self.qos.cache.put(cache_key, response)
                ctx.direction = "OUT"
            except Exception as exc:
                ctx.fault = str(exc)
                ctx.status_code = 502
                ctx.direction = "FAULT"
                ctx.payload = {"error": ctx.fault}

        # 7. Out Sequence
        if ctx.direction == "OUT" and proxy.out_sequence_name:
            out_seq = self.sequences.get(proxy.out_sequence_name)
            if out_seq:
                out_seq.execute(ctx)

        # 8. Message Formatter
        ctx.add_trace(f"Formatter:{out_type}")
        formatted = MessageFormatter.format(ctx.payload, out_type)
        self._finalize(ctx)
        return formatted, ctx.status_code, ctx

    def _finalize(self, ctx: MessageContext) -> None:
        self.db.record(ctx)
        self.jmx.record(ctx)

    def stop_all_tasks(self) -> None:
        for task in self.tasks.values():
            task.stop()
