"""Message representation shared across all Synapse layers."""

from __future__ import annotations

import time
import uuid
from dataclasses import dataclass, field
from typing import Any


@dataclass
class MessageContext:
    """Represents a message traveling through the mediation engine."""

    payload: Any
    content_type: str = "application/json"
    transport: str = "HTTP"
    proxy_name: str = "default"
    headers: dict[str, str] = field(default_factory=dict)
    properties: dict[str, Any] = field(default_factory=dict)
    message_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    timestamp: float = field(default_factory=time.time)
    direction: str = "IN"  # IN | OUT | FAULT
    fault: str | None = None
    status_code: int = 200
    trace: list[str] = field(default_factory=list)

    def add_trace(self, step: str) -> None:
        self.trace.append(step)

    def to_summary(self) -> dict[str, Any]:
        return {
            "message_id": self.message_id,
            "transport": self.transport,
            "proxy_name": self.proxy_name,
            "content_type": self.content_type,
            "direction": self.direction,
            "status_code": self.status_code,
            "fault": self.fault,
            "trace": self.trace,
            "payload": self.payload,
        }
