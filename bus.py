"""Bind the MCP clients to the same mediation engine used in demo.py."""
from contextlib import ExitStack
import json
from secrets import token_hex

from engine import (Endpoint, FilterMediator, LogMediator, MediationEngine,
                    ProxyService, Sequence, TransformMediator)
from mcp_stdio import Client
from qos import QoSManager


def transform(payload):
    """Adapt calendar counts to the room schema without mutating the input."""
    def positive_int(value, field):
        if isinstance(value, bool) or not isinstance(value, int) or value < 1:
            raise ValueError(f"{field} must be a positive int")
        return value

    out = dict(payload)
    if "size" in out:
        positive_int(out["size"], "size")
    if "participants" in out:
        participants = positive_int(out.pop("participants"), "participants")
        if "size" in out and participants != out["size"]:
            raise ValueError("conflicting participants and size")
        out["size"] = participants
    return out


class MiniESB:
    routes = {"calendar.free": ("planner", "calendar", "common_slots"),
              "calendar.add": ("planner", "calendar", "add_event"),
              "room.find": ("librarian", "rooms", "available"),
              "room.book": ("librarian", "rooms", "reserve"),
              "room.undo": ("librarian", "rooms", "cancel")}

    def __init__(self):
        self.trace = []
        self.stack = ExitStack()
        self.endpoints = {}
        self.key = token_hex(16)
        # A lost reply must not cause a second reservation.
        self.engine = MediationEngine(qos=QoSManager(valid_keys={self.key}, max_retries=1))
        self.stack.callback(self.engine.db.close)
        self.engine.register_sequence(Sequence("booking", [
            LogMediator("booking"),
            FilterMediator(lambda c: c.headers["X-Client-ID"] == self.routes[c.proxy_name][0],
                           "Action not allowed for this agent"),
            TransformMediator(transform, "participants-to-size")
        ]))

    def __enter__(self):
        try:
            for name in ("calendar", "rooms"):
                client = Client(name + "_server.py")
                self.stack.callback(client.close)
                self.endpoints[name] = client
                self.engine.register_endpoint(Endpoint(name, self.invoke))
            for action, (_, server, tool) in self.routes.items():
                if tool not in self.endpoints[server].tools:
                    raise RuntimeError(f"Missing tool: {tool}")
                self.engine.register_proxy(ProxyService(action, "booking", server,
                                           transports=["stdio"], use_cache=False))
        except Exception:
            self.stack.close()
            raise
        return self

    def __exit__(self, *exc):
        self.stack.close()

    def invoke(self, ctx):
        _, server, tool = self.routes[ctx.proxy_name]
        ctx.properties["arguments"] = ctx.payload.copy()
        return self.endpoints[server].call(tool, ctx.payload)

    def send(self, sender, action, **data):
        try:
            if action not in self.routes:
                raise ValueError("Unknown route")
            raw, status, ctx = self.engine.dispatch(
                action, json.dumps(data).encode(), transport="stdio",
                headers={"X-Client-ID": sender, "X-API-Key": self.key})
            if status == 400 and sender != self.routes[action][0]:
                raise PermissionError(ctx.fault)
            if status != 200:
                raise RuntimeError(ctx.fault)
            result = json.loads(raw)
        except Exception as error:
            self.trace.append({"fault": action, "error": str(error)})
            raise
        self.trace.append({"from": sender, "action": action, "to": self.routes[action][1],
                           "arguments": ctx.properties["arguments"], "reply": result,
                           "mediation": ctx.trace})
        return result

    def message(self, sender, recipient, **body):
        self.trace.append({"from": sender, "to": recipient, **body})
        return body
