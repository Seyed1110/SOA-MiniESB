"""Small tools-only MCP implementation. One UTF-8 JSON-RPC message per line."""
import json
import subprocess
import sys
from pathlib import Path

VERSION = "2025-06-18"


def pack(data):
    return (json.dumps(data, ensure_ascii=False) + "\n").encode()


def serve(name, tools):
    initialized = False
    for line in sys.stdin.buffer:
        msg = {}
        try:
            msg = json.loads(line)
            if not isinstance(msg, dict) or msg.get("jsonrpc") != "2.0":
                msg = {}
                raise ValueError("Invalid request")
            method = msg.get("method")
            args = msg.get("params", {})
            if not isinstance(method, str) or not isinstance(args, dict):
                raise ValueError("Invalid request")
            if "id" not in msg:
                if method == "notifications/initialized":
                    initialized = True
                continue
            if method == "initialize":
                result = {"protocolVersion": VERSION, "capabilities": {"tools": {}},
                          "serverInfo": {"name": name, "version": "1.0"}}
            elif method == "ping":
                result = {}
            elif not initialized:
                raise ValueError("Initialize first")
            elif method == "tools/list":
                result = {"tools": [{"name": fn.__name__, "description": fn.__doc__,
                          "inputSchema": schema} for fn, schema in tools.values()]}
            elif method == "tools/call":
                if not isinstance(args.get("name"), str) or args["name"] not in tools:
                    raise ValueError("Unknown tool")
                fn, schema = tools[args["name"]]
                values = args.get("arguments", {})
                if not isinstance(values, dict) or set(values) != set(schema["required"]):
                    raise ValueError("Wrong tool arguments")
                for key, spec in schema["properties"].items():
                    value = values[key]
                    if spec["type"] == "integer":
                        if type(value) is not int or value < 1:
                            raise ValueError("Expected positive integer")
                    elif not isinstance(value, str) or not value:
                        raise ValueError("Expected non-empty string")
                data = fn(**values)
                result = {"content": [{"type": "text", "text": json.dumps(data)}],
                          "isError": False}
            else:
                raise NotImplementedError(method)
            reply = {"result": result}
        except (ValueError, KeyError, NotImplementedError) as error:
            code = -32601 if isinstance(error, NotImplementedError) else -32602
            if isinstance(error, json.JSONDecodeError):
                code = -32700
            elif str(error) == "Invalid request":
                code = -32600
            reply = {"error": {"code": code, "message": str(error)}}
        sys.stdout.buffer.write(pack(dict(reply, jsonrpc="2.0", id=msg.get("id"))))
        sys.stdout.buffer.flush()


def schema(**fields):
    props = {k: ({"type": "integer", "minimum": 1} if t is int
                 else {"type": "string", "minLength": 1}) for k, t in fields.items()}
    return {"type": "object", "properties": props, "required": list(fields),
            "additionalProperties": False}


class Client:
    def __init__(self, path):
        self.seq = 0
        self.proc = subprocess.Popen([sys.executable, "-u", str(Path(__file__).with_name(path))],
                                     stdin=subprocess.PIPE, stdout=subprocess.PIPE)
        try:
            hello = self.request("initialize", {"protocolVersion": VERSION, "capabilities": {},
                                 "clientInfo": {"name": "mini-esb", "version": "1.0"}})
            if hello["protocolVersion"] != VERSION:
                raise RuntimeError("Unexpected MCP version")
            self.send({"method": "notifications/initialized"})
            self.tools = {t["name"] for t in self.request("tools/list", {})["tools"]}
        except Exception:
            self.close()
            raise

    def send(self, data):
        self.proc.stdin.write(pack(dict(data, jsonrpc="2.0")))
        self.proc.stdin.flush()

    def request(self, method, params):
        self.seq += 1
        self.send({"method": method, "params": params, "id": self.seq})
        line = self.proc.stdout.readline()
        if not line:
            raise RuntimeError("MCP server disconnected")
        reply = json.loads(line)
        if reply.get("id") != self.seq or "error" in reply:
            raise RuntimeError(reply.get("error", "Mismatched ID"))
        return reply["result"]

    def call(self, tool, args):
        if tool not in self.tools:
            raise ValueError("Tool not advertised")
        result = self.request("tools/call", {"name": tool, "arguments": args})
        if result.get("isError"):
            raise RuntimeError(result["content"])
        return json.loads(result["content"][0]["text"])

    def close(self):
        self.proc.stdin.close()
        try:
            self.proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait()
        self.proc.stdout.close()
