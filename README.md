# SOA MiniESB

Two students need a study room for one hour. A planner proposes a time from
their shared calendar. A librarian checks capacity and equipment, then accepts
or rejects the proposal. A rejected time is removed before the next proposal.
If the calendars change after a room is reserved, the librarian releases it.

## Run locally

Use Python 3.10 or newer. There are no third-party dependencies.
From the extracted folder run

```shell
python main.py
python main.py "Earliest room with a projector"
python main.py "آخرین ساعت برای مطالعه در سکوت"
python demo.py
python -m unittest -v
```

The last item in each JSON trace is the result. The default request first
fails at 09:00 because the only room has one seat. It succeeds at 10:00 with
reference A-1000. The other two examples produce B-1400 and A-1400.
Both servers start automatically. Each run begins with fresh in-memory data.

## Architecture

- `bus.py` binds both MCP servers to the mediation engine in `engine.py`.
  The message context goes through routing and permissions, transformation,
  then invocation. The bus records requests, replies and faults.
- `mcp_stdio.py` implements the tools subset of MCP using JSON-RPC over stdio.
  It negotiates version 2025-06-18, discovers tools and calls them.
- `calendar_server.py` provides common_slots and add_event.
- `rooms_server.py` provides available, reserve and cancel.
- `agents.py` defines the planner and librarian. In local mode each uses
  a small multinomial naive Bayes classifier for a different preference.
  The classifiers know a limited vocabulary and may misread negations.

The separate `demo.py` exercises the same engine with order messages.
It starts a loopback HTTP server, sends JSON and SOAP requests, tests a
rejected request, and uses the Mail, JMS, VFS and FIX teaching adapters.
It closes the server on exit. The examples use an in-memory queue for JMS,
a local inbox for Mail, a limited FIX parser, length-prefixed JSON in place
of a full Hessian codec, and JSON metrics instead of a Java JMX server.
There is no external mail delivery. The SQLite audit database is in memory.
The booking scenario deliberately disables response caching and retries
for operations that change state.

## Optional model and interactive modes

Set OPENROUTER_API_KEY and OPENROUTER_MODEL in the current process environment.
Choose a model identifier available in your account. Keep keys out of source
files. This mode sends the request and candidate options to OpenRouter, and
the provider may charge for usage. The planner selects a time, and the
librarian chooses a room or rejects the request. Choices outside the offered
options stop the run. The API adapter test uses a test double.

```shell
python main.py --mode llm "Earliest quiet room"
python main.py --mode manual
```

Manual mode prompts for each decision. For the default request select
09:00, reject, 10:00 and A in that order.

## WSO2 MI experiment

This experiment is independent of the Python demo. With Docker running,
start the pinned image on loopback. In a second terminal run the health check
after startup. Stop the container with Ctrl+C in the first terminal.

```shell
docker run --rm -p 127.0.0.1:8290:8290 -p 127.0.0.1:8253:8253 -p 127.0.0.1:9201:9201 wso2/wso2mi:4.7.0
python check_wso2.py
```

## References

- [Synapse configuration](https://synapse.apache.org/userguide/config.html)
- [MCP servers](https://github.com/modelcontextprotocol/servers)
- [MCP lifecycle](https://modelcontextprotocol.io/specification/2025-06-18/basic/lifecycle)
- [WSO2 MI image](https://hub.docker.com/r/wso2/wso2mi)
