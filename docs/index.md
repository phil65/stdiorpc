# stdiorpc

Talk to subprocesses over stdin and stdout from `asyncio`: framed messages (NDJSON or Content-Length)
and JSON-RPC 2.0, with a Rust core.

```bash
pip install stdiorpc   # Python 3.14+, no dependencies
```

--8<-- "README.md:intro"

## Where to go next

- [Framed stdio](stdio.md): `StdioChannel`, for protocols that are a stream of JSON messages.
- [JSON-RPC](jsonrpc.md): `JsonRpcChannel`, for requests, responses and notifications.
- [Options and behaviour](options.md): what both have in common, such as limits, stderr, recording and how
  a process is ended.

## Benchmarks vs `aclientp.Connection`

--8<-- "README.md:benchmarks"
