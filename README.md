# stdiorpc

Fast Rust-backed framed stdio (**NDJSON** & LSP **Content-Length**) and zero-copy **JSON-RPC 2.0** core for Python (`asyncio`, zero runtime dependencies).

Documentation: <https://phil65.github.io/stdiorpc/>

<!-- --8<-- [start:intro] -->

Designed as a unified native transport layer across stdio-driven CLI/agent/protocol clients (ACP, MCP, LSP, Claude Code `stream-json`, Codex `app-server`, Pi RPC):

- **Layer 1 (`StdioChannel`):** Subprocess lifecycle with OS-level orphan kill (`setsid`/`killpg`, Linux `PR_SET_PDEATHSIG`, Windows Job Objects + `.bat`/`.cmd` guard), non-blocking piped I/O with no 64 KB line limit, always-drained stderr ring buffer, write coalescing, optional zero-Python-alloc wire JSONL tap (`record_path`), and edge-triggered batched draining into Python.
- **Layer 2 (`JsonRpcChannel`):** Zero-copy `serde_json::value::RawValue` envelope parsing in Rust—`params`, `result`, and `error` stay raw UTF-8 `bytes` so Pydantic (`Model.model_validate_json(raw)`) or `msgspec` parses in **one** native pass instead of materializing intermediate `dict`s. Includes `$/cancel_request` propagation, notification-before-response ordering barrier, and ACP v2 strict-ID / batch-rejection rules.

<!-- --8<-- [end:intro] -->

## Quickstart

### Layer 1: Framed Stdio (NDJSON or Content-Length)

<!-- --8<-- [start:stdio] -->

```python
from stdiorpc import Framing, StdioChannel

async with StdioChannel.spawn(
    ["claude", "--output-format", "stream-json", "--input-format", "stream-json"],
    framing=Framing.NDJSON,
    stderr_tail_lines=200,
    record_path="/tmp/wire.jsonl",
) as ch:
    ch.send_nowait(req.model_dump_json().encode())
    await ch.flush()

    async for raw_frame in ch:
        event = EventAdapter.validate_json(raw_frame)
```

<!-- --8<-- [end:stdio] -->

### Layer 2: Zero-Copy JSON-RPC 2.0

<!-- --8<-- [start:jsonrpc] -->

```python
from stdiorpc import Framing, JsonRpcChannel, RpcNotification, RpcRequest

async with JsonRpcChannel.spawn(
    ["codex", "app-server"],
    framing=Framing.NDJSON,  # or Framing.CONTENT_LENGTH for LSP
    strict_request_ids=True,
    reject_batches=True,
) as rpc:
    raw_result = await rpc.request(
        "initialize",
        init_req.model_dump_json(by_alias=True, exclude_none=True).encode(),
    )
    resp = InitializeResponse.model_validate_json(raw_result)

    async for msg in rpc.incoming():
        match msg:
            case RpcRequest(id=req_id, method=method, params=raw_params):
                rpc.respond(req_id, await handle(method, raw_params))
            case RpcNotification(method=method, params=raw_params):
                await on_update(method, raw_params)
```

<!-- --8<-- [end:jsonrpc] -->

<!-- --8<-- [start:process-tree] -->

## Child process tree

With `kill_on_exit=True` (the default), the child's whole process tree ends with the channel,
including the MCP servers, shells and tools an agent starts:

- **POSIX:** the child leads its own session and process group (`setsid`). It is detached from
  the terminal: Ctrl+C in the terminal reaches only your program, which then closes its
  channels. `close()` closes stdin and waits `graceful_timeout` for the child to exit, then
  sends `SIGTERM` to the group and `SIGKILL` after `terminate_timeout`. Whenever the child
  has exited (on its own or after `close()`), whatever is still in its group gets `SIGTERM`,
  then `SIGKILL` within the terminate window (2 s when the child exited by itself). This
  also ends a stdout that a leftover grandchild kept open.
- **Interpreter exit:** channels still open (the program quit without awaiting `close()`)
  have their groups terminated by an `atexit` hook: `SIGTERM`, then `SIGKILL` after 2 s.
  Python runs no `atexit` hooks when a signal ends it (`SIGKILL`, or a `SIGTERM` you don't
  handle).
- **Linux:** the child also gets `PR_SET_PDEATHSIG=SIGTERM`, which covers a parent killed
  with `SIGKILL` for the direct child (not for its descendants, and not for a child that
  ignores `SIGTERM`). macOS has no equivalent: a well-behaved child still exits on stdin EOF.
- **Windows:** the child runs in a job object with `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`: the
  job is terminated when the child exits or the channel closes, and the OS kills it when
  the parent process dies in any way.
- Only groups stdiorpc created are signalled, never the caller's own. A process that moves
  itself into a new session (a daemon) is outside the group and keeps running.

`kill_on_exit=False` keeps the child in the caller's process group and signals only the
child itself.

<!-- --8<-- [end:process-tree] -->

## Benchmarks vs `aclientp.Connection` (Python 3.14.10)

<!-- --8<-- [start:benchmarks] -->

Head-to-head over real OS pipes & subprocesses with full Pydantic validation (`benchmarks/bench_vs_aclientp.py`):

| Workload | `stdiorpc` (Rust core) | `aclientp.Connection` | Speedup | Python Peak Heap |
| :--- | ---: | ---: | ---: | :--- |
| Stream 10k notifications (pull batch) | 124.0 ms (80,669/s) | 608.4 ms (16,438/s) | **4.91×** | 0.86 MB vs 1.36 MB (1.6× less) |
| Stream 10k notifications (callback) | 130.1 ms (76,835/s) | 608.4 ms (16,438/s) | **4.67×** | 0.08 MB vs 1.36 MB (**17.5× less**) |
| Large payloads (50 × 512 KiB = 25 MB) | 45.2 ms (553 MB/s) | 54.9 ms (455 MB/s) | **1.22×** | 1.07 MB vs 2.79 MB (2.6× less) |
| Pipelined JSON-RPC 2k RTT (Pydantic both sides) | 143.9 ms (13,902/s) | 1,530.4 ms (1,307/s) | **10.64×** | 2.60 MB vs 4.59 MB (1.8× less) |
| Swarm fan-out (16 × 500 concurrent procs) | 336.0 ms (23,807/s) | 735.1 ms (10,883/s) | **2.19×** | 1.06 MB vs 15.41 MB (**14.5× less**) |

<!-- --8<-- [end:benchmarks] -->

## Development

```bash
uv sync --all-groups
uv run maturin develop --release
cargo test -p stdiorpc-core
uv run pytest
```

## License

MIT
