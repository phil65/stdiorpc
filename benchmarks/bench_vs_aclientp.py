"""Head-to-head benchmark: stdiorpc (Rust core) vs aclientp.Connection (pure Python).

Run:
    uv run --with anyenv --with anyio --with structlog --with pydantic \
        python benchmarks/bench_vs_aclientp.py
"""

from __future__ import annotations

import asyncio
import gc
import os
from pathlib import Path
import sys
import time
import tracemalloc
from typing import Any

from pydantic import BaseModel

from stdiorpc import Framing, JsonRpcChannel, RpcNotification, RpcRequest

ACLIENTP_SRC = Path(__file__).resolve().parents[2] / "aclientp" / "src"
if ACLIENTP_SRC.exists() and str(ACLIENTP_SRC) not in sys.path:
    sys.path.insert(0, str(ACLIENTP_SRC))


class TextChunk(BaseModel):
    type: str = "text"
    text: str


class SessionUpdateParams(BaseModel):
    sessionId: str
    updateType: str
    content: TextChunk
    seq: int


class FileReadParams(BaseModel):
    path: str
    offset: int = 0
    limit: int = 100


class FileReadResult(BaseModel):
    content: str
    bytesRead: int


# ---------------------------------------------------------------------------
# Workload 1: 10,000 streaming `session/update` notifications + Pydantic parse
# ---------------------------------------------------------------------------


def _make_notification_blob(count: int) -> bytes:
    lines = [
        (
            f'{{"jsonrpc":"2.0","method":"session/update","params":'
            f'{{"sessionId":"sess-001","updateType":"agent_message_chunk",'
            f'"content":{{"type":"text","text":"token chunk #{i} with some prose text"}},"seq":{i}}}}}\n'
        ).encode()
        for i in range(count)
    ]
    return b"".join(lines)


async def _write_all_fd(fd: int, data: bytes) -> None:
    loop = asyncio.get_running_loop()

    def _writer() -> None:
        mv = memoryview(data)
        sent = 0
        while sent < len(mv):
            sent += os.write(fd, mv[sent : sent + 65536])
        os.close(fd)

    await loop.run_in_executor(None, _writer)


async def bench_stream_stdiorpc_pull(blob: bytes, count: int) -> tuple[float, int]:
    r_fd, w_fd = os.pipe()
    sink_r, sink_w = os.pipe()
    os.close(sink_r)
    try:
        gc.collect()
        tracemalloc.start()
        t0 = time.perf_counter()
        async with JsonRpcChannel.from_fds(r_fd, sink_w) as rpc:
            os.close(r_fd)
            os.close(sink_w)
            r_fd = sink_w = -1
            writer = asyncio.create_task(_write_all_fd(w_fd, blob))
            w_fd = -1
            seen = 0
            while batch := await rpc.incoming_batch(128):
                for msg in batch:
                    if isinstance(msg, RpcNotification) and msg.params is not None:
                        SessionUpdateParams.model_validate_json(msg.params)
                        seen += 1
            await writer
        dt = time.perf_counter() - t0
        _, peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        assert seen == count, f"expected {count}, got {seen}"
        return dt, peak
    finally:
        for fd in (r_fd, w_fd, sink_w):
            if fd >= 0:
                os.close(fd)


async def bench_stream_stdiorpc_callback(blob: bytes, count: int) -> tuple[float, int]:
    r_fd, w_fd = os.pipe()
    sink_r, sink_w = os.pipe()
    os.close(sink_r)
    seen = 0

    def handler(msg: RpcRequest | RpcNotification) -> None:
        nonlocal seen
        if isinstance(msg, RpcNotification) and msg.params is not None:
            SessionUpdateParams.model_validate_json(msg.params)
            seen += 1

    try:
        gc.collect()
        tracemalloc.start()
        t0 = time.perf_counter()
        async with JsonRpcChannel.from_fds(r_fd, sink_w, handler=handler) as rpc:
            os.close(r_fd)
            os.close(sink_w)
            r_fd = sink_w = -1
            writer = asyncio.create_task(_write_all_fd(w_fd, blob))
            w_fd = -1
            await writer
            await rpc.wait_closed()
            await rpc.wait_for_notifications()
        dt = time.perf_counter() - t0
        _, peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        assert seen == count, f"expected {count}, got {seen}"
        return dt, peak
    finally:
        for fd in (r_fd, w_fd, sink_w):
            if fd >= 0:
                os.close(fd)


async def bench_stream_aclientp(blob: bytes, count: int) -> tuple[float, int]:
    from aclientp.connection import Connection
    from aclientp.stdio import StdinStream, StdoutStream

    r_fd, w_fd = os.pipe()
    seen = 0
    done = asyncio.Event()

    async def handler(method: str, params: Any, is_notification: bool) -> Any:
        nonlocal seen
        if is_notification and params is not None:
            SessionUpdateParams.model_validate(params)
            seen += 1
            if seen == count:
                done.set()
        return None

    gc.collect()
    tracemalloc.start()
    t0 = time.perf_counter()
    conn = Connection(handler, StdoutStream(), StdinStream(r_fd))
    writer = asyncio.create_task(_write_all_fd(w_fd, blob))
    await asyncio.wait_for(done.wait(), timeout=30.0)
    await writer
    await conn.close()
    os.close(r_fd)
    dt = time.perf_counter() - t0
    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    assert seen == count
    return dt, peak


# ---------------------------------------------------------------------------
# Workload 2: Large payloads (50 x 512 KiB responses) + Pydantic validation
# ---------------------------------------------------------------------------


def _make_large_blob(count: int, payload_bytes: int) -> bytes:
    chunk = "A" * payload_bytes
    lines = [
        (
            f'{{"jsonrpc":"2.0","method":"fs/chunk","params":'
            f'{{"content":"{chunk}","bytesRead":{payload_bytes}}}}}\n'
        ).encode()
        for _ in range(count)
    ]
    return b"".join(lines)


async def bench_large_stdiorpc(blob: bytes, count: int) -> tuple[float, int]:
    r_fd, w_fd = os.pipe()
    sink_r, sink_w = os.pipe()
    os.close(sink_r)
    try:
        gc.collect()
        tracemalloc.start()
        t0 = time.perf_counter()
        async with JsonRpcChannel.from_fds(r_fd, sink_w) as rpc:
            os.close(r_fd)
            os.close(sink_w)
            r_fd = sink_w = -1
            writer = asyncio.create_task(_write_all_fd(w_fd, blob))
            w_fd = -1
            seen = 0
            while batch := await rpc.incoming_batch(16):
                for msg in batch:
                    if isinstance(msg, RpcNotification) and msg.params is not None:
                        FileReadResult.model_validate_json(msg.params)
                        seen += 1
            await writer
        dt = time.perf_counter() - t0
        _, peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        assert seen == count
        return dt, peak
    finally:
        for fd in (r_fd, w_fd, sink_w):
            if fd >= 0:
                os.close(fd)


async def bench_large_aclientp(blob: bytes, count: int) -> tuple[float, int]:
    from aclientp.connection import Connection
    from aclientp.stdio import StdinStream, StdoutStream

    r_fd, w_fd = os.pipe()
    seen = 0
    done = asyncio.Event()

    async def handler(method: str, params: Any, is_notification: bool) -> Any:
        nonlocal seen
        if is_notification and params is not None:
            FileReadResult.model_validate(params)
            seen += 1
            if seen == count:
                done.set()
        return None

    gc.collect()
    tracemalloc.start()
    t0 = time.perf_counter()
    conn = Connection(handler, StdoutStream(), StdinStream(r_fd))
    writer = asyncio.create_task(_write_all_fd(w_fd, blob))
    await asyncio.wait_for(done.wait(), timeout=30.0)
    await writer
    await conn.close()
    os.close(r_fd)
    dt = time.perf_counter() - t0
    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    assert seen == count
    return dt, peak


# ---------------------------------------------------------------------------
# Workload 3: Pipelined bidirectional RPC round-trips (2,000 req/resp pairs)
# ---------------------------------------------------------------------------


async def bench_rpc_pipelined_stdiorpc(count: int) -> tuple[float, int]:
    a_r, b_w = os.pipe()
    b_r, a_w = os.pipe()
    resp_payload = FileReadResult(content="def hello(): return 42\n" * 20, bytesRead=460)

    def server_handler(msg: RpcRequest | RpcNotification) -> bytes | None:
        if isinstance(msg, RpcRequest) and msg.params is not None:
            FileReadParams.model_validate_json(msg.params)
            return resp_payload.model_dump_json().encode()
        return None

    gc.collect()
    tracemalloc.start()
    t0 = time.perf_counter()
    client = JsonRpcChannel.from_fds(a_r, a_w)
    server = JsonRpcChannel.from_fds(b_r, b_w, handler=server_handler)
    for fd in (a_r, a_w, b_r, b_w):
        os.close(fd)

    async with client, server:
        req = FileReadParams(path="src/auth.py", offset=0, limit=100)
        coros = [client.request("fs/read", req.model_dump_json().encode()) for _ in range(count)]
        results = await asyncio.gather(*coros)
        for raw in results:
            FileReadResult.model_validate_json(raw)

    dt = time.perf_counter() - t0
    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    return dt, peak


async def bench_rpc_pipelined_aclientp(count: int) -> tuple[float, int]:
    from anyio.abc import ByteReceiveStream, ByteSendStream
    from aclientp.connection import Connection
    from aclientp.stdio import StdinStream

    class _FdSendStream(ByteSendStream):
        def __init__(self, fd: int) -> None:
            self._fd = fd

        async def send(self, item: bytes) -> None:
            loop = asyncio.get_running_loop()
            await loop.run_in_executor(None, os.write, self._fd, item)

        async def aclose(self) -> None:
            pass

    a_r, b_w = os.pipe()
    b_r, a_w = os.pipe()
    resp_payload = FileReadResult(content="def hello(): return 42\n" * 20, bytesRead=460)

    async def server_handler(method: str, params: Any, is_notification: bool) -> Any:
        FileReadParams.model_validate(params)
        return resp_payload

    async def noop(method: str, params: Any, is_notification: bool) -> Any:
        return None

    gc.collect()
    tracemalloc.start()
    t0 = time.perf_counter()
    client = Connection(noop, _FdSendStream(a_w), StdinStream(a_r))
    server = Connection(server_handler, _FdSendStream(b_w), StdinStream(b_r))

    req = FileReadParams(path="src/auth.py", offset=0, limit=100)
    coros = [
        client.send_request("fs/read", req.model_dump(mode="json"))
        for _ in range(count)
    ]
    results = await asyncio.gather(*coros)
    for res in results:
        FileReadResult.model_validate(res)

    await client.close()
    await server.close()
    for fd in (a_r, a_w, b_r, b_w):
        os.close(fd)
    dt = time.perf_counter() - t0
    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    return dt, peak


# ---------------------------------------------------------------------------
# Workload 4: Swarm fan-out (16 concurrent subprocesses x 500 notifications)
# ---------------------------------------------------------------------------

SUBPROCESS_PRODUCER = (
    "import sys\n"
    "n = int(sys.argv[1])\n"
    "out = sys.stdout.buffer\n"
    "chunk = b''.join(\n"
    "    f'{{\"jsonrpc\":\"2.0\",\"method\":\"session/update\",\"params\":'\n"
    "    f'{{\"sessionId\":\"s\",\"updateType\":\"chunk\",'\n"
    "    f'\"content\":{{\"type\":\"text\",\"text\":\"delta {i}\"}},\"seq\":{i}}}}}\\n'.encode()\n"
    "    for i in range(n)\n"
    ")\n"
    "out.write(chunk)\n"
    "out.flush()\n"
)


async def bench_swarm_stdiorpc(n_procs: int, per_proc: int) -> tuple[float, int]:
    async def run_one() -> int:
        seen = 0
        async with JsonRpcChannel.spawn(
            [sys.executable, "-c", SUBPROCESS_PRODUCER, str(per_proc)],
            framing=Framing.NDJSON,
        ) as rpc:
            while batch := await rpc.incoming_batch(128):
                for msg in batch:
                    if isinstance(msg, RpcNotification) and msg.params is not None:
                        SessionUpdateParams.model_validate_json(msg.params)
                        seen += 1
        return seen

    gc.collect()
    tracemalloc.start()
    t0 = time.perf_counter()
    counts = await asyncio.gather(*(run_one() for _ in range(n_procs)))
    dt = time.perf_counter() - t0
    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    assert sum(counts) == n_procs * per_proc
    return dt, peak


async def bench_swarm_aclientp(n_procs: int, per_proc: int) -> tuple[float, int]:
    import anyio
    from aclientp.connection import Connection

    async def run_one() -> int:
        seen = 0
        async with await anyio.open_process(
            [sys.executable, "-c", SUBPROCESS_PRODUCER, str(per_proc)]
        ) as proc:
            assert proc.stdin is not None and proc.stdout is not None

            async def handler(method: str, params: Any, is_notification: bool) -> Any:
                nonlocal seen
                if is_notification and params is not None:
                    SessionUpdateParams.model_validate(params)
                    seen += 1
                return None

            async with Connection(handler, proc.stdin, proc.stdout) as conn:
                await conn.wait_closed()
                await conn.wait_for_notifications()
        return seen

    gc.collect()
    tracemalloc.start()
    t0 = time.perf_counter()
    counts = await asyncio.gather(*(run_one() for _ in range(n_procs)))
    dt = time.perf_counter() - t0
    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    assert sum(counts) == n_procs * per_proc
    return dt, peak


def _fmt_row(name: str, t_rust: float, p_rust: int, t_py: float, p_py: int, unit_count: int) -> str:
    speedup = t_py / t_rust if t_rust > 0 else 0.0
    mem_ratio = p_py / p_rust if p_rust > 0 else 0.0
    return (
        f"{name:<32} | "
        f"{t_rust * 1000:7.1f} ms ({unit_count / t_rust:8.0f}/s) | "
        f"{t_py * 1000:7.1f} ms ({unit_count / t_py:8.0f}/s) | "
        f"{speedup:5.2f}x faster | "
        f"Py peak {p_rust / 1e6:5.2f} MB vs {p_py / 1e6:5.2f} MB ({mem_ratio:4.1f}x less)"
    )


async def main() -> None:
    print("stdiorpc (Rust core) vs aclientp.Connection (Python) — Python", sys.version.split()[0])
    print("-" * 126)

    # 1. Streaming burst
    n_stream = 10_000
    blob_stream = _make_notification_blob(n_stream)
    t_pull, p_pull = await bench_stream_stdiorpc_pull(blob_stream, n_stream)
    t_cb, p_cb = await bench_stream_stdiorpc_callback(blob_stream, n_stream)
    t_acp, p_acp = await bench_stream_aclientp(blob_stream, n_stream)
    print(_fmt_row("1a. Stream 10k (pull batch)", t_pull, p_pull, t_acp, p_acp, n_stream))
    print(_fmt_row("1b. Stream 10k (callback)", t_cb, p_cb, t_acp, p_acp, n_stream))

    # 2. Large payloads (50 x 512 KiB = 25 MiB)
    n_large = 50
    blob_large = _make_large_blob(n_large, 512 * 1024)
    t_l_rust, p_l_rust = await bench_large_stdiorpc(blob_large, n_large)
    t_l_acp, p_l_acp = await bench_large_aclientp(blob_large, n_large)
    print(_fmt_row("2. Large 50x512KB (25 MB)", t_l_rust, p_l_rust, t_l_acp, p_l_acp, n_large))

    # 3. Pipelined RPC round-trips
    n_rpc = 2_000
    t_r_rust, p_r_rust = await bench_rpc_pipelined_stdiorpc(n_rpc)
    t_r_acp, p_r_acp = await bench_rpc_pipelined_aclientp(n_rpc)
    print(_fmt_row("3. Pipelined RPC 2k RTT", t_r_rust, p_r_rust, t_r_acp, p_r_acp, n_rpc))

    # 4. Swarm fan-out
    n_procs, per_proc = 16, 500
    t_s_rust, p_s_rust = await bench_swarm_stdiorpc(n_procs, per_proc)
    t_s_acp, p_s_acp = await bench_swarm_aclientp(n_procs, per_proc)
    print(
        _fmt_row(
            f"4. Swarm {n_procs}x{per_proc} procs",
            t_s_rust,
            p_s_rust,
            t_s_acp,
            p_s_acp,
            n_procs * per_proc,
        )
    )


if __name__ == "__main__":
    asyncio.run(main())
