# AGENTS.md

Rust core with asyncio bindings for talking to subprocesses over stdio: framing (NDJSON,
Content-Length) and JSON-RPC 2.0. aclientp, clawd-code-sdk, codexed and pi-agent-sdk build on it, so
a behaviour change here reaches all of them.

The docs site (`docs/`, `zensical.toml`, published by `docs.yml` to <https://phil65.github.io/stdiorpc/>)
includes sections of the README (`<!-- --8<-- [start:name] -->` markers): edit the text there.
Preview with `uvx zensical serve`. Links between README sections use the site's URL.

## Commands

```bash
uv sync --all-groups
uv run maturin develop --release     # again after every Rust change, or Python tests run old code
uv run --no-sync pytest

cargo fmt --all -- --check
cargo clippy -p stdiorpc-core --all-targets -- -D warnings
cargo test -p stdiorpc-core
uv run --no-sync ruff check python tests
uv run --no-sync ty check python tests
uv run --no-sync python -m mypy.stubtest stdiorpc._core   # stubs match the extension
```

## Layout

- `crates/stdiorpc-core/`: the logic, without Python. `process.rs` (spawn and kill), `framing.rs`,
  `channel.rs` (pipes, buffers, the shared `stdiorpc-io` Tokio thread), `rpc.rs`, `recorder.rs`.
- `src/lib.rs`: the PyO3 bindings (`stdiorpc._core`), as thin as possible.
- `python/stdiorpc/`: the asyncio API. `channel.py` (`StdioChannel`) is layer 1, `rpc.py`
  (`JsonRpcChannel`) layer 2.

## Rules

- Changed `src/lib.rs`? Update `python/stdiorpc/_core.pyi` too; CI runs stubtest.
- `params`, `result` and `error` stay raw `bytes` up to the caller, who parses them once. Don't
  decode them in Rust or Python on the way.
- No runtime dependencies in Python. Pydantic is for the benchmarks only.
- Event codes (`EV_*`, `RPC_*`) are defined in `src/lib.rs` and imported by the Python layer. A new
  one needs a branch in `_dispatch_native_event` (`rpc.py`) or `_drain_control`.
- Children are spawned from the `stdiorpc-io` thread: Linux ties `PR_SET_PDEATHSIG` to the thread
  that started the child, so a short-lived thread would kill it.
- CI tests Linux, macOS and Windows. Process and signal code differs on each; guard it with `cfg` and
  don't assume POSIX return codes in tests.

## Releases

The version is in `Cargo.toml` and `crates/stdiorpc-core/Cargo.toml` (Python reads the first). A
pushed tag `vX.Y.Z` builds the wheels and publishes to PyPI through Trusted Publishing.
