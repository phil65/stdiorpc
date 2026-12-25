# Options and behaviour

This page applies to `StdioChannel` and `JsonRpcChannel`.

## Options

| Option | Default | |
|---|---|---|
| `framing` | `Framing.NDJSON` | one JSON message per line, or `Framing.CONTENT_LENGTH` (as in LSP) |
| `max_frame_bytes` | 16 MiB | longer messages are skipped |
| `skip_non_json` | `True` | skip lines that are not JSON, such as log output on stdout |
| `on_skipped` | `None` | called with the reason and the first bytes of a skipped message |
| `max_incoming_frames`, `max_incoming_bytes` | 4096, 64 MiB | how much is buffered before reading from the pipe pauses. A `JsonRpcChannel` takes messages out as they arrive, so it rarely gets there. Lines for `on_stderr` and skipped messages have the same limits: a process that writes them faster than the callbacks handle them has to wait |
| `record_path` | `None` | [record all messages](#recording) to a file |

Only for `spawn()`:

| Option | Default | |
|---|---|---|
| `cwd` | `None` | working directory |
| `env` | `None` | variables to set on top of the current environment; `None` as a value removes one |
| `clear_env` | `False` | start with an empty environment |
| `user` | `None` | run as another user (Unix): name or uid |
| `stderr_tail_lines` | 200 | stderr lines to keep for `stderr_tail` |
| `on_stderr` | `None` | called with every line of stderr |
| `kill_on_exit` | `True` | end the process with this one, on Linux and Windows even after a crash. On Unix it also gets its own process group |
| `reject_windows_batch` | `True` | refuse to start `.bat` and `.cmd` files on Windows, where arguments could be injected into `cmd.exe` |

The skip reasons are `invalid_utf8`, `non_json`, `oversized`, `invalid_header` (Content-Length) and, in a
`JsonRpcChannel`, `invalid_rpc` and `unknown_id`: an answer whose id is not that of a request, such as `null`
from a peer that could not read one. Without `on_skipped`, a `JsonRpcChannel` logs a warning for `unknown_id`,
and for `oversized` and `invalid_utf8` unless a request of ours fails with it. A program that can't be started
raises the usual `OSError`, such as `FileNotFoundError`.

## State

| | |
|---|---|
| `pid`, `returncode` | of the process; a negative return code is the signal that ended it (Unix) |
| `closed`, `is_writable`, `stdin_closed` | |
| `stderr_tail` | the last lines of stderr |
| `stats` | `frames_in`, `frames_out`, `bytes_in`, `bytes_out`, `skipped_frames`, `write_batches` |

## Ending

| | |
|---|---|
| `await ch.wait(timeout=None)` | wait for the process to exit by itself; raises `TimeoutError` |
| `await ch.wait_closed()` | wait until the peer closes its output or `close()` is done |
| `await ch.close(flush_timeout=2.0, graceful_timeout=1.0, terminate_timeout=2.0)` | end it, also done by `async with` |

`close()` writes what is queued, closes stdin and waits `graceful_timeout` seconds for the process to exit.
Then it sends SIGTERM and, after `terminate_timeout` seconds, SIGKILL. On Unix, with `kill_on_exit`, both go
to the whole process group. All three methods return the exit code.

`close()` can be called more than once, also while another call is running: every call returns when the
channel is closed, and the timeouts of the first one apply. Cancelling a call does not stop the closing. A
`JsonRpcChannel` first cancels the running handlers and waits up to `flush_timeout` seconds for them, except
for a handler that calls `close()` itself. `close()` also works from another event loop, for example when the
channel was created in an `asyncio.run()` that is over; it does not wait for handlers then.

## Recording

`record_path` appends every message in both directions to a JSON Lines file. `ts` is in milliseconds:

```json
{"dir":"out","ts":1797203859085,"msg":{"jsonrpc":"2.0","id":1,"method":"add","params":[2, 3]}}
{"dir":"in","ts":1797203859218,"msg":{"jsonrpc":"2.0","id":1,"result":5}}
```

A message that is not valid JSON is recorded as a string.

--8<-- "README.md:process-tree"
