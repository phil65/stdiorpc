# Framed stdio

--8<-- "README.md:stdio"

## Opening a channel

| | |
|---|---|
| `StdioChannel.spawn(command, **options)` | start a process; `command` is a list, or a string for a program without arguments |
| `StdioChannel.stdio(**options)` | use this process's own stdin and stdout, to be the server (Unix) |
| `StdioChannel.from_fds(read_fd, write_fd, **options)` | use existing Unix file descriptors (they are duplicated). Ends of named pipes, and outside of Linux of all pipes, become non-blocking for everyone who uses them |

On Windows, only `spawn()` works; the other two raise `NotImplementedError`. All three need a
running event loop. Leaving the `async with` block closes the channel.
[Options and behaviour](options.md) lists the options.

## Sending

`payload` is one message as `bytes` or `str`; the framing is added for you.

| | |
|---|---|
| `ch.send_nowait(payload)` | queue a message |
| `await ch.send(payload, flush=False, timeout=5.0)` | the same, and with `flush=True` wait until it is written |
| `await ch.flush(timeout=5.0)` | wait until everything queued is written to the pipe |
| `ch.end_input()` | close the peer's stdin after the queued messages and keep reading |

If the peer doesn't read for `timeout` seconds, `flush()` raises `FlushTimeoutError`, which is also a
`TimeoutError`. The channel stays open and the messages stay queued: don't send them again.

With NDJSON, line breaks inside a JSON message are replaced by spaces.

## Receiving

| | |
|---|---|
| `async for frame in ch` | every message as `bytes`, until the peer closes its output |
| `await ch.recv()` | the next message, `None` at the end |
| `await ch.recv_batch(max_items=64)` | all that is ready, up to `max_items`; `[]` at the end |
