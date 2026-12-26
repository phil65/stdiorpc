# JSON-RPC

--8<-- "README.md:jsonrpc"

`JsonRpcChannel.spawn()`, `.stdio()` and `.from_fds()` open a channel like
[their `StdioChannel` counterparts](stdio.md#opening-a-channel).

## Sending

`params`, `result` and `data` are JSON text (`bytes` or `str`), not Python objects. Text that is not
JSON raises `ValueError`, because the peer could not read the message and would never answer.

| | |
|---|---|
| `await rpc.request(method, params=None)` | the raw `result`; raises `RpcError` if the peer answers with an error |
| `rpc.notify(method, params=None)` | queue a notification |
| `rpc.respond(request_id, result=b"null")` | answer a request |
| `rpc.respond_error(request_id, code, message, data=None)` | answer with an error |
| `await rpc.flush(timeout=5.0)` | wait until everything queued is written to the pipe |

## Receiving

Either iterate over `rpc.incoming()` as above (or take lists from `rpc.incoming_batch()`) and answer
requests yourself, or pass a `handler`. It gets each `RpcRequest` and `RpcNotification`, and what it returns
is the answer (`None` is sent as `null`):

```python
import asyncio
import json

from stdiorpc import JsonRpcChannel, RpcError, RpcRequest


async def handle(msg):
    match msg:
        case RpcRequest(method="add", params=params):
            a, b = json.loads(params)
            return json.dumps(a + b)
        case RpcRequest(method=method):
            raise RpcError.method_not_found(method)


async def main():
    async with JsonRpcChannel.stdio(handler=handle) as rpc:
        await rpc.serve()


asyncio.run(main())
```

The other side of it:

```python
async with JsonRpcChannel.spawn([sys.executable, "server.py"]) as rpc:
    print(await rpc.request("add", "[2, 3]"))  # b'5'
```

- `serve()` returns when the peer has closed its output, the handlers that still ran are done and the
  peer has read enough for all answers to be written.
  With `wait_closed()` instead, leaving the block cancels them. A handler that may never end needs
  a time limit, such as `asyncio.timeout()`.
- The handler may be a plain or an async function. Async handlers run concurrently.
- An `RpcError` raised in it is sent as that error, any other exception as `-32603`.
- A result that is not JSON text, such as `ok` instead of `"ok"`, is logged and sent as `-32603`.
- Exceptions in a notification handler go to `on_handler_error`, or are logged.
- `current_request_id.get()` is the id of the request being handled.
- `request()` returns only after the handlers of notifications that came before the response are done.
  `await rpc.wait_for_notifications()` waits for those still running. Notification handlers that
  would wait for each other this way take turns: the one whose answer came first goes on.

## Cancelling

When a task waiting in `request()` is cancelled, `$/cancel_request` is sent with `{"requestId": …}`
(or `{"id": …}` when `cancel_method="$/cancelRequest"`, as in LSP). When it is received and a
`handler` is set, the handler of that request is cancelled and the peer gets error `-32800`; in
pull mode (`incoming()`), the notification is yielded like any other. `cancel_method` changes the
method name; `None` turns both off.

## Protocol options

| Option | Default | |
|---|---|---|
| `handler` | `None` | see above |
| `cancel_method` | `"$/cancel_request"` | |
| `strict_request_ids` | `False` | answer requests whose id is not an integer or a string with `-32600` |
| `reject_batches` | `False` | answer batches with `-32600`; without it they are ignored, never processed |
| `on_handler_error` | `None` | called with an exception from a notification handler |

## Errors

| | |
|---|---|
| `StdioError` | base class of all below |
| `RpcError` | an error response: `code`, `message`, `data` (raw JSON or `None`), `parsed_data()`. Constructors for the standard codes: `invalid_request()`, `method_not_found()`, `invalid_params()`, `internal_error()`, `request_cancelled()` |
| `ChannelClosedError` | the channel is closed; also a `ConnectionError` |
| `FlushTimeoutError` | `flush()` ran out of time; also a `TimeoutError`. The channel stays open and the messages stay queued |
| `ProcessExitError` | a `ChannelClosedError`: the process failed while a request was waiting; has `returncode` and `stderr_tail` |
