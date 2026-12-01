# Server guide

`RconServer` and `AsyncRconServer` expose application commands through Source RCON over TCP using SRCDS authentication and response rules. rconx clients connect to them with the [`srcds` preset](client.md#presets-and-server-compatibility). Applications that need direct packet handling can use the [low-level servers](#low-level-servers).

## Running a server

Constructing a server requires an authentication policy and a command handler. These examples expose a `status` command protected by a fixed password.

### Synchronous server

```python
from rconx import ConnectionInfo, RconContent, RconServer


def execute(command: RconContent, info: ConnectionInfo) -> str:
    if command.text == 'status':
        return 'ready'
    return 'Unknown command'


server = RconServer(
    '127.0.0.1', 27015,
    authentication='example-password',
    command_handler=execute,
)

try:
    server.serve()
except KeyboardInterrupt:
    pass
```

### Asynchronous server

```python
import asyncio

from rconx import AsyncRconServer, ConnectionInfo, RconContent


async def execute(command: RconContent, info: ConnectionInfo) -> str:
    if command.text == 'status':
        return 'ready'
    return 'Unknown command'


async def main():
    server = AsyncRconServer(
        '127.0.0.1', 27015,
        authentication='example-password',
        command_handler=execute,
    )
    await server.serve()


try:
    asyncio.run(main())
except KeyboardInterrupt:
    pass
```

## Authentication and commands

Each client connection must authenticate before its commands are accepted. The `authentication` argument accepts either a fixed `str` or `bytes` password, or a callback returning `bool`. Rejecting authentication closes the client connection.

Authentication callbacks and command handlers are regular functions on `RconServer` and `async def` coroutines on `AsyncRconServer`. Both receive an `RconContent` and a `ConnectionInfo` object:

| Property                        | Meaning                                                                  |
|---------------------------------|--------------------------------------------------------------------------|
| `RconContent.content`           | The submitted password or command as raw bytes.                          |
| `RconContent.text`              | The submitted content decoded strictly using `default_encoding`, which defaults to `utf8`. |
| `ConnectionInfo.local_address`  | The server endpoint, exposing `host` and `port`.                         |
| `ConnectionInfo.remote_address` | The client endpoint, exposing `host` and `port`.                         |

### Command output

`command_handler` must return `str` or `bytes`. `None` is not a valid return value, so empty responses are represented by `''` or `b''`. String results are encoded with `default_encoding`, while `bytes` values are sent unchanged.

Large outputs are split into multiple RCON response packets automatically. Embedded NUL bytes are not allowed in commands or encoded results, and invalid callback return values close the affected connection.

```python
def authenticate(password: RconContent, info: ConnectionInfo) -> bool:
    return password.content == b'example-password'


def execute(command: RconContent, info: ConnectionInfo) -> str:
    if command.content == b'peer':
        return '{}:{}'.format(info.remote_address.host, info.remote_address.port)
    return ''


server = RconServer(
    '127.0.0.1', 27015,
    authentication=authenticate,
    command_handler=execute,
)
```

## Server lifecycle

Constructing a server only validates configuration and does not bind a socket. Each server instance can be run once through `serve`. Starting again after shutdown or a startup failure requires a new instance. `serve` accepts an optional regular no-argument `on_started` callback that is invoked once the listener is ready.

Calling `shutdown` stops accepting new connections and closes existing connections without waiting for active callbacks to finish. Complete shutdown occurs when `serve` returns. On `AsyncRconServer`, both `serve` and `shutdown` are awaited.

Running callbacks are handled differently during shutdown:

- `RconServer`: waits for in-flight callbacks to return before `serve` exits.
- `AsyncRconServer`: cancels active session tasks and waits for their cleanup. Cancelling `AsyncRconServer.serve()` also shuts down the server and waits for session cleanup before propagating cancellation.

A command callback can trigger shutdown directly. Because shutdown closes active client connections, the client that sent the stop command may not receive a reply:

```python
def execute(command: RconContent, info: ConnectionInfo) -> str:
    if command.text == 'stop':
        server.shutdown()
        return ''
    return 'ready'


server = RconServer(
    '127.0.0.1', 27015,
    authentication='example-password',
    command_handler=execute,
)
server.serve()
```

## Resource controls

Requests on a single connection are processed serially. Different connections are handled concurrently using worker threads on `RconServer` and asyncio tasks on `AsyncRconServer`. When `max_connections` is reached, new connections are closed.

The following options control concurrency, packet and result sizes, and communication timeouts. Full option signatures are defined on `RconServerOptions`.

| Option                    | Default | Scope                                                                                                                                     |
|---------------------------|---------|-------------------------------------------------------------------------------------------------------------------------------------------|
| `max_connections`         | `100`   | Maximum concurrent sessions, including unauthenticated ones. `None` disables the limit.                                                   |
| `backlog`                 | `5`     | Pending TCP connection queue size on the listener.                                                                                        |
| `max_receive_packet_size` | `4100`  | Maximum incoming packet size in bytes, including the 4-byte length header. `None` disables the limit.                                     |
| `max_send_packet_size`    | `4100`  | Maximum outgoing packet size in bytes, including the 4-byte length header. `None` disables the limit.                                     |
| `max_response_size`       | 4 MiB   | Maximum encoded command output size in bytes before splitting into packets. `None` disables the limit.                                    |
| `authentication_timeout`  | `10.0`  | Seconds from accepting a connection to receiving its first complete authentication packet. This excludes the authentication callback and response send. |
| `idle_timeout`            | `None`  | Seconds an authenticated connection may wait for the first byte of its next request.                                                      |
| `receive_timeout`         | `None`  | Seconds to receive the remainder of a packet after its first byte arrives.                                                                |
| `send_timeout`            | `None`  | Seconds to send one complete response packet.                                                                                             |

Exceeding a size limit or communication timeout closes the affected connection. Passing `None` disables the corresponding limit or timeout. rconx does not enforce a timeout on application callbacks.

```python
server = RconServer(
    '127.0.0.1', 27015,
    authentication='example-password',
    command_handler=execute,
    max_connections=20,
    max_response_size=64 * 1024,
    idle_timeout=60.0,
)
```

## Failures and logging

### Failure handling

- Client session failures, including protocol errors, transport errors, and exceptions raised by `authentication` or `command_handler`, close only the affected connection while other sessions continue normally. rconx does not convert application exceptions into RCON error responses.
- Server-level failures in `serve`, such as failing to bind the listener, close active connections and propagate the error to the caller.

### Logging

rconx emits logs through Python's standard `logging` module under two loggers:

- `rconx.server`: listener and connection diagnostics.
- `rconx.access`: authentication outcomes and command processing.

The library does not install handlers or configure log levels. Applications configure Python logging when output is needed:

```python
import logging

logging.basicConfig(level=logging.INFO)
```

## Low-level servers

`RawRconServer` and `AsyncRawRconServer` accept TCP connections and pass each one to a regular `handler(connection)` callback, delivering a `Connection` or `AsyncConnection` respectively. Both accept `backlog`, `max_send_packet_size` with a default of `None`, and `max_receive_packet_size` with a default of 4 MiB.

The application implements authentication and command exchanges, schedules concurrent work such as threads or asyncio tasks, and waits for that work to finish. Blocking inside `handler` delays accepting further connections. The server tracks delivered connections and closes them during `shutdown()`.

### Connections

Delivered `Connection` and `AsyncConnection` objects support context managers and expose `send_packet`, `receive_packet`, `try_receive_packet`, and `get_info`, following the packet semantics described in the [client guide](client.md#low-level-clients). Closed connection objects cannot reconnect.

- `Connection`: `close()` closes the connection and interrupts pending I/O.
- `AsyncConnection`: `await aclose()` allows buffered writes to complete, while `abort()` terminates communication immediately and discards pending output.

This synchronous echo server reads one packet, sends it back, and closes the connection inside the serving thread:

```python
from rconx import Connection, RawRconServer


def handle_connection(connection: Connection):
    with connection:
        packet = connection.receive_packet()
        connection.send_packet(packet)


server = RawRconServer('127.0.0.1', 27015, handle_connection)
try:
    server.serve()
except KeyboardInterrupt:
    pass
```
