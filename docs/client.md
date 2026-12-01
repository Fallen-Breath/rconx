# Client guide

rconx provides synchronous and asynchronous clients for authenticating with a Source RCON server, executing commands, and collecting results. Applications that need direct packet exchange can use the [low-level clients](#low-level-clients).

## Executing one command

`rconx.execute` and `rconx.execute_async` open a connection, authenticate, run one command, and close the connection before returning.

### Synchronous

```python
import rconx

response = rconx.execute('127.0.0.1', 25575, 'list', password='MY_PASSWORD', preset='minecraft')
print(response.text)
```

### Asynchronous

```python
import asyncio

import rconx


async def main():
    response = await rconx.execute_async('127.0.0.1', 25575, 'list', password='MY_PASSWORD', preset='minecraft')
    print(response.text)


asyncio.run(main())
```

## Reusing a client session

`RconClient` and `AsyncRconClient` manage connection and authentication explicitly so an application can reuse one session across multiple commands.

### Synchronous client

```python
from rconx import RconClient

with RconClient.create('127.0.0.1', 25575, preset='minecraft') as client:
    client.connect_and_authenticate('MY_PASSWORD')
    response = client.execute('list')
    print(response.text)
```

### Asynchronous client

```python
import asyncio

from rconx import AsyncRconClient


async def main():
    async with AsyncRconClient.create('127.0.0.1', 25575, preset='minecraft') as client:
        await client.connect_and_authenticate('MY_PASSWORD')
        response = await client.execute('list')
        print(response.text)


asyncio.run(main())
```

### Session lifecycle

`create` returns a disconnected client. Entering the context manager does not connect or authenticate, and leaving it closes the connection and clears authentication. `connect_and_authenticate` establishes an authenticated session in one step, while `connect` and `authenticate` manage those steps separately. The connection methods and library-level execution functions also accept an optional `local_address` parameter of type `LocalAddress` to bind a local interface or port.

`RconClient` and `AsyncRconClient` expose two read-only properties: `connected` indicates whether the client holds a connection, and `authenticated` indicates whether authentication has succeeded on the current connection.

When a client is managed without a context manager, `close()` or `await aclose()` releases its connection. Closing is idempotent, and a closed client can connect and authenticate again later.

A client runs one operation at a time. Overlapping operations on the same client raise `RconStateError`.

## Command input and output

Passwords and commands accept `str` or `bytes`. String inputs are encoded with `default_encoding`, which defaults to `utf8`, while byte inputs are sent unchanged. Embedded NUL bytes are rejected before sending.

Command execution returns an `RconContent` object with two read-only properties: `content` holds the raw response bytes, and `text` decodes those bytes strictly using the client's configured encoding.

The returned `RconContent` remains usable after the connection closes. If accessing `text` raises `UnicodeDecodeError`, the raw bytes remain accessible through `content`, and an open client session is unaffected.

## Presets and server compatibility

Because Source RCON responses can span multiple packets without a length-of-response field, clients need a server-appropriate rule to know when a command result is complete. `rconx.execute`, `rconx.execute_async`, and `create` require a `preset` keyword argument, accepting either an `RconPreset` member or its exact string name.

| Preset          | Result collection                                                                                                  |
|-----------------|--------------------------------------------------------------------------------------------------------------------|
| `srcds`         | Sends an ending probe after the command and consumes SRCDS's two ending responses.                                 |
| `minecraft`     | Waits for the first command reply before sending an ending probe. Requires at least one reply packet per command.  |
| `cuberite`      | Consumes Cuberite's empty acknowledgement packet and full command result packet.                                   |
| `single_packet` | Treats the first matching command reply as the complete result.                                                    |

Auxiliary probe or acknowledgement packets are handled internally and excluded from the returned `RconContent`.

### Server compatibility

The following server versions have been tested with the listed presets.

| Preset          | Server                 | Tested with                                  |
|-----------------|------------------------|----------------------------------------------|
| `srcds`         | Counter-Strike: Source | 2026-09-16 update (version 11003710)         |
| `srcds`         | Team Fortress 2        | 2026-10-16 update (version 11138802)         |
| `srcds`         | Garry's Mod            | 2026.09.17                                   |
| `srcds`         | Insurgency (2014)      | 2.4.2.4                                      |
| `srcds`         | Left 4 Dead 2          | 2.2.4.3                                      |
| `srcds`         | Project Zomboid        | 42.21.0                                      |
| `minecraft`     | Vanilla Minecraft      | 1.7.10, 1.8.9, 1.12.2, 1.16.5, 1.20.1, 26.3  |
| `minecraft`     | CraftBukkit            | 1.8.8, 1.12.2, 1.16.5, 1.20.1, 1.21.11, 26.3 |
| `minecraft`     | Paper                  | 1.7.10, 1.8.8, 1.12.2, 1.16.5, 1.20.1, 26.3  |
| `minecraft`     | Folia                  | 1.20.6, 1.21.11, 26.3                        |
| `cuberite`      | Cuberite               | build 445                                    |
| `single_packet` | Factorio               | 2.0.77                                       |

## Timeouts and size limits

### Timeouts

`RconClient` accepts an optional `timeout` in seconds on its communication methods, with `None` disabling the timeout:

| Method                     | Timeout scope                                                  |
|----------------------------|----------------------------------------------------------------|
| `connect`                  | Each underlying connection attempt.                            |
| `authenticate`             | The complete authentication exchange.                          |
| `connect_and_authenticate` | Shared budget for connecting and authenticating.               |
| `execute`                  | The complete command exchange, including all response packets. |

In `connect_and_authenticate`, authentication uses the time remaining after connecting, while connection attempts follow the timeout scope of `connect`. `rconx.execute` similarly shares one `timeout` budget across connection, authentication, and command execution. Receiving additional response packets does not reset an authentication or command timeout.

`rconx.execute_async` and `AsyncRconClient` rely on caller-controlled asyncio timeouts such as `asyncio.wait_for`. Cancellation during authentication or command execution closes the connection before propagating to the caller.

### Size limits

`rconx.execute`, `rconx.execute_async`, and `create` accept the following size-limit options. Full option signatures are defined on `RconClientOptions`, `SyncRconExecuteOptions`, and `AsyncRconExecuteOptions`.

| Option                    | Default                                                                 | Scope                                  |
|---------------------------|-------------------------------------------------------------------------|----------------------------------------|
| `max_send_packet_size`    | 1460 bytes for `minecraft`, 1504 bytes for `cuberite`, otherwise `None` | Each outgoing packet.                  |
| `max_receive_packet_size` | 4 MiB                                                                   | Each incoming packet.                  |
| `max_response_size`       | 4 MiB                                                                   | The accumulated output of one command. |

Packet limits count complete encoded packets including the 4-byte length header. `max_response_size` counts only accumulated command output. Passing `None` disables the corresponding limit, while protocol packet length constraints still apply.

```python
from rconx import RconClient, RconPreset

with RconClient.create(
    '127.0.0.1', 25575,
    preset=RconPreset.minecraft,
    max_response_size=8 * 1024 * 1024,
) as client:
    client.connect_and_authenticate('MY_PASSWORD', timeout=5)
    response = client.execute('list', timeout=5)
```

## Errors and recovery

All rconx exceptions inherit from `RconError`. Operation failures inherit from `RconOperationError`, `RconPacketDecodeError` inherits from `RconProtocolError`, and local state errors raise `RconStateError`.

| Exception                 | Meaning                                                                        |
|---------------------------|--------------------------------------------------------------------------------|
| `RconConnectionError`     | Connection establishment or transport I/O failed.                              |
| `RconTimeoutError`        | An rconx timeout expired, or underlying I/O timed out.                         |
| `RconSizeLimitError`      | A packet or command result exceeded a configured size limit.                   |
| `RconPacketDecodeError`   | A received packet could not be decoded.                                        |
| `RconAuthenticationError` | The server explicitly rejected authentication or authenticated access.         |
| `RconProtocolError`       | A packet or exchange violated the expected RCON protocol behavior.             |
| `RconStateError`          | The operation is invalid for the client's current state, or another call is active. |

Argument validation can raise `TypeError` or `ValueError`. Caller-controlled asyncio timeouts raise the timeout exception of the chosen asyncio utility.

Failure handling on `RconClient` and `AsyncRconClient`:

| Failure                                                                              | Resulting client state                               |
|--------------------------------------------------------------------------------------|------------------------------------------------------|
| A connection attempt fails.                                                          | Disconnected and unauthenticated.                    |
| An `authenticate` or `execute` call fails before starting I/O due to invalid state, invalid input, or an expired timeout. | Existing connection and authentication are preserved. |
| An authentication or command exchange fails after I/O begins.                        | The connection closes and authentication is cleared. |

rconx never automatically reconnects or resends commands, because a command may have already executed on the server before its response was lost. After a communication failure, the same client instance can reconnect and authenticate explicitly:

```python
from rconx import RconConnectionError

try:
    response = client.execute('list')
except RconConnectionError:
    client.connect_and_authenticate('MY_PASSWORD')
```

## Low-level clients

`RawRconClient(host, port)` and `AsyncRawRconClient(host, port)` exchange `Packet` objects directly. The caller is responsible for request IDs, authentication, and multi-packet response collection. Both support explicit `connect` and context managers for closing, and can reconnect after closing or a communication failure.

```python
from rconx import Packet, PacketType, RawRconClient

with RawRconClient('127.0.0.1', 25575) as client:
    client.connect()
    client.send_packet(Packet(1, PacketType.auth, b'MY_PASSWORD'))
    response = client.receive_packet()
    print(response)
```

| Method                                       | Behavior                                                                                         |
|----------------------------------------------|--------------------------------------------------------------------------------------------------|
| `send_packet(packet)`                        | Sends one complete packet.                                                                       |
| `receive_packet()`                           | Receives one complete packet.                                                                    |
| `try_receive_packet(first_byte_timeout=...)` | Receives a complete packet, or returns `None` if no packet starts within the specified interval. |

Once the first byte of a packet arrives, receiving must complete. Any partial-packet failure closes the connection. Returning `None` from `try_receive_packet` indicates only that no packet started during the wait interval, not that a server has finished sending command output.

Synchronous low-level calls take an independent `timeout` per call, while asynchronous calls rely on caller-controlled timeouts. Both accept `max_send_packet_size`, which defaults to `None`, and `max_receive_packet_size`, which defaults to 4 MiB.

For `Connection` and `AsyncConnection` objects delivered by low-level servers, see the [server guide](server.md#low-level-servers).
