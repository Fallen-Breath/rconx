# rconx

[![License](https://img.shields.io/badge/license-LGPL--3.0--only-blue.svg)](https://github.com/Fallen-Breath/rconx/blob/master/LICENSE)
[![PyPI](https://img.shields.io/pypi/v/rconx.svg)](https://pypi.org/project/rconx/)
[![Python](https://img.shields.io/badge/python-3.8%2B-blue.svg)](#installation)

rconx is a Python library for communicating with TCP servers that use the [Source RCON](https://developer.valvesoftware.com/wiki/Source_RCON_Protocol) packet format. It provides synchronous and asynchronous clients, servers for exposing application commands over RCON, low-level packet APIs, and a command-line interface.

High-level clients collect command results using selectable presets, with tested support across SRCDS games, Minecraft (vanilla, CraftBukkit, Paper, and Folia), Cuberite, Factorio, and Project Zomboid. See the [client guide](https://github.com/Fallen-Breath/rconx/blob/master/docs/client.md#server-compatibility) for tested server versions.

## Installation

rconx supports Python 3.8 and later, with best-effort compatibility for Python 3.6 and 3.7. The examples below use Python 3.8 or later.

rconx is available on [PyPI](https://pypi.org/project/rconx/):

```sh
python -m pip install rconx
```

## Quick start

These examples execute `list` on a Minecraft server with RCON enabled.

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

### CLI

The `rconx` console command can be installed with pip:

```sh
python -m pip install "rconx[cli]"
```

For pipx, uv, and temporary invocation, see the [command-line guide](https://github.com/Fallen-Breath/rconx/blob/master/docs/cli.md#installation-and-invocation).

This example executes `list` using the default `minecraft` preset and reads the password from `RCONX_PASSWORD`:

```sh
RCONX_PASSWORD='MY_PASSWORD' rconx 127.0.0.1:25575 list
```

## Documentation

- The [client guide](https://github.com/Fallen-Breath/rconx/blob/master/docs/client.md) covers one-shot execution, reusable clients, presets, tested server compatibility, timeouts, error handling, and low-level clients.
- The [server guide](https://github.com/Fallen-Breath/rconx/blob/master/docs/server.md) covers authentication and command callbacks, server lifecycle, resource controls, logging, and low-level servers.
- The [command-line guide](https://github.com/Fallen-Breath/rconx/blob/master/docs/cli.md) covers installation, command execution, authentication sources, interactive mode, and output handling.

Application code should import public APIs directly from the top-level `rconx` package. Internal submodules such as `rconx.client` are not covered by the public API stability guarantee.

## License

rconx is licensed under [LGPL-3.0-only](https://github.com/Fallen-Breath/rconx/blob/master/LICENSE).
