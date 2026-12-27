"""One node in its own process, controlled over stdin and reporting on stdout, as JSON lines.

Only the test suite and the demo use this. `gossipmesh node` is the plain version.

Commands: {"do": "block", "addresses": ["127.0.0.1:1234"]}, {"do": "freeze"}, {"do": "thaw"},
{"do": "leave"}. End of input stops the process.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
import threading
import time
from typing import Any

from gossipmesh.membership import Change
from gossipmesh.node import Node
from gossipmesh.rules import Address, Record
from gossipmesh.settings import Settings

REPORT_EVERY = 0.25


def report(kind: str, **fields: Any) -> None:
    print(json.dumps({"kind": kind, "at": time.time(), **fields}), flush=True)


def as_json(record: Record) -> dict[str, Any]:
    return {
        "name": record.name,
        "address": str(record.address),
        "incarnation": record.incarnation,
        "state": record.state.name.lower(),
    }


def changed(change: Change) -> None:
    before = change.before.state.name.lower() if change.before else None
    report("change", before=before, cause=change.cause, member=as_json(change.after))


async def run(arguments: argparse.Namespace) -> None:
    node = await Node.start(
        arguments.name,
        Address.parse(arguments.bind),
        seeds=[Address.parse(seed) for seed in arguments.join],
        settings=Settings(
            probe_interval=arguments.probe_interval,
            probe_timeout=arguments.probe_interval * 0.3,
            sync_interval=arguments.probe_interval * 10,
        ),
        on_change=changed,
    )
    node.blocked.update(Address.parse(text) for text in arguments.block)
    report("ready", address=str(node.address))
    loop = asyncio.get_running_loop()
    commands: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
    thaws = threading.Semaphore(0)

    def listen() -> None:
        for line in sys.stdin:
            command = json.loads(line)
            if command["do"] == "thaw":
                thaws.release()
            else:
                loop.call_soon_threadsafe(commands.put_nowait, command)
        os._exit(0)  # the parent is gone, and a frozen loop could not stop by itself

    threading.Thread(target=listen, daemon=True).start()
    while True:
        report("view", probing=node.probing, members=[as_json(r) for r in node.members()])
        try:
            async with asyncio.timeout(REPORT_EVERY):
                command = await commands.get()
        except TimeoutError:
            continue
        match command["do"]:
            case "block":
                node.blocked.clear()
                node.blocked.update(Address.parse(text) for text in command["addresses"])
            case "freeze":
                # Block the whole event loop. The kernel keeps queueing what arrives, exactly
                # as it does for a process that is stopped or starved of CPU.
                thaws.acquire()
            case "leave":
                await node.leave()
                return


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--name", required=True)
    parser.add_argument("--bind", required=True)
    parser.add_argument("--join", action="append", default=[])
    parser.add_argument("--block", action="append", default=[])
    parser.add_argument("--probe-interval", type=float, required=True)
    asyncio.run(run(parser.parse_args()))


if __name__ == "__main__":
    main()
