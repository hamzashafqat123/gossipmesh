"""gossipmesh node | members | simulate | demo"""

from __future__ import annotations

import argparse
import asyncio
import os
import signal
import sys
import time
from collections.abc import Sequence

from gossipmesh.membership import Change
from gossipmesh.node import Node, own_ip, query
from gossipmesh.rules import Address, Record
from gossipmesh.schedules import run_schedule
from gossipmesh.settings import Settings
from gossipmesh.simulator import Violation


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="gossipmesh", description="Cluster membership without a central server."
    )
    commands = parser.add_subparsers(required=True, metavar="command")

    node = commands.add_parser("node", help="run one node until it is stopped")
    node.add_argument("--name", required=True)
    node.add_argument("--bind", default="127.0.0.1:7946", help="default: %(default)s")
    node.add_argument("--advertise", help="address for the others, or 'auto' for this host's IP")
    node.add_argument("--join", action="append", default=[], metavar="HOST:PORT")
    node.add_argument("--probe-interval", type=float, default=Settings().probe_interval)
    node.set_defaults(run=run_node)

    members = commands.add_parser("members", help="ask a node who is in the cluster")
    members.add_argument("address", nargs="?", default="127.0.0.1:7946")
    members.set_defaults(run=run_members)

    simulate = commands.add_parser("simulate", help="run random schedules on simulated time")
    simulate.add_argument("--start", type=int, default=0, help="first seed")
    simulate.add_argument("--seeds", type=int, default=100, help="how many")
    simulate.add_argument("--nodes", type=int, help="cluster size, instead of a random one")
    simulate.set_defaults(run=run_simulate)

    demo = commands.add_parser("demo", help="start local nodes and the demo page")
    demo.add_argument("--host", default=os.environ.get("GOSSIPMESH_DEMO_HOST", "127.0.0.1"))
    demo.add_argument("--port", type=int, default=8106)
    demo.set_defaults(run=run_demo)

    arguments = parser.parse_args(argv)
    try:
        return int(arguments.run(arguments))
    except asyncio.IncompleteReadError:
        print("gossipmesh: refused; do both sides have the same GOSSIPMESH_KEY?", file=sys.stderr)
        return 1
    except (ValueError, OSError) as error:  # a timeout is an OSError
        print(f"gossipmesh: {error or type(error).__name__}", file=sys.stderr)
        return 1


def shared_key() -> bytes | None:
    """From the environment, because arguments show up in process lists."""
    text = os.environ.get("GOSSIPMESH_KEY", "")
    return text.encode() if text else None


def describe(record: Record) -> str:
    state = record.state.name.lower()
    return f"{record.name:20} {record.address!s:24} {state:8} {record.incarnation}"


def run_node(arguments: argparse.Namespace) -> int:
    bind = Address.parse(arguments.bind)
    advertise = None
    if arguments.advertise == "auto":
        advertise = Address(own_ip(), bind.port)
    elif arguments.advertise:
        advertise = Address.parse(arguments.advertise)
    settings = Settings(
        probe_interval=arguments.probe_interval,
        probe_timeout=arguments.probe_interval * 0.3,
        sync_interval=arguments.probe_interval * 10,
        key=shared_key(),
    )

    def show(change: Change) -> None:
        clock = time.strftime("%H:%M:%S")
        print(f"{clock} {describe(change.after)} ({change.cause})", flush=True)

    async def serve() -> None:
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for number in (signal.SIGINT, signal.SIGTERM):
            signal.signal(number, lambda *_: loop.call_soon_threadsafe(stop.set))
        node = await Node.start(
            arguments.name,
            bind,
            advertise=advertise,
            seeds=[Address.parse(seed) for seed in arguments.join],
            settings=settings,
            on_change=show,
        )
        print(f"{node.name} listens on {node.address}", flush=True)
        await stop.wait()
        await node.leave()
        print(f"{node.name} left the cluster", flush=True)

    asyncio.run(serve())
    return 0


def run_members(arguments: argparse.Namespace) -> int:
    updates = asyncio.run(query(Address.parse(arguments.address), shared_key()))
    for update in sorted(updates, key=lambda update: update.record.name):
        print(describe(update.record))
    return 0


def run_simulate(arguments: argparse.Namespace) -> int:
    started = time.monotonic()
    outcomes = []
    broken = 0
    for seed in range(arguments.start, arguments.start + arguments.seeds):
        try:
            outcomes.append(run_schedule(seed, arguments.nodes))
        except Violation as violation:
            broken += 1
            print(f"seed {seed}: {violation}", file=sys.stderr, flush=True)
    faults = sum(len(outcome.faults) for outcome in outcomes)
    print(f"{arguments.seeds} schedules, {broken} broken, {time.monotonic() - started:.0f} s")
    if outcomes:
        print(f"{faults} faults, largest cluster {max(o.nodes for o in outcomes)} nodes")
        print(
            f"{sum(o.detections for o in outcomes)} times a node noticed a crash, "
            f"at most {max(o.slowest_detection for o in outcomes):.0%} of the bound"
        )
        print(
            f"{sum(o.false_suspicions for o in outcomes)} false suspicions, "
            f"{sum(o.false_deaths for o in outcomes)} of them ended in a false death; "
            "every node recovered"
        )
    return 1 if broken else 0


def run_demo(arguments: argparse.Namespace) -> int:
    try:
        import uvicorn

        from gossipmesh.demo.app import create_app
    except ImportError:
        print('gossipmesh: the demo needs: pip install -e ".[demo]"', file=sys.stderr)
        return 1
    print(f"Starting nodes. Then open http://{arguments.host}:{arguments.port}", flush=True)
    uvicorn.run(create_app(), host=arguments.host, port=arguments.port, log_level="warning")
    return 0


if __name__ == "__main__":
    sys.exit(main())
