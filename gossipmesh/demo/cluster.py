"""Starts node processes, does bad things to them, and times how long the others take to notice."""

from __future__ import annotations

import itertools
import json
import subprocess
import sys
import threading
import time
from collections import deque
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from typing import Any

from gossipmesh.settings import Settings

START_TIMEOUT = 60.0
GONE = frozenset({"dead", "left"})


class ClusterError(Exception):
    """The request does not fit the current state of the cluster."""


@dataclass
class Worker:
    name: str
    process: subprocess.Popen[str]
    status: str = "starting"
    """starting, running, paused, stopped"""
    address: str = ""
    probing: str | None = None
    states: dict[str, tuple[str, int, float]] = field(default_factory=dict)
    """What this node holds about others: state, incarnation, and since when."""
    incarnation: int = 0
    ready: threading.Event = field(default_factory=threading.Event)

    @property
    def up(self) -> bool:
        return self.status in ("running", "paused")

    def tell(self, **command: Any) -> None:
        assert self.process.stdin
        self.process.stdin.write(json.dumps(command) + "\n")
        self.process.stdin.flush()


@dataclass
class Incident:
    """Something that was done to the cluster, and when each node had the right picture of it."""

    number: int
    what: str
    at: float
    gone: dict[str, frozenset[str]]
    """Per watching node: the members it should stop counting on."""
    present: dict[str, frozenset[str]]
    """Per watching node: the members it should see alive."""
    bound: float | None = None
    noticed: dict[str, float] = field(default_factory=dict)
    overtaken: bool = False

    @property
    def watchers(self) -> set[str]:
        return self.gone.keys() | self.present.keys()

    @property
    def open(self) -> bool:
        return not self.overtaken and self.watchers != self.noticed.keys()

    def concerns(self, name: str) -> bool:
        return any(name in names for names in (*self.gone.values(), *self.present.values()))

    def look(self, worker: Worker) -> None:
        """Note the time if this node's picture is right now."""
        since = [self.at]
        for name in self.gone.get(worker.name, ()):
            state, _, at = worker.states.get(name, ("unknown", 0, 0.0))
            if state not in GONE:
                return
            since.append(at)
        for name in self.present.get(worker.name, ()):
            state, _, at = worker.states.get(name, ("unknown", 0, 0.0))
            if state != "alive":
                return
            since.append(at)
        self.noticed.setdefault(worker.name, max(since) - self.at)


class LocalCluster:
    """Every node is an operating system process. Methods may be called from any thread."""

    def __init__(self, size: int, probe_interval: float = 0.5) -> None:
        self.settings = Settings(
            probe_interval=probe_interval,
            probe_timeout=probe_interval * 0.3,
            sync_interval=probe_interval * 10,
        )
        self.names = [f"node-{number}" for number in range(1, size + 1)]
        self.workers: dict[str, Worker] = {}
        self.incidents: deque[Incident] = deque(maxlen=50)
        self.changes: deque[dict[str, Any]] = deque(maxlen=200)
        self._side: frozenset[str] = frozenset()  # names on the smaller side of a split
        self._numbers = itertools.count(1)
        self._lock = threading.RLock()
        self._news = threading.Condition(self._lock)

    # Life cycle

    def start(self) -> None:
        try:
            for name in self.names:
                self._launch(name)
        except BaseException:
            self.close()
            raise

    def close(self) -> None:
        with self._lock:
            workers = list(self.workers.values())
            for worker in workers:
                worker.status = "stopped"
        for worker in workers:
            worker.process.kill()
        for worker in workers:
            worker.process.wait()

    def _launch(self, name: str) -> None:
        with self._lock:
            earlier = self.workers.get(name)
            if earlier and earlier.status != "stopped":
                raise ClusterError(f"{name} is already running")
            seeds = [w.address for w in self.workers.values() if w.up and w.name != name]
            command = [sys.executable, "-m", "gossipmesh.demo.worker", "--name", name]
            command += ["--bind", earlier.address if earlier else "127.0.0.1:0"]
            command += ["--probe-interval", str(self.settings.probe_interval)]
            for seed in seeds:
                command += ["--join", seed]
            for address in self._other_side(name):
                command += ["--block", address]
            process = subprocess.Popen(
                command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, encoding="utf-8"
            )
            worker = Worker(name, process, address=earlier.address if earlier else "")
            self.workers[name] = worker
            threading.Thread(target=self._listen, args=(worker,), daemon=True).start()
        if not worker.ready.wait(START_TIMEOUT) or worker.status == "stopped":
            process.kill()
            raise ClusterError(f"{name} did not start")

    def _listen(self, worker: Worker) -> None:
        assert worker.process.stdout
        for line in worker.process.stdout:
            message = json.loads(line)
            with self._news:
                self._hear(worker, message)
                self._news.notify_all()
        worker.process.wait()
        with self._news:
            worker.status = "stopped"
            self._forget_watcher(worker.name)
            self._news.notify_all()
        worker.ready.set()

    def _hear(self, worker: Worker, message: dict[str, Any]) -> None:
        match message["kind"]:
            case "ready":
                worker.address = message["address"]
                worker.status = "running"
                worker.ready.set()
            case "view":
                worker.probing = message["probing"]
                own = next(m for m in message["members"] if m["name"] == worker.name)
                worker.incarnation = own["incarnation"]
            case "change":
                member = message["member"]
                worker.states[member["name"]] = (
                    member["state"],
                    member["incarnation"],
                    message["at"],
                )
                self.changes.append(
                    {
                        "at": message["at"],
                        "node": worker.name,
                        "member": member["name"],
                        "before": message["before"],
                        "after": member["state"],
                        "incarnation": member["incarnation"],
                        "cause": message["cause"],
                    }
                )
        for incident in self.incidents:
            if incident.open and worker.name in incident.watchers:
                incident.look(worker)

    # Controls

    def kill(self, name: str) -> None:
        with self._lock:
            worker = self._require(name, "running", "paused")
            worker.status = "stopped"
            worker.process.kill()
            worker.process.wait()
            self._forget_watcher(name)
            self._gone(f"killed {name}", name)

    def pause(self, name: str) -> None:
        with self._lock:
            worker = self._require(name, "running")
            worker.tell(do="freeze")
            worker.status = "paused"
            self._forget_watcher(name)
            self._gone(f"paused {name}", name)

    def resume(self, name: str) -> None:
        with self._lock:
            worker = self._require(name, "paused")
            worker.tell(do="thaw")
            worker.status = "running"
            self._back(f"resumed {name}", name)

    def leave(self, name: str) -> None:
        with self._lock:
            worker = self._require(name, "running")
            worker.tell(do="leave")
            self._forget_watcher(name)
            self._gone(f"{name} left", name)

    def restart(self, name: str) -> None:
        with self._lock:
            self._require(name, "stopped")
            self.workers[name].process.wait()
        at = time.time()
        self._launch(name)
        with self._lock:
            self._back(f"restarted {name}", name, at)

    def split(self, names: Iterable[str]) -> None:
        side = frozenset(names)
        with self._lock:
            unknown = side - set(self.names)
            if unknown or not side or side == set(self.names):
                raise ClusterError("name some of the nodes, but not all of them")
            self._side = side
            self._tell_sides()
            up = self._watching()
            self._begin(
                "split: " + " ".join(sorted(side)) + " cut off",
                gone={n: frozenset(m for m in up if (m in side) != (n in side)) for n in up},
                bound=True,
            )

    def heal(self) -> None:
        with self._lock:
            if not self._side:
                raise ClusterError("the network is not split")
            self._side = frozenset()
            self._tell_sides()
            up = self._watching()
            self._begin("network healed", present={n: frozenset(up) - {n} for n in up})

    # Watching

    def wait_for(self, condition: Callable[[], bool], timeout: float) -> bool:
        with self._news:
            return self._news.wait_for(condition, timeout)

    def agreed(self) -> bool:
        """Whether every running node sees all running nodes alive and all others gone."""
        with self._lock:
            up = set(self._watching())
            for name in up:
                states = {
                    other: state for other, (state, _, _) in self.workers[name].states.items()
                }
                if any(states.get(other) != "alive" for other in up - {name}):
                    return False
                if any(state not in GONE for other, state in states.items() if other not in up):
                    return False
            return True

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "now": time.time(),
                "probe_interval": self.settings.probe_interval,
                "bound": self.settings.detection_bound(len(self.names)),
                "split": sorted(self._side),
                "agreed": self.agreed(),
                "nodes": [
                    {
                        "name": worker.name,
                        "status": worker.status,
                        "address": worker.address,
                        "pid": worker.process.pid,
                        "incarnation": worker.incarnation,
                        "probing": worker.probing if worker.status == "running" else None,
                        "sees": {name: state for name, (state, _, _) in worker.states.items()},
                    }
                    for worker in self.workers.values()
                ],
                "incidents": [
                    {
                        "number": incident.number,
                        "what": incident.what,
                        "at": incident.at,
                        "bound": incident.bound,
                        "watchers": len(incident.watchers),
                        "noticed": dict(sorted(incident.noticed.items(), key=lambda i: i[1])),
                        "overtaken": incident.overtaken,
                        "open": incident.open,
                    }
                    for incident in reversed(self.incidents)
                ],
                "changes": list(self.changes)[:-31:-1],
            }

    # Bookkeeping

    def _require(self, name: str, *statuses: str) -> Worker:
        worker = self.workers.get(name)
        if worker is None:
            raise KeyError(name)
        if worker.status not in statuses:
            raise ClusterError(f"{name} is {worker.status}")
        return worker

    def _watching(self) -> list[str]:
        return [worker.name for worker in self.workers.values() if worker.status == "running"]

    def _other_side(self, name: str) -> list[str]:
        if not self._side:
            return []
        inside = name in self._side
        others = (w for w in self.workers.values() if (w.name in self._side) != inside)
        return [worker.address for worker in others if worker.address]

    def _tell_sides(self) -> None:
        for worker in self.workers.values():
            if worker.up:
                worker.tell(do="block", addresses=self._other_side(worker.name))

    def _gone(self, what: str, name: str) -> None:
        watchers = [other for other in self._watching() if other != name]
        self._begin(what, gone={w: frozenset({name}) for w in watchers}, about=name, bound=True)

    def _back(self, what: str, name: str, at: float | None = None) -> None:
        """Everyone on the same side should see it alive, and it should see all of them."""
        side = [n for n in self._watching() if (n in self._side) == (name in self._side)]
        present = {other: frozenset({name}) for other in side if other != name}
        present[name] = frozenset(side) - {name}
        self._begin(what, present=present, about=name, at=at)

    def _begin(
        self,
        what: str,
        *,
        gone: dict[str, frozenset[str]] | None = None,
        present: dict[str, frozenset[str]] | None = None,
        about: str | None = None,
        bound: bool = False,
        at: float | None = None,
    ) -> None:
        for earlier in self.incidents:
            if earlier.open and (about is None or earlier.concerns(about)):
                earlier.overtaken = True
        incident = Incident(
            next(self._numbers),
            what,
            at or time.time(),
            gone or {},
            present or {},
            self.settings.detection_bound(len(self.names)) if bound else None,
        )
        self.incidents.append(incident)
        for name in incident.watchers:
            incident.look(self.workers[name])

    def _forget_watcher(self, name: str) -> None:
        """A node that is gone or frozen will not notice anything any more."""
        for incident in self.incidents:
            if incident.open:
                incident.gone.pop(name, None)
                incident.present.pop(name, None)
                incident.noticed.pop(name, None)
