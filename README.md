# GossipMesh

Nodes that find out by themselves who is in the cluster and who has died, without a central server. The SWIM protocol in Python and asyncio over UDP, written from the paper.

[![CI](https://github.com/hamzashafqat123/gossipmesh/actions/workflows/ci.yml/badge.svg)](https://github.com/hamzashafqat123/gossipmesh/actions/workflows/ci.yml) [![License: MIT](https://img.shields.io/badge/License-MIT-0e4f4a.svg)](LICENSE)

![Demo page after a kill, a pause and a network split](docs/screenshot.png)

This is an educational implementation, tested with up to 50 nodes. It has not run in production.

Author: Hamza Shafqat · https://hamza-shafqat.pages.dev

**The guarantee:** every live node notices a crash within a [stated bound](docs/DESIGN.md#the-bound), even if all gossip is lost. Once the network is stable, all nodes agree. A live, reachable node that was wrongly suspected, or even declared dead, comes back.

**What nobody can guarantee:** that a healthy node is never declared dead. On a network, slow and dead look the same. The [table below](#how-often-is-it-wrong) shows how often it happens here.

## What it does

- Each node keeps a list of all members: alive, suspect, dead or left.
- Each node pings one other per interval. If there is no answer, it asks three others to try before it suspects anything.
- Changes travel on those same pings, so there is almost no extra traffic.
- A node can join through any member, leave politely, or crash and come back under its old name.
- A demo page runs real local nodes that you can kill, freeze and cut off from each other.

```python
node = await Node.start("web-1", Address("10.0.0.5", 7946), seeds=[Address("10.0.0.4", 7946)])
for member in node.members():
    print(member.name, member.state.name)
await node.leave()
```

## Why it's interesting

- **A bound you can calculate.** Peers are visited in shuffled rounds, not at random, so no one can be overlooked for long. The bound does not rely on gossip arriving.
- **One rule for every conflict.** Claims about a member have a [total order](gossipmesh/rules.py) and a node keeps the highest. Late, repeated and reordered messages cannot leave two nodes with different answers.
- **The protocol does no I/O.** A [simulator](gossipmesh/simulator.py) runs [the same code](gossipmesh/membership.py) as the real node with loss, delay, duplicates, splits and pauses, and repeats any run from its seed.
- **It suspects itself too.** A node whose helpers are silent as well gives suspects more time. A process that was frozen does not blame the others for the time it missed.
- **Real sockets found what the simulator could not.** On Windows, asyncio's default UDP transport stops receiving for good after a datagram hits a closed port, which is what a crashed peer leaves behind. GossipMesh reads its socket directly instead.

## Architecture

```mermaid
flowchart LR
    subgraph node[One node]
        udp[UDP: ping, ack, gossip] <--> core
        tcp[TCP: full state exchange] <--> core
        clock[Timer] --> core["membership.py<br/>protocol, no I/O"]
        core --> rules["rules.py<br/>which claim wins"]
        core --> queue["gossip.py<br/>news to pass on"]
    end
    sim["simulator.py<br/>virtual time and network"] -. drives the same code .-> core
    node <-->|datagrams| peers[Other nodes]
```

[docs/DESIGN.md](docs/DESIGN.md) has the rules for conflicting updates, the bound, a sequence diagram, every failure case and the limits. The decisions are in [docs/adr](docs/adr).

## How I know it works

| Guarantee | Test |
|---|---|
| Crashes are noticed within the bound, all nodes agree in the end | `test_random_schedules`: 96 random lives of clusters with 2 to 16 founding nodes, and 4 with 50, on every test run |
| The bound needs no gossip | `test_the_bound_holds_without_any_gossip`: 2 to 50 nodes, everything but pings switched off |
| Wrongly suspected nodes recover | `test_wrong_suspicions_happen_and_are_taken_back`, and every random schedule |
| Splits heal, restarts work | `test_both_halves_of_a_split_find_each_other_again`, `test_restarting_everyone_at_once` |
| The same with real processes | `test_processes.py` kills, freezes, cuts off and restarts six processes |
| Bad input is harmless | 20,000 damaged messages in `test_wire.py`, garbage on real sockets in `test_node.py` |

**Longer runs.** 1,500 random schedules with up to 20 nodes and 40 more with 50 to 52 nodes ran on the current code without a broken guarantee. In them a crash was noticed 21,733 times, one of them only after 99% of the bound, so the bound is tight. There were 67,525 false suspicions, of which 496 ended in a false death. In the end every running node was alive again on all lists. In a sample I traced, nearly all false deaths came right after a split, a pause or a restart, when a suspicion from before ran out. This is strong evidence, not a proof.

```powershell
gossipmesh simulate --start 1000 --seeds 1500
gossipmesh simulate --start 1000 --seeds 40 --nodes 50
```

**Breaking it on purpose.** `scripts/break_it.py` changes one rule at a time in a copy of the code and runs the tests. All 13 changes were caught:

| Rule changed | Direct tests that failed | Cluster tests that failed |
|---|---|---|
| A node ignores claims about itself | 4 | 22 |
| A refutation does not raise the incarnation | 4 | 22 |
| A worse state wins whatever the incarnation | 6 | 22 |
| Suspects are never declared dead | 3 | 22 |
| Repeated news restarts the clock of a suspicion | 6 | 20 |
| A restarted node ignores its former life | 6 | 14 |
| Dead members are forgotten at once | 3 | 5 |
| Lost members are never contacted again | 1 | 3 |
| Probe targets are random, not in rounds | 1 | 2 |
| Nobody is asked for help before a suspicion | 3 | 0 |
| Deaths heard in a full exchange are believed at once | 1 | 0 |
| The accused is not told first | 1 | 0 |
| Time spent frozen counts against others | 1 | 0 |

The last four make the cluster slower or more nervous, but do not break a guarantee, so only direct tests see them.

No test depends on the speed of the machine. The tests with sockets, processes and the command line passed ten times in a row. Those with sockets and processes also passed twice with every CPU thread busy and the test process frozen for up to 0.8 seconds again and again. The suite also passed on Linux (Ubuntu under WSL, Python 3.14).

## How often is it wrong?

25 healthy nodes for 600 simulated seconds, one ping per node and second:

| Packets lost | Probes that failed | Expected | Wrongly suspected | Wrongly declared dead | The same with 5 nodes |
|---|---|---|---|---|---|
| 0% | 0.00% | 0.00% | 0.00% | 0 | 0 |
| 5% | 0.07% | 0.06% | 0.07% | 0 | 0 |
| 10% | 0.76% | 0.77% | 0.89% | 0 | 0 |
| 20% | 7.10% | 7.41% | 6.44% | 0 | 0 |
| 30% | 22.49% | 22.38% | 14.36% | 0 | 0 |
| 40% | 42.43% | 42.20% | 21.65% | 0 | 0 |
| 50% | 61.30% | 61.80% | 28.55% | 0 | 1 |
| 60% | 77.99% | 77.71% | 35.62% | 0 | 2 |
| 70% | 88.51% | 88.81% | 42.83% | 2 | 3 |

"Expected" is the formula for losing the ping or its answer, and at least one of the four messages on each of the three detours. The measurement follows it closely. "Wrongly suspected" is the average share of list entries that said suspect. Suspicion is cheap: the member objects and nothing happens. A death is what an application would act on. In a cluster of 5 there are fewer helpers and less time to object, so it is less forgiving.

Each row is one run, so zero means "not once in 10 simulated minutes", not "never". Lost packets here are independent. Real networks lose them in bursts, which is worse.

## How fast does it notice?

Simulated, one ping per node and second, 20 crashes per row:

| Nodes | Packets lost | First node, median | All nodes, median | All nodes, worst | Bound |
|---|---|---|---|---|---|
| 5 | 0% | 7.6 s | 8.3 s | 10.0 s | 26 s |
| 5 | 10% | 7.5 s | 7.8 s | 9.6 s | 26 s |
| 10 | 0% | 9.4 s | 10.3 s | 13.0 s | 42 s |
| 10 | 10% | 9.6 s | 10.3 s | 12.6 s | 42 s |
| 25 | 0% | 11.7 s | 13.4 s | 15.2 s | 78 s |
| 25 | 10% | 12.0 s | 13.0 s | 15.6 s | 78 s |
| 50 | 0% | 13.6 s | 16.0 s | 18.5 s | 134 s |
| 50 | 10% | 13.3 s | 15.1 s | 18.3 s | 134 s |

Most of the time is the suspicion timeout, which a live node needs to object. It grows with log(N). Real processes on one laptop (Intel i5-8250U, 4 cores / 8 threads, 8 GB RAM, Windows 11):

7 processes, 20 kills, one ping per second: the first node noticed after 8.2 s (median) and 10.2 s (worst), all nodes after 8.8 s and 10.3 s. The bound is 30 s.

```powershell
python benchmarks\measure.py loss
python benchmarks\measure.py detection
python benchmarks\measure.py processes
```

## Tech stack

Python 3.12 and its standard library, nothing else, for the nodes. FastAPI for the demo page. Tests with pytest, checks with Ruff and mypy (strict).

## API overview

The nodes speak their own small binary format over UDP and TCP on one port. This HTTP API belongs to the demo, with interactive documentation at `/docs`. Errors are `application/problem+json`.

| Method | Path | Purpose |
|---|---|---|
| GET | `/` | Demo page |
| GET | `/api/cluster` | All nodes, what each believes, and detection times |
| POST | `/api/nodes/{name}/{action}` | `kill`, `pause`, `resume`, `leave` or `restart` |
| POST | `/api/split` | Cut off `{"nodes": ["node-1", "node-2"]}` |
| POST | `/api/heal` | Connect both sides again |
| GET | `/api/health` | The demo server is up |

## Run locally

Needs Python 3.12 and nothing else. In PowerShell:

```powershell
py -3.12 -m venv .venv
.venv\Scripts\Activate.ps1
pip install -e ".[dev]"
gossipmesh demo
```

Open http://127.0.0.1:8106. Seven node processes start with it and stop with Ctrl+C.

A cluster by hand, one terminal each:

```powershell
gossipmesh node --name a --bind 127.0.0.1:7946
gossipmesh node --name b --bind 127.0.0.1:7947 --join 127.0.0.1:7946
gossipmesh members 127.0.0.1:7947
```

Set `GOSSIPMESH_KEY` to the same secret of at least 16 characters on every node to have all messages signed.

## Run tests

```powershell
pytest
ruff check .
mypy
```

More schedules, one schedule again, and the check that breaks the code (about 25 minutes):

```powershell
gossipmesh simulate --seeds 200
gossipmesh simulate --start 42 --seeds 1
python scripts\break_it.py
```

## Run with Docker

```
docker compose up --build
docker compose kill delta
docker compose exec alpha gossipmesh members
docker compose up --detach --no-recreate delta
```

The first command starts four nodes in containers of their own, and the demo on http://127.0.0.1:8106. The others, in a second terminal, kill a node, show how `alpha` sees the cluster, and bring the node back.

## Project structure

```
gossipmesh/
├── rules.py         which claim about a member wins
├── membership.py    the protocol: probing, suspicion, gossip, joining, leaving
├── gossip.py        news waiting to be passed on
├── settings.py      timing, and the detection bound
├── wire.py          message format and every check on input
├── node.py          sockets and timer around the protocol
├── simulator.py     virtual cluster, faults, and the judge of the guarantees
├── schedules.py     random lives of clusters
├── cli.py           node, members, simulate, demo
└── demo/            local processes, fault controls, HTTP API and page
tests/               rules, wire format, protocol, simulated clusters, sockets, processes
benchmarks/          measure.py
scripts/             break_it.py
docs/                DESIGN.md, adr/
```

## Known limits

- It can declare a healthy node dead. Do not use it alone to decide who may write to shared data.
- Not tried beyond 50 nodes. The full exchange sends the whole list.
- Names must be unique among live nodes.
- Messages can be signed but are not encrypted, and there is no protection against replayed ones.
- Without a key, anyone who can reach the port can disturb the cluster.
- The pause in the demo blocks the node's event loop. It does not stop the process from outside.

## What I'd add next

- Shorter suspicion when several nodes confirm it, as Lifeguard proposes.
- Application data on each member, such as a role or a service port.
- Exchange of hashes instead of full lists.
- Encryption with key rotation.

## Prior art

I read these for the ideas and the problems, then designed my own structure, format and tests. No code was copied or translated.

- Das, Gupta and Motivala, [SWIM: Scalable Weakly-consistent Infection-style Process Group Membership Protocol](https://www.cs.cornell.edu/projects/Quicksilver/public_pdfs/SWIM.pdf) (2002). The protocol: indirect probes, suspicion, incarnations, piggybacked gossip and probing in rounds. Unlike in the paper, a death here can be refuted, which a healed split needs.
- Dadgar, Phillips and Currey, [Lifeguard: Local Health Awareness for More Accurate Failure Detection](https://arxiv.org/abs/1707.00788) (2017). From it come the "no answer" replies of helpers, self-doubt, and telling a suspect first. Different here: doubt never slows down probing, which [keeps the bound small](docs/adr/0003-constant-probe-rate.md).
- [hashicorp/memberlist](https://github.com/hashicorp/memberlist), the best known implementation. Its issues gave me cases to design for: [dead nodes revived by a full sync](https://github.com/hashicorp/memberlist/issues/312), [restarted nodes that stay dead for others](https://github.com/hashicorp/memberlist/issues/311), [nodes that cannot rejoin after leaving](https://github.com/hashicorp/memberlist/issues/217), [departed members that are never forgotten](https://github.com/hashicorp/memberlist/issues/253) and [absurdly high incarnations](https://github.com/hashicorp/memberlist/pull/359). Different here: every claim carries the full record, so news about a stranger is kept and passed on, and dead members are forgotten by age everywhere at about the same time.
