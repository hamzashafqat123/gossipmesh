# Design notes

## Problem

Every node of a cluster should know which others are alive, without a server that keeps the list. Checking everyone all the time costs N² messages, and a network that drops messages makes healthy nodes look dead.

## Approach

SWIM splits the work in two. **Finding failures:** each node pings one member per interval, so the load per node does not grow with the cluster. **Spreading news:** changes ride along on those pings and answers, and reach everyone in about log(N) intervals.

```mermaid
sequenceDiagram
    participant A
    participant H as Helpers (3)
    participant X
    participant C as Everyone else
    A->>X: ping
    Note over A: no answer for 0.3 s
    A->>H: please ping X
    H->>X: ping
    H-->>A: no answer either
    Note over A: end of the interval: X is a suspect
    A->>C: suspect X, incarnation 4 (on pings and answers)
    alt X is alive after all
        C->>X: ping, "you are suspected at 4"
        X-->>C: alive, incarnation 5
        Note over C: 5 beats 4, all clear
    else X crashed
        Note over A,C: each node waits for the suspicion timeout
        A->>C: dead X, incarnation 4
    end
```

## Which update wins

A claim about a member has a state, an incarnation and an address. A node keeps the highest claim it has seen:

1. The higher **incarnation** wins, whatever the states are.
2. At the same incarnation, **left** beats **dead** beats **suspect** beats **alive**.
3. If both are equal, the higher address wins. This only matters for a moment after a restart at a new address.

A live member that hears a claim about itself at its own incarnation or above, and different from what it says, takes that incarnation plus one. Nobody else may raise it. The code is [`rules.py`](../gossipmesh/rules.py).

There is one exception to taking claims as they are: a *death* learned in a full exchange, about a member that seems alive, is taken as a suspicion ([ADR 4](adr/0004-full-exchange.md)).

## The bound

A live node notices a crash after at most

```
2(N - 1) intervals  +  (1 + max_doubt) × suspicion timeout
suspicion timeout = 2 × ceil(log2(N + 1)) intervals
```

It visits all N - 1 peers in each round, in a new order every time. In the worst case a peer comes first in one round and last in the next, so two visits start 2(N - 1) - 1 intervals apart. One more interval for the probe to fail, and then the suspicion runs out. A node that doubts itself waits up to three times as long.

This needs no gossip at all, only the node itself, so packet loss cannot break it. With gossip it is much faster. Three things are not covered:

- Time in which the observing node itself was frozen does not count. Smaller timer delays of the operating system add up.
- If the crashed node had refuted a suspicion just before, that refutation may still be travelling. A node that hears it afterwards starts counting again.
- N is the largest number of members during that time.

## Data model

| Where | What |
|---|---|
| Member | name, address, incarnation, state, since when |
| Suspects | name, since when, how long to wait |
| Round | the members still to visit, in random order |
| Gossip queue | newest record per member, how often it was sent |

Everything is in memory. A restarted node starts empty and gets the list from its seeds.

## What happens when

| Event | Result |
|---|---|
| Process crashes | Suspected, then dead on all nodes within the bound. |
| Process freezes and wakes up | Declared dead meanwhile. Moves its own deadlines, hears about its death and refutes it. |
| Node restarts before anyone noticed | It learns the incarnation of its former life and goes one higher. |
| Node leaves | Tells three members until they confirm. If none hears it, it is found like a crash. |
| Network splits | Each side declares the other dead. The regular visits to dead members join them again. |
| Datagram lost, repeated, late | Covered by helpers, by repeated gossip and by the order of claims. |
| Malformed or unsigned input | Counted and dropped before it is used. |

## Trade-offs

- **Speed against false alarms.** `suspicion_factor` is the dial. At 1, clusters under heavy loss buried healthy nodes in my trials. At 2 it did not happen in the runs shown in the README.
- **Bandwidth.** Each datagram is filled with whatever is waiting, up to 1,200 bytes. Quiet clusters send about 50 bytes per message.
- **A failure detector can be complete or accurate, not both,** on a network without timing guarantees. This one is complete: no crash is missed. Its accuracy is only very good, and it can declare a healthy node dead. Do not use it alone to decide who may write to a disk.

## Limits

- Tested up to 50 nodes. Processing cost and the size of the full exchange grow with N.
- Members come and go one datagram at a time. A mass restart of a large cluster takes many rounds.
- Names must be unique.
- With a key, messages are authentic but not encrypted, and old ones can be replayed. Replays carry old incarnations and lose, but an old refutation can delay a detection.
- Without a key anyone who can send a packet can declare nodes dead or add invented ones. There is no limit on members, so that also costs memory. One forged claim with the highest incarnation buries a name for good.
- Failures of only one direction, or of only some pairs, keep a member flapping between suspect and alive.

## At 100x the size

1. Exchange hashes first and only the differences after that.
2. Shorten the suspicion timeout as independent confirmations come in (Lifeguard).
3. Gossip between probes, so that news does not have to wait for the next ping.
4. Split the cluster into zones that gossip inside and elect a few members to talk across.
