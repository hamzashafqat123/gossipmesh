# 1. The protocol does no I/O

**Context.** The interesting failures of a membership protocol need bad timing: an update that arrives after the one that replaced it, a node that freezes while others judge it, a restart in the middle of a split. Tests on real sockets almost never produce these, and cannot repeat them.

**Decision.** `Membership` is a plain object. Time, a random number generator and a two-method network are passed in. It asks to be called again at a certain time and never waits itself. The real node (`node.py`) and the simulator (`simulator.py`) both drive this one class, and the simulator sends real encoded bytes, so the wire format is exercised as well.

**Alternatives.**
- *Coroutines with a fake clock.* Reads more naturally, but the order in which tasks run becomes part of the behaviour, and an exact replay depends on event loop details.
- *Only tests with real processes.* Kept for what the simulator cannot show, such as sockets and process kills. Far too slow and too tame for the rest.

**Consequences.** A broken promise comes with a seed that replays it. The simulator found a lot, but not everything: on Windows, asyncio's default UDP transport stops receiving once a peer's port is closed. Only the test on real sockets showed that.
