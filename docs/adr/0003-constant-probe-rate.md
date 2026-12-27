# 3. The probe rate never changes, only the patience with suspects

**Context.** A node with a bad network connection suspects healthy members. Lifeguard's answer is a health score that slows down probing and lengthens timeouts on a node that seems to be the problem. Slower probing also delays the discovery of real crashes, in proportion to cluster size.

**Decision.** A node probes one member per interval, always. When a probe fails and not even the helpers reply, the node starts to doubt itself, and each level of doubt gives its suspects one more suspicion timeout to object. A node that was frozen moves its deadlines by the time it lost.

**Alternatives.**
- *Scale the interval too*, as Lifeguard does. Fewer false suspicions are raised, but the bound of `2(N - 1)` intervals would be multiplied by the score.
- *Shorten the timeout as more nodes confirm the suspicion*, Lifeguard's other idea. It would speed up detection in large clusters. It needs the names of the suspecting nodes in the gossip, and I left it out to keep the core small.

**Consequences.** The bound stays a simple sum. A doubtful node still raises false suspicions, which are cheap, but it buries healthy members less often.
