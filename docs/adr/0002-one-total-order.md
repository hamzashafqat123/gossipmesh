# 2. One total order for all claims, and no death is final

**Context.** Nodes hear about a member from many sides, late, twice and in any order. They have to end up with the same record. A wrongly buried member also has to be able to come back, because after a network split *everyone* on the other side is wrongly buried.

**Decision.** Claims about a member are ordered by incarnation first, then state (left, dead, suspect, alive), then address. A node keeps the highest claim it has seen. Taking a maximum gives the same result for every order and any number of repetitions. Only a member raises its own incarnation, one above any claim it has to overrule.

**Alternatives.**
- *The paper's rule*, where a confirmed death beats every incarnation. Simple and final, but then a healed split or a restart needs a new name.
- *Timestamps.* They depend on clocks that agree.
- *A random id per process start.* It tells two lives apart, but not which one is newer.

**Consequences.** Coming back after a restart, a split or a false alarm is one mechanism, not three. A restarted node does not need to store anything: the others tell it how far its earlier life got. Two live nodes with the same name overrule each other without end, so names must be unique.
