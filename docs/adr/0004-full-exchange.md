# 4. A full exchange that also visits the dead, and believes no deaths

**Context.** Gossip stops after about log(N) sends, so some nodes may miss an update. After a split neither side pings the other any more, because both think the other is dead. Without something extra they stay apart for ever.

**Decision.** Now and then each node exchanges its whole list over TCP with one live member and with one dead member or seed. A successful contact with a "dead" one joins the two halves again.

Each half then learns that the other had declared it dead. A death heard this way about a member that seems alive is taken as a suspicion. The member hears of it, refutes it, and nobody else has to act.

Dead and departed members are remembered for a day, with their age sent along, so all nodes forget them at about the same time.

**Alternatives.**
- *Take deaths as they are.* For a moment both halves would bury each other and themselves. The cluster recovers, but every application sees all members disappear.
- *Send differences or hashes.* Saves traffic in large clusters. The list of 50 members is about 1.5 KB, so not worth it here.
- *Forget the dead at once.* A node that missed the news would bring them back again and again. memberlist has [reports of exactly this](https://github.com/hashicorp/memberlist/issues/312).

**Consequences.** Healing takes about one exchange interval plus a few rounds of gossip. A split longer than `forget_after` only heals through seeds.
