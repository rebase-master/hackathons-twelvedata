# 0002 Rule lookup: an in-memory index by symbol

**Context.** Hundreds of users hold thousands of rules across the whole market, and a tick must be checked within one second. Scanning every rule per tick, or querying the database per tick, grows with the total number of rules instead of the number that can match.

**Decision.** Keep an in-memory index `symbol → rules on that symbol`, built from the `rules` table at startup and updated after each create or delete commits. A tick, an eval tick or a daily candle for a symbol evaluates only the rules listed under that symbol. The database stays the source of truth; the index is a cache of it.

**Consequence.** The cost of a tick is proportional to the rules on its own symbol. Memory grows with the number of rule–symbol pairs, which is bounded by what users create. The index must be updated only after the database commit, so a failed write never leaves a rule in memory that is not on disk.
