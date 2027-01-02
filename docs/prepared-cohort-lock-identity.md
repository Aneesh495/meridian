# Prepared-cohort lock identity

A quorum-backed query of a prepared owner/key alone is insufficient: two locks may reuse an owner identifier while binding different primary keys or start timestamps, or reject the proposed commit timestamp because of a higher minimum. Authorizing the primary in this case can create an irreversible but incomplete decision.

The typed Raft decision query now returns an immutable copy of the prepared lock identity (primary key, start timestamp and minimum commit timestamp). The FSM retains this identity when committing or rolling back a matching prepared lock, including in its versioned snapshot; an idempotent rollback does not discard previously retained metadata. Legacy terminal snapshots without the optional identity remain readable. These fields are evidence of the applied prepare, not external authorization.

Before requesting an initial primary commit, the coordinator verifies that the primary lock identifies itself, that the requested timestamp meets its minimum, and that every quorum-observed secondary is prepared for the same primary and start timestamp and accepts that same timestamp. A mismatched participant stops the primary proposal; no value becomes visible through this operation. During recovery of a terminal primary, observe each secondary's state before submitting resolution and refuse a conflicting prepared identity. A legacy committed primary lacking a start identity cannot authorize a new secondary commit. An already terminal same-owner/key resolution still uses the FSM's idempotent decision check. A rollback fence from an absent primary can lack prepare metadata; it can authorize owner/key rollback but may not override a mismatched primary lock.

The native regression uses two genuine three-replica local Raft groups and varies the secondary's primary lock, start timestamp, or minimum commit timestamp. The previous implementation incorrectly committed the primary in all three cases, even making unrelated secondary data visible for the first two. The recovery control also reconstructs a terminal primary and preserves its prepare identity through snapshot/restore and immutable query readback.

This is a preflight and reconciliation identity fence. It does not establish globally serializable distributed commit, prevent a separate caller from racing an unauthorized standalone participant rollback, or implement network routing between remote leaders.


## Atomic primary-shard admission

A read barrier is not a reservation. While the coordinator waits for
another shard's prepare query, a same-shard participant can be rolled
back after its own successful preflight read. Committing the primary
key alone would then publish a value even though its local participant
has an incompatible terminal decision. The initial primary proposal
now includes every saved key routed to the primary shard. The existing
typed FSM validates all those keys in one Raft log apply before changing
any value or lock. A conflicting local rollback therefore rejects the
entire proposal; the primary remains prepared, and the recovery receipt
does not authorize remote resolution.

The regression uses two three-replica groups: block the remote query
quorum, wait for the two local read barriers, replicate the intervening
local rollback, and restore the remote quorum. The previous version
could commit the primary despite the terminal rollback. A normal
multi-group commit and repeated recovery continue to succeed. This
improves the atomicity of the initial *local* cohort; it does not reserve
a remote participant or close the analogous cross-group race. Legacy
single-key terminal primary recovery remains an explicitly separate
path.
