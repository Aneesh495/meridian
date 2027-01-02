# Replicated transaction transitions in one Raft group

The local storage participant has a separate durable intent/decision WAL.
This consensus FSM milestone is deliberately scoped to a deterministic
in-memory application state machine reconstructed from the Raft stable
log, snapshot, and committed suffix. The existing prewrite, commit and
rollback encodings are reused for one group's log entries. The local Multi-Raft coordinator now validates each participant cohort;
cross-group coordinator recovery, MVCC snapshot reads and actual remote
peer support remain separate work.

A prepare validates the complete key set before publishing any intents;
a matching repeat is idempotent. Values remain invisible until the
entire commit request validates its owner and timestamp. A terminal
commit records the original timestamp; conflicting repeats and stale
prepares are rejected. Rollback removes only the exact owner's intent,
and cannot undo an irrevocable commit. Ordinary KV writes cannot bypass
a prepared key. Business rejection is an application result rather
than a fatal state-machine error.

`ProposeWait` means a Raft entry committed and applied, not that a
business mutation was accepted. `QueryTxnDecision` reports the local
applied identity and timestamp; the caller must establish the correct
Raft read/apply barrier. The caller-facing `ProposeTxnWait` returns the actual typed FSM result,
not merely successful log application.

The versioned snapshot stores sorted byte-key records, active intents
and terminal decisions, not JSON string keys for arbitrary binary
identifiers. Legacy flat KV snapshots remain readable. Restore validates
duplicates and terminal/prepared conflicts before replacing state.
Committed values, prepared ownership and terminal results are rebuilt
through stable snapshot plus suffix replay. Terminal decision retention
is presently unbounded; safe reclamation requires an external watermark.

Native tests exercise three real Raft nodes over the existing in-memory
RPC transport, a persistent node restart with snapshot and committed
suffix, two-key atomic preflight, a conflicting owner/timestamp, binary
snapshot keys and malformed wire counts. They do not establish remote
transport or production distributed 2PC correctness.

## Local transaction admission through Multi-Raft

A single-key asynchronous proposal does not validate the rest of a
transaction payload and cannot report semantic success. The coordinator
rejects transaction operations on that route. Its explicit
`ProposeTxnWait(shard, op, bytes, timeout)` freezes the input, decodes and
checks canonical coverage of the full cohort, and validates each mutation
or resolution key against one routing-table view. Every key must map to
exactly one range owned by that shard. A prepare's primary pointer may
identify another shard, because the receiver is only preparing local
mutations. A missing or ambiguous mapping is rejected before append.

The routing check scans the current range table for each of the k keys,
requiring O(k r) time for r partitions and O(k + payload bytes) temporary
storage. The existing static partition configuration must not change
ownership while a proposal is outstanding: this does not implement live
migration fencing or remote forwarding. Once a locally hosted group is
selected, the typed Raft waiter establishes the exact deterministic
business outcome. A false Accepted result is not an error in consensus;
a timeout is not a rejection and does not cancel the entry. Retrying the
same prepared cohort and commit timestamp is safe under the FSM's
existing idempotency rules. A local decision query after an applied
barrier can inspect the recorded outcome; no remote or cross-group
linearizable read is provided here.

The native regression first exercises the old generic route, which
replicated a foreign range's prepared intent. The typed route tests
preflight rejection, foreign-owner conflict, three replica commit and
rollback, quorum loss with ambiguous completion and identical retry.

## Immutable identity within a local commit cohort

Owner equality alone does not identify an atomic prepare cohort. The replicated
commit preflight also requires each unresolved intent and each known terminal
prepare identity to agree on its primary key and start timestamp. Individual
minimum commit timestamps may differ; the chosen commit timestamp must meet
each key's own minimum. The preflight completes over every supplied key before
publishing any values, so a conflicting cohort leaves all unresolved intents
untouched. A previously committed key keeps its irrevocable decision.

A legacy terminal row may lack prepare identity. It can confirm its own exact
commit retry but cannot authorize publication of another unresolved intent in
the same request. No identity is inferred from the commit time. Known terminal
identities remain subject to the same primary/start agreement. This check adds
linear work in the requested key count, with byte-key comparison and no extra
cross-group round trip; it is not a proof of inter-group decision authority or
a solution to the remote participant rollback race.

Native regressions construct separate prepares sharing an owner but differing
in primary or start timestamp, repeat the mismatch with an already-committed
key restored from a snapshot, and exercise a legacy terminal row with missing
identity. A positive pair shares primary/start while having different per-key
minimum timestamps and permits an exact terminal retry.
