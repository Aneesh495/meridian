# Replicated transaction transitions in one Raft group

The local storage participant has a separate durable intent/decision WAL.
This consensus FSM milestone is deliberately scoped to a deterministic
in-memory application state machine reconstructed from the Raft stable
log, snapshot, and committed suffix. The existing prewrite, commit and
rollback encodings are reused for one group's log entries. External
transaction routing, cross-group coordinator recovery, MVCC snapshot
reads, and actual remote peer support are not introduced here.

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
Raft read/apply barrier. A caller-facing transaction-result proposal
API and routing remain follow-up work.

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
