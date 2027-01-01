# Exact Raft proposal outcomes

Replication and successful deterministic application are distinct from
business admission. A prepared key can reject a foreign prepare or commit
without corrupting the log or halting the state machine. The old
`ProposeWait` API is intentionally a barrier; it returns nil for both
accepted and deterministically rejected entries.

`ProposeWaitResult` registers the result waiter under the same mutex as
the log append. When the exact entry is applied at the committed frontier,
its state-machine result is published with the application error (if any).
A rejected semantic command therefore returns its result without a
consensus error. Truncating a conflicting uncommitted suffix completes the
old waiter with supersession, even if another command later uses its index.
Timeout removes only the exact waiter and does not retract a log entry.
Stopping, persistence faults and committed application faults deliver an
error rather than a business result. Buffered one-shot delivery avoids
blocking replication if a caller has already timed out.

`ProposeTxnWait` restricts the operation to prepare, commit or rollback
and requires a typed `ReplicatedTxnResult`; absence of a state machine
or a nontransaction result cannot be interpreted as acceptance. The typed
result reports deterministically accepted or rejected and the rejection
reason. It does not establish cross-group atomicity, remote participant
routing, or linearizable decision reads. After a timeout the caller must
reconcile the original transaction identity rather than infer rejection.

Native controls elect an actual three-node memory-transport quorum,
verify rejected foreign prepare/commit results alongside accepted owner
prepare/commit and duplicate commit, and check all replicas. Local tests
cover zero-timeout single-node success, timeout without leaked waiter,
supersession, application failure, node stop and missing state machine.

Result values are caller-owned. The key-value FSM copies the returned put bytes instead of lending the mutable backing value; the native test mutates the application result and verifies that state remains unchanged.
