# Meridian Distributed Transactions: 2PC and Wound-Wait Deadlock Prevention

Meridian implements a local multi-participant 2PC coordinator with Hybrid Logical Clock timestamps and wound-wait components. The diagram describes the successful protocol path. A durable distributed decision log, remote RPC delivery, and lock resolution after an ambiguous outcome are not established by this implementation.

```mermaid
sequenceDiagram
    autonumber
    participant Client as Client Application
    participant Coord as 2PC Coordinator
    participant P1 as Participant Shard 1 (Primary)
    participant P2 as Participant Shard 2 (Secondary)

    Client->>Coord: Begin(Isolation=Snapshot)
    Coord-->>Client: TxnContext (StartTS)
    
    Client->>Coord: Put(KeyA, ValA), Put(KeyB, ValB)
    Note over Coord: Buffer mutations locally
    
    Client->>Coord: Commit()
    
    rect rgb(30, 40, 60)
        Note over Coord,P2: Phase 1: Prepare & Lock Acquisition
        Coord->>P1: Prepare(TxnID, KeyA, ValA, StartTS)
        P1->>P1: Acquire Lock & Write Intent
        P1-->>Coord: Prepared(OK)
        
        Coord->>P2: Prepare(TxnID, KeyB, ValB, StartTS)
        P2->>P2: Acquire Lock & Write Intent
        P2-->>Coord: Prepared(OK)
    end
    
    rect rgb(40, 60, 40)
        Note over Coord,P2: Phase 2: Commit & Intent Resolution
        Coord->>P1: CommitIntent(TxnID, CommitTS)
        P1->>P1: Promote Intent to Visible Version & Release Lock
        P1-->>Coord: Committed(OK)
        
        Coord->>P2: CommitIntent(TxnID, CommitTS)
        P2->>P2: Promote Intent to Visible Version & Release Lock
        P2-->>Coord: Committed(OK)
    end
    
    Coord-->>Client: Transaction Committed (CommitTS)
```

---

## 1. Wound-Wait Deadlock Prevention

Distributed 2PC systems often suffer from distributed deadlocks when transactions acquire locks across shards in varying orders. Meridian uses the **Wound-Wait** algorithm to prevent deadlocks without distributed cycle-detection overhead.

### Priority Rules

Each transaction is assigned a priority based on its Hybrid Logical Clock timestamp at creation ($StartTS$). An older timestamp denotes higher priority.

When transaction $T_{requester}$ attempts to acquire a lock held by transaction $T_{holder}$:

$$\text{Action} = \begin{cases} 
\text{WOUND} & \text{if } StartTS(T_{requester}) < StartTS(T_{holder}) \text{ (Requester is older)} \\
\text{WAIT} & \text{if } StartTS(T_{requester}) \ge StartTS(T_{holder}) \text{ (Requester is younger)}
\end{cases}$$

1. **Wound (Preemption)**: If the requesting transaction is older, it wounds the younger lock holder. The younger holder is marked as wounded and aborts its operation, releasing its locks for the older transaction.
2. **Wait (Passive Queueing)**: If the requesting transaction is younger, it is permitted to wait for the older holder to finish.

### Proof of Deadlock Freedom

1. In any wait relationship $T_{younger} \to T_{older}$, edge directions strictly point from younger transactions to older transactions.
2. A directed cycle $T_1 \to T_2 \to \dots \to T_n \to T_1$ requires:
   $$StartTS(T_1) > StartTS(T_2) > \dots > StartTS(T_n) > StartTS(T_1)$$
3. Since Hybrid Logical Clocks define a strict total order over all timestamps, such a cycle is mathematically impossible. The wait-for graph is strictly acyclic, guaranteeing deadlock freedom.

---

## 2. Distributed Two-Phase Commit (2PC) Protocol

The coordinator manages transaction lifecycles using the following state machine:

### Phase 1: Prepare

1. **Intent Staging**: The coordinator identifies all participant shards involved in the transaction's read and write sets.
2. **Designation of Primary Key**: The lexicographically first buffered write key is designated as the transaction's primary lock. All secondary locks store a reference pointing to the primary key.
3. **Prepare Broadcast**: The coordinator calls participant prewrite handlers sequentially, with the primary participant first.
4. **Lock Acquisition & Validation**: Each participant verifies:
   * No newer committed version exists at a timestamp greater than $StartTS$ (write-write conflict check).
   * The lock is acquired successfully via Wound-Wait.
   * If all checks pass, the shard writes an uncommitted intent record and returns a vote of `Prepared`.

### Phase 2: Commit or Abort

1. **Quorum Agreement**: If all participants return `Prepared`, the coordinator commits the transaction:
   * The coordinator writes a commit record to the primary shard with $CommitTS = \max(StartTS, HLC.Now())$.
   * Once the primary shard commits, the transaction is logically committed.
2. **Secondary Intent Resolution**: The local coordinator calls secondary commit handlers sequentially. It continues through subsequent participants even after a failure and returns an incomplete-commit receipt if any resolution fails.
3. **Rollback on Failure**: If any participant rejects the prepare phase (e.g. Due to conflict or timeout), the coordinator issues `Rollback` RPCs to all participants, removing all staged intents and releasing locks.

---

## 3. Snapshot Isolation and Read Path Semantics

Meridian implements Snapshot Isolation (SI):

* **Read Timestamp**: Transactions read from a consistent snapshot taken at their $StartTS$.
* **Lock-Free Reads**: Reading transactions do not acquire shared read locks. They traverse the MVCC index to locate the newest version where $VersionTS \le ReadTS$.
* **Write Intent Encounters**: An unresolved conflicting intent is currently surfaced by the local storage read as a lock error. Inspecting the primary decision, resolving secondary intents, and waiting safely across remote participants are separate recovery capabilities.

### Incomplete local rollback receipts

Closing or failing a participant's storage engine can make intent removal fail.
The coordinator attempts every known mutation in canonical participant/key
order, preserving failures instead of treating a rejected phase response as
success. A returned `ErrRollbackIncomplete` indicates that at least one
participant lookup or cleanup failed. A prewrite failure returns the original
phase error together with any cleanup failure. The transaction handle remains
aborted and repeated rollback calls report the same unresolved result; it does
not certify that a failed participant has recovered. Successful cleanup of
healthy shards is independent of the failed shard.

The local integration regression prewrites real intents, closes one storage
engine, verifies another remains reachable and its intent is removed, and
checks that a secondary prewrite failure preserves both errors. This is a
local 2PC cleanup receipt, not a durable distributed abort decision or proof
of recovery after an ambiguous primary commit. Durable decision logging and
secondary resolution after commit are separate concerns.

### Incomplete local commit receipts

The primary-commit acknowledgment is the decision boundary for this coordinator. Once it succeeds, the handle remains committed even when a secondary handler fails. A successful `Commit()` return means every attempted secondary handler reported success. A returned `ErrCommitIncomplete` instead means the primary decision succeeded but at least one secondary resolution failed. The joined error names the failing participant, subsequent healthy participants are still attempted, and the handle retains that incomplete receipt on repeated commit or rollback calls. Do not treat this result as an abort or retry the logical transaction with a new identity.

The integration test makes a real secondary WAL segment rollover fail after prewrite, verifies the primary and a later healthy secondary are visible, and verifies the failed secondary remains locked. This does not implement durable recovery decisions or certifiably resolve an ambiguous primary acknowledgment. The receipt is in-memory and a restart requires an explicit recovery protocol.

### Uncertain primary result

If a single-record WAL append encounters an error after attempting a write or its required sync, the returned error carries `ErrWriteOutcomeUnknown`: bytes may already exist on disk. The writer stops further appends until reopened through recovery; successful WAL append followed by an MVCC resolution error is likewise uncertain. A failed successor creation before the new record is attempted is a definite local rejection, not evidence of a new durable decision.

When the coordinator has requested the primary commit and receives an ambiguous error or missing response, it retains the original commit timestamp, leaves the handle in its prepared state, and refuses commit/rollback retries with the same uncertainty. Secondary intents are preserved rather than discarded on a guessed abort. The test injects a lost result after an actual disk-backed primary commit, verifies other intents remain and reopens the primary to confirm the durable value. A separate WAL test loses a sync receipt after a genuine sync and verifies the exact recoverable prefix. This is conservative failure handling, not a durable distributed decision ledger: prepared intents are currently in-memory, and deterministic post-restart resolution still requires a persisted decision/intent protocol. Partial batch atomicity is not claimed.

### Local prepared-intent WAL transitions

The local storage engine writes a version-1 prepare record containing the key, transaction identifier, primary key, timestamps, operation and value after checking ownership and write conflicts, before publishing the MVCC lock. It synchronizes transaction transitions even when ordinary writes use periodic synchronization. Local commit and rollback are separate versioned records tied to a matching prepared owner; replay applies them in original WAL order, validates version and ownership, and rejects malformed transitions. Existing committed PUT/DELETE records remain readable. Unknown prepare-write outcomes conservatively retain the in-memory intent while the WAL writer refuses further uncertain appends until reopen. The restart regression checks a prepared put, delete and rollback, foreign-owner rejection, exact payload/identity/timestamps and no resurrected resolved locks. This is local-disk intent and resolution recovery, not a global transaction-decision query, replicated hard state, cross-partition atomic recovery, or an upgrade-compatible older binary reader for the new record types.


### Local WAL decision lookup and idempotent resolution

The storage engine reconstructs terminal outcomes while replaying versioned
prepare/commit/rollback records. An in-memory index is keyed by the exact
binary key and transaction identifier, not by the latest key version or the
current lock owner. A query distinguishes absent, currently prepared,
committed with its recorded timestamp, rolled back, and locally uncertain
outcomes. The map is rebuilt from the existing WAL schema; no new on-disk
format is introduced by the lookup.

An identical commit retry returns the existing decision without a new WAL
record. A different commit timestamp or an attempt to roll back a committed
decision conflicts; a rolled-back transaction cannot commit. A new prepare
cannot resurrect a terminal owner, even with a later start timestamp.
Newer foreign intents and unrelated keys are not changed by an earlier
owner's retry. Replaying a prepare after a terminal transition for the
same exact identity is an invalid log, rejected instead of silently
resurrecting the transaction.

A possibly durable resolution that returns an error records a conservative
unknown state in the current engine; no conflicting terminal transition is
allowed until recovery establishes the actual log prefix. The local lookup
does not attest remote replicas, acquire a distributed decision, or garbage
collect historical decisions. Its retained memory grows with the number of
distinct resolved key/owner pairs in the WAL. A future compaction scheme
must preserve the original decision or a safe retry-retention contract.

The storage tests exercise restarts, check commit/rollback retries and conflicting
timestamps, verifies unchanged log index and newer foreign ownership, and
reject a deliberately reintroduced terminal owner. A real closed-WAL write failure
verifies conservative unknown status and restart reconciliation to the actual
prepared prefix. The coordinator fixture
uses a synthetic lost-result seam following a real primary disk commit,
reopens the primary, reads its exact decision and explicitly resolves the
other prepared participant using the recovered timestamp. It does not claim
automatic coordinator failover or replicated two-phase commit recovery.


### Explicit coordinator reconciliation

A retained transaction handle exposes `ResolveCommit` after an ambiguous primary response or an incomplete secondary commit. Before the primary request, the coordinator freezes the ordered, prepared key cohort. For an ambiguous outcome it resolves the primary route again and queries the exact transaction/key decision. A committed decision must carry the original timestamp; absence, an unresolved prepare, a conflicting timestamp, or an unavailable route is not proof of a terminal decision. A durable primary rollback permits cleanup of the original secondary cohort. Once commit is authoritative, repair visits each original secondary independently, resolves current routing, and retries its exact owner and commit timestamp. A failed route or secondary leaves an explicit incomplete result while later keys can complete. An identical terminal storage retry does not append another decision. The API is idempotent with a retained handle and local authoritative storage, not automatic reconstruct-from-lost-coordinator recovery or a replicated consensus/hard-state protocol.
