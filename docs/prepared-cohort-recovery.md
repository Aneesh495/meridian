# Durable prepared-cohort recovery

The caller first prepares every participant using the existing typed local
Multi-Raft routes. Before requesting the primary commit, it records the
exact owner, primary shard/key, commit timestamp and unique secondary
shard/keys with WritePreparedCommitIntent. The descriptor freezes the
cohort, not the truth of any prepare or decision. The versioned canonical
JSON envelope hashes the payload, bounds file size and uses fsynced
same-directory creation plus an atomic no-replace link and directory sync.
Repeating identical bytes is idempotent; a competing intent cannot replace
the recorded timestamp or keys. The checksum detects corruption, not a
malicious writer with access to the file.

CommitPrepared may request the recorded primary commit only after quorum
decision reads observe matching preparation on every recorded participant. A descriptor, absence or unavailable participant cannot authorize it. These checks assume one owner-controlled transaction decision; they are not a distributed lock against another independent decision writer. RecoverPreparedCommit does
not initiate a primary commit: it only reconciles a terminal primary read.
After a proposal, query the primary by a read-only replicated command,
never infer abort or commit from a timeout, missing or prepared state.
A committed primary must carry the exact recorded timestamp; only then
can secondaries commit. A quorum-observed rollback fences secondary
rollback. Each typed secondary receipt is independently resolved, with
pending keys reported separately and no claim of full success on partial
progress. Calls use one bounded deadline and never change the journal.

The native fixture operates two real three-replica Raft groups, isolates one group's quorum after prepare and proves it cannot authorize a commit,
then simulates controller loss immediately after a primary commit, isolates the
secondary again and later
reconstructs a controller from the saved descriptor. It checks repeat
idempotency, exact terminal timestamp and final visible values, corrupted
or changed intent, wrong routing and rollback reconciliation. Replica
schedulers remain active: this is controller-handle recovery from durable
local metadata, not an OS power-loss experiment or automatic cross-host
coordinator recovery. Static local routing remains required; remote
forwarding, migration fences, automatic prepare orchestration and
garbage collection of journal files remain separate.
