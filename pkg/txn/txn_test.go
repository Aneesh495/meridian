package txn

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Aneesh495/meridian/pkg/core"
	"github.com/Aneesh495/meridian/pkg/hlc"
	"github.com/Aneesh495/meridian/pkg/storage"
	"github.com/Aneesh495/meridian/pkg/storage/wal"
)

type mockStorageLookup struct {
	participants map[string]*Participant
}

func (m *mockStorageLookup) GetParticipant(key []byte) (*Participant, error) {
	if bytes.HasPrefix(key, []byte("acc:1")) {
		return m.participants["shard-1"], nil
	}
	return m.participants["shard-2"], nil
}

func TestDistributedAtomic2PCTransfer(t *testing.T) {
	dir1, _ := os.MkdirTemp("", "meridian-txn-s1-*")
	dir2, _ := os.MkdirTemp("", "meridian-txn-s2-*")
	defer os.RemoveAll(dir1)
	defer os.RemoveAll(dir2)

	eng1, err := storage.Open(storage.Options{DataDir: dir1, MaxSegmentSize: 1024 * 1024, SyncMode: wal.SyncEveryWrite, CacheSizeBytes: 1024 * 1024})
	if err != nil {
		t.Fatalf("failed to open eng1: %v", err)
	}
	defer eng1.Close()

	eng2, err := storage.Open(storage.Options{DataDir: dir2, MaxSegmentSize: 1024 * 1024, SyncMode: wal.SyncEveryWrite, CacheSizeBytes: 1024 * 1024})
	if err != nil {
		t.Fatalf("failed to open eng2: %v", err)
	}
	defer eng2.Close()

	clock := hlc.NewClock(1, 250*time.Millisecond)
	ww := NewWoundWaitEngine()
	lt1 := NewLockTable()
	lt2 := NewLockTable()

	p1 := NewParticipant(1, eng1, lt1, ww)
	p2 := NewParticipant(2, eng2, lt2, ww)

	lookup := &mockStorageLookup{
		participants: map[string]*Participant{
			"shard-1": p1,
			"shard-2": p2,
		},
	}

	coord := NewCoordinator(clock, lookup, ww)

	initTxn := coord.Begin(DefaultOptions)
	initTxn.Put([]byte("acc:100"), []byte("1000"))
	initTxn.Put([]byte("acc:200"), []byte("500"))
	if err := initTxn.Commit(); err != nil {
		t.Fatalf("init txn failed: %v", err)
	}

	transferTxn := coord.Begin(DefaultOptions)
	val1, err := transferTxn.Get([]byte("acc:100"))
	if err != nil {
		t.Fatalf("failed to get acc:100: %v", err)
	}
	bal1, _ := strconv.Atoi(string(val1))

	val2, err := transferTxn.Get([]byte("acc:200"))
	if err != nil {
		t.Fatalf("failed to get acc:200: %v", err)
	}
	bal2, _ := strconv.Atoi(string(val2))

	transferTxn.Put([]byte("acc:100"), []byte(strconv.Itoa(bal1-300)))
	transferTxn.Put([]byte("acc:200"), []byte(strconv.Itoa(bal2+300)))

	if err := transferTxn.Commit(); err != nil {
		t.Fatalf("transfer commit failed: %v", err)
	}

	verifyTxn := coord.Begin(DefaultOptions)
	res1, _ := verifyTxn.Get([]byte("acc:100"))
	res2, _ := verifyTxn.Get([]byte("acc:200"))

	if string(res1) != "700" || string(res2) != "800" {
		t.Fatalf("unexpected balances: acc:100=%s, acc:200=%s", string(res1), string(res2))
	}
}

// The coordinator owns buffered values and key bytes after an API call.
func TestTransactionOwnsBufferedMutationBytes(t *testing.T) {
	p, engine, _ := ownershipFixture(t)
	lookup := &recordingLookup{participant: p}
	clock := hlc.NewClock(1, 250*time.Millisecond)
	coord := NewCoordinator(clock, lookup, NewWoundWaitEngine())
	tx := coord.Begin(DefaultOptions)
	key, value := []byte("alpha"), []byte("value")
	tx.Put(key, value)
	key[0], value[0] = 'z', 'X'
	got, err := tx.Get([]byte("alpha"))
	if err != nil || string(got) != "value" {
		t.Fatalf("buffered mutation changed after caller reused buffers: %q %v", got, err)
	}
	got[0] = 'Y'
	got, err = tx.Get([]byte("alpha"))
	if err != nil || string(got) != "value" {
		t.Fatalf("read-your-writes exposed buffer ownership: %q %v", got, err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	got, _, err = engine.Get([]byte("alpha"), clock.Now())
	if err != nil || string(got) != "value" {
		t.Fatalf("committed wrong key/value: %q %v", got, err)
	}
	if _, _, err := engine.Get([]byte("zlpha"), clock.Now()); err == nil {
		t.Fatal("caller mutation redirected committed key")
	}
	del := coord.Begin(DefaultOptions)
	key = []byte("alpha")
	del.Delete(key)
	key[0] = 'z'
	if err := del.Commit(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := engine.Get([]byte("alpha"), clock.Now()); err == nil {
		t.Fatal("caller mutation redirected buffered deletion")
	}
}

type recordingLookup struct {
	participant *Participant
	keys        []string
}

func (r *recordingLookup) GetParticipant(key []byte) (*Participant, error) {
	r.keys = append(r.keys, string(key))
	return r.participant, nil
}

func TestTransactionRoutesKeysInCanonicalOrder(t *testing.T) {
	p, _, _ := ownershipFixture(t)
	lookup := &recordingLookup{participant: p}
	coord := NewCoordinator(hlc.NewClock(1, 250*time.Millisecond), lookup, NewWoundWaitEngine())
	want := []string{"a", "aa", "b", "c", "d", "z"}
	for run := 0; run < 12; run++ {
		tx := coord.Begin(DefaultOptions)
		for i := len(want) - 1; i >= 0; i-- {
			tx.Put([]byte(want[(i+run)%len(want)]), []byte("value"))
		}
		lookup.keys = nil
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(lookup.keys, want) {
			t.Fatalf("noncanonical routing order: got %v want %v", lookup.keys, want)
		}
	}
}

func TestRollbackReportsIncompleteCleanupAndContinuesOtherShards(t *testing.T) {
	p1, engine1, _ := ownershipFixture(t)
	p2, engine2, _ := ownershipFixture(t)
	lookup := &mockStorageLookup{participants: map[string]*Participant{"shard-1": p1, "shard-2": p2}}
	clock := hlc.NewClock(1, 250*time.Millisecond)
	coord := NewCoordinator(clock, lookup, NewWoundWaitEngine())
	tx := coord.Begin(DefaultOptions)
	left, right := []byte("acc:100"), []byte("acc:200")
	tx.Put(left, []byte("left"))
	tx.Put(right, []byte("right"))
	prewriteOwner(t, p1, tx.TxnID(), left, core.OpPut, []byte("left"), 10)
	prewriteOwner(t, p2, tx.TxnID(), right, core.OpPut, []byte("right"), 10)
	if err := engine1.Close(); err != nil {
		t.Fatal(err)
	}
	err := tx.Rollback()
	if err == nil || !strings.Contains(err.Error(), "rollback") || !strings.Contains(err.Error(), core.ErrClosed.Error()) {
		t.Errorf("incomplete rollback must be reported: %v", err)
	}
	if tx.status != core.TxnAborted {
		t.Errorf("failed cleanup resurrected the aborted transaction: %v", tx.status)
	}
	if _, _, err := engine2.Get(right, clock.Now()); !errors.Is(err, core.ErrNotFound) {
		t.Errorf("healthy shard was not cleaned: %v", err)
	}
	if err := tx.Rollback(); err == nil || !strings.Contains(err.Error(), "rollback") {
		t.Errorf("repeat rollback falsely reported complete cleanup: %v", err)
	}
	if err := tx.Commit(); !errors.Is(err, core.ErrTxnNotActive) {
		t.Errorf("aborted transaction can commit: %v", err)
	}
}

func TestPrewriteFailurePreservesRollbackFailure(t *testing.T) {
	p1, engine1, _ := ownershipFixture(t)
	p2, engine2, _ := ownershipFixture(t)
	lookup := &mockStorageLookup{participants: map[string]*Participant{"shard-1": p1, "shard-2": p2}}
	clock := hlc.NewClock(1, 250*time.Millisecond)
	coord := NewCoordinator(clock, lookup, NewWoundWaitEngine())
	tx := coord.Begin(DefaultOptions)
	tx.Put([]byte("acc:100"), []byte("left"))
	tx.Put([]byte("acc:200"), []byte("right"))
	if err := engine2.Close(); err != nil {
		t.Fatal(err)
	}
	err := tx.Commit()
	if err == nil || !strings.Contains(err.Error(), "secondary prewrite") || !strings.Contains(err.Error(), "rollback") {
		t.Errorf("both the original phase and cleanup failure must be preserved: %v", err)
	}
	if _, _, err := engine1.Get([]byte("acc:100"), clock.Now()); !errors.Is(err, core.ErrNotFound) {
		t.Errorf("primary intent was not removed: %v", err)
	}
	if err := tx.Rollback(); err == nil {
		t.Error("repeat cleanup falsely reported success")
	}
}


type exactParticipantLookup map[string]*Participant

func (m exactParticipantLookup) GetParticipant(key []byte) (*Participant, error) {
	return m[string(key)], nil
}

func TestCommitReportsFailedSecondaryAndContinuesHealthyParticipants(t *testing.T) {
	primary, e1, _ := ownershipFixture(t)
	healthy, e3, _ := ownershipFixture(t)
	primary.shardID = 1
	healthy.shardID = 3

	dir := t.TempDir()
	e2, err := storage.Open(storage.Options{
		DataDir: dir, MaxSegmentSize: 64, SyncMode: wal.SyncEveryWrite, CacheSizeBytes: 4096,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer e2.Close()
	failing := NewParticipant(2, e2, NewLockTable(), NewWoundWaitEngine())
	// Prewrite itself now creates a durable record (segment 2). Obstruct
	// the successor only when the secondary commit is actually requested.
	failing.commitStorage = func(key []byte, id core.TxnID, ts hlc.Timestamp) error {
		if err := os.Mkdir(filepath.Join(dir, "0000000000000003.wal"), 0700); err != nil { t.Fatal(err) }
		return e2.CommitOwnedLock(key, id, ts)
	}
	clock := hlc.NewClock(1, 250*time.Millisecond)
	coord := NewCoordinator(clock, exactParticipantLookup{"a": primary, "b": failing, "c": healthy}, NewWoundWaitEngine())
	tx := coord.Begin(DefaultOptions)
	tx.Put([]byte("a"), []byte("primary"))
	tx.Put([]byte("b"), bytes.Repeat([]byte("b"), 128))
	tx.Put([]byte("c"), []byte("healthy"))
	err = tx.Commit()
	if !errors.Is(err, ErrCommitIncomplete) || !strings.Contains(err.Error(), "shard 2") {
		t.Errorf("primary committed but secondary failure was hidden: %v", err)
	}
	if tx.status != core.TxnCommitted {
		t.Errorf("primary decision must remain committed, got %v", tx.status)
	}
	if err := tx.Commit(); !errors.Is(err, ErrCommitIncomplete) {
		t.Errorf("repeat commit hid the original incomplete result: %v", err)
	}
	if err := tx.Rollback(); !errors.Is(err, ErrCommitIncomplete) {
		t.Errorf("rollback did not report the irrevocable primary decision: %v", err)
	}
	if value, _, err := e1.Get([]byte("a"), clock.Now()); err != nil || string(value) != "primary" {
		t.Errorf("primary state missing: %q %v", value, err)
	}
	if _, _, err := e2.Get([]byte("b"), clock.Now()); !errors.Is(err, core.ErrKeyLocked) {
		t.Errorf("failed secondary intent must remain for recovery: %v", err)
	}
	if value, _, err := e3.Get([]byte("c"), clock.Now()); err != nil || string(value) != "healthy" {
		t.Errorf("later healthy participant was not committed: %q %v", value, err)
	}
}

func TestUncertainPrimaryDecisionRetainsOtherPreparedIntents(t *testing.T) {
	primary, e1, opts := ownershipFixture(t)
	secondary, e2, _ := ownershipFixture(t)
	primary.shardID, secondary.shardID = 1, 2
	// A deterministic lost-result seam after an actual disk-backed primary
	// commit. It models an ambiguous response, not a failed primary write.
	primary.commitStorage = func(key []byte, id core.TxnID, ts hlc.Timestamp) error {
		if err := e1.CommitOwnedLock(key, id, ts); err != nil {
			return err
		}
		return core.ErrWriteOutcomeUnknown
	}
	clock := hlc.NewClock(1, 250*time.Millisecond)
	coord := NewCoordinator(clock, exactParticipantLookup{"a": primary, "b": secondary}, NewWoundWaitEngine())
	tx := coord.Begin(DefaultOptions)
	tx.Put([]byte("a"), []byte("primary"))
	tx.Put([]byte("b"), []byte("secondary"))
	if err := tx.Commit(); !errors.Is(err, core.ErrWriteOutcomeUnknown) {
		t.Errorf("unknown primary outcome was lost: %v", err)
	}
	if tx.status == core.TxnAborted || tx.status == core.TxnCommitted {
		t.Errorf("ambiguous outcome falsely marked terminal: %v", tx.status)
	}
	if err := tx.Rollback(); !errors.Is(err, core.ErrWriteOutcomeUnknown) {
		t.Errorf("rollback hid ambiguous primary: %v", err)
	}
	if err := tx.Commit(); !errors.Is(err, core.ErrWriteOutcomeUnknown) {
		t.Errorf("retry did not preserve ambiguous outcome: %v", err)
	}
	if _, _, err := e2.Get([]byte("b"), clock.Now()); !errors.Is(err, core.ErrKeyLocked) {
		t.Errorf("secondary intent discarded despite ambiguous primary: %v", err)
	}
	if err := e1.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := storage.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if value, _, err := reopened.Get([]byte("a"), clock.Now()); err != nil || string(value) != "primary" {
		t.Errorf("actual durable primary decision missing after reopen: %q %v", value, err)
	}
	// Recover the already committed primary with its original owner/timestamp.
	// This is an explicit local reconciliation, not automatic distributed recovery.
	decision, err := reopened.QueryTxnDecision([]byte("a"), tx.TxnID())
	if err != nil || decision.State != storage.TxnDecisionCommitted || decision.CommitTS != tx.commitTS {
		t.Fatalf("recovered primary identity is not authoritative: %+v %v", decision, err)
	}
	if err := reopened.CommitOwnedLock([]byte("a"), tx.TxnID(), tx.commitTS); err != nil {
		t.Errorf("original primary commit could not be reconciled: %v", err)
	}
	// A caller with the recovered primary decision can resolve this other
	// prepared participant explicitly. The coordinator does not yet do so itself.
	if err := e2.CommitOwnedLock([]byte("b"), tx.TxnID(), decision.CommitTS); err != nil {
		t.Fatalf("explicit secondary reconciliation failed: %v", err)
	}
	if value, ts, err := e2.Get([]byte("b"), clock.Now()); err != nil || string(value) != "secondary" || ts != decision.CommitTS {
		t.Fatalf("reconciled secondary mismatch: %q %v %v", value, ts, err)
	}
}

func TestResolveCommitUsesRecoveredPrimaryAndFrozenParticipants(t *testing.T) {
	primary, e1, opts := ownershipFixture(t)
	secondary, e2, _ := ownershipFixture(t)
	later, e3, _ := ownershipFixture(t)
	foreign, e4, _ := ownershipFixture(t)
	primary.shardID, secondary.shardID, later.shardID, foreign.shardID = 1, 2, 3, 4
	primary.commitStorage = func(key []byte, id core.TxnID, ts hlc.Timestamp) error {
		if err := e1.CommitOwnedLock(key, id, ts); err != nil { return err }
		return core.ErrWriteOutcomeUnknown
	}
	routes := exactParticipantLookup{"a": primary, "b": secondary, "c": later, "d": foreign}
	clock := hlc.NewClock(1, 250*time.Millisecond)
	tx := NewCoordinator(clock, routes, NewWoundWaitEngine()).Begin(DefaultOptions)
	tx.Put([]byte("a"), []byte("one"))
	tx.Put([]byte("b"), []byte("two"))
	tx.Put([]byte("c"), []byte("three"))
	if err := tx.Commit(); !errors.Is(err, core.ErrWriteOutcomeUnknown) {
		t.Fatalf("expected actual lost response after primary commit: %v", err)
	}
	resolve, ok := any(tx).(interface{ ResolveCommit() error })
	if !ok { t.Fatal("coordinator cannot reconcile the durable primary decision") }
	ts := tx.commitTS
	tx.Put([]byte("d"), []byte("not part of prepared transaction"))
	delete(routes, "a")
	if err := resolve.ResolveCommit(); !errors.Is(err, core.ErrWriteOutcomeUnknown) {
		t.Errorf("unavailable primary must stay unknown: %v", err)
	}
	if _, _, err := e2.Get([]byte("b"), clock.Now()); !errors.Is(err, core.ErrKeyLocked) {
		t.Errorf("unknown primary changed secondary intent: %v", err)
	}
	if err := e1.Close(); err != nil { t.Fatal(err) }
	reopened, err := storage.Open(opts)
	if err != nil { t.Fatal(err) }
	defer reopened.Close()
	routes["a"] = NewParticipant(1, reopened, NewLockTable(), NewWoundWaitEngine())
	delete(routes, "b")
	if err := resolve.ResolveCommit(); !errors.Is(err, ErrCommitIncomplete) {
		t.Errorf("missing secondary must expose incomplete commit: %v", err)
	}
	if tx.status != core.TxnCommitted || tx.commitTS != ts {
		t.Errorf("primary decision not preserved: %v %v", tx.status, tx.commitTS)
	}
	if got, stamp, err := e3.Get([]byte("c"), clock.Now()); err != nil || string(got) != "three" || stamp != ts {
		t.Errorf("healthy later secondary not repaired: %q %v %v", got, stamp, err)
	}
	routes["b"] = secondary
	if err := resolve.ResolveCommit(); err != nil { t.Fatalf("second repair: %v", err) }
	if err := resolve.ResolveCommit(); err != nil { t.Fatalf("idempotent replay: %v", err) }
	if got, stamp, err := e2.Get([]byte("b"), clock.Now()); err != nil || string(got) != "two" || stamp != ts {
		t.Errorf("recovered secondary mismatch: %q %v %v", got, stamp, err)
	}
	if _, _, err := e4.Get([]byte("d"), clock.Now()); !errors.Is(err, core.ErrNotFound) {
		t.Errorf("late staged mutation joined the frozen transaction: %v", err)
	}
}

func TestResolveCommitDoesNotGuessFromPreparedPrimary(t *testing.T) {
	primary, e1, _ := ownershipFixture(t)
	secondary, e2, _ := ownershipFixture(t)
	primary.commitStorage = func([]byte, core.TxnID, hlc.Timestamp) error {
		return core.ErrWriteOutcomeUnknown
	}
	clock := hlc.NewClock(1, 250*time.Millisecond)
	tx := NewCoordinator(clock, exactParticipantLookup{"a": primary, "b": secondary}, NewWoundWaitEngine()).Begin(DefaultOptions)
	tx.Put([]byte("a"), []byte("one"))
	tx.Put([]byte("b"), []byte("two"))
	if err := tx.Commit(); !errors.Is(err, core.ErrWriteOutcomeUnknown) { t.Fatal(err) }
	resolve, ok := any(tx).(interface{ ResolveCommit() error })
	if !ok { t.Fatal("coordinator cannot inspect primary decision") }
	if err := resolve.ResolveCommit(); !errors.Is(err, core.ErrWriteOutcomeUnknown) {
		t.Errorf("prepare is not a terminal decision: %v", err)
	}
	for key, engine := range map[string]*storage.Engine{"a": e1, "b": e2} {
		if decision, err := engine.QueryTxnDecision([]byte(key), tx.TxnID()); err != nil ||
				decision.State != storage.TxnDecisionPrepared {
			t.Errorf("prepared owner changed on %s: %+v %v", key, decision, err)
		}
	}
}

func TestResolveCommitCanCleanOnlyAfterDurablePrimaryRollback(t *testing.T) {
	primary, e1, _ := ownershipFixture(t)
	secondary, e2, _ := ownershipFixture(t)
	primary.commitStorage = func([]byte, core.TxnID, hlc.Timestamp) error {
		return core.ErrWriteOutcomeUnknown
	}
	routes := exactParticipantLookup{"a": primary, "b": secondary}
	clock := hlc.NewClock(1, 250*time.Millisecond)
	tx := NewCoordinator(clock, routes, NewWoundWaitEngine()).Begin(DefaultOptions)
	tx.Put([]byte("a"), []byte("one"))
	tx.Put([]byte("b"), []byte("two"))
	if err := tx.Commit(); !errors.Is(err, core.ErrWriteOutcomeUnknown) { t.Fatal(err) }
	resolve, ok := any(tx).(interface{ ResolveCommit() error })
	if !ok { t.Fatal("coordinator cannot reconcile the primary rollback") }
	if err := e1.RollbackOwnedLock([]byte("a"), tx.TxnID()); err != nil { t.Fatal(err) }
	delete(routes, "b")
	err := resolve.ResolveCommit()
	if !errors.Is(err, ErrTxnRolledBack) || !errors.Is(err, ErrRollbackIncomplete) {
		t.Fatalf("durable rollback with missing secondary: %v", err)
	}
	routes["b"] = secondary
	if err := resolve.ResolveCommit(); !errors.Is(err, ErrTxnRolledBack) || errors.Is(err, ErrRollbackIncomplete) {
		t.Fatalf("rollback reconciliation: %v", err)
	}
	if _, _, err := e2.Get([]byte("b"), clock.Now()); !errors.Is(err, core.ErrNotFound) {
		t.Fatalf("secondary not durably rolled back: %v", err)
	}
	if decision, err := e2.QueryTxnDecision([]byte("b"), tx.TxnID()); err != nil ||
			decision.State != storage.TxnDecisionRolledBack {
		t.Fatalf("secondary rollback decision: %+v %v", decision, err)
	}
}
