package storage

import (
	"bytes"
	"errors"
	"encoding/json"
	"fmt"
	"os"
	"testing"

	"github.com/Aneesh495/meridian/pkg/core"
	"github.com/Aneesh495/meridian/pkg/hlc"
	"github.com/Aneesh495/meridian/pkg/storage/mvcc"
	"github.com/Aneesh495/meridian/pkg/storage/wal"
)

func TestStorageEngineEndToEndCrashRecovery(t *testing.T) {
	dir, err := os.MkdirTemp("", "meridian-storage-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(dir)

	opts := Options{
		DataDir:        dir,
		MaxSegmentSize: 4096,
		SyncMode:       wal.SyncEveryWrite,
		CacheSizeBytes: 1024 * 1024,
	}

	// 1. Open engine and write 50 records
	engine1, err := Open(opts)
	if err != nil {
		t.Fatalf("failed to open engine: %v", err)
	}

	for i := 1; i <= 50; i++ {
		k := []byte(fmt.Sprintf("entity:%04d", i))
		v := []byte(fmt.Sprintf("payload-%d", i))
		ts := hlc.NewTimestamp(int64(i*10), 0, 1)

		if err := engine1.Put(k, v, ts); err != nil {
			t.Fatalf("failed to put key %d: %v", i, err)
		}
	}
	_ = engine1.Close()

	// 2. Re-open engine from same directory (crash recovery simulation)
	engine2, err := Open(opts)
	if err != nil {
		t.Fatalf("failed to re-open engine: %v", err)
	}
	defer engine2.Close()

	// 3. Verify all 50 keys recovered and visible at snapshot
	readTS := hlc.NewTimestamp(1000, 0, 1)
	for i := 1; i <= 50; i++ {
		k := []byte(fmt.Sprintf("entity:%04d", i))
		expectedVal := []byte(fmt.Sprintf("payload-%d", i))

		val, ts, err := engine2.Get(k, readTS)
		if err != nil {
			t.Fatalf("failed to get recovered key %d: %v", i, err)
		}
		if !bytes.Equal(val, expectedVal) {
			t.Fatalf("value mismatch: expected %s, got %s", expectedVal, val)
		}
		if ts.WallTime != int64(i*10) {
			t.Fatalf("timestamp mismatch: expected %d, got %d", i*10, ts.WallTime)
		}
	}
}


func TestDurablePreparedIntentsAndResolvedLocksSurviveRestart(t *testing.T) {
	opts := Options{DataDir: t.TempDir(), MaxSegmentSize: 4096, SyncMode: wal.SyncEveryWrite, CacheSizeBytes: 4096}
	start := hlc.NewTimestamp(10, 0, 1)
	commit := hlc.NewTimestamp(20, 0, 1)
	read := hlc.NewTimestamp(30, 0, 1)
	engine, err := Open(opts)
	if err != nil { t.Fatal(err) }
	if err := engine.Put([]byte("delete"), []byte("previous"), hlc.NewTimestamp(1, 0, 1)); err != nil { t.Fatal(err) }
	for _, key := range []string{"put", "rollback", "delete"} {
		op := core.OpPut
		if key == "delete" { op = core.OpDelete }
		lock := &mvcc.Lock{Primary: []byte("put"), TxnID: "prepared", StartTS: start,
			MinCommitTS: commit, TTL: 500, Op: op, Value: []byte("value-"+key)}
		if err := engine.PutLock([]byte(key), lock); err != nil { t.Fatal(err) }
	}
	if err := engine.Close(); err != nil { t.Fatal(err) }
	engine, err = Open(opts)
	if err != nil { t.Fatal(err) }
	for _, key := range []string{"put", "rollback", "delete"} {
		lock, found, err := engine.mvcc.GetLockChecked([]byte(key))
		if err != nil || !found { t.Fatalf("prepared %s missing after reopen: %v", key, err) }
		if lock.TxnID != "prepared" || string(lock.Primary) != "put" || lock.StartTS != start ||
			lock.MinCommitTS != commit || lock.TTL != 500 || string(lock.Value) != "value-"+key {
			t.Fatalf("prepared %s lost identity or payload: %+v", key, lock)
		}
		if _, _, err := engine.Get([]byte(key), read); !errors.Is(err, core.ErrKeyLocked) {
			t.Fatalf("prepared %s no longer blocks reads: %v", key, err)
		}
	}
	if err := engine.RollbackOwnedLock([]byte("rollback"), "foreign"); err != nil { t.Fatal(err) }
	if _, _, err := engine.Get([]byte("rollback"), read); !errors.Is(err, core.ErrKeyLocked) {
		t.Fatalf("foreign rollback removed restored lock: %v", err)
	}
	if err := engine.CommitOwnedLock([]byte("put"), "prepared", commit); err != nil { t.Fatal(err) }
	if err := engine.CommitOwnedLock([]byte("delete"), "prepared", commit); err != nil { t.Fatal(err) }
	if err := engine.RollbackOwnedLock([]byte("rollback"), "prepared"); err != nil { t.Fatal(err) }
	if err := engine.Close(); err != nil { t.Fatal(err) }
	engine, err = Open(opts)
	if err != nil { t.Fatal(err) }
	defer engine.Close()
	for _, key := range []string{"put", "rollback", "delete"} {
		if _, found, err := engine.mvcc.GetLockChecked([]byte(key)); err != nil || found {
			t.Fatalf("resolved %s resurrected after restart: found=%v err=%v", key, found, err)
		}
	}
	if v, ts, err := engine.Get([]byte("put"), read); err != nil || string(v) != "value-put" || ts != commit {
		t.Fatalf("committed prepared value missing: %q %v %v", v, ts, err)
	}
	for _, key := range []string{"rollback", "delete"} {
		if _, _, err := engine.Get([]byte(key), read); !errors.Is(err, core.ErrNotFound) {
			t.Fatalf("resolved %s unexpectedly visible: %v", key, err)
		}
	}
}


func TestStorageRejectsMalformedVersionedIntentRecord(t *testing.T) {
	dir := t.TempDir()
	writer, err := wal.NewWriter(dir, 4096, wal.SyncEveryWrite)
	if err != nil { t.Fatal(err) }
	if err := writer.Append(wal.Record{Type: core.OpTxnPrepare, Index: 1, Payload: []byte(`{"version":99,"txn_id":"broken"}`)}); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil { t.Fatal(err) }
	engine, err := Open(Options{DataDir: dir, MaxSegmentSize: 4096, SyncMode: wal.SyncEveryWrite})
	if err == nil {
		engine.Close()
		t.Fatal("malformed versioned intent was silently discarded")
	}
}


func TestStorageRejectsMismatchedWALTransitionKind(t *testing.T) {
	dir := t.TempDir()
	opts := Options{DataDir: dir, MaxSegmentSize: 4096, SyncMode: wal.SyncEveryWrite}
	engine, err := Open(opts)
	if err != nil { t.Fatal(err) }
	lock := &mvcc.Lock{TxnID: "owner", Primary: []byte("k"), StartTS: hlc.NewTimestamp(1, 0, 1), Op: core.OpPut}
	if err := engine.PutLock([]byte("k"), lock); err != nil { t.Fatal(err) }
	// Simulate a header kind that does not match the checksummed payload.
	payload, err := json.Marshal(txnRecord{Version: 1, Kind: core.OpTxnCommit, Key: []byte("k"), TxnID: "owner",
		CommitTS: hlc.NewTimestamp(2, 0, 1)})
	if err != nil { t.Fatal(err) }
	if err := engine.walWriter.Append(wal.Record{Type: core.OpTxnRollback, Index: engine.lastIndex+1, Payload: payload}); err != nil {
		t.Fatal(err)
	}
	if err := engine.Close(); err != nil { t.Fatal(err) }
	reopened, err := Open(opts)
	if err == nil {
		reopened.Close()
		t.Fatal("mismatched WAL transition kind was applied")
	}
}


func TestTerminalTransactionDecisionIsIdempotentAfterReopen(t *testing.T) {
	opts := Options{DataDir: t.TempDir(), MaxSegmentSize: 4096, SyncMode: wal.SyncEveryWrite, CacheSizeBytes: 4096}
	start := hlc.NewTimestamp(10, 0, 1)
	commit := hlc.NewTimestamp(20, 0, 1)
	later := hlc.NewTimestamp(30, 0, 1)
	owner := core.TxnID("original")
	e, err := Open(opts)
	if err != nil { t.Fatal(err) }
	for _, key := range []string{"committed", "aborted"} {
		lock := &mvcc.Lock{TxnID: owner, Primary: []byte("committed"), StartTS: start, MinCommitTS: commit,
			Op: core.OpPut, Value: []byte("initial")}
		if err := e.PutLock([]byte(key), lock); err != nil { t.Fatal(err) }
	}
	if decision, err := e.QueryTxnDecision([]byte("committed"), owner); err != nil || decision.State != TxnDecisionPrepared {
		t.Fatalf("prepared query: %+v %v", decision, err)
	}
	if decision, err := e.QueryTxnDecision([]byte("committed"), "foreign"); err != nil || decision.State != TxnDecisionAbsent {
		t.Fatalf("foreign owner query: %+v %v", decision, err)
	}
	if err := e.CommitOwnedLock([]byte("committed"), owner, commit); err != nil { t.Fatal(err) }
	if err := e.RollbackOwnedLock([]byte("aborted"), owner); err != nil { t.Fatal(err) }
	if err := e.Close(); err != nil { t.Fatal(err) }
	e, err = Open(opts)
	if err != nil { t.Fatal(err) }
	defer e.Close()

	if decision, err := e.QueryTxnDecision([]byte("committed"), owner); err != nil ||
		decision.State != TxnDecisionCommitted || decision.CommitTS != commit {
		t.Fatalf("durable committed query: %+v %v", decision, err)
	}
	if decision, err := e.QueryTxnDecision([]byte("aborted"), owner); err != nil || decision.State != TxnDecisionRolledBack {
		t.Fatalf("durable rollback query: %+v %v", decision, err)
	}
	index := e.lastIndex
	if err := e.CommitOwnedLock([]byte("committed"), owner, commit); err != nil {
		t.Errorf("identical committed retry after restart: %v", err)
	}
	if err := e.CommitOwnedLock([]byte("committed"), owner, later); !errors.Is(err, core.ErrTxnConflict) {
		t.Errorf("conflicting commit timestamp: %v", err)
	}
	if err := e.RollbackOwnedLock([]byte("committed"), owner); !errors.Is(err, core.ErrTxnConflict) {
		t.Errorf("rollback claimed success for already committed transaction: %v", err)
	}
	if err := e.CommitOwnedLock([]byte("aborted"), owner, commit); !errors.Is(err, core.ErrTxnAborted) {
		t.Errorf("aborted transaction commit retry: %v", err)
	}
	if err := e.RollbackOwnedLock([]byte("aborted"), owner); err != nil {
		t.Errorf("identical rollback retry: %v", err)
	}
	if e.lastIndex != index {
		t.Errorf("terminal retries appended records: %d -> %d", index, e.lastIndex)
	}
	for _, key := range []string{"committed", "aborted"} {
		stale := &mvcc.Lock{TxnID: owner, Primary: []byte(key), StartTS: later, Op: core.OpPut, Value: []byte("resurrected")}
		if err := e.PutLock([]byte(key), stale); err == nil {
			t.Errorf("terminal transaction resurrected for %s", key)
			// Clear only the unintended old behavior to continue independent controls.
			_ = e.RollbackOwnedLock([]byte(key), owner)
		}
	}
	foreign := &mvcc.Lock{TxnID: "new-owner", Primary: []byte("committed"), StartTS: later,
		Op: core.OpPut, Value: []byte("new")}
	if err := e.PutLock([]byte("committed"), foreign); err != nil { t.Fatal(err) }
	index = e.lastIndex
	if err := e.CommitOwnedLock([]byte("committed"), owner, commit); err != nil {
		t.Errorf("old exact commit retry must not disturb newer owner: %v", err)
	}
	if e.lastIndex != index { t.Errorf("old retry appended after foreign prepare") }
	active, found, err := e.mvcc.GetLockChecked([]byte("committed"))
	if err != nil || !found || active.TxnID != foreign.TxnID {
		t.Fatalf("foreign prepared intent changed: %+v %v", active, err)
	}
}


func TestStorageRejectsTerminalOwnerResurrectionInWAL(t *testing.T) {
	opts := Options{DataDir: t.TempDir(), MaxSegmentSize: 4096, SyncMode: wal.SyncEveryWrite, CacheSizeBytes: 4096}
	engine, err := Open(opts)
	if err != nil { t.Fatal(err) }
	key := []byte("resurrection")
	lock := &mvcc.Lock{TxnID: "owner", Primary: key, StartTS: hlc.NewTimestamp(1, 0, 1), Op: core.OpPut}
	if err := engine.PutLock(key, lock); err != nil { t.Fatal(err) }
	if err := engine.RollbackOwnedLock(key, lock.TxnID); err != nil { t.Fatal(err) }
	lock.StartTS = hlc.NewTimestamp(5, 0, 1)
	payload, err := json.Marshal(txnRecord{Version: 1, Kind: core.OpTxnPrepare,
		Key: key, TxnID: lock.TxnID, Lock: lock})
	if err != nil { t.Fatal(err) }
	if err := engine.walWriter.Append(wal.Record{Type: core.OpTxnPrepare, Index: engine.lastIndex+1, Payload: payload}); err != nil {
		t.Fatal(err)
	}
	if err := engine.Close(); err != nil { t.Fatal(err) }
	reopened, err := Open(opts)
	if err == nil {
		reopened.Close()
		t.Fatal("terminal owner resurrected from invalid WAL transition")
	}
}


func TestStorageUnknownLocalResolutionDoesNotClaimTerminalDecision(t *testing.T) {
	opts := Options{DataDir: t.TempDir(), MaxSegmentSize: 4096, SyncMode: wal.SyncEveryWrite, CacheSizeBytes: 4096}
	e, err := Open(opts)
	if err != nil { t.Fatal(err) }
	defer func() { _ = e.Close() }()
	key := []byte("unknown")
	owner := core.TxnID("owner")
	start := hlc.NewTimestamp(1, 0, 1)
	commit := hlc.NewTimestamp(2, 0, 1)
	if err := e.PutLock(key, &mvcc.Lock{TxnID: owner, Primary: key, StartTS: start, Op: core.OpPut}); err != nil { t.Fatal(err) }
	// Real write to a closed local WAL file fails before a new record.
	// The writer conservatively reports an unknown outcome; only reopening
	// the actual log establishes that this particular prepare is unresolved.
	if err := e.walWriter.Close(); err != nil { t.Fatal(err) }
	if err := e.CommitOwnedLock(key, owner, commit); !errors.Is(err, core.ErrWriteOutcomeUnknown) {
		t.Fatalf("closed WAL resolution did not preserve uncertainty: %v", err)
	}
	if decision, err := e.QueryTxnDecision(key, owner); err != nil || decision.State != TxnDecisionUnknown {
		t.Fatalf("uncertain result falsely reported terminal: %+v %v", decision, err)
	}
	if err := e.RollbackOwnedLock(key, owner); !errors.Is(err, core.ErrWriteOutcomeUnknown) {
		t.Fatalf("uncertain resolution allowed rollback: %v", err)
	}
	_ = e.Close()
	reopened, err := Open(opts)
	if err != nil { t.Fatal(err) }
	defer reopened.Close()
	if decision, err := reopened.QueryTxnDecision(key, owner); err != nil || decision.State != TxnDecisionPrepared {
		t.Fatalf("actual retained WAL prefix should resolve to prepared: %+v %v", decision, err)
	}
	if err := reopened.CommitOwnedLock(key, owner, commit); err != nil { t.Fatal(err) }
}
