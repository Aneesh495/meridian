package txn

import (
	"errors"
	"testing"

	"github.com/Aneesh495/meridian/pkg/core"
	"github.com/Aneesh495/meridian/pkg/hlc"
	"github.com/Aneesh495/meridian/pkg/protocol"
	"github.com/Aneesh495/meridian/pkg/storage"
	"github.com/Aneesh495/meridian/pkg/storage/wal"
)

func ownershipFixture(t *testing.T) (*Participant, *storage.Engine, storage.Options) {
	t.Helper()
	opts := storage.Options{DataDir: t.TempDir(), MaxSegmentSize: 4096, SyncMode: wal.SyncEveryWrite, CacheSizeBytes: 4096}
	engine, err := storage.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = engine.Close() })
	return NewParticipant(1, engine, NewLockTable(), NewWoundWaitEngine()), engine, opts
}

func prewriteOwner(t *testing.T, p *Participant, id core.TxnID, key []byte, op core.OpType, value []byte, start int64) {
	t.Helper()
	resp, err := p.HandlePrewrite(&protocol.PrewriteRequest{
		TxnID: id, PrimaryLock: key, StartTS: hlc.NewTimestamp(start, 0, 1),
		MinCommitTS: hlc.NewTimestamp(start+1, 0, 1),
		Mutations: []Mutation{{Op: op, Key: key, Value: value}},
	})
	if err != nil || resp == nil || !resp.Success {
		t.Fatalf("prewrite: %+v %v", resp, err)
	}
}

func TestForeignRollbackPreservesOtherTransactionLock(t *testing.T) {
	p, engine, _ := ownershipFixture(t)
	key := []byte("record")
	prewriteOwner(t, p, "owner", key, core.OpPut, []byte("value"), 10)
	if resp, err := p.HandleRollback(&protocol.RollbackRequest{TxnID: "other", Keys: [][]byte{key}}); err != nil || !resp.Success {
		t.Fatalf("rollback: %+v %v", resp, err)
	}
	if _, _, err := engine.Get(key, hlc.NewTimestamp(20, 0, 1)); !errors.Is(err, core.ErrKeyLocked) {
		t.Fatalf("foreign rollback removed owner lock: %v", err)
	}
	if resp, err := p.HandleRollback(&protocol.RollbackRequest{TxnID: "owner", Keys: [][]byte{key}}); err != nil || !resp.Success {
		t.Fatalf("own rollback: %+v %v", resp, err)
	}
	if _, _, err := engine.Get(key, hlc.NewTimestamp(20, 0, 1)); !errors.Is(err, core.ErrNotFound) {
		t.Fatalf("own rollback left a lock/version: %v", err)
	}
}

func TestForeignCommitDoesNotResolveOtherTransactionLock(t *testing.T) {
	p, engine, _ := ownershipFixture(t)
	key := []byte("record")
	prewriteOwner(t, p, "owner", key, core.OpPut, []byte("value"), 10)
	resp, err := p.HandleCommit(&protocol.CommitRequest{TxnID: "other", CommitTS: hlc.NewTimestamp(20, 0, 1), Keys: [][]byte{key}})
	if err != nil || resp == nil || resp.Success {
		t.Fatalf("foreign commit accepted: %+v %v", resp, err)
	}
	if _, _, err := engine.Get(key, hlc.NewTimestamp(20, 0, 1)); !errors.Is(err, core.ErrKeyLocked) {
		t.Fatalf("foreign commit removed owner lock: %v", err)
	}
}

func TestParticipantCommittedVersionsSurviveReopen(t *testing.T) {
	p, engine, opts := ownershipFixture(t)
	key := []byte("record")
	prewriteOwner(t, p, "create", key, core.OpPut, []byte("value"), 10)
	if resp, err := p.HandleCommit(&protocol.CommitRequest{TxnID: "create", CommitTS: hlc.NewTimestamp(20, 0, 1), Keys: [][]byte{key}}); err != nil || !resp.Success {
		t.Fatalf("commit: %+v %v", resp, err)
	}
	prewriteOwner(t, p, "delete", key, core.OpDelete, nil, 30)
	if resp, err := p.HandleCommit(&protocol.CommitRequest{TxnID: "delete", CommitTS: hlc.NewTimestamp(40, 0, 1), Keys: [][]byte{key}}); err != nil || !resp.Success {
		t.Fatalf("delete: %+v %v", resp, err)
	}
	if err := engine.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := storage.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	value, _, err := reopened.Get(key, hlc.NewTimestamp(25, 0, 1))
	if err != nil || string(value) != "value" {
		t.Fatalf("committed version missing after reopen: %q %v", value, err)
	}
	if _, stamp, err := reopened.Get(key, hlc.NewTimestamp(45, 0, 1)); !errors.Is(err, core.ErrNotFound) || stamp.WallTime != 40 {
		t.Fatalf("committed tombstone missing after reopen: %v %v", stamp, err)
	}
}
