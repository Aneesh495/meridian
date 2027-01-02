package mvcc

import (
	"bytes"
	"errors"
	"testing"

	"github.com/Aneesh495/meridian/pkg/core"
	"github.com/Aneesh495/meridian/pkg/hlc"
)

func TestMVCCPointInTimeReads(t *testing.T) {
	engine := NewEngine()
	userKey := []byte("account:alice")

	t1 := hlc.NewTimestamp(100, 0, 1)
	t2 := hlc.NewTimestamp(200, 0, 1)
	t3 := hlc.NewTimestamp(300, 0, 1)

	// Write at t1: $100
	_ = engine.Put(userKey, []byte("100"), t1)
	// Write at t2: $250
	_ = engine.Put(userKey, []byte("250"), t2)
	// Delete at t3
	_ = engine.Delete(userKey, t3)

	// Read before t1 -> Not Found
	t0 := hlc.NewTimestamp(50, 0, 1)
	_, _, err := engine.Get(userKey, t0)
	if err == nil || !errors.Is(err, core.ErrNotFound) {
		t.Fatalf("expected ErrNotFound at t0, got %v", err)
	}

	// Read between t1 and t2 -> $100
	t1_5 := hlc.NewTimestamp(150, 0, 1)
	val, ts, err := engine.Get(userKey, t1_5)
	if err != nil || string(val) != "100" || !ts.Equal(t1) {
		t.Fatalf("expected $100 at t1_5, got '%s' (err: %v)", string(val), err)
	}

	// Read between t2 and t3 -> $250
	t2_5 := hlc.NewTimestamp(250, 0, 1)
	val, ts, err = engine.Get(userKey, t2_5)
	if err != nil || string(val) != "250" || !ts.Equal(t2) {
		t.Fatalf("expected $250 at t2_5, got '%s' (err: %v)", string(val), err)
	}

	// Read after t3 (delete) -> Not Found
	t4 := hlc.NewTimestamp(400, 0, 1)
	_, _, err = engine.Get(userKey, t4)
	if err == nil || !errors.Is(err, core.ErrNotFound) {
		t.Fatalf("expected ErrNotFound after deletion at t4, got %v", err)
	}
}

func TestMVCCLockIntentCommitWorkflow(t *testing.T) {
	engine := NewEngine()
	userKey := []byte("stock:AAPL")

	startTS := hlc.NewTimestamp(100, 0, 1)
	lock := &Lock{
		Primary: userKey,
		TxnID:   "txn-trade-001",
		StartTS: startTS,
		Op:      core.OpPut,
		Value:   []byte("185.50"),
	}

	if err := engine.PutLock(userKey, lock); err != nil {
		t.Fatalf("failed to put lock: %v", err)
	}

	// Read at ts >= startTS must be blocked by the lock
	readTS := hlc.NewTimestamp(150, 0, 1)
	_, _, err := engine.Get(userKey, readTS)
	if err == nil || !errors.Is(err, core.ErrKeyLocked) {
		t.Fatalf("expected ErrKeyLocked during active lock, got %v", err)
	}

	// Commit lock at t=200
	commitTS := hlc.NewTimestamp(200, 0, 1)
	if err := engine.CommitLock(userKey, commitTS); err != nil {
		t.Fatalf("failed to commit lock: %v", err)
	}

	// Read now succeeds
	val, ts, err := engine.Get(userKey, commitTS)
	if err != nil || string(val) != "185.50" || !ts.Equal(commitTS) {
		t.Fatalf("expected committed value 185.50, got %s (err: %v)", string(val), err)
	}
}

func TestMVCCSnapshotIteratorAndVacuum(t *testing.T) {
	engine := NewEngine()

	// Insert versions for multiple keys
	k1 := []byte("users:001")
	k2 := []byte("users:002")

	_ = engine.Put(k1, []byte("Alice-v1"), hlc.NewTimestamp(10, 0, 1))
	_ = engine.Put(k1, []byte("Alice-v2"), hlc.NewTimestamp(20, 0, 1))
	_ = engine.Put(k1, []byte("Alice-v3"), hlc.NewTimestamp(30, 0, 1))

	_ = engine.Put(k2, []byte("Bob-v1"), hlc.NewTimestamp(15, 0, 1))

	// Snapshot iterator at t=25
	iter := engine.NewSnapshotIterator([]byte("users:"), hlc.NewTimestamp(25, 0, 1))
	var seen [][]byte
	for iter.Next() {
		entry := iter.Entry()
		seen = append(seen, entry.Value)
	}

	if len(seen) != 2 {
		t.Fatalf("expected 2 visible user keys, got %d", len(seen))
	}

	// Vacuum versions older than t=25
	reclaimed, err := engine.Vacuum(hlc.NewTimestamp(25, 0, 1))
	if err != nil {
		t.Fatalf("vacuum failed: %v", err)
	}
	if reclaimed < 1 {
		t.Fatalf("expected at least 1 obsolete version reclaimed, got %d", reclaimed)
	}

	// Verify Alice-v3 is still visible at t=30
	val, _, err := engine.Get(k1, hlc.NewTimestamp(30, 0, 1))
	if err != nil || !bytes.Equal(val, []byte("Alice-v3")) {
		t.Fatalf("latest version should remain intact after vacuum")
	}
}


func TestMVCCMalformedIntentFailsClosed(t *testing.T) {
	for _, raw := range [][]byte{[]byte("{"), []byte("null")} {
		t.Run(string(raw), func(t *testing.T) {
			e := NewEngine()
			key := []byte("synthetic-key")
			t1 := hlc.NewTimestamp(10, 0, 1)
			t2 := hlc.NewTimestamp(20, 0, 1)
			if err := e.Put(key, []byte("committed"), t1); err != nil {
				t.Fatal(err)
			}
			e.tree.Insert(EncodeLockKey(key), raw)
			if value, _, err := e.Get(key, t2); !errors.Is(err, ErrCorruptLock) || value != nil {
				t.Fatalf("malformed intent must not be treated as absent: %q, %v", value, err)
			}
			if err := e.PutLock(key, &Lock{TxnID: "new", StartTS: t2, Op: core.OpPut, Value: []byte("new")}); !errors.Is(err, ErrCorruptLock) {
				t.Fatal("malformed intent was overwritten")
			}
			if err := e.CommitLock(key, t2); !errors.Is(err, ErrCorruptLock) {
				t.Fatal("malformed intent was committed")
			}
			if lock, found, err := e.GetLockChecked(key); lock != nil || !found || !errors.Is(err, ErrCorruptLock) {
				t.Fatalf("checked lookup lost corruption: %v %v %v", lock, found, err)
			}
			if got, found := e.tree.Search(EncodeLockKey(key)); !found || !bytes.Equal(got, raw) {
				t.Fatalf("intent bytes were not preserved: %q", got)
			}
			// Explicit removal is an administrative repair operation.
			if err := e.DeleteLock(key); err != nil {
				t.Fatal(err)
			}
			value, ts, err := e.Get(key, t2)
			if err != nil || string(value) != "committed" || !ts.Equal(t1) {
				t.Fatalf("original version changed: %q %v %v", value, ts, err)
			}
		})
	}
}

func TestSnapshotIteratorOwnsPrefixAndPriorVersionIdentity(t *testing.T) {
	e := NewEngine()
	key := []byte("prefix-a")
	_ = e.Put(key, []byte("old"), hlc.NewTimestamp(10, 0, 1))
	_ = e.Put(key, []byte("new"), hlc.NewTimestamp(20, 0, 1))
	_ = e.Put([]byte("prefix-b"), []byte("other"), hlc.NewTimestamp(10, 0, 1))
	prefix := []byte("prefix-")
	it := e.NewSnapshotIterator(prefix, hlc.NewTimestamp(30, 0, 1))
	prefix[0] = 'X'
	if !it.Next() || string(it.Entry().Value) != "new" {
		t.Fatal("iterator prefix changed after its creation")
	}
	it.Entry().Key[0] = 'X'
	it.Entry().Value[0] = 'X'
	if !it.Next() || string(it.Entry().Key) != "prefix-b" || it.Next() {
		t.Fatal("mutating returned entry disturbed distinct-key traversal")
	}
	if got, _, err := e.Get(key, hlc.NewTimestamp(30, 0, 1)); err != nil || string(got) != "new" {
		t.Fatalf("iterator mutated stored record: %q %v", got, err)
	}
}

func TestPrewriteConflictUsesOnlyExactBinaryUserKey(t *testing.T) {
	key := []byte("a")
	foreign := []byte{'a', 0, 0}
	start := hlc.NewTimestamp(100, 0, 1)
	for _, tc := range []struct {
		name string
		foreignTS hlc.Timestamp
		targetTS hlc.Timestamp
		wantConflict bool
	}{
		{"foreign-newer-only", hlc.NewTimestamp(200, 0, 1), hlc.NewTimestamp(50, 0, 1), false},
		{"foreign-older-masks-newer-exact", hlc.NewTimestamp(20, 0, 1), hlc.NewTimestamp(200, 0, 1), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := NewEngine()
			_ = e.Put(foreign, []byte("foreign"), tc.foreignTS)
			_ = e.Put(key, []byte("target"), tc.targetTS)
			persisted := 0
			err := e.PutLockBeforePublish(key, &Lock{TxnID:"owner", StartTS:start, Op:core.OpPut, Value:[]byte("intent")}, func() error {
				persisted++
				return nil
			})
			if tc.wantConflict {
				if !errors.Is(err, ErrWriteConflict) || persisted != 0 {
					t.Fatalf("newer exact version must block prewrite before persistence: err=%v calls=%d", err, persisted)
				}
				if _, found := e.GetLock(key); found { t.Fatal("conflict published an intent") }
			} else if err != nil || persisted != 1 {
				t.Fatalf("foreign key cannot block prewrite: err=%v calls=%d", err, persisted)
			}
		})
	}
}


func TestVisibleVersionsUseTimestampOrderAndExactBinaryKeys(t *testing.T) {
	type version struct {
		key []byte
		ts hlc.Timestamp
		value string
		deleted bool
	}
	key := []byte("binary")
	foreign := append(EncodeVersionKey(key, hlc.NewTimestamp(20, 0, 1), false), 'z')
	tie := []byte("tie")
	signed := []byte("signed")
	empty := []byte{}
	rows := []version{
		{key, hlc.NewTimestamp(10,0,1), "old", false},
		{key, hlc.NewTimestamp(30,0,1), "", true},
		{foreign, hlc.NewTimestamp(15,0,1), "foreign", false},
		{tie, hlc.NewTimestamp(25,1,1), "node1", false},
		{tie, hlc.NewTimestamp(25,1,9), "node9", false},
		{signed, hlc.NewTimestamp(-2,0,1), "negative", false},
		{signed, hlc.NewTimestamp(1,0,1), "positive", false},
		{empty, hlc.NewTimestamp(10,0,1), "empty-old", false},
		{empty, hlc.NewTimestamp(15,0,1), "empty-new", false},
	}
	e := NewEngine()
	for _, v := range rows {
		if v.deleted {
			if err := e.Delete(v.key, v.ts); err != nil { t.Fatal(err) }
		} else if err := e.Put(v.key, []byte(v.value), v.ts); err != nil { t.Fatal(err) }
	}
	// Independent literal ordering of the timestamp tuple, not ART order.
	newer := func(a, b hlc.Timestamp) bool {
		if a.WallTime != b.WallTime { return a.WallTime > b.WallTime }
		if a.Logical != b.Logical { return a.Logical > b.Logical }
		return a.NodeID > b.NodeID
	}
	check := func(label string, at hlc.Timestamp) {
		t.Helper()
		expected := map[string]version{}
		for _, v := range rows {
			old, found := expected[string(v.key)]
			if !newer(v.ts,at) && (!found || newer(v.ts,old.ts)) {
				expected[string(v.key)] = v
			}
		}
		for _, k := range [][]byte{key, foreign, tie, signed, empty} {
			v, found := expected[string(k)]
			got, ts, err := e.Get(k,at)
			if !found || v.deleted {
				if !errors.Is(err,core.ErrNotFound) { t.Errorf("%s: key %x expected absent, got %q %v", label,k,got,err) }
			} else if err != nil || string(got)!=v.value || !ts.Equal(v.ts) {
				t.Errorf("%s: key %x expected %q at %v; got %q at %v (%v)", label,k,v.value,v.ts,got,ts,err)
			}
		}
		it:=e.NewSnapshotIterator(nil,at)
		seen:=map[string]bool{}
		var prior []byte
		for it.Next() {
			entry:=it.Entry()
			k:=string(entry.Key)
			want,found:=expected[k]
			if seen[k] || !found || want.deleted || string(entry.Value)!=want.value || !entry.Timestamp.Equal(want.ts) {
				t.Errorf("%s: incorrect/duplicate snapshot entry key=%x value=%q ts=%v",label,entry.Key,entry.Value,entry.Timestamp)
			}
			if len(seen)>0 && bytes.Compare(prior,entry.Key)>=0 { t.Errorf("%s: snapshot keys are not strictly ordered",label) }
			seen[k]=true
			prior=bytes.Clone(entry.Key)
		}
		for k,v:=range expected { if !v.deleted && !seen[k] { t.Errorf("%s: missing visible key %x", label,[]byte(k)) } }
	}
	check("before vacuum / tie",hlc.NewTimestamp(25,1,9))
	check("before vacuum / deleted",hlc.NewTimestamp(40,0,1))
	if _,err:=e.Vacuum(hlc.NewTimestamp(40,0,1));err!=nil { t.Fatal(err) }
	check("after vacuum",hlc.NewTimestamp(40,0,1))
	check("later",hlc.NewTimestamp(50,0,1))
}
