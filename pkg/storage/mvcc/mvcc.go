package mvcc

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	"github.com/Aneesh495/meridian/pkg/core"
	"github.com/Aneesh495/meridian/pkg/hlc"
	"github.com/Aneesh495/meridian/pkg/storage/art"
)

var (
	ErrWriteConflict = errors.New("meridian/mvcc: write-write conflict with newer version")
	ErrCorruptLock = errors.New("meridian/mvcc: corrupt lock intent")
)

// Lock represents an in-flight transaction lock intent.
type Lock struct {
	Primary     []byte        `json:"primary"`
	TxnID       core.TxnID    `json:"txn_id"`
	StartTS     hlc.Timestamp `json:"start_ts"`
	MinCommitTS hlc.Timestamp `json:"min_commit_ts"`
	TTL         uint64        `json:"ttl"`
	Op          core.OpType   `json:"op"`
	Value       []byte        `json:"value"`
}

// decodeLock rejects malformed and null records. A present but unreadable
// intent must never be treated as an unlocked key.
func decodeLock(data []byte) (*Lock, error) {
	var lock *Lock
	if err := json.Unmarshal(data, &lock); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCorruptLock, err)
	}
	if lock == nil {
		return nil, ErrCorruptLock
	}
	return lock, nil
}

// Engine coordinates multi-version read/write transactions backed by an Adaptive Radix Tree.
type Engine struct {
	mu   sync.RWMutex
	tree *art.Tree
}

// NewEngine creates a new MVCC storage engine.
func NewEngine() *Engine {
	return &Engine{
		tree: art.NewTree(),
	}
}

// Put writes a committed key-value version at commitTS.
func (e *Engine) Put(userKey []byte, value []byte, commitTS hlc.Timestamp) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	vKey := EncodeVersionKey(userKey, commitTS, false)
	e.tree.Insert(vKey, value)
	return nil
}

// Delete records a committed deletion tombstone at commitTS.
func (e *Engine) Delete(userKey []byte, commitTS hlc.Timestamp) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	vKey := EncodeVersionKey(userKey, commitTS, true)
	e.tree.Insert(vKey, nil)
	return nil
}

// Get reads the latest visible value of userKey at readTS.
func (e *Engine) Get(userKey []byte, readTS hlc.Timestamp) ([]byte, hlc.Timestamp, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()

	// Check if key is currently locked by a pending transaction
	lockKey := EncodeLockKey(userKey)
	if lockBytes, found := e.tree.Search(lockKey); found {
		lock, err := decodeLock(lockBytes)
		if err != nil {
			return nil, hlc.ZeroTimestamp, err
		}
		// If lock was placed before or at readTS, read is blocked.
		if !readTS.Less(lock.StartTS) {
			return nil, hlc.ZeroTimestamp, core.ErrKeyLocked
		}
	}

	// Iterate over versions for this key
	prefix := make([]byte, len(userKey)+1)
	copy(prefix, userKey)
	prefix[len(userKey)] = byte(TagVersion)

	it := e.tree.NewIterator(prefix)
	var best visibleVersion
	var found bool
	for it.HasNext() {
		leaf, ok := it.Next()
		if !ok {
			break
		}

		uKey, ts, isTombstone, err := DecodeVersionKey(leaf.Key)
		if err != nil || !bytes.Equal(uKey, userKey) {
			continue
		}

		// The stored encoding is not the HLC total order (NodeID and
		// signed wall time in particular). Compare decoded timestamps.
		if !readTS.Less(ts) && (!found || versionAfter(ts, isTombstone, best)) {
			best = visibleVersion{timestamp: ts, tombstone: isTombstone, value: leaf.Value}
			found = true
		}
	}

	if !found {
		return nil, hlc.ZeroTimestamp, core.ErrNotFound
	}
	if best.tombstone {
		return nil, best.timestamp, core.ErrNotFound
	}
	return best.value, best.timestamp, nil
}

// PutLock registers a write intent lock for userKey.
func (e *Engine) PutLock(userKey []byte, lock *Lock) error {
	return e.PutLockBeforePublish(userKey, lock, nil)
}

// PutLockBeforePublish runs the persistence callback after validation, but before
// exposing the lock, under the same MVCC lock.
func (e *Engine) PutLockBeforePublish(userKey []byte, lock *Lock, before func() error) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if lock == nil {
		return ErrCorruptLock
	}
	lockKey := EncodeLockKey(userKey)
	// Check if already locked.
	if existingBytes, found := e.tree.Search(lockKey); found {
		existing, err := decodeLock(existingBytes)
		if err != nil {
			return err
		}
		if existing.TxnID != lock.TxnID {
			return core.ErrKeyLocked
		}
	}

	// Verify no newer committed version exists beyond lock.StartTS
	prefix := make([]byte, len(userKey)+1)
	copy(prefix, userKey)
	prefix[len(userKey)] = byte(TagVersion)

	it := e.tree.NewIterator(prefix)
	// Binary user keys can contain the version delimiter. The raw prefix
	// may therefore contain records belonging to other keys. A conflicting
	// version must match the exact decoded user key, regardless of order.
	for it.HasNext() {
		leaf, ok := it.Next()
		if !ok {
			break
		}
		key, versionTS, _, err := DecodeVersionKey(leaf.Key)
		if err == nil && bytes.Equal(key, userKey) && lock.StartTS.Less(versionTS) {
			return ErrWriteConflict
		}
	}

	data, err := json.Marshal(lock)
	if err != nil {
		return err
	}
	if before != nil {
		if err := before(); err != nil { return err }
	}

	e.tree.Insert(lockKey, data)
	return nil
}

// GetLock retrieves a readable active intent. Use GetLockChecked when
// absence and corruption must be distinguished, such as ownership checks.
func (e *Engine) GetLock(userKey []byte) (*Lock, bool) {
	lock, found, err := e.GetLockChecked(userKey)
	return lock, found && err == nil
}

// GetLockChecked distinguishes absent, readable, and corrupt lock records.
func (e *Engine) GetLockChecked(userKey []byte) (*Lock, bool, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()

	data, found := e.tree.Search(EncodeLockKey(userKey))
	if !found {
		return nil, false, nil
	}
	lock, err := decodeLock(data)
	return lock, true, err
}

// DeleteLock removes a lock intent from userKey.
func (e *Engine) DeleteLock(userKey []byte) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	lockKey := EncodeLockKey(userKey)
	e.tree.Delete(lockKey)
	return nil
}

// CommitLock converts a write intent lock into a committed version and deletes the lock.
func (e *Engine) CommitLock(userKey []byte, commitTS hlc.Timestamp) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	lockKey := EncodeLockKey(userKey)
	lockBytes, found := e.tree.Search(lockKey)
	if !found {
		return core.ErrNotFound
	}

	lock, err := decodeLock(lockBytes)
	if err != nil {
		return err
	}

	// Remove lock
	e.tree.Delete(lockKey)

	// Write committed version or tombstone
	isTombstone := (lock.Op == core.OpDelete)
	vKey := EncodeVersionKey(userKey, commitTS, isTombstone)
	e.tree.Insert(vKey, lock.Value)

	return nil
}

// RollbackLock removes the write intent lock without creating a version.
func (e *Engine) RollbackLock(userKey []byte) error {
	return e.DeleteLock(userKey)
}
