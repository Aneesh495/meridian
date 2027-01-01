package storage

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"

	"github.com/Aneesh495/meridian/pkg/core"
	"github.com/Aneesh495/meridian/pkg/hlc"
	"github.com/Aneesh495/meridian/pkg/storage/block"
	"github.com/Aneesh495/meridian/pkg/storage/mvcc"
	"github.com/Aneesh495/meridian/pkg/storage/wal"
)

// Options configures the storage engine parameters.
type Options struct {
	DataDir        string
	MaxSegmentSize uint64
	SyncMode       wal.SyncMode
	CacheSizeBytes int
}

// DefaultOptions provides standard defaults for storage engines.
var DefaultOptions = Options{
	DataDir:        ".data/storage",
	MaxSegmentSize: 64 * 1024 * 1024,
	SyncMode:       wal.SyncEveryWrite,
	CacheSizeBytes: 64 * 1024 * 1024,
}

// Engine provides durable multi-version transactional key-value storage.
type Engine struct {
	mu        sync.RWMutex
	opts      Options
	walWriter *wal.Writer
	mvcc      *mvcc.Engine
	cache     *block.Cache
	lastTerm  core.Term
	lastIndex core.Index
	closed    bool
	decisions map[txnDecisionKey]TxnDecision
}

// Open initializes or recovers a storage engine from disk.
func Open(opts Options) (*Engine, error) {
	// A node started with a fresh --data path has no directory yet; create it
	// so the first WAL segment can be written.
	if opts.DataDir != "" {
		if err := os.MkdirAll(opts.DataDir, 0o755); err != nil {
			return nil, fmt.Errorf("failed to create data directory %s: %w", opts.DataDir, err)
		}
	}

	// First run crash recovery on existing WAL segments
	recResult, err := wal.Recover(opts.DataDir)
	if err != nil {
		return nil, fmt.Errorf("storage engine recovery failed: %w", err)
	}

	mvccEngine := mvcc.NewEngine()
	decisions := make(map[txnDecisionKey]TxnDecision)

	// Replay each mutation and intent transition in the original log order.
	for _, rec := range recResult.Records {
		if err := replayStorageRecord(mvccEngine, decisions, rec); err != nil {
			for _, seg := range recResult.Segments { _ = seg.Close() }
			return nil, fmt.Errorf("storage replay index %d: %w", rec.Index, err)
		}
	}

	var nextSegID uint64 = 1
	for _, s := range recResult.Segments {
		if s.ID() >= nextSegID {
			nextSegID = s.ID() + 1
		}
		_ = s.Close()
	}

	// Open WAL writer for new appends
	writer, err := wal.NewWriterWithStartID(opts.DataDir, nextSegID, opts.MaxSegmentSize, opts.SyncMode)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize WAL writer: %w", err)
	}

	cache := block.NewCache(opts.CacheSizeBytes)

	return &Engine{
		opts:      opts,
		walWriter: writer,
		mvcc:      mvccEngine,
		cache:     cache,
		lastTerm:  recResult.LastTerm,
		lastIndex: recResult.LastIndex,
		decisions: decisions,
	}, nil
}

// TxnDecisionState reports the local WAL-derived outcome for one key/owner.
// It is not a cross-shard or consensus decision.
type TxnDecisionState uint8

const (
	TxnDecisionAbsent TxnDecisionState = iota
	TxnDecisionPrepared
	TxnDecisionCommitted
	TxnDecisionRolledBack
	TxnDecisionUnknown
)

type TxnDecision struct {
	State TxnDecisionState
	CommitTS hlc.Timestamp
}

type txnDecisionKey struct {
	key string
	txnID core.TxnID
}

func decisionKey(key []byte, txnID core.TxnID) txnDecisionKey {
	return txnDecisionKey{string(key), txnID}
}

// QueryTxnDecision distinguishes absence, matching live prepare, durable
// terminal decisions, and a local write whose outcome needs restart recovery.
func (e *Engine) QueryTxnDecision(key []byte, txnID core.TxnID) (TxnDecision, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed { return TxnDecision{}, core.ErrClosed }
	if txnID == "" { return TxnDecision{}, core.ErrTxnNotActive }
	if decision, found := e.decisions[decisionKey(key, txnID)]; found {
		return decision, nil
	}
	lock, found, err := e.mvcc.GetLockChecked(key)
	if err != nil { return TxnDecision{}, err }
	if found && lock.TxnID == txnID {
		return TxnDecision{State: TxnDecisionPrepared}, nil
	}
	return TxnDecision{State: TxnDecisionAbsent}, nil
}

func commitRetry(decision TxnDecision, commitTS hlc.Timestamp) error {
	switch decision.State {
	case TxnDecisionCommitted:
		if decision.CommitTS == commitTS { return nil }
		return core.ErrTxnConflict
	case TxnDecisionRolledBack:
		return core.ErrTxnAborted
	default:
		return core.ErrWriteOutcomeUnknown
	}
}

func rollbackRetry(decision TxnDecision) error {
	switch decision.State {
	case TxnDecisionCommitted:
		return core.ErrTxnConflict
	case TxnDecisionRolledBack:
		return nil
	default:
		return core.ErrWriteOutcomeUnknown
	}
}

// txnRecord is a local, versioned WAL transition. Its operation is recorded
// in the enclosing WAL header; the owner is checked before every resolution.
type txnRecord struct {
	Version  int           `json:"version"`
	Kind     core.OpType   `json:"kind"`
	Key      []byte        `json:"key"`
	TxnID    core.TxnID    `json:"txn_id"`
	Lock     *mvcc.Lock    `json:"lock,omitempty"`
	CommitTS hlc.Timestamp `json:"commit_ts"`
}

func validIntent(lock *mvcc.Lock) bool {
	return lock != nil && lock.TxnID != "" && (lock.Op == core.OpPut || lock.Op == core.OpDelete)
}

func decodeStoragePayload(payload []byte, dst any, required ...string) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(payload, &fields); err != nil { return err }
	for _, field := range required {
		if _, ok := fields[field]; !ok { return fmt.Errorf("missing WAL field %q", field) }
	}
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	return decoder.Decode(dst)
}

func replayStorageRecord(engine *mvcc.Engine, decisions map[txnDecisionKey]TxnDecision, rec wal.Record) error {
	switch rec.Type {
	case core.OpPut, core.OpDelete:
		var item *struct {
			Key []byte `json:"k"`
			Value []byte `json:"v"`
			TS hlc.Timestamp `json:"t"`
		}
		required := []string{"k", "t"}
		if rec.Type == core.OpPut { required = append(required, "v") }
		if err := decodeStoragePayload(rec.Payload, &item, required...); err != nil { return err }
		if item == nil { return fmt.Errorf("null committed WAL record") }
		if rec.Type == core.OpPut { return engine.Put(item.Key, item.Value, item.TS) }
		return engine.Delete(item.Key, item.TS)
	case core.OpTxnPrepare, core.OpTxnCommit, core.OpTxnRollback:
		var item *txnRecord
		if err := decodeStoragePayload(rec.Payload, &item, "version", "kind", "key", "txn_id", "commit_ts"); err != nil { return err }
		if item == nil || item.Version != 1 || item.Kind != rec.Type || item.TxnID == "" {
			return fmt.Errorf("invalid versioned transaction WAL record")
		}
		key := decisionKey(item.Key, item.TxnID)
		if _, terminal := decisions[key]; terminal { return fmt.Errorf("transaction WAL transition after terminal decision") }
		if rec.Type == core.OpTxnPrepare {
			if !validIntent(item.Lock) || item.Lock.TxnID != item.TxnID {
				return fmt.Errorf("invalid prepared WAL intent")
			}
			return engine.PutLock(item.Key, item.Lock)
		}
		if item.Lock != nil { return fmt.Errorf("unexpected lock in resolution record") }
		lock, found, err := engine.GetLockChecked(item.Key)
		if err != nil { return err }
		if !found || lock.TxnID != item.TxnID { return fmt.Errorf("resolution without matching prepared intent") }
		if rec.Type == core.OpTxnCommit {
			if err := engine.CommitLock(item.Key, item.CommitTS); err != nil { return err }
			decisions[key] = TxnDecision{State: TxnDecisionCommitted, CommitTS: item.CommitTS}
			return nil
		}
		if err := engine.RollbackLock(item.Key); err != nil { return err }
		decisions[key] = TxnDecision{State: TxnDecisionRolledBack}
		return nil
	default:
		return fmt.Errorf("unsupported storage WAL operation %v", rec.Type)
	}
}

func (e *Engine) appendTxnRecord(op core.OpType, item txnRecord) error {
	item.Version = 1
	item.Kind = op
	payload, err := json.Marshal(item)
	if err != nil { return err }
	index := e.lastIndex + 1
	if err := e.walWriter.Append(wal.Record{Type: op, Term: e.lastTerm, Index: index, Payload: payload}); err != nil {
		return err
	}
	e.lastIndex = index
	// Preparing and resolving require a durable boundary even when ordinary
	// nontransactional writes are configured for periodic synchronization.
	if e.opts.SyncMode != wal.SyncEveryWrite {
		if err := e.walWriter.Sync(); err != nil { return err }
	}
	return nil
}

// Put writes and commits a key-value pair at commitTS, appending to WAL.
func (e *Engine) Put(key []byte, value []byte, commitTS hlc.Timestamp) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.closed {
		return core.ErrClosed
	}

	payload, err := json.Marshal(struct {
		Key   []byte        `json:"k"`
		Value []byte        `json:"v"`
		TS    hlc.Timestamp `json:"t"`
	}{
		Key:   key,
		Value: value,
		TS:    commitTS,
	})
	if err != nil {
		return err
	}

	e.lastIndex++
	rec := wal.Record{
		Type:    core.OpPut,
		Term:    e.lastTerm,
		Index:   e.lastIndex,
		Payload: payload,
	}

	if err := e.walWriter.Append(rec); err != nil {
		return err
	}

	if err := e.mvcc.Put(key, value, commitTS); err != nil {
		return err
	}
	e.cache.Put(string(key), value)

	return nil
}

// Delete marks a key deleted with a tombstone at commitTS.
func (e *Engine) Delete(key []byte, commitTS hlc.Timestamp) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.closed {
		return core.ErrClosed
	}

	payload, err := json.Marshal(struct {
		Key []byte        `json:"k"`
		TS  hlc.Timestamp `json:"t"`
	}{
		Key: key,
		TS:  commitTS,
	})
	if err != nil {
		return err
	}

	e.lastIndex++
	rec := wal.Record{
		Type:    core.OpDelete,
		Term:    e.lastTerm,
		Index:   e.lastIndex,
		Payload: payload,
	}

	if err := e.walWriter.Append(rec); err != nil {
		return err
	}

	return e.mvcc.Delete(key, commitTS)
}

// Get reads the key value visible at readTS.
func (e *Engine) Get(key []byte, readTS hlc.Timestamp) ([]byte, hlc.Timestamp, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()

	if e.closed {
		return nil, hlc.ZeroTimestamp, core.ErrClosed
	}

	return e.mvcc.Get(key, readTS)
}

// PutLock registers a prepared intent only after persisting the validated mutation.
func (e *Engine) PutLock(key []byte, lock *mvcc.Lock) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed { return core.ErrClosed }
	if !validIntent(lock) { return fmt.Errorf("invalid prepared intent") }
	identity := decisionKey(key, lock.TxnID)
	if decision, found := e.decisions[identity]; found {
		switch decision.State {
		case TxnDecisionUnknown: return core.ErrWriteOutcomeUnknown
		case TxnDecisionRolledBack: return core.ErrTxnAborted
		default: return core.ErrTxnConflict
		}
	}
	err := e.mvcc.PutLockBeforePublish(key, lock, func() error {
		return e.appendTxnRecord(core.OpTxnPrepare, txnRecord{Key: key, TxnID: lock.TxnID, Lock: lock})
	})
	if errors.Is(err, core.ErrWriteOutcomeUnknown) {
		// A possibly durable prepare must conservatively block conflicting
		// access until recovery establishes the actual WAL prefix.
		_ = e.mvcc.PutLock(key, lock)
		e.decisions[identity] = TxnDecision{State: TxnDecisionUnknown}
	}
	return err
}

// CommitLock resolves the current intent (legacy local API).
func (e *Engine) CommitLock(key []byte, commitTS hlc.Timestamp) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed { return core.ErrClosed }
	lock, found, err := e.mvcc.GetLockChecked(key)
	if err != nil { return err }
	if !found { return core.ErrNotFound }
	return e.commitOwnedLocked(key, lock, commitTS)
}

// RollbackLock removes the current intent (legacy local API).
func (e *Engine) RollbackLock(key []byte) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed { return core.ErrClosed }
	lock, found, err := e.mvcc.GetLockChecked(key)
	if err != nil || !found { return err }
	return e.rollbackOwnedLocked(key, lock)
}

// CommitOwnedLock persists the owner's local resolution before MVCC publication.
func (e *Engine) CommitOwnedLock(key []byte, txnID core.TxnID, commitTS hlc.Timestamp) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed { return core.ErrClosed }
	if decision, found := e.decisions[decisionKey(key, txnID)]; found {
		return commitRetry(decision, commitTS)
	}
	lock, found, err := e.mvcc.GetLockChecked(key)
	if err != nil { return err }
	if !found { return core.ErrNotFound }
	if lock.TxnID != txnID || txnID == "" { return core.ErrKeyLocked }
	return e.commitOwnedLocked(key, lock, commitTS)
}

func (e *Engine) commitOwnedLocked(key []byte, lock *mvcc.Lock, commitTS hlc.Timestamp) error {
	if !validIntent(lock) { return fmt.Errorf("invalid intent resolution") }
	identity := decisionKey(key, lock.TxnID)
	if decision, found := e.decisions[identity]; found { return commitRetry(decision, commitTS) }
	if err := e.appendTxnRecord(core.OpTxnCommit, txnRecord{Key: key, TxnID: lock.TxnID, CommitTS: commitTS}); err != nil {
		if errors.Is(err, core.ErrWriteOutcomeUnknown) {
			e.decisions[identity] = TxnDecision{State: TxnDecisionUnknown}
		}
		return err
	}
	if err := e.mvcc.CommitLock(key, commitTS); err != nil {
		e.decisions[identity] = TxnDecision{State: TxnDecisionUnknown}
		return fmt.Errorf("%w: committed WAL record but MVCC resolution failed: %v", core.ErrWriteOutcomeUnknown, err)
	}
	e.decisions[identity] = TxnDecision{State: TxnDecisionCommitted, CommitTS: commitTS}
	return nil
}

// RollbackOwnedLock is idempotent for absent/unrelated intents and matching aborts.
// A committed owner cannot be rolled back.
func (e *Engine) RollbackOwnedLock(key []byte, txnID core.TxnID) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed { return core.ErrClosed }
	if decision, found := e.decisions[decisionKey(key, txnID)]; found {
		return rollbackRetry(decision)
	}
	lock, found, err := e.mvcc.GetLockChecked(key)
	if err != nil { return err }
	if !found || lock.TxnID != txnID || txnID == "" { return nil }
	return e.rollbackOwnedLocked(key, lock)
}

func (e *Engine) rollbackOwnedLocked(key []byte, lock *mvcc.Lock) error {
	if !validIntent(lock) { return fmt.Errorf("invalid rollback intent") }
	identity := decisionKey(key, lock.TxnID)
	if decision, found := e.decisions[identity]; found { return rollbackRetry(decision) }
	if err := e.appendTxnRecord(core.OpTxnRollback, txnRecord{Key: key, TxnID: lock.TxnID}); err != nil {
		if errors.Is(err, core.ErrWriteOutcomeUnknown) {
			e.decisions[identity] = TxnDecision{State: TxnDecisionUnknown}
		}
		return err
	}
	if err := e.mvcc.RollbackLock(key); err != nil {
		e.decisions[identity] = TxnDecision{State: TxnDecisionUnknown}
		return fmt.Errorf("%w: rollback record persisted but MVCC resolution failed: %v", core.ErrWriteOutcomeUnknown, err)
	}
	e.decisions[identity] = TxnDecision{State: TxnDecisionRolledBack}
	return nil
}

// NewSnapshotIterator creates an iterator over keys with prefix visible at readTS.
func (e *Engine) NewSnapshotIterator(prefix []byte, readTS hlc.Timestamp) *mvcc.SnapshotIterator {
	e.mu.RLock()
	defer e.mu.RUnlock()

	return e.mvcc.NewSnapshotIterator(prefix, readTS)
}

// Sync flushes the WAL to disk.
func (e *Engine) Sync() error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.closed {
		return core.ErrClosed
	}

	return e.walWriter.Sync()
}

// Close gracefully closes the storage engine.
func (e *Engine) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.closed {
		return nil
	}
	e.closed = true
	return e.walWriter.Close()
}
