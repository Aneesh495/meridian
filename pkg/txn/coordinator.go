package txn

import (
	"bytes"
	"errors"
	"fmt"
	"sort"
	"sync"

	"github.com/Aneesh495/meridian/pkg/core"
	"github.com/Aneesh495/meridian/pkg/hlc"
	"github.com/Aneesh495/meridian/pkg/protocol"
)

var (
	ErrTxnRolledBack = errors.New("meridian/txn: transaction rolled back")
)

// StorageLookup allows coordinator to resolve shard engines directly or via network.
type StorageLookup interface {
	GetParticipant(key []byte) (*Participant, error)
}

// Coordinator orchestrates distributed 2-Phase Commit transactions.
type Coordinator struct {
	clock     *hlc.Clock
	lookup    StorageLookup
	woundWait *WoundWaitEngine
}

// NewCoordinator creates a new 2PC Coordinator.
func NewCoordinator(clock *hlc.Clock, lookup StorageLookup, ww *WoundWaitEngine) *Coordinator {
	return &Coordinator{
		clock:     clock,
		lookup:    lookup,
		woundWait: ww,
	}
}

// resolveParticipant treats a successful lookup without a participant as a
// routing failure rather than passing a nil pointer into a phase handler.
func (c *Coordinator) resolveParticipant(key []byte) (*Participant, error) {
	part, err := c.lookup.GetParticipant(key)
	if err != nil {
		return nil, fmt.Errorf("resolve transaction participant: %w", err)
	}
	if part == nil {
		return nil, errors.New("no participant for transaction key")
	}
	return part, nil
}

func phaseFailure(phase string, err error, responsePresent bool, detail string) error {
	if err != nil {
		return fmt.Errorf("%s failed: %w", phase, err)
	}
	if !responsePresent {
		return fmt.Errorf("%s failed: missing response", phase)
	}
	return fmt.Errorf("%s failed: %s", phase, detail)
}

// Begin initializes a new distributed transaction.
func (c *Coordinator) Begin(opts Options) *Transaction {
	startTS := c.clock.Now()
	txnID := core.TxnID(fmt.Sprintf("txn-%d-%s", startTS.WallTime, core.GenerateID(6)))

	return &Transaction{
		coord:     c,
		txnID:     txnID,
		startTS:   startTS,
		opts:      opts,
		writes:    make(map[string]Mutation),
		reads:     make(map[string][]byte),
		status:    core.TxnActive,
	}
}

// Clock returns the coordinator's Hybrid Logical Clock.
func (c *Coordinator) Clock() *hlc.Clock {
	return c.clock
}

// Transaction manages the lifecycle of an individual distributed ACID transaction.
type Transaction struct {
	mu        sync.RWMutex
	coord     *Coordinator
	txnID     core.TxnID
	startTS   hlc.Timestamp
	commitTS  hlc.Timestamp
	opts      Options
	writes    map[string]Mutation
	reads     map[string][]byte
	status    core.TxnStatus
}

// TxnID returns the unique transaction identifier.
func (tx *Transaction) TxnID() core.TxnID {
	return tx.txnID
}

// StartTS returns the transaction start timestamp.
func (tx *Transaction) StartTS() hlc.Timestamp {
	return tx.startTS
}

// Put buffers a write mutation.
func (tx *Transaction) Put(key []byte, value []byte) {
	tx.mu.Lock()
	defer tx.mu.Unlock()

	tx.writes[string(key)] = Mutation{
		Op:    core.OpPut,
		Key:   bytes.Clone(key),
		Value: bytes.Clone(value),
	}
}

// Delete buffers a deletion mutation.
func (tx *Transaction) Delete(key []byte) {
	tx.mu.Lock()
	defer tx.mu.Unlock()

	tx.writes[string(key)] = Mutation{
		Op:  core.OpDelete,
		Key: bytes.Clone(key),
	}
}

// Get reads the latest visible version of key at tx.startTS.
func (tx *Transaction) Get(key []byte) ([]byte, error) {
	tx.mu.Lock()
	// Check uncommitted local writes first
	if mut, ok := tx.writes[string(key)]; ok {
		tx.mu.Unlock()
		if mut.Op == core.OpDelete {
			return nil, core.ErrNotFound
		}
		return bytes.Clone(mut.Value), nil
	}
	tx.mu.Unlock()

	part, err := tx.coord.resolveParticipant(key)
	if err != nil {
		return nil, err
	}

	val, _, err := part.storage.Get(key, tx.startTS)
	if err != nil {
		return nil, err
	}

	tx.mu.Lock()
	tx.reads[string(key)] = bytes.Clone(val)
	tx.mu.Unlock()

	return bytes.Clone(val), nil
}

// orderedWriteKeys yields a bytewise stable order (Go strings compare bytes).
// The caller must hold tx.mu; no participant identity or map order is used.
func (tx *Transaction) orderedWriteKeys() []string {
	keys := make([]string, 0, len(tx.writes))
	for key := range tx.writes {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// Commit executes 2-Phase Commit across all participant shards.
func (tx *Transaction) Commit() error {
	tx.mu.Lock()
	defer tx.mu.Unlock()

	if tx.status != core.TxnActive {
		return core.ErrTxnNotActive
	}

	// Read-only transactions commit trivially
	if len(tx.writes) == 0 {
		tx.status = core.TxnCommitted
		return nil
	}

	// Verify transaction was not wounded
	if tx.coord.woundWait.IsWounded(tx.txnID) {
		tx.status = core.TxnAborted
		return core.ErrDeadlockVictim
	}

	// Group mutations by participant
	mutationsByPart := make(map[*Participant][]Mutation)
	var orderedParts []*Participant
	var primaryKey []byte
	var primaryPart *Participant

	for _, key := range tx.orderedWriteKeys() {
		mut := tx.writes[key]
		part, err := tx.coord.resolveParticipant(mut.Key)
		if err != nil {
			return err
		}
		if _, exists := mutationsByPart[part]; !exists {
			orderedParts = append(orderedParts, part)
		}
		mutationsByPart[part] = append(mutationsByPart[part], mut)
		if primaryPart == nil {
			primaryKey = mut.Key
			primaryPart = part
		}
	}

	// Phase 1: Prewrite primary lock first, then secondaries
	prewriteReq := &protocol.PrewriteRequest{
		TxnID:       tx.txnID,
		PrimaryLock: primaryKey,
		LockTTL:     uint64(tx.opts.LockTTL.Milliseconds()),
		StartTS:     tx.startTS,
		MinCommitTS: tx.coord.clock.Now(),
		Mutations:   mutationsByPart[primaryPart],
	}

	resp, err := primaryPart.HandlePrewrite(prewriteReq)
	if err != nil || resp == nil || !resp.Success {
		_ = tx.rollbackLocked(mutationsByPart)
		detail := ""
		if resp != nil {
			detail = resp.Error
		}
		return phaseFailure("primary prewrite", err, resp != nil, detail)
	}

	// Prewrite secondaries
	for _, part := range orderedParts {
		muts := mutationsByPart[part]
		if part == primaryPart {
			continue
		}
		secReq := &protocol.PrewriteRequest{
			TxnID:       tx.txnID,
			PrimaryLock: primaryKey,
			LockTTL:     uint64(tx.opts.LockTTL.Milliseconds()),
			StartTS:     tx.startTS,
			MinCommitTS: tx.coord.clock.Now(),
			Mutations:   muts,
		}
		resp, err := part.HandlePrewrite(secReq)
		if err != nil || resp == nil || !resp.Success {
			_ = tx.rollbackLocked(mutationsByPart)
			detail := ""
			if resp != nil {
				detail = resp.Error
			}
			return phaseFailure("secondary prewrite", err, resp != nil, detail)
		}
	}

	// Phase 2: Commit
	// Commit primary key first
	tx.commitTS = tx.coord.clock.Now()
	commitReq := &protocol.CommitRequest{
		TxnID:    tx.txnID,
		CommitTS: tx.commitTS,
		Keys:     [][]byte{primaryKey},
	}

	commitResp, err := primaryPart.HandleCommit(commitReq)
	if err != nil || commitResp == nil || !commitResp.Success {
		_ = tx.rollbackLocked(mutationsByPart)
		detail := ""
		if commitResp != nil {
			detail = commitResp.Error
		}
		return phaseFailure("primary commit", err, commitResp != nil, detail)
	}

	// Primary committed! Transaction is now officially committed.
	tx.status = core.TxnCommitted

	// Asynchronously or sequentially commit all secondaries
	for _, part := range orderedParts {
		muts := mutationsByPart[part]
		var secKeys [][]byte
		for _, m := range muts {
			if string(m.Key) != string(primaryKey) {
				secKeys = append(secKeys, m.Key)
			}
		}
		if len(secKeys) > 0 {
			secCommitReq := &protocol.CommitRequest{
				TxnID:    tx.txnID,
				CommitTS: tx.commitTS,
				Keys:     secKeys,
			}
			_, _ = part.HandleCommit(secCommitReq)
		}
	}

	return nil
}

// Rollback aborts the transaction and releases all held locks.
func (tx *Transaction) Rollback() error {
	tx.mu.Lock()
	defer tx.mu.Unlock()

	if tx.status != core.TxnActive {
		return nil
	}

	mutationsByPart := make(map[*Participant][]Mutation)
	var routeErr error
	for _, mut := range tx.writes {
		part, err := tx.coord.resolveParticipant(mut.Key)
		if err != nil {
			routeErr = errors.Join(routeErr, err)
			continue
		}
		mutationsByPart[part] = append(mutationsByPart[part], mut)
	}

	return errors.Join(routeErr, tx.rollbackLocked(mutationsByPart))
}

func (tx *Transaction) rollbackLocked(mutationsByPart map[*Participant][]Mutation) error {
	tx.status = core.TxnAborted
	for part, muts := range mutationsByPart {
		keys := make([][]byte, len(muts))
		for i, m := range muts {
			keys[i] = m.Key
		}
		_, _ = part.HandleRollback(&protocol.RollbackRequest{
			TxnID: tx.txnID,
			Keys:  keys,
		})
	}
	return nil
}
