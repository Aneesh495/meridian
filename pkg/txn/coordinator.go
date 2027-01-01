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
	"github.com/Aneesh495/meridian/pkg/storage"
)

var (
	ErrTxnRolledBack      = errors.New("meridian/txn: transaction rolled back")
	ErrRollbackIncomplete = errors.New("meridian/txn: rollback cleanup incomplete")
	// ErrCommitIncomplete means the primary decision committed but one or
	// more secondary resolutions failed. It is not an aborted transaction.
	ErrCommitIncomplete = errors.New("meridian/txn: primary committed; secondary resolution incomplete")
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
	abortErr  error
	commitErr error
	// Frozen when the primary decision is requested; recovery never uses a later mutation map.
	decisionKeys []string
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

	if tx.commitErr != nil {
		return tx.commitErr
	}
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
		cleanupErr := tx.rollbackLocked(mutationsByPart, orderedParts)
		detail := ""
		if resp != nil {
			detail = resp.Error
		}
		return errors.Join(phaseFailure("primary prewrite", err, resp != nil, detail), cleanupErr)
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
			cleanupErr := tx.rollbackLocked(mutationsByPart, orderedParts)
			detail := ""
			if resp != nil {
				detail = resp.Error
			}
			return errors.Join(phaseFailure("secondary prewrite", err, resp != nil, detail), cleanupErr)
		}
	}

	// Phase 2: Commit
	// Freeze the exact prepared cohort before requesting the primary decision.
	tx.decisionKeys = tx.orderedWriteKeys()
	// Commit primary key first
	tx.commitTS = tx.coord.clock.Now()
	commitReq := &protocol.CommitRequest{
		TxnID:    tx.txnID,
		CommitTS: tx.commitTS,
		Keys:     [][]byte{primaryKey},
	}

	commitResp, err := primaryPart.HandleCommit(commitReq)
	if err != nil || commitResp == nil || !commitResp.Success || commitResp.OutcomeUnknown {
		detail := ""
		if commitResp != nil {
			detail = commitResp.Error
		}
		failure := phaseFailure("primary commit", err, commitResp != nil, detail)
		if err != nil || commitResp == nil || commitResp.OutcomeUnknown {
			// An error or absent response after requesting the primary decision
			// is not proof that the primary aborted. Preserve prepared intents
			// and the original timestamp for a future recovery protocol.
			tx.status = core.TxnPrewritten
			tx.commitErr = errors.Join(core.ErrWriteOutcomeUnknown, failure)
			return tx.commitErr
		}
		// An explicit local negative response without an ambiguous write
		// error is a known rejection before the primary decision.
		cleanupErr := tx.rollbackLocked(mutationsByPart, orderedParts)
		return errors.Join(failure, cleanupErr)
	}

	// Primary committed! Transaction is now officially committed.
	tx.status = core.TxnCommitted

	// Resolve every secondary even if an earlier participant failed.
	// Once the primary commits, rollback is no longer a valid recovery.
	var secondaryErr error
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
			resp, err := part.HandleCommit(secCommitReq)
			if err != nil || resp == nil || !resp.Success {
				detail := ""
				if resp != nil {
					detail = resp.Error
				}
				secondaryErr = errors.Join(secondaryErr,
					phaseFailure(fmt.Sprintf("secondary commit shard %v", part.shardID), err, resp != nil, detail))
			}
		}
	}

	if secondaryErr != nil {
		tx.commitErr = errors.Join(ErrCommitIncomplete, secondaryErr)
	}
	return tx.commitErr
}


// ResolveCommit retries only the reconciliation of an existing primary decision.
// It never chooses a new commit timestamp or starts a new transaction. The
// caller must retain this transaction handle; coordinator restart recovery of
// a lost handle and replicated routing remain separate protocols.
func (tx *Transaction) ResolveCommit() error {
	tx.mu.Lock()
	defer tx.mu.Unlock()

	if tx.status == core.TxnCommitted && tx.commitErr == nil {
		return nil
	}
	if len(tx.decisionKeys) == 0 {
		return core.ErrTxnNotActive
	}
	primary := []byte(tx.decisionKeys[0])
	if tx.status == core.TxnPrewritten && errors.Is(tx.commitErr, core.ErrWriteOutcomeUnknown) {
		part, err := tx.coord.resolveParticipant(primary)
		if err != nil {
			tx.commitErr = errors.Join(core.ErrWriteOutcomeUnknown, err)
			return tx.commitErr
		}
		decision, err := part.storage.QueryTxnDecision(primary, tx.txnID)
		if err != nil {
			tx.commitErr = errors.Join(core.ErrWriteOutcomeUnknown, err)
			return tx.commitErr
		}
		switch decision.State {
		case storage.TxnDecisionCommitted:
			if decision.CommitTS != tx.commitTS {
				tx.commitErr = errors.Join(core.ErrWriteOutcomeUnknown, core.ErrTxnConflict)
				return tx.commitErr
			}
			tx.status = core.TxnCommitted
			tx.commitErr = ErrCommitIncomplete
		case storage.TxnDecisionRolledBack:
			tx.status = core.TxnAborted
			tx.commitErr = ErrTxnRolledBack
		default:
			// A missing, prepared, or uncertain primary is not an abort.
			return tx.commitErr
		}
	}
	if tx.status == core.TxnAborted && errors.Is(tx.commitErr, ErrTxnRolledBack) {
		// A durable primary rollback is the authority for secondary cleanup.
		var cleanup error
		for _, key := range tx.decisionKeys[1:] {
			part, err := tx.coord.resolveParticipant([]byte(key))
			if err == nil {
				var response *protocol.RollbackResponse
				response, err = part.HandleRollback(&protocol.RollbackRequest{
					TxnID: tx.txnID, Keys: [][]byte{[]byte(key)},
				})
				if err == nil && (response == nil || !response.Success) {
					detail := ""
					if response != nil { detail = response.Error }
					err = phaseFailure("secondary rollback", nil, response != nil, detail)
				}
			}
			if err != nil { cleanup = errors.Join(cleanup, fmt.Errorf("secondary %q: %w", key, err)) }
		}
		tx.commitErr = ErrTxnRolledBack
		if cleanup != nil { tx.commitErr = errors.Join(tx.commitErr, ErrRollbackIncomplete, cleanup) }
		tx.abortErr = tx.commitErr
		return tx.commitErr
	}
	if tx.status != core.TxnCommitted || !errors.Is(tx.commitErr, ErrCommitIncomplete) {
		return core.ErrTxnNotActive
	}

	// Resolve individually rather than reusing an earlier routing snapshot.
	// A missing route/failing key cannot prevent healthy later keys from
	// reaching the same already-authoritative timestamp.
	var secondaryErr error
	for _, key := range tx.decisionKeys[1:] {
		part, err := tx.coord.resolveParticipant([]byte(key))
		if err == nil {
			var response *protocol.CommitResponse
			response, err = part.HandleCommit(&protocol.CommitRequest{
				TxnID: tx.txnID, CommitTS: tx.commitTS, Keys: [][]byte{[]byte(key)},
			})
			if err == nil && (response == nil || !response.Success) {
				detail := ""
				if response != nil { detail = response.Error }
				err = phaseFailure("secondary commit", nil, response != nil, detail)
			}
		}
		if err != nil { secondaryErr = errors.Join(secondaryErr, fmt.Errorf("secondary %q: %w", key, err)) }
	}
	tx.commitErr = nil
	if secondaryErr != nil {
		tx.commitErr = errors.Join(ErrCommitIncomplete, secondaryErr)
	}
	return tx.commitErr
}

// Rollback aborts the transaction and attempts to release all known locks.
// A prior incomplete cleanup remains observable; this handle cannot certify
// later recovery without re-establishing participant ownership.
func (tx *Transaction) Rollback() error {
	tx.mu.Lock()
	defer tx.mu.Unlock()

	if tx.status == core.TxnAborted {
		return tx.abortErr
	}
	if tx.commitErr != nil {
		return tx.commitErr // committed or uncertain decision cannot be rolled back
	}
	if tx.status != core.TxnActive {
		return nil
	}

	mutationsByPart := make(map[*Participant][]Mutation)
	var orderedParts []*Participant
	var routeErr error
	for _, key := range tx.orderedWriteKeys() {
		mut := tx.writes[key]
		part, err := tx.coord.resolveParticipant(mut.Key)
		if err != nil {
			routeErr = errors.Join(routeErr, err)
			continue
		}
		if _, exists := mutationsByPart[part]; !exists {
			orderedParts = append(orderedParts, part)
		}
		mutationsByPart[part] = append(mutationsByPart[part], mut)
	}

	cleanupErr := tx.rollbackLocked(mutationsByPart, orderedParts)
	if routeErr != nil {
		cleanupErr = errors.Join(ErrRollbackIncomplete, routeErr, cleanupErr)
	}
	tx.abortErr = cleanupErr
	return cleanupErr
}

func (tx *Transaction) rollbackLocked(mutationsByPart map[*Participant][]Mutation, orderedParts []*Participant) error {
	tx.status = core.TxnAborted
	var cleanupErr error
	for _, part := range orderedParts {
		muts := mutationsByPart[part]
		keys := make([][]byte, len(muts))
		for i, mut := range muts {
			keys[i] = mut.Key
		}
		resp, err := part.HandleRollback(&protocol.RollbackRequest{
			TxnID: tx.txnID,
			Keys:  keys,
		})
		if err != nil || resp == nil || !resp.Success {
			detail := ""
			if resp != nil {
				detail = resp.Error
			}
			cleanupErr = errors.Join(cleanupErr,
				phaseFailure(fmt.Sprintf("rollback shard %v", part.shardID), err, resp != nil, detail))
		}
	}
	if cleanupErr != nil {
		cleanupErr = errors.Join(ErrRollbackIncomplete, cleanupErr)
	}
	tx.abortErr = cleanupErr
	return cleanupErr
}
