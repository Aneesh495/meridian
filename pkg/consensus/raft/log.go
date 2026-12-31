package raft

import (
	"sync"

	"github.com/Aneesh495/meridian/pkg/core"
	"github.com/Aneesh495/meridian/pkg/protocol"
)

// Log manages the sequence of replicated consensus log entries.
type Log struct {
	mu           sync.RWMutex
	entries      []protocol.RaftLogEntry
	compactIndex core.Index
	compactTerm  core.Term
	appliedIndex core.Index
	commitIndex  core.Index
}

// NewLog creates a new Log initialized with a dummy root entry at index 0.
func NewLog() *Log {
	return &Log{
		entries: []protocol.RaftLogEntry{
			{Term: 0, Index: 0},
		},
		compactIndex: 0,
		compactTerm:  0,
		appliedIndex: 0,
		commitIndex:  0,
	}
}

// LastIndex returns the index of the highest entry currently recorded.
func (l *Log) LastIndex() core.Index {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.entries[len(l.entries)-1].Index
}

// LastTerm returns the term of the highest entry recorded.
func (l *Log) LastTerm() core.Term {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.entries[len(l.entries)-1].Term
}

// Term returns the term associated with the given log index.
func (l *Log) Term(idx core.Index) (core.Term, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	if idx == l.compactIndex {
		return l.compactTerm, nil
	}
	if idx < l.compactIndex {
		return 0, core.ErrLogCompacted
	}

	offset := idx - l.compactIndex
	if offset >= core.Index(len(l.entries)) {
		return 0, core.ErrNotFound
	}

	return l.entries[int(offset)].Term, nil
}

// Append appends a slice of entries to the log.
func (l *Log) Append(entries ...protocol.RaftLogEntry) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, entry := range entries {
		entry.Data = append([]byte(nil), entry.Data...)
		l.entries = append(l.entries, entry)
	}
}

// Truncate drops all entries starting from index onwards (used during log conflict resolution).
func (l *Log) Truncate(from core.Index) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if from <= l.compactIndex || from <= l.commitIndex {
		return
	}

	offset := from - l.compactIndex
	if offset < core.Index(len(l.entries)) {
		l.entries = l.entries[:int(offset)]
	}
}

// Slice returns entries starting at fromIndex up to max entries.
func (l *Log) Slice(fromIndex core.Index, max int) ([]protocol.RaftLogEntry, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	if fromIndex <= l.compactIndex {
		return nil, core.ErrLogCompacted
	}

	distance := fromIndex - l.compactIndex
	if distance >= core.Index(len(l.entries)) || max <= 0 {
		return nil, nil
	}

	offset := int(distance)
	if max > len(l.entries)-offset {
		max = len(l.entries)-offset
	}
	end := offset + max

	res := make([]protocol.RaftLogEntry, end-offset)
	copy(res, l.entries[offset:end])
	return res, nil
}

// Compact discards entries up to and including toIndex, updating compactIndex and compactTerm.
func (l *Log) Compact(toIndex core.Index, term core.Term) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if toIndex <= l.compactIndex {
		return nil
	}

	distance := toIndex - l.compactIndex
	if distance >= core.Index(len(l.entries)) {
		l.entries = []protocol.RaftLogEntry{{Term: term, Index: toIndex}}
	} else {
		offset := int(distance)
		remaining := make([]protocol.RaftLogEntry, len(l.entries)-offset)
		copy(remaining, l.entries[offset:])
		remaining[0] = protocol.RaftLogEntry{Term: term, Index: toIndex}
		l.entries = remaining
	}

	l.compactIndex = toIndex
	l.compactTerm = term
	return nil
}
