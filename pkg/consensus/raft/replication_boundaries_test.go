package raft

import (
	"testing"

	"github.com/Aneesh495/meridian/pkg/core"
	"github.com/Aneesh495/meridian/pkg/protocol"
)

func replicationFixture() *Node {
	n := NewNode(DefaultConfig(1, []core.NodeID{2, 3}), nil, NewMemoryTransport())
	n.term = 3
	n.log.Append(
		protocol.RaftLogEntry{Index: 1, Term: 1, Type: core.OpPut, Data: []byte("a")},
		protocol.RaftLogEntry{Index: 2, Term: 2, Type: core.OpPut, Data: []byte("b")},
		protocol.RaftLogEntry{Index: 3, Term: 2, Type: core.OpPut, Data: []byte("c")},
	)
	n.log.commitIndex, n.log.appliedIndex = 2, 2
	return n
}

func TestDelayedAppendCannotRegressCommit(t *testing.T) {
	n := replicationFixture()
	reply := n.handleAppendEntries(&protocol.AppendEntriesArgs{
		Term: 3, LeaderID: 2, PrevLogIndex: 1, PrevLogTerm: 1, LeaderCommit: 3,
	})
	if !reply.Success || n.log.commitIndex != 2 || n.log.appliedIndex != 2 {
		t.Fatalf("delayed heartbeat regressed committed frontier: reply=%+v commit=%d applied=%d", reply, n.log.commitIndex, n.log.appliedIndex)
	}
	// Matching newest prefix advances the frontier, but never beyond it.
	reply = n.handleAppendEntries(&protocol.AppendEntriesArgs{
		Term: 3, LeaderID: 2, PrevLogIndex: 3, PrevLogTerm: 2, LeaderCommit: 99,
	})
	if !reply.Success || n.log.commitIndex != 3 || n.log.appliedIndex != 3 {
		t.Fatalf("valid heartbeat did not commit its matched prefix: %+v", reply)
	}
}

func TestMalformedAppendIsRejectedBeforeLogMutation(t *testing.T) {
	n := replicationFixture()
	reply := n.handleAppendEntries(&protocol.AppendEntriesArgs{
		Term: 3, LeaderID: 2, PrevLogIndex: 2, PrevLogTerm: 2,
		Entries: []protocol.RaftLogEntry{
			{Index: 3, Term: 3, Type: core.OpPut, Data: []byte("replacement")},
			{Index: 5, Term: 3, Type: core.OpPut},
		},
	})
	slice, err := n.log.Slice(3, 1)
	if reply.Success || n.log.LastIndex() != 3 || err != nil || len(slice) != 1 || string(slice[0].Data) != "c" {
		t.Fatalf("malformed batch changed log: reply=%+v last=%d entries=%+v err=%v", reply, n.log.LastIndex(), slice, err)
	}
}

func TestCommittedPrefixCannotBeReplaced(t *testing.T) {
	for _, term := range []core.Term{2, 3} {
		n := replicationFixture()
		reply := n.handleAppendEntries(&protocol.AppendEntriesArgs{
			Term: 3, LeaderID: 2, PrevLogIndex: 1, PrevLogTerm: 1,
			Entries: []protocol.RaftLogEntry{{Index: 2, Term: term, Type: core.OpPut, Data: []byte("not b")}},
		})
		slice, err := n.log.Slice(2, 1)
		if reply.Success || n.log.LastIndex() != 3 || n.log.commitIndex != 2 || err != nil || len(slice) != 1 || string(slice[0].Data) != "b" {
			t.Errorf("conflict at committed index accepted (term %d): reply=%+v entries=%+v", term, reply, slice)
		}
	}
}

func TestUncommittedSuffixCanBeReplaced(t *testing.T) {
	n := replicationFixture()
	reply := n.handleAppendEntries(&protocol.AppendEntriesArgs{
		Term: 3, LeaderID: 2, PrevLogIndex: 2, PrevLogTerm: 2, LeaderCommit: 4,
		Entries: []protocol.RaftLogEntry{{Index: 3, Term: 3, Type: core.OpPut}, {Index: 4, Term: 3, Type: core.OpPut}},
	})
	if !reply.Success || n.log.LastIndex() != 4 || n.log.commitIndex != 4 || n.log.appliedIndex != 4 {
		t.Fatalf("valid conflict replacement was not applied: %+v", reply)
	}
}

func TestLargeUnsignedLogIndexDoesNotPanic(t *testing.T) {
	defer func() {
		if v := recover(); v != nil {
			t.Errorf("large unsigned log index panicked: %v", v)
		}
	}()
	n := replicationFixture()
	if _, err := n.log.Term(^core.Index(0)); err != core.ErrNotFound {
		t.Fatalf("unexpected term error: %v", err)
	}
	if entries, err := n.log.Slice(^core.Index(0), 1); err != nil || len(entries) != 0 {
		t.Fatalf("unexpected slice or error: %+v %v", entries, err)
	}
	reply := n.handleAppendEntries(&protocol.AppendEntriesArgs{Term: 3, LeaderID: 2, PrevLogIndex: ^core.Index(0)})
	if reply.Success {
		t.Fatal("impossible previous index accepted")
	}
}
