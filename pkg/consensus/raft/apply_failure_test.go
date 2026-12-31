package raft

import (
	"strings"
	"testing"
	"time"

	"github.com/Aneesh495/meridian/pkg/core"
	"github.com/Aneesh495/meridian/pkg/protocol"
)

func TestVolatileCommittedApplyFailureIsNotAcknowledged(t *testing.T) {
	node := NewNode(DefaultConfig(1, nil), NewKeyValueFSM(), NewMemoryTransport())
	node.startElection()
	if err := node.ProposeWait(core.OpPut, []byte("not JSON"), time.Second); err == nil || !strings.Contains(err.Error(), "apply committed index") {
		t.Fatalf("malformed committed command returned %v", err)
	}
	if node.log.commitIndex != 1 || node.LastApplied() != 0 {
		t.Fatalf("committed/applied frontiers: %d/%d; want 1/0", node.log.commitIndex, node.LastApplied())
	}
	if _, err := node.Propose(core.OpPut, []byte(`{"k":"later","v":"YQ=="}`)); err == nil {
		t.Fatal("faulted node admitted another proposal")
	}
}

func TestFollowerDoesNotAcknowledgeFailedApplication(t *testing.T) {
	node := NewNode(DefaultConfig(2, []core.NodeID{1}), NewKeyValueFSM(), NewMemoryTransport())
	reply := node.handleAppendEntries(&protocol.AppendEntriesArgs{
		Term: 1, LeaderID: 1, LeaderCommit: 1,
		Entries: []protocol.RaftLogEntry{{Term: 1, Index: 1, Type: core.OpPut, Data: []byte("not JSON")}},
	})
	if reply.Success || node.LastApplied() != 0 || node.log.commitIndex != 1 {
		t.Fatalf("failed application acknowledged: %+v, committed/applied=%d/%d", reply, node.log.commitIndex, node.LastApplied())
	}
}
