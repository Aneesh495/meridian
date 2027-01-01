package raft

import (
	"strings"
	"errors"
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
	if node.log.commitIndex != 2 || node.LastApplied() != 1 {
		t.Fatalf("committed/applied frontiers: %d/%d; want 2/1", node.log.commitIndex, node.LastApplied())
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

func TestPendingApplyErrorReachesEveryWaiter(t *testing.T) {
	node := NewNode(DefaultConfig(1, []core.NodeID{2}), NewKeyValueFSM(), &durableWire{})
	node.role, node.term = core.RoleLeader, 1
	node.progress[2] = &Progress{NextIndex: 1}
	_, bad, err := node.proposeLocked(core.OpPut, []byte("invalid"), true)
	if err != nil { t.Fatal(err) }
	_, following, err := node.proposeLocked(core.OpPut, entryData(t,"later","ok"), true)
	if err != nil { t.Fatal(err) }
	node.handleAppendEntriesReply(2, &protocol.AppendEntriesReply{Term: 1, Success: true, MatchIndex: 2})
	for _, result := range []chan proposalOutcome{bad, following} {
		select {
		case outcome := <-result:
			if outcome.value != nil || outcome.err == nil || !strings.Contains(outcome.err.Error(), "apply committed index 1") { t.Fatalf("result: %v", outcome) }
		default: t.Fatal("pending waiter was abandoned")
		}
	}
	if node.LastApplied() != 0 || node.log.commitIndex != 2 || len(node.proposeWaiters) != 0 {
		t.Fatal("faulted application advanced or leaked waiters")
	}
}

func TestSupersededWaiterCannotAcknowledgeReplacement(t *testing.T) {
	node := NewNode(DefaultConfig(1, []core.NodeID{2}), NewKeyValueFSM(), &durableWire{})
	node.role, node.term = core.RoleLeader, 1
	node.progress[2] = &Progress{NextIndex: 1}
	index, waiter, err := node.proposeLocked(core.OpPut, entryData(t,"old","value"), true)
	if err != nil { t.Fatal(err) }
	reply := node.handleAppendEntries(&protocol.AppendEntriesArgs{
		Term: 2, LeaderID: 2, LeaderCommit: index,
		Entries: []protocol.RaftLogEntry{{Term: 2, Index: index, Type: core.OpPut, Data: entryData(t,"new","value")}},
	})
	if !reply.Success || node.LastApplied() != index { t.Fatalf("replacement rejected: %+v",reply) }
	select {
	case outcome := <-waiter:
		if outcome.value != nil || !errors.Is(outcome.err, ErrProposeSuperseded) { t.Fatalf("wrong outcome: %v",outcome) }
	default: t.Fatal("superseded waiter was abandoned")
	}
}

func TestTimeoutAndFireAndForgetDoNotRetainWaiters(t *testing.T) {
	node := NewNode(DefaultConfig(1, []core.NodeID{2}), NewKeyValueFSM(), &durableWire{})
	node.role, node.term = core.RoleLeader, 1
	node.progress[2] = &Progress{NextIndex: 1}
	for i := 0; i < 64; i++ {
		if err := node.ProposeWait(core.OpPut, entryData(t,"k","v"), 0); !errors.Is(err, ErrProposeTimeout) { t.Fatalf("timeout: %v",err) }
		if _, err := node.Propose(core.OpPut, entryData(t,"k","v")); err != nil { t.Fatal(err) }
	}
	if len(node.proposeWaiters) != 0 || node.log.LastIndex() != 128 { t.Fatal("waiters leaked or commands vanished") }
	_, waiter, err := node.proposeLocked(core.OpPut, entryData(t,"k","v"),true)
	if err != nil { t.Fatal(err) }
	node.Stop()
	select {
	case outcome := <-waiter:
		if outcome.value != nil || !errors.Is(outcome.err, ErrNodeStopped) { t.Fatalf("stop outcome: %v",outcome) }
	default: t.Fatal("stopped node left waiter blocked")
	}
}

func TestExactProposalResultTimeoutAndApplyFailure(t *testing.T) {
    pending:=NewNode(DefaultConfig(1,[]core.NodeID{2}),NewKeyValueFSM(),&durableWire{})
    pending.role,pending.term=core.RoleLeader,1
    pending.progress[2]=&Progress{NextIndex:1}
    if value,err:=pending.ProposeWaitResult(core.OpPut,entryData(t,"uncommitted","v"),0);
        value!=nil||!errors.Is(err,ErrProposeTimeout){t.Fatalf("timeout returned %#v %v",value,err)}
    if len(pending.proposeWaiters)!=0{t.Fatal("result waiter leaked")}
    node:=NewNode(DefaultConfig(1,nil),NewKeyValueFSM(),NewMemoryTransport())
    node.startElection()
    value,err:=node.ProposeWaitResult(core.OpPut,entryData(t,"committed","v"),0)
    if result,ok:=value.([]byte);!ok||string(result)!="v"||err!=nil{t.Fatalf("single-node zero-timeout result=%#v %v",value,err)}
    if value,err:=node.ProposeWaitResult(core.OpPut,[]byte("invalid"),time.Second);
        value!=nil||err==nil{t.Fatalf("application fault returned %#v %v",value,err)}
}

func TestAppliedPutResultDoesNotAliasState(t *testing.T) {
    fsm:=NewKeyValueFSM()
    v,err:=fsm.Apply(protocol.RaftLogEntry{Type:core.OpPut,Data:entryData(t,"key","value")})
    if err!=nil{t.Fatal(err)}
    result,ok:=v.([]byte);if !ok||string(result)!="value"{t.Fatalf("result=%#v",v)}
    result[0]='X'
    stored,ok:=fsm.Get("key")
    if !ok||string(stored)!="value"{t.Fatalf("caller modified replicated state: %q",stored)}
}
