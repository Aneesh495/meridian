package multiraft

import (
    "errors"
    "sync/atomic"
    "testing"
    "time"

    "github.com/Aneesh495/meridian/pkg/consensus/raft"
    "github.com/Aneesh495/meridian/pkg/core"
    "github.com/Aneesh495/meridian/pkg/hlc"
    "github.com/Aneesh495/meridian/pkg/protocol"
)

type routedDecisionReader interface {
    QueryTxnDecision(core.ShardID, []byte, core.TxnID, time.Duration) (raft.ReplicatedTxnDecision,error)
}

func TestRoutedDecisionReadRequiresAppliedQuorum(t *testing.T) {
    f:=newTxnGroupFixture(t)
    leader:=f.coords[1]
    key:=[]byte("apple")
    owner:=core.TxnID("decision-owner")
    prepared:=protocol.EncodePrewriteRequest(routedPrepare(owner,"apple"))
    if result,err:=leader.ProposeTxnWait(1,core.OpTxnPrepare,prepared,time.Second);err!=nil||!result.Accepted{t.Fatal(result,err)}

    // Isolate one replica from the decisive mutation. Its local FSM is
    // deliberately not a trustworthy network decision read.
    f.mesh.Register(3,func(core.NodeID,protocol.MsgType,[]byte){})
    commitTS:=hlc.NewTimestamp(200,0,1)
    payload:=protocol.EncodeCommitRequest(&protocol.CommitRequest{TxnID:owner, Keys:[][]byte{key},CommitTS:commitTS})
    if result,err:=leader.ProposeTxnWait(1,core.OpTxnCommit,payload,time.Second);err!=nil||!result.Accepted{t.Fatal(result,err)}
    if f.fsms[3].QueryTxnDecision(key,owner).State=="committed" {
        t.Fatal("fixture did not isolate stale local decision state")
    }

    reader,ok:=any(leader).(routedDecisionReader)
    if !ok {t.Fatalf("local FSM is stale (%s) and Coordinator has no quorum-backed decision API",
        f.fsms[3].QueryTxnDecision(key,owner).State)}
    decision,err:=reader.QueryTxnDecision(1,key,owner,time.Second)
    if err!=nil||decision.State!="committed"||!decision.CommitTS.Equal(commitTS){t.Fatal(decision,err)}
    absent,err:=reader.QueryTxnDecision(1,key,"other-owner",time.Second)
    if err!=nil||absent.State!="absent"{t.Fatal(absent,err)}
    if _,err=reader.QueryTxnDecision(1,[]byte("orange"),owner,time.Second);!errors.Is(err,ErrTxnCohortRoute){t.Fatal(err)}
    if _,err=reader.QueryTxnDecision(1,key,"",time.Second);err==nil{t.Fatal("empty owner accepted")}
    stale:=any(f.coords[3]).(routedDecisionReader)
    if _,err=stale.QueryTxnDecision(1,key,owner,20*time.Millisecond);!errors.Is(err,core.ErrNotLeader){t.Fatal(err)}

    f.mesh.Register(2,func(core.NodeID,protocol.MsgType,[]byte){})
    if value,err:=reader.QueryTxnDecision(1,key,owner,20*time.Millisecond);!errors.Is(err,raft.ErrProposeTimeout)||value.State!=""{
        t.Fatalf("minority read returned a decision: %+v %v",value,err)
    }

    // Elect replica 2, which holds the committed value. Old-leader traffic
    // stays isolated. Advance only its local election clock without sleeps
    // long enough for real timeout expiry.
    f.mesh.Register(1,func(core.NodeID,protocol.MsgType,[]byte){})
    for _,id:=range []core.NodeID{2,3}{
        replica:=f.coords[id]
        f.mesh.Register(id,func(from core.NodeID,kind protocol.MsgType,data []byte){
            if from!=1{_=replica.Step(1,from,kind,data)}
        })
    }
    var offset atomic.Int64
    f.nodes[2].SetTimeSource(func()time.Time{return time.Now().Add(time.Duration(offset.Load()))})
    offset.Store(int64(11*time.Second))
    deadline:=time.Now().Add(2*time.Second)
    for f.nodes[2].Role()!=core.RoleLeader&&time.Now().Before(deadline){time.Sleep(2*time.Millisecond)}
    if f.nodes[2].Role()!=core.RoleLeader{t.Fatal("replacement leader not elected")}
    reader=any(f.coords[2]).(routedDecisionReader)
    decision,err=reader.QueryTxnDecision(1,key,owner,time.Second)
    if err!=nil||decision.State!="committed"||!decision.CommitTS.Equal(commitTS){t.Fatal(decision,err)}
    // Log application itself is a read: the committed value and decision remain intact.
    if value,ok:=f.fsms[2].Get("apple");!ok||string(value)!="value-apple"{t.Fatal(value,ok)}
}
