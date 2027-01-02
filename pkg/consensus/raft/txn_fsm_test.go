package raft

import (
    "path/filepath"
    "testing"
    "time"

    "github.com/Aneesh495/meridian/pkg/core"
    "github.com/Aneesh495/meridian/pkg/hlc"
    "github.com/Aneesh495/meridian/pkg/protocol"
)

func txnCommands(id core.TxnID, key, value string) ([]byte,[]byte,[]byte) {
    start:=hlc.NewTimestamp(100,0,1)
    commit:=hlc.NewTimestamp(200,0,1)
    pre:=&protocol.PrewriteRequest{TxnID:id,PrimaryLock:[]byte(key),StartTS:start,
        MinCommitTS:start,LockTTL:1000,Mutations:[]protocol.Mutation{{Op:core.OpPut,Key:[]byte(key),Value:[]byte(value)}}}
    res:=&protocol.CommitRequest{TxnID:id,CommitTS:commit,Keys:[][]byte{[]byte(key)}}
    rb:=&protocol.RollbackRequest{TxnID:id,Keys:[][]byte{[]byte(key)}}
    return protocol.EncodePrewriteRequest(pre),protocol.EncodeCommitRequest(res),protocol.EncodeRollbackRequest(rb)
}

func TestReplicatedTransactionPrepareIsInvisibleAndCommitAppliesOnQuorum(t *testing.T) {
    mesh:=NewMemoryTransport()
    nodes:=map[core.NodeID]*Node{}
    fsms:=map[core.NodeID]*KeyValueFSM{}
    for _,id:=range []core.NodeID{1,2,3} {
        peers:=[]core.NodeID{}
        for _,p:=range []core.NodeID{1,2,3} {if p!=id {peers=append(peers,p)}}
        cfg:=DefaultConfig(id,peers);cfg.ElectionTimeout=5*time.Second
        fsm:=NewKeyValueFSM()
        n:=NewNode(cfg,fsm,mesh)
        nodes[id],fsms[id]=n,fsm
        node:=n
        mesh.Register(id,func(from core.NodeID,kind protocol.MsgType,data []byte){_=node.Step(from,kind,data)})
        n.Start();defer n.Stop()
    }
    leader:=nodes[1]
    leader.mu.Lock();leader.startElection();leader.mu.Unlock()
    deadline:=time.Now().Add(2*time.Second)
    for leader.Role()!=core.RoleLeader && time.Now().Before(deadline){time.Sleep(5*time.Millisecond)}
    if leader.Role()!=core.RoleLeader {t.Fatal("fixture leader not elected")}
    prepare,commit,_:=txnCommands("txn-live","shadow","one")
    check:=func(op core.OpType,data []byte,accepted bool){
        t.Helper()
        result,err:=leader.ProposeTxnWait(op,data,2*time.Second)
        if err!=nil||result.Accepted!=accepted||(accepted&&result.Reason!="")||(!accepted&&result.Reason==""){
            t.Fatalf("exact proposal %v: result=%+v err=%v; want accepted=%v",op,result,err,accepted)
        }
    }
    check(core.OpTxnPrepare,prepare,true)
    foreign,foreignCommit,_:=txnCommands("txn-foreign","shadow","other")
    // All commands attain a Raft commit; only the business admission of
    // the owner is true. A replicated conflict must not fault the group.
    check(core.OpTxnPrepare,foreign,false)
    check(core.OpTxnCommit,foreignCommit,false)
    // The compatibility barrier deliberately returns nil on a rejected
    // business operation, not an application error.
    if err:=leader.ProposeWait(core.OpTxnCommit,foreignCommit,2*time.Second);err!=nil{t.Fatal(err)}
    for id,fsm:=range fsms {if _,ok:=fsm.Get("shadow");ok {t.Errorf("node %d published prepare",id)}}
    check(core.OpTxnCommit,commit,true)
    check(core.OpTxnCommit,commit,true)
    deadline=time.Now().Add(2*time.Second)
    for time.Now().Before(deadline) {
        all:=true
        for _,n:=range nodes {if n.LastApplied()<leader.LastApplied(){all=false}}
        if all{break}
        time.Sleep(5*time.Millisecond)
    }
    for id,fsm:=range fsms {
        got,ok:=fsm.Get("shadow")
        if !ok||string(got)!="one"{t.Errorf("node %d acknowledged commit but no replicated value: %q",id,got)}
    }
}

func TestReplicatedPreparedIntentSurvivesSnapshotAndRestart(t *testing.T) {
    path:=filepath.Join(t.TempDir(),"txn-state.json")
    fsm:=NewKeyValueFSM()
    n:=openDurableFixture(t,path,fsm,&durableWire{},nil)
    n.startElection()
    prepare,commit,_:=txnCommands("txn-restart","durable","restored")
    if err:=n.ProposeWait(core.OpTxnPrepare,prepare,time.Second);err!=nil{t.Fatal(err)}
    if _,ok:=fsm.Get("durable");ok{t.Fatal("prepare visible before decision")}
    if err:=n.TakeSnapshot();err!=nil{t.Fatal(err)}
    n.Stop()
    fsm=NewKeyValueFSM()
    n=openDurableFixture(t,path,fsm,&durableWire{},nil)
    n.startElection()
    if err:=n.ProposeWait(core.OpTxnCommit,commit,time.Second);err!=nil{t.Fatal(err)}
    if got,ok:=fsm.Get("durable");!ok||string(got)!="restored"{t.Errorf("prepared intent not represented after recovery: %q",got)}
    prepare2,_,rollback:=txnCommands("txn-abort","aborted","never")
    if err:=n.ProposeWait(core.OpTxnPrepare,prepare2,time.Second);err!=nil{t.Fatal(err)}
    if err:=n.ProposeWait(core.OpTxnRollback,rollback,time.Second);err!=nil{t.Fatal(err)}
    if _,ok:=fsm.Get("aborted");ok{t.Error("rollback published a value")}
    n.Stop()
    fsm=NewKeyValueFSM()
    n=openDurableFixture(t,path,fsm,&durableWire{},nil)
    defer n.Stop()
    if got,ok:=fsm.Get("durable");!ok||string(got)!="restored"{t.Errorf("committed decision not replayed: %q",got)}
    if _,ok:=fsm.Get("aborted");ok{t.Error("rolled-back intent resurrected")}
}

func TestReplicatedTransactionGroupPreflightAndBinarySnapshot(t *testing.T) {
    fsm:=NewKeyValueFSM()
    key:=[]byte{0xff,0x00,0x61}
    second:=[]byte("second")
    ts:=hlc.NewTimestamp(10,0,1)
    final:=hlc.NewTimestamp(20,0,1)
    pre:=&protocol.PrewriteRequest{TxnID:"owner",PrimaryLock:key,StartTS:ts,MinCommitTS:ts,LockTTL:10,
        Mutations:[]protocol.Mutation{{Op:core.OpPut,Key:key,Value:[]byte("one")},{Op:core.OpPut,Key:second,Value:[]byte("two")}}}
    apply:=func(kind core.OpType,data []byte,accepted bool) {
        t.Helper(); v,err:=fsm.Apply(protocol.RaftLogEntry{Type:kind,Data:data})
        if err!=nil {t.Fatal(err)}
        result,ok:=v.(ReplicatedTxnResult)
        if !ok||result.Accepted!=accepted {t.Fatalf("apply %v: %#v",kind,v)}
    }
    apply(core.OpTxnPrepare,protocol.EncodePrewriteRequest(pre),true)
    apply(core.OpTxnPrepare,protocol.EncodePrewriteRequest(pre),true)
    if got:=fsm.QueryTxnDecision(key,"owner");got.State!="prepared"{t.Fatal(got)}
    foreign:=*pre;foreign.TxnID="foreign"
    apply(core.OpTxnPrepare,protocol.EncodePrewriteRequest(&foreign),false)
    if val,err:=fsm.Apply(protocol.RaftLogEntry{Type:core.OpPut,Data:entryData(t,string(second),"bypass")});err!=nil||val!=false{t.Fatalf("ordinary write bypassed prepared key: %v %v",val,err)}
    commit:=&protocol.CommitRequest{TxnID:"owner",CommitTS:final,Keys:[][]byte{key,[]byte("missing")}}
    apply(core.OpTxnCommit,protocol.EncodeCommitRequest(commit),false)
    if _,ok:=fsm.Get(string(key));ok{t.Fatal("partial commit leaked")}
    commit.Keys=[][]byte{key,second}
    apply(core.OpTxnCommit,protocol.EncodeCommitRequest(commit),true)
    apply(core.OpTxnCommit,protocol.EncodeCommitRequest(commit),true)
    commit.CommitTS=hlc.NewTimestamp(30,0,1)
    apply(core.OpTxnCommit,protocol.EncodeCommitRequest(commit),false)
    apply(core.OpTxnRollback,protocol.EncodeRollbackRequest(&protocol.RollbackRequest{TxnID:"owner",Keys:commit.Keys}),false)
    apply(core.OpTxnPrepare,protocol.EncodePrewriteRequest(pre),false)
    snapshot,err:=fsm.Snapshot();if err!=nil{t.Fatal(err)}
    restored:=NewKeyValueFSM();if err=restored.Restore(snapshot);err!=nil{t.Fatal(err)}
    for _,k:=range [][]byte{key,second}{
        d:=restored.QueryTxnDecision(k,"owner")
        if d.State!="committed"||!d.CommitTS.Equal(final){t.Fatalf("lost exact decision %v",d)}
    }
    if got,ok:=restored.Get(string(key));!ok||string(got)!="one"{t.Fatalf("binary key corrupted: %q",got)}
    if got,ok:=restored.Get(string(second));!ok||string(got)!="two"{t.Fatalf("second key missing: %q",got)}
    // A legacy snapshot remains readable.
    if err=restored.Restore([]byte(`{"legacy":"YQ=="}`));err!=nil{t.Fatal(err)}
    if got,ok:=restored.Get("legacy");!ok||string(got)!="a"{t.Fatal("legacy snapshot lost")}
}

func TestReplicatedTransactionRejectsTruncatedAndOversizedCounts(t *testing.T) {
    fsm:=NewKeyValueFSM()
    prepare,commit,rollback:=txnCommands("owner","key","value")
    for _,item:=range []struct{op core.OpType;data []byte}{{core.OpTxnPrepare,prepare},{core.OpTxnCommit,commit},{core.OpTxnRollback,rollback}} {
        if _,err:=fsm.Apply(protocol.RaftLogEntry{Type:item.op,Data:append(append([]byte(nil),item.data...),0)});err==nil{t.Errorf("trailing bytes accepted for %v",item.op)}
    }
    buf:=core.NewByteBuffer(40);buf.WriteString("owner")
    ts:=hlc.NewTimestamp(20,0,1);var stamp [hlc.BinarySize]byte;ts.Encode(stamp[:]);buf.WriteRaw(stamp[:])
    buf.WriteUvarint(^uint64(0))
    if _,err:=fsm.Apply(protocol.RaftLogEntry{Type:core.OpTxnCommit,Data:buf.Bytes()});err==nil{t.Fatal("oversized key count accepted")}
}

func TestTypedTransactionProposalRequiresActualDecision(t *testing.T) {
    n:=NewNode(DefaultConfig(1,nil),NewKeyValueFSM(),NewMemoryTransport())
    n.startElection()
    before:=n.log.LastIndex()
    if outcome,err:=n.ProposeTxnWait(core.OpPut,entryData(t,"not","txn"),0);outcome.Accepted||err==nil{
        t.Fatalf("nontransaction operation admitted: %+v %v",outcome,err)
    }
    if n.log.LastIndex()!=before{t.Fatal("nontransaction operation was appended")}
    prepare,_,_:=txnCommands("owner","key","value")
    if got,err:=n.ProposeTxnWait(core.OpTxnPrepare,prepare,0);err!=nil||!got.Accepted{t.Fatal(got,err)}
    if got,err:=n.ProposeTxnWait(core.OpTxnPrepare,[]byte("invalid"),time.Second);err==nil||got.Accepted{
        t.Fatalf("malformed apply returned admission: %+v %v",got,err)
    }
    noFSM:=NewNode(DefaultConfig(1,nil),nil,NewMemoryTransport())
    noFSM.startElection()
    if got,err:=noFSM.ProposeTxnWait(core.OpTxnPrepare,prepare,0);err==nil||got.Accepted{
        t.Fatalf("missing state machine returned admission: %+v %v",got,err)
    }
}

func TestReplicatedRollbackFencesDelayedPrepareAcrossSnapshot(t *testing.T) {
    path:=filepath.Join(t.TempDir(),"rollback-fence.json")
    fsm:=NewKeyValueFSM()
    n:=openDurableFixture(t,path,fsm,&durableWire{},nil)
    n.startElection()
    submit:=func(op core.OpType,data []byte,want bool){
        t.Helper()
        got,err:=n.ProposeTxnWait(op,data,time.Second)
        if err!=nil||got.Accepted!=want {t.Fatalf("operation %v: %+v %v, want %v",op,got,err,want)}
    }
    prepare,commit,rollback:=txnCommands("late","key","never")
    other,otherCommit,_:=txnCommands("other","key","preserved")
    submit(core.OpTxnPrepare,other,true)
    submit(core.OpTxnRollback,rollback,true)
    decision,err:=n.QueryTxnDecision([]byte("key"),"late",time.Second)
    if err!=nil||decision.State!="rolledback"||!decision.CommitTS.IsZero(){
        t.Fatalf("admitted early rollback must be terminal: %+v %v",decision,err)
    }
    decision,err=n.QueryTxnDecision([]byte("key"),"other",time.Second)
    if err!=nil||decision.State!="prepared"{t.Fatalf("foreign intent changed: %+v %v",decision,err)}
    submit(core.OpTxnPrepare,prepare,false)
    submit(core.OpTxnCommit,commit,false)
    submit(core.OpTxnRollback,rollback,true)
    if err=n.TakeSnapshot();err!=nil{t.Fatal(err)}
    n.Stop()
    fsm=NewKeyValueFSM()
    n=openDurableFixture(t,path,fsm,&durableWire{},nil)
    defer n.Stop()
    n.startElection()
    decision,err=n.QueryTxnDecision([]byte("key"),"late",time.Second)
    if err!=nil||decision.State!="rolledback"{t.Fatalf("rollback fence lost after snapshot: %+v %v",decision,err)}
    submit(core.OpTxnPrepare,prepare,false)
    submit(core.OpTxnCommit,commit,false)
    submit(core.OpTxnCommit,otherCommit,true)
    if value,ok:=fsm.Get("key");!ok||string(value)!="preserved"{t.Fatalf("foreign value lost: %q",value)}
}


func TestReplicatedCommitRejectsMixedPrepareCohorts(t *testing.T) {
    for _, mode := range []string{"primary","start","terminal-primary","terminal-start","terminal-unknown","valid"} {
        t.Run(mode,func(t *testing.T){
            fsm:=NewKeyValueFSM()
            owner:=core.TxnID("cohort")
            first:=[]byte("primary")
            second:=[]byte("secondary")
            start:=hlc.NewTimestamp(10,0,1)
            otherStart:=start
            otherPrimary:=first
            if mode=="primary"||mode=="terminal-primary" {otherPrimary=[]byte("foreign-primary")}
            if mode=="start"||mode=="terminal-start" {otherStart=hlc.NewTimestamp(11,0,1)}
            commitTS:=hlc.NewTimestamp(30,0,1)
            submit:=func(op core.OpType,data []byte) ReplicatedTxnResult {
                t.Helper()
                v,err:=fsm.Apply(protocol.RaftLogEntry{Type:op,Data:data})
                if err!=nil {t.Fatal(err)}
                got,ok:=v.(ReplicatedTxnResult)
                if !ok {t.Fatalf("missing decision: %T",v)}
                return got
            }
            prepare:=func(key,primary []byte,ts,min hlc.Timestamp){
                t.Helper()
                req:=&protocol.PrewriteRequest{TxnID:owner,PrimaryLock:primary,StartTS:ts,
                    MinCommitTS:min,LockTTL:10,Mutations:[]protocol.Mutation{{Op:core.OpPut,Key:key,Value:[]byte("value")}}}
                if !submit(core.OpTxnPrepare,protocol.EncodePrewriteRequest(req)).Accepted {t.Fatal("prepare rejected")}
            }
            prepare(first,first,start,start)
            prepare(second,otherPrimary,otherStart,hlc.NewTimestamp(20,0,1))
            if mode=="terminal-primary"||mode=="terminal-start"||mode=="terminal-unknown" {
                if !submit(core.OpTxnCommit,protocol.EncodeCommitRequest(&protocol.CommitRequest{TxnID:owner,CommitTS:commitTS,Keys:[][]byte{first}})).Accepted {
                    t.Fatal("single-key terminal commit rejected")
                }
                if mode=="terminal-unknown" {
                    k:=replicatedDecisionKey{string(first),owner}
                    legacy:=fsm.decisions[k];legacy.Prepare=nil;fsm.decisions[k]=legacy
                }
                snap,err:=fsm.Snapshot();if err!=nil {t.Fatal(err)}
                fsm=NewKeyValueFSM();if err=fsm.Restore(snap);err!=nil {t.Fatal(err)}
                if !submit(core.OpTxnCommit,protocol.EncodeCommitRequest(&protocol.CommitRequest{TxnID:owner,CommitTS:commitTS,Keys:[][]byte{first}})).Accepted {
                    t.Fatal("exact legacy terminal retry rejected")
                }
            }
            req:=&protocol.CommitRequest{TxnID:owner,CommitTS:commitTS,Keys:[][]byte{first,second}}
            result:=submit(core.OpTxnCommit,protocol.EncodeCommitRequest(req))
            if result.Accepted!=(mode=="valid") {t.Errorf("mixed commit accepted=%v for %s",result.Accepted,mode)}
            if mode=="valid" {
                if !submit(core.OpTxnCommit,protocol.EncodeCommitRequest(req)).Accepted {t.Fatal("exact retry rejected")}
                for _,k:=range [][]byte{first,second} {
                    if v,ok:=fsm.Get(string(k));!ok||string(v)!="value" {t.Errorf("valid commit missing %q",k)}
                }
            } else {
                if _,ok:=fsm.Get(string(second));ok {t.Error("foreign cohort secondary published")}
                if fsm.QueryTxnDecision(second,owner).State!="prepared" {t.Error("foreign prepare overwritten")}
                if mode=="primary"||mode=="start" {
                    if _,ok:=fsm.Get(string(first));ok {t.Error("partial commit published primary")}
                    if fsm.QueryTxnDecision(first,owner).State!="prepared" {t.Error("primary prepare overwritten")}
                } else if fsm.QueryTxnDecision(first,owner).State!="committed" {t.Error("prior terminal decision changed")}
            }
        })
    }
}
