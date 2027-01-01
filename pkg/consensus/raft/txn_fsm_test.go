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
    if err:=leader.ProposeWait(core.OpTxnPrepare,prepare,2*time.Second);err!=nil {t.Fatal(err)}
    for id,fsm:=range fsms {if _,ok:=fsm.Get("shadow");ok {t.Errorf("node %d published prepare",id)}}
    if err:=leader.ProposeWait(core.OpTxnCommit,commit,2*time.Second);err!=nil {t.Fatal(err)}
    if err:=leader.ProposeWait(core.OpTxnCommit,commit,2*time.Second);err!=nil {t.Fatal(err)}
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
