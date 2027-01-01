package multiraft

import (
    "testing"
    "errors"
    "time"

    "github.com/Aneesh495/meridian/pkg/consensus/raft"
    "github.com/Aneesh495/meridian/pkg/core"
    "github.com/Aneesh495/meridian/pkg/hlc"
    "github.com/Aneesh495/meridian/pkg/protocol"
)

type txnGroupFixture struct {
    coords map[core.NodeID]*Coordinator
    nodes map[core.NodeID]*raft.Node
    fsms map[core.NodeID]*raft.KeyValueFSM
    mesh *raft.MemoryTransport
}

func newTxnGroupFixture(t *testing.T) txnGroupFixture {
    t.Helper()
    mesh := raft.NewMemoryTransport()
    router := NewRouter()
    router.SetPartitions([]*RangePartition{
        {ShardID: 1, StartKey: []byte("a"), EndKey: []byte("m"), Peers: []core.NodeID{1,2,3}},
        {ShardID: 2, StartKey: []byte("m"), EndKey: []byte("z"), Peers: []core.NodeID{4,5,6}},
    })
    f := txnGroupFixture{map[core.NodeID]*Coordinator{}, map[core.NodeID]*raft.Node{}, map[core.NodeID]*raft.KeyValueFSM{}, mesh}
    for _, id := range []core.NodeID{1,2,3} {
        peers := []core.NodeID{}
        for _, other := range []core.NodeID{1,2,3} { if other != id { peers = append(peers, other) } }
        cfg := raft.DefaultConfig(id, peers)
        cfg.EnablePreVote = false
        cfg.ElectionTimeout = 10*time.Second
        if id == 1 { cfg.ElectionTimeout = 30*time.Millisecond }
        cfg.ElectionJitter = func(time.Duration)time.Duration {return 0}
        fsm := raft.NewKeyValueFSM()
        node := raft.NewNode(cfg, fsm, mesh)
        coord := NewCoordinator(id, router, mesh)
        coord.AddGroup(1, node)
        f.coords[id], f.nodes[id], f.fsms[id] = coord, node, fsm
        mesh.Register(id,func(from core.NodeID, kind protocol.MsgType, data []byte){
            _ = coord.Step(1,from,kind,data)
        })
        coord.Start()
        t.Cleanup(coord.Stop)
    }
    deadline := time.Now().Add(2*time.Second)
    for f.nodes[1].Role()!=core.RoleLeader && time.Now().Before(deadline) {time.Sleep(2*time.Millisecond)}
    if f.nodes[1].Role()!=core.RoleLeader {t.Fatal("local three-node group did not elect leader")}
    return f
}

func routedPrepare(owner core.TxnID,keys ...string)*protocol.PrewriteRequest {
    ts:=hlc.NewTimestamp(100,0,1)
    r:=&protocol.PrewriteRequest{TxnID:owner,PrimaryLock:[]byte("apple"),StartTS:ts,MinCommitTS:ts,LockTTL:1000}
    for _,key:=range keys{r.Mutations=append(r.Mutations,protocol.Mutation{Op:core.OpPut,Key:[]byte(key),Value:[]byte("value-"+key)})}
    return r
}

func TestGenericRouteCannotAppendForeignTransactionCohort(t *testing.T) {
    f:=newTxnGroupFixture(t)
    req:=routedPrepare("cross-shard","apple","orange")
    before:=f.nodes[1].LastApplied()
    _,index,err:=f.coords[1].Propose([]byte("apple"),core.OpTxnPrepare,protocol.EncodePrewriteRequest(req))
    if err==nil {
        deadline:=time.Now().Add(time.Second)
        for f.nodes[1].LastApplied()<index && time.Now().Before(deadline){time.Sleep(2*time.Millisecond)}
        t.Fatalf("generic route admitted cross-shard transaction at index %d; foreign key state=%s",index,f.fsms[1].QueryTxnDecision([]byte("orange"),"cross-shard").State)
    }
    if f.nodes[1].LastApplied()!=before || f.fsms[1].QueryTxnDecision([]byte("orange"),"cross-shard").State!="absent" {
        t.Fatal("rejected route changed group")
    }
}

func TestTypedTransactionRouteValidatesCohortAndExactDecision(t *testing.T) {
    f:=newTxnGroupFixture(t)
    coord:=f.coords[1]
    proposal:=func(shard core.ShardID, op core.OpType, data []byte, accepted bool){
        t.Helper()
        result,err:=coord.ProposeTxnWait(shard,op,data,time.Second)
        if err!=nil||result.Accepted!=accepted||(!accepted&&result.Reason==""){
            t.Fatalf("route %d %v: %+v %v, want accepted=%v",shard,op,result,err,accepted)
        }
    }
    before:=f.nodes[1].LastApplied()
    bad:=routedPrepare("cross","apple","orange")
    if got,err:=coord.ProposeTxnWait(1,core.OpTxnPrepare,protocol.EncodePrewriteRequest(bad),time.Second);got.Accepted||!errors.Is(err,ErrTxnCohortRoute){t.Fatal(got,err)}
    if got,err:=coord.ProposeTxnWait(2,core.OpTxnPrepare,protocol.EncodePrewriteRequest(routedPrepare("missing","orange")),time.Second);got.Accepted||!errors.Is(err,core.ErrPartitionUnreachable){t.Fatal(got,err)}
    raw:=protocol.EncodePrewriteRequest(routedPrepare("owner","apple","berry"))
    if got,err:=coord.ProposeTxnWait(1,core.OpTxnPrepare,append(append([]byte(nil),raw...),0),time.Second);got.Accepted||err==nil{t.Fatal(got,err)}
    if f.nodes[1].LastApplied()!=before{t.Fatal("invalid route reached application")}
    proposal(1,core.OpTxnPrepare,raw,true)
    proposal(1,core.OpTxnPrepare,protocol.EncodePrewriteRequest(routedPrepare("foreign","apple")),false)
    commit:=&protocol.CommitRequest{TxnID:"foreign",Keys:[][]byte{[]byte("apple")},CommitTS:hlc.NewTimestamp(200,0,1)}
    proposal(1,core.OpTxnCommit,protocol.EncodeCommitRequest(commit),false)
    commit.TxnID="owner";commit.Keys=[][]byte{[]byte("apple"),[]byte("orange")}
    if got,err:=coord.ProposeTxnWait(1,core.OpTxnCommit,protocol.EncodeCommitRequest(commit),time.Second);got.Accepted||!errors.Is(err,ErrTxnCohortRoute){t.Fatal(got,err)}
    commit.Keys=[][]byte{[]byte("apple"),[]byte("berry")}
    payload:=protocol.EncodeCommitRequest(commit)
    if _,ok:=f.fsms[1].Get("apple");ok{t.Fatal("prepare is visible")}
    // Lose the quorum after prepare. A timeout is not a negative decision.
    for _,id:=range []core.NodeID{2,3}{f.mesh.Register(id,func(core.NodeID,protocol.MsgType,[]byte){})}
    if got,err:=coord.ProposeTxnWait(1,core.OpTxnCommit,payload,20*time.Millisecond);got.Accepted||!errors.Is(err,raft.ErrProposeTimeout){t.Fatal(got,err)}
    if f.fsms[1].QueryTxnDecision([]byte("apple"),"owner").State!="prepared"{t.Fatal("unconfirmed commit changed leader state")}
    for _,id:=range []core.NodeID{2,3}{
        replica:=f.coords[id]
        f.mesh.Register(id,func(from core.NodeID,kind protocol.MsgType,data []byte){_=replica.Step(1,from,kind,data)})
    }
    // Reconcile the identical timestamp and cohort; retry is idempotent if
    // the first ambiguous entry is committed as part of the restored quorum.
    proposal(1,core.OpTxnCommit,payload,true)
    proposal(1,core.OpTxnCommit,payload,true)
    rollback:=&protocol.RollbackRequest{TxnID:"owner",Keys:[][]byte{[]byte("apple")}}
    proposal(1,core.OpTxnRollback,protocol.EncodeRollbackRequest(rollback),false)
    // A secondary may reference a primary owned by another shard.
    secondary:=routedPrepare("secondary","cherry");secondary.PrimaryLock=[]byte("orange")
    proposal(1,core.OpTxnPrepare,protocol.EncodePrewriteRequest(secondary),true)
    rollback.TxnID="secondary";rollback.Keys=[][]byte{[]byte("cherry"),[]byte("orange")}
    if got,err:=coord.ProposeTxnWait(1,core.OpTxnRollback,protocol.EncodeRollbackRequest(rollback),time.Second);got.Accepted||!errors.Is(err,ErrTxnCohortRoute){t.Fatal(got,err)}
    rollback.Keys=[][]byte{[]byte("cherry")}
    proposal(1,core.OpTxnRollback,protocol.EncodeRollbackRequest(rollback),true)
    deadline:=time.Now().Add(time.Second)
    for time.Now().Before(deadline){
        all:=true
        for _,n:=range f.nodes{if n.LastApplied()<f.nodes[1].LastApplied(){all=false}}
        if all{break}
        time.Sleep(2*time.Millisecond)
    }
    for id,fsm:=range f.fsms{
        for _,key:=range []string{"apple","berry"}{
            got,ok:=fsm.Get(key)
            decision:=fsm.QueryTxnDecision([]byte(key),"owner")
            if !ok||string(got)!="value-"+key||decision.State!="committed"||!decision.CommitTS.Equal(commit.CommitTS){
                t.Fatalf("replica %d key %s value=%q decision=%+v",id,key,got,decision)
            }
        }
        if fsm.QueryTxnDecision([]byte("cherry"),"secondary").State!="rolledback"||fsm.QueryTxnDecision([]byte("orange"),"cross").State!="absent"{t.Fatalf("replica %d wrong routing/rollback",id)}
    }
}

func TestTransactionRouteRejectsAmbiguousOwnership(t *testing.T){
    router:=NewRouter()
    router.SetPartitions([]*RangePartition{
        {ShardID:1,StartKey:[]byte("a"),EndKey:[]byte("m")},
        {ShardID:2,StartKey:[]byte("b"),EndKey:[]byte("z")},
    })
    if err:=router.validateTxnCohort(1,[][]byte{[]byte("berry")});!errors.Is(err,ErrTxnCohortRoute){t.Fatal(err)}
}
