package multiraft

import (
    "testing"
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
