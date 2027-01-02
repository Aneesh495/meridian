package multiraft

import (
    "bytes"
    "errors"
    "os"
    "path/filepath"
    "testing"
    "time"

    "github.com/Aneesh495/meridian/pkg/consensus/raft"
    "github.com/Aneesh495/meridian/pkg/core"
    "github.com/Aneesh495/meridian/pkg/hlc"
    "github.com/Aneesh495/meridian/pkg/protocol"
)

type twoGroupFixture struct {
    router *Router
    mesh map[core.ShardID]*raft.MemoryTransport
    coords map[core.NodeID]*Coordinator
    nodes map[core.ShardID]map[core.NodeID]*raft.Node
    fsms map[core.ShardID]map[core.NodeID]*raft.KeyValueFSM
}
func newTwoGroupFixture(t *testing.T)twoGroupFixture{
    t.Helper()
    router:=NewRouter()
    router.SetPartitions([]*RangePartition{
        {ShardID:1,StartKey:[]byte("a"),EndKey:[]byte("m"),Peers:[]core.NodeID{1,2,3}},
        {ShardID:2,StartKey:[]byte("m"),EndKey:[]byte("z"),Peers:[]core.NodeID{1,2,3}},
    })
    f:=twoGroupFixture{router:router,mesh:map[core.ShardID]*raft.MemoryTransport{},
        coords:map[core.NodeID]*Coordinator{},nodes:map[core.ShardID]map[core.NodeID]*raft.Node{},
        fsms:map[core.ShardID]map[core.NodeID]*raft.KeyValueFSM{}}
    for _,shard:=range []core.ShardID{1,2}{
        f.mesh[shard]=raft.NewMemoryTransport()
        f.nodes[shard]=map[core.NodeID]*raft.Node{}
        f.fsms[shard]=map[core.NodeID]*raft.KeyValueFSM{}
    }
    for _,id:=range []core.NodeID{1,2,3}{
        coord:=NewCoordinator(id,router,f.mesh[1])
        f.coords[id]=coord
        for _,shard:=range []core.ShardID{1,2}{
            peers:=[]core.NodeID{}
            for _,peer:=range []core.NodeID{1,2,3}{if peer!=id{peers=append(peers,peer)}}
            cfg:=raft.DefaultConfig(id,peers)
            cfg.EnablePreVote=false
            cfg.ElectionTimeout=10*time.Second
            if id==1{cfg.ElectionTimeout=30*time.Millisecond}
            cfg.ElectionJitter=func(time.Duration)time.Duration{return 0}
            fsm:=raft.NewKeyValueFSM()
            node:=raft.NewNode(cfg,fsm,f.mesh[shard])
            f.fsms[shard][id]=fsm;f.nodes[shard][id]=node
            coord.AddGroup(shard,node)
            shardID:=shard
            f.mesh[shard].Register(id,func(from core.NodeID,kind protocol.MsgType,data []byte){_=coord.Step(shardID,from,kind,data)})
        }
        coord.Start()
        t.Cleanup(coord.Stop)
    }
    deadline:=time.Now().Add(2*time.Second)
    for time.Now().Before(deadline){
        if f.nodes[1][1].Role()==core.RoleLeader&&f.nodes[2][1].Role()==core.RoleLeader{return f}
        time.Sleep(2*time.Millisecond)
    }
    t.Fatal("both real Raft groups must elect the local coordinator")
    return f
}
func(f twoGroupFixture)prepare(t *testing.T,owner core.TxnID){
    t.Helper()
    c:=f.coords[1]
    requests:=[]struct{shard core.ShardID;req *protocol.PrewriteRequest}{
        {1,routedPrepare(owner,"apple","berry")},{2,routedPrepare(owner,"orange")},
    }
    for _,r:=range requests{
        result,err:=c.ProposeTxnWait(r.shard,core.OpTxnPrepare,protocol.EncodePrewriteRequest(r.req),time.Second)
        if err!=nil||!result.Accepted{t.Fatal(result,err)}
    }
}
func intentExample(owner core.TxnID)PreparedCommitIntent{
    return PreparedCommitIntent{Owner:owner,Primary:PreparedKey{1,[]byte("apple")},
        CommitTS:hlc.NewTimestamp(200,0,1),Secondaries:[]PreparedKey{{2,[]byte("orange")},{1,[]byte("berry")}}}
}

func TestDurableIntentRecoversAcrossTwoPreparedRaftGroups(t *testing.T){
    f:=newTwoGroupFixture(t);owner:=core.TxnID("recover-owner")
    f.prepare(t,owner)
    c:=f.coords[1]
    path:=filepath.Join(t.TempDir(),"intent.json")
    in:=intentExample(owner)
    if err:=WritePreparedCommitIntent(path,in);err!=nil{t.Fatal(err)}
    in.Secondaries[0],in.Secondaries[1]=in.Secondaries[1],in.Secondaries[0]
    if err:=WritePreparedCommitIntent(path,in);err!=nil{t.Fatal(err)}
    // A recover-only caller cannot turn a prepared primary into a commit.
    receipt,err:=c.RecoverPreparedCommit(path,time.Second)
    if !errors.Is(err,ErrDecisionUnresolved)||receipt.Primary.State!="prepared"||len(receipt.Resolved)!=0{t.Fatal(receipt,err)}
    if _,ok:=f.fsms[2][1].Get("orange");ok{t.Fatal("secondary became visible before authority")}
    // Lose secondary quorum. The committed primary and healthy secondary
    // are authoritative, but the unavailable group remains unresolved.
    for _,id:=range []core.NodeID{2,3}{f.mesh[2].Register(id,func(core.NodeID,protocol.MsgType,[]byte){})}
    receipt,err=c.CommitPrepared(path,150*time.Millisecond)
    if !errors.Is(err,ErrDecisionUnresolved)||receipt.Primary.State!="prepared"||len(receipt.Resolved)!=0{t.Fatal(receipt,err)}
    if f.fsms[1][1].QueryTxnDecision([]byte("apple"),owner).State!="prepared"{t.Fatal("missing prepare quorum authorized a primary commit")}
    restoreSecondary:=func(){
        for _,id:=range []core.NodeID{2,3}{
            replica:=f.coords[id]
            f.mesh[2].Register(id,func(from core.NodeID,kind protocol.MsgType,data []byte){_=replica.Step(2,from,kind,data)})
        }
    }
    restoreSecondary()
    // Simulate controller loss immediately after the authoritative primary
    // command, before secondary resolution. The durable journal predates it.
    primary,err:=c.ProposeTxnWait(1,core.OpTxnCommit,protocol.EncodeCommitRequest(&protocol.CommitRequest{
        TxnID:owner,CommitTS:in.CommitTS,Keys:[][]byte{in.Primary.Key},
    }),time.Second)
    if err!=nil||!primary.Accepted{t.Fatal(primary,err)}
    for _,id:=range []core.NodeID{2,3}{f.mesh[2].Register(id,func(core.NodeID,protocol.MsgType,[]byte){})}
    receipt,err=c.RecoverPreparedCommit(path,500*time.Millisecond)
    if !errors.Is(err,ErrSecondaryUnresolved)||receipt.Primary.State!="committed"||
       !receipt.Primary.CommitTS.Equal(in.CommitTS)||len(receipt.Resolved)!=1||len(receipt.Pending)!=1||
       string(receipt.Pending[0].Key)!="orange"{t.Fatal(receipt,err)}
    if f.fsms[2][1].QueryTxnDecision([]byte("orange"),owner).State!="prepared"{t.Fatal("minority asserted terminal state")}
    restoreSecondary()
    // Reconstruct a controller with no original descriptor in memory.
    // The original replica schedulers remain active; this proves durable
    // controller-handle recovery, not an OS crash of every Raft member.
    recovered:=NewCoordinator(1,f.router,f.mesh[1])
    recovered.AddGroup(1,f.nodes[1][1]);recovered.AddGroup(2,f.nodes[2][1])
    for attempt:=0;attempt<2;attempt++{
        receipt,err=recovered.RecoverPreparedCommit(path,time.Second)
        if err!=nil||receipt.Primary.State!="committed"||len(receipt.Resolved)!=2||len(receipt.Pending)!=0{t.Fatal(receipt,err)}
    }
    for _,k:=range []PreparedKey{{1,[]byte("apple")},{1,[]byte("berry")},{2,[]byte("orange")}}{
        got,ok:=f.fsms[k.Shard][1].Get(string(k.Key))
        decision:=f.fsms[k.Shard][1].QueryTxnDecision(k.Key,owner)
        if !ok||!bytes.Equal(got,[]byte("value-"+string(k.Key)))||decision.State!="committed"||!decision.CommitTS.Equal(in.CommitTS){t.Fatal(k,got,decision)}
    }
}

func TestPreparedJournalRejectsChangedCohortAndFollowsRollbackDecision(t *testing.T){
    f:=newTwoGroupFixture(t);owner:=core.TxnID("rollback-owner")
    f.prepare(t,owner)
    c:=f.coords[1]
    path:=filepath.Join(t.TempDir(),"intent.json")
    in:=intentExample(owner)
    if err:=WritePreparedCommitIntent(path,in);err!=nil{t.Fatal(err)}
    changed:=in;changed.CommitTS=hlc.NewTimestamp(201,0,1)
    if err:=WritePreparedCommitIntent(path,changed);err==nil{t.Fatal("changed intent replaced journal")}
    b,err:=os.ReadFile(path);if err!=nil{t.Fatal(err)}
    b[len(b)-4]^=1
    corrupt:=path+".bad";if err=os.WriteFile(corrupt,b,0600);err!=nil{t.Fatal(err)}
    prev:=f.nodes[1][1].LastApplied()
    if _,err=c.CommitPrepared(corrupt,time.Second);err==nil{t.Fatal("corrupt journal accepted")}
    if f.nodes[1][1].LastApplied()!=prev{t.Fatal("corrupt journal reached consensus")}
    wrong:=in;wrong.Secondaries=[]PreparedKey{{1,[]byte("orange")}}
    wrongPath:=path+".route";if err=WritePreparedCommitIntent(wrongPath,wrong);err!=nil{t.Fatal(err)}
    if _,err=c.CommitPrepared(wrongPath,time.Second);!errors.Is(err,ErrTxnCohortRoute){t.Fatal(err)}
    if f.nodes[1][1].LastApplied()!=prev{t.Fatal("invalid cohort reached consensus")}
    response,err:=c.ProposeTxnWait(1,core.OpTxnRollback,protocol.EncodeRollbackRequest(&protocol.RollbackRequest{TxnID:owner,Keys:[][]byte{[]byte("apple")}}),time.Second)
    if err!=nil||!response.Accepted{t.Fatal(response,err)}
    receipt,err:=c.CommitPrepared(path,time.Second)
    if err!=nil||receipt.Primary.State!="rolledback"||len(receipt.Resolved)!=2 {t.Fatal(receipt,err)}
    for _,k:=range in.Secondaries{
        if f.fsms[k.Shard][1].QueryTxnDecision(k.Key,owner).State!="rolledback"{t.Fatal("rollback not reconciled",k)}
        if _,ok:=f.fsms[k.Shard][1].Get(string(k.Key));ok{t.Fatal("rollback became visible",k)}
    }
}

func TestCommitPreparedRequiresAllRecordedParticipantPrepares(t *testing.T){
    f:=newTwoGroupFixture(t);owner:=core.TxnID("begin-owner")
    c:=f.coords[1]
    in:=intentExample(owner)
    path:=filepath.Join(t.TempDir(),"intent.json")
    if err:=WritePreparedCommitIntent(path,in);err!=nil{t.Fatal(err)}
    one,err:=c.ProposeTxnWait(1,core.OpTxnPrepare,protocol.EncodePrewriteRequest(routedPrepare(owner,"apple","berry")),time.Second)
    if err!=nil||!one.Accepted{t.Fatal(one,err)}
    r,err:=c.CommitPrepared(path,time.Second)
    if !errors.Is(err,ErrDecisionUnresolved)||r.Primary.State!="prepared"||len(r.Resolved)!=0{t.Fatal(r,err)}
    if state:=f.fsms[1][1].QueryTxnDecision(in.Primary.Key,owner).State;state!="prepared"{t.Fatal(state)}
    two,err:=c.ProposeTxnWait(2,core.OpTxnPrepare,protocol.EncodePrewriteRequest(routedPrepare(owner,"orange")),time.Second)
    if err!=nil||!two.Accepted{t.Fatal(two,err)}
    r,err=c.CommitPrepared(path,time.Second)
    if err!=nil||r.Primary.State!="committed"||len(r.Resolved)!=2||len(r.Pending)!=0{t.Fatal(r,err)}
}


func TestPreparedCohortPreflightRejectsDifferentLockIdentityAndTimestamp(t *testing.T){
    scenarios:=[]struct{name string; modify func(*protocol.PrewriteRequest)}{
        {"wrong-primary",func(r *protocol.PrewriteRequest){r.PrimaryLock=[]byte("foreign-primary")}},
        {"different-start",func(r *protocol.PrewriteRequest){r.StartTS=hlc.NewTimestamp(150,0,1);r.MinCommitTS=r.StartTS}},
        {"future-minimum",func(r *protocol.PrewriteRequest){r.MinCommitTS=hlc.NewTimestamp(250,0,1)}},
    }
    for _,scenario:=range scenarios{t.Run(scenario.name,func(t *testing.T){
        f:=newTwoGroupFixture(t)
        c:=f.coords[1];owner:=core.TxnID("invalid-cohort-"+scenario.name)
        first:=routedPrepare(owner,"apple","berry")
        second:=routedPrepare(owner,"orange")
        scenario.modify(second)
        for _,r:=range []struct{shard core.ShardID; req *protocol.PrewriteRequest}{{1,first},{2,second}}{
            result,err:=c.ProposeTxnWait(r.shard,core.OpTxnPrepare,protocol.EncodePrewriteRequest(r.req),time.Second)
            if err!=nil||!result.Accepted{t.Fatal(result,err)}
        }
        in:=intentExample(owner);path:=filepath.Join(t.TempDir(),"intent.json")
        if err:=WritePreparedCommitIntent(path,in);err!=nil{t.Fatal(err)}
        receipt,err:=c.CommitPrepared(path,time.Second)
        if !errors.Is(err,ErrDecisionUnresolved)||receipt.Primary.State!="prepared"||len(receipt.Resolved)!=0{
            t.Fatalf("invalid prepared participant authorized primary decision: %+v, %v",receipt,err)
        }
        for _,k:=range []PreparedKey{{1,[]byte("apple")},{1,[]byte("berry")},{2,[]byte("orange")}}{
            if state:=f.fsms[k.Shard][1].QueryTxnDecision(k.Key,owner).State;state!="prepared"{t.Fatal(k,state)}
            if _,ok:=f.fsms[k.Shard][1].Get(string(k.Key));ok{t.Fatal("invalid cohort visible",k)}
        }
    })}
}


func TestRecoveredPrimaryCannotCommitMismatchedSecondaryAndRetainsIdentityInSnapshot(t *testing.T){
    f:=newTwoGroupFixture(t);c:=f.coords[1];owner:=core.TxnID("mismatched-recovery")
    first:=routedPrepare(owner,"apple","berry")
    second:=routedPrepare(owner,"orange")
    second.StartTS=hlc.NewTimestamp(150,0,1);second.MinCommitTS=second.StartTS
    for _,r:=range []struct{shard core.ShardID;req *protocol.PrewriteRequest}{{1,first},{2,second}}{
        result,err:=c.ProposeTxnWait(r.shard,core.OpTxnPrepare,protocol.EncodePrewriteRequest(r.req),time.Second)
        if err!=nil||!result.Accepted{t.Fatal(result,err)}
    }
    in:=intentExample(owner);path:=filepath.Join(t.TempDir(),"intent.json")
    if err:=WritePreparedCommitIntent(path,in);err!=nil{t.Fatal(err)}
    result,err:=c.ProposeTxnWait(1,core.OpTxnCommit,protocol.EncodeCommitRequest(&protocol.CommitRequest{
        TxnID:owner,CommitTS:in.CommitTS,Keys:[][]byte{in.Primary.Key}}),time.Second)
    if err!=nil||!result.Accepted{t.Fatal(result,err)}
    for i:=0;i<2;i++{
        receipt,err:=c.RecoverPreparedCommit(path,time.Second)
        if !errors.Is(err,ErrSecondaryUnresolved)||receipt.Primary.State!="committed"||
            len(receipt.Resolved)!=1||len(receipt.Pending)!=1||string(receipt.Pending[0].Key)!="orange"{
            t.Fatal(receipt,err)
        }
        if state:=f.fsms[2][1].QueryTxnDecision([]byte("orange"),owner).State;state!="prepared"{t.Fatal(state)}
        if _,ok:=f.fsms[2][1].Get("orange");ok{t.Fatal("wrong transaction start became visible")}
    }
    saved,err:=f.fsms[1][1].Snapshot();if err!=nil{t.Fatal(err)}
    restored:=raft.NewKeyValueFSM();if err=restored.Restore(saved);err!=nil{t.Fatal(err)}
    decision:=restored.QueryTxnDecision(in.Primary.Key,owner)
    if decision.Prepare==nil||!bytes.Equal(decision.Prepare.Primary,in.Primary.Key)||
        !decision.Prepare.StartTS.Equal(first.StartTS)||!decision.Prepare.MinimumTS.Equal(first.MinCommitTS){
        t.Fatal("terminal prepare identity lost",decision)
    }
    decision.Prepare.Primary[0]='X'
    if got:=restored.QueryTxnDecision(in.Primary.Key,owner);!bytes.Equal(got.Prepare.Primary,in.Primary.Key){
        t.Fatal("query exposed mutable decision state")
    }
}


func TestPreparedCommitDoesNotExposePrimaryAfterSameGroupParticipantRollback(t *testing.T) {
    f:=newTwoGroupFixture(t)
    c:=f.coords[1]
    owner:=core.TxnID("cohort-interleaved-rollback")
    f.prepare(t,owner)
    in:=intentExample(owner)
    path:=filepath.Join(t.TempDir(),"interleaved.json")
    if err:=WritePreparedCommitIntent(path,in);err!=nil{t.Fatal(err)}
    // Freeze the remote quorum after both groups prepared. The coordinator
    // can observe apple and berry locally, but must wait at orange.
    for _,id:=range []core.NodeID{2,3}{
        f.mesh[2].Register(id,func(core.NodeID,protocol.MsgType,[]byte){})
    }
    restored:=false
    restore:=func(){
        if restored{return}
        restored=true
        for _,id:=range []core.NodeID{2,3}{
            replica:=f.coords[id]
            f.mesh[2].Register(id,func(from core.NodeID,kind protocol.MsgType,data []byte){
                _=replica.Step(2,from,kind,data)
            })
        }
    }
    defer restore()
    before:=f.nodes[1][1].LastApplied()
    type outcome struct{receipt PreparedRecoveryReceipt;err error}
    done:=make(chan outcome,1)
    go func(){r,e:=c.CommitPrepared(path,3*time.Second);done<-outcome{r,e}}()
    deadline:=time.Now().Add(time.Second)
    for f.nodes[1][1].LastApplied()<before+2 && time.Now().Before(deadline){
        time.Sleep(time.Millisecond)
    }
    if f.nodes[1][1].LastApplied()<before+2{t.Fatal("local primary and secondary read barriers did not complete")}
    // The exact owner/berry rollback is replicated on the same group
    // after the preflight barrier, while remote quorum is still absent.
    result,err:=c.ProposeTxnWait(1,core.OpTxnRollback,protocol.EncodeRollbackRequest(&protocol.RollbackRequest{
        TxnID:owner,Keys:[][]byte{[]byte("berry")},
    }),time.Second)
    if err!=nil||!result.Accepted{t.Fatal(result,err)}
    if f.fsms[1][1].QueryTxnDecision([]byte("berry"),owner).State!="rolledback"{t.Fatal("rollback not applied")}
    restore()
    var got outcome
    select{case got=<-done:case <-time.After(4*time.Second):t.Fatal("commit did not finish")}
    if !errors.Is(got.err,ErrDecisionUnresolved)||got.receipt.Primary.State!="prepared"||len(got.receipt.Resolved)!=0{
        t.Fatalf("same-group rollback authorized irreversible primary: %+v, %v",got.receipt,got.err)
    }
    for _,k:=range []PreparedKey{{1,[]byte("apple")},{2,[]byte("orange")}}{
        if decision:=f.fsms[k.Shard][1].QueryTxnDecision(k.Key,owner);decision.State!="prepared"{t.Fatal(k,decision)}
        if _,ok:=f.fsms[k.Shard][1].Get(string(k.Key));ok{t.Fatal("partial value became visible",k)}
    }
}


func TestPreparedCommitPublishesCompleteLocalCohort(t *testing.T){
    f:=newTwoGroupFixture(t);c:=f.coords[1];owner:=core.TxnID("cohort-atomic-success")
    f.prepare(t,owner)
    in:=intentExample(owner);path:=filepath.Join(t.TempDir(),"complete.json")
    if err:=WritePreparedCommitIntent(path,in);err!=nil{t.Fatal(err)}
    receipt,err:=c.CommitPrepared(path,2*time.Second)
    if err!=nil||receipt.Primary.State!="committed"||len(receipt.Resolved)!=2||len(receipt.Pending)!=0{
        t.Fatal(receipt,err)
    }
    for _,k:=range []PreparedKey{{1,[]byte("apple")},{1,[]byte("berry")},{2,[]byte("orange")}}{
        decision:=f.fsms[k.Shard][1].QueryTxnDecision(k.Key,owner)
        value,ok:=f.fsms[k.Shard][1].Get(string(k.Key))
        if decision.State!="committed"||!decision.CommitTS.Equal(in.CommitTS)||!ok||
            !bytes.Equal(value,[]byte("value-"+string(k.Key))){t.Fatal(k,decision,value)}
    }
    receipt,err=c.RecoverPreparedCommit(path,time.Second)
    if err!=nil||len(receipt.Resolved)!=2||len(receipt.Pending)!=0{t.Fatal(receipt,err)}
}
