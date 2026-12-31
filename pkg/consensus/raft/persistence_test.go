package raft

import (
 "encoding/json"
 "os"
 "path/filepath"
 "testing"

 "github.com/Aneesh495/meridian/pkg/core"
 "github.com/Aneesh495/meridian/pkg/protocol"
)

type durableWire struct { messages []protocol.MsgType }
func (w *durableWire) Send(_, _ core.NodeID, kind protocol.MsgType, _ []byte) error {
 w.messages = append(w.messages, kind); return nil
}
func (w *durableWire) Broadcast(_ core.NodeID, _ []core.NodeID, kind protocol.MsgType, _ []byte) error { w.messages = append(w.messages, kind); return nil }

func openDurableFixture(t *testing.T, path string, fsm StateMachine, wire Transport, peers []core.NodeID) *Node {
 t.Helper()
 n,err := OpenPersistentNode(DefaultConfig(1, peers),fsm,wire,path)
 if err!=nil { t.Fatal(err) }; return n
}
func entryData(t *testing.T, key, value string) []byte {
 t.Helper(); data, err := json.Marshal(map[string]any{"k":key,"v":[]byte(value)})
 if err != nil { t.Fatal(err) }; return data
}
func TestRestartRetainsPriorVoteAndTerm(t *testing.T) {
 path := filepath.Join(t.TempDir(),"state.json")
 wire := &durableWire{}
 n := openDurableFixture(t,path,NewKeyValueFSM(),wire,[]core.NodeID{2,3})
 vote := n.handleRequestVote(&protocol.RequestVoteArgs{Term:7,CandidateID:2})
 if !vote.VoteGranted { t.Fatal("first vote not granted") }
 n.Stop()
 n = openDurableFixture(t,path,NewKeyValueFSM(),wire,[]core.NodeID{2,3})
 defer n.Stop()
 if n.Term()!=7 || n.votedFor!=2 { t.Fatalf("restart lost term/vote: %d/%d",n.Term(),n.votedFor) }
 if n.handleRequestVote(&protocol.RequestVoteArgs{Term:7,CandidateID:3}).VoteGranted { t.Fatal("second vote in same term granted after restart") }
}

func TestRestartRetainsCommittedAndUncommittedLog(t *testing.T) {
 path := filepath.Join(t.TempDir(),"state.json")
 wire := &durableWire{}
 n := openDurableFixture(t,path,NewKeyValueFSM(),wire,[]core.NodeID{2})
 args := &protocol.AppendEntriesArgs{Term:4,LeaderID:2,LeaderCommit:1,Entries:[]protocol.RaftLogEntry{
  {Term:4,Index:1,Type:core.OpPut,Data:entryData(t,"committed","a")},
  {Term:4,Index:2,Type:core.OpPut,Data:entryData(t,"pending","b")},
 }}
 if err := n.Step(2,protocol.MsgAppendEntries,protocol.EncodeAppendEntriesArgs(args)); err != nil { t.Fatal(err) }
 if len(wire.messages)!=1 || wire.messages[0]!=protocol.MsgAppendEntriesResp { t.Fatal("no append response") }
 n.Stop()
 fsm := NewKeyValueFSM()
 n = openDurableFixture(t,path,fsm,wire,[]core.NodeID{2})
 defer n.Stop()
 if n.Term()!=4 || n.log.LastIndex()!=2 || n.log.commitIndex!=1 || n.LastApplied()!=1 { t.Fatalf("lost stable log: %d/%d/%d/%d",n.Term(),n.log.LastIndex(),n.log.commitIndex,n.LastApplied()) }
 if value,ok:=fsm.Get("committed"); !ok || string(value)!="a" { t.Fatal("committed state not rebuilt") }
 if _,ok:=fsm.Get("pending"); ok { t.Fatal("uncommitted state applied on recovery") }
 if !n.handleAppendEntries(&protocol.AppendEntriesArgs{Term:4,LeaderID:2,PrevLogIndex:2,PrevLogTerm:4,LeaderCommit:2}).Success { t.Fatal("recovered suffix not usable") }
 if value,ok:=fsm.Get("pending"); !ok || string(value)!="b" { t.Fatal("pending state not applied on later commit") }
}

func TestLocalSnapshotPlusSuffixRebuildsFreshFSM(t *testing.T) {
 path:=filepath.Join(t.TempDir(),"state.json")
 n:=openDurableFixture(t,path,NewKeyValueFSM(),&durableWire{},nil)
 n.startElection()
 if err:=n.ProposeWait(core.OpPut,entryData(t,"first","a"),0); err!=nil { t.Fatal(err) }
 if err:=n.TakeSnapshot(); err!=nil { t.Fatal(err) }
 if err:=n.ProposeWait(core.OpPut,entryData(t,"second","b"),0); err!=nil { t.Fatal(err) }
 n.Stop()
 fsm:=NewKeyValueFSM()
 n=openDurableFixture(t,path,fsm,&durableWire{},nil)
 defer n.Stop()
 for k,v:=range map[string]string{"first":"a","second":"b"} {
  if got,ok:=fsm.Get(k); !ok||string(got)!=v { t.Fatalf("lost snapshot/suffix %s",k) }
 }
 if n.log.compactIndex==0 || n.log.commitIndex!=n.LastApplied() { t.Fatal("snapshot frontier not restored") }
}

func TestPersistenceFailureCannotSendPositiveReply(t *testing.T) {
 parent:=t.TempDir()
 dir:=filepath.Join(parent,"active")
 if err:=os.Mkdir(dir,0700); err!=nil { t.Fatal(err) }
 wire:=&durableWire{}
 n:=openDurableFixture(t,filepath.Join(dir,"state.json"),nil,wire,[]core.NodeID{2})
 defer n.Stop()
 if err:=os.Rename(dir,filepath.Join(parent,"removed")); err!=nil { t.Fatal(err) }
 args:=&protocol.RequestVoteArgs{Term:8,CandidateID:2}
 err:=n.Step(2,protocol.MsgRequestVote,protocol.EncodeRequestVoteArgs(args))
 if err==nil || len(wire.messages)!=0 { t.Fatalf("stable write failure not fail-closed: %v, sent=%v",err,wire.messages) }
}

func TestStableImageRejectsCorruptionAndConcurrentOpen(t *testing.T) {
 path:=filepath.Join(t.TempDir(),"state.json")
 cfg:=DefaultConfig(1,nil)
 n:=openDurableFixture(t,path,NewKeyValueFSM(),&durableWire{},nil)
 if other,err:=OpenPersistentNode(cfg,NewKeyValueFSM(),&durableWire{},path); err==nil { other.Stop();t.Fatal("second writer accepted") }
 n.Stop()
 data,err:=os.ReadFile(path);if err!=nil { t.Fatal(err) }
 data[len(data)/2]^=1
 if err=os.WriteFile(path,data,0600);err!=nil { t.Fatal(err) }
 if other,err:=OpenPersistentNode(cfg,NewKeyValueFSM(),&durableWire{},path);err==nil { other.Stop(); t.Fatal("corrupted image was accepted") }
}

func TestAppendWriteFailureLeavesPriorImageAndNoResponse(t *testing.T) {
 parent:=t.TempDir()
 dir:=filepath.Join(parent,"active")
 if err:=os.Mkdir(dir,0700);err!=nil { t.Fatal(err) }
 path:=filepath.Join(dir,"state.json")
 wire:=&durableWire{}
 n:=openDurableFixture(t,path,nil,wire,[]core.NodeID{2})
 if !n.handleRequestVote(&protocol.RequestVoteArgs{Term:8,CandidateID:2}).VoteGranted { t.Fatal("vote not recorded") }
 saved:=filepath.Join(parent,"saved")
 if err:=os.Rename(dir,saved);err!=nil { t.Fatal(err) }
 args:=&protocol.AppendEntriesArgs{Term:8,LeaderID:2,LeaderCommit:1,Entries:[]protocol.RaftLogEntry{
  {Term:8,Index:1,Type:core.OpPut,Data:entryData(t,"key","value")},
 }}
 err:=n.Step(2,protocol.MsgAppendEntries,protocol.EncodeAppendEntriesArgs(args))
 if err==nil || len(wire.messages)!=0 { t.Fatalf("append failure acknowledged: %v messages=%v",err,wire.messages) }
 n.Stop()
 n=openDurableFixture(t,filepath.Join(saved,"state.json"),NewKeyValueFSM(),wire,[]core.NodeID{2})
 defer n.Stop()
 if n.Term()!=8 || n.votedFor!=2 || n.log.LastIndex()!=0 || n.log.commitIndex!=0 { t.Fatal("failed append changed prior stable image") }
}
