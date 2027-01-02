package multiraft

import (
    "bytes"
    "crypto/sha256"
    "encoding/hex"
    "encoding/json"
    "errors"
    "fmt"
    "io"
    "os"
    "path/filepath"
    "sort"
    "time"
    "unicode/utf8"

    "github.com/Aneesh495/meridian/pkg/consensus/raft"
    "github.com/Aneesh495/meridian/pkg/core"
    "github.com/Aneesh495/meridian/pkg/hlc"
    "github.com/Aneesh495/meridian/pkg/protocol"
)

const maxPreparedJournalBytes = 1 << 20

var ErrDecisionUnresolved = errors.New("meridian/multiraft: primary decision not terminal")
var ErrSecondaryUnresolved = errors.New("meridian/multiraft: terminal primary has unresolved secondary participants")

// PreparedKey is one exact participant key in the static routing cohort.
type PreparedKey struct {
    Shard core.ShardID `json:"shard"`
    Key []byte `json:"key"`
}

// PreparedCommitIntent freezes the caller's already-prepared cohort before
// requesting the primary decision. It is not proof of a prepare or a commit.
type PreparedCommitIntent struct {
    Owner core.TxnID `json:"owner"`
    Primary PreparedKey `json:"primary"`
    CommitTS hlc.Timestamp `json:"commit_ts"`
    Secondaries []PreparedKey `json:"secondaries"`
}

type preparedJournal struct {
    Version int `json:"version"`
    Payload json.RawMessage `json:"payload"`
    SHA256 string `json:"sha256"`
}

func normalizedIntent(in PreparedCommitIntent) (PreparedCommitIntent,error) {
    if in.Owner=="" || !utf8.ValidString(string(in.Owner)) || len(in.Owner)>256 ||
        in.CommitTS.IsZero() || len(in.Primary.Key)==0 || len(in.Primary.Key)>65536 ||
        len(in.Secondaries)>1024 {
        return PreparedCommitIntent{},errors.New("invalid prepared commit intent")
    }
    out:=PreparedCommitIntent{Owner:in.Owner,Primary:PreparedKey{in.Primary.Shard,bytes.Clone(in.Primary.Key)},
        CommitTS:in.CommitTS,Secondaries:make([]PreparedKey,0,len(in.Secondaries))}
    keys:=map[string]bool{string(in.Primary.Key):true}
    for _,k:=range in.Secondaries {
        if len(k.Key)==0 || len(k.Key)>65536 || keys[string(k.Key)] {
            return PreparedCommitIntent{},errors.New("invalid or duplicate prepared participant")
        }
        keys[string(k.Key)]=true
        out.Secondaries=append(out.Secondaries,PreparedKey{k.Shard,bytes.Clone(k.Key)})
    }
    sort.Slice(out.Secondaries,func(i,j int)bool{
        a,b:=out.Secondaries[i],out.Secondaries[j]
        if a.Shard!=b.Shard{return a.Shard<b.Shard}
        return bytes.Compare(a.Key,b.Key)<0
    })
    return out,nil
}

func encodePreparedJournal(intent PreparedCommitIntent)([]byte,error){
    normalized,err:=normalizedIntent(intent)
    if err!=nil{return nil,err}
    payload,err:=json.Marshal(normalized)
    if err!=nil{return nil,err}
    sum:=sha256.Sum256(payload)
    data,err:=json.Marshal(preparedJournal{1,payload,hex.EncodeToString(sum[:])})
    if err!=nil{return nil,err}
    if len(data)>maxPreparedJournalBytes{return nil,errors.New("prepared journal exceeds byte bound")}
    return data,nil
}

func readPreparedJournal(path string)(PreparedCommitIntent,[]byte,error){
    fi,err:=os.Lstat(path)
    if err!=nil{return PreparedCommitIntent{},nil,err}
    if !fi.Mode().IsRegular(){return PreparedCommitIntent{},nil,errors.New("prepared journal is not a regular file")}
    f,err:=os.Open(path)
    if err!=nil{return PreparedCommitIntent{},nil,err}
    defer f.Close()
    data,err:=io.ReadAll(io.LimitReader(f,maxPreparedJournalBytes+1))
    if err!=nil{return PreparedCommitIntent{},nil,err}
    if len(data)>maxPreparedJournalBytes{return PreparedCommitIntent{},nil,errors.New("prepared journal exceeds byte bound")}
    var envelope preparedJournal
    if err=json.Unmarshal(data,&envelope);err!=nil{return PreparedCommitIntent{},nil,err}
    if envelope.Version!=1{return PreparedCommitIntent{},nil,errors.New("unsupported prepared journal version")}
    var in PreparedCommitIntent
    if err=json.Unmarshal(envelope.Payload,&in);err!=nil{return PreparedCommitIntent{},nil,err}
    encoded,err:=encodePreparedJournal(in)
    if err!=nil{return PreparedCommitIntent{},nil,err}
    if !bytes.Equal(data,encoded){return PreparedCommitIntent{},nil,errors.New("invalid or noncanonical prepared journal checksum")}
    return in,data,nil
}

func syncPreparedDir(dir string)error{
    f,err:=os.Open(dir)
    if err!=nil{return err}
    defer f.Close()
    return f.Sync()
}

// WritePreparedCommitIntent publishes a checked immutable journal using an
// fsynced same-directory file and no-replace hard link. Repeating the
// identical canonical intent is safe; different bytes never replace it.
// A caller must not request the primary decision until this returns nil.
func WritePreparedCommitIntent(path string,intent PreparedCommitIntent)error{
    data,err:=encodePreparedJournal(intent)
    if err!=nil{return err}
    dir:=filepath.Dir(path)
    tmp,err:=os.CreateTemp(dir,".prepared-intent-")
    if err!=nil{return err}
    defer os.Remove(tmp.Name())
    _,err=tmp.Write(data)
    if err==nil{err=tmp.Sync()}
    closeErr:=tmp.Close()
    if err!=nil{return err}
    if closeErr!=nil{return closeErr}
    if err=os.Link(tmp.Name(),path);err!=nil{
        if !errors.Is(err,os.ErrExist){return err}
        _,existing,readErr:=readPreparedJournal(path)
        if readErr!=nil{return readErr}
        if !bytes.Equal(existing,data){return errors.New("prepared journal already binds different intent")}
    }
    return syncPreparedDir(dir)
}

// PreparedRecoveryReceipt distinguishes the quorum-observed primary
// decision from each individually verified secondary resolution.
type PreparedRecoveryReceipt struct {
    Primary raft.ReplicatedTxnDecision
    Resolved []PreparedKey
    Pending []PreparedKey
}

// RecoverPreparedCommit reconciles only a terminal primary from an existing
// durable intent. Absence, prepare or a quorum failure never implies abort.
func(c *Coordinator) RecoverPreparedCommit(path string,timeout time.Duration)(PreparedRecoveryReceipt,error){
    return c.resolvePrepared(path,timeout,false)
}

// CommitPrepared begins or retries the exact frozen primary decision after a
// successful journal write. It never chooses a different timestamp or cohort.
func(c *Coordinator) CommitPrepared(path string,timeout time.Duration)(PreparedRecoveryReceipt,error){
    return c.resolvePrepared(path,timeout,true)
}

func verifyPreparedIdentity(state raft.ReplicatedTxnDecision,primary []byte,
    start *hlc.Timestamp,commit *hlc.Timestamp)error{
    p:=state.Prepare
    if p==nil||!bytes.Equal(p.Primary,primary)||p.StartTS.IsZero()||
        (start!=nil&&!p.StartTS.Equal(*start))||(commit!=nil&&commit.Less(p.MinimumTS)){
        return fmt.Errorf("%w: incompatible prepared lock identity or timestamp",core.ErrTxnConflict)
    }
    return nil
}

func(c *Coordinator) resolvePrepared(path string,timeout time.Duration,initiate bool)(PreparedRecoveryReceipt,error){
    var receipt PreparedRecoveryReceipt
    in,_,err:=readPreparedJournal(path)
    if err!=nil{return receipt,err}
    receipt.Pending=append([]PreparedKey(nil),in.Secondaries...)
    if c.router==nil{return receipt,core.ErrPartitionUnreachable}
    // Validate the complete saved routing cohort before submitting anything.
    for _,k:=range append([]PreparedKey{in.Primary},in.Secondaries...){
        if err=c.router.validateTxnCohort(k.Shard,[][]byte{k.Key});err!=nil{return receipt,err}
    }
    if timeout<=0{return receipt,errors.New("nonpositive recovery deadline")}
    deadline:=time.Now().Add(timeout)
    remaining:=func()time.Duration{return time.Until(deadline)}
    query:=func()(raft.ReplicatedTxnDecision,error){
        if remaining()<=0{return raft.ReplicatedTxnDecision{},raft.ErrProposeTimeout}
        return c.QueryTxnDecision(in.Primary.Shard,in.Primary.Key,in.Owner,remaining())
    }
    receipt.Primary,err=query()
    if err!=nil{return receipt,errors.Join(ErrDecisionUnresolved,err)}
    if initiate && receipt.Primary.State=="prepared" {
        if err=verifyPreparedIdentity(receipt.Primary,in.Primary.Key,nil,&in.CommitTS);err!=nil{
            return receipt,errors.Join(ErrDecisionUnresolved,err)
        }
        start:=receipt.Primary.Prepare.StartTS
        // A descriptor is not proof of prepare. Before initiating the
        // primary decision, require each frozen secondary to be observed
        // prepared for this owner at a quorum-backed read. A partition or
        // absent/conflicting participant cannot authorize a primary commit.
        for _,k:=range in.Secondaries{
            if remaining()<=0{return receipt,errors.Join(ErrDecisionUnresolved,raft.ErrProposeTimeout)}
            state,err:=c.QueryTxnDecision(k.Shard,k.Key,in.Owner,remaining())
            if err!=nil{return receipt,errors.Join(ErrDecisionUnresolved,err)}
            if state.State!="prepared" {return receipt,fmt.Errorf("%w: secondary %d/%x is %s",ErrDecisionUnresolved,k.Shard,k.Key,state.State)}
            if err=verifyPreparedIdentity(state,in.Primary.Key,&start,&in.CommitTS);err!=nil{
                return receipt,errors.Join(ErrDecisionUnresolved,err)
            }
        }
        // The primary shard already offers an atomic multi-key apply. Use
        // it for all of the frozen participants hosted by that shard, not
        // only the primary: a rollback after preflight must reject the
        // whole local cohort before any of its values become visible.
        primaryKeys:=[][]byte{in.Primary.Key}
        for _,k:=range in.Secondaries{
            if k.Shard==in.Primary.Shard{primaryKeys=append(primaryKeys,k.Key)}
        }
        data:=protocol.EncodeCommitRequest(&protocol.CommitRequest{TxnID:in.Owner,CommitTS:in.CommitTS,Keys:primaryKeys})
        if remaining()<=0{return receipt,errors.Join(ErrDecisionUnresolved,raft.ErrProposeTimeout)}
        accepted,proposalErr:=c.ProposeTxnWait(in.Primary.Shard,core.OpTxnCommit,data,remaining())
        if proposalErr!=nil{return receipt,errors.Join(ErrDecisionUnresolved,proposalErr)}
        // Typed rejection may race a terminal rollback. Do not infer it;
        // obtain the actual authoritative primary decision either way.
        receipt.Primary,err=query()
        if err!=nil{return receipt,errors.Join(ErrDecisionUnresolved,err)}
        if !accepted.Accepted && receipt.Primary.State=="prepared"{
            return receipt,fmt.Errorf("%w: %s",ErrDecisionUnresolved,accepted.Reason)
        }
    }
    switch receipt.Primary.State {
    case "rolledback":
    case "committed":
        if !receipt.Primary.CommitTS.Equal(in.CommitTS){return receipt,errors.Join(ErrDecisionUnresolved,core.ErrTxnConflict)}
    default:
        return receipt,ErrDecisionUnresolved
    }
    var start *hlc.Timestamp
    if receipt.Primary.Prepare!=nil {
        if err=verifyPreparedIdentity(receipt.Primary,in.Primary.Key,nil,nil);err!=nil{
            return receipt,errors.Join(ErrDecisionUnresolved,err)
        }
        ts:=receipt.Primary.Prepare.StartTS
        start=&ts
    }
    receipt.Pending=nil
    var combined error
    for _,k:=range in.Secondaries{
        var op core.OpType
        var data []byte
        if receipt.Primary.State=="committed" {
            op=core.OpTxnCommit
            data=protocol.EncodeCommitRequest(&protocol.CommitRequest{TxnID:in.Owner,CommitTS:in.CommitTS,Keys:[][]byte{k.Key}})
        }else{
            op=core.OpTxnRollback
            data=protocol.EncodeRollbackRequest(&protocol.RollbackRequest{TxnID:in.Owner,Keys:[][]byte{k.Key}})
        }
        if remaining()<=0{
            receipt.Pending=append(receipt.Pending,k)
            combined=errors.Join(combined,raft.ErrProposeTimeout)
            continue
        }
        // A recovered terminal primary authorizes only matching prepared
        // locks, not every lock that happens to reuse the same owner.
        state,err:=c.QueryTxnDecision(k.Shard,k.Key,in.Owner,remaining())
        if err==nil && state.State=="prepared" {
            var commit *hlc.Timestamp
            if receipt.Primary.State=="committed" {
                commit=&in.CommitTS
                if start==nil {err=errors.New("legacy primary decision lacks prepare identity")}
            }
            if err==nil {err=verifyPreparedIdentity(state,in.Primary.Key,start,commit)}
        }
        if err==nil && state.Prepare!=nil && state.State!="prepared" {
            err=verifyPreparedIdentity(state,in.Primary.Key,start,nil)
        }
        if err!=nil||remaining()<=0 {
            receipt.Pending=append(receipt.Pending,k)
            if err==nil {err=raft.ErrProposeTimeout}
            combined=errors.Join(combined,fmt.Errorf("secondary %d/%x: %w",k.Shard,k.Key,err))
            continue
        }
        result,err:=c.ProposeTxnWait(k.Shard,op,data,remaining())
        if err!=nil||!result.Accepted{
            receipt.Pending=append(receipt.Pending,k)
            if err==nil{err=errors.New(result.Reason)}
            combined=errors.Join(combined,fmt.Errorf("secondary %d/%x: %w",k.Shard,k.Key,err))
        }else{
            receipt.Resolved=append(receipt.Resolved,k)
        }
    }
    if combined!=nil{return receipt,errors.Join(ErrSecondaryUnresolved,combined)}
    return receipt,nil
}
