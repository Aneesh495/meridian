package raft

import (
    "bytes"
    "encoding/json"
    "fmt"
    "sort"
    "time"
    "unicode/utf8"

    "github.com/Aneesh495/meridian/pkg/core"
    "github.com/Aneesh495/meridian/pkg/hlc"
    "github.com/Aneesh495/meridian/pkg/protocol"
)

// A successful Raft apply is not necessarily an accepted transaction.
// Semantic conflicts are deterministic results, not errors that halt replay.
type ReplicatedTxnResult struct { Accepted bool; Reason string }

// ProposeTxnWait is the typed admission result for a transaction within one
// Raft group. A deterministic rejection is returned without a consensus error.
func (r *Node) ProposeTxnWait(op core.OpType,data []byte,timeout time.Duration)(ReplicatedTxnResult,error){
    if op!=core.OpTxnPrepare&&op!=core.OpTxnCommit&&op!=core.OpTxnRollback{
        return ReplicatedTxnResult{},fmt.Errorf("not a replicated transaction operation: %v",op)
    }
    value,err:=r.ProposeWaitResult(op,data,timeout)
    if err!=nil{return ReplicatedTxnResult{},err}
    result,ok:=value.(ReplicatedTxnResult)
    if !ok{return ReplicatedTxnResult{},fmt.Errorf("transaction apply returned no typed decision: %T",value)}
    return result,nil
}

// ReplicatedPrepareIdentity is the immutable lock identity observed through
// the same committed Raft read as the decision.
type ReplicatedPrepareIdentity struct {
    Primary []byte `json:"primary"`
    StartTS hlc.Timestamp `json:"start_ts"`
    MinimumTS hlc.Timestamp `json:"minimum_ts"`
}

type ReplicatedTxnDecision struct {
    State string `json:"state"`
    CommitTS hlc.Timestamp `json:"commit_ts"`
    Prepare *ReplicatedPrepareIdentity `json:"prepare,omitempty"`
}

type replicatedIntent struct {
    Owner core.TxnID `json:"owner"`
    Primary []byte `json:"primary"`
    Op core.OpType `json:"op"`
    Value []byte `json:"value"`
    StartTS hlc.Timestamp `json:"start_ts"`
    MinimumTS hlc.Timestamp `json:"minimum_ts"`
    TTL uint64 `json:"ttl"`
}

type replicatedDecisionKey struct { Key string; Owner core.TxnID }

func validOwner(owner core.TxnID) bool { return owner!="" && utf8.ValidString(string(owner)) }
func validReplicatedIntent(i replicatedIntent) bool {
    return validOwner(i.Owner) && len(i.Primary)>0 && (i.Op==core.OpPut||i.Op==core.OpDelete) &&
        !i.StartTS.IsZero() && !i.MinimumTS.Less(i.StartTS)
}
func sameReplicatedIntent(a,b replicatedIntent) bool {
    return a.Owner==b.Owner && a.Op==b.Op && bytes.Equal(a.Primary,b.Primary) &&
        bytes.Equal(a.Value,b.Value) && a.StartTS.Equal(b.StartTS) &&
        a.MinimumTS.Equal(b.MinimumTS) && a.TTL==b.TTL
}
func (i replicatedIntent) prepareIdentity() *ReplicatedPrepareIdentity {
    return &ReplicatedPrepareIdentity{Primary:bytes.Clone(i.Primary),StartTS:i.StartTS,MinimumTS:i.MinimumTS}
}
func cloneDecision(d ReplicatedTxnDecision) ReplicatedTxnDecision {
    if d.Prepare!=nil {
        p:=*d.Prepare
        p.Primary=bytes.Clone(p.Primary)
        d.Prepare=&p
    }
    return d
}
func acceptedTxn() (any,error) { return ReplicatedTxnResult{Accepted:true},nil }
func rejectedTxn(reason string) (any,error) { return ReplicatedTxnResult{Reason:reason},nil }

// QueryTxnDecision is local state inspection, not a linearizable network read.
// A caller must first establish a committed/applied Raft barrier.
func (fsm *KeyValueFSM) QueryTxnDecision(key []byte, owner core.TxnID) ReplicatedTxnDecision {
    fsm.mu.RLock();defer fsm.mu.RUnlock()
    return fsm.queryTxnDecisionLocked(key,owner)
}

func (fsm *KeyValueFSM) queryTxnDecisionLocked(key []byte,owner core.TxnID) ReplicatedTxnDecision {
    if decision,ok:=fsm.decisions[replicatedDecisionKey{string(key),owner}];ok {return cloneDecision(decision)}
    if intent,ok:=fsm.intents[string(key)];ok && intent.Owner==owner {return ReplicatedTxnDecision{State:"prepared",Prepare:intent.prepareIdentity()}}
    return ReplicatedTxnDecision{State:"absent"}
}

// The existing wire request encodings are reused within one Raft group.
// There is no wall-clock expiration or cross-group routing in this FSM.
func (fsm *KeyValueFSM) applyTransaction(entry protocol.RaftLogEntry) (any,error) {
    switch entry.Type {
    case core.OpTxnPrepare:
        req,err:=protocol.DecodePrewriteRequest(entry.Data)
        if err!=nil{return nil,err}
        if !bytes.Equal(protocol.EncodePrewriteRequest(req),entry.Data) {return nil,fmt.Errorf("noncanonical transaction prepare")}
        if !validOwner(req.TxnID)||len(req.Mutations)==0 {return rejectedTxn("invalid prepare")}
        intents:=make(map[string]replicatedIntent,len(req.Mutations))
        for _,mut:=range req.Mutations {
            key:=string(mut.Key)
            i:=replicatedIntent{Owner:req.TxnID,Primary:req.PrimaryLock,Op:mut.Op,Value:mut.Value,
                StartTS:req.StartTS,MinimumTS:req.MinCommitTS,TTL:req.LockTTL}
            if len(mut.Key)==0||!validReplicatedIntent(i) {return rejectedTxn("invalid prepare intent")}
            if _,duplicate:=intents[key];duplicate {return rejectedTxn("duplicate prepare key")}
            if _,terminal:=fsm.decisions[replicatedDecisionKey{key,req.TxnID}];terminal{return rejectedTxn("transaction already resolved")}
            if existing,locked:=fsm.intents[key];locked&&!sameReplicatedIntent(existing,i) {return rejectedTxn("key already prepared")}
            intents[key]=i
        }
        // Preflight every mutation before changing any key in the group.
        for key,i:=range intents {fsm.intents[key]=i}
        return acceptedTxn()

    case core.OpTxnCommit:
        req,err:=protocol.DecodeCommitRequest(entry.Data)
        if err!=nil{return nil,err}
        if !bytes.Equal(protocol.EncodeCommitRequest(req),entry.Data){return nil,fmt.Errorf("noncanonical transaction commit")}
        if !validOwner(req.TxnID)||req.CommitTS.IsZero()||len(req.Keys)==0{return rejectedTxn("invalid commit")}
        seen:=make(map[string]bool,len(req.Keys))
        var cohort *ReplicatedPrepareIdentity
        missingIdentity:=false
        unresolved:=false
        compatible:=func(p *ReplicatedPrepareIdentity) bool {
            if p==nil {missingIdentity=true;return true}
            if cohort==nil {cohort=p;return true}
            return bytes.Equal(cohort.Primary,p.Primary)&&cohort.StartTS.Equal(p.StartTS)
        }
        for _,raw:=range req.Keys {
            key:=string(raw)
            if len(raw)==0||seen[key] {return rejectedTxn("invalid or duplicate commit key")}
            seen[key]=true
            if d,ok:=fsm.decisions[replicatedDecisionKey{key,req.TxnID}];ok{
                if d.State!="committed"||!d.CommitTS.Equal(req.CommitTS){return rejectedTxn("conflicting terminal decision")}
                if !compatible(d.Prepare){return rejectedTxn("mixed prepare cohort")}
                continue
            }
            intent,ok:=fsm.intents[key]
            if !ok||intent.Owner!=req.TxnID||req.CommitTS.Less(intent.MinimumTS){return rejectedTxn("missing matching prepare or invalid timestamp")}
            unresolved=true
            if !compatible(intent.prepareIdentity()){return rejectedTxn("mixed prepare cohort")}
        }
        // Legacy terminal rows can confirm their own exact retry, but
        // cannot authorize publication of another unresolved prepare.
        if missingIdentity&&unresolved{return rejectedTxn("missing terminal prepare identity")}
        for key:=range seen {
            identity:=replicatedDecisionKey{key,req.TxnID}
            if _,resolved:=fsm.decisions[identity];resolved {continue}
            i:=fsm.intents[key]
            if i.Op==core.OpPut {fsm.data[key]=append([]byte(nil),i.Value...)} else {delete(fsm.data,key)}
            delete(fsm.intents,key)
            fsm.decisions[identity]=ReplicatedTxnDecision{State:"committed",CommitTS:req.CommitTS,Prepare:i.prepareIdentity()}
        }
        return acceptedTxn()

    case core.OpTxnRollback:
        req,err:=protocol.DecodeRollbackRequest(entry.Data)
        if err!=nil{return nil,err}
        if !bytes.Equal(protocol.EncodeRollbackRequest(req),entry.Data){return nil,fmt.Errorf("noncanonical transaction rollback")}
        if !validOwner(req.TxnID)||len(req.Keys)==0{return rejectedTxn("invalid rollback")}
        seen:=make(map[string]bool,len(req.Keys))
        for _,raw:=range req.Keys {
            key:=string(raw)
            if len(raw)==0||seen[key]{return rejectedTxn("invalid or duplicate rollback key")}
            seen[key]=true
            if d,ok:=fsm.decisions[replicatedDecisionKey{key,req.TxnID}];ok && d.State=="committed" {return rejectedTxn("already committed")}
        }
        for key:=range seen {
            identity:=replicatedDecisionKey{key,req.TxnID}
            if _,resolved:=fsm.decisions[identity];resolved {continue}
            var prepared *ReplicatedPrepareIdentity
            if i,ok:=fsm.intents[key];ok&&i.Owner==req.TxnID {
                prepared=i.prepareIdentity()
                delete(fsm.intents,key)
            }
            // An admitted rollback is terminal for this owner/key even
            // before prepare arrives. Preserve other owners' locks while
            // fencing delayed prepares and commit attempts of this owner.
            fsm.decisions[identity]=ReplicatedTxnDecision{State:"rolledback",Prepare:prepared}
        }
        return acceptedTxn()
    }
    return nil,fmt.Errorf("unknown replicated transaction operation")
}

// JSON string map keys lose arbitrary non-UTF8 bytes. Use sorted byte keys
// in the versioned image; ordinary legacy KV snapshots remain readable.
type snapshotValue struct { Key []byte `json:"key"`; Value []byte `json:"value"` }
type snapshotIntent struct { Key []byte `json:"key"`; Intent replicatedIntent `json:"intent"` }
type snapshotDecision struct { Key []byte `json:"key"`; Owner core.TxnID `json:"owner"`; Decision ReplicatedTxnDecision `json:"decision"` }
type txnFSMSnapshot struct {
    Kind string `json:"kind"`
    Version int `json:"version"`
    Values []snapshotValue `json:"values"`
    Intents []snapshotIntent `json:"intents"`
    Decisions []snapshotDecision `json:"decisions"`
}
func (fsm *KeyValueFSM) snapshotTransactions() ([]byte,error) {
    out:=txnFSMSnapshot{Kind:"meridian-txn-fsm",Version:1}
    for k,v:=range fsm.data {out.Values=append(out.Values,snapshotValue{[]byte(k),v})}
    for k,v:=range fsm.intents {out.Intents=append(out.Intents,snapshotIntent{[]byte(k),v})}
    for k,v:=range fsm.decisions {out.Decisions=append(out.Decisions,snapshotDecision{[]byte(k.Key),k.Owner,v})}
    sort.Slice(out.Values,func(i,j int)bool{return bytes.Compare(out.Values[i].Key,out.Values[j].Key)<0})
    sort.Slice(out.Intents,func(i,j int)bool{return bytes.Compare(out.Intents[i].Key,out.Intents[j].Key)<0})
    sort.Slice(out.Decisions,func(i,j int)bool {
        a,b:=out.Decisions[i],out.Decisions[j]
        if cmp:=bytes.Compare(a.Key,b.Key);cmp!=0{return cmp<0}
        return a.Owner<b.Owner
    })
    return json.Marshal(out)
}
func (fsm *KeyValueFSM) restoreTransactions(payload []byte) error {
    var raw map[string]json.RawMessage
    if err:=json.Unmarshal(payload,&raw);err!=nil{return err}
    var kind string
    _=json.Unmarshal(raw["kind"],&kind)
    values:=make(map[string][]byte)
    intents:=make(map[string]replicatedIntent)
    decisions:=make(map[replicatedDecisionKey]ReplicatedTxnDecision)
    if kind!="meridian-txn-fsm" {
        if err:=json.Unmarshal(payload,&values);err!=nil{return err}
        if values==nil {return fmt.Errorf("nil KV snapshot")}
    } else {
        var in txnFSMSnapshot
        dec:=json.NewDecoder(bytes.NewReader(payload));dec.DisallowUnknownFields()
        if err:=dec.Decode(&in);err!=nil{return err}
        if in.Version!=1{return fmt.Errorf("unsupported transaction snapshot version")}
        for _,v:=range in.Values {
            k:=string(v.Key);if _,duplicate:=values[k];duplicate{return fmt.Errorf("duplicate snapshot key")}
            values[k]=v.Value
        }
        for _,d:=range in.Decisions {
            k:=replicatedDecisionKey{string(d.Key),d.Owner}
            if _,duplicate:=decisions[k];duplicate||len(d.Key)==0||!validOwner(d.Owner){return fmt.Errorf("invalid snapshot decision")}
            if d.Decision.State=="committed" {
                if d.Decision.CommitTS.IsZero(){return fmt.Errorf("missing decision timestamp")}
            } else if d.Decision.State!="rolledback"||!d.Decision.CommitTS.IsZero(){return fmt.Errorf("invalid terminal state")}
            if p:=d.Decision.Prepare;p!=nil{
                if len(p.Primary)==0||p.StartTS.IsZero()||p.MinimumTS.Less(p.StartTS)||
                    (d.Decision.State=="committed"&&d.Decision.CommitTS.Less(p.MinimumTS)){
                    return fmt.Errorf("invalid snapshot decision prepare identity")
                }
            }
            decisions[k]=d.Decision
        }
        for _,i:=range in.Intents {
            k:=string(i.Key)
            if _,duplicate:=intents[k];duplicate||len(i.Key)==0||!validReplicatedIntent(i.Intent){return fmt.Errorf("invalid snapshot intent")}
            if _,terminal:=decisions[replicatedDecisionKey{k,i.Intent.Owner}];terminal{return fmt.Errorf("terminal intent in snapshot")}
            intents[k]=i.Intent
        }
    }
    fsm.data,fsm.intents,fsm.decisions=values,intents,decisions
    return nil
}

// A decision query is a read-only log operation. The exact application
// result (not an arbitrary later local snapshot) belongs to this proposal.
type txnDecisionQuery struct {
    Key []byte `json:"key"`
    Owner core.TxnID `json:"owner"`
}

func (r *Node) QueryTxnDecision(key []byte, owner core.TxnID, timeout time.Duration)(ReplicatedTxnDecision,error){
    if len(key)==0||!validOwner(owner){return ReplicatedTxnDecision{},fmt.Errorf("invalid transaction decision query")}
    data,err:=json.Marshal(txnDecisionQuery{bytes.Clone(key),owner})
    if err!=nil{return ReplicatedTxnDecision{},err}
    value,err:=r.ProposeWaitResult(core.OpTxnDecision,data,timeout)
    if err!=nil{return ReplicatedTxnDecision{},err}
    decision,ok:=value.(ReplicatedTxnDecision)
    if !ok{return ReplicatedTxnDecision{},fmt.Errorf("transaction query returned no typed decision: %T",value)}
    return decision,nil
}

func (fsm *KeyValueFSM) applyTxnDecisionQuery(entry protocol.RaftLogEntry)(any,error){
    var query txnDecisionQuery
    if err:=json.Unmarshal(entry.Data,&query);err!=nil{return nil,err}
    canonical,err:=json.Marshal(query)
    if err!=nil||!bytes.Equal(canonical,entry.Data)||len(query.Key)==0||!validOwner(query.Owner){
        return nil,fmt.Errorf("invalid canonical transaction decision query")
    }
    return fsm.queryTxnDecisionLocked(query.Key,query.Owner),nil
}
