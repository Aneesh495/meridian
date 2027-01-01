package multiraft

import (
    "bytes"
    "errors"
    "fmt"
    "time"

    "github.com/Aneesh495/meridian/pkg/consensus/raft"
    "github.com/Aneesh495/meridian/pkg/core"
    "github.com/Aneesh495/meridian/pkg/protocol"
)

var (
    ErrTypedTransactionRouteRequired = errors.New("meridian/multiraft: transaction requires typed cohort routing")
    ErrTxnCohortRoute = errors.New("meridian/multiraft: transaction key does not belong uniquely to requested shard")
)

func isTransactionOperation(op core.OpType) bool {
    return op == core.OpTxnPrepare || op == core.OpTxnCommit || op == core.OpTxnRollback || op == core.OpTxnDecision
}

// transactionKeys checks canonical encoding before reading the routing cohort.
// A prepare's primary-lock pointer may legitimately identify another shard;
// only the mutation keys are being written by this participant.
func transactionKeys(op core.OpType, data []byte) ([][]byte, error) {
    switch op {
    case core.OpTxnPrepare:
        req, err := protocol.DecodePrewriteRequest(data)
        if err != nil { return nil, err }
        if !bytes.Equal(protocol.EncodePrewriteRequest(req), data) {
            return nil, errors.New("noncanonical transaction prepare")
        }
        keys := make([][]byte, len(req.Mutations))
        for i, m := range req.Mutations { keys[i] = m.Key }
        return keys, nil
    case core.OpTxnCommit:
        req, err := protocol.DecodeCommitRequest(data)
        if err != nil { return nil, err }
        if !bytes.Equal(protocol.EncodeCommitRequest(req), data) {
            return nil, errors.New("noncanonical transaction commit")
        }
        return req.Keys, nil
    case core.OpTxnRollback:
        req, err := protocol.DecodeRollbackRequest(data)
        if err != nil { return nil, err }
        if !bytes.Equal(protocol.EncodeRollbackRequest(req), data) {
            return nil, errors.New("noncanonical transaction rollback")
        }
        return req.Keys, nil
    default:
        return nil, ErrTypedTransactionRouteRequired
    }
}

// validateTxnCohort observes one routing table revision. Ambiguous ranges or
// missing keys fail closed rather than taking the first matching partition.
func (r *Router) validateTxnCohort(shard core.ShardID, keys [][]byte) error {
    r.mu.RLock()
    defer r.mu.RUnlock()
    if len(keys) == 0 { return ErrTxnCohortRoute }
    for _, key := range keys {
        if len(key) == 0 { return ErrTxnCohortRoute }
        matches := 0
        var owner core.ShardID
        for _, p := range r.partitions {
            if p != nil && p.Contains(key) { matches++; owner=p.ShardID }
        }
        if matches != 1 || owner != shard {
            return fmt.Errorf("%w: key %x (shard %d, matches %d)", ErrTxnCohortRoute, key, shard, matches)
        }
    }
    return nil
}

// ProposeTxnWait submits one canonical participant command to a locally hosted
// shard. The returned Accepted field is the exact FSM decision, not merely a
// log append or an application barrier. Errors do not establish rejection:
// a timeout can still be followed by a commit. This is local static routing,
// not a remote forwarding, migration-fencing or cross-shard commit protocol.
func (c *Coordinator) ProposeTxnWait(shard core.ShardID, op core.OpType, data []byte, timeout time.Duration) (raft.ReplicatedTxnResult, error) {
    // Freeze the exact encoded payload consumed for both routing and proposal.
    owned := bytes.Clone(data)
    keys, err := transactionKeys(op, owned)
    if err != nil { return raft.ReplicatedTxnResult{}, err }
    if c.router == nil { return raft.ReplicatedTxnResult{}, core.ErrPartitionUnreachable }
    if err = c.router.validateTxnCohort(shard, keys); err != nil { return raft.ReplicatedTxnResult{}, err }
    group, ok := c.GetGroup(shard)
    if !ok || group == nil { return raft.ReplicatedTxnResult{}, core.ErrPartitionUnreachable }
    return group.ProposeTxnWait(op, owned, timeout)
}

// QueryTxnDecision is a quorum-backed read of the exact local group's
// deterministic decision. Absence/prepared are observations at the applied
// log position, not durable abort decisions or cross-group atomicity.
func (c *Coordinator) QueryTxnDecision(shard core.ShardID,key []byte,owner core.TxnID,timeout time.Duration)(raft.ReplicatedTxnDecision,error){
    owned:=bytes.Clone(key)
    if c.router==nil{return raft.ReplicatedTxnDecision{},core.ErrPartitionUnreachable}
    if err:=c.router.validateTxnCohort(shard,[][]byte{owned});err!=nil{return raft.ReplicatedTxnDecision{},err}
    group,ok:=c.GetGroup(shard)
    if !ok||group==nil{return raft.ReplicatedTxnDecision{},core.ErrPartitionUnreachable}
    return group.QueryTxnDecision(owned,owner,timeout)
}
