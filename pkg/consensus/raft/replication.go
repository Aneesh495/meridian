package raft

import (
	"bytes"
	"fmt"
	"sort"

	"github.com/Aneesh495/meridian/pkg/core"
	"github.com/Aneesh495/meridian/pkg/protocol"
)

func (r *Node) broadcastAppendEntries() {
	if r.storageErr != nil || r.stopped || r.role != core.RoleLeader { return }
	for _, p := range r.cfg.Peers {
		r.sendAppendEntries(p)
	}
}

func (r *Node) sendAppendEntries(to core.NodeID) {
	prog, ok := r.progress[to]
	if !ok {
		return
	}

	prevIndex := prog.NextIndex - 1
	prevTerm, err := r.log.Term(prevIndex)
	if err != nil {
		r.sendInstallSnapshot(to)
		return
	}

	entries, _ := r.log.Slice(prog.NextIndex, r.cfg.MaxBatchSize)

	args := &protocol.AppendEntriesArgs{
		Term:         r.term,
		LeaderID:     r.cfg.NodeID,
		PrevLogIndex: prevIndex,
		PrevLogTerm:  prevTerm,
		LeaderCommit: r.log.commitIndex,
		Entries:      entries,
	}

	payload := protocol.EncodeAppendEntriesArgs(args)
	_ = r.transport.Send(r.cfg.NodeID, to, protocol.MsgAppendEntries, payload)
}

func (r *Node) handleAppendEntries(args *protocol.AppendEntriesArgs) *protocol.AppendEntriesReply {
	reply := &protocol.AppendEntriesReply{
		Term:       r.term,
		Success:    false,
		MatchIndex: 0,
	}

	if r.storageErr != nil { reply.RejectReason = "stable state unavailable"; return reply }
	if args.Term < r.term {
		reply.RejectReason = "stale term"
		return reply
	}

	r.resetElectionDeadline()
	if args.Term > r.term {
		r.term = args.Term
		r.votedFor = 0
		if !r.persistState() { reply.RejectReason = "stable state unavailable"; return reply }
	}
	// Stepping down in the same term cannot erase a previously cast vote.
	r.role = core.RoleFollower
	r.isPreVote = false
	r.leaderID = args.LeaderID
	reply.Term = r.term

	prevTerm, err := r.log.Term(args.PrevLogIndex)
	if err != nil {
		reply.RejectReason = "missing prevLogIndex"
		reply.MatchIndex = r.log.LastIndex()
		return reply
	}
	if prevTerm != args.PrevLogTerm {
		reply.RejectReason = "term mismatch at prevLogIndex"
		reply.MatchIndex = args.PrevLogIndex
		return reply
	}

	// Validate the complete proposed sequence before any truncation or append.
	// The index is a wire uint64; never allow the successor to wrap.
	lastNewIndex := args.PrevLogIndex
	lastNewTerm := args.PrevLogTerm
	for _, entry := range args.Entries {
		if lastNewIndex == ^core.Index(0) || entry.Index != lastNewIndex+1 ||
			entry.Term == 0 || entry.Term < lastNewTerm || entry.Term > args.Term {
			reply.RejectReason = "invalid entry sequence"
			return reply
		}
		lastNewIndex, lastNewTerm = entry.Index, entry.Term
		if entry.Index <= r.log.LastIndex() {
			existingTerm, err := r.log.Term(entry.Index)
			if err != nil {
				reply.RejectReason = "missing existing entry"
				return reply
			}
			if existingTerm != entry.Term {
				if entry.Index <= r.log.commitIndex {
					reply.RejectReason = "conflict with committed entry"
					return reply
				}
			} else {
				// Same index and term must identify the same command. Do not
				// acknowledge a contradictory payload as an accepted entry.
				existing, err := r.log.Slice(entry.Index, 1)
				if err != nil || len(existing) != 1 ||
					existing[0].Type != entry.Type || !bytes.Equal(existing[0].Data, entry.Data) {
					reply.RejectReason = "conflicting command at matching term"
					return reply
				}
			}
		}
	}

	changed := false
	for _, entry := range args.Entries {
		if entry.Index <= r.log.LastIndex() {
			existingTerm, _ := r.log.Term(entry.Index)
			if existingTerm != entry.Term {
				for index := range r.proposeWaiters {
					if index >= entry.Index { r.finishProposal(index, nil, ErrProposeSuperseded) }
				}
				r.log.Truncate(entry.Index)
				r.log.Append(entry)
				changed = true
			}
		} else {
			r.log.Append(entry)
			changed = true
		}
	}

	// Delayed or overlapping RPCs may cover only an older matched prefix.
	// The local committed frontier is monotone regardless of their arrival.
	target := args.LeaderCommit
	if target > lastNewIndex {
		target = lastNewIndex
	}
	if target > r.log.commitIndex {
		r.log.commitIndex = target
		changed = true
	}
	if changed && !r.persistState() { reply.RejectReason = "stable state unavailable"; return reply }
	r.applyEntries()
	if r.storageErr != nil { reply.RejectReason = "stable state unavailable"; return reply }

	reply.Success = true
	reply.MatchIndex = lastNewIndex
	return reply
}

func (r *Node) handleAppendEntriesReply(from core.NodeID, reply *protocol.AppendEntriesReply) {
	if reply.Term > r.term {
		r.term = reply.Term
		r.role = core.RoleFollower
		r.votedFor = 0
		r.leaderID = 0
		r.isPreVote = false
		r.persistState()
		return
	}

	if r.role != core.RoleLeader || reply.Term != r.term {
		return
	}

	prog, ok := r.progress[from]
	if !ok {
		return
	}

	if reply.Success {
		if reply.MatchIndex > r.log.LastIndex() {
			return
		}
		if reply.MatchIndex > prog.MatchIndex {
			prog.MatchIndex = reply.MatchIndex
			prog.NextIndex = reply.MatchIndex + 1
		}
		prog.LastContact = r.Now().UnixNano()
		r.checkCommitQuorum()
	} else {
		if prog.NextIndex > 1 {
			prog.NextIndex--
		}
		r.sendAppendEntries(from)
	}
}

func (r *Node) checkCommitQuorum() {
	if r.role != core.RoleLeader {
		return
	}
	matchIndexes := make([]uint64, 0, len(r.cfg.Peers)+1)
	matchIndexes = append(matchIndexes, uint64(r.log.LastIndex()))
	for _, peer := range r.cfg.Peers {
		var match core.Index
		if prog := r.progress[peer]; prog != nil {
			match = prog.MatchIndex
		}
		matchIndexes = append(matchIndexes, uint64(match))
	}

	sort.Slice(matchIndexes, func(i, j int) bool { return matchIndexes[i] < matchIndexes[j] })

	// For ascending indices, the quorum-th largest is at N - (floor(N/2)+1).
	quorum := len(matchIndexes)/2 + 1
	quorumIdx := len(matchIndexes) - quorum
	median := core.Index(matchIndexes[quorumIdx])

	if median > r.log.commitIndex {
		medianTerm, err := r.log.Term(median)
		if err == nil && medianTerm == r.term {
			r.log.commitIndex = median
			if !r.persistState() { return }
			r.applyEntries()
			if r.storageErr != nil { return }
			r.renewLeaderLease()
		}
	}
}

func (r *Node) applyEntries() {
	for r.log.appliedIndex < r.log.commitIndex {
		nextIdx := r.log.appliedIndex + 1
		entries, err := r.log.Slice(nextIdx, 1)
		if err != nil || len(entries) == 0 {
			break
		}

		entry := entries[0]
        var result any
		if r.fsm != nil && len(entry.Data) > 0 {
            value,err := r.fsm.Apply(entry)
			if err != nil {
				r.failStable(fmt.Errorf("apply committed index %d: %w", entry.Index, err))
				return
			}
            result=value
		}
		r.log.appliedIndex = nextIdx

		r.finishProposal(nextIdx, result, nil)
	}
}
