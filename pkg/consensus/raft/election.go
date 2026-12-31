package raft

import (
	"errors"
	"math/rand"
	"time"

	"github.com/Aneesh495/meridian/pkg/core"
	"github.com/Aneesh495/meridian/pkg/protocol"
)

// startPreVote sends pre-vote inquiries to verify if this node can win an election without bumping term.
func (r *Node) startPreVote() {
	if r.storageErr != nil || r.stopped { return }
	if r.term == ^core.Term(0) { r.failStable(errors.New("term exhausted")); return }
	r.isPreVote = true
	// A pre-vote probes viability without entering a new election term.
	r.votes = make(map[core.NodeID]bool)
	r.votes[r.cfg.NodeID] = true
	r.resetElectionDeadline()

	lastLogIndex := r.log.LastIndex()
	lastLogTerm := r.log.LastTerm()

	args := &protocol.RequestVoteArgs{
		Term:         r.term + 1,
		CandidateID:  r.cfg.NodeID,
		LastLogIndex: lastLogIndex,
		LastLogTerm:  lastLogTerm,
		IsPreVote:    true,
	}

	payload := protocol.EncodeRequestVoteArgs(args)
	_ = r.transport.Broadcast(r.cfg.NodeID, r.cfg.Peers, protocol.MsgRequestVote, payload)

	r.checkElectionQuorum()
}

// startElection increments the term, transitions to Candidate, votes for self, and requests votes.
func (r *Node) startElection() {
	if r.storageErr != nil || r.stopped { return }
	if r.term == ^core.Term(0) { r.failStable(errors.New("term exhausted")); return }
	r.isPreVote = false
	r.term++
	r.role = core.RoleCandidate
	r.votedFor = r.cfg.NodeID
	r.leaderID = 0
	r.votes = make(map[core.NodeID]bool)
	r.votes[r.cfg.NodeID] = true
	r.resetElectionDeadline()
	if !r.persistState() { return }

	lastLogIndex := r.log.LastIndex()
	lastLogTerm := r.log.LastTerm()

	args := &protocol.RequestVoteArgs{
		Term:         r.term,
		CandidateID:  r.cfg.NodeID,
		LastLogIndex: lastLogIndex,
		LastLogTerm:  lastLogTerm,
		IsPreVote:    false,
	}

	payload := protocol.EncodeRequestVoteArgs(args)
	_ = r.transport.Broadcast(r.cfg.NodeID, r.cfg.Peers, protocol.MsgRequestVote, payload)

	r.checkElectionQuorum()
}

// handleRequestVote evaluates incoming vote requests according to Raft election safety rules.
func (r *Node) handleRequestVote(args *protocol.RequestVoteArgs) *protocol.RequestVoteReply {
	prevTerm, prevVote := r.term, r.votedFor
	if args.Term > r.term && !args.IsPreVote {
		r.term = args.Term
		r.role = core.RoleFollower
		r.isPreVote = false
		r.votedFor = 0
		r.leaderID = 0
	}

	reply := &protocol.RequestVoteReply{
		Term:        r.term,
		VoteGranted: false,
		LeaderID:    r.leaderID,
	}

	defer func() {
		if (r.term != prevTerm || r.votedFor != prevVote) && !r.persistState() {
			reply.VoteGranted = false
		}
	}()
	if r.storageErr != nil || args.Term < r.term { return reply }
	if r.stablePath != "" {
		known := args.CandidateID == r.cfg.NodeID
		for _, peer := range r.cfg.Peers { if peer == args.CandidateID { known = true } }
		if !known { return reply }
	}

	canVote := false
	if args.IsPreVote {
		// A fresh leader prevents a disconnected peer from needlessly raising the term.
		if args.Term <= r.term || r.role == core.RoleLeader ||
			(r.leaderID != 0 && r.Now().Before(r.electionDeadline)) {
			return reply
		}
		canVote = true
	} else {
		canVote = (r.votedFor == 0 || r.votedFor == args.CandidateID)
	}

	if canVote {
		lastIdx := r.log.LastIndex()
		lastTerm := r.log.LastTerm()

		logOk := false
		if args.LastLogTerm > lastTerm {
			logOk = true
		} else if args.LastLogTerm == lastTerm && args.LastLogIndex >= lastIdx {
			logOk = true
		}

		if logOk {
			reply.VoteGranted = true
			if !args.IsPreVote {
				r.votedFor = args.CandidateID
				r.resetElectionDeadline()
			}
		}
	}

	return reply
}

// handleRequestVoteReply records a vote and transitions to leader if majority is attained.
func (r *Node) handleRequestVoteReply(from core.NodeID, reply *protocol.RequestVoteReply) {
	if reply.Term > r.term {
		r.term = reply.Term
		r.role = core.RoleFollower
		r.isPreVote = false
		r.votedFor = 0
		r.leaderID = 0
		r.persistState()
		return
	}

	if reply.Term != r.term || (r.role != core.RoleCandidate && !r.isPreVote) || r.role == core.RoleLeader {
		return
	}
	knownPeer := false
	for _, peer := range r.cfg.Peers {
		if peer == from {
			knownPeer = true
			break
		}
	}
	if !knownPeer {
		return
	}

	if reply.VoteGranted {
		r.votes[from] = true
		r.checkElectionQuorum()
	}
}

func (r *Node) checkElectionQuorum() {
	quorum := (len(r.cfg.Peers)+1)/2 + 1
	granted := 0
	for _, v := range r.votes {
		if v {
			granted++
		}
	}

	if granted >= quorum {
		if r.isPreVote {
			r.isPreVote = false
			r.startElection()
		} else {
			r.becomeLeader()
		}
	}
}

func (r *Node) becomeLeader() {
	r.role = core.RoleLeader
	r.leaderID = r.cfg.NodeID
	r.renewLeaderLease()

	lastIdx := r.log.LastIndex()
	if lastIdx == ^core.Index(0) { r.failStable(errors.New("log index exhausted")); return }
	for _, p := range r.cfg.Peers {
		r.progress[p] = &Progress{
			MatchIndex: 0,
			NextIndex:  lastIdx + 1,
		}
	}

	noop := protocol.RaftLogEntry{
		Term:  r.term,
		Index: lastIdx + 1,
		Type:  core.OpBatch,
		Data:  nil,
	}
	r.log.Append(noop)
	if !r.persistState() { return }
	// A one-member cluster has already reached a strict majority.
	r.checkCommitQuorum()
	r.broadcastAppendEntries()
}

func (r *Node) resetElectionDeadline() {
	const limit = 150 * time.Millisecond
	var jitter time.Duration
	if r.cfg.ElectionJitter != nil {
		jitter = r.cfg.ElectionJitter(limit)
	} else {
		jitter = time.Duration(rand.Int63n(int64(limit)))
	}
	r.electionDeadline = r.Now().Add(r.cfg.ElectionTimeout + jitter)
}
