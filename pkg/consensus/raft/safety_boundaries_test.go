package raft

import (
	"testing"
	"time"

	"github.com/Aneesh495/meridian/pkg/core"
	"github.com/Aneesh495/meridian/pkg/protocol"
)

func TestEvenClusterRequiresStrictMajority(t *testing.T) {
	node := NewNode(DefaultConfig(1, []core.NodeID{2, 3, 4}), nil, NewMemoryTransport())
	node.role = core.RoleLeader
	node.term = 1
	node.log.Append(protocol.RaftLogEntry{Term: 1, Index: 1, Type: core.OpPut})
	node.progress[2] = &Progress{MatchIndex: 1, NextIndex: 2}
	node.progress[3] = &Progress{MatchIndex: 0, NextIndex: 1}
	node.progress[4] = &Progress{MatchIndex: 0, NextIndex: 1}

	node.checkCommitQuorum()
	if node.log.commitIndex != 0 {
		t.Fatalf("two of four replicas cannot commit: %d", node.log.commitIndex)
	}
	node.progress[3].MatchIndex = 1
	node.checkCommitQuorum()
	if node.log.commitIndex != 1 || node.log.appliedIndex != 1 {
		t.Fatalf("three of four replicas must commit and apply: %d/%d", node.log.commitIndex, node.log.appliedIndex)
	}
}

func TestSingleMemberCommitsOwnEntries(t *testing.T) {
	node := NewNode(DefaultConfig(1, nil), nil, NewMemoryTransport())
	node.startElection()
	index, err := node.Propose(core.OpPut, nil)
	if err != nil {
		t.Fatal(err)
	}
	if node.log.commitIndex != index || node.log.appliedIndex != index {
		t.Fatalf("one-member quorum did not commit: %d/%d, index %d", node.log.commitIndex, node.log.appliedIndex, index)
	}
}

func TestSameTermAppendPreservesVoteAndUpdatesReplyTerm(t *testing.T) {
	node := NewNode(DefaultConfig(1, []core.NodeID{2, 3}), nil, NewMemoryTransport())
	node.term = 5
	node.role = core.RoleCandidate
	node.votedFor = 1
	reply := node.handleAppendEntries(&protocol.AppendEntriesArgs{Term: 5, LeaderID: 2})
	if !reply.Success || node.role != core.RoleFollower || node.votedFor != 1 {
		t.Fatalf("same-term heartbeat changed prior vote: %+v vote=%d role=%v", reply, node.votedFor, node.role)
	}
	vote := node.handleRequestVote(&protocol.RequestVoteArgs{Term: 5, CandidateID: 3})
	if vote.VoteGranted {
		t.Fatal("second vote in same term granted")
	}
	reply = node.handleAppendEntries(&protocol.AppendEntriesArgs{Term: 6, LeaderID: 2})
	if !reply.Success || reply.Term != 6 || node.votedFor != 0 {
		t.Fatalf("higher-term response or vote incorrect: %+v vote=%d", reply, node.votedFor)
	}
}

func TestPreVoteRespectsRecentLeaderAndKeepsFollowerRole(t *testing.T) {
	now := time.Unix(100, 0)
	node := NewNode(DefaultConfig(1, []core.NodeID{2, 3}), nil, NewMemoryTransport())
	node.SetTimeSource(func() time.Time { return now })
	node.term = 5
	node.leaderID = 2
	args := &protocol.RequestVoteArgs{Term: 6, CandidateID: 3, IsPreVote: true}
	if node.handleRequestVote(args).VoteGranted {
		t.Fatal("pre-vote granted while recognized leader was fresh")
	}
	now = node.electionDeadline.Add(time.Nanosecond)
	if !node.handleRequestVote(args).VoteGranted || node.term != 5 {
		t.Fatal("expired leader should allow pre-vote without advancing term")
	}
	node.startPreVote()
	if node.role != core.RoleFollower || node.term != 5 || !node.isPreVote {
		t.Fatalf("pre-vote prematurely entered election: role=%v term=%d", node.role, node.term)
	}
	node.handleRequestVoteReply(2, &protocol.RequestVoteReply{Term: 5, VoteGranted: true})
	if node.role != core.RoleCandidate || node.term != 6 || node.isPreVote {
		t.Fatal("pre-vote quorum did not enter the actual election")
	}
}
