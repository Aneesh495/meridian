package bench_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/Aneesh495/meridian/pkg/consensus/multiraft"
	"github.com/Aneesh495/meridian/pkg/consensus/raft"
	"github.com/Aneesh495/meridian/pkg/core"
	"github.com/Aneesh495/meridian/pkg/protocol"
)

func BenchmarkRaft_LogAppend(b *testing.B) {
	log := raft.NewLog()
	payload := []byte("raft-log-entry-state-payload")

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		entry := protocol.RaftLogEntry{
			Term:  1,
			Index: core.Index(i + 1),
			Type:  core.OpPut,
			Data:  payload,
		}
		log.Append(entry)
	}
}

// setupMemoryCluster intentionally exercises the in-process transport. It
// neither measures network round trips nor persists a durable image.
func setupMemoryCluster(t testing.TB) (*raft.Node, map[core.NodeID]*raft.KeyValueFSM) {
	t.Helper()
	mesh := raft.NewMemoryTransport()
	peers := []core.NodeID{1, 2, 3}
	nodes := make(map[core.NodeID]*raft.Node)
	fsms := make(map[core.NodeID]*raft.KeyValueFSM)
	for _, id := range peers {
		var nodePeers []core.NodeID
		for _, p := range peers {
			if p != id { nodePeers = append(nodePeers, p) }
		}
		cfg := raft.DefaultConfig(id, nodePeers)
		cfg.ElectionTimeout = 500 * time.Millisecond
		cfg.HeartbeatInterval = 20 * time.Millisecond
		jitter := time.Duration(id-1) * 50 * time.Millisecond
		cfg.ElectionJitter = func(time.Duration) time.Duration { return jitter }
		fsm := raft.NewKeyValueFSM()
		node := raft.NewNode(cfg, fsm, mesh)
		nodes[id], fsms[id] = node, fsm
		mesh.Register(id, func(from core.NodeID, msgType protocol.MsgType, payload []byte) {
			_ = node.Step(from, msgType, payload)
		})
		t.Cleanup(node.Stop)
	}
	for _, node := range nodes { node.Start() }

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		for _, node := range nodes {
			if node.Role() == core.RoleLeader { return node, fsms }
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("no Raft leader elected")
	return nil, nil
}

func commitMemoryCommand(t testing.TB, leader *raft.Node, i int) []byte {
	t.Helper()
	value := strconv.AppendInt(nil, int64(i), 10)
	payload, err := json.Marshal(struct {
		Key string `json:"k"`
		Value []byte `json:"v"`
	}{Key: "benchmark-key", Value: value})
	if err != nil { t.Fatal(err) }
	if err := leader.ProposeWait(core.OpPut, payload, 3*time.Second); err != nil {
		t.Fatalf("command %d did not commit and apply: %v", i, err)
	}
	return value
}

func verifyMemoryReadback(t testing.TB, fsms map[core.NodeID]*raft.KeyValueFSM, want []byte) {
	t.Helper()
	deadline := time.Now().Add(3*time.Second)
	for {
		all := true
		for _, fsm := range fsms {
			got, ok := fsm.Get("benchmark-key")
			if !ok || !bytes.Equal(got, want) { all = false; break }
		}
		if all { return }
		if time.Now().After(deadline) {
			for id, fsm := range fsms {
				got, ok := fsm.Get("benchmark-key")
				if !ok || !bytes.Equal(got, want) { t.Errorf("replica %d readback=%q, want %q", id, got, want) }
			}
			return
		}
		time.Sleep(5*time.Millisecond)
	}
}

// BenchmarkRaft_Propose_Throughput measures sequential committed and applied
// commands, including JSON encoding and in-memory message dispatch. Cluster
// setup and final follower readback are outside the timed interval.
func BenchmarkRaft_Propose_Throughput(b *testing.B) {
	leader, fsms := setupMemoryCluster(b)
	b.ReportAllocs()
	var want []byte
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		want = commitMemoryCommand(b, leader, i)
	}
	b.StopTimer()
	verifyMemoryReadback(b, fsms, want)
}

func TestRaftCommitBenchmarkWorkload(t *testing.T) {
	leader, fsms := setupMemoryCluster(t)
	for i := 0; i < 16; i++ {
		want := commitMemoryCommand(t, leader, i)
		verifyMemoryReadback(t, fsms, want)
	}
}

func BenchmarkMultiRaft_Routing(b *testing.B) {
	router := multiraft.NewRouter()
	const numShards = 100

	var partitions []*multiraft.RangePartition
	for i := 0; i < numShards; i++ {
		start := []byte(fmt.Sprintf("key:%04d", i*100))
		end := []byte(fmt.Sprintf("key:%04d", (i+1)*100))
		partitions = append(partitions, &multiraft.RangePartition{
			ShardID:  core.ShardID(i + 1),
			StartKey: start,
			EndKey:   end,
			Peers:    []core.NodeID{1, 2, 3},
		})
	}
	router.SetPartitions(partitions)

	testKeys := make([][]byte, 1000)
	for i := range testKeys {
		testKeys[i] = []byte(fmt.Sprintf("key:%04d", (i*7)%9990))
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		target := testKeys[i%1000]
		_, _ = router.Route(target)
	}
}
