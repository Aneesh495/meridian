package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Aneesh495/meridian/pkg/core"
	"github.com/Aneesh495/meridian/pkg/protocol"
)

func createTestNode(t *testing.T, id core.NodeID, addr string) *MeridianNode {
	t.Helper()

	dataDir, err := os.MkdirTemp("", fmt.Sprintf("meridian-test-node-%d-*", id))
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}

	cfg := DefaultConfig(id, addr)
	cfg.DataDir = dataDir

	node, err := NewNode(cfg)
	if err != nil {
		t.Fatalf("failed to initialize node: %v", err)
	}

	if err := node.Start(); err != nil {
		t.Fatalf("failed to start node: %v", err)
	}

	t.Cleanup(func() {
		_ = node.Stop()
		_ = os.RemoveAll(dataDir)
	})

	return node
}

func TestServer_PingPong(t *testing.T) {
	node := createTestNode(t, 1, "127.0.0.1:0")

	client, err := NewClient([]string{node.Addr()}, DefaultClientOptions)
	if err != nil {
		t.Fatalf("failed to create client: %v", err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := client.Ping(ctx); err != nil {
		t.Fatalf("ping failed: %v", err)
	}
}

func TestServer_KVCrud(t *testing.T) {
	node := createTestNode(t, 1, "127.0.0.1:0")

	client, err := NewClient([]string{node.Addr()}, DefaultClientOptions)
	if err != nil {
		t.Fatalf("failed to create client: %v", err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Put
	key := []byte("account:alice:balance")
	val := []byte("1000")
	if err := client.Put(ctx, key, val); err != nil {
		t.Fatalf("put failed: %v", err)
	}

	// Get
	got, err := client.Get(ctx, key)
	if err != nil {
		t.Fatalf("get failed: %v", err)
	}
	if !bytes.Equal(got, val) {
		t.Fatalf("expected %s, got %s", val, got)
	}

	// Scan
	prefix := []byte("account:alice:")
	entries, err := client.Scan(ctx, prefix, 10)
	if err != nil {
		t.Fatalf("scan failed: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("expected 1 entry, got %d", len(entries))
	}
	if !bytes.Equal(entries[0].Key, key) {
		t.Fatalf("expected key %s, got %s", key, entries[0].Key)
	}

	// Delete
	if err := client.Delete(ctx, key); err != nil {
		t.Fatalf("delete failed: %v", err)
	}

	// Get after delete should return not found
	_, err = client.Get(ctx, key)
	if err == nil {
		t.Fatalf("expected not found error after delete, got nil")
	}
}

func TestServer_IndependentEndpointFallback(t *testing.T) {
	node1 := createTestNode(t, 1, "127.0.0.1:0")
	node2 := createTestNode(t, 2, "127.0.0.1:0")

	client, err := NewClient([]string{node1.Addr(), node2.Addr()}, DefaultClientOptions)
	if err != nil {
		t.Fatalf("failed to create client: %v", err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Pin the original write to the first endpoint; the second has no
	// replicated group and must not be presented as a replica of that data.
	first, err := NewClient([]string{node1.Addr()}, DefaultClientOptions)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	if err := first.Put(ctx, []byte("failover:key"), []byte("failover:val")); err != nil {
		t.Fatalf("put failed: %v", err)
	}
	second, err := NewClient([]string{node2.Addr()}, DefaultClientOptions)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	if _, err := second.Get(ctx, []byte("failover:key")); !errors.Is(err, core.ErrNotFound) {
		t.Fatalf("independent endpoint unexpectedly returned replicated data: %v", err)
	}

	// Stop node 1
	_ = node1.Stop()

	// Client address fallback can reach the surviving independent endpoint.
	// This is not evidence of replication or preservation of the first key.
	if err := client.Put(ctx, []byte("surviving:key"), []byte("surviving:val")); err != nil {
		t.Fatalf("put after failover failed: %v", err)
	}

	got, err := client.Get(ctx, []byte("surviving:key"))
	if err != nil {
		t.Fatalf("get after failover failed: %v", err)
	}
	if string(got) != "surviving:val" {
		t.Fatalf("expected surviving:val, got %s", got)
	}
}

// A peer configuration must not silently create isolated local storage nodes.
func TestServerRejectsUnsupportedRemotePeers(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "should-not-be-created")
	cfg := DefaultConfig(1, "127.0.0.1:0")
	cfg.DataDir = dir
	cfg.Peers[2] = "127.0.0.1:1"
	node, err := NewNode(cfg)
	if err == nil {
		// The old constructor starts no server, but opens local storage.
		if node != nil {
			_ = node.Storage().Close()
		}
		t.Fatal("accepted remote peer configuration without a remote replication transport")
	}
	if node != nil || !strings.Contains(err.Error(), "peer") {
		t.Fatalf("expected explicit peer error, got node=%v err=%v", node, err)
	}
	if _, statErr := os.Stat(dir); !os.IsNotExist(statErr) {
		t.Fatalf("unsupported peer configuration must fail before opening local data: %v", statErr)
	}
}

func TestNodeStopBeforeStartClosesStorage(t *testing.T) {
	cfg := DefaultConfig(1, "127.0.0.1:0")
	cfg.DataDir = t.TempDir()
	n, err := NewNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = n.Storage().Close()
		_ = n.Stop()
	})
	if err := n.Stop(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := n.Storage().Get([]byte("fixture"), n.Clock().Now()); !errors.Is(err, core.ErrClosed) {
		t.Errorf("unstarted node retained open storage: %v", err)
	}
	if err := n.Stop(); err != nil {
		t.Fatal(err)
	}
	if err := n.Start(); !errors.Is(err, core.ErrClosed) {
		if err == nil {
			_ = n.server.Stop()
		}
		t.Errorf("stopped node can restart: %v", err)
	}
}

func TestNodeBindFailureCanBeClosed(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()
	cfg := DefaultConfig(1, occupied.Addr().String())
	cfg.DataDir = t.TempDir()
	n, err := NewNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		n.swim.Stop()
		n.multiraft.Stop()
		_ = n.Storage().Close()
		_ = n.Stop()
	})
	if err := n.Start(); err == nil {
		t.Fatal("occupied address accepted")
	}
	if err := n.Stop(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := n.Storage().Get([]byte("fixture"), n.Clock().Now()); !errors.Is(err, core.ErrClosed) {
		t.Errorf("failed startup retained open storage: %v", err)
	}
}

func TestCommitFrameReportsPartialDurableOutcome(t *testing.T) {
    n := createTestNode(t, 1, "127.0.0.1:0")
    key := []byte("wire-prepared")
    missing := []byte("wire-missing")
    start := n.Clock().Now()
    req := &protocol.PrewriteRequest{
        TxnID:"wire-transaction", PrimaryLock:key, LockTTL:5000, StartTS:start,
        MinCommitTS:n.Clock().Now(), Mutations:[]protocol.Mutation{{Op:core.OpPut,Key:key,Value:[]byte("durable")}},
    }
    frame, err := n.handler.HandleFrame(1, protocol.NewFrame(7, protocol.MsgTxnPrewrite, protocol.EncodePrewriteRequest(req)))
    if err != nil || frame == nil { t.Fatalf("prewrite frame: %v %v", frame, err) }
    prepared, err := protocol.DecodePrewriteResponse(frame.Payload)
    if err != nil || !prepared.Success { t.Fatalf("prewrite response: %v %v", prepared, err) }

    commit := &protocol.CommitRequest{TxnID:req.TxnID,CommitTS:n.Clock().Now(),Keys:[][]byte{key,missing}}
    frame, err = n.handler.HandleFrame(1, protocol.NewFrame(9, protocol.MsgTxnCommit, protocol.EncodeCommitRequest(commit)))
    if err != nil || frame == nil { t.Fatalf("partial commit must produce a response: %v %v", frame, err) }
    value, _, readErr := n.Storage().Get(key,n.Clock().Now())
    if readErr != nil || string(value)!="durable" { t.Fatalf("actual first key was not committed: %q %v",value,readErr) }
    if frame.Type!=protocol.MsgTxnCommitResp || frame.StreamID!=9 || frame.Flags&protocol.FlagResponse==0 || len(frame.Payload)==0 || frame.Payload[0]!=2 {
        t.Errorf("partially committed request represented as definite rejection: %+v",frame)
    }
    // Exact retry of the committed key returns the original success; a
    // request containing only the unknown key is a definitive rejection.
    for _, c := range []struct{ keys [][]byte; status byte }{{[][]byte{key},1},{[][]byte{missing},0}} {
        commit.Keys=c.keys
        frame,err=n.handler.HandleFrame(1,protocol.NewFrame(10,protocol.MsgTxnCommit,protocol.EncodeCommitRequest(commit)))
        if err!=nil || frame==nil || len(frame.Payload)==0 || frame.Payload[0]!=c.status {
            t.Errorf("control status %d: %v %v",c.status,frame,err)
        }
    }
}
