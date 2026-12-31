package raft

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
	"slices"
	"sort"

	"github.com/Aneesh495/meridian/pkg/core"
	"github.com/Aneesh495/meridian/pkg/protocol"
)

const maxStableBytes = 64 << 20

type stableImage struct {
	Version int
	NodeID core.NodeID
	Peers []core.NodeID
	Hard HardState
	CompactIndex core.Index
	CompactTerm core.Term
	Snapshot []byte
	Entries []protocol.RaftLogEntry
}

type stableEnvelope struct {
	Payload json.RawMessage
	SHA256 string
}

// OpenPersistentNode opens one local Raft image. Supply a fresh deterministic FSM;
// previously committed entries are rebuilt from the local snapshot and suffix.
// NewNode remains an explicitly volatile simulation constructor.
func OpenPersistentNode(cfg Config, fsm StateMachine, transport Transport, path string) (*Node, error) {
	if path == "" || cfg.NodeID == 0 {
		return nil, errors.New("raft: stable path and node ID required")
	}
	peers := canonicalPeers(cfg.Peers)
	for i, p := range peers {
		if p == 0 || p == cfg.NodeID || (i > 0 && p == peers[i-1]) {
			return nil, errors.New("raft: invalid stable membership")
		}
	}
	abs, err := filepath.Abs(path)
	if err != nil { return nil, err }
	lock, err := acquireStableLock(abs+".lock")
	if err != nil { return nil, err }
	n := NewNode(cfg, fsm, transport)
	n.cfg.Peers = append([]core.NodeID(nil), cfg.Peers...)
	n.stablePath, n.stableLock = abs, lock
	ok := false
	defer func(){ if !ok { _ = lock.Close() } }()
	img, err := readStableImage(abs)
	if errors.Is(err, os.ErrNotExist) {
		if !n.persistState() { return nil, n.storageErr }
		ok = true
		return n, nil
	}
	if err != nil { return nil, err }
	if err := validateStableImage(img, cfg.NodeID, peers); err != nil { return nil, err }
	n.term, n.votedFor = img.Hard.Term, img.Hard.Vote
	n.log.entries = img.Entries
	n.log.compactIndex, n.log.compactTerm = img.CompactIndex, img.CompactTerm
	n.log.commitIndex = img.Hard.Commit
	n.log.appliedIndex = img.CompactIndex
	n.snapshotIndex, n.snapshotTerm, n.snapshotData = img.CompactIndex, img.CompactTerm, img.Snapshot
	if img.CompactIndex != 0 {
		if fsm == nil { return nil, errors.New("raft: compacted image requires a fresh FSM") }
		if err := fsm.Restore(img.Snapshot); err != nil { return nil, fmt.Errorf("raft: restore local snapshot: %w",err) }
	}
	n.applyEntries()
	if n.storageErr != nil { return nil, n.storageErr }
	ok = true
	return n, nil
}

func canonicalPeers(peers []core.NodeID) []core.NodeID {
	result := append([]core.NodeID(nil),peers...)
	sort.Slice(result,func(i,j int) bool { return result[i] < result[j] })
	return result
}

func validateStableImage(img stableImage, id core.NodeID, peers []core.NodeID) error {
	if img.Version != 1 || img.NodeID != id || !slices.Equal(img.Peers,peers) ||
		len(img.Entries)==0 || img.Hard.Commit<img.CompactIndex ||
		img.CompactTerm>img.Hard.Term || (img.CompactIndex==0 && img.CompactTerm!=0) ||
		(img.CompactIndex>0 && img.CompactTerm==0) {
		return errors.New("raft: incompatible or invalid stable image")
	}
	if img.Hard.Vote!=0 && (img.Hard.Term==0 ||
		(img.Hard.Vote!=id && !slices.Contains(peers,img.Hard.Vote))) {
		return errors.New("raft: invalid stable vote")
	}
	root:=img.Entries[0]
	if root.Index!=img.CompactIndex || root.Term!=img.CompactTerm || root.Type!=0 || len(root.Data)!=0 ||
		(img.CompactIndex==0 && len(img.Snapshot)!=0) {
		return errors.New("raft: invalid stable root")
	}
	prev:=root
	for _, e:=range img.Entries[1:] {
		if prev.Index==^core.Index(0) || e.Index!=prev.Index+1 ||
			e.Term==0 || e.Term<prev.Term || e.Term>img.Hard.Term {
			return errors.New("raft: invalid stable log sequence")
		}
		prev=e
	}
	if img.Hard.Commit>prev.Index { return errors.New("raft: commit beyond stable log") }
	return nil
}

func readStableImage(path string) (stableImage,error) {
	var img stableImage
	f,err:=os.Open(path)
	if err!=nil { return img,err }
	defer f.Close()
	data,err:=io.ReadAll(io.LimitReader(f,maxStableBytes+1))
	if err!=nil { return img,err }
	if len(data)>maxStableBytes { return img,errors.New("raft: stable image exceeds limit") }
	var env stableEnvelope
	if err=json.Unmarshal(data,&env); err!=nil { return img,fmt.Errorf("raft: invalid stable envelope: %w",err) }
	hash:=sha256.Sum256(env.Payload)
	if !bytes.Equal([]byte(env.SHA256),[]byte(hex.EncodeToString(hash[:]))) {
		return img,errors.New("raft: stable image checksum mismatch")
	}
	if err=json.Unmarshal(env.Payload,&img); err!=nil { return img,err }
	return img,nil
}

// Called with the node lock held (or before publication at construction).
// An uncertain write is terminal for this instance: never send an acknowledgement;
// reopening under the exclusive lock loads whichever complete image survived.
func (r *Node) persistState() bool {
	if r.storageErr!=nil { return false }
	if r.stablePath=="" { return true }
	img:=stableImage{Version:1,NodeID:r.cfg.NodeID,Peers:canonicalPeers(r.cfg.Peers),
		Hard:HardState{Term:r.term,Vote:r.votedFor,Commit:r.log.commitIndex},
		CompactIndex:r.log.compactIndex,CompactTerm:r.log.compactTerm,
		Snapshot:r.snapshotData,Entries:r.log.entries}
	if err:=validateStableImage(img,r.cfg.NodeID,img.Peers); err!=nil { r.failStable(err); return false }
	payload,err:=json.Marshal(img)
	if err==nil {
		hash:=sha256.Sum256(payload)
		var encoded []byte
		encoded,err=json.Marshal(stableEnvelope{Payload:payload,SHA256:hex.EncodeToString(hash[:])})
		if err==nil {
			if len(encoded)>maxStableBytes { err=errors.New("raft: stable image exceeds limit") } else {
				err=replaceStableImage(r.stablePath,encoded)
			}
		}
	}
	if err!=nil { r.failStable(err); return false }
	return true
}

func (r *Node) failStable(err error) {
	if r.storageErr==nil { r.storageErr=fmt.Errorf("raft: node state unavailable: %w",err) }
	r.role=core.RoleFollower
	r.leaderID=0
	r.isPreVote=false
	r.finishPending(r.storageErr)
}

func replaceStableImage(path string, data []byte) error {
	dir:=filepath.Dir(path)
	d,err:=os.Open(dir)
	if err!=nil { return err }
	defer d.Close()
	f,err:=os.CreateTemp(dir,".raft-state-*")
	if err!=nil { return err }
	name:=f.Name()
	defer os.Remove(name)
	defer f.Close()
	if n,err:=f.Write(data); err!=nil { return err } else if n!=len(data) { return io.ErrShortWrite }
	if err=f.Sync(); err!=nil { return err }
	if err=f.Close(); err!=nil { return err }
	if err=os.Rename(name,path); err!=nil { return err }
	return d.Sync()
}
