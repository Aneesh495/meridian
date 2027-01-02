package mvcc

import (
	"bytes"
	"sort"

	"github.com/Aneesh495/meridian/pkg/hlc"
)

// Entry represents a visible key-value snapshot record.
type Entry struct {
	Key       []byte
	Value     []byte
	Timestamp hlc.Timestamp
}

// visibleVersion is selected using decoded timestamp order, not raw bytes.
// A tombstone wins if both tags exist at the same full timestamp.
type visibleVersion struct {
	timestamp hlc.Timestamp
	tombstone bool
	value     []byte
	encoded   []byte
}

func versionAfter(ts hlc.Timestamp, tombstone bool, prior visibleVersion) bool {
	return prior.timestamp.Less(ts) || (prior.timestamp.Equal(ts) && tombstone && !prior.tombstone)
}

// SnapshotIterator scans keys with a given prefix as visible at readTS.
// Materialize one selected version per exact key from the detached ART snapshot.
type SnapshotIterator struct {
	entries []Entry
	next int
	current *Entry
}

// NewSnapshotIterator creates an iterator over keys with prefix as visible at readTS.
func (e *Engine) NewSnapshotIterator(prefix []byte, readTS hlc.Timestamp) *SnapshotIterator {
	e.mu.RLock()
	defer e.mu.RUnlock()

	raw := e.tree.NewIterator(prefix)
	visible := make(map[string]visibleVersion)
	for raw.HasNext() {
		leaf, ok := raw.Next()
		if !ok {
			break
		}
		userKey, ts, isTombstone, err := DecodeVersionKey(leaf.Key)
		if err != nil || !bytes.HasPrefix(userKey,prefix) || readTS.Less(ts) {
			continue
		}
		key := string(userKey)
		if prior, found := visible[key]; !found || versionAfter(ts,isTombstone,prior) {
			visible[key] = visibleVersion{timestamp:ts,tombstone:isTombstone,value:leaf.Value}
		}
	}
	entries := make([]Entry,0,len(visible))
	for key,v := range visible {
		if !v.tombstone {
			entries=append(entries,Entry{Key:[]byte(key),Value:v.value,Timestamp:v.timestamp})
		}
	}
	sort.Slice(entries,func(i,j int) bool { return bytes.Compare(entries[i].Key,entries[j].Key)<0 })
	return &SnapshotIterator{entries:entries}
}

// Next advances the iterator to the next distinct visible user key.
func (it *SnapshotIterator) Next() bool {
	if it.next >= len(it.entries) {
		it.current=nil
		return false
	}
	it.current=&it.entries[it.next]
	it.next++
	return true
}

// Entry returns the current entry pointed to by the iterator.
func (it *SnapshotIterator) Entry() *Entry { return it.current }
