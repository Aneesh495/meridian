package mvcc

import "github.com/Aneesh495/meridian/pkg/hlc"

// Vacuum removes versions strictly older than gcWatermark, retaining the
// greatest timestamp below it for each exact key (including a tombstone).
// Every version at or above the watermark is untouched.
func (e *Engine) Vacuum(gcWatermark hlc.Timestamp) (int,error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	it:=e.tree.NewIterator(nil)
	anchors:=make(map[string]visibleVersion)
	var keysToDelete [][]byte
	for it.HasNext() {
		leaf,ok:=it.Next()
		if !ok { break }
		key,ts,tombstone,err:=DecodeVersionKey(leaf.Key)
		if err!=nil || !ts.Less(gcWatermark) { continue }
		prior,found:=anchors[string(key)]
		if !found || versionAfter(ts,tombstone,prior) {
			if found { keysToDelete=append(keysToDelete,prior.encoded) }
			anchors[string(key)]=visibleVersion{timestamp:ts,tombstone:tombstone,encoded:leaf.Key}
		} else {
			keysToDelete=append(keysToDelete,leaf.Key)
		}
	}
	for _,key:=range keysToDelete { e.tree.Delete(key) }
	return len(keysToDelete),nil
}
