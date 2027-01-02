package art

import (
	"bytes"
)

// Iterator provides in-order traversal of key-value pairs matching a prefix.
type Iterator struct {
	tree    *Tree
	prefix  []byte
	leaves  []*Leaf
	currIdx int
}

// NewIterator creates an Iterator over keys with the given prefix.
func (t *Tree) NewIterator(prefix []byte) *Iterator {
	t.mu.RLock()
	defer t.mu.RUnlock()

	var leaves []*Leaf
	t.collectLeaves(t.root, prefix, nil, &leaves)

	return &Iterator{
		tree:    t,
		prefix:  cloneBytes(prefix),
		leaves:  leaves,
		currIdx: 0,
	}
}

// collectLeaves carries the reconstructed path so a value held directly
// on an internal node is visited before any of its longer child keys.
func (t *Tree) collectLeaves(node Node, prefix, path []byte, leaves *[]*Leaf) {
	if node == nil {
		return
	}

	if node.Type() == TypeLeaf {
		leaf := node.(*Leaf)
		if bytes.HasPrefix(leaf.Key, prefix) {
			*leaves = append(*leaves, &Leaf{Key: cloneBytes(leaf.Key), Value: cloneBytes(leaf.Value)})
		}
		return
	}

	compressed := getNodePrefix(node)
	path = append(path, compressed.data...)
	if !bytes.HasPrefix(path, prefix) && !bytes.HasPrefix(prefix, path) {
		return
	}
	if value, present := getNodeValue(node); present && bytes.HasPrefix(path, prefix) {
		*leaves = append(*leaves, &Leaf{Key: cloneBytes(path), Value: cloneBytes(value)})
	}
	visit := func(edge byte, child Node) {
		t.collectLeaves(child, prefix, append(path, edge), leaves)
	}
	switch n := node.(type) {
	case *Node4:
		for i := 0; i < int(n.num); i++ {
			visit(n.keys[i], n.children[i])
		}
	case *Node16:
		for i := 0; i < int(n.num); i++ {
			visit(n.keys[i], n.children[i])
		}
	case *Node48:
		for b := 0; b < 256; b++ {
			slot := n.childIndex[b]
			if slot != 0xFF {
				visit(byte(b), n.children[slot])
			}
		}
	case *Node256:
		for b := 0; b < 256; b++ {
			if n.children[b] != nil {
				visit(byte(b), n.children[b])
			}
		}
	}
}

// HasNext returns true if unvisited entries remain.
func (it *Iterator) HasNext() bool {
	return it.currIdx < len(it.leaves)
}

// Next advances and returns the next Leaf.
func (it *Iterator) Next() (*Leaf, bool) {
	if !it.HasNext() {
		return nil, false
	}
	leaf := it.leaves[it.currIdx]
	it.currIdx++
	return leaf, true
}
