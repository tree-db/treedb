package cowbtree

// bytesLeafCursorMaxDepth bounds the inline fixed-size ancestor stack.
// For degree-32 B-trees (min=31, max=63), 8 internal levels cover >10^14 keys.
// Deeper trees (e.g. degree-2 test trees) still pin the active leaf and
// transparently re-descend from the root when stepping past leaf.maxKey.
const bytesLeafCursorMaxDepth = 8

type bytesLeafFrame[V any] struct {
	node     *mapNode[string, V]
	upper    string
	childIdx int
	hasUpper bool
}

// BytesLeafCursor is a stack-allocatable, zero-heap-allocation forward
// byte-key lookup cursor over an immutable string-keyed Map. It never mutates
// the tree, never allocates string keys (including under -tags treedb_safe),
// never retains caller []byte aliases, and handles duplicate or out-of-order
// keys safely without panicking.
type BytesLeafCursor[V any] struct {
	tree   *Map[string, V]
	leaf   *mapNode[string, V]
	maxKey string
	pos    int
	depth  int
	hasMax bool
	stack  [bytesLeafCursorMaxDepth]bytesLeafFrame[V]
}

// Init binds c to an immutable Map and resets all cached leaf/stack state so no
// pointers or separator strings from a previous Map remain retained.
func (c *BytesLeafCursor[V]) Init(tr *Map[string, V]) {
	*c = BytesLeafCursor[V]{tree: tr}
}

// Reset clears cached leaf and ancestor positions (including stack references)
// while keeping the bound Map.
func (c *BytesLeafCursor[V]) Reset() {
	*c = BytesLeafCursor[V]{tree: c.tree}
}

// Get looks up key in the bound immutable Map, returning the tree's existing
// owned immutable string key alongside its value. For monotonically increasing
// keys it reuses the pinned leaf and bounded ancestor stack to skip upper
// tree levels; duplicate and out-of-order keys are resolved accurately without
// panicking.
func (c *BytesLeafCursor[V]) Get(key []byte) (string, V, bool) {
	if c.tree == nil || c.tree.root == nil {
		var zero V
		return "", zero, false
	}
	if c.leaf != nil && c.hasMax {
		items := c.leaf.items
		cmpMax := compareStringBytesFast(c.maxKey, key)
		if cmpMax >= 0 {
			if cmpMax == 0 {
				last := len(items) - 1
				c.pos = last
				return items[last].key, items[last].value, true
			}
			if c.pos < len(items) {
				cmpPos := compareStringBytesFast(items[c.pos].key, key)
				if cmpPos == 0 {
					return items[c.pos].key, items[c.pos].value, true
				}
				if cmpPos < 0 {
					idx, found := searchStringBytesFrom(items, c.pos+1, key)
					c.pos = idx
					if found {
						return items[idx].key, items[idx].value, true
					}
					return "", c.tree.empty.value, false
				}
				// Backtrack relative to c.pos: stay on leaf iff key >= items[0].key.
				if compareStringBytesFast(items[0].key, key) <= 0 {
					idx, found := searchStringBytesSlice(items[:c.pos], key)
					c.pos = idx
					if found {
						return items[idx].key, items[idx].value, true
					}
					return "", c.tree.empty.value, false
				}
			}
			return c.descendFromRoot(key)
		}
		// key > c.maxKey
		if c.leaf == c.tree.root {
			return "", c.tree.empty.value, false
		}
		if c.depth == 0 {
			return c.descendFromRoot(key)
		}
		f := &c.stack[c.depth-1]
		if f.childIdx < len(f.node.items) {
			sepCmp := compareStringBytesFast(f.node.items[f.childIdx].key, key)
			if sepCmp > 0 {
				// Strictly between leaf.maxKey and parent separator: guaranteed miss.
				return "", c.tree.empty.value, false
			}
			if sepCmp == 0 {
				c.leaf = nil
				c.hasMax = false
				c.pos = 0
				return f.node.items[f.childIdx].key, f.node.items[f.childIdx].value, true
			}
			return c.advanceFromFrame(c.depth-1, f.childIdx+1, key)
		}
		// f.childIdx == len(f.node.items): rightmost child of f.node.
		if !f.hasUpper || compareStringBytesFast(f.upper, key) > 0 {
			return "", c.tree.empty.value, false
		}
		return c.advanceFromPop(c.depth-1, key)
	}
	if c.depth > 0 {
		// Previous lookup hit internal separator stack[depth-1].node.items[childIdx].
		f := &c.stack[c.depth-1]
		sepCmp := compareStringBytesFast(f.node.items[f.childIdx].key, key)
		if sepCmp == 0 {
			return f.node.items[f.childIdx].key, f.node.items[f.childIdx].value, true
		}
		if sepCmp > 0 {
			return c.descendFromRoot(key)
		}
		return c.advanceFromFrame(c.depth-1, f.childIdx+1, key)
	}
	return c.descendFromRoot(key)
}

func (c *BytesLeafCursor[V]) advanceFromPop(d int, key []byte) (string, V, bool) {
	for d >= 0 && c.stack[d].hasUpper && compareStringBytesFast(c.stack[d].upper, key) <= 0 {
		d--
	}
	if d < 0 {
		return c.descendFromRoot(key)
	}
	f := &c.stack[d]
	if compareStringBytesFast(f.node.items[f.childIdx].key, key) == 0 {
		c.depth = d + 1
		c.leaf = nil
		c.hasMax = false
		c.pos = 0
		return f.node.items[f.childIdx].key, f.node.items[f.childIdx].value, true
	}
	return c.advanceFromFrame(d, f.childIdx+1, key)
}

func (c *BytesLeafCursor[V]) advanceFromFrame(d, startIdx int, key []byte) (string, V, bool) {
	for {
		f := &c.stack[d]
		if f.hasUpper && compareStringBytesFast(f.upper, key) <= 0 {
			d--
			for d >= 0 && c.stack[d].hasUpper && compareStringBytesFast(c.stack[d].upper, key) <= 0 {
				d--
			}
			if d < 0 {
				return c.descendFromRoot(key)
			}
			a := &c.stack[d]
			if compareStringBytesFast(a.node.items[a.childIdx].key, key) == 0 {
				c.depth = d + 1
				c.leaf = nil
				c.hasMax = false
				c.pos = 0
				return a.node.items[a.childIdx].key, a.node.items[a.childIdx].value, true
			}
			startIdx = a.childIdx + 1
			continue
		}
		var idx int
		var found bool
		nItems := len(f.node.items)
		if startIdx < nItems {
			// Fast path for the very common adjacent-sibling leaf hop: check
			// items[startIdx] directly before invoking prefix-skip + gallop.
			sc := compareStringBytesFast(f.node.items[startIdx].key, key)
			if sc >= 0 {
				idx = startIdx
				found = sc == 0
			} else if startIdx+1 < nItems {
				idx, found = searchStringBytesFrom(f.node.items, startIdx+1, key)
			} else {
				idx = nItems
			}
		} else {
			idx = nItems
		}
		f.childIdx = idx
		if found {
			c.depth = d + 1
			c.leaf = nil
			c.hasMax = false
			c.pos = 0
			return f.node.items[idx].key, f.node.items[idx].value, true
		}
		childUpper := f.upper
		childHasUpper := f.hasUpper
		skipHint := 0
		if idx < len(f.node.items) {
			childUpper = f.node.items[idx].key
			childHasUpper = true
			if idx > 0 {
				skipHint = commonPrefix8(f.node.items[idx-1].key, childUpper)
			}
		}
		return c.descendFromNode((*f.node.children)[idx], d+1, childUpper, childHasUpper, skipHint, key)
	}
}

func commonPrefix8(a, b string) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	if n > maxSearchPrefixSkip {
		n = maxSearchPrefixSkip
	}
	skip := 0
	for skip+8 <= n && stringPrefix8At(a, skip) == stringPrefix8At(b, skip) {
		skip += 8
	}
	return skip
}

func (c *BytesLeafCursor[V]) descendFromRoot(key []byte) (string, V, bool) {
	return c.descendFromNode(c.tree.root, 0, "", false, 0, key)
}

func (c *BytesLeafCursor[V]) descendFromNode(n *mapNode[string, V], depth int, upper string, hasUpper bool, skipHint int, key []byte) (string, V, bool) {
	trackStack := depth <= bytesLeafCursorMaxDepth
	for n != nil {
		idx, found := searchStringBytesWithSkip(n, key, skipHint)
		if n.leaf() {
			if len(n.items) > 0 {
				c.leaf = n
				c.maxKey = n.items[len(n.items)-1].key
				c.hasMax = true
				if idx >= len(n.items) {
					c.pos = len(n.items) - 1
				} else {
					c.pos = idx
				}
				if trackStack {
					c.depth = depth
				} else {
					c.depth = 0
				}
			} else {
				c.leaf = nil
				c.maxKey = ""
				c.hasMax = false
				c.pos = 0
				c.depth = 0
			}
			if found {
				return n.items[idx].key, n.items[idx].value, true
			}
			return "", c.tree.empty.value, false
		}
		if trackStack && depth < bytesLeafCursorMaxDepth {
			c.stack[depth] = bytesLeafFrame[V]{
				node:     n,
				upper:    upper,
				childIdx: idx,
				hasUpper: hasUpper,
			}
			depth++
		} else {
			trackStack = false
		}
		if found {
			c.leaf = nil
			c.maxKey = ""
			c.hasMax = false
			c.pos = 0
			if trackStack {
				c.depth = depth
			} else {
				c.depth = 0
			}
			return n.items[idx].key, n.items[idx].value, true
		}
		if idx < len(n.items) {
			upper = n.items[idx].key
			hasUpper = true
			if idx > 0 {
				skipHint = commonPrefix8(n.items[idx-1].key, upper)
			}
		}
		n = (*n.children)[idx]
	}
	c.Reset()
	return "", c.tree.empty.value, false
}
