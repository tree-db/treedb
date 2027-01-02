package cowbtree

import "encoding/binary"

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
	skipHint uint8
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
	sep := f.node.items[f.childIdx].key
	var cmp int
	if f.skipHint > 0 {
		s := int(f.skipHint)
		cmp = compareStringBytesFast(sep[s:], key[s:])
	} else {
		cmp = compareStringBytesFast(sep, key)
	}
	if cmp == 0 {
		c.depth = d + 1
		c.leaf = nil
		c.hasMax = false
		c.pos = 0
		return sep, f.node.items[f.childIdx].value, true
	}
	return c.advanceFromFrameBounded(d, f.childIdx+1, key, true)
}

func (c *BytesLeafCursor[V]) advanceFromFrame(d, startIdx int, key []byte) (string, V, bool) {
	return c.advanceFromFrameBounded(d, startIdx, key, false)
}

func (c *BytesLeafCursor[V]) advanceFromFrameBounded(d, startIdx int, key []byte, upperChecked bool) (string, V, bool) {
	for {
		f := &c.stack[d]
		var idx int
		var found bool
		nItems := len(f.node.items)
		if !upperChecked && startIdx < nItems {
			// Fast path for adjacent-sibling leaf hops: every item in f.node is
			// strictly < f.upper, so key <= items[startIdx] proves key < f.upper
			// without comparing f.upper at all.
			sc := compareStringBytesFast(f.node.items[startIdx].key, key)
			if sc >= 0 {
				idx = startIdx
				found = sc == 0
				goto descend
			}
			// key > items[startIdx].key; fall through to verify f.upper once.
			startIdx++
		}
		if !upperChecked && f.hasUpper && compareStringBytesFast(f.upper, key) <= 0 {
			d--
			for d >= 0 && c.stack[d].hasUpper && compareStringBytesFast(c.stack[d].upper, key) <= 0 {
				d--
			}
			if d < 0 {
				return c.descendFromRoot(key)
			}
			a := &c.stack[d]
			sep := a.node.items[a.childIdx].key
			var cmp int
			if a.skipHint > 0 {
				s := int(a.skipHint)
				cmp = compareStringBytesFast(sep[s:], key[s:])
			} else {
				cmp = compareStringBytesFast(sep, key)
			}
			if cmp == 0 {
				c.depth = d + 1
				c.leaf = nil
				c.hasMax = false
				c.pos = 0
				return sep, a.node.items[a.childIdx].value, true
			}
			startIdx = a.childIdx + 1
			upperChecked = true
			continue
		}
		if startIdx < nItems {
			if upperChecked {
				skip := int(f.skipHint)
				var sc int
				if skip > 0 {
					sc = compareStringBytesFast(f.node.items[startIdx].key[skip:], key[skip:])
				} else {
					sc = compareStringBytesFast(f.node.items[startIdx].key, key)
				}
				if sc >= 0 {
					idx = startIdx
					found = sc == 0
				} else if startIdx+1 < nItems {
					idx, found = searchStringBytesFromWithSkip(f.node.items, startIdx+1, key, skip)
				} else {
					idx = nItems
				}
			} else {
				idx, found = searchStringBytesFromWithSkip(f.node.items, startIdx, key, int(f.skipHint))
			}
		} else {
			idx = nItems
		}
	descend:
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
		skipHint := int(f.skipHint)
		if idx < nItems {
			childUpper = f.node.items[idx].key
			childHasUpper = true
			if idx > 0 && skipHint < maxSearchPrefixSkip && skipHint+8 < len(key) {
				skipHint = commonPrefix8(f.node.items[idx-1].key, childUpper, skipHint)
			}
		}
		return c.descendFromNode((*f.node.children)[idx], d+1, childUpper, childHasUpper, skipHint, key)
	}
}

// searchStringBytesFromWithSkip returns the lower-bound index >= start of key
// in sorted items when callers guarantee that key and every item in items
// share the first skipHint bytes (skipHint >= 0). Zero heap allocations, no
// closure, and inline word comparisons.
func searchStringBytesFromWithSkip[V any](items []mapPair[string, V], start int, key []byte, skipHint int) (int, bool) {
	n := len(items)
	if start >= n {
		return n, false
	}
	skip := 0
	if len(key) >= 8 {
		if skipHint > 0 && len(key) >= skipHint {
			skip = skipHint
		}
		if n-start >= minSearchPrefixSkipItems && skip < maxSearchPrefixSkip && skip+8 < len(key) {
			first := items[start].key
			last := items[n-1].key
			lcpLimit := len(first)
			if len(last) < lcpLimit {
				lcpLimit = len(last)
			}
			if len(first) == len(last) {
				lcpLimit--
			}
			if maxSearchPrefixSkip < lcpLimit {
				lcpLimit = maxSearchPrefixSkip
			}
			for skip+8 <= lcpLimit {
				fp := stringPrefix8At(first, skip)
				if fp != stringPrefix8At(last, skip) {
					break
				}
				if len(key) < skip+8 {
					if compareStringBytesFast(first[skip:], key[skip:]) > 0 {
						return start, false
					}
					return n, false
				}
				kp := binary.BigEndian.Uint64(key[skip : skip+8])
				if kp < fp {
					return start, false
				}
				if kp > fp {
					return n, false
				}
				skip += 8
			}
		}
		if skip > len(key)-8 {
			skip = len(key) - 8
		}
	}
	rem := key[skip:]
	if len(rem) >= 8 {
		remP8 := binary.BigEndian.Uint64(rem[:8])
		expectLen := skip + 8
		remTail := rem[8:]
		// Fast path for exact 8-byte remainder: pure uint64 comparisons.
		if len(remTail) == 0 {
			lo, hi := start, n
			for step := 0; step < 2; step++ {
				idx := start + step
				if idx >= n {
					return n, false
				}
				s := items[idx].key
				if len(s) >= expectLen {
					sp := stringPrefix8At(s, skip)
					if sp > remP8 {
						return idx, false
					}
					if sp == remP8 {
						return idx, len(s) == expectLen
					}
				} else if compareStringBytesFast(s[skip:], rem) >= 0 {
					return idx, false
				}
				lo = idx + 1
			}
			// Gallop + binary search on [lo, n).
			gstep := 1
			hi = lo
			for hi < n {
				s := items[hi].key
				if len(s) >= expectLen {
					sp := stringPrefix8At(s, skip)
					if sp > remP8 || (sp == remP8 && len(s) > expectLen) {
						if hi == lo {
							return lo, false
						}
						break
					}
					if sp == remP8 {
						return hi, true
					}
				} else if compareStringBytesFast(s[skip:], rem) >= 0 {
					if hi == lo {
						return lo, false
					}
					break
				}
				lo = hi + 1
				if lo >= n {
					return n, false
				}
				if gstep >= (n-lo)>>1 {
					hi = n
					break
				}
				gstep <<= 1
				hi = lo + gstep
			}
			for lo < hi {
				mid := int(uint(lo+hi) >> 1)
				s := items[mid].key
				if len(s) >= expectLen {
					sp := stringPrefix8At(s, skip)
					if sp < remP8 {
						lo = mid + 1
					} else if sp > remP8 {
						hi = mid
					} else if len(s) == expectLen {
						return mid, true
					} else {
						hi = mid
					}
					continue
				}
				if compareStringBytesFast(s[skip:], rem) < 0 {
					lo = mid + 1
				} else {
					hi = mid
				}
			}
			return lo, false
		}
		// Fast path for exact 16-byte remainder (e.g., 80B_p72 after skip=64).
		if len(remTail) == 8 {
			remP2 := binary.BigEndian.Uint64(remTail)
			expectLen2 := expectLen + 8
			lo, hi := start, n
			for step := 0; step < 2; step++ {
				idx := start + step
				if idx >= n {
					return n, false
				}
				s := items[idx].key
				var c int
				if len(s) >= expectLen {
					sp := stringPrefix8At(s, skip)
					if sp < remP8 {
						c = -1
					} else if sp > remP8 {
						c = 1
					} else if len(s) >= expectLen2 {
						sp2 := stringPrefix8At(s, expectLen)
						if sp2 < remP2 {
							c = -1
						} else if sp2 > remP2 {
							c = 1
						} else if len(s) == expectLen2 {
							return idx, true
						} else {
							c = 1
						}
					} else if len(s) == expectLen || compareStringBytesFast(s[expectLen:], remTail) < 0 {
						c = -1
					} else {
						c = 1
					}
				} else {
					c = compareStringBytesFast(s[skip:], rem)
				}
				if c >= 0 {
					return idx, false
				}
				lo = idx + 1
			}
			gstep := 1
			hi = lo
			for hi < n {
				s := items[hi].key
				var c int
				if len(s) >= expectLen {
					sp := stringPrefix8At(s, skip)
					if sp < remP8 {
						c = -1
					} else if sp > remP8 {
						c = 1
					} else if len(s) >= expectLen2 {
						sp2 := stringPrefix8At(s, expectLen)
						if sp2 < remP2 {
							c = -1
						} else if sp2 > remP2 {
							c = 1
						} else if len(s) == expectLen2 {
							return hi, true
						} else {
							c = 1
						}
					} else if len(s) == expectLen || compareStringBytesFast(s[expectLen:], remTail) < 0 {
						c = -1
					} else {
						c = 1
					}
				} else {
					c = compareStringBytesFast(s[skip:], rem)
				}
				if c >= 0 {
					if hi == lo {
						return lo, false
					}
					break
				}
				lo = hi + 1
				if lo >= n {
					return n, false
				}
				if gstep >= (n-lo)>>1 {
					hi = n
					break
				}
				gstep <<= 1
				hi = lo + gstep
			}
			for lo < hi {
				mid := int(uint(lo+hi) >> 1)
				s := items[mid].key
				if len(s) >= expectLen {
					sp := stringPrefix8At(s, skip)
					if sp < remP8 {
						lo = mid + 1
					} else if sp > remP8 {
						hi = mid
					} else if len(s) >= expectLen2 {
						sp2 := stringPrefix8At(s, expectLen)
						if sp2 < remP2 {
							lo = mid + 1
						} else if sp2 > remP2 {
							hi = mid
						} else if len(s) == expectLen2 {
							return mid, true
						} else {
							hi = mid
						}
					} else if len(s) == expectLen || compareStringBytesFast(s[expectLen:], remTail) < 0 {
						lo = mid + 1
					} else {
						hi = mid
					}
					continue
				}
				if compareStringBytesFast(s[skip:], rem) < 0 {
					lo = mid + 1
				} else {
					hi = mid
				}
			}
			return lo, false
		}
		// General len(rem) > 8 (and len(remTail) != 8).
		lo, hi := start, n
		for step := 0; step < 2; step++ {
			idx := start + step
			if idx >= n {
				return n, false
			}
			s := items[idx].key
			var c int
			if len(s) >= expectLen {
				sp := stringPrefix8At(s, skip)
				if sp < remP8 {
					c = -1
				} else if sp > remP8 {
					c = 1
				} else if len(s) == expectLen {
					c = -1
				} else {
					c = compareStringBytesFast(s[expectLen:], remTail)
				}
			} else {
				c = compareStringBytesFast(s[skip:], rem)
			}
			if c >= 0 {
				return idx, c == 0
			}
			lo = idx + 1
		}
		gstep := 1
		hi = lo
		for hi < n {
			s := items[hi].key
			var c int
			if len(s) >= expectLen {
				sp := stringPrefix8At(s, skip)
				if sp < remP8 {
					c = -1
				} else if sp > remP8 {
					c = 1
				} else if len(s) == expectLen {
					c = -1
				} else {
					c = compareStringBytesFast(s[expectLen:], remTail)
				}
			} else {
				c = compareStringBytesFast(s[skip:], rem)
			}
			if c >= 0 {
				if c == 0 {
					return hi, true
				}
				if hi == lo {
					return lo, false
				}
				break
			}
			lo = hi + 1
			if lo >= n {
				return n, false
			}
			if gstep >= (n-lo)>>1 {
				hi = n
				break
			}
			gstep <<= 1
			hi = lo + gstep
		}
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			s := items[mid].key
			var c int
			if len(s) >= expectLen {
				sp := stringPrefix8At(s, skip)
				if sp < remP8 {
					lo = mid + 1
					continue
				}
				if sp > remP8 {
					hi = mid
					continue
				}
				if len(s) == expectLen {
					lo = mid + 1
					continue
				}
				c = compareStringBytesFast(s[expectLen:], remTail)
			} else {
				c = compareStringBytesFast(s[skip:], rem)
			}
			if c < 0 {
				lo = mid + 1
			} else if c > 0 {
				hi = mid
			} else {
				return mid, true
			}
		}
		return lo, false
	}
	// len(rem) < 8.
	c := compareStringBytesFast(items[start].key[skip:], rem)
	if c >= 0 {
		return start, c == 0
	}
	lo := start + 1
	if lo >= n {
		return n, false
	}
	c = compareStringBytesFast(items[lo].key[skip:], rem)
	if c >= 0 {
		return lo, c == 0
	}
	lo++
	gstep := 1
	hi := lo
	for hi < n {
		ch := compareStringBytesFast(items[hi].key[skip:], rem)
		if ch >= 0 {
			if ch == 0 {
				return hi, true
			}
			if hi == lo {
				return lo, false
			}
			break
		}
		lo = hi + 1
		if lo >= n {
			return n, false
		}
		if gstep >= (n-lo)>>1 {
			hi = n
			break
		}
		gstep <<= 1
		hi = lo + gstep
	}
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		cm := compareStringBytesFast(items[mid].key[skip:], rem)
		if cm < 0 {
			lo = mid + 1
		} else if cm > 0 {
			hi = mid
		} else {
			return mid, true
		}
	}
	return lo, false
}

// commonPrefix8 extends a guaranteed shared prefix offset skip in 8-byte steps
// up to min(len(a), len(b), maxSearchPrefixSkip). Callers must guarantee
// 0 <= skip <= len(a), skip <= len(b), and a[:skip] == b[:skip].
func commonPrefix8(a, b string, skip int) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	if n > maxSearchPrefixSkip {
		n = maxSearchPrefixSkip
	}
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
				skipHint: uint8(skipHint),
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
			if idx > 0 && skipHint < maxSearchPrefixSkip && skipHint+8 < len(key) {
				skipHint = commonPrefix8(n.items[idx-1].key, upper, skipHint)
			}
		}
		n = (*n.children)[idx]
	}
	c.Reset()
	return "", c.tree.empty.value, false
}
