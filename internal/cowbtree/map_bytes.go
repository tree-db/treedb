package cowbtree

import "encoding/binary"

// SetBytes sets or replaces value for a byte-slice key in a string-keyed Map
// in a single B-tree traversal. On replacement, the existing owned string key
// in the tree is preserved with zero key allocation (including under
// -tags treedb_safe). On insertion, string(key) is allocated only at the final
// leaf write, never before split retries. Node isolation and AllocationCharge
// match Map.Set bit-for-bit.
func SetBytes[V any](tr *Map[string, V], key []byte, value V) (previous V, replaced bool) {
	if tr.sealed {
		panic("cowbtree: mutation of sealed immutable map")
	}
	if tr.root == nil {
		tr.init(0)
		items, _ := tr.growItems(nil, 1, nil)
		root := tr.newNode(true)
		root.items = append(items, mapPair[string, V]{key: string(key), value: value})
		root.count = 1
		tr.root = root
		tr.count = 1
		return tr.empty.value, false
	}
	prev, replaced, split := nodeSetBytes(tr, &tr.root, key, value)
	if split {
		left := tr.root
		items, _ := tr.growItems(nil, 1, nil)
		children, _ := tr.growChildren(nil, 2, nil)
		right, median := tr.nodeSplit(left)
		root := tr.newNode(false)
		*root.children = append(children, left, right)
		root.items = append(items, median)
		root.updateCount()
		tr.root = root
		return SetBytes(tr, key, value)
	}
	if replaced {
		return prev, true
	}
	tr.count++
	return tr.empty.value, false
}

const (
	// Skip the endpoint LCP scan on small nodes (<= 7 items, <= 3 binary-search
	// steps) and cap it at 8 x 8-byte blocks so sparse or long-shared-prefix
	// nodes never pay an unbounded linear scan before binary search.
	minSearchPrefixSkipItems = 8
	maxSearchPrefixSkip      = 64
)

func searchStringBytes[V any](n *mapNode[string, V], key []byte) (int, bool) {
	return searchStringBytesWithSkip(n, key, 0)
}

// searchStringBytesWithSkip searches n.items for key when callers guarantee that
// key and every item in n share the first skipHint bytes (skipHint >= 0).
func searchStringBytesWithSkip[V any](n *mapNode[string, V], key []byte, skipHint int) (int, bool) {
	items := n.items
	lo, hi := 0, len(items)
	if lo >= hi {
		return 0, false
	}
	if len(key) >= 8 {
		skip := 0
		if skipHint > 0 && len(key) >= skipHint {
			skip = skipHint
		}
		if hi >= minSearchPrefixSkipItems {
			first := items[0].key
			last := items[hi-1].key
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
					if compareStringBytes(first, key) > 0 {
						return 0, false
					}
					return hi, false
				}
				kp := binary.BigEndian.Uint64(key[skip : skip+8])
				if kp < fp {
					return 0, false
				}
				if kp > fp {
					return hi, false
				}
				skip += 8
			}
		}
		if skip > len(key)-8 {
			skip = len(key) - 8
		}
		rem := key[skip:]
		if len(rem) == 8 {
			kp := binary.BigEndian.Uint64(rem)
			expectLen := skip + 8
			for lo < hi {
				mid := int(uint(lo+hi) >> 1)
				s := items[mid].key
				if len(s) >= expectLen {
					sp := stringPrefix8At(s, skip)
					if sp < kp {
						lo = mid + 1
					} else if sp > kp {
						hi = mid
					} else if len(s) == expectLen {
						return mid, true
					} else {
						hi = mid
					}
					continue
				}
				if compareStringBytes(s[skip:], rem) < 0 {
					lo = mid + 1
				} else {
					hi = mid
				}
			}
			return lo, false
		}
		if len(rem) > 8 {
			kp := binary.BigEndian.Uint64(rem[:8])
			kTail := rem[8:]
			expectLen := skip + 8
			if len(kTail) == 8 {
				kp2 := binary.BigEndian.Uint64(kTail)
				expectLen2 := expectLen + 8
				for lo < hi {
					mid := int(uint(lo+hi) >> 1)
					s := items[mid].key
					if len(s) >= expectLen {
						sp := stringPrefix8At(s, skip)
						if sp < kp {
							lo = mid + 1
						} else if sp > kp {
							hi = mid
						} else if len(s) >= expectLen2 {
							sp2 := stringPrefix8At(s, expectLen)
							if sp2 < kp2 {
								lo = mid + 1
							} else if sp2 > kp2 {
								hi = mid
							} else if len(s) == expectLen2 {
								return mid, true
							} else {
								hi = mid
							}
						} else if len(s) == expectLen || compareStringBytes(s[expectLen:], kTail) < 0 {
							lo = mid + 1
						} else {
							hi = mid
						}
						continue
					}
					if compareStringBytes(s[skip:], rem) < 0 {
						lo = mid + 1
					} else {
						hi = mid
					}
				}
				return lo, false
			}
			for lo < hi {
				mid := int(uint(lo+hi) >> 1)
				s := items[mid].key
				if len(s) >= expectLen {
					sp := stringPrefix8At(s, skip)
					if sp < kp {
						lo = mid + 1
					} else if sp > kp {
						hi = mid
					} else if len(s) == expectLen {
						lo = mid + 1
					} else {
						c := compareStringBytes(s[expectLen:], kTail)
						if c < 0 {
							lo = mid + 1
						} else if c > 0 {
							hi = mid
						} else {
							return mid, true
						}
					}
					continue
				}
				c := compareStringBytes(s[skip:], rem)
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
		if len(rem) >= 4 {
			kp := binary.BigEndian.Uint32(rem[:4])
			kTail := rem[4:]
			for lo < hi {
				mid := int(uint(lo+hi) >> 1)
				s := items[mid].key
				var c int
				if len(s)-skip >= 4 {
					sp := stringPrefix4At(s, skip)
					if sp < kp {
						lo = mid + 1
						continue
					}
					if sp > kp {
						hi = mid
						continue
					}
					if len(s)-skip == 4 {
						if len(kTail) == 0 {
							return mid, true
						}
						lo = mid + 1
						continue
					}
					if len(kTail) == 0 {
						hi = mid
						continue
					}
					c = compareStringBytes(s[skip+4:], kTail)
				} else {
					c = compareStringBytes(s[skip:], rem)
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
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			c := compareStringBytes(items[mid].key[skip:], rem)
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
	if len(key) >= 4 {
		kp := binary.BigEndian.Uint32(key[:4])
		kTail := key[4:]
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			s := items[mid].key
			var c int
			if len(s) >= 4 {
				sp := stringPrefix4At(s, 0)
				if sp < kp {
					lo = mid + 1
					continue
				}
				if sp > kp {
					hi = mid
					continue
				}
				if len(s) == 4 {
					if len(kTail) == 0 {
						return mid, true
					}
					lo = mid + 1
					continue
				}
				if len(kTail) == 0 {
					hi = mid
					continue
				}
				c = compareStringBytes(s[4:], kTail)
			} else {
				c = compareStringBytes(s, key)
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
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		c := compareStringBytes(items[mid].key, key)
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

// compareStringBytesFast compares s and b lexicographically without calling
// runtime.cmpbody for short keys or keys differing in an 8-byte word.
func compareStringBytesFast(s string, b []byte) int {
	ns, nb := len(s), len(b)
	n := ns
	if nb < n {
		n = nb
	}
	i := 0
	for i+8 <= n {
		vs := stringPrefix8At(s, i)
		vb := binary.BigEndian.Uint64(b[i : i+8])
		if vs != vb {
			if vs < vb {
				return -1
			}
			return 1
		}
		i += 8
	}
	for i < n {
		if s[i] != b[i] {
			if s[i] < b[i] {
				return -1
			}
			return 1
		}
		i++
	}
	if ns < nb {
		return -1
	}
	if ns > nb {
		return 1
	}
	return 0
}

// searchStringBytesFrom returns the lower-bound index >= start of key in sorted
// items using shared-prefix skipping, exponential galloping, and binary search.
// Callers must guarantee 0 <= start <= len(items). Zero heap allocations.
func searchStringBytesFrom[V any](items []mapPair[string, V], start int, key []byte) (int, bool) {
	n := len(items)
	if start >= n {
		return n, false
	}
	// Fast endpoint shared-prefix skip (same 8-byte block strategy as searchStringBytes).
	skip := 0
	if n-start >= minSearchPrefixSkipItems && len(key) >= 8 {
		first := items[start].key
		last := items[n-1].key
		if len(first) >= 8 && len(last) >= 8 {
			fp0 := stringPrefix8At(first, 0)
			if fp0 == stringPrefix8At(last, 0) {
				kp0 := binary.BigEndian.Uint64(key[:8])
				if kp0 < fp0 {
					return start, false
				}
				if kp0 > fp0 {
					return n, false
				}
				skip = 8
				for skip < maxSearchPrefixSkip && skip+8 <= len(first) && skip+8 <= len(last) {
					fp := stringPrefix8At(first, skip)
					if fp != stringPrefix8At(last, skip) {
						break
					}
					if len(key) < skip+8 {
						if compareStringBytesFast(first, key) > 0 {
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
		}
	}
	rem := key[skip:]
	var remP8 uint64
	var remTail []byte
	useP8 := len(rem) >= 8
	if useP8 {
		remP8 = binary.BigEndian.Uint64(rem[:8])
		remTail = rem[8:]
	}
	cmpAt := func(idx int) int {
		s := items[idx].key
		if useP8 && len(s)-skip >= 8 {
			sp := stringPrefix8At(s, skip)
			if sp < remP8 {
				return -1
			}
			if sp > remP8 {
				return 1
			}
			if len(s)-skip == 8 && len(remTail) == 0 {
				return 0
			}
			return compareStringBytesFast(s[skip+8:], remTail)
		}
		return compareStringBytesFast(s[skip:], rem)
	}
	c := cmpAt(start)
	if c >= 0 {
		return start, c == 0
	}
	lo := start + 1
	if lo >= n {
		return n, false
	}
	c = cmpAt(lo)
	if c >= 0 {
		return lo, c == 0
	}
	lo++
	step := 1
	hi := lo
	for hi < n {
		ch := cmpAt(hi)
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
		if step >= (n-lo)>>1 {
			hi = n
			break
		}
		step <<= 1
		hi = lo + step
	}
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		cm := cmpAt(mid)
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

// searchStringBytesSlice returns the lower-bound index of key in sorted items.
func searchStringBytesSlice[V any](items []mapPair[string, V], key []byte) (int, bool) {
	lo, hi := 0, len(items)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		cm := compareStringBytesFast(items[mid].key, key)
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

// GetEntryBytes looks up a byte-slice key in a string-keyed Map without
// mutating the tree, allocating a string key (including under -tags treedb_safe),
// or invoking isolation/work-accounting machinery. On a hit it returns the
// tree's existing owned immutable string key alongside its value.
func GetEntryBytes[V any](tr *Map[string, V], key []byte) (string, V, bool) {
	if tr == nil {
		var zero V
		return "", zero, false
	}
	skipHint := 0
	for n := tr.root; n != nil; {
		i, found := searchStringBytesWithSkip(n, key, skipHint)
		if found {
			return n.items[i].key, n.items[i].value, true
		}
		if n.leaf() {
			return "", tr.empty.value, false
		}
		if i > 0 && i < len(n.items) && skipHint+8 < len(key) {
			a, b := n.items[i-1].key, n.items[i].key
			lim := len(a)
			if len(b) < lim {
				lim = len(b)
			}
			if len(key)-1 < lim {
				lim = len(key) - 1
			}
			if lim > maxSearchPrefixSkip {
				lim = maxSearchPrefixSkip
			}
			for skipHint+8 <= lim && stringPrefix8At(a, skipHint) == stringPrefix8At(b, skipHint) {
				skipHint += 8
			}
		}
		n = (*n.children)[i]
	}
	return "", tr.empty.value, false
}

func nodeSetBytes[V any](tr *Map[string, V], pn **mapNode[string, V], key []byte, value V) (prev V, replaced bool, split bool) {
	n := *pn
	var i int
	var found bool
	if n.isoid != tr.isoid && n.leaf() && len(n.items) < tr.max && !tr.copyValues && !tr.isoCopyValues {
		i, found = searchStringBytes(n, key)
		if !found {
			*pn = tr.copyInsertLeaf(n, i, mapPair[string, V]{key: string(key), value: value})
			return tr.empty.value, false, false
		}
		n = tr.isoLoad(pn, true)
	} else {
		n = tr.isoLoad(pn, true)
		i, found = searchStringBytes(n, key)
	}
	if found {
		prev = n.items[i].value
		n.items[i].value = value
		return prev, true, false
	}
	if n.leaf() {
		if len(n.items) == tr.max {
			return tr.empty.value, false, true
		}
		items, _ := tr.growItems(n.items, 1, nil)
		n.items = append(items, tr.empty)
		copy(n.items[i+1:], n.items[i:])
		n.items[i] = mapPair[string, V]{key: string(key), value: value}
		n.count++
		return tr.empty.value, false, false
	}
	prev, replaced, split = nodeSetBytes(tr, &(*n.children)[i], key, value)
	if split {
		if len(n.items) == tr.max {
			return tr.empty.value, false, true
		}
		items, _ := tr.growItems(n.items, 1, nil)
		children, _ := tr.growChildren(*n.children, 1, nil)
		right, median := tr.nodeSplit((*n.children)[i])
		*n.children = append(children, nil)
		copy((*n.children)[i+1:], (*n.children)[i:])
		(*n.children)[i+1] = right
		n.items = append(items, tr.empty)
		copy(n.items[i+1:], n.items[i:])
		n.items[i] = median
		return nodeSetBytes(tr, &n, key, value)
	}
	if !replaced {
		n.count++
	}
	return prev, replaced, false
}
