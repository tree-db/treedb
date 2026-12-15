package tree

import (
	"bytes"
	"errors"
	"fmt"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"unsafe"

	"treedb.dev/engine/page"
	"treedb.dev/internal/node"
	"treedb.dev/internal/pager"
)

// cbAMACTrackingLeafLogReader implements ValueLogReader + leafLogPageUnsafeViewStateReader
// with strict active-lease tracking so tests can verify zero leaked leases on early errors.
type cbAMACTrackingLeafLogReader struct {
	mu           sync.RWMutex
	slab         []byte
	vlogValues   map[page.ValuePtr][]byte
	activeLeases atomic.Int64
	totalLeases  atomic.Int64
	readHits     atomic.Int64
}

type cbAMACTrackingLease struct {
	owner    *cbAMACTrackingLeafLogReader
	released atomic.Bool
}

func (l *cbAMACTrackingLease) ReleaseLeafLogPageView() {
	if l.released.CompareAndSwap(false, true) {
		l.owner.activeLeases.Add(-1)
	}
}

func (r *cbAMACTrackingLeafLogReader) Read(ptr page.ValuePtr) ([]byte, error) {
	b, err := r.ReadUnsafe(ptr)
	if err != nil {
		return nil, err
	}
	return bytes.Clone(b), nil
}

func (r *cbAMACTrackingLeafLogReader) ReadUnsafe(ptr page.ValuePtr) ([]byte, error) {
	r.mu.RLock()
	if v, ok := r.vlogValues[ptr]; ok {
		r.mu.RUnlock()
		return v, nil
	}
	r.mu.RUnlock()
	off := int(ptr.Offset)
	if off < 0 || off+page.PageSize > len(r.slab) {
		return nil, fmt.Errorf("leaf-log offset out of bounds: %d", off)
	}
	return r.slab[off : off+page.PageSize], nil
}

func (r *cbAMACTrackingLeafLogReader) ReadLeafLogPageUnsafeViewWithState(ptr page.LeafLogPtr) ([]byte, LeafLogPageViewLease, bool, LeafLogPageReadState, error) {
	off := int(ptr.Offset)
	if off < 0 || off+page.PageSize > len(r.slab) {
		return nil, nil, false, LeafLogPageReadState{}, fmt.Errorf("leaf-log offset out of bounds: %d", off)
	}
	r.activeLeases.Add(1)
	r.totalLeases.Add(1)
	r.readHits.Add(1)
	lease := &cbAMACTrackingLease{owner: r}
	state := LeafLogPageReadState{
		RecordChecksumVerified: true,
		CacheEntryPresent:      true,
		PageChecksumVerified:   true,
	}
	return r.slab[off : off+page.PageSize], lease, true, state, nil
}

func cbAMACFormatKeyInto(dst []byte, i int) []byte {
	// Fixed 24-byte key: "amac/k/" + 10-digit zero-padded index + "/payload"
	copy(dst, "amac/k/0000000000/payld!")
	v := i
	for pos := 16; pos >= 7; pos-- {
		dst[pos] = byte('0' + v%10)
		v /= 10
	}
	return dst[:24]
}

func cbAMACBuildMultiLevelTree(
	tb testing.TB,
	numKeys int,
	keysPerLeaf int,
	valSize int,
	useLeafLog bool,
	withMixedEntries bool,
) (*pager.Pager, *Tree, *cbAMACTrackingLeafLogReader, [][]byte, [][]byte, []bool) {
	return cbAMACBuildMultiLevelTreeWithPrefix(tb, numKeys, keysPerLeaf, valSize, useLeafLog, withMixedEntries, true)
}

func cbAMACBuildMultiLevelTreeWithPrefix(
	tb testing.TB,
	numKeys int,
	keysPerLeaf int,
	valSize int,
	useLeafLog bool,
	withMixedEntries bool,
	leafPrefixCompression bool,
) (*pager.Pager, *Tree, *cbAMACTrackingLeafLogReader, [][]byte, [][]byte, []bool) {
	tb.Helper()
	dir := tb.TempDir()
	chunkSize := int64(4 * 1024 * 1024)
	if numKeys < 10000 {
		chunkSize = 256 * 1024
	}
	p, err := pager.Open(filepath.Join(dir, "amac_index.db"), chunkSize)
	if err != nil {
		tb.Fatalf("pager.Open: %v", err)
	}
	tb.Cleanup(func() { _ = p.Close() })

	if _, err := p.Alloc(2); err != nil {
		tb.Fatalf("Alloc meta: %v", err)
	}

	numLeaves := (numKeys + keysPerLeaf - 1) / keysPerLeaf
	var reader *cbAMACTrackingLeafLogReader
	if useLeafLog || withMixedEntries {
		reader = &cbAMACTrackingLeafLogReader{
			vlogValues: make(map[page.ValuePtr][]byte),
		}
		if useLeafLog {
			reader.slab = make([]byte, numLeaves*page.PageSize)
		}
	}

	var (
		allKeys   [][]byte
		allVals   [][]byte
		allFound  []bool
		leafRefs  = make([]page.ChildRef, numLeaves)
		leafMins  = make([][]byte, numLeaves)
		keyBuf    [24]byte
		valBuf    = make([]byte, valSize)
		keyArena  []byte
		leafPage  = make([]byte, page.PageSize)
		ptrSeq    uint64
		storeMeta = numKeys <= 50000
	)
	if storeMeta {
		allKeys = make([][]byte, numKeys)
		allVals = make([][]byte, numKeys)
		allFound = make([]bool, numKeys)
		keyArena = make([]byte, numKeys*24)
	}
	for i := range valBuf {
		valBuf[i] = byte('a' + (i % 26))
	}

	leafOpts := node.BuilderOptions{LeafPrefixCompression: leafPrefixCompression}
	for l := 0; l < numLeaves; l++ {
		start := l * keysPerLeaf
		end := start + keysPerLeaf
		if end > numKeys {
			end = numKeys
		}

		var dstBuf []byte
		var pid uint64
		if useLeafLog {
			dstBuf = reader.slab[l*page.PageSize : (l+1)*page.PageSize]
			pid = uint64(100000 + l)
		} else {
			var err error
			pid, err = p.Alloc(1)
			if err != nil {
				tb.Fatalf("Alloc leaf %d: %v", l, err)
			}
			clear(leafPage)
			dstBuf = leafPage
		}

		lb := node.NewBuilderWithOptions(dstBuf, page.PageTypeLeaf, leafOpts)
		lb.SetPageID(pid)
		for i := start; i < end; i++ {
			var k []byte
			if storeMeta {
				k = cbAMACFormatKeyInto(keyArena[i*24:(i+1)*24], i)
				allKeys[i] = k
			} else {
				k = cbAMACFormatKeyInto(keyBuf[:], i)
			}
			if i == start {
				leafMins[l] = bytes.Clone(k)
			}

			if withMixedEntries {
				switch i % 7 {
				case 0:
					// Value-log pointer entry.
					ptrSeq++
					vp := page.ValuePtr{FileID: 7, Offset: ptrSeq * 128, Length: uint32(valSize + 16)}
					v := []byte(fmt.Sprintf("vlog-ptr-value-%08d-%s", i, valBuf[:min(len(valBuf), 32)]))
					reader.vlogValues[vp] = v
					if err := lb.AddLeafEntry(k, nil, node.FlagPointer, vp); err != nil {
						tb.Fatalf("AddLeafEntry ptr(%d): %v", i, err)
					}
					if storeMeta {
						allVals[i] = v
						allFound[i] = true
					}
					continue
				case 1:
					// Tombstone entry.
					if err := lb.AddLeafEntry(k, nil, node.FlagTombstone, page.ValuePtr{}); err != nil {
						tb.Fatalf("AddLeafEntry tomb(%d): %v", i, err)
					}
					if storeMeta {
						allFound[i] = false
					}
					continue
				case 2:
					// Present empty inline value.
					if err := lb.AddLeafEntry(k, nil, node.FlagInline, page.ValuePtr{}); err != nil {
						tb.Fatalf("AddLeafEntry empty(%d): %v", i, err)
					}
					if storeMeta {
						allVals[i] = []byte{}
						allFound[i] = true
					}
					continue
				}
			}

			valBuf[0] = byte('A' + (i % 26))
			valBuf[1] = byte('0' + ((i / 26) % 10))
			if err := lb.AddLeafEntry(k, valBuf, node.FlagInline, page.ValuePtr{}); err != nil {
				tb.Fatalf("AddLeafEntry(%d): %v", i, err)
			}
			if storeMeta {
				allVals[i] = bytes.Clone(valBuf)
				allFound[i] = true
			}
		}
		lb.FinishNoNode()
		if useLeafLog {
			leafRefs[l] = page.LeafLogChildRef(page.LeafLogPtr{
				FileID:           1,
				Offset:           uint64(l * page.PageSize),
				RecordLengthHint: page.PageSize,
			})
		} else {
			if err := p.Write(pid, dstBuf); err != nil {
				tb.Fatalf("Write leaf %d: %v", pid, err)
			}
			leafRefs[l] = page.PageChildRef(pid)
		}
	}

	// Build internal levels bottom-up with realistic fanout (~96 children per internal page).
	internalOpts := node.BuilderOptions{InternalBaseDelta: true}
	const internalFanout = 96
	currRefs := leafRefs
	currMins := leafMins
	internalBuf := make([]byte, page.PageSize)

	for len(currRefs) > 1 {
		levelOpts := internalOpts
		fanout := internalFanout
		if useLeafLog && currRefs[0].Kind == page.ChildRefLeafLog {
			// Leaf-log child refs do not use InternalBaseDelta and are slightly wider.
			levelOpts = node.BuilderOptions{}
			fanout = 64
		}
		nextCount := (len(currRefs) + fanout - 1) / fanout
		nextRefs := make([]page.ChildRef, nextCount)
		nextMins := make([][]byte, nextCount)

		for g := 0; g < nextCount; g++ {
			pid, err := p.Alloc(1)
			if err != nil {
				tb.Fatalf("Alloc internal: %v", err)
			}
			clear(internalBuf)
			ib := node.NewBuilderWithOptions(internalBuf, page.PageTypeInternal, levelOpts)
			ib.SetPageID(pid)
			start := g * fanout
			end := start + fanout
			if end > len(currRefs) {
				end = len(currRefs)
			}
			if nextCount == 1 {
				ib.SetInternalFenceBounds(currMins[0], []byte("amac/z/9999999999/end"))
			}
			nextMins[g] = currMins[start]
			for j := start; j < end; j++ {
				if err := ib.AddInternalChildRef(currMins[j], currRefs[j]); err != nil {
					tb.Fatalf("AddInternalChildRef(g=%d, j=%d): %v", g, j, err)
				}
			}
			ib.FinishNoNode()
			if err := p.Write(pid, internalBuf); err != nil {
				tb.Fatalf("Write internal %d: %v", pid, err)
			}
			nextRefs[g] = page.PageChildRef(pid)
		}
		currRefs = nextRefs
		currMins = nextMins
	}

	var vr ValueLogReader
	if reader != nil {
		vr = reader
	}
	tr := New(p, vr, currRefs[0].Page)
	return p, tr, reader, allKeys, allVals, allFound
}

func TestTreeGetManyAMACEquivalence(t *testing.T) {
	if sz := unsafe.Sizeof(treeGetManyStatStripe{}); sz != 64 {
		t.Fatalf("unsafe.Sizeof(treeGetManyStatStripe{}) = %d, want 64", sz)
	}
	for _, treeKind := range []struct {
		name       string
		useLeafLog bool
		leafPrefix bool
	}{
		{name: "PageTypeLeaf_PrefixCompressed", useLeafLog: false, leafPrefix: true},
		{name: "PageTypeLeaf_Plain", useLeafLog: false, leafPrefix: false},
		{name: "ChildRefLeafLog", useLeafLog: true, leafPrefix: true},
	} {
		t.Run(treeKind.name, func(t *testing.T) {
			p, tr, reader, allKeys, allVals, allFound := cbAMACBuildMultiLevelTreeWithPrefix(t, 4096, 16, 48, treeKind.useLeafLog, true, treeKind.leafPrefix)

			// Build probe batches covering fence-pruned missing, in-range missing,
			// duplicates, tombstones, empty inline, inline, and vlog pointers.
			makeBatch := func(n int) ([][]byte, [][]byte, []bool) {
				keys := make([][]byte, 0, n)
				vals := make([][]byte, 0, n)
				found := make([]bool, 0, n)
				for i := 0; i < n; i++ {
					switch i % 11 {
					case 0:
						keys = append(keys, []byte("aaaa-below-fence"))
						vals = append(vals, nil)
						found = append(found, false)
					case 1:
						keys = append(keys, []byte("zzzz-above-fence"))
						vals = append(vals, nil)
						found = append(found, false)
					case 2:
						keys = append(keys, []byte(fmt.Sprintf("amac/k/%010d/missing", i*7)))
						vals = append(vals, nil)
						found = append(found, false)
					case 3:
						// Duplicate of a present/mixed key.
						idx := (i * 37) % len(allKeys)
						keys = append(keys, allKeys[idx])
						vals = append(vals, allVals[idx])
						found = append(found, allFound[idx])
					default:
						idx := (i * 97) % len(allKeys)
						keys = append(keys, allKeys[idx])
						vals = append(vals, allVals[idx])
						found = append(found, allFound[idx])
					}
				}
				return keys, vals, found
			}

			for _, batchSize := range []int{1, 3, 4, 8, 16, 32, 64, 128, 300} {
				t.Run(fmt.Sprintf("batch_%d", batchSize), func(t *testing.T) {
					keys, wantVals, wantFound := makeBatch(batchSize)
					statsBefore := GetManyReadStatsSnapshot()

					// Verify GetManyView.
					seen := make([]bool, len(keys))
					err := tr.GetManyView(keys, func(i int, key, val []byte, found bool) error {
						if seen[i] {
							return fmt.Errorf("duplicate callback for index %d", i)
						}
						seen[i] = true
						if !bytes.Equal(key, keys[i]) {
							return fmt.Errorf("index %d key mismatch", i)
						}
						if found != wantFound[i] {
							return fmt.Errorf("index %d found=%v want %v", i, found, wantFound[i])
						}
						if wantFound[i] {
							if val == nil || !bytes.Equal(val, wantVals[i]) {
								return fmt.Errorf("index %d val=%q want %q", i, val, wantVals[i])
							}
						} else if val != nil {
							return fmt.Errorf("index %d missing val=%q want nil", i, val)
						}
						return nil
					})
					if err != nil {
						t.Fatalf("GetManyView(batch=%d): %v", batchSize, err)
					}
					for i, ok := range seen {
						if !ok {
							t.Fatalf("GetManyView(batch=%d) missed index %d", batchSize, i)
						}
					}

					// Verify GetManyAppend.
					out := make([][]byte, len(keys))
					for i := range out {
						out[i] = []byte("stale")
					}
					arena := make([]byte, 0, len(keys)*64)
					arena, err = tr.GetManyAppend(keys, out, arena)
					if err != nil {
						t.Fatalf("GetManyAppend(batch=%d): %v", batchSize, err)
					}
					for i := range keys {
						if !wantFound[i] {
							if out[i] != nil {
								t.Fatalf("GetManyAppend[%d] = %q, want nil", i, out[i])
							}
							continue
						}
						if out[i] == nil || !bytes.Equal(out[i], wantVals[i]) {
							t.Fatalf("GetManyAppend[%d] = %q, want %q", i, out[i], wantVals[i])
						}
					}

					if batchSize >= amacMinKeys {
						statsAfter := GetManyReadStatsSnapshot()
						if statsAfter.AMACCallsTotal <= statsBefore.AMACCallsTotal {
							t.Fatalf("batch=%d (%s): expected AMACCallsTotal to advance (before=%d after=%d)",
								batchSize, treeKind.name, statsBefore.AMACCallsTotal, statsAfter.AMACCallsTotal)
						}
					}
				})
			}

			// Verify 0 allocs/op on warm AMAC GetManyView for inline PageTypeLeaf keys.
			if !treeKind.useLeafLog {
				t.Run("warm_amac_zero_allocs", func(t *testing.T) {
					inlineKeys := make([][]byte, 0, 32)
					for i := 0; i < len(allKeys) && len(inlineKeys) < 32; i++ {
						if i%7 >= 3 {
							inlineKeys = append(inlineKeys, allKeys[i])
						}
					}
					// Warm route cache.
					if err := tr.GetManyView(inlineKeys, func(int, []byte, []byte, bool) error { return nil }); err != nil {
						t.Fatalf("warm GetManyView: %v", err)
					}
					allocs := testing.AllocsPerRun(200, func() {
						if err := tr.GetManyView(inlineKeys, func(int, []byte, []byte, bool) error { return nil }); err != nil {
							t.Fatalf("GetManyView: %v", err)
						}
					})
					if allocs != 0 {
						t.Fatalf("warm AMAC GetManyView allocs/op = %v, want 0", allocs)
					}
				})
			}

			// Verify early callback error stops promptly with ZERO leaked leases.
			t.Run("early_callback_error_zero_lease_leak", func(t *testing.T) {
				sentinel := errors.New("stop-early")
				for _, batchSize := range []int{16, 128} {
					keys, _, _ := makeBatch(batchSize)
					calls := 0
					err := tr.GetManyView(keys, func(i int, key, val []byte, found bool) error {
						calls++
						if calls == 3 {
							return sentinel
						}
						return nil
					})
					if !errors.Is(err, sentinel) {
						t.Fatalf("batch=%d err=%v, want sentinel", batchSize, err)
					}
					if calls != 3 {
						t.Fatalf("batch=%d calls=%d, want 3", batchSize, calls)
					}
					if reader != nil && reader.activeLeases.Load() != 0 {
						t.Fatalf("batch=%d leaked %d leaf-log leases on early callback error", batchSize, reader.activeLeases.Load())
					}
				}
			})

			// Verify VerifyOnRead=true bypasses AMAC/cached routes and produces identical results.
			t.Run("verify_on_read_parity", func(t *testing.T) {
				p.SetVerifyOnRead(true)
				defer p.SetVerifyOnRead(false)
				keys, wantVals, wantFound := makeBatch(32)
				out := make([][]byte, len(keys))
				arena, err := tr.GetManyAppend(keys, out, make([]byte, 0, len(keys)*64))
				if err != nil {
					t.Fatalf("VerifyOnRead GetManyAppend: %v", err)
				}
				_ = arena
				for i := range keys {
					if wantFound[i] != (out[i] != nil) || (wantFound[i] && !bytes.Equal(out[i], wantVals[i])) {
						t.Fatalf("VerifyOnRead mismatch at %d", i)
					}
				}
			})

			// Concurrent -race stress across GetManyView & GetManyAppend + route invalidation.
			t.Run("concurrent_race", func(t *testing.T) {
				var wg sync.WaitGroup
				for g := 0; g < 6; g++ {
					wg.Add(1)
					go func(id int) {
						defer wg.Done()
						keys, wantVals, wantFound := makeBatch(32 + (id%3)*48)
						out := make([][]byte, len(keys))
						arena := make([]byte, 0, len(keys)*64)
						for iter := 0; iter < 50; iter++ {
							if (iter+id)%2 == 0 {
								if err := tr.GetManyView(keys, func(i int, key, val []byte, found bool) error {
									if found != wantFound[i] || (found && !bytes.Equal(val, wantVals[i])) {
										return fmt.Errorf("race mismatch at %d", i)
									}
									return nil
								}); err != nil {
									t.Errorf("concurrent GetManyView: %v", err)
									return
								}
							} else {
								var err error
								arena, err = tr.GetManyAppend(keys, out, arena[:0])
								if err != nil {
									t.Errorf("concurrent GetManyAppend: %v", err)
									return
								}
								for i := range keys {
									if wantFound[i] != (out[i] != nil) || (wantFound[i] && !bytes.Equal(out[i], wantVals[i])) {
										t.Errorf("concurrent GetManyAppend mismatch at %d", i)
										return
									}
								}
							}
						}
					}(g)
				}
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := 0; i < 60; i++ {
						if i%15 == 0 {
							p.ClearInternalRouteCache()
						}
					}
				}()
				wg.Wait()
				if reader != nil && reader.activeLeases.Load() != 0 {
					t.Fatalf("leaked %d leaf-log leases after concurrent stress", reader.activeLeases.Load())
				}
			})
		})
	}
}

func TestTreeGetManyAMACVerifyOnReadMidBatch(t *testing.T) {
	for _, treeKind := range []struct {
		name       string
		useLeafLog bool
		leafPrefix bool
	}{
		{name: "PageTypeLeaf_PrefixCompressed", useLeafLog: false, leafPrefix: true},
		{name: "PageTypeLeaf_Plain", useLeafLog: false, leafPrefix: false},
		{name: "ChildRefLeafLog", useLeafLog: true, leafPrefix: true},
	} {
		t.Run(treeKind.name, func(t *testing.T) {
			p, tr, _, allKeys, allVals, allFound := cbAMACBuildMultiLevelTreeWithPrefix(t, 4096, 16, 48, treeKind.useLeafLog, true, treeKind.leafPrefix)

			for _, batchSize := range []int{24, 96} {
				for _, toggleAt := range []int{0, 1, 16} {
					for _, coldRoot := range []bool{false, true} {
						name := fmt.Sprintf("batch_%d_toggle_%d_cold_%v", batchSize, toggleAt, coldRoot)
						t.Run(name, func(t *testing.T) {
							p.SetVerifyOnRead(false)
							defer p.SetVerifyOnRead(false)

							keys := make([][]byte, batchSize)
							wantVals := make([][]byte, batchSize)
							wantFound := make([]bool, batchSize)
							for i := 0; i < batchSize; i++ {
								if i%9 == 0 {
									keys[i] = []byte(fmt.Sprintf("amac/k/%010d/absent", i*13))
									continue
								}
								idx := (i * 41) % len(allKeys)
								keys[i] = allKeys[idx]
								wantVals[i] = allVals[idx]
								wantFound[i] = allFound[idx]
							}

							if coldRoot {
								p.ClearInternalRouteCache()
							} else {
								// Warm root route first.
								if err := tr.GetManyView(keys[:4], func(int, []byte, []byte, bool) error { return nil }); err != nil {
									t.Fatalf("warm GetManyView: %v", err)
								}
							}

							seen := make([]int, batchSize)
							callbacks := 0
							err := tr.GetManyView(keys, func(i int, key, val []byte, found bool) error {
								if callbacks == toggleAt {
									p.SetVerifyOnRead(true)
								}
								callbacks++
								seen[i]++
								if !bytes.Equal(key, keys[i]) {
									return fmt.Errorf("index %d key mismatch", i)
								}
								if found != wantFound[i] {
									return fmt.Errorf("index %d found=%v want %v", i, found, wantFound[i])
								}
								if wantFound[i] {
									if val == nil || !bytes.Equal(val, wantVals[i]) {
										return fmt.Errorf("index %d val=%q want %q", i, val, wantVals[i])
									}
								} else if val != nil {
									return fmt.Errorf("index %d missing val=%q want nil", i, val)
								}
								return nil
							})
							if err != nil {
								t.Fatalf("GetManyView: %v", err)
							}
							if callbacks != batchSize {
								t.Fatalf("callbacks=%d want %d", callbacks, batchSize)
							}
							for i, count := range seen {
								if count != 1 {
									t.Fatalf("index %d seen %d times, want 1", i, count)
								}
							}
						})
					}
				}
			}
		})
	}
}

func BenchmarkTreeGetManyAMAC_1M(b *testing.B) {
	const (
		numKeys     = 1_000_000
		keysPerLeaf = 40 // ~25,000 leaf pages (~100 MiB > 32 MiB L3 cache)
		valSize     = 64
		poolBatches = 4096
	)

	modes := []struct {
		name        string
		disableAMAC bool
	}{
		{name: "scalar", disableAMAC: true},
		{name: "amac", disableAMAC: false},
	}

	for _, kind := range []struct {
		name       string
		useLeafLog bool
		leafPrefix bool
	}{
		{name: "PageTypeLeaf", useLeafLog: false, leafPrefix: true},
		{name: "PageTypeLeaf_Plain", useLeafLog: false, leafPrefix: false},
		{name: "ChildRefLeafLog", useLeafLog: true, leafPrefix: true},
	} {
		b.Run(kind.name, func(b *testing.B) {
			_, tr, _, _, _, _ := cbAMACBuildMultiLevelTreeWithPrefix(b, numKeys, keysPerLeaf, valSize, kind.useLeafLog, false, kind.leafPrefix)

			// Warm internal routes across the tree (2 passes so L0->L1->L2 pointers swizzle)
			// while keeping the 100 MiB leaf layer cold/exceeding L3 cache.
			var warmKey [24]byte
			for pass := 0; pass < 2; pass++ {
				for idx := 0; idx < numKeys; idx += keysPerLeaf * 4 {
					k := cbAMACFormatKeyInto(warmKey[:], idx)
					if _, err := tr.GetUnsafe(k); err != nil {
						b.Fatalf("warm GetUnsafe(%d): %v", idx, err)
					}
				}
			}

			// Pre-generate deterministic random and clustered key pools (zero alloc during bench).
			makeKeyPool := func(batchSize int, clustered bool) [][][]byte {
				numB := poolBatches
				if batchSize >= 128 {
					numB = 1024
				}
				arena := make([]byte, numB*batchSize*24)
				batches := make([][][]byte, numB)
				state := uint64(0x9e3779b97f4a7c15) ^ uint64(batchSize)
				nextRand := func() int {
					state ^= state >> 12
					state ^= state << 25
					state ^= state >> 27
					return int((state * 2685821657736338717) % numKeys)
				}
				off := 0
				for bi := 0; bi < numB; bi++ {
					batch := make([][]byte, batchSize)
					base := nextRand()
					for j := 0; j < batchSize; j++ {
						var idx int
						if clustered {
							idx = (base + (j*3)%128) % numKeys
						} else {
							idx = nextRand()
						}
						batch[j] = cbAMACFormatKeyInto(arena[off:off+24], idx)
						off += 24
					}
					batches[bi] = batch
				}
				return batches
			}

			// 1T random GetManyView across batch sizes 1, 8, 16, 32, 128, 256 (paired scalar vs amac).
			for _, bs := range []int{1, 8, 16, 32, 128, 256} {
				batches := makeKeyPool(bs, false)
				for _, mode := range modes {
					b.Run(fmt.Sprintf("View_random_1T_batch_%d/%s", bs, mode.name), func(b *testing.B) {
						amacDisabledForTest = mode.disableAMAC
						defer func() { amacDisabledForTest = false }()
						b.ReportAllocs()
						b.ResetTimer()
						var sink int
						for i := 0; i < b.N; i++ {
							keys := batches[i%len(batches)]
							if err := tr.GetManyView(keys, func(_ int, _ []byte, val []byte, found bool) error {
								if found && len(val) > 0 {
									sink += int(val[0])
								}
								return nil
							}); err != nil {
								b.Fatalf("GetManyView: %v", err)
							}
						}
						b.ReportMetric(float64(bs)*float64(b.N)/b.Elapsed().Seconds(), "keys/s")
						if sink == -1 {
							b.Fatalf("unreachable")
						}
					})
				}
			}

			// 1T random GetManyAppend at batch sizes 16, 32, 128 (paired scalar vs amac).
			for _, bs := range []int{16, 32, 128} {
				batches := makeKeyPool(bs, false)
				for _, mode := range modes {
					b.Run(fmt.Sprintf("Append_random_1T_batch_%d/%s", bs, mode.name), func(b *testing.B) {
						amacDisabledForTest = mode.disableAMAC
						defer func() { amacDisabledForTest = false }()
						out := make([][]byte, bs)
						arena := make([]byte, 0, bs*(valSize+16))
						b.ReportAllocs()
						b.ResetTimer()
						var sink int
						for i := 0; i < b.N; i++ {
							keys := batches[i%len(batches)]
							var err error
							arena, err = tr.GetManyAppend(keys, out, arena[:0])
							if err != nil {
								b.Fatalf("GetManyAppend: %v", err)
							}
							if len(out[0]) > 0 {
								sink += int(out[0][0])
							}
						}
						b.ReportMetric(float64(bs)*float64(b.N)/b.Elapsed().Seconds(), "keys/s")
						if sink == -1 {
							b.Fatalf("unreachable")
						}
					})
				}
			}

			// 1T clustered GetManyView at batch sizes 32, 128 (paired scalar vs amac).
			for _, bs := range []int{32, 128} {
				batches := makeKeyPool(bs, true)
				for _, mode := range modes {
					b.Run(fmt.Sprintf("View_clustered_1T_batch_%d/%s", bs, mode.name), func(b *testing.B) {
						amacDisabledForTest = mode.disableAMAC
						defer func() { amacDisabledForTest = false }()
						b.ReportAllocs()
						b.ResetTimer()
						var sink int
						for i := 0; i < b.N; i++ {
							keys := batches[i%len(batches)]
							if err := tr.GetManyView(keys, func(_ int, _ []byte, val []byte, found bool) error {
								if found && len(val) > 0 {
									sink += int(val[0])
								}
								return nil
							}); err != nil {
								b.Fatalf("GetManyView: %v", err)
							}
						}
						b.ReportMetric(float64(bs)*float64(b.N)/b.Elapsed().Seconds(), "keys/s")
						if sink == -1 {
							b.Fatalf("unreachable")
						}
					})
				}
			}

			// Parallel random GetManyView at batch sizes 16, 32 (paired scalar vs amac).
			procs := runtime.GOMAXPROCS(0)
			for _, bs := range []int{16, 32} {
				batches := makeKeyPool(bs, false)
				for _, mode := range modes {
					b.Run(fmt.Sprintf("View_random_%dT_batch_%d/%s", procs, bs, mode.name), func(b *testing.B) {
						amacDisabledForTest = mode.disableAMAC
						defer func() { amacDisabledForTest = false }()
						var seq atomic.Uint64
						b.ReportAllocs()
						b.ResetTimer()
						b.RunParallel(func(pb *testing.PB) {
							idx := int(seq.Add(1) * 97)
							var sink int
							for pb.Next() {
								keys := batches[idx%len(batches)]
								idx++
								if err := tr.GetManyView(keys, func(_ int, _ []byte, val []byte, found bool) error {
									if found && len(val) > 0 {
										sink += int(val[0])
									}
									return nil
								}); err != nil {
									b.Errorf("GetManyView: %v", err)
									return
								}
							}
							if sink == -1 {
								b.Errorf("unreachable")
							}
						})
						b.ReportMetric(float64(bs)*float64(b.N)/b.Elapsed().Seconds(), "keys/s")
					})
				}
			}
		})
	}
}
