package query

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"
	"unicode/utf8"
	"unsafe"
	"weak"

	"treedb.dev/collections"
)

const (
	dictTrigramMinEntries     = 2048
	dictTrigramMinArenaBytes  = 8192
	dictTrigramBlockShift     = 6 // 64 dictionary codes per micro-block
	dictTrigramBlockSize      = 1 << dictTrigramBlockShift
	dictTrigramMaxBlocks      = math.MaxUint16
	dictTrigramMaxQueryGrams  = 8
	dictTrigramCacheShards    = 16
	dictTrigramMaxCacheBytes  = 64 << 20
	dictTrigramMaxBuildPairs  = 4 << 20 // 32 MiB max transient pairs slice
	dictTrigramMaxBuilds      = 2
	dictTrigramMaxSeenPerShrd = 4096
)

// dictTrigramAutoBuildEnabled gates foreground 2nd-touch trigram skip-index
// construction. Disabled by default after ClickBench 192c Q20-Q23 showed
// synchronous straggler builds (dictTrigramMaxBuilds=2 stalling 190 cores) and
// 64 MiB cache thrashing adding +340 ms hot_min; see issue #2001.
var (
	dictTrigramAutoBuildEnabled atomic.Bool
	dictTrigramBuildsInFlight   atomic.Int32
)

type dictTrigramKey struct {
	arenaPtr uintptr
	arenaLen int
	dictLen  int
	sampleFP uint64
}

type dictTrigramIndex struct {
	weakArena   weak.Pointer[byte]
	arenaPtr    uintptr
	numBlocks   int
	dictLen     int
	trigramKeys []uint32 // sorted ascending 24-bit ASCII-lowercased trigrams
	offsets     []uint32 // len == len(trigramKeys)+1
	blocks      []uint16 // ascending block IDs per trigram posting
	memBytes    int64
}

type dictTrigramShard struct {
	mu      sync.Mutex
	seen    map[dictTrigramKey]struct{}
	entries map[dictTrigramKey]*dictTrigramIndex
	order   []dictTrigramKey
}

type dictTrigramCache struct {
	shards     [dictTrigramCacheShards]dictTrigramShard
	totalBytes atomic.Int64
}

var globalDictTrigramCache dictTrigramCache

func init() {
	for i := range globalDictTrigramCache.shards {
		globalDictTrigramCache.shards[i].seen = make(map[dictTrigramKey]struct{})
		globalDictTrigramCache.shards[i].entries = make(map[dictTrigramKey]*dictTrigramIndex)
	}
}

func dictTrigramLowerASCII(b byte) byte {
	if b >= 'A' && b <= 'Z' {
		return b + ('a' - 'A')
	}
	return b
}

func packTrigram(b0, b1, b2 byte) uint32 {
	return uint32(dictTrigramLowerASCII(b0))<<16 | uint32(dictTrigramLowerASCII(b1))<<8 | uint32(dictTrigramLowerASCII(b2))
}

func dictTrigramSampleFP(arena []byte, offs []uint32) uint64 {
	var h uint64 = 14695981039346656037
	mix := func(v uint64) {
		h ^= v
		h *= 1099511628211
	}
	n := len(arena)
	mix(uint64(n))
	mix(uint64(len(offs)))
	if n >= 8 {
		mix(binary.LittleEndian.Uint64(arena[:8]))
		mix(binary.LittleEndian.Uint64(arena[n/2-4 : n/2+4]))
		mix(binary.LittleEndian.Uint64(arena[n-8:]))
	}
	if len(offs) >= 4 {
		mix(uint64(offs[1]))
		mix(uint64(offs[len(offs)/2]))
		mix(uint64(offs[len(offs)-1]))
	}
	return h
}

func makeDictTrigramKey(arena []byte, offs []uint32, dictLen int) dictTrigramKey {
	return dictTrigramKey{
		arenaPtr: uintptr(unsafe.Pointer(&arena[0])),
		arenaLen: len(arena),
		dictLen:  dictLen,
		sampleFP: dictTrigramSampleFP(arena, offs),
	}
}

func (c *dictTrigramCache) shardFor(k dictTrigramKey) *dictTrigramShard {
	h := uint64(k.arenaPtr) ^ k.sampleFP
	h ^= h >> 33
	return &c.shards[h&(dictTrigramCacheShards-1)]
}

// getOrBuild returns the cached trigram index for an immutable dictionary on
// 2nd+ touch, or nil on 1st touch (avoiding build cost for 1-off cold queries).
// When curMem != nil && maxMem > 0, transient build allocations are reserved
// against the caller's query memory budget and never negative-cached on denial.
func (c *dictTrigramCache) getOrBuild(arena []byte, offs []uint32, dictLen int, curMem *atomic.Int64, maxMem int64) *dictTrigramIndex {
	if len(arena) < dictTrigramMinArenaBytes || dictLen < dictTrigramMinEntries || len(offs) != dictLen+1 {
		return nil
	}
	numBlocks := (dictLen + dictTrigramBlockSize - 1) >> dictTrigramBlockShift
	if numBlocks > dictTrigramMaxBlocks {
		return nil
	}
	basePtr := &arena[0]
	key := makeDictTrigramKey(arena, offs, dictLen)
	sh := c.shardFor(key)

	sh.mu.Lock()
	if ent, ok := sh.entries[key]; ok {
		if ent.weakArena.Value() == basePtr {
			sh.mu.Unlock()
			if ent.numBlocks == 0 {
				return nil // negative-cached permanent build-limit failure
			}
			return ent
		}
		// Stale GC'd entry whose address was reused: drop it, its FIFO slot, and admission state.
		delete(sh.entries, key)
		delete(sh.seen, key)
		sh.removeOrderKeyLocked(key)
		c.totalBytes.Add(-ent.memBytes)
	}
	if _, seen := sh.seen[key]; !seen {
		if len(sh.seen) >= dictTrigramMaxSeenPerShrd {
			clear(sh.seen)
		}
		sh.seen[key] = struct{}{}
		sh.mu.Unlock()
		return nil
	}
	sh.mu.Unlock()

	if dictTrigramBuildsInFlight.Add(1) > dictTrigramMaxBuilds {
		dictTrigramBuildsInFlight.Add(-1)
		return nil
	}
	idx, permanentFail := buildDictTrigramIndex(arena, offs, dictLen, basePtr, curMem, maxMem)
	dictTrigramBuildsInFlight.Add(-1)
	if idx == nil {
		if !permanentFail {
			// Transient query memory-budget denial: fall back to the existing
			// scan without negative-caching the dictionary for other queries.
			return nil
		}
		// Negative-cache deterministic build failure so repeated LIKE queries
		// on an oversized immutable dictionary skip rebuilding until GC drops
		// the arena. Account metadata bytes and enforce shard/global eviction.
		const rejMetaBytes = int64(unsafe.Sizeof(dictTrigramIndex{})) + 256
		rej := &dictTrigramIndex{
			weakArena: weak.Make(basePtr),
			arenaPtr:  uintptr(unsafe.Pointer(basePtr)),
			memBytes:  rejMetaBytes,
		}
		sh.mu.Lock()
		if existing, ok := sh.entries[key]; ok && existing.weakArena.Value() == basePtr {
			sh.mu.Unlock()
			if existing.numBlocks == 0 {
				return nil
			}
			return existing
		}
		if old, ok := sh.entries[key]; ok {
			sh.removeOrderKeyLocked(key)
			c.totalBytes.Add(-old.memBytes)
		}
		sh.entries[key] = rej
		sh.order = append(sh.order, key)
		total := c.totalBytes.Add(rej.memBytes)
		c.evictShardLocked(sh, &total, key)
		sh.mu.Unlock()
		if total > dictTrigramMaxCacheBytes {
			c.evictOverflow()
		}
		return nil
	}

	sh.mu.Lock()
	if existing, ok := sh.entries[key]; ok && existing.weakArena.Value() == basePtr {
		sh.mu.Unlock()
		return existing
	}
	if old, ok := sh.entries[key]; ok {
		sh.removeOrderKeyLocked(key)
		c.totalBytes.Add(-old.memBytes)
	}
	sh.entries[key] = idx
	sh.order = append(sh.order, key)
	total := c.totalBytes.Add(idx.memBytes)
	// Opportunistically evict GC'd / older entries locally (protecting the
	// just-inserted key), then sweep other shards if still over budget.
	c.evictShardLocked(sh, &total, key)
	sh.mu.Unlock()
	if total > dictTrigramMaxCacheBytes {
		c.evictOverflow()
	}
	return idx
}

func (c *dictTrigramCache) evictShardLocked(sh *dictTrigramShard, total *int64, protectKey dictTrigramKey) {
	if *total <= dictTrigramMaxCacheBytes && len(sh.entries) <= dictTrigramMaxSeenPerShrd {
		return
	}
	kept := sh.order[:0]
	for _, okKey := range sh.order {
		ent, exists := sh.entries[okKey]
		if !exists {
			continue
		}
		if okKey != protectKey && ent.weakArena.Value() == nil {
			delete(sh.entries, okKey)
			delete(sh.seen, okKey)
			*total = c.totalBytes.Add(-ent.memBytes)
			continue
		}
		kept = append(kept, okKey)
	}
	sh.order = kept
	remaining := sh.order[:0]
	for _, evKey := range sh.order {
		if (*total > dictTrigramMaxCacheBytes || len(sh.entries) > dictTrigramMaxSeenPerShrd) && evKey != protectKey {
			if ent, exists := sh.entries[evKey]; exists {
				delete(sh.entries, evKey)
				delete(sh.seen, evKey)
				*total = c.totalBytes.Add(-ent.memBytes)
				continue
			}
		}
		remaining = append(remaining, evKey)
	}
	sh.order = remaining
}

func (sh *dictTrigramShard) removeOrderKeyLocked(k dictTrigramKey) {
	kept := sh.order[:0]
	for _, existing := range sh.order {
		if existing != k {
			kept = append(kept, existing)
		}
	}
	sh.order = kept
}

func (c *dictTrigramCache) evictOverflow() {
	for i := range c.shards {
		if c.totalBytes.Load() <= dictTrigramMaxCacheBytes {
			return
		}
		sh := &c.shards[i]
		sh.mu.Lock()
		kept := sh.order[:0]
		for _, okKey := range sh.order {
			ent, exists := sh.entries[okKey]
			if !exists {
				continue
			}
			if ent.weakArena.Value() == nil {
				delete(sh.entries, okKey)
				delete(sh.seen, okKey)
				c.totalBytes.Add(-ent.memBytes)
				continue
			}
			kept = append(kept, okKey)
		}
		sh.order = kept
		for c.totalBytes.Load() > dictTrigramMaxCacheBytes && len(sh.order) > 0 {
			evKey := sh.order[0]
			sh.order = sh.order[1:]
			if ent, exists := sh.entries[evKey]; exists {
				delete(sh.entries, evKey)
				delete(sh.seen, evKey)
				c.totalBytes.Add(-ent.memBytes)
			}
		}
		sh.mu.Unlock()
	}
}

type dictTrigramBuildBudget struct {
	cur  *atomic.Int64
	max  int64
	held int64
}

func (b *dictTrigramBuildBudget) reserve(delta int64) bool {
	if delta <= 0 || b.cur == nil || b.max <= 0 {
		return true
	}
	if !tryReserveAtomicMem(b.cur, nil, delta, b.max) {
		return false
	}
	b.held += delta
	return true
}

func (b *dictTrigramBuildBudget) releaseAll() {
	if b.held > 0 && b.cur != nil {
		b.cur.Add(-b.held)
		b.held = 0
	}
}

func buildDictTrigramIndex(arena []byte, offs []uint32, dictLen int, basePtr *byte, curMem *atomic.Int64, maxMem int64) (*dictTrigramIndex, bool) {
	numBlocks := (dictLen + dictTrigramBlockSize - 1) >> dictTrigramBlockShift
	if numBlocks <= 0 || numBlocks > dictTrigramMaxBlocks {
		return nil, true
	}
	budget := dictTrigramBuildBudget{cur: curMem, max: maxMem}
	defer budget.releaseAll()
	// Collect deduplicated (trigram<<16)|blockID pairs per block using a
	// compact sort-and-dedup per block with a bounded pre-allocation cap so
	// huge dictionaries never trigger an unbounded transient spike.
	initCap := dictLen * 4
	if initCap > len(arena) {
		initCap = len(arena)
	}
	if initCap > 65536 {
		initCap = 65536
	}
	if !budget.reserve(int64(initCap) * 8) {
		return nil, false
	}
	pairs := make([]uint64, 0, initCap)
	pairsReserved := int64(cap(pairs)) * 8
	var blockBuf []uint32
	var blockReserved int64
	for b := 0; b < numBlocks; b++ {
		start := b << dictTrigramBlockShift
		end := start + dictTrigramBlockSize
		if end > dictLen {
			end = dictLen
		}
		blockBuf = blockBuf[:0]
		for code := start; code < end; code++ {
			lo, hi := offs[code], offs[code+1]
			if hi <= lo || int(hi) > len(arena) || hi-lo < 3 {
				continue
			}
			s := arena[lo:hi]
			for i := 0; i+2 < len(s); i++ {
				if len(blockBuf) >= dictTrigramMaxBuildPairs {
					return nil, true
				}
				if len(blockBuf) == cap(blockBuf) {
					nextCap := cap(blockBuf) * 2
					if nextCap < 256 {
						nextCap = 256
					}
					if nextCap > dictTrigramMaxBuildPairs {
						nextCap = dictTrigramMaxBuildPairs
					}
					need := int64(nextCap)*4 - blockReserved
					if !budget.reserve(need) {
						return nil, false
					}
					blockReserved += need
					grown := make([]uint32, len(blockBuf), nextCap)
					copy(grown, blockBuf)
					blockBuf = grown
				}
				blockBuf = append(blockBuf, packTrigram(s[i], s[i+1], s[i+2]))
			}
		}
		if len(blockBuf) == 0 {
			continue
		}
		slices.Sort(blockBuf)
		prev := ^uint32(0)
		bID := uint64(b)
		for _, tg := range blockBuf {
			if tg != prev {
				prev = tg
				if len(pairs) >= dictTrigramMaxBuildPairs {
					return nil, true
				}
				if len(pairs) == cap(pairs) {
					nextCap := cap(pairs) * 2
					if nextCap > dictTrigramMaxBuildPairs {
						nextCap = dictTrigramMaxBuildPairs
					}
					need := int64(nextCap)*8 - pairsReserved
					if !budget.reserve(need) {
						return nil, false
					}
					pairsReserved += need
					grown := make([]uint64, len(pairs), nextCap)
					copy(grown, pairs)
					pairs = grown
				}
				pairs = append(pairs, (uint64(tg)<<16)|bID)
			}
		}
	}
	if len(pairs) == 0 {
		return nil, true
	}
	slices.Sort(pairs)

	// Count unique trigrams.
	unique := 1
	prevTG := uint32(pairs[0] >> 16)
	for _, pr := range pairs[1:] {
		tg := uint32(pr >> 16)
		if tg != prevTG {
			unique++
			prevTG = tg
		}
	}
	outBytes := int64(unique)*4 + int64(unique+1)*4 + int64(len(pairs))*2
	if !budget.reserve(outBytes) {
		return nil, false
	}
	keys := make([]uint32, unique)
	offsets := make([]uint32, unique+1)
	blocks := make([]uint16, len(pairs))
	ki := 0
	prevTG = uint32(pairs[0] >> 16)
	keys[0] = prevTG
	offsets[0] = 0
	for i, pr := range pairs {
		tg := uint32(pr >> 16)
		if tg != prevTG {
			ki++
			prevTG = tg
			keys[ki] = tg
			offsets[ki] = uint32(i)
		}
		blocks[i] = uint16(pr)
	}
	offsets[unique] = uint32(len(pairs))
	memBytes := int64(len(keys))*4 + int64(len(offsets))*4 + int64(len(blocks))*2 + int64(unsafe.Sizeof(dictTrigramIndex{}))
	return &dictTrigramIndex{
		weakArena:   weak.Make(basePtr),
		arenaPtr:    uintptr(unsafe.Pointer(basePtr)),
		numBlocks:   numBlocks,
		dictLen:     dictLen,
		trigramKeys: keys,
		offsets:     offsets,
		blocks:      blocks,
		memBytes:    memBytes,
	}, false
}

func (idx *dictTrigramIndex) posting(tg uint32) ([]uint16, bool) {
	pos, found := slices.BinarySearch(idx.trigramKeys, tg)
	if !found {
		return nil, false
	}
	return idx.blocks[idx.offsets[pos]:idx.offsets[pos+1]], true
}

func dictTrigramSoundByte(b byte, caseInsensitive, allASCII, validUTF8 bool) bool {
	if caseInsensitive {
		if allASCII {
			// Reject non-ASCII pattern bytes (e.g. 'K', 'İ') even on an
			// ASCII-only dictionary because matchSQLLike folds them to ASCII.
			return b < 0x80
		}
		// Under Go's unicode.ToLower, U+0130 ('İ') folds to 'i' and U+212A ('K')
		// folds to 'k'. Reject non-ASCII bytes and {i,I,k,K} when dictionary
		// entries may contain non-ASCII UTF-8.
		return b < 0x80 && b != 'i' && b != 'I' && b != 'k' && b != 'K'
	}
	if allASCII || validUTF8 {
		return true
	}
	// matchSQLLike decodes invalid UTF-8 bytes as utf8.RuneError; restrict to
	// 7-bit ASCII when validity is unknown so distinct invalid bytes cannot diverge.
	return b < 0x80
}

func extractLiteralTrigrams(src []byte, isPattern, caseInsensitive, allASCII, validUTF8 bool, out []uint32) []uint32 {
	if !caseInsensitive && !utf8.Valid(src) {
		allASCII = false
		validUTF8 = false
	}
	out = out[:0]
	runStart := 0
	flush := func(end int) {
		for i := runStart; i+2 < end && len(out) < dictTrigramMaxQueryGrams; i++ {
			tg := packTrigram(src[i], src[i+1], src[i+2])
			if !slices.Contains(out, tg) {
				out = append(out, tg)
			}
		}
	}
	for i := 0; i < len(src) && len(out) < dictTrigramMaxQueryGrams; i++ {
		b := src[i]
		if (isPattern && (b == '%' || b == '_')) || !dictTrigramSoundByte(b, caseInsensitive, allASCII, validUTF8) {
			flush(i)
			runStart = i + 1
		}
	}
	if len(out) < dictTrigramMaxQueryGrams {
		flush(len(src))
	}
	return out
}

func (idx *dictTrigramIndex) intersectTrigrams(grams []uint32, dst []uint64) bool {
	numWords := len(dst)
	if len(grams) == 0 {
		return false
	}
	// Start from the first posting; if any trigram is absent, intersection is empty.
	first, ok := idx.posting(grams[0])
	if !ok {
		clear(dst)
		return true
	}
	clear(dst)
	for _, b := range first {
		dst[b>>6] |= uint64(1) << (b & 63)
	}
	if len(grams) == 1 {
		return true
	}
	var curBuf [1024]uint64
	cur := curBuf[:numWords]
	for _, tg := range grams[1:] {
		post, found := idx.posting(tg)
		if !found {
			clear(dst)
			return true
		}
		clear(cur)
		for _, b := range post {
			cur[b>>6] |= uint64(1) << (b & 63)
		}
		anySet := false
		for w := 0; w < numWords; w++ {
			dst[w] &= cur[w]
			if dst[w] != 0 {
				anySet = true
			}
		}
		if !anySet {
			return true
		}
	}
	return true
}

func dictLikeBytePrefilterSound(col *collections.ProjectedColumnSlice, p *columnarFastPred) bool {
	if p.caseInsensitive || p.likeFast != likeFastGeneral || len(p.prefilterLiteral) < 2 {
		return false
	}
	return utf8.Valid(p.prefilterLiteral) && (col.DictAllASCII || col.DictValidUTF8 || !bytes.ContainsRune(p.prefilterLiteral, utf8.RuneError))
}

// tryBuildDictPredLUTWithTrigram attempts to accelerate buildDictPredLUT for
// immutable high-cardinality dictionary LIKE/ILIKE/multi-LIKE predicates via
// the 2nd-touch weak.Pointer-cached 24-bit trigram block skip index.
func tryBuildDictPredLUTWithTrigram(col *collections.ProjectedColumnSlice, p *columnarFastPred, lut []uint8, dictLen int, curMem *atomic.Int64, maxMem int64) (int, bool) {
	if !dictTrigramAutoBuildEnabled.Load() {
		return 0, false
	}
	if !col.DictImmutable || dictLen < dictTrigramMinEntries || len(col.DictArena) < dictTrigramMinArenaBytes || len(col.DictOffsets) != dictLen+1 {
		return 0, false
	}
	if p.kind != colPredDictLike && p.kind != colPredDictMultiLike {
		return 0, false
	}
	if p.kind == colPredDictLike && p.likeFast == likeFastMatchAll {
		return 0, false
	}
	// Extract and verify trigram eligibility BEFORE touching/warming the cache
	// so short/ineligible patterns (e.g. LIKE '%ab%') never trigger a build.
	var gramsBuf [dictTrigramMaxQueryGrams]uint32
	var singleGrams []uint32
	switch p.kind {
	case colPredDictLike:
		var src []byte
		isPat := false
		if !p.caseInsensitive && (p.likeFast == likeFastExact || p.likeFast == likeFastPrefix || p.likeFast == likeFastSuffix || p.likeFast == likeFastContains) {
			src = p.likeNeedle
		} else {
			src = p.likePattern
			isPat = true
		}
		singleGrams = extractLiteralTrigrams(src, isPat, p.caseInsensitive, col.DictAllASCII, col.DictValidUTF8, gramsBuf[:0])
		if len(singleGrams) == 0 {
			return 0, false
		}
	case colPredDictMultiLike:
		if len(p.acNeedles) == 0 {
			return 0, false
		}
		for _, needle := range p.acNeedles {
			g := extractLiteralTrigrams(needle, false, false, col.DictAllASCII, col.DictValidUTF8, gramsBuf[:0])
			if len(g) == 0 {
				return 0, false
			}
		}
	}

	idx := globalDictTrigramCache.getOrBuild(col.DictArena, col.DictOffsets, dictLen, curMem, maxMem)
	if idx == nil {
		return 0, false
	}
	numWords := (idx.numBlocks + 63) >> 6
	var maskBuf [1024]uint64
	mask := maskBuf[:numWords]

	switch p.kind {
	case colPredDictLike:
		if !idx.intersectTrigrams(singleGrams, mask) {
			return 0, false
		}
	case colPredDictMultiLike:
		var needleBuf [1024]uint64
		needleMask := needleBuf[:numWords]
		clear(mask)
		for _, needle := range p.acNeedles {
			grams := extractLiteralTrigrams(needle, false, false, col.DictAllASCII, col.DictValidUTF8, gramsBuf[:0])
			if len(grams) == 0 {
				return 0, false
			}
			if !idx.intersectTrigrams(grams, needleMask) {
				return 0, false
			}
			for w := 0; w < numWords; w++ {
				mask[w] |= needleMask[w]
			}
		}
	}

	// Evaluate only candidate blocks; skipped blocks are guaranteed non-matching
	// for the positive pattern (0 when !negated, 1 when negated).
	// If too many blocks remain active for a SIMD-eligible positive/negative
	// literal scan (including general LIKE with a contiguous prefilter), hand
	// back to the contiguous SIMD loop to avoid regression.
	simdEligible := (p.kind == colPredDictLike && !p.caseInsensitive && (p.likeFast == likeFastContains || dictLikeBytePrefilterSound(col, p))) || p.kind == colPredDictMultiLike
	if simdEligible {
		candBlocks := 0
		for w := 0; w < numWords; w++ {
			candBlocks += bits.OnesCount64(mask[w])
		}
		if candBlocks > idx.numBlocks/8 {
			return 0, false
		}
	}
	arena := col.DictArena
	offs := col.DictOffsets
	hits := 0
	for b := 0; b < idx.numBlocks; b++ {
		start := b << dictTrigramBlockShift
		end := start + dictTrigramBlockSize
		if end > dictLen {
			end = dictLen
		}
		if mask[b>>6]&(uint64(1)<<(b&63)) == 0 {
			if p.negated {
				for code := start; code < end; code++ {
					lut[code] = 1
				}
				hits += end - start
			} else {
				clear(lut[start:end])
			}
			continue
		}
		if p.kind == colPredDictMultiLike {
			if p.ac != nil && len(p.ac.nodes) > 0 {
				nodes := p.ac.nodes
				for code := start; code < end; code++ {
					entry := arena[offs[code]:offs[code+1]]
					state := int32(0)
					m := nodes[0].match
					for i := 0; i < len(entry) && !m; i++ {
						state = nodes[state].next[entry[i]]
						if nodes[state].match {
							m = true
						}
					}
					if p.negated {
						m = !m
					}
					if m {
						lut[code] = 1
						hits++
					} else {
						lut[code] = 0
					}
				}
			} else {
				for code := start; code < end; code++ {
					entry := arena[offs[code]:offs[code+1]]
					m := false
					for _, needle := range p.acNeedles {
						if bytes.Contains(entry, needle) {
							m = true
							break
						}
					}
					if p.negated {
						m = !m
					}
					if m {
						lut[code] = 1
						hits++
					} else {
						lut[code] = 0
					}
				}
			}
		} else {
			for code := start; code < end; code++ {
				if evalDictLikeEntry(arena[offs[code]:offs[code+1]], p) {
					lut[code] = 1
					hits++
				} else {
					lut[code] = 0
				}
			}
		}
	}
	return hits, true
}
