package memtable

import (
	"bytes"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"strings"
	"testing"
	"unsafe"

	btree "treedb.dev/internal/cowbtree"
	"treedb.dev/internal/node"
)

func TestW26_StructSizesUnchanged(t *testing.T) {
	if unsafe.Sizeof(uintptr(0)) != 8 {
		t.Skip("64-bit struct size assertions")
	}
	if got := unsafe.Sizeof(cowBulkRun{}); got != 96 {
		t.Fatalf("sizeof(cowBulkRun) = %d, want 96", got)
	}
	if got := unsafe.Sizeof(cowDeltaL1{}); got != 56 {
		t.Fatalf("sizeof(cowDeltaL1) = %d, want 56", got)
	}
	if got := unsafe.Sizeof(cowDeltaChunk{}); got != 48 {
		t.Fatalf("sizeof(cowDeltaChunk) = %d, want 48", got)
	}
	if got := unsafe.Sizeof(COWPrebuiltBulk{}); got != 120 {
		t.Fatalf("sizeof(COWPrebuiltBulk) = %d, want 120", got)
	}
}

func TestW26_CowCommonPrefixLen(t *testing.T) {
	refLCP := func(a, b string) int {
		n := len(a)
		if len(b) < n {
			n = len(b)
		}
		i := 0
		for i < n && a[i] == b[i] {
			i++
		}
		return i
	}

	lengths := []int{0, 1, 2, 7, 8, 9, 15, 16, 17, 23, 24, 31, 32, 64}
	for _, n := range lengths {
		base := strings.Repeat("p", n)
		if got := cowCommonPrefixLen(base, base); got != n {
			t.Fatalf("identical n=%d: got %d", n, got)
		}
		if got := cowCommonPrefixLen(base, base+"x"); got != n {
			t.Fatalf("strict prefix n=%d: got %d", n, got)
		}
		if got := cowCommonPrefixLen(base+"x", base); got != n {
			t.Fatalf("strict prefix rev n=%d: got %d", n, got)
		}
		for pos := 0; pos < n; pos++ {
			b := []byte(base)
			b[pos] ^= 0x01
			bs := string(b)
			if got, want := cowCommonPrefixLen(base, bs), refLCP(base, bs); got != want {
				t.Fatalf("n=%d pos=%d: got %d want %d", n, pos, got, want)
			}
		}
	}

	// NUL and high bytes at every position inside an 8-byte word.
	for pos := 0; pos < 10; pos++ {
		a := make([]byte, 12)
		b := make([]byte, 12)
		a[pos] = 0x00
		b[pos] = 0xff
		if got, want := cowCommonPrefixLen(string(a), string(b)), pos; got != want {
			t.Fatalf("nul/ff pos=%d: got %d want %d", pos, got, want)
		}
	}

	// Clamp above math.MaxUint16.
	long := strings.Repeat("z", math.MaxUint16+500)
	if got := cowCommonPrefixLen(long+"a", long+"b"); got != math.MaxUint16+500 {
		t.Fatalf("long lcp = %d, want %d", got, math.MaxUint16+500)
	}
	if got := cowSharedPrefixU16(long+"a", long+"b"); got != math.MaxUint16 {
		t.Fatalf("sharedPrefix clamp = %d, want %d", got, math.MaxUint16)
	}
}

func TestW26_CowDeltaFindSkipParity(t *testing.T) {
	// Empty slice parity.
	if idx, ok := cowDeltaFindSkip(nil, []byte("abc"), 2); idx != 0 || ok {
		t.Fatalf("empty: got (%d,%v), want (0,false)", idx, ok)
	}

	suffixes := []string{
		"",
		"\x00",
		"\x00\x00",
		"\x00\x00\x00\x00\x00\x00\x00",
		"\x00\x00\x00\x00\x00\x00\x00\x00",
		"\x00\x00\x00\x00\x00\x00\x00\x01",
		"\x01",
		"a",
		"a\x00",
		"a\x00\x00\x00\x00\x00\x00\x00",
		"a\x00\x00\x00\x00\x00\x00\x00\x00",
		"a\x00\x00\x00\x00\x00\x00\x00\x01",
		"a\x00\x00\x00\x00\x00\x00\x00\x02",
		"a\x01",
		"abcdefg",
		"abcdefgh",
		"abcdefgh\x00",
		"abcdefgh\x00\x01",
		"abcdefghi",
		"abcdefgh\xff",
		"b",
		"prefix1234567890_a",
		"prefix1234567890_b",
		"prefix1234567890_b\x00",
		"\xff",
		"\xff\xff\xff\xff\xff\xff\xff\xff",
		"\xff\xff\xff\xff\xff\xff\xff\xff\x00",
		"\xff\xff\xff\xff\xff\xff\xff\xff\x01",
	}
	sort.Strings(suffixes)

	missingSuffixes := []string{
		"\x00\x00\x00",
		"\x00\x00\x00\x00\x00\x00\x00\x02",
		"a\x00\x00",
		"a\x00\x00\x00\x00\x00\x00\x00\x00\x00",
		"a\x00\x00\x00\x00\x00\x00\x00\x01\x00",
		"a\x00\x00\x00\x00\x00\x00\x00\x03",
		"abcdef",
		"abcdefgh\x00\x00",
		"abcdefgh\x00\x02",
		"abcdefghj",
		"prefix1234567890_a\x00",
		"prefix1234567890_c",
		"z",
		"\xff\x00",
		"\xff\xff\xff\xff\xff\xff\xff\xff\x02",
	}

	prefixLens := []int{0, 1, 7, 8, 9, 15, 16, 32, math.MaxUint16, math.MaxUint16 + 17}
	for _, pLen := range prefixLens {
		prefix := strings.Repeat("K", pLen)
		delta := make([]cowDeltaEntry, len(suffixes))
		for i, s := range suffixes {
			delta[i] = cowDeltaEntry{key: prefix + s, value: cowEmptyInlineValue}
		}
		skip := int(cowSharedPrefixU16(delta[0].key, delta[len(delta)-1].key))

		checkProbe := func(probe []byte, s int) {
			wi, wok := cowDeltaFind(delta, probe)
			gi, gok := cowDeltaFindSkip(delta, probe, s)
			if gi != wi || gok != wok {
				t.Fatalf("pLen=%d skip=%d probeLen=%d: got (%d,%v) want (%d,%v)",
					pLen, s, len(probe), gi, gok, wi, wok)
			}
		}

		// Present keys with full skip and skip==0.
		for _, e := range delta {
			kb := []byte(e.key)
			checkProbe(kb, skip)
			checkProbe(kb, 0)
			if skip > 1 {
				checkProbe(kb, skip-1)
			}
		}
		// Missing keys sharing prefix.
		for _, s := range missingSuffixes {
			checkProbe([]byte(prefix+s), skip)
		}
		// Keys shorter than skip must fall back cleanly to cowDeltaFind.
		checkProbe(nil, skip)
		checkProbe([]byte{}, skip)
		if pLen > 0 {
			checkProbe([]byte("K"), skip)
			checkProbe([]byte(prefix[:pLen-1]), skip)
		}
		if skip > 0 {
			checkProbe([]byte(prefix[:skip-1]), skip)
		}
		// Single-entry delta with identical minKey/maxKey.
		single := delta[len(delta)/2 : len(delta)/2+1]
		singleSkip := int(cowSharedPrefixU16(single[0].key, single[0].key))
		if gi, gok := cowDeltaFindSkip(single, []byte(single[0].key), singleSkip); gi != 0 || !gok {
			t.Fatalf("single hit pLen=%d: got (%d,%v)", pLen, gi, gok)
		}
		if singleSkip > 0 {
			short := []byte(single[0].key[:singleSkip-1])
			wi, wok := cowDeltaFind(single, short)
			gi, gok := cowDeltaFindSkip(single, short, singleSkip)
			if gi != wi || gok != wok {
				t.Fatalf("single short pLen=%d: got (%d,%v) want (%d,%v)", pLen, gi, gok, wi, wok)
			}
		}
	}

	// Deterministic random parity suite with NUL bytes and long shared prefixes.
	rng := rand.New(rand.NewSource(2601828))
	alphabet := []byte{0x00, 0x01, 'a', 'b', 'm', 'z', 0xfe, 0xff}
	for trial := 0; trial < 300; trial++ {
		pLen := rng.Intn(40)
		pBuf := make([]byte, pLen)
		for i := range pBuf {
			pBuf[i] = alphabet[rng.Intn(len(alphabet))]
		}
		// Sometimes force >8 identical suffix bytes across entries.
		commonTailLen := 0
		if trial%3 == 0 {
			commonTailLen = 8 + rng.Intn(8)
		}
		commonTail := make([]byte, commonTailLen)
		for i := range commonTail {
			commonTail[i] = alphabet[rng.Intn(len(alphabet))]
		}

		n := 1 + rng.Intn(48)
		seen := make(map[string]struct{}, n)
		keys := make([]string, 0, n)
		for i := 0; i < n; i++ {
			sufLen := rng.Intn(20)
			suf := make([]byte, sufLen)
			for j := range suf {
				suf[j] = alphabet[rng.Intn(len(alphabet))]
			}
			k := string(pBuf) + string(commonTail) + string(suf)
			if _, dup := seen[k]; dup {
				continue
			}
			seen[k] = struct{}{}
			keys = append(keys, k)
		}
		sort.Strings(keys)
		delta := make([]cowDeltaEntry, len(keys))
		for i, k := range keys {
			delta[i] = cowDeltaEntry{key: k, value: cowEmptyInlineValue}
		}
		skip := int(cowSharedPrefixU16(delta[0].key, delta[len(delta)-1].key))

		for _, k := range keys {
			kb := []byte(k)
			wi, wok := cowDeltaFind(delta, kb)
			gi, gok := cowDeltaFindSkip(delta, kb, skip)
			if gi != wi || gok != wok {
				t.Fatalf("trial %d hit: got (%d,%v) want (%d,%v)", trial, gi, gok, wi, wok)
			}
		}
		for q := 0; q < 24; q++ {
			var probe []byte
			if q%4 == 0 && skip > 0 {
				// Probe shorter than skip (tests fallback to cowDeltaFind).
				cut := rng.Intn(skip)
				probe = append([]byte(nil), delta[0].key[:cut]...)
			} else {
				// Keep probe within the documented shared-prefix precondition.
				sufLen := rng.Intn(24)
				probe = make([]byte, 0, skip+sufLen)
				probe = append(probe, delta[0].key[:skip]...)
				for j := 0; j < sufLen; j++ {
					probe = append(probe, alphabet[rng.Intn(len(alphabet))])
				}
			}
			wi, wok := cowDeltaFind(delta, probe)
			gi, gok := cowDeltaFindSkip(delta, probe, skip)
			if gi != wi || gok != wok {
				t.Fatalf("trial %d q=%d: got (%d,%v) want (%d,%v)", trial, q, gi, gok, wi, wok)
			}
		}
	}
}

func TestW26_SharedPrefixPopulatedInL1AndBulk(t *testing.T) {
	priv := new(btree.Map[string, cowValue])
	const pfx = "tenant/0042/table/orders/pk/"
	val := bytes.Repeat([]byte("v"), 16)

	makeMuts := func(start, count, step int, empty bool) []COWMutation {
		out := make([]COWMutation, count)
		for i := 0; i < count; i++ {
			var v []byte
			if !empty {
				v = val
			}
			out[i] = COWMutation{
				Key:   []byte(fmt.Sprintf("%s%016d", pfx, start+i*step)),
				Value: v,
				Flags: node.FlagInline,
			}
		}
		return out
	}

	// 1. cowDeltaL1BuildMerge (nil base + merge into existing L1).
	l0 := make([]cowDeltaEntry, 16)
	for i := range l0 {
		l0[i] = cowDeltaEntry{key: fmt.Sprintf("%s%016d", pfx, i*2), value: cowEmptyInlineValue}
	}
	newKey := []byte(fmt.Sprintf("%s%016d", pfx, 33))
	newEntry := cowDeltaEntry{key: string(newKey), value: cowEmptyInlineValue}
	plan1 := cowDeltaL1PlanMerge(nil, l0, len(l0), newKey)
	l1a, _ := cowDeltaL1BuildMerge(nil, l0, len(l0), newEntry, plan1)
	defer l1a.release()
	wantL1a := int(cowSharedPrefixU16(l1a.chunks[0].minKey, l1a.maxKey))
	if int(l1a.sharedPrefix()) != wantL1a || l1a.sharedPrefix() < uint16(len(pfx)) {
		t.Fatalf("l1a sharedPrefix=%d want=%d (>=%d)", l1a.sharedPrefix(), wantL1a, len(pfx))
	}
	if _, ok := l1a.get(newKey); !ok {
		t.Fatalf("l1a.get missing inserted key")
	}
	if _, ok := l1a.get([]byte(fmt.Sprintf("%s%016d", pfx, 3))); ok {
		t.Fatalf("l1a.get unexpectedly found absent key")
	}

	newKey2 := []byte(fmt.Sprintf("%s%016d", pfx, 35))
	newEntry2 := cowDeltaEntry{key: string(newKey2), value: cowEmptyInlineValue}
	plan2 := cowDeltaL1PlanMerge(l1a, l0, len(l0), newKey2)
	l1b, _ := cowDeltaL1BuildMerge(l1a, l0, len(l0), newEntry2, plan2)
	defer l1b.release()
	wantL1b := int(cowSharedPrefixU16(l1b.chunks[0].minKey, l1b.maxKey))
	if int(l1b.sharedPrefix()) != wantL1b || l1b.sharedPrefix() < uint16(len(pfx)) {
		t.Fatalf("l1b sharedPrefix=%d want=%d", l1b.sharedPrefix(), wantL1b)
	}
	if _, ok := l1b.get(newKey2); !ok {
		t.Fatalf("l1b.get missing newKey2")
	}

	// 2. cowDeltaL1BuildMergeBatch (nil base + merge into existing L1).
	batch1 := makeMuts(0, 32, 2, false)
	pay1 := w16AdmittedPayload(batch1)
	bplan1 := cowDeltaL1PlanMergeBatch(nil, nil, batch1)
	l1c, _, _, _ := cowDeltaL1BuildMergeBatch(priv, "", false, nil, nil, nil, batch1, pay1, true, bplan1)
	defer l1c.release()
	wantL1c := int(cowSharedPrefixU16(l1c.chunks[0].minKey, l1c.maxKey))
	if int(l1c.sharedPrefix()) != wantL1c || l1c.sharedPrefix() < uint16(len(pfx)) {
		t.Fatalf("l1c sharedPrefix=%d want=%d", l1c.sharedPrefix(), wantL1c)
	}
	for _, m := range batch1 {
		if _, ok := l1c.get(m.Key); !ok {
			t.Fatalf("l1c.get missing %q", m.Key)
		}
	}

	batch2 := makeMuts(1, 32, 2, false)
	pay2 := w16AdmittedPayload(batch2)
	bplan2 := cowDeltaL1PlanMergeBatch(l1c, nil, batch2)
	l1d, _, _, _ := cowDeltaL1BuildMergeBatch(priv, "", false, nil, l1c, nil, batch2, pay2, false, bplan2)
	defer l1d.release()
	wantL1d := int(cowSharedPrefixU16(l1d.chunks[0].minKey, l1d.maxKey))
	if int(l1d.sharedPrefix()) != wantL1d || l1d.sharedPrefix() < uint16(len(pfx)) {
		t.Fatalf("l1d sharedPrefix=%d want=%d", l1d.sharedPrefix(), wantL1d)
	}
	if _, ok := l1d.get(batch2[len(batch2)-1].Key); !ok {
		t.Fatalf("l1d.get missing last key")
	}
	if _, ok := l1d.get([]byte(fmt.Sprintf("%s%016d", pfx, 999))); ok {
		t.Fatalf("l1d.get unexpectedly found missing key")
	}

	// Zero-value cowDeltaL1 (sharedPrefix==0) must remain safe.
	zeroL1 := &cowDeltaL1{chunks: l1d.chunks, count: l1d.count, maxKey: l1d.maxKey}
	if _, ok := zeroL1.get(batch1[0].Key); !ok {
		t.Fatalf("zeroL1.get missing key")
	}

	// 3. BuildCOWPrebuiltBulk (empty-inline & non-empty) and BuildCOWPrebuiltBulkOwnedValues.
	pbEmptyMuts := makeMuts(100, cowBulkMinBatchEntries, 2, true)
	ep, _, ok := MeasureCOWPrebuiltBulk(pbEmptyMuts)
	if !ok {
		t.Fatalf("MeasureCOWPrebuiltBulk(empty) failed")
	}
	pbEmpty := BuildCOWPrebuiltBulk(pbEmptyMuts, ep)
	if got, want := int(pbEmpty.sharedPrefix), int(cowSharedPrefixU16(pbEmpty.minKey, pbEmpty.maxKey)); got != want || got < len(pfx) {
		t.Fatalf("pbEmpty sharedPrefix=%d want=%d", got, want)
	}

	pbMuts := makeMuts(200, cowBulkMinBatchEntries, 2, false)
	np, _, ok := MeasureCOWPrebuiltBulk(pbMuts)
	if !ok {
		t.Fatalf("MeasureCOWPrebuiltBulk(non-empty) failed")
	}
	pbNonEmpty := BuildCOWPrebuiltBulk(pbMuts, np)
	if got, want := int(pbNonEmpty.sharedPrefix), int(cowSharedPrefixU16(pbNonEmpty.minKey, pbNonEmpty.maxKey)); got != want || got < len(pfx) {
		t.Fatalf("pbNonEmpty sharedPrefix=%d want=%d", got, want)
	}

	pbOwned := BuildCOWPrebuiltBulkOwnedValues(pbMuts, np, 0)
	if got, want := int(pbOwned.sharedPrefix), int(cowSharedPrefixU16(pbOwned.minKey, pbOwned.maxKey)); got != want || got < len(pfx) {
		t.Fatalf("pbOwned sharedPrefix=%d want=%d", got, want)
	}

	// 4. cowBulkBuildAppend: !compact (with & without prebuilt), compact disjoint prebuilt, K-way merge.
	planA, ok := cowBulkPlanAppend(nil, len(pbMuts))
	if !ok {
		t.Fatalf("cowBulkPlanAppend(nil) failed")
	}
	bulkA, _, _, _ := cowBulkBuildAppend(priv, "", false, nil, pbMuts, planA, np, true, pbNonEmpty)
	defer bulkA.release()
	if got, want := int(bulkA.runs[0].sharedPrefix), int(cowSharedPrefixU16(bulkA.runs[0].minKey, bulkA.runs[0].maxKey)); got != want || got < len(pfx) {
		t.Fatalf("bulkA sharedPrefix=%d want=%d", got, want)
	}
	if _, _, ok := bulkA.get(pbMuts[7].Key); !ok {
		t.Fatalf("bulkA.get missing key")
	}

	// Without prebuilt.
	rawMuts := makeMuts(500, cowBulkMinBatchEntries, 2, false)
	rp := w16AdmittedPayload(rawMuts)
	planB, ok := cowBulkPlanAppend(bulkA, len(rawMuts))
	if !ok {
		t.Fatalf("cowBulkPlanAppend(bulkA) failed")
	}
	bulkB, _, _, _ := cowBulkBuildAppend(priv, "", false, bulkA, rawMuts, planB, rp, true, nil)
	defer bulkB.release()
	if got, want := int(bulkB.runs[1].sharedPrefix), int(cowSharedPrefixU16(bulkB.runs[1].minKey, bulkB.runs[1].maxKey)); got != want || got < len(pfx) {
		t.Fatalf("bulkB.runs[1] sharedPrefix=%d want=%d", got, want)
	}

	// Trigger compaction via cowBulkTierFanout runs (disjoint prebuilt path).
	cur := bulkB
	var owned []*cowBulkRuns
	defer func() {
		for _, r := range owned {
			r.release()
		}
	}()
	for step := 2; step < cowBulkTierFanout; step++ {
		m := makeMuts(1000+step*200, cowBulkMinBatchEntries, 2, false)
		p, _, ok := MeasureCOWPrebuiltBulk(m)
		if !ok {
			t.Fatalf("measure step %d failed", step)
		}
		pb := BuildCOWPrebuiltBulk(m, p)
		pl, ok := cowBulkPlanAppend(cur, len(m))
		if !ok {
			t.Fatalf("plan step %d failed", step)
		}
		nxt, _, _, _ := cowBulkBuildAppend(priv, "", false, cur, m, pl, p, true, pb)
		owned = append(owned, nxt)
		cur = nxt
	}
	if len(cur.runs) != 1 || cur.runs[0].tier != 1 {
		t.Fatalf("expected compacted single tier-1 run, got len=%d tier=%d", len(cur.runs), cur.runs[0].tier)
	}
	if got, want := int(cur.runs[0].sharedPrefix), int(cowSharedPrefixU16(cur.runs[0].minKey, cur.runs[0].maxKey)); got != want || got < len(pfx) {
		t.Fatalf("compacted disjoint sharedPrefix=%d want=%d", got, want)
	}
	if _, _, ok := cur.get(rawMuts[11].Key); !ok {
		t.Fatalf("compacted disjoint bulk.get missing key")
	}

	// Trigger K-way merge compaction path (no prebuilt, overlapping keys).
	cur2 := bulkA
	for step := 1; step < cowBulkTierFanout; step++ {
		m := makeMuts(200+step, cowBulkMinBatchEntries, 2, false)
		p := w16AdmittedPayload(m)
		pl, ok := cowBulkPlanAppend(cur2, len(m))
		if !ok {
			t.Fatalf("plan kway step %d failed", step)
		}
		nxt, _, _, _ := cowBulkBuildAppend(priv, "", false, cur2, m, pl, p, false, nil)
		owned = append(owned, nxt)
		cur2 = nxt
	}
	if len(cur2.runs) != 1 || cur2.runs[0].tier != 1 {
		t.Fatalf("expected kway compacted single tier-1 run, got len=%d tier=%d", len(cur2.runs), cur2.runs[0].tier)
	}
	if got, want := int(cur2.runs[0].sharedPrefix), int(cowSharedPrefixU16(cur2.runs[0].minKey, cur2.runs[0].maxKey)); got != want || got < len(pfx) {
		t.Fatalf("compacted kway sharedPrefix=%d want=%d", got, want)
	}
	if _, _, ok := cur2.get(pbMuts[5].Key); !ok {
		t.Fatalf("compacted kway bulk.get missing key")
	}

	// Zero-value cowBulkRun (sharedPrefix==0) must remain safe.
	zeroRun := cur2.runs[0]
	zeroRun.sharedPrefix = 0
	zeroBulk := &cowBulkRuns{runs: []cowBulkRun{zeroRun}, count: len(zeroRun.entries), minKey: zeroRun.minKey, maxKey: zeroRun.maxKey}
	if _, _, ok := zeroBulk.get(pbMuts[5].Key); !ok {
		t.Fatalf("zeroBulk.get missing key")
	}
}

var w26BenchSink int

func BenchmarkW26_CowDeltaFind_SharedPrefix(b *testing.B) {
	const (
		n      = 1024
		prefix = "namespace/prod/tenant-000001/kv/"
		mask   = n - 1
	)
	runCase := func(b *testing.B, entries []cowDeltaEntry, queries [][]byte, skip int) {
		b.Run("NoSkip", func(b *testing.B) {
			b.ReportAllocs()
			var acc int
			for i := 0; i < b.N; i++ {
				idx, ok := cowDeltaFind(entries, queries[i&mask])
				if ok {
					acc += idx
				}
			}
			w26BenchSink = acc
		})
		b.Run("Skip", func(b *testing.B) {
			b.ReportAllocs()
			var acc int
			for i := 0; i < b.N; i++ {
				idx, ok := cowDeltaFindSkip(entries, queries[i&mask], skip)
				if ok {
					acc += idx
				}
			}
			w26BenchSink = acc
		})
	}

	b.Run("Tail4B", func(b *testing.B) {
		entries := make([]cowDeltaEntry, n)
		queries := make([][]byte, n)
		for i := 0; i < n; i++ {
			k := fmt.Sprintf("%s%016d", prefix, i*2)
			entries[i] = cowDeltaEntry{key: k, value: cowEmptyInlineValue}
			if i&1 == 0 {
				queries[i] = []byte(k)
			} else {
				queries[i] = []byte(fmt.Sprintf("%s%016d", prefix, i*2+1))
			}
		}
		skip := int(cowSharedPrefixU16(entries[0].key, entries[len(entries)-1].key))
		runCase(b, entries, queries, skip)
	})

	b.Run("Tail16B", func(b *testing.B) {
		entries := make([]cowDeltaEntry, n)
		queries := make([][]byte, n)
		for i := 0; i < n; i++ {
			k := fmt.Sprintf("%s%016x", prefix, uint64(i*2)*0x9e3779b97f4a7c15)
			entries[i] = cowDeltaEntry{key: k, value: cowEmptyInlineValue}
		}
		sort.Slice(entries, func(i, j int) bool { return entries[i].key < entries[j].key })
		for i := 0; i < n; i++ {
			if i&1 == 0 {
				queries[i] = []byte(entries[i].key)
			} else {
				queries[i] = []byte(entries[i].key[:len(entries[i].key)-1] + "z")
			}
		}
		skip := int(cowSharedPrefixU16(entries[0].key, entries[len(entries)-1].key))
		runCase(b, entries, queries, skip)
	})
}
