package typedcolumn

import (
	"encoding/binary"
	"fmt"
	"math/rand"
	"slices"
	"testing"
	"time"

	"github.com/tree-db/compress/zstd"
	"github.com/tree-db/minlz"
	"treedb.dev/internal/compresspolicy"
)

// TestWaveBCompressionAudit measures exact compression sizes and decode speeds
// across realistic analytical column distributions (sorted 64-bit IDs with
// session runs, clustered timestamps/IPs, lexicographically clustered string
// dictionary codes, sparse/run-heavy string codes, and large sorted string
// dictionaries).
func TestWaveBCompressionAudit(t *testing.T) {
	const (
		rows        = 65536
		granuleRows = 8192
		dictCard    = uint32(150000)
	)
	rng := rand.New(rand.NewSource(42))

	ids := make([]int64, rows)
	for i := range ids {
		ids[i] = int64(i)
	}

	// 1. Sorted 63-bit UserID-like column with ~10-row session runs per group.
	userIDs := make([]int64, rows)
	for g := 0; g < rows; g += granuleRows {
		distinct := make([]int64, 800)
		for i := range distinct {
			distinct[i] = int64(rng.Uint64() >> 1)
		}
		slices.Sort(distinct)
		pos := g
		for di, u := range distinct {
			rem := (g + granuleRows) - pos
			left := len(distinct) - di
			rl := rem / left
			if di == len(distinct)-1 {
				rl = rem
			}
			for j := 0; j < rl; j++ {
				userIDs[pos+j] = u
			}
			pos += rl
		}
	}

	// 2. Sorted EventTime-like column with session runs in 1-day window.
	eventTimes := make([]int64, rows)
	ts := int64(1372636800)
	for i := 0; i < rows; {
		rl := 3 + rng.Intn(15)
		if i+rl > rows {
			rl = rows - i
		}
		for j := 0; j < rl; j++ {
			eventTimes[i+j] = ts
		}
		ts += int64(rng.Intn(10))
		i += rl
	}

	// 3. Clustered 32-bit IP-like column repeating per user session.
	clientIPs := make([]int64, rows)
	for i := 0; i < rows; {
		rl := 5 + rng.Intn(15)
		if i+rl > rows {
			rl = rows - i
		}
		ip := int64(0x50000000) + int64(rng.Intn(1<<22))
		for j := 0; j < rl; j++ {
			clientIPs[i+j] = ip
		}
		i += rl
	}

	// 4. 90%-empty SearchPhrase-like codes (code 0 = "", session runs).
	searchCodes := make([]int64, rows)
	for i := 0; i < rows; {
		rl := 4 + rng.Intn(25)
		if i+rl > rows {
			rl = rows - i
		}
		var c int64
		if rng.Intn(100) >= 90 {
			c = int64(1 + rng.Intn(int(dictCard-1)))
		}
		for j := 0; j < rl; j++ {
			searchCodes[i+j] = c
		}
		i += rl
	}

	// 5. Lexicographically clustered URL-like codes: each site (granule) lives in a narrow band
	//    [siteBase .. siteBase+1023] with 2-5 hit session repeats + 3% external/empty codes.
	urlCodes := make([]int64, rows)
	for g := 0; g < rows; g += granuleRows {
		siteBase := int64(20000 + (g/granuleRows)*14000)
		for i := g; i < g+granuleRows; {
			rl := 1 + rng.Intn(4)
			if i+rl > g+granuleRows {
				rl = g + granuleRows - i
			}
			c := siteBase + int64(rng.Intn(1024))
			if rng.Intn(100) < 3 {
				c = 0
			}
			for j := 0; j < rl; j++ {
				urlCodes[i+j] = c
			}
			i += rl
		}
	}

	// 6. Site-constant Domain-like codes (constant per CounterID / long runs).
	domainCodes := make([]int64, rows)
	for g := 0; g < rows; g += granuleRows {
		c := int64(50000 + (g/granuleRows)*7)
		for i := g; i < g+granuleRows; i++ {
			domainCodes[i] = c
		}
	}

	opts := Options{
		SchemaVersion: 1,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
			{Name: "user_id", Type: ColumnTypeInt64},
			{Name: "event_time", Type: ColumnTypeInt64},
			{Name: "client_ip", Type: ColumnTypeInt64},
			{Name: "search_phrase", Type: ColumnTypeLowCardinalityCode, Cardinality: dictCard},
			{Name: "url", Type: ColumnTypeLowCardinalityCode, Cardinality: dictCard},
			{Name: "domain", Type: ColumnTypeLowCardinalityCode, Cardinality: dictCard},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: granuleRows},
		Compression: ColumnCompressionPolicy{
			AutoCodec: true,
			AutoCodecOptions: AutoCodecOptions{
				Profile: AutoCodecBalanced,
				Goal:    compresspolicy.GoalBalanced,
				Tier:    compresspolicy.TierGen1ColumnL1,
				HasGoal: true,
			},
		},
	}

	batch := Batch{
		Rows: rows,
		Columns: map[string][]int64{
			"id":            ids,
			"user_id":       userIDs,
			"event_time":    eventTimes,
			"client_ip":     clientIPs,
			"search_phrase": searchCodes,
			"url":           urlCodes,
			"domain":        domainCodes,
		},
	}

	part, err := BuildColumnPart(701, opts, batch)
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}

	for _, name := range []string{"user_id", "event_time", "client_ip", "search_phrase", "url", "domain"} {
		col := part.Columns[name]
		stored := columnStoredBytes(col)
		raw := 0
		for _, blk := range col.Blocks {
			raw += blk.Descriptor.RawBytes
		}
		t.Logf("%-14s enc=%-22s comp=%-6s raw=%7d B  stored=%7d B  (%.3f B/row)",
			name, col.Definition.Encoding, col.Definition.Compression, raw, stored, float64(stored)/float64(rows))
	}

	// Verify bit-exact scan parity across all columns.
	scanRes, err := part.NewScanner().ScanProjected([]string{"user_id", "event_time", "client_ip", "search_phrase", "url", "domain"})
	if err != nil {
		t.Fatalf("ScanProjected: %v", err)
	}
	for _, tc := range []struct {
		name string
		want []int64
	}{
		{"user_id", userIDs},
		{"event_time", eventTimes},
		{"client_ip", clientIPs},
		{"search_phrase", searchCodes},
		{"url", urlCodes},
		{"domain", domainCodes},
	} {
		if !slices.Equal(scanRes.Columns[tc.name], tc.want) {
			t.Fatalf("ScanProjected mismatch on %s", tc.name)
		}
	}

	// Audit large sorted URL & Title string dictionaries across dense/front-coded/FSST x MinLZ/ZSTD-Fastest/ZSTD-Default.
	const nDict = 50000
	urlDict := make([]string, nDict)
	for i := 0; i < nDict; i++ {
		site := i / 200
		path := i % 200
		urlDict[i] = fmt.Sprintf("https://news-portal-%04d.example.org/2013/07/%02d/article-%05d?utm_source=feed&ref=%03d", site, 1+(path%28), i, path)
	}
	slices.Sort(urlDict)

	var denseBuf []byte
	var totalStr uint64
	for _, s := range urlDict {
		denseBuf = binary.LittleEndian.AppendUint32(denseBuf, uint32(len(s)))
		denseBuf = append(denseBuf, s...)
		totalStr += uint64(len(s))
	}
	frontBuf, okFront := encodeFrontCodedDictionaryBlock(nil, urlDict, totalStr, 0)
	fsstBuf, okFSST := encodeFSSTDictionaryBlock(nil, urlDict, totalStr, 0)

	zFast, _ := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest))
	defer zFast.Close()
	zDef, _ := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault))
	defer zDef.Close()
	zDec, _ := zstd.NewReader(nil)
	defer zDec.Close()

	benchCodec := func(label string, payload []byte) {
		minlzOut, _ := minlz.Encode(nil, payload, minlz.LevelFastest)
		t0 := time.Now()
		_, _ = minlz.Decode(nil, minlzOut)
		minlzDec := time.Since(t0)

		zfOut := zFast.EncodeAll(payload, nil)
		t1 := time.Now()
		_, _ = zDec.DecodeAll(zfOut, nil)
		zfDec := time.Since(t1)

		zdOut := zDef.EncodeAll(payload, nil)
		t2 := time.Now()
		_, _ = zDec.DecodeAll(zdOut, nil)
		zdDec := time.Since(t2)

		t.Logf("DICT %-10s raw=%7d B | MinLZ=%7d B (dec=%v) | ZSTD-Fast=%7d B (dec=%v) | ZSTD-Def=%7d B (dec=%v)",
			label, len(payload), len(minlzOut), minlzDec, len(zfOut), zfDec, len(zdOut), zdDec)
	}
	benchCodec("dense", denseBuf)
	if okFront {
		benchCodec("front", frontBuf)
	}
	if okFSST {
		benchCodec("fsst", fsstBuf)
	}
}

func BenchmarkUint32PFORv2DecodeClustered(b *testing.B) {
	const n = 8192
	const card = uint32(150000)
	rng := rand.New(rand.NewSource(7))
	codes := make([]uint32, n)
	for i := range codes {
		codes[i] = 110000 + uint32(rng.Intn(1024))
	}
	raw, err := EncodeUint32PFOR(codes, card)
	if err != nil {
		b.Fatal(err)
	}
	dst := make([]uint32, n)
	b.SetBytes(int64(n * 4))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := DecodeUint32PFORInto(dst[:0], raw, n); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkUint32PFORv2DecodeRLE(b *testing.B) {
	const n = 8192
	const card = uint32(150000)
	codes := make([]uint32, n)
	for i := 0; i < n; i++ {
		if (i/32)%10 == 0 {
			codes[i] = uint32(10000 + (i/32)*17)
		}
	}
	raw, err := EncodeUint32PFOR(codes, card)
	if err != nil {
		b.Fatal(err)
	}
	dst := make([]uint32, n)
	b.SetBytes(int64(n * 4))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := DecodeUint32PFORInto(dst[:0], raw, n); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkInt64RLEv2DecodeUserID(b *testing.B) {
	const n = 8192
	rng := rand.New(rand.NewSource(9))
	distinct := make([]int64, 800)
	for i := range distinct {
		distinct[i] = int64(rng.Uint64() >> 1)
	}
	slices.Sort(distinct)
	vals := make([]int64, n)
	pos := 0
	for di, u := range distinct {
		rem := n - pos
		left := len(distinct) - di
		rl := rem / left
		if di == len(distinct)-1 {
			rl = rem
		}
		for j := 0; j < rl; j++ {
			vals[pos+j] = u
		}
		pos += rl
	}
	raw := encodeInt64RLE(nil, vals)
	dst := make([]int64, n)
	b.SetBytes(int64(n * 8))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := decodeInt64RLE(dst[:0], raw, n); err != nil {
			b.Fatal(err)
		}
	}
}
