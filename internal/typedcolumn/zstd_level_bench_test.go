package typedcolumn

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"testing"

	"github.com/tree-db/minlz"
	"treedb.dev/internal/compresspolicy"
)

func buildBenchColumnBlocks() []struct {
	name string
	raw  []byte
} {
	rng := rand.New(rand.NewSource(42))

	// 1. Delta-encoded / monotonic int64 timestamps (64 KiB)
	tsRaw := make([]byte, 8192*8)
	var ts int64 = 1700000000000
	for i := 0; i < 8192; i++ {
		ts += int64(1 + rng.Intn(50))
		binary.LittleEndian.PutUint64(tsRaw[i*8:], uint64(ts))
	}

	// 2. Skewed low-cardinality uint32 codes (64 KiB)
	lcRaw := make([]byte, 16384*4)
	for i := 0; i < 16384; i++ {
		var code uint32
		r := rng.Intn(100)
		switch {
		case r < 60:
			code = uint32(rng.Intn(4))
		case r < 90:
			code = uint32(4 + rng.Intn(32))
		default:
			code = uint32(36 + rng.Intn(500))
		}
		binary.LittleEndian.PutUint32(lcRaw[i*4:], code)
	}

	// 3. Semi-structured JSON/event strings (256 KiB)
	var jsonBuf bytes.Buffer
	methods := []string{"GET", "POST", "PUT", "DELETE"}
	paths := []string{"/api/v1/users", "/api/v1/events", "/api/v2/search", "/healthz", "/metrics", "/api/v1/orders/item"}
	statuses := []int{200, 200, 200, 201, 204, 304, 400, 404, 500}
	for jsonBuf.Len() < 256<<10 {
		fmt.Fprintf(&jsonBuf, `{"ts":%d,"m":"%s","p":"%s/%d","s":%d,"lat":%d,"ok":%t}`+"\n",
			1700000000+rng.Intn(100000),
			methods[rng.Intn(len(methods))],
			paths[rng.Intn(len(paths))],
			rng.Intn(10000),
			statuses[rng.Intn(len(statuses))],
			rng.Intn(500),
			rng.Intn(10) != 0,
		)
	}
	jsonRaw := jsonBuf.Bytes()[:256<<10]

	// 4. Front-coded-like sorted string dictionary (256 KiB)
	var dictBuf bytes.Buffer
	prefixes := []string{"us-east-1/prod/web/", "us-west-2/prod/api/", "eu-central-1/stage/worker/", "ap-south-1/prod/db/"}
	for i := 0; dictBuf.Len() < 256<<10; i++ {
		p := prefixes[i%len(prefixes)]
		fmt.Fprintf(&dictBuf, "%sservice-%03d/host-%05d.internal\n", p, i%120, i)
	}
	dictRaw := dictBuf.Bytes()[:256<<10]

	// 5. ClickBench-like high-cardinality URLs/referers (512 KiB)
	var urlBuf bytes.Buffer
	hosts := []string{"news.example.com", "shop.example.org", "blog.site.net", "m.portal.io", "search.web.com", "app.cloud.dev", "forum.tech.org", "video.media.net"}
	segs := []string{"article", "product", "category", "watch", "thread", "docs", "profile", "checkout"}
	const hexChars = "0123456789abcdef"
	for urlBuf.Len() < 512<<10 {
		tok := make([]byte, 16)
		for k := range tok {
			tok[k] = hexChars[rng.Intn(16)]
		}
		fmt.Fprintf(&urlBuf, "https://%s/%s/%d?utm_source=%s&sid=%s&ref=%d\n",
			hosts[rng.Intn(len(hosts))],
			segs[rng.Intn(len(segs))],
			rng.Intn(1000000),
			segs[rng.Intn(len(segs))],
			string(tok),
			rng.Intn(99999),
		)
	}
	urlRaw := urlBuf.Bytes()[:512<<10]

	// 6. ClickBench-like high-cardinality int64 WatchID/UserID deltas (64 KiB)
	hcRaw := make([]byte, 8192*8)
	for i := 0; i < 8192; i++ {
		binary.LittleEndian.PutUint64(hcRaw[i*8:], uint64(rng.Int63()&0x0000FFFFFFFFFFFF))
	}

	// 7. Semi-compressible ~50% block (256 KiB, match-finding heavy)
	semiRaw := make([]byte, 256<<10)
	phrases := [][]byte{
		[]byte("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "),
		[]byte("Chrome/120.0.0.0 Safari/537.36 "),
		[]byte("X11; Linux x86_64; rv:121.0 Gecko/20100101 Firefox/121.0 "),
		[]byte("Macintosh; Intel Mac OS X 10_15_7 "),
	}
	pos := 0
	for pos < len(semiRaw) {
		if rng.Intn(2) == 0 {
			p := phrases[rng.Intn(len(phrases))]
			n := copy(semiRaw[pos:], p)
			pos += n
		} else {
			n := 16 + rng.Intn(48)
			if pos+n > len(semiRaw) {
				n = len(semiRaw) - pos
			}
			for j := 0; j < n; j++ {
				semiRaw[pos+j] = byte('a' + rng.Intn(26))
			}
			pos += n
		}
	}

	// 8. Float64 metrics (raw) (64 KiB)
	fltRaw := make([]byte, 8192*8)
	val := 100.0
	for i := 0; i < 8192; i++ {
		val += (rng.Float64() - 0.5) * 0.25
		binary.LittleEndian.PutUint64(fltRaw[i*8:], math.Float64bits(val))
	}

	return []struct {
		name string
		raw  []byte
	}{
		{"int64_ts_64k", tsRaw},
		{"lowcard_u32_64k", lcRaw},
		{"json_events_256k", jsonRaw},
		{"dict_strings_256k", dictRaw},
		{"cb_urls_512k", urlRaw},
		{"highcard_int64_64k", hcRaw},
		{"semi_comp_256k", semiRaw},
		{"float64_metrics_64k", fltRaw},
	}
}

func TestAutoCodecTrialZSTDLevelPolicy(t *testing.T) {
	cases := []struct {
		name       string
		intent     compresspolicy.Intent
		class      compresspolicy.ColumnarBlockClass
		opts       AutoCodecOptions
		blockBytes int
		want       compresspolicy.ZSTDLevelHint
	}{
		{
			name:       "auto_l1_regular_64k",
			intent:     compresspolicy.Intent{Goal: compresspolicy.GoalAuto, Tier: compresspolicy.TierGen1ColumnL1},
			class:      compresspolicy.ColumnarBlockRegular,
			blockBytes: 64 << 10,
			want:       compresspolicy.ZSTDLevelFastest,
		},
		{
			name:       "balanced_l1_integer_64k",
			intent:     compresspolicy.Intent{Goal: compresspolicy.GoalBalanced, Tier: compresspolicy.TierGen1ColumnL1},
			class:      compresspolicy.ColumnarBlockInteger,
			blockBytes: 64 << 10,
			want:       compresspolicy.ZSTDLevelFastest,
		},
		{
			name:       "balanced_l1_string_256k",
			intent:     compresspolicy.Intent{Goal: compresspolicy.GoalBalanced, Tier: compresspolicy.TierGen1ColumnL1},
			class:      compresspolicy.ColumnarBlockString,
			blockBytes: 256 << 10,
			want:       compresspolicy.ZSTDLevelFastest,
		},
		{
			name:       "balanced_l1_vector_64k",
			intent:     compresspolicy.Intent{Goal: compresspolicy.GoalBalanced, Tier: compresspolicy.TierGen1ColumnL1},
			class:      compresspolicy.ColumnarBlockVector,
			blockBytes: 64 << 10,
			want:       compresspolicy.ZSTDLevelFastest,
		},
		{
			name:       "balanced_l1_small_block_preserves_default",
			intent:     compresspolicy.Intent{Goal: compresspolicy.GoalBalanced, Tier: compresspolicy.TierGen1ColumnL1},
			class:      compresspolicy.ColumnarBlockRegular,
			blockBytes: 16 << 10,
			want:       compresspolicy.ZSTDLevelDefault,
		},
		{
			name:       "balanced_l1_explicit_extra_savings_preserves_default",
			intent:     compresspolicy.Intent{Goal: compresspolicy.GoalBalanced, Tier: compresspolicy.TierGen1ColumnL1},
			class:      compresspolicy.ColumnarBlockRegular,
			opts:       AutoCodecOptions{ZSTDExtraSavingsRatio: 0.05},
			blockBytes: 1 << 20,
			want:       compresspolicy.ZSTDLevelDefault,
		},
		{
			name:       "balanced_l1_dictionary_preserves_default",
			intent:     compresspolicy.Intent{Goal: compresspolicy.GoalBalanced, Tier: compresspolicy.TierGen1ColumnL1},
			class:      compresspolicy.ColumnarBlockDictionary,
			blockBytes: 256 << 10,
			want:       compresspolicy.ZSTDLevelDefault,
		},
		{
			name:       "storage_dense_l0_preserves_default",
			intent:     compresspolicy.Intent{Goal: compresspolicy.GoalStorageDense, Tier: compresspolicy.TierGen0ColumnL0},
			class:      compresspolicy.ColumnarBlockRegular,
			blockBytes: 64 << 10,
			want:       compresspolicy.ZSTDLevelDefault,
		},
		{
			name:       "storage_dense_l1_preserves_better",
			intent:     compresspolicy.Intent{Goal: compresspolicy.GoalStorageDense, Tier: compresspolicy.TierGen1ColumnL1},
			class:      compresspolicy.ColumnarBlockRegular,
			blockBytes: 64 << 10,
			want:       compresspolicy.ZSTDLevelBetter,
		},
		{
			name:       "balanced_cold_compact_preserves_better",
			intent:     compresspolicy.Intent{Goal: compresspolicy.GoalBalanced, Tier: compresspolicy.TierColdCompact},
			class:      compresspolicy.ColumnarBlockRegular,
			blockBytes: 64 << 10,
			want:       compresspolicy.ZSTDLevelBetter,
		},
		{
			name:       "write_speed_l1_preserves_default",
			intent:     compresspolicy.Intent{Goal: compresspolicy.GoalWriteSpeed, Tier: compresspolicy.TierGen1ColumnL1},
			class:      compresspolicy.ColumnarBlockRegular,
			blockBytes: 64 << 10,
			want:       compresspolicy.ZSTDLevelDefault,
		},
		{
			name:       "single_tier_default_preserves_default",
			intent:     compresspolicy.Intent{Goal: compresspolicy.GoalBalanced},
			class:      compresspolicy.ColumnarBlockRegular,
			blockBytes: 64 << 10,
			want:       compresspolicy.ZSTDLevelDefault,
		},
		{
			name:       "auto_single_tier_default_preserves_default",
			intent:     compresspolicy.Intent{Goal: compresspolicy.GoalAuto},
			class:      compresspolicy.ColumnarBlockRegular,
			blockBytes: 64 << 10,
			want:       compresspolicy.ZSTDLevelDefault,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			spec := compresspolicy.ResolveColumnarSpecForClass(tc.intent, tc.blockBytes, tc.class)
			got := autoCodecTrialZSTDLevel(tc.intent, spec, tc.class, tc.opts, tc.blockBytes)
			if got != tc.want {
				t.Fatalf("autoCodecTrialZSTDLevel(%s) = %s (spec=%s), want %s", tc.name, got, spec.ZSTDLevel, tc.want)
			}
		})
	}
}

func TestAutoCodecLockedZSTDReevaluatesPerBlockSize(t *testing.T) {
	// Block 0: 8192 raw int64 rows (64 KiB raw, >= 64 KiB cutoff -> ZSTDLevelFastest).
	// Block 1: 2048 raw int64 rows (16 KiB raw, < 64 KiB cutoff -> ZSTDLevelDefault).
	// The column locks wire codec = CompressionZSTD on block 0, but block 1 must
	// re-evaluate its encoder level using block 1's own raw size.
	const (
		rowsPerBlock = 8192
		tailRows     = 2048
		totalRows    = rowsPerBlock + tailRows
	)
	rng := rand.New(rand.NewSource(42))
	ids := make([]int64, totalRows)
	vals := make([]int64, totalRows)
	var ts int64 = 1700000000000
	for i := 0; i < totalRows; i++ {
		ids[i] = int64(i)
		ts += int64(1 + rng.Intn(50))
		if i >= rowsPerBlock {
			// Give block 1 slightly richer byte transitions so ZSTDLevelFastest
			// and ZSTDLevelDefault emit distinct compressed payloads.
			vals[i] = int64(rng.Intn(16)) | (int64(rng.Intn(64)) << 8) | (int64(rng.Intn(4)) << 16)
		} else {
			vals[i] = ts
		}
	}

	opts := Options{
		SchemaVersion: 1,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
			{Name: "val", Type: ColumnTypeInt64, Encoding: EncodingRawInt64},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: rowsPerBlock},
		Compression: ColumnCompressionPolicy{
			AutoCodec: true,
			AutoCodecOptions: AutoCodecOptions{
				HasGoal: true,
				Goal:    compresspolicy.GoalBalanced,
				Tier:    compresspolicy.TierGen1ColumnL1,
			},
		},
	}

	part, err := BuildColumnPart(1, opts, Batch{
		Rows: totalRows,
		Columns: map[string][]int64{
			"id":  ids,
			"val": vals,
		},
	})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}

	col := part.Columns["val"]
	if len(col.Blocks) != 2 {
		t.Fatalf("expected 2 blocks, got %d", len(col.Blocks))
	}
	if col.Blocks[0].Descriptor.Compression != CompressionZSTD || col.Blocks[1].Descriptor.Compression != CompressionZSTD {
		t.Fatalf("expected both blocks ZSTD, got %s and %s", col.Blocks[0].Descriptor.Compression, col.Blocks[1].Descriptor.Compression)
	}
	if col.Blocks[0].Descriptor.RawBytes < autoCodecMinFastestZSTDBlockBytes {
		t.Fatalf("block 0 raw=%d want >= %d", col.Blocks[0].Descriptor.RawBytes, autoCodecMinFastestZSTDBlockBytes)
	}
	if col.Blocks[1].Descriptor.RawBytes >= autoCodecMinFastestZSTDBlockBytes {
		t.Fatalf("block 1 raw=%d want < %d", col.Blocks[1].Descriptor.RawBytes, autoCodecMinFastestZSTDBlockBytes)
	}

	// Build raw payloads for each block and compare against ZSTDLevelFastest vs ZSTDLevelDefault.
	gb := NewGranuleBuilder(Config{Encoding: EncodingRawInt64, Compression: CompressionNone})
	g0, err := gb.BuildInt64(vals[:rowsPerBlock])
	if err != nil {
		t.Fatalf("BuildInt64 block 0: %v", err)
	}
	raw0 := append([]byte(nil), g0.Payload...)
	g1, err := gb.BuildInt64(vals[rowsPerBlock:])
	if err != nil {
		t.Fatalf("BuildInt64 block 1: %v", err)
	}
	raw1 := append([]byte(nil), g1.Payload...)
	encFast, err := getZstdEncoderForLevel(compresspolicy.ZSTDLevelFastest)
	if err != nil {
		t.Fatal(err)
	}
	defer putZstdEncoderForLevel(compresspolicy.ZSTDLevelFastest, encFast)
	encDef, err := getZstdEncoderForLevel(compresspolicy.ZSTDLevelDefault)
	if err != nil {
		t.Fatal(err)
	}
	defer putZstdEncoderForLevel(compresspolicy.ZSTDLevelDefault, encDef)

	b0Fast := encFast.EncodeAll(raw0, nil)
	b0Def := encDef.EncodeAll(raw0, nil)
	b1Fast := encFast.EncodeAll(raw1, nil)
	b1Def := encDef.EncodeAll(raw1, nil)

	if !bytes.Equal(col.Blocks[0].Granule.Payload, b0Fast) {
		t.Fatalf("block 0 (>=64KiB) did not match ZSTDLevelFastest (got %dB, fastest=%dB, default=%dB)", len(col.Blocks[0].Granule.Payload), len(b0Fast), len(b0Def))
	}
	if bytes.Equal(b1Fast, b1Def) {
		t.Fatalf("fixture error: block 1 fastest and default outputs are identical (%dB)", len(b1Fast))
	}
	if !bytes.Equal(col.Blocks[1].Granule.Payload, b1Def) {
		t.Fatalf("block 1 (<64KiB) did not match ZSTDLevelDefault (got %dB, fastest=%dB, default=%dB)", len(col.Blocks[1].Granule.Payload), len(b1Fast), len(b1Def))
	}
}

func TestZSTDLevelRatioReport(t *testing.T) {
	encFast, err := getZstdEncoderForLevel(compresspolicy.ZSTDLevelFastest)
	if err != nil {
		t.Fatalf("getZstdEncoderForLevel(fastest): %v", err)
	}
	defer putZstdEncoderForLevel(compresspolicy.ZSTDLevelFastest, encFast)

	encDef, err := getZstdEncoderForLevel(compresspolicy.ZSTDLevelDefault)
	if err != nil {
		t.Fatalf("getZstdEncoderForLevel(default): %v", err)
	}
	defer putZstdEncoderForLevel(compresspolicy.ZSTDLevelDefault, encDef)

	for _, tc := range buildBenchColumnBlocks() {
		fastOut := encFast.EncodeAll(tc.raw, nil)
		defOut := encDef.EncodeAll(tc.raw, nil)
		mlzBuf := make([]byte, minlz.MaxEncodedLen(len(tc.raw)))
		mlzOut, mlzErr := minlz.Encode(mlzBuf, tc.raw, typedColumnMinLZEncodeLevel(len(tc.raw)))
		mlzLen := -1
		if mlzErr == nil {
			mlzLen = len(mlzOut)
		}
		deltaPct := 100.0 * float64(len(fastOut)-len(defOut)) / float64(len(defOut))
		ratioFast := float64(len(fastOut)) / float64(len(tc.raw))
		ratioDef := float64(len(defOut)) / float64(len(tc.raw))
		ratioMLZ := float64(mlzLen) / float64(len(tc.raw))
		t.Logf("%-22s raw=%6d  minlz=%6d (%.3f)  fastest=%6d (%.3f)  default=%6d (%.3f)  fastest_vs_default=%+.2f%%",
			tc.name, len(tc.raw), mlzLen, ratioMLZ, len(fastOut), ratioFast, len(defOut), ratioDef, deltaPct)
	}
}

func BenchmarkZSTDLevelCompare(b *testing.B) {
	encFast, err := getZstdEncoderForLevel(compresspolicy.ZSTDLevelFastest)
	if err != nil {
		b.Fatal(err)
	}
	defer putZstdEncoderForLevel(compresspolicy.ZSTDLevelFastest, encFast)

	encDef, err := getZstdEncoderForLevel(compresspolicy.ZSTDLevelDefault)
	if err != nil {
		b.Fatal(err)
	}
	defer putZstdEncoderForLevel(compresspolicy.ZSTDLevelDefault, encDef)

	for _, tc := range buildBenchColumnBlocks() {
		b.Run(tc.name+"/minlz", func(b *testing.B) {
			dst := make([]byte, minlz.MaxEncodedLen(len(tc.raw)))
			lvl := typedColumnMinLZEncodeLevel(len(tc.raw))
			b.SetBytes(int64(len(tc.raw)))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := minlz.Encode(dst, tc.raw, lvl); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(tc.name+"/zstd_fastest", func(b *testing.B) {
			dst := make([]byte, 0, len(tc.raw))
			b.SetBytes(int64(len(tc.raw)))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				dst = encFast.EncodeAll(tc.raw, dst[:0])
			}
		})
		b.Run(tc.name+"/zstd_default", func(b *testing.B) {
			dst := make([]byte, 0, len(tc.raw))
			b.SetBytes(int64(len(tc.raw)))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				dst = encDef.EncodeAll(tc.raw, dst[:0])
			}
		})
	}
}
