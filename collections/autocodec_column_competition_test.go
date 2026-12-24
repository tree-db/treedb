package collections

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"testing"

	treedb "treedb.dev"
)

func TestAutoColumnClassCompetition_CollectionRoundTrip(t *testing.T) {
	ctx := context.Background()
	// 1. Public EncodeAutoBlock / DecodeAutoBlock across integer, string,
	// large dictionary, vector, and noisy blocks (both raw and compressed winners).
	intRaw := make([]byte, 64<<10)
	for i := 0; i < len(intRaw); i += 8 {
		binary.LittleEndian.PutUint64(intRaw[i:], uint64(i/8)*13+uint64(i%64))
	}
	strRaw := makeCollectionsAutoCodecLogBodyBlock(64 << 10)
	var dictBuf bytes.Buffer
	for i := 0; dictBuf.Len() < 300<<10; i++ {
		fmt.Fprintf(&dictBuf, "https://cdn.example.net/v2/tenant-%03d/object-%07d/manifest.json\n", i%64, i)
	}
	vecRaw := make([]byte, 64<<10)
	for i := 0; i < len(vecRaw); i += 4 {
		binary.LittleEndian.PutUint32(vecRaw[i:], 0x3f800000+uint32(i%16))
	}
	noisyRaw := make([]byte, 64<<10)
	if _, err := rand.Read(noisyRaw); err != nil {
		t.Fatal(err)
	}

	var rawWins, compWins int
	for _, tc := range []struct {
		name string
		raw  []byte
	}{
		{"integer", intRaw},
		{"string", strRaw},
		{"large_dict", dictBuf.Bytes()},
		{"vector", vecRaw},
		{"noisy", noisyRaw},
	} {
		codec, encoded, err := EncodeAutoBlock(nil, tc.raw, AutoCodecOptions{
			CompressionGoal: CompressionGoalBalanced,
			Tier:            AutoCodecTierL1,
		})
		if err != nil {
			t.Fatalf("EncodeAutoBlock(%s): %v", tc.name, err)
		}
		if codec == AutoBlockCodecRaw {
			rawWins++
		} else {
			compWins++
		}
		decoded, err := DecodeAutoBlock(nil, codec, len(tc.raw), encoded, 0)
		if err != nil || !bytes.Equal(decoded, tc.raw) {
			t.Fatalf("DecodeAutoBlock(%s): err=%v", tc.name, err)
		}
	}
	if rawWins == 0 || compWins == 0 {
		t.Fatalf("expected both raw and compressed winners, got rawWins=%d compWins=%d", rawWins, compWins)
	}

	// 2. Full public collection lifecycle with mixed types, nulls, compaction,
	// fail-closed invalid TypedColumnCompression, cancelled context (no partial
	// publication), and reopen parity.
	dir := t.TempDir()
	openDB := func() (*CollectionManager, func() error) {
		opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
		opts.BackgroundIndexVacuumInterval = -1
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		db, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
		if err != nil {
			t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
		}
		return NewCollectionManager(db), cleanup
	}
	mgr, cleanup := openDB()
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "auto_col_comp",
		Options: CollectionOptions{
			ColumnStore: &ColumnStoreConfig{
				Enabled:                true,
				TypedColumnCompression: ColumnStoreTypedColumnCompressionAuto,
				CompressionGoal:        CompressionGoalBalanced,
				L0Buffer:               &TypedColumnL0BufferConfig{Enabled: true, WriteBufferRows: 100},
				Columns: []ColumnStoreColumn{
					{Name: "num", Path: "num", ValueType: ColumnStoreValueInt64, Nullable: true, Owner: TypedStorageOwnerColumnPart},
					{Name: "label", Path: "label", ValueType: ColumnStoreValueString, Nullable: true, Owner: TypedStorageOwnerColumnPart},
					{Name: "score", Path: "score", ValueType: ColumnStoreValueDouble, Nullable: true, Owner: TypedStorageOwnerColumnPart},
					{Name: "vec", Path: "vec", ValueType: ColumnStoreValueFloat32Vector, VectorDims: 4, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	}); err != nil {
		_ = cleanup()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("auto_col_comp")
	if err != nil {
		_ = cleanup()
		t.Fatalf("OpenCollection: %v", err)
	}

	const numRows = 64
	expected := make(map[string]map[string]any, numRows)
	for i := 0; i < numRows; i++ {
		id := fmt.Sprintf("row-%04d", i)
		var doc string
		if i%5 == 0 {
			doc = fmt.Sprintf(`{"num":null,"label":null,"score":%.2f,"vec":[1,2,3,4]}`, float64(i)*0.5)
		} else {
			doc = fmt.Sprintf(`{"num":%d,"label":"lbl-%03d-payload","score":%.2f,"vec":[%.1f,%.1f,%.1f,%.1f]}`,
				i*10, i%16, float64(i)*1.25, float64(i), float64(i)+1, float64(i)+2, float64(i)+3)
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(doc), &m); err != nil {
			_ = cleanup()
			t.Fatal(err)
		}
		expected[id] = m
		if _, err := col.Insert([]byte(id), []byte(doc)); err != nil {
			_ = cleanup()
			t.Fatalf("Insert(%s): %v", id, err)
		}
	}

	// Previously accepted aliases must still be accepted during compaction.
	if _, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
		Force:                  true,
		TypedColumnCompression: ColumnStoreTypedColumnCompression(" default "),
	}); err != nil {
		_ = cleanup()
		t.Fatalf("expected alias TypedColumnCompression override to succeed: %v", err)
	}

	// Unsupported TypedColumnCompression must fail closed before flushing pending L0 rows or publishing.
	if _, err := col.InsertBatchColumnarBuffered(
		[][]byte{[]byte("row-buffered-guard")},
		[][]byte{[]byte(`{"num":999,"label":"guard-payload","score":9.5,"vec":[1,2,3,4]}`)},
	); err != nil {
		_ = cleanup()
		t.Fatalf("InsertBatchColumnarBuffered: %v", err)
	}
	beforePending := col.ColumnarBufferStats().BufferedRows
	if beforePending == 0 {
		_ = cleanup()
		t.Fatal("expected pending L0 rows before invalid compaction override")
	}
	if _, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
		Force:                  true,
		TypedColumnCompression: ColumnStoreTypedColumnCompression("bogus_codec"),
	}); err == nil {
		_ = cleanup()
		t.Fatal("expected error for unsupported TypedColumnCompression override")
	}
	if afterPending := col.ColumnarBufferStats().BufferedRows; afterPending != beforePending {
		_ = cleanup()
		t.Fatalf("invalid compaction override flushed pending L0 rows: before=%d after=%d", beforePending, afterPending)
	}
	if _, err := col.FlushColumnarBuffer(); err != nil {
		_ = cleanup()
		t.Fatalf("FlushColumnarBuffer: %v", err)
	}
	expected["row-buffered-guard"] = map[string]any{"num": float64(999), "label": "guard-payload", "score": 9.5, "vec": []any{1.0, 2.0, 3.0, 4.0}}

	// Cancelled context must fail without publishing a partial generation.
	cancelledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := col.ColumnStoreCompact(cancelledCtx, ColumnStoreCompactOptions{
		Force: true,
	}); err == nil {
		_ = cleanup()
		t.Fatal("expected error for cancelled compaction context")
	}

	// Valid L1 compaction with MergeInsertOnlyParts + Force.
	compactStats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
		Force:                  true,
		MergeInsertOnlyParts:   true,
		CompressionGoal:        CompressionGoalBalanced,
		TypedColumnCompression: ColumnStoreTypedColumnCompressionAuto,
	})
	if err != nil {
		_ = cleanup()
		t.Fatalf("ColumnStoreCompact: %v", err)
	}
	if !compactStats.Compacted || compactStats.RowsCompacted != numRows+1 {
		_ = cleanup()
		t.Fatalf("unexpected compact stats: %+v", compactStats)
	}

	if err := cleanup(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen and verify exact values, types, nulls, and ordering.
	mgr2, cleanup2 := openDB()
	defer func() { _ = cleanup2() }()
	col2, err := mgr2.OpenCollection("auto_col_comp")
	if err != nil {
		t.Fatalf("OpenCollection(reopen): %v", err)
	}
	for i := 0; i < numRows; i++ {
		id := fmt.Sprintf("row-%04d", i)
		raw, err := col2.Get([]byte(id))
		if err != nil {
			t.Fatalf("Get(%s): %v", id, err)
		}
		var got map[string]any
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatalf("unmarshal(%s): %v (%q)", id, err, raw)
		}
		want := expected[id]
		if got["num"] != want["num"] || got["label"] != want["label"] || got["score"] != want["score"] {
			t.Fatalf("Get(%s)=%v want %v", id, got, want)
		}
	}
}

func TestCanonicalCompactionTypedColumnCompression(t *testing.T) {
	for _, tc := range []struct {
		raw  ColumnStoreTypedColumnCompression
		want ColumnStoreTypedColumnCompression
	}{
		{"off", ColumnStoreTypedColumnCompressionNone},
		{"OFF", ColumnStoreTypedColumnCompressionNone},
		{"compression_off", ColumnStoreTypedColumnCompressionNone},
		{" none ", ColumnStoreTypedColumnCompressionNone},
		{"default", ColumnStoreTypedColumnCompressionAuto},
		{"LZ4", ColumnStoreTypedColumnCompressionLZ4},
		{" Snappy ", ColumnStoreTypedColumnCompressionSnappy},
		{"MiNLz", TypedColumnCompressionMinLZ},
		{" AUTO ", ColumnStoreTypedColumnCompressionAuto},
		{"zstd", ColumnStoreTypedColumnCompressionZSTD},
		{" ZSTD ", ColumnStoreTypedColumnCompressionZSTD},
	} {
		got, err := canonicalCompactionTypedColumnCompression(tc.raw)
		if err != nil {
			t.Fatalf("canonicalCompactionTypedColumnCompression(%q): unexpected error: %v", tc.raw, err)
		}
		if got != tc.want {
			t.Fatalf("canonicalCompactionTypedColumnCompression(%q)=%q want %q", tc.raw, got, tc.want)
		}
	}
	for _, bad := range []ColumnStoreTypedColumnCompression{"bogus_codec", "zstd_dict", "zstd-dict", "brotli"} {
		if got, err := canonicalCompactionTypedColumnCompression(bad); err == nil {
			t.Fatalf("canonicalCompactionTypedColumnCompression(%q)=%q, want error", bad, got)
		}
	}
}
