package collections

import (
	"bytes"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"

	"treedb.dev/internal/remotecolumn"
	"treedb.dev/internal/typedcolumn"
)

func TestFORBitpackRemotePointReadValidatesConstantPayload(t *testing.T) {
	// Use enough rows so primary-id column data (>96 KiB) pushes the constant
	// EncodingFORBitpack column section well past the 64 KiB point-read prefix.
	const rows = 12000
	ids := make([]int64, rows)
	scores := make([]int64, rows)
	codes := make([]uint32, rows)
	for i := 0; i < rows; i++ {
		ids[i] = int64(i)
		scores[i] = 4242
		codes[i] = 0
	}
	dict := []string{"steady"}

	part, image, fields, schemaVer := buildTestPFORPartAndImage(
		t, 7081, 4000, ids, dict, codes, scores, typedcolumn.EncodingFORBitpack, false,
	)

	scoreCol := part.Columns["score"]
	if len(scoreCol.Blocks) == 0 {
		t.Fatalf("score column has no blocks")
	}
	g0 := scoreCol.Blocks[0].Granule
	if g0.Encoding != typedcolumn.EncodingFORBitpack || !g0.HasMinMax || g0.Min != 4242 || g0.Max != 4242 {
		t.Fatalf("score block 0 unexpected metadata: enc=%s hasMinMax=%v min=%d max=%d", g0.Encoding, g0.HasMinMax, g0.Min, g0.Max)
	}

	runRemotePointRead := func(t *testing.T, imgBytes []byte, namespace string) ([]columnDeclaredValue, bool, error) {
		t.Helper()
		rootDir := t.TempDir()
		ref := ColumnAssetRef{
			Kind:       ColumnAssetKindTCS1TypedColumnPart,
			Namespace:  namespace,
			Generation: 1,
			PartID:     7081,
			FileID:     1,
			Offset:     0,
			Length:     int64(len(imgBytes)),
			Checksum:   crc32.Checksum(imgBytes, crc32.MakeTable(crc32.Castagnoli)),
		}
		segPath, err := columnAssetSegmentPath(rootDir, ref)
		if err != nil {
			t.Fatalf("columnAssetSegmentPath: %v", err)
		}
		if err := os.MkdirAll(filepath.Dir(segPath), 0o755); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		if err := os.WriteFile(segPath, imgBytes, 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		unreg := remotecolumn.Register(segPath, int64(len(imgBytes)), bytes.NewReader(imgBytes), nil)
		defer unreg()

		readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(rootDir, namespace, ColumnAssetReadIntegritySkipChecksums)
		if err != nil {
			t.Fatalf("newColumnPhysicalAssetReadCacheWithIntegrity: %v", err)
		}
		defer readCache.close()

		adapterOpts := typedColumnAdapterOptions{
			SchemaVersion: schemaVer,
			Fields:        fields,
		}
		return typedColumnPartPointValuesFromRangeReaderWithDictCache(
			adapterOpts,
			ref,
			&readCache,
			0,
			[]bool{false, true},
			nil,
			nil,
		)
	}

	// 1. Valid constant FOR payload succeeds.
	vals, handled, err := runRemotePointRead(t, image.Bytes, "for_valid")
	if err != nil || !handled || len(vals) != 2 || vals[1].Int64 != 4242 {
		t.Fatalf("valid remote point read=(%v,%v,%v) want (score=4242,true,nil)", vals, handled, err)
	}

	// 2. Corrupt the FOR payload header bytes while keeping constant min==max
	// metadata intact in part_descriptor; remote point read must fetch and reject it.
	corrupted := append([]byte(nil), image.Bytes...)
	parsed, err := typedcolumn.ParseColumnPartImageManifest(corrupted, len(corrupted))
	if err != nil {
		t.Fatalf("ParseColumnPartImageManifest: %v", err)
	}
	foundScoreSec := false
	for _, sec := range parsed.Sections {
		if sec.Kind == typedcolumn.ColumnPartImageSectionColumnData && sec.Column == "score" {
			if sec.Offset < 64*1024 {
				t.Fatalf("score data section offset=%d is inside 64 KiB prefix", sec.Offset)
			}
			corrupted[sec.Offset] = 0xFF // corrupt FOR version byte
			foundScoreSec = true
		}
	}
	if !foundScoreSec {
		t.Fatalf("score column data section not found")
	}

	if vals, handled, err := runRemotePointRead(t, corrupted, "for_corrupt"); err == nil {
		t.Fatalf("corrupt constant FOR remote point read succeeded (%v, handled=%v); want fail-closed error", vals, handled)
	}
}
