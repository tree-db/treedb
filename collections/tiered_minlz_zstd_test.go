package collections

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/internal/valuelog"
)

func scanCollectionValueVlogCodecs(t *testing.T, dir string) (minlzFiles, zstdFiles int, totalBytes int64) {
	t.Helper()
	vlogDir := filepath.Join(dir, "maindb", "value_vlog")
	entries, err := os.ReadDir(vlogDir)
	if os.IsNotExist(err) {
		vlogDir = filepath.Join(dir, "value_vlog")
		entries, err = os.ReadDir(vlogDir)
	}
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", vlogDir, err)
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".log") {
			continue
		}
		f, err := os.Open(filepath.Join(vlogDir, entry.Name()))
		if err != nil {
			continue
		}
		info, err := f.Stat()
		if err == nil && info.Size() > 0 {
			totalBytes += info.Size()
			if valuelog.ReaderAtHasBlockCodecFrames(f, info.Size(), valuelog.BlockCodecMinLZ) {
				minlzFiles++
			}
			if valuelog.ReaderAtHasBlockCodecFrames(f, info.Size(), valuelog.BlockCodecZSTD) {
				zstdFiles++
			}
		}
		_ = f.Close()
	}
	return minlzFiles, zstdFiles, totalBytes
}

func makeCollectionTieredDoc(i int, rev int) []byte {
	words := [...]string{
		"alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf", "hotel",
		"india", "juliet", "kilo", "lima", "mike", "november", "oscar", "papa",
		"quebec", "romeo", "sierra", "tango", "uniform", "victor", "whiskey", "xray",
		"yankee", "zulu", "storage", "engine", "compact", "segment", "journal", "pointer",
	}
	var buf bytes.Buffer
	buf.Grow(2048)
	fmt.Fprintf(&buf, `{"id":%d,"rev":%d,"bucket":"b-%02d","status":"ok","notes":"`, i, rev, i%16)
	h := uint64(i*2654435761 + rev*97)
	for j := 0; j < 180; j++ {
		h = h*6364136223846793005 + 1442695040888963407
		if j > 0 {
			buf.WriteByte(' ')
		}
		buf.WriteString(words[(h>>32)%uint64(len(words))])
	}
	buf.WriteString(`"}`)
	return buf.Bytes()
}

func TestCollectionsTieredHotMinLZ_RoundTripAndCompactStorageFull(t *testing.T) {
	t.Setenv("TREEDB_VLOG_HOT_MINLZ", "")
	_ = os.Unsetenv("TREEDB_VLOG_HOT_MINLZ")
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")
	t.Setenv("TREEDB_DISABLE_BACKGROUND_STORAGE_COMPACTION", "1")

	dir := t.TempDir()
	opts := treedb.OptionsForSemantic(treedb.ProfileCommandWALRelaxed, dir)
	opts.ValueLog.Generational.HotBlockCodecMinLZ = true
	opts.ValueLog.PointerThreshold = 64
	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}

	backend, err := db.NativeSemanticBackend()
	if err != nil {
		_ = db.Close()
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(backend)
	meta := &CollectionMeta{
		Name: "events",
		Indexes: []IndexDefinition{{
			Name:      "by_bucket",
			Field:     "bucket",
			ValueType: IndexValueString,
		}},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("events")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const totalDocs = 800
	ids := make([][]byte, totalDocs)
	docs := make([][]byte, totalDocs)
	for i := 0; i < totalDocs; i++ {
		ids[i] = []byte(fmt.Sprintf("ev-%06d", i))
		docs[i] = makeCollectionTieredDoc(i, 1)
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	beforeMinLZ, beforeZSTD, beforeBytes := scanCollectionValueVlogCodecs(t, dir)
	if beforeMinLZ == 0 || beforeZSTD != 0 {
		t.Fatalf("expected hot MinLZ value_vlog after Checkpoint, got minlz=%d zstd=%d bytes=%d", beforeMinLZ, beforeZSTD, beforeBytes)
	}

	// Read + update + scan while hot MinLZ is active.
	for i := 0; i < 32; i++ {
		got, err := col.Get(ids[i])
		if err != nil {
			t.Fatalf("Get(%d) before upgrade: %v", i, err)
		}
		if !bytes.Equal(got, docs[i]) {
			t.Fatalf("Get(%d) mismatch before upgrade", i)
		}
	}
	updatedDoc := makeCollectionTieredDoc(0, 2)
	if matched, modified, err := col.Update(ids[0], func(current []byte) ([]byte, bool, error) {
		return updatedDoc, true, nil
	}); err != nil || !matched || !modified {
		t.Fatalf("Update(0): matched=%v modified=%v err=%v", matched, modified, err)
	}
	docs[0] = updatedDoc
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint(2): %v", err)
	}
	_, _, beforeCompactBytes := scanCollectionValueVlogCodecs(t, dir)

	// CompactStorageFull upgrades all hot MinLZ -> ZSTD and shrinks disk.
	if _, err := db.CompactStorage(context.Background(), treedb.CompactStorageOptions{Mode: treedb.CompactStorageFull}); err != nil {
		t.Fatalf("CompactStorage(Full): %v", err)
	}
	afterMinLZ, afterZSTD, afterBytes := scanCollectionValueVlogCodecs(t, dir)
	if afterMinLZ != 0 || afterZSTD == 0 {
		t.Fatalf("expected 100%% ZSTD after CompactStorageFull, got minlz=%d zstd=%d bytes=%d", afterMinLZ, afterZSTD, afterBytes)
	}
	if afterBytes >= beforeCompactBytes {
		t.Fatalf("expected value_vlog bytes to shrink after CompactStorageFull: before=%d after=%d", beforeCompactBytes, afterBytes)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen and verify 100% read + scan parity.
	db2, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer func() { _ = db2.Close() }()

	backend2, err := db2.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend(reopen): %v", err)
	}
	mgr2 := NewCollectionManager(backend2)
	col2, err := mgr2.OpenCollection("events")
	if err != nil {
		t.Fatalf("OpenCollection(reopen): %v", err)
	}
	for i := 0; i < totalDocs; i++ {
		got, err := col2.Get(ids[i])
		if err != nil {
			t.Fatalf("Get(%d) after reopen: %v", i, err)
		}
		if !bytes.Equal(got, docs[i]) {
			t.Fatalf("Get(%d) mismatch after reopen", i)
		}
	}
	byBucket, err := col2.FindByIndex("by_bucket", "b-00")
	if err != nil {
		t.Fatalf("FindByIndex after reopen: %v", err)
	}
	wantBucket := 0
	for i := 0; i < totalDocs; i++ {
		if i%16 == 0 {
			wantBucket++
		}
	}
	if len(byBucket) != wantBucket {
		t.Fatalf("FindByIndex(b-00) count = %d, want %d", len(byBucket), wantBucket)
	}
}
