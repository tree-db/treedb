package db

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/durabilitycut"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/valuelog"
)

func (idx *leafGenerationRecordLengthIndex) len() int {
	if idx == nil {
		return 0
	}
	return len(idx.offsets)
}

func (idx *leafGenerationRecordLengthIndex) lookup(offset uint64) (uint32, bool) {
	if idx == nil {
		return 0, false
	}
	i := sort.Search(len(idx.offsets), func(i int) bool {
		return uint64(idx.offsets[i]) >= offset
	})
	if i == len(idx.offsets) || uint64(idx.offsets[i]) != offset {
		return 0, false
	}
	return idx.lengths[i], true
}

func TestLeafGenerationRecordLengthIndex_NoteRawIsCopyOnWrite(t *testing.T) {
	db := &DB{}
	seed := &leafGenerationRecordLengthIndex{
		offsets: []uint32{4},
		lengths: []uint32{96},
	}
	db.storeLeafGenerationRecordLengthIndex(7, seed)

	before, ok := db.loadLeafGenerationRecordLengthIndex(7)
	if !ok || before == nil {
		t.Fatal("expected cached record-length index")
	}
	db.noteLeafGenerationRecordLengthRaw(7, 128, 144)

	after, ok := db.loadLeafGenerationRecordLengthIndex(7)
	if !ok || after == nil {
		t.Fatal("expected updated cached record-length index")
	}
	if got, ok := before.lookup(128); ok || got != 0 {
		t.Fatalf("stale reader lookup(128)=(%d,%v), want (0,false)", got, ok)
	}
	if got, ok := after.lookup(128); !ok || got != 144 {
		t.Fatalf("updated reader lookup(128)=(%d,%v), want (144,true)", got, ok)
	}
}

func TestLeafGenerationRecordLengthIndex_NoteRawAllowsOffsetZero(t *testing.T) {
	db := &DB{}
	db.noteLeafGenerationRecordLengthRaw(9, 0, 64)
	idx, ok := db.loadLeafGenerationRecordLengthIndex(9)
	if !ok || idx == nil {
		t.Fatal("expected record-length index for offset-zero entry")
	}
	if got, ok := idx.lookup(0); !ok || got != 64 {
		t.Fatalf("lookup(0)=(%d,%v), want (64,true)", got, ok)
	}
}

func TestLeafGenerationRecordLengthIndex_EmptyFilePublication(t *testing.T) {
	dir := t.TempDir()
	const rawID = 7
	db := &DB{dir: dir}
	source := leafGenerationFallbackPath(dir, rawID)
	if err := os.MkdirAll(filepath.Dir(source), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(source, nil, 0600); err != nil {
		t.Fatal(err)
	}
	path := leafGenerationRecordLengthIndexPath(dir, rawID)
	cleanPath := filepath.Clean(path)
	syncs := 0
	renames := 0
	defer durabilitycut.Install(func(e durabilitycut.Event) error {
		if (e.Point == durabilitycut.BeforeDependencyFileSync || e.Point == durabilitycut.AfterDependencyFileSync ||
			e.Point == durabilitycut.BeforeNewFileDirectorySync || e.Point == durabilitycut.AfterNewFileDirectorySync) &&
			strings.HasPrefix(e.Path, path+".tmp.") {
			syncs++
		}
		if e.Namespace == durabilitycut.NamespaceRename && filepath.Clean(e.NewPath) == cleanPath {
			renames++
		}
		return nil
	})()
	save := func(wantRenames int) {
		t.Helper()
		syncs = 0
		renames = 0
		sourceErr, indexErr := db.persistLeafGenerationRecordLengthIndex(rawID)
		if sourceErr != nil || indexErr != nil || renames != wantRenames || syncs != 0 {
			t.Errorf("persist: source=%v index=%v renames=%d (want %d) file syncs=%d (want 0)", sourceErr, indexErr, renames, wantRenames, syncs)
		}
	}
	save(0)
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("fresh empty sidecar: Lstat error = %v, want absent", err)
	}
	db.noteLeafGenerationRecordLengthRaw(rawID, 4, 128)
	save(1)
	idx, found, err := loadLeafGenerationRecordLengthIndexFile(path, rawID)
	if got, ok := idx.lookup(4); err != nil || !found || !ok || got != 128 {
		t.Fatalf("nonempty sidecar: length=%d found=%t err=%v", got, found, err)
	}
	// An existing sidecar must be replaced even when a later table is empty.
	db.storeLeafGenerationRecordLengthIndex(rawID, &leafGenerationRecordLengthIndex{})
	save(1)
	idx, found, err = loadLeafGenerationRecordLengthIndexFile(path, rawID)
	if err != nil || !found || idx.len() != 0 {
		t.Fatalf("replacement sidecar: entries=%d found=%t err=%v", idx.len(), found, err)
	}
}

func TestLeafGenerationRecordLengthIndex_EmptyFileErrors(t *testing.T) {
	dir := t.TempDir()
	if err := saveLeafGenerationRecordLengthIndexFile(filepath.Join(dir, "missing", "index"), 7, nil); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("missing parent: %v", err)
	}
	if err := saveLeafGenerationRecordLengthIndexFile(filepath.Join(dir, "index"), 7, &leafGenerationRecordLengthIndex{lengths: []uint32{32}}); err == nil {
		t.Error("accepted a malformed zero-offset table")
	}
}

func TestLeafGenerationRecordLengthIndex_EmptyReplacesDanglingSymlink(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "index")
	target := filepath.Join(dir, "missing")
	if err := os.Symlink(target, path); err != nil {
		t.Skipf("cannot create a symlink: %v", err)
	}
	if err := saveLeafGenerationRecordLengthIndexFile(path, 7, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(target); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("replacement followed symlink: %v", err)
	}
	idx, found, err := loadLeafGenerationRecordLengthIndexFile(path, 7)
	if err != nil || !found || idx.len() != 0 {
		t.Fatalf("replacement sidecar: entries=%d found=%t err=%v", idx.len(), found, err)
	}
}

// Decode persisted hints only to verify writer output in compatibility tests.
func loadLeafGenerationRecordLengthIndexFile(path string, rawFileID uint32) (*leafGenerationRecordLengthIndex, bool, error) {
	if path == "" || rawFileID == 0 {
		return nil, false, nil
	}
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, false, nil
		}
		return nil, false, err
	}
	defer func() { _ = f.Close() }()
	const headerSize = 16
	var header [headerSize]byte
	if _, err := io.ReadFull(f, header[:]); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, false, fmt.Errorf("leaf generation record-length index: decode %q: short header", path)
		}
		return nil, false, err
	}
	if string(header[:4]) != leafGenerationRecordLengthIndexMagic {
		return nil, false, fmt.Errorf("leaf generation record-length index: decode %q: bad magic", path)
	}
	version := binary.LittleEndian.Uint32(header[4:8])
	if version != leafGenerationRecordLengthIndexVersion {
		return nil, false, fmt.Errorf("leaf generation record-length index: decode %q: unsupported version %d", path, version)
	}
	gotRawFileID := binary.LittleEndian.Uint32(header[8:12])
	if gotRawFileID != rawFileID {
		return nil, false, fmt.Errorf("leaf generation record-length index: decode %q: raw file id %d != %d", path, gotRawFileID, rawFileID)
	}
	count := int(binary.LittleEndian.Uint32(header[12:16]))
	if count < 0 {
		return nil, false, fmt.Errorf("leaf generation record-length index: decode %q: invalid count %d", path, count)
	}
	if info, err := f.Stat(); err == nil {
		if info.Size() != int64(headerSize+count*8) {
			return nil, false, fmt.Errorf("leaf generation record-length index: decode %q: size mismatch", path)
		}
	}
	idx := &leafGenerationRecordLengthIndex{
		offsets: make([]uint32, count),
		lengths: make([]uint32, count),
	}
	if count == 0 {
		return idx, true, nil
	}
	entriesPerChunk := leafGenerationRecordLengthIndexChunkBytes / 8
	if entriesPerChunk <= 0 {
		entriesPerChunk = 1
	}
	buf := make([]byte, entriesPerChunk*8)
	prev := uint32(0)
	for out := 0; out < count; {
		chunkEntries := count - out
		if chunkEntries > entriesPerChunk {
			chunkEntries = entriesPerChunk
		}
		chunk := buf[:chunkEntries*8]
		if _, err := io.ReadFull(f, chunk); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return nil, false, fmt.Errorf("leaf generation record-length index: decode %q: size mismatch", path)
			}
			return nil, false, err
		}
		for i := 0; i < chunkEntries; i++ {
			base := i * 8
			offset := binary.LittleEndian.Uint32(chunk[base : base+4])
			length := binary.LittleEndian.Uint32(chunk[base+4 : base+8])
			if length == 0 {
				return nil, false, fmt.Errorf("leaf generation record-length index: decode %q: zero length at entry %d", path, out+i)
			}
			if out+i > 0 && offset <= prev {
				return nil, false, fmt.Errorf("leaf generation record-length index: decode %q: offsets not strictly increasing", path)
			}
			prev = offset
			idx.offsets[out+i] = offset
			idx.lengths[out+i] = length
		}
		out += chunkEntries
	}
	return idx, true, nil
}

func TestLeafGenerationRecordLengthIndex_UnreferencedTruncatedTailSurvivesReopenCloseAndPack(t *testing.T) {
	dir := t.TempDir()
	opts := Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
	}
	openWithLeafLog := func(o Options) (*DB, *rewriteWriter) {
		t.Helper()
		d, err := Open(o)
		if err != nil {
			t.Fatalf("Open(%s): %v", o.Dir, err)
		}
		ll := newRewriteWriter(ValueLogDirPath(o.Dir), 0, 0, 64<<20)
		ll.ConfigureLeafLog(LeafLogDirPath(o.Dir), rewriteLeafLogLaneID, 0)
		d.SetLeafPageLog(ll)
		return d, ll
	}

	db, ll1 := openWithLeafLog(opts)
	b := db.NewBatch()
	for i := 0; i < 256; i++ {
		k := fmt.Sprintf("k/%04d", i)
		v := bytes.Repeat([]byte{byte('a' + (i % 26))}, 128)
		if err := b.Set([]byte(k), v); err != nil {
			t.Fatalf("Set %d: %v", i, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync 1: %v", err)
	}
	_ = b.Close()
	if err := ll1.Close(); err != nil {
		t.Fatalf("ll1.Close: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close 1: %v", err)
	}

	matches, err := filepath.Glob(filepath.Join(dir, "leaf_vlog", "value-l*.log"))
	if err != nil || len(matches) == 0 {
		t.Fatalf("expected leaf_vlog segment, matches=%v err=%v", matches, err)
	}
	sort.Strings(matches)
	segPath := matches[len(matches)-1]
	origData, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", segPath, err)
	}
	if len(origData) < valuelog.HeaderSize {
		t.Fatalf("unexpected tiny leaf_vlog segment len=%d", len(origData))
	}
	origSize := int64(len(origData))

	// Simulate a SIGKILL mid-write: append a valid record header declaring a
	// 4096-byte body, followed by only 128 bytes of truncated payload at EOF.
	var hdr [valuelog.HeaderSize]byte
	hdr[4] = valuelog.Version
	binary.LittleEndian.PutUint32(hdr[16:20], 4096)
	truncatedTail := append(hdr[:], bytes.Repeat([]byte{0x5a}, 128)...)
	if err := os.WriteFile(segPath, append(append([]byte(nil), origData...), truncatedTail...), 0o600); err != nil {
		t.Fatalf("WriteFile truncated tail: %v", err)
	}
	// Remove any existing .lenidx sidecar so reopen/persist must rescan disk.
	_ = os.Remove(segPath + leafGenerationRecordLengthIndexSuffix)

	// Reopen 1: all committed keys must remain readable, persist/plan/Close must
	// succeed cleanly without retaining a "record exceeds file size" error.
	db2, ll2 := openWithLeafLog(opts)
	for i := 0; i < 256; i++ {
		k := fmt.Sprintf("k/%04d", i)
		got, err := db2.Get([]byte(k))
		if err != nil {
			t.Fatalf("Get(%s) after truncated tail: %v", k, err)
		}
		want := bytes.Repeat([]byte{byte('a' + (i % 26))}, 128)
		if !bytes.Equal(got, want) {
			t.Fatalf("Get(%s) mismatch", k)
		}
	}
	// Force scanning and persisting record-length index on the segment with the
	// unreferenced truncated tail, then verify plan + Close succeed.
	manifest := loadLeafGenerationManifestOrFatal(t, dir)
	var rawIDs []uint32
	for _, g := range manifest.Generations {
		rawIDs = append(rawIDs, g.FileIDs...)
	}
	if len(rawIDs) == 0 {
		t.Fatalf("expected non-empty leaf generation file IDs")
	}
	db2.persistLeafGenerationRecordLengthIndexes(rawIDs)
	if bgErr := db2.backgroundError(); bgErr != nil {
		t.Fatalf("unexpected retained background error on truncated tail: %v", bgErr)
	}
	if _, err := db2.LeafGenerationPlan(context.Background(), LeafGenerationPlanOptions{Force: true}); err != nil {
		t.Fatalf("LeafGenerationPlan after truncated tail: %v", err)
	}
	// Verify the scanned index via db2 (with trusted committed-extent check)
	// indexed complete records before origSize and excluded the incomplete tail
	// record at origSize+4, while standalone scan without committed-extent proof
	// fails closed.
	idx, err := db2.scanLeafGenerationRecordLengthIndexFromDisk(rawIDs[0])
	if err != nil {
		t.Fatalf("scanLeafGenerationRecordLengthIndexFromDisk: %v", err)
	}
	if idx.len() == 0 {
		t.Fatalf("expected complete records indexed before truncated tail")
	}
	if _, ok := idx.lookup(uint64(origSize + 4)); ok {
		t.Fatalf("truncated tail offset %d must not be indexed", origSize+4)
	}
	if _, err := scanLeafGenerationRecordLengthIndexPath(segPath, page.ValueLogFileID(rawIDs[0])); err == nil {
		t.Fatalf("standalone scanLeafGenerationRecordLengthIndexPath without committed extent must fail closed on truncated tail")
	}

	// Deferred Close flush with no cached or on-disk .lenidx must also validate
	// the unreferenced truncated tail during Close without retaining an error.
	_ = os.Remove(segPath + leafGenerationRecordLengthIndexSuffix)
	db2.leafGenerationRecordLengthMu.Lock()
	clear(db2.leafGenerationRecordLengthByFile)
	db2.leafGenerationRecordLengthMu.Unlock()
	db2.queueDeferredLeafGenerationRecordLengthIndexes(rawIDs)

	if err := ll2.Close(); err != nil {
		t.Fatalf("ll2.Close: %v", err)
	}
	if err := db2.Close(); err != nil {
		t.Fatalf("Close 2 after deferred flush on unreferenced truncated tail: %v", err)
	}

	// Second reopen + new writes + pack + Close must also succeed cleanly.
	db3, ll3 := openWithLeafLog(opts)
	b3 := db3.NewBatch()
	for i := 0; i < 64; i++ {
		if err := b3.Set([]byte(fmt.Sprintf("k/%04d", i)), bytes.Repeat([]byte{'z'}, 128)); err != nil {
			t.Fatalf("Set db3 %d: %v", i, err)
		}
	}
	if err := b3.WriteSync(); err != nil {
		t.Fatalf("WriteSync 3: %v", err)
	}
	_ = b3.Close()
	if _, err := db3.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{Force: true, Sync: true}); err != nil {
		t.Fatalf("LeafGenerationPack after truncated tail: %v", err)
	}
	if err := ll3.Close(); err != nil {
		t.Fatalf("ll3.Close: %v", err)
	}
	if err := db3.Close(); err != nil {
		t.Fatalf("Close 3: %v", err)
	}

	// Contrast: truncating inside a live committed record referenced by all
	// durable roots must fail sidecar persistence (retaining the source error
	// for Close) as well as Open or Get (never silently drop committed data).
	t.Run("referenced_truncated_record_fails_sidecar_persist_and_read", func(t *testing.T) {
		dir2 := t.TempDir()
		opts2 := opts
		opts2.Dir = dir2
		d, ll := openWithLeafLog(opts2)
		for round := 0; round < 2; round++ {
			bw := d.NewBatch()
			for i := 0; i < 256; i++ {
				k := fmt.Sprintf("live/%d/%04d", round, i)
				if err := bw.Set([]byte(k), bytes.Repeat([]byte{'m'}, 128)); err != nil {
					t.Fatalf("Set: %v", err)
				}
			}
			if err := bw.WriteSync(); err != nil {
				t.Fatalf("WriteSync round %d: %v", round, err)
			}
			_ = bw.Close()
		}
		if err := ll.Close(); err != nil {
			t.Fatalf("ll.Close: %v", err)
		}
		if err := d.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		segs, err := filepath.Glob(filepath.Join(dir2, "leaf_vlog", "value-l*.log"))
		if err != nil || len(segs) == 0 {
			t.Fatalf("glob leaf_vlog: %v %v", segs, err)
		}
		sort.Strings(segs)
		targetSeg := segs[len(segs)-1]
		info, err := os.Stat(targetSeg)
		if err != nil || info.Size() <= 128 {
			t.Fatalf("stat %s: size=%v err=%v", targetSeg, info, err)
		}
		if err := os.Truncate(targetSeg, valuelog.HeaderSize+16); err != nil {
			t.Fatalf("Truncate live record: %v", err)
		}
		d2, err := Open(opts2)
		if err != nil {
			return // failing closed at Open when all durable roots reference truncated record is expected
		}
		manifest2 := loadLeafGenerationManifestOrFatal(t, dir2)
		var rawIDs2 []uint32
		for _, g := range manifest2.Generations {
			rawIDs2 = append(rawIDs2, g.FileIDs...)
		}
		d2.persistLeafGenerationRecordLengthIndexes(rawIDs2)
		retainedErr := d2.backgroundError()
		if retainedErr == nil || !strings.Contains(retainedErr.Error(), "record exceeds file size") {
			_ = d2.Close()
			t.Fatalf("expected persistLeafGenerationRecordLengthIndexes to retain committed truncation error, got %v", retainedErr)
		}
		sawReadErr := false
		for i := 0; i < 256; i++ {
			if _, err := d2.Get([]byte(fmt.Sprintf("live/0/%04d", i))); err != nil {
				sawReadErr = true
				break
			}
		}
		if !sawReadErr {
			_ = d2.Close()
			t.Fatalf("expected truncating a live committed leaf record to fail Get")
		}
		if closeErr := d2.Close(); closeErr == nil || !errors.Is(closeErr, retainedErr) {
			t.Fatalf("Close = %v, want retained source error %v", closeErr, retainedErr)
		}
	})

	t.Run("zero_byte_segment_validates_committed_references", func(t *testing.T) {
		dirZ := t.TempDir()
		optsZ := opts
		optsZ.Dir = dirZ
		d, ll := openWithLeafLog(optsZ)
		bw := d.NewBatch()
		for i := 0; i < 64; i++ {
			if err := bw.Set([]byte(fmt.Sprintf("z/%04d", i)), bytes.Repeat([]byte{'q'}, 128)); err != nil {
				t.Fatalf("Set: %v", err)
			}
		}
		if err := bw.WriteSync(); err != nil {
			t.Fatalf("WriteSync: %v", err)
		}
		_ = bw.Close()
		manifestZ := loadLeafGenerationManifestOrFatal(t, dirZ)
		var refRawID uint32
		for _, g := range manifestZ.Generations {
			if len(g.FileIDs) > 0 {
				refRawID = g.FileIDs[0]
				break
			}
		}
		if refRawID == 0 {
			t.Fatal("expected committed leaf generation file ID")
		}
		// Unreferenced 0-byte segment must return an empty index cleanly.
		unreferencedRawID := refRawID + 999
		unrefPath := leafGenerationFallbackPath(dirZ, unreferencedRawID)
		if err := os.WriteFile(unrefPath, nil, 0o600); err != nil {
			t.Fatalf("WriteFile unreferenced 0-byte segment: %v", err)
		}
		idxUnref, err := d.scanLeafGenerationRecordLengthIndexFromDisk(unreferencedRawID)
		if err != nil {
			t.Fatalf("expected unreferenced 0-byte segment to succeed, got %v", err)
		}
		if idxUnref.len() != 0 {
			t.Fatalf("expected empty index for unreferenced 0-byte segment, got %d entries", idxUnref.len())
		}

		// Referenced 0-byte segment must fail closed as source corruption.
		refPath := leafGenerationFallbackPath(dirZ, refRawID)
		if err := os.Truncate(refPath, 0); err != nil {
			t.Fatalf("Truncate referenced segment to 0: %v", err)
		}
		if _, err := d.scanLeafGenerationRecordLengthIndexFromDisk(refRawID); err == nil {
			t.Fatal("expected committed-referenced 0-byte segment to fail closed")
		}
		_ = ll.Close()
		_ = d.Close()
	})

	t.Run("closing_admission_refusal_requeues_for_teardown_without_source_error", func(t *testing.T) {
		dirC := t.TempDir()
		optsC := opts
		optsC.Dir = dirC
		d, ll := openWithLeafLog(optsC)
		bw := d.NewBatch()
		for i := 0; i < 128; i++ {
			if err := bw.Set([]byte(fmt.Sprintf("c/%04d", i)), bytes.Repeat([]byte{'r'}, 128)); err != nil {
				t.Fatalf("Set: %v", err)
			}
		}
		if err := bw.WriteSync(); err != nil {
			t.Fatalf("WriteSync: %v", err)
		}
		_ = bw.Close()
		manifestC := loadLeafGenerationManifestOrFatal(t, dirC)
		var rawID uint32
		for _, g := range manifestC.Generations {
			if len(g.FileIDs) > 0 {
				rawID = g.FileIDs[0]
				break
			}
		}
		if rawID == 0 {
			t.Fatal("expected leaf generation file ID")
		}
		segPathC := leafGenerationFallbackPath(dirC, rawID)
		origC, err := os.ReadFile(segPathC)
		if err != nil {
			t.Fatalf("ReadFile: %v", err)
		}
		var h [valuelog.HeaderSize]byte
		h[4] = valuelog.Version
		binary.LittleEndian.PutUint32(h[16:20], 4096)
		if err := os.WriteFile(segPathC, append(append([]byte(nil), origC...), append(h[:], bytes.Repeat([]byte{0x33}, 32)...)...), 0o600); err != nil {
			t.Fatalf("WriteFile truncated tail: %v", err)
		}
		_ = os.Remove(segPathC + leafGenerationRecordLengthIndexSuffix)
		d.leafGenerationRecordLengthMu.Lock()
		clear(d.leafGenerationRecordLengthByFile)
		d.leafGenerationRecordLengthMu.Unlock()

		// Simulate Close() having closed public snapshot admission before an
		// in-flight checkpoint reaches persistLeafGenerationRecordLengthIndexes.
		d.closing.Store(true)
		d.persistLeafGenerationRecordLengthIndexes([]uint32{rawID})
		if bgErr := d.backgroundError(); bgErr != nil {
			d.closing.Store(false)
			_ = ll.Close()
			_ = d.Close()
			t.Fatalf("expected closing admission refusal to requeue without retaining source error, got %v", bgErr)
		}
		d.leafGenerationRecordLengthMu.Lock()
		_, requeued := d.leafGenerationDeferredRecordLengthFileIDs[rawID]
		d.leafGenerationRecordLengthMu.Unlock()
		if !requeued {
			d.closing.Store(false)
			_ = ll.Close()
			_ = d.Close()
			t.Fatalf("expected rawID=%d requeued for Close teardown flush", rawID)
		}
		// Restore closing=false so Close() runs its full teardown flush path
		// cleanly and persists the requeued sidecar without error.
		d.closing.Store(false)
		if err := ll.Close(); err != nil {
			t.Fatalf("ll.Close: %v", err)
		}
		if err := d.Close(); err != nil {
			t.Fatalf("Close after requeued deferred flush: %v", err)
		}
		if _, err := os.Stat(segPathC + leafGenerationRecordLengthIndexSuffix); err != nil {
			t.Fatalf("expected .lenidx persisted by Close teardown flush: %v", err)
		}
	})

	t.Run("collection_root_truncated_record_fails_closed", func(t *testing.T) {
		dirCol := t.TempDir()
		optsCol := opts
		optsCol.Dir = dirCol
		d, ll := openWithLeafLog(optsCol)
		colMT := memtable.NewAppendOnlyWithEntryCapacity(128)
		for i := 0; i < 128; i++ {
			colMT.Set([]byte(fmt.Sprintf("col/%04d", i)), bytes.Repeat([]byte{'x'}, 128))
		}
		colMT.Freeze()
		if _, _, err := d.PublishOrderedRootGroupWithSystemBuilder([]OrderedRootPublishInput{
			{
				BaseRoot:      0,
				Iter:          colMT.NewIterator(nil, nil),
				StoragePolicy: OrderedRootStorageValueLogLeaves,
			},
		}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
			return mustFrozenRawMemtable(t, maintenanceTestCollectionRootKey, encodeMaintenanceRootID(rootIDs[0])).NewIterator(nil, nil), nil
		}); err != nil {
			t.Fatalf("PublishOrderedRootGroupWithSystemBuilder: %v", err)
		}
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		manifestCol := loadLeafGenerationManifestOrFatal(t, dirCol)
		var colRawID uint32
		for _, g := range manifestCol.Generations {
			if len(g.FileIDs) > 0 {
				colRawID = g.FileIDs[len(g.FileIDs)-1]
			}
		}
		if colRawID == 0 {
			t.Fatal("expected collection leaf generation file ID")
		}
		colSegPath := leafGenerationFallbackPath(dirCol, colRawID)
		if err := os.Truncate(colSegPath, valuelog.HeaderSize+16); err != nil {
			t.Fatalf("Truncate collection leaf segment: %v", err)
		}
		_ = os.Remove(colSegPath + leafGenerationRecordLengthIndexSuffix)
		d.leafGenerationRecordLengthMu.Lock()
		clear(d.leafGenerationRecordLengthByFile)
		d.leafGenerationRecordLengthMu.Unlock()

		committed, err := d.isLeafGenerationRecordCommitted(colRawID, 0, valuelog.HeaderSize+16)
		if err != nil {
			t.Fatalf("isLeafGenerationRecordCommitted: %v", err)
		}
		if !committed {
			t.Fatal("expected truncated leaf record referenced only by collection root to be reported committed")
		}
		if _, err := d.scanLeafGenerationRecordLengthIndexFromDisk(colRawID); err == nil {
			t.Fatal("expected scanLeafGenerationRecordLengthIndexFromDisk to fail closed on collection-referenced truncated leaf")
		}
		_ = ll.Close()
		_ = d.Close()
	})
}
