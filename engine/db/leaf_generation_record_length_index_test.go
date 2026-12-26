package db

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/crc"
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

// Decode persisted TLGI v2 hints to verify writer output in compatibility tests.
func loadLeafGenerationRecordLengthIndexFile(path string, rawFileID uint32) (*leafGenerationRecordLengthIndex, bool, error) {
	if path == "" || rawFileID == 0 {
		return nil, false, nil
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, false, nil
		}
		return nil, false, err
	}
	const (
		headerSize  = leafGenerationRecordLengthIndexHeaderSizeV2
		trailerSize = leafGenerationRecordLengthIndexTrailerSizeV2
	)
	if len(raw) < headerSize+trailerSize {
		return nil, false, fmt.Errorf("leaf generation record-length index: decode %q: short header (%dB)", path, len(raw))
	}
	if string(raw[:4]) != leafGenerationRecordLengthIndexMagic {
		return nil, false, fmt.Errorf("leaf generation record-length index: decode %q: bad magic", path)
	}
	version := binary.LittleEndian.Uint32(raw[4:8])
	if version != 2 {
		return nil, false, fmt.Errorf("leaf generation record-length index: decode %q: unsupported version %d (want 2)", path, version)
	}
	gotRawFileID := binary.LittleEndian.Uint32(raw[8:12])
	if gotRawFileID != rawFileID {
		return nil, false, fmt.Errorf("leaf generation record-length index: decode %q: raw file id %d != %d", path, gotRawFileID, rawFileID)
	}
	count64 := uint64(binary.LittleEndian.Uint32(raw[12:16]))
	wantSize := uint64(headerSize) + count64*8 + uint64(trailerSize)
	if uint64(len(raw)) != wantSize {
		return nil, false, fmt.Errorf("leaf generation record-length index: decode %q: size mismatch got=%d want=%d", path, len(raw), wantSize)
	}
	wantCRC := binary.LittleEndian.Uint32(raw[len(raw)-trailerSize:])
	gotCRC := crc.Checksum(raw[:len(raw)-trailerSize])
	if gotCRC != wantCRC {
		return nil, false, fmt.Errorf("leaf generation record-length index: decode %q: crc32c mismatch got=%#08x want=%#08x", path, gotCRC, wantCRC)
	}
	count := int(count64)
	idx := &leafGenerationRecordLengthIndex{
		offsets: make([]uint32, count),
		lengths: make([]uint32, count),
	}
	prev := uint32(0)
	for i := 0; i < count; i++ {
		base := headerSize + i*8
		offset := binary.LittleEndian.Uint32(raw[base : base+4])
		meta := binary.LittleEndian.Uint32(raw[base+4 : base+8])
		length := meta & 0x00FFFFFF
		if length == 0 {
			return nil, false, fmt.Errorf("leaf generation record-length index: decode %q: zero length at entry %d", path, i)
		}
		if i > 0 && offset <= prev {
			return nil, false, fmt.Errorf("leaf generation record-length index: decode %q: offsets not strictly increasing", path)
		}
		prev = offset
		idx.offsets[i] = offset
		idx.lengths[i] = length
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

type e2ExpectedFrame struct {
	offset      uint64
	expectedLen uint32
	k8          uint8
	grouped     bool
}

func e2BuildTLGIV1(rawFileID uint32, frames []e2ExpectedFrame) []byte {
	buf := make([]byte, 16+len(frames)*8)
	copy(buf[0:4], "TLGI")
	binary.LittleEndian.PutUint32(buf[4:8], 1)
	binary.LittleEndian.PutUint32(buf[8:12], rawFileID)
	binary.LittleEndian.PutUint32(buf[12:16], uint32(len(frames)))
	for i, fr := range frames {
		base := 16 + i*8
		binary.LittleEndian.PutUint32(buf[base:base+4], uint32(fr.offset))
		binary.LittleEndian.PutUint32(buf[base+4:base+8], fr.expectedLen)
	}
	return buf
}

func e2ResealTLGIV2CRC(data []byte) []byte {
	cp := append([]byte(nil), data...)
	if len(cp) >= 36 {
		binary.LittleEndian.PutUint32(cp[len(cp)-4:], crc.Checksum(cp[:len(cp)-4]))
	}
	return cp
}

func e2MakeUngroupedSegmentRecord(rid uint64, payload []byte) []byte {
	rec := make([]byte, valuelog.HeaderSize+len(payload))
	rec[4] = valuelog.Version
	rec[5] = 0 // ungrouped
	binary.LittleEndian.PutUint64(rec[8:16], rid)
	binary.LittleEndian.PutUint32(rec[16:20], uint32(len(payload)))
	copy(rec[valuelog.HeaderSize:], payload)
	binary.LittleEndian.PutUint32(rec[:4], crc.Checksum(rec[4:]))
	return rec
}

func e2WriteMixedLeafSegment(t *testing.T, path string, fileID uint32, codec valuelog.BlockCodec, includeUngrouped bool) []e2ExpectedFrame {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	w, err := valuelog.NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("NewWriter(%s): %v", path, err)
	}
	defer func() { _ = w.Close() }()
	w.SetEncodeSampleStride(0)
	if codec == valuelog.BlockCodecNone {
		w.SetBlockCompression(valuelog.BlockCodecNone, false)
	} else {
		w.SetBlockCompression(codec, true)
	}

	var expected []e2ExpectedFrame
	nextRID := uint64(1)
	appendGrouped := func(k int) {
		t.Helper()
		recs := make([]valuelog.Record, k)
		for i := 0; i < k; i++ {
			recs[i] = valuelog.Record{
				RID:   nextRID,
				Value: bytes.Repeat([]byte(fmt.Sprintf("e2-leaf-%03d-", (int(nextRID)+i)%97)), 48),
			}
			nextRID++
		}
		dst := make([]page.ValuePtr, k)
		w.ResetCompressionHints()
		ptrs, stats, err := w.AppendFrameWithStatsInto(0, nil, recs, dst)
		if err != nil {
			t.Fatalf("AppendFrameWithStatsInto(k=%d): %v", k, err)
		}
		if codec != valuelog.BlockCodecNone && !stats.Kept {
			t.Fatalf("expected codec=%v frame k=%d to compress", codec, k)
		}
		meta, ok := w.LastLeafFrameMeta()
		if !ok {
			t.Fatalf("missing LastLeafFrameMeta after k=%d", k)
		}
		expected = append(expected, e2ExpectedFrame{
			offset:      ptrs[0].Offset,
			expectedLen: meta.ExpectedLen,
			k8:          uint8(k),
			grouped:     true,
		})
	}

	appendGrouped(1)
	appendGrouped(8)
	appendGrouped(255)
	if includeUngrouped {
		raw := e2MakeUngroupedSegmentRecord(nextRID, bytes.Repeat([]byte("ungrouped-leaf-payload-"), 12))
		nextRID++
		ptr, err := w.AppendRawRecord(raw, uint32(len(raw)-4))
		if err != nil {
			t.Fatalf("AppendRawRecord ungrouped: %v", err)
		}
		expected = append(expected, e2ExpectedFrame{
			offset:      ptr.Offset,
			expectedLen: uint32(len(raw) - 4),
			k8:          0,
			grouped:     false,
		})
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	return expected
}

func e2AssertFrameIndexMatches(t *testing.T, fidx *valuelog.LeafFrameIndex, expected []e2ExpectedFrame, wantFast bool) {
	t.Helper()
	if fidx == nil {
		t.Fatal("nil LeafFrameIndex")
	}
	if got, want := fidx.Len(), len(expected); got != want {
		t.Fatalf("LeafFrameIndex.Len() = %d, want %d", got, want)
	}
	if got := fidx.HasFastBlockCodec(); got != wantFast {
		t.Fatalf("LeafFrameIndex.HasFastBlockCodec() = %v, want %v", got, wantFast)
	}
	for i, exp := range expected {
		for _, hint := range []uint32{0, exp.expectedLen} {
			meta, ok := fidx.Lookup(exp.offset, hint)
			if !ok {
				t.Fatalf("entry %d Lookup(offset=%d, hint=%d) failed", i, exp.offset, hint)
			}
			if meta.ExpectedLen != exp.expectedLen {
				t.Fatalf("entry %d ExpectedLen=%d want %d", i, meta.ExpectedLen, exp.expectedLen)
			}
			wantK := exp.k8
			if !exp.grouped {
				wantK = 1
			}
			if meta.Grouped != exp.grouped || meta.K != wantK || meta.RawK8() != exp.k8 {
				t.Fatalf("entry %d meta=%+v rawK8=%d, want grouped=%v K=%d rawK8=%d",
					i, meta, meta.RawK8(), exp.grouped, wantK, exp.k8)
			}
		}
		if _, badOK := fidx.Lookup(exp.offset, exp.expectedLen+4); badOK {
			t.Fatalf("entry %d Lookup accepted mismatched inlineRecordLenHint", i)
		}
	}
}

func TestLeafGenerationFrameIndex_TLGIV2ContiguityCRCAndRetainedFDAuthority(t *testing.T) {
	ctx := context.Background()

	// 1. Live writer population through DB + SetLeafPageLog (fast Snappy vs ZSTD).
	t.Run("live_writer_populates_active_and_sealed_file_frame_index", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			codec    valuelog.BlockCodec
			wantFast bool
		}{
			{"fast_snappy", valuelog.BlockCodecSnappy, true},
			{"dense_zstd", valuelog.BlockCodecZSTD, false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dir := t.TempDir()
				d, err := Open(Options{
					Dir:                        dir,
					Durability:                 DurabilityWALOffRelaxed,
					DisableBackgroundPrune:     true,
					IndexOuterLeavesInValueLog: true,
				})
				if err != nil {
					t.Fatalf("Open: %v", err)
				}
				ll := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
				ll.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
				ll.setLeafBlockCompression(true)
				ll.leafBlockCodec = tc.codec
				ll.blockCompression = true
				ll.blockCodec = tc.codec
				d.SetLeafPageLog(ll)

				b := d.NewBatch()
				for i := 0; i < 320; i++ {
					if err := b.Set([]byte(fmt.Sprintf("live/%04d", i)), bytes.Repeat([]byte{'a' + byte(i%13)}, 96)); err != nil {
						t.Fatal(err)
					}
				}
				if err := b.WriteSync(); err != nil {
					t.Fatal(err)
				}
				_ = b.Close()

				snap := d.AcquireSnapshot()
				if snap == nil || snap.state == nil || snap.state.ValueLogSet == nil {
					t.Fatal("missing snapshot ValueLogSet")
				}
				var leafFiles []*valuelog.File
				for id, f := range snap.state.ValueLogSet.Files {
					lane, _ := valuelog.DecodeFileID(id)
					if lane == rewriteLeafLogLaneID && f != nil {
						leafFiles = append(leafFiles, f)
					}
				}
				if len(leafFiles) == 0 {
					_ = snap.Close()
					t.Fatal("expected registered leaf_vlog file in snapshot")
				}
				sawMultiK := false
				for _, f := range leafFiles {
					fidx := f.LeafFrameIndex()
					if fidx == nil || fidx.Len() == 0 {
						_ = snap.Close()
						t.Fatalf("expected live writer to populate LeafFrameIndex on File %d, got %v", f.ID, fidx)
					}
					if got := fidx.HasFastBlockCodec(); got != tc.wantFast {
						_ = snap.Close()
						t.Fatalf("File %d HasFastBlockCodec=%v, want %v", f.ID, got, tc.wantFast)
					}
					for i := 0; i < fidx.Len(); i++ {
						off, expLen, k8, ok := fidx.Entry(i)
						if !ok || off < 4 || expLen == 0 || k8 == 0 {
							_ = snap.Close()
							t.Fatalf("invalid live entry[%d]=(%d,%d,%d,%v)", i, off, expLen, k8, ok)
						}
						if k8 > 1 {
							sawMultiK = true
						}
					}
				}
				_ = snap.Close()
				if !sawMultiK {
					t.Fatal("expected multi-page commit to emit grouped leaf frames with K > 1")
				}
				if err := ll.Close(); err != nil {
					t.Fatal(err)
				}
				if err := d.Close(); err != nil {
					t.Fatal(err)
				}
			})
		}
	})

	// 2. TLGI v2 persist/reload, v1 transparent upgrade, corruption rejection,
	// warm attachment in persistLeafGenerationRecordLengthIndexWithMode, and
	// retained-FD authority when canonical path is overwritten.
	t.Run("v2_persist_reload_v1_upgrade_corruption_and_retained_fd", func(t *testing.T) {
		dir := t.TempDir()
		d, err := Open(Options{
			Dir:                        dir,
			Durability:                 DurabilityWALOffRelaxed,
			DisableBackgroundPrune:     true,
			IndexOuterLeavesInValueLog: true,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = d.Close() }()

		fileID1, err := valuelog.EncodeFileID(rewriteLeafLogLaneID, 1)
		if err != nil {
			t.Fatal(err)
		}
		rawID1 := page.ValueLogSegmentID(fileID1)
		segPath1 := leafGenerationFallbackPath(dir, rawID1)
		expected1 := e2WriteMixedLeafSegment(t, segPath1, fileID1, valuelog.BlockCodecMinLZ, true)

		if err := d.valueLogManager.RegisterSegment(segPath1, fileID1); err != nil {
			t.Fatalf("RegisterSegment: %v", err)
		}
		set := d.valueLogManager.CurrentSetNoRefresh()
		if set == nil {
			t.Fatal("nil CurrentSetNoRefresh")
		}
		regFile1 := set.Files[fileID1]
		_ = d.valueLogManager.Release(set)
		if regFile1 == nil {
			t.Fatal("registered file missing from CurrentSetNoRefresh")
		}

		// persistLeafGenerationRecordLengthIndexWithMode must scan & warm regFile1 in RAM
		// AND write a valid 32B+8N+4B TLGI v2 .lenidx file.
		srcErr, idxErr := d.persistLeafGenerationRecordLengthIndexWithMode(ctx, rawID1, false)
		if srcErr != nil || idxErr != nil {
			t.Fatalf("persistLeafGenerationRecordLengthIndexWithMode: srcErr=%v idxErr=%v", srcErr, idxErr)
		}
		e2AssertFrameIndexMatches(t, regFile1.LeafFrameIndex(), expected1, true)

		sidecar1 := leafGenerationRecordLengthIndexPath(dir, rawID1)
		v2Bytes, err := os.ReadFile(sidecar1)
		if err != nil {
			t.Fatalf("ReadFile(%s): %v", sidecar1, err)
		}
		if wantLen := leafGenerationRecordLengthIndexHeaderSizeV2 + 8*len(expected1) + leafGenerationRecordLengthIndexTrailerSizeV2; len(v2Bytes) != wantLen {
			t.Fatalf("TLGI v2 byte len=%d, want %d", len(v2Bytes), wantLen)
		}

		// Valid TLGI v2 reload onto a fresh *valuelog.File must perform 0 header-hop scans.
		var hopScans atomic.Int64
		defer e2RegisterLeafGenerationFrameIndexScanHook(func(uint32) {
			hopScans.Add(1)
		})()

		openFreshRetainedFile := func(path string, fid uint32) *valuelog.File {
			t.Helper()
			osFile, err := os.Open(path)
			if err != nil {
				t.Fatalf("Open(%s): %v", path, err)
			}
			t.Cleanup(func() { _ = osFile.Close() })
			return &valuelog.File{ID: fid, Path: path, File: osFile}
		}

		freshValid := openFreshRetainedFile(segPath1, fileID1)
		hopScans.Store(0)
		loadedValid, err := d.ensureLeafGenerationFrameIndexForFile(ctx, freshValid)
		if err != nil {
			t.Fatalf("ensureLeafGenerationFrameIndexForFile(valid v2): %v", err)
		}
		if got := hopScans.Load(); got != 0 {
			t.Fatalf("valid TLGI v2 unexpectedly triggered %d header-hop scans", got)
		}
		e2AssertFrameIndexMatches(t, loadedValid, expected1, true)

		// Dense ZSTD-only segment must persist and reload HasFastBlockCodec=false.
		fileIDZ, err := valuelog.EncodeFileID(rewriteLeafLogLaneID, 2)
		if err != nil {
			t.Fatal(err)
		}
		rawIDZ := page.ValueLogSegmentID(fileIDZ)
		segPathZ := leafGenerationFallbackPath(dir, rawIDZ)
		expectedZ := e2WriteMixedLeafSegment(t, segPathZ, fileIDZ, valuelog.BlockCodecZSTD, false)
		freshZ := openFreshRetainedFile(segPathZ, fileIDZ)
		builtZ, err := d.ensureLeafGenerationFrameIndexForFile(ctx, freshZ)
		if err != nil {
			t.Fatalf("ensureLeafGenerationFrameIndexForFile(zstd missing sidecar): %v", err)
		}
		e2AssertFrameIndexMatches(t, builtZ, expectedZ, false)
		reloadedZ := openFreshRetainedFile(segPathZ, fileIDZ)
		hopScans.Store(0)
		loadedZ, err := d.ensureLeafGenerationFrameIndexForFile(ctx, reloadedZ)
		if err != nil {
			t.Fatalf("ensureLeafGenerationFrameIndexForFile(zstd persisted v2): %v", err)
		}
		if got := hopScans.Load(); got != 0 {
			t.Fatalf("reloaded ZSTD TLGI v2 triggered %d scans, want 0", got)
		}
		e2AssertFrameIndexMatches(t, loadedZ, expectedZ, false)

		// Transparent v1 upgrade + all corruption/mismatch scenarios (including
		// recomputed CRC32C so CRC alone cannot mask wrong_segment / wrong_lengths /
		// wrong_sealed_bytes / wrong_first_record_crc / wrong_last_record_crc /
		// wrong_file_identity).
		for _, scenario := range []string{
			"v1_upgrade",
			"missing",
			"malformed",
			"truncated",
			"bad_crc32c",
			"wrong_segment",
			"wrong_lengths",
			"non_contiguous_offset",
			"wrong_sealed_bytes",
			"wrong_first_record_crc",
			"wrong_last_record_crc",
			"wrong_file_identity",
			"nonzero_reserved",
			"unknown_flags",
		} {
			t.Run(scenario, func(t *testing.T) {
				corrupt := append([]byte(nil), v2Bytes...)
				const hdrEnd = leafGenerationRecordLengthIndexHeaderSizeV2
				switch scenario {
				case "v1_upgrade":
					corrupt = e2BuildTLGIV1(rawID1, expected1)
				case "missing":
					_ = os.Remove(sidecar1)
				case "malformed":
					copy(corrupt[:4], "NOPE")
				case "truncated":
					corrupt = corrupt[:21]
				case "bad_crc32c":
					corrupt[len(corrupt)-1] ^= 0xFF
				case "wrong_segment":
					binary.LittleEndian.PutUint32(corrupt[8:12], rawID1+99)
					corrupt = e2ResealTLGIV2CRC(corrupt)
				case "wrong_lengths":
					meta0 := binary.LittleEndian.Uint32(corrupt[hdrEnd+4 : hdrEnd+8])
					binary.LittleEndian.PutUint32(corrupt[hdrEnd+4:hdrEnd+8], (meta0&0xFF000000)|1)
					corrupt = e2ResealTLGIV2CRC(corrupt)
				case "non_contiguous_offset":
					binary.LittleEndian.PutUint32(corrupt[hdrEnd:hdrEnd+4], 8) // offsets[0] != 4
					corrupt = e2ResealTLGIV2CRC(corrupt)
				case "wrong_sealed_bytes":
					sealed := binary.LittleEndian.Uint64(corrupt[16:24])
					binary.LittleEndian.PutUint64(corrupt[16:24], sealed+64)
					corrupt = e2ResealTLGIV2CRC(corrupt)
				case "wrong_first_record_crc":
					crc0 := binary.LittleEndian.Uint32(corrupt[24:28])
					binary.LittleEndian.PutUint32(corrupt[24:28], crc0^0xDEADBEEF)
					corrupt = e2ResealTLGIV2CRC(corrupt)
				case "wrong_last_record_crc":
					crcN := binary.LittleEndian.Uint32(corrupt[28:32])
					binary.LittleEndian.PutUint32(corrupt[28:32], crcN^0xCAFEBABE)
					corrupt = e2ResealTLGIV2CRC(corrupt)
				case "wrong_file_identity":
					idHash := binary.LittleEndian.Uint64(corrupt[32:40])
					binary.LittleEndian.PutUint64(corrupt[32:40], idHash^0x0102030405060708)
					corrupt = e2ResealTLGIV2CRC(corrupt)
				case "nonzero_reserved":
					binary.LittleEndian.PutUint32(corrupt[44:48], 1)
					corrupt = e2ResealTLGIV2CRC(corrupt)
				case "unknown_flags":
					flags := binary.LittleEndian.Uint32(corrupt[40:44])
					binary.LittleEndian.PutUint32(corrupt[40:44], flags|(1<<31))
					corrupt = e2ResealTLGIV2CRC(corrupt)
				}
				if scenario != "missing" {
					if err := os.WriteFile(sidecar1, corrupt, 0o600); err != nil {
						t.Fatal(err)
					}
				}

				hopScans.Store(0)
				candidate := openFreshRetainedFile(segPath1, fileID1)
				rebuilt, err := d.ensureLeafGenerationFrameIndexForFile(ctx, candidate)
				if err != nil {
					t.Fatalf("ensureLeafGenerationFrameIndexForFile(%s): %v", scenario, err)
				}
				if got := hopScans.Load(); got != 1 {
					t.Fatalf("%s: hopScans=%d, want 1", scenario, got)
				}
				e2AssertFrameIndexMatches(t, rebuilt, expected1, true)

				// Subsequent call on same *valuelog.File uses cached pointer (0 scans).
				hopScans.Store(0)
				cachedAgain, err := d.ensureLeafGenerationFrameIndexForFile(ctx, candidate)
				if err != nil || cachedAgain != rebuilt || hopScans.Load() != 0 {
					t.Fatalf("%s: warm cache miss: err=%v same=%v scans=%d", scenario, err, cachedAgain == rebuilt, hopScans.Load())
				}

				// And the persisted .lenidx on disk must now be upgraded/repaired to valid TLGI v2!
				hopScans.Store(0)
				reopenedAfterRepair := openFreshRetainedFile(segPath1, fileID1)
				loadedAfterRepair, err := d.ensureLeafGenerationFrameIndexForFile(ctx, reopenedAfterRepair)
				if err != nil {
					t.Fatalf("%s: reload repaired v2: %v", scenario, err)
				}
				if got := hopScans.Load(); got != 0 {
					t.Fatalf("%s: repaired v2 reload triggered %d scans, want 0", scenario, got)
				}
				e2AssertFrameIndexMatches(t, loadedAfterRepair, expected1, true)
			})
		}

		// Retained-FD authority: hold open FD to original segPath1, then replace
		// segPath1 AND sidecar1 atomically with a completely different valid segment!
		t.Run("retained_fd_authority", func(t *testing.T) {
			if runtime.GOOS == "windows" {
				t.Skip("Windows cannot rename over an open file handle to simulate POSIX unlink-while-open")
			}
			retainedOSFile, err := os.Open(segPath1)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = retainedOSFile.Close() }()

			replacementTmp := filepath.Join(dir, "replacement.log")
			replacementFrames := e2WriteMixedLeafSegment(t, replacementTmp, fileID1, valuelog.BlockCodecZSTD, false)
			// Add one extra K=2 frame to replacement so both frame count, size, and firstRecordCRC differ.
			if err := os.Rename(replacementTmp, segPath1); err != nil {
				t.Fatal(err)
			}
			d.leafGenerationRecordLengthMu.Lock()
			delete(d.leafGenerationRecordLengthByFile, rawID1)
			d.leafGenerationRecordLengthMu.Unlock()
			if sErr, iErr := d.persistLeafGenerationRecordLengthIndexWithMode(ctx, rawID1, false); sErr != nil || iErr != nil {
				t.Fatalf("persist replacement v2: sErr=%v iErr=%v", sErr, iErr)
			}
			replacementSidecarBytes, err := os.ReadFile(sidecar1)
			if err != nil {
				t.Fatal(err)
			}

			// Retained *valuelog.File still points at canonical Path=segPath1, but its
			// open FD is the original MinLZ+ungrouped segment (expected1)!
			retainedFile := &valuelog.File{ID: fileID1, Path: segPath1, File: retainedOSFile}
			hopScans.Store(0)
			retainedIdx, err := d.ensureLeafGenerationFrameIndexForFile(ctx, retainedFile)
			if err != nil {
				t.Fatalf("ensureLeafGenerationFrameIndexForFile(retained FD): %v", err)
			}
			if got := hopScans.Load(); got != 1 {
				t.Fatalf("retained FD must reject replacement canonical .lenidx and scan retained FD once; scans=%d", got)
			}
			e2AssertFrameIndexMatches(t, retainedIdx, expected1, true)

			// Canonical replacement .lenidx on disk must NOT have been overwritten by the old retained FD scan!
			afterSidecarBytes, err := os.ReadFile(sidecar1)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(afterSidecarBytes, replacementSidecarBytes) {
				t.Fatal("scanning stale retained FD unexpectedly overwrote canonical replacement .lenidx")
			}
			canonicalFile := openFreshRetainedFile(segPath1, fileID1)
			hopScans.Store(0)
			canonicalIdx, err := d.ensureLeafGenerationFrameIndexForFile(ctx, canonicalFile)
			if err != nil || hopScans.Load() != 0 {
				t.Fatalf("canonical replacement v2 reload failed: err=%v scans=%d", err, hopScans.Load())
			}
			e2AssertFrameIndexMatches(t, canonicalIdx, replacementFrames, false)
		})
	})
}

type e2StubPreparedChildRefLog struct {
	fileID uint32
	rawID  uint32
}

func (s *e2StubPreparedChildRefLog) AppendLeafPage([]byte) (page.LeafLogPtr, error) {
	return page.LeafLogPtr{}, errors.New("unused")
}
func (s *e2StubPreparedChildRefLog) Flush() error { return nil }
func (s *e2StubPreparedChildRefLog) Sync() error  { return nil }
func (s *e2StubPreparedChildRefLog) AppendPreparedLeafPageChildRefs(leafPages [][]byte, _ [][]byte, refs []page.ChildRef) ([]page.ChildRef, error) {
	out := refs[:0]
	for i := range leafPages {
		vp := page.ValuePtr{
			FileID: s.fileID,
			Offset: 4,
			Length: page.ValuePtrMarkGrouped(2044, uint8(i)),
		}
		lp, err := page.LeafLogPtrFromValuePtr(vp)
		if err != nil {
			return nil, err
		}
		out = append(out, page.LeafLogChildRef(lp))
	}
	return out, nil
}

func TestE2LeafGenerationFrameIndex_UnknownKHintPreparedChildRefsAndOverflowGuard(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	// 1. Write a real ZSTD grouped segment (K=1, K=8, K=255) on disk and register it.
	fileID, err := valuelog.EncodeFileID(rewriteLeafLogLaneID, 1)
	if err != nil {
		t.Fatal(err)
	}
	rawID := page.ValueLogSegmentID(fileID)
	segPath := leafGenerationFallbackPath(dir, rawID)
	expected := e2WriteMixedLeafSegment(t, segPath, fileID, valuelog.BlockCodecZSTD, false)
	k8Frame := expected[1] // K=8 frame
	if k8Frame.k8 != 8 {
		t.Fatalf("expected second frame K=8, got %+v", k8Frame)
	}

	if err := d.valueLogManager.RegisterSegment(segPath, fileID); err != nil {
		t.Fatalf("RegisterSegment: %v", err)
	}
	set := d.valueLogManager.CurrentSetNoRefresh()
	regFile := set.Files[fileID]
	_ = d.valueLogManager.Release(set)
	if regFile == nil {
		t.Fatal("missing registered file")
	}

	// Simulate single grouped sub-pointer hint via NoteLeafGenerationRecordLength:
	// MUST NOT fabricate Grouped=false, K=1 on regFile.LeafFrameIndex(), and
	// ensureLeafGenerationFrameIndexForFile MUST NOT fast-return non-authoritative
	// cached index; it must scan & seal authoritative K=8 metadata!
	groupedSubPtr := page.ValuePtr{
		FileID: fileID,
		Offset: k8Frame.offset,
		Length: page.ValuePtrMarkGrouped(k8Frame.expectedLen, 3),
	}
	d.NoteLeafGenerationRecordLength(groupedSubPtr)
	if preIdx := regFile.LeafFrameIndex(); preIdx != nil {
		if meta, ok := preIdx.Lookup(k8Frame.offset, k8Frame.expectedLen); ok {
			t.Fatalf("unknown-K grouped hint fabricated Lookup result %+v", meta)
		}
		if preIdx.IsAuthoritative() {
			t.Fatal("unknown-K grouped hint marked LeafFrameIndex authoritative")
		}
	}

	var hopScans atomic.Int64
	defer e2RegisterLeafGenerationFrameIndexScanHook(func(uint32) {
		hopScans.Add(1)
	})()

	fidx, err := d.ensureLeafGenerationFrameIndexForFile(ctx, regFile)
	if err != nil {
		t.Fatalf("ensureLeafGenerationFrameIndexForFile after unknown-K hint: %v", err)
	}
	if got := hopScans.Load(); got != 1 {
		t.Fatalf("expected 1 header-hop scan to resolve unknown-K hint, got %d", got)
	}
	if !fidx.IsAuthoritative() || !fidx.IsSealed() {
		t.Fatalf("resolved index authoritative=%v sealed=%v, want true/true", fidx.IsAuthoritative(), fidx.IsSealed())
	}
	meta8, ok := fidx.Lookup(k8Frame.offset, k8Frame.expectedLen)
	if !ok || !meta8.Grouped || meta8.K != 8 {
		t.Fatalf("Lookup(K=8) = (%+v, %v), want Grouped=true K=8", meta8, ok)
	}
	var sumShares uint32
	for sub := uint8(0); sub < 8; sub++ {
		share, shareOK := meta8.ByteShare(sub)
		if !shareOK || share == 0 {
			t.Fatalf("ByteShare(sub=%d) = (%d, %v), want (>0, true)", sub, share, shareOK)
		}
		sumShares += share
	}
	if sumShares != meta8.PhysicalLen() {
		t.Fatalf("K=8 ByteShare sum=%d want PhysicalLen=%d", sumShares, meta8.PhysicalLen())
	}

	// 2. Mutable authoritative index on a newly-demoted (!writable) *valuelog.File
	// must be promoted to IsSealed() == true and warm CachedSealedHasFastBlockCodec()
	// with 0 disk scans.
	osFile, err := os.Open(segPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = osFile.Close() }()
	demoted := &valuelog.File{ID: fileID, Path: segPath, File: osFile}
	for _, exp := range expected {
		demoted.NoteAppendedLeafFrame(exp.offset, exp.expectedLen, exp.k8, false)
	}
	if demoted.LeafFrameIndex().IsSealed() {
		t.Fatal("expected live-appended LeafFrameIndex to start mutable (!IsSealed)")
	}
	hopScans.Store(0)
	promoted, err := d.ensureLeafGenerationFrameIndexForFile(ctx, demoted)
	if err != nil {
		t.Fatalf("ensureLeafGenerationFrameIndexForFile(demoted): %v", err)
	}
	if got := hopScans.Load(); got != 0 {
		t.Fatalf("promoting mutable authoritative index triggered %d scans, want 0", got)
	}
	if !promoted.IsSealed() {
		t.Fatal("expected ensureLeafGenerationFrameIndexForFile to seal demoted index")
	}
	if has, known := demoted.CachedSealedHasFastBlockCodec(); !known || has {
		t.Fatalf("demoted CachedSealedHasFastBlockCodec=(%v,%v), want (false,true)", has, known)
	}

	// 3. AppendPreparedLeafPageChildRefs fallback batching records grouped K=4
	// (never per-element k8=0).
	fileID2, err := valuelog.EncodeFileID(rewriteLeafLogLaneID, 2)
	if err != nil {
		t.Fatal(err)
	}
	rawID2 := page.ValueLogSegmentID(fileID2)
	segPath2 := leafGenerationFallbackPath(dir, rawID2)
	if err := os.WriteFile(segPath2, []byte("stub"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := d.valueLogManager.RegisterSegment(segPath2, fileID2); err != nil {
		t.Fatal(err)
	}
	stubLog := &leafPageLogWithRecordLengthHints{
		db:            d,
		inner:         &e2StubPreparedChildRefLog{fileID: fileID2, rawID: rawID2},
		skipReadCache: true,
	}
	pages4 := [][]byte{
		bytes.Repeat([]byte{'p'}, page.PageSize),
		bytes.Repeat([]byte{'q'}, page.PageSize),
		bytes.Repeat([]byte{'r'}, page.PageSize),
		bytes.Repeat([]byte{'s'}, page.PageSize),
	}
	refsOut, err := stubLog.AppendPreparedLeafPageChildRefs(pages4, pages4, nil)
	if err != nil || len(refsOut) != 4 {
		t.Fatalf("AppendPreparedLeafPageChildRefs: len=%d err=%v", len(refsOut), err)
	}
	set2 := d.valueLogManager.CurrentSetNoRefresh()
	regFile2 := set2.Files[fileID2]
	_ = d.valueLogManager.Release(set2)
	meta4, ok := regFile2.LeafFrameIndex().Lookup(4, 2044)
	if !ok || !meta4.Grouped || meta4.K != 4 {
		t.Fatalf("AppendPreparedLeafPageChildRefs fallback Lookup = (%+v, %v), want Grouped=true K=4", meta4, ok)
	}

	// 4. Corrupt >4 GiB sparse segment with bodyLen > ^uint32(0) - 16 must fail
	// closed instead of wrapping uint32(expectedLen).
	sparsePath := filepath.Join(dir, "corrupt-4g.log")
	sparseFile, err := os.OpenFile(sparsePath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sparseFile.Close() }()
	if err := sparseFile.Truncate((int64(1) << 32) + 4096); err != nil {
		t.Skipf("sparse >4GiB file unsupported on filesystem: %v", err)
	}
	var badHdr [leafGenerationFrameHeaderHopBytes]byte
	badHdr[4] = valuelog.Version
	badHdr[5] = leafGenerationRecordFlagGrouped
	binary.LittleEndian.PutUint32(badHdr[16:20], ^uint32(0)-3) // +16 wraps uint32!
	badHdr[valuelog.HeaderSize] = valuelog.FrameVersion
	badHdr[valuelog.HeaderSize+2] = 1
	if _, err := sparseFile.WriteAt(badHdr[:], 0); err != nil {
		t.Fatal(err)
	}
	if _, err := scanLeafGenerationFrameIndexWithContext(ctx, &valuelog.File{ID: fileID, Path: sparsePath, File: sparseFile}, nil); err == nil || !strings.Contains(err.Error(), "overflows uint32") {
		t.Fatalf("expected uint32 overflow error on corrupt >4GiB bodyLen, got %v", err)
	}
}

func TestE2AttachCachedLeafFrameIndex_NoQuadraticReplayAcrossCommits(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	ll := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	ll.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	d.SetLeafPageLog(ll)
	defer func() { _ = ll.Close() }()

	for commit := 0; commit < 64; commit++ {
		b := d.NewBatch()
		if err := b.Set([]byte(fmt.Sprintf("q/%04d", commit)), bytes.Repeat([]byte{'a' + byte(commit%23)}, 128)); err != nil {
			t.Fatal(err)
		}
		if err := b.WriteSync(); err != nil {
			t.Fatal(err)
		}
		_ = b.Close()
	}

	segs, err := ll.CurrentLeafPageLogSegmentsSnapshot()
	if err != nil || len(segs) != 1 {
		t.Fatalf("CurrentLeafPageLogSegmentsSnapshot: segs=%+v err=%v", segs, err)
	}
	segID := segs[0].FileID
	rawID := page.ValueLogSegmentID(segID)

	set := d.valueLogManager.CurrentSetNoRefresh()
	regFile := set.Files[segID]
	_ = d.valueLogManager.Release(set)
	if regFile == nil || regFile.LeafFrameIndex() == nil || regFile.LeafFrameIndex().Len() < 64 {
		t.Fatalf("expected active registered file with >=64 frames, got file=%v idx=%v", regFile, regFile != nil && regFile.LeafFrameIndex() != nil)
	}
	baseCount := regFile.LeafFrameIndex().Len()

	// Reattaching an already-synced active segment during repeated commit
	// publication must short-circuit in O(1) without cloning and replaying the
	// entire index on every commit.
	allocs := testing.AllocsPerRun(50, func() {
		d.attachCachedLeafFrameIndexToRegisteredFile(segID)
	})
	if allocs != 0 {
		t.Fatalf("attachCachedLeafFrameIndexToRegisteredFile allocated %.1f objects/call on already-synced %d-frame segment; want 0 (O(1) no-replay)", allocs, baseCount)
	}

	// Simulate a genuinely new tail delta frame recorded in db's index before
	// reaching regFile; attachment must propagate the delta entry cleanly and
	// then return to 0-alloc O(1) steady state.
	lastOff, lastLen, _, ok := regFile.LeafFrameIndex().Entry(baseCount - 1)
	if !ok {
		t.Fatal("missing last entry on active LeafFrameIndex")
	}
	deltaOff := lastOff + uint64(lastLen) + 4
	d.leafGenerationRecordLengthMu.Lock()
	d.leafGenerationRecordLengthByFile[rawID].addFrame(deltaOff, 512, 4, true, true, true)
	d.leafGenerationRecordLengthMu.Unlock()

	d.attachCachedLeafFrameIndexToRegisteredFile(segID)
	meta, found := regFile.LeafFrameIndex().Lookup(deltaOff, 512)
	if !found || !meta.Grouped || meta.K != 4 {
		t.Fatalf("delta frame not propagated by attachCachedLeafFrameIndexToRegisteredFile: meta=%+v found=%v", meta, found)
	}
	if gotAllocs := testing.AllocsPerRun(20, func() {
		d.attachCachedLeafFrameIndexToRegisteredFile(segID)
	}); gotAllocs != 0 {
		t.Fatalf("post-delta attachCachedLeafFrameIndexToRegisteredFile allocated %.1f objects/call, want 0", gotAllocs)
	}
}

func TestE2EnsureLeafGenerationFrameIndex_SuffixOnlyAndIncompleteLiveIndexScansRetainedFD(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	fileID, err := valuelog.EncodeFileID(rewriteLeafLogLaneID, 1)
	if err != nil {
		t.Fatal(err)
	}
	rawID := page.ValueLogSegmentID(fileID)
	segPath := leafGenerationFallbackPath(dir, rawID)
	expected := e2WriteMixedLeafSegment(t, segPath, fileID, valuelog.BlockCodecMinLZ, true)
	if len(expected) < 4 {
		t.Fatalf("expected >=4 frames, got %d", len(expected))
	}

	var hopScans atomic.Int64
	defer e2RegisterLeafGenerationFrameIndexScanHook(func(uint32) {
		hopScans.Add(1)
	})()

	// 1. Writable reopened segment whose live index only observed suffix appends
	// (frames [2..3]) must NOT fast-return incomplete coverage; it must scan the
	// retained FD and merge the missing prefix [0..1].
	if err := d.valueLogManager.RegisterSegment(segPath, fileID); err != nil {
		t.Fatalf("RegisterSegment: %v", err)
	}
	if err := d.valueLogManager.PromoteCurrentWritable(fileID); err != nil {
		t.Fatalf("PromoteCurrentWritable: %v", err)
	}
	set := d.valueLogManager.CurrentSetNoRefresh()
	writableFile := set.Files[fileID]
	_ = d.valueLogManager.Release(set)
	if writableFile == nil || !writableFile.IsCurrentWritable() {
		t.Fatal("expected current writable registered file")
	}
	for _, exp := range expected[2:] {
		writableFile.NoteAppendedLeafFrame(exp.offset, exp.expectedLen, exp.k8, true)
	}
	hopScans.Store(0)
	mergedWritable, err := d.ensureLeafGenerationFrameIndexForFile(ctx, writableFile)
	if err != nil {
		t.Fatalf("ensureLeafGenerationFrameIndexForFile(writable suffix-only): %v", err)
	}
	if got := hopScans.Load(); got != 1 {
		t.Fatalf("writable suffix-only index scans=%d, want 1", got)
	}
	e2AssertFrameIndexMatches(t, mergedWritable, expected, true)

	// Subsequent call on the now-complete writable index must fast-return with 0 scans.
	hopScans.Store(0)
	againWritable, err := d.ensureLeafGenerationFrameIndexForFile(ctx, writableFile)
	if err != nil || hopScans.Load() != 0 {
		t.Fatalf("complete writable index re-scanned: err=%v scans=%d", err, hopScans.Load())
	}
	e2AssertFrameIndexMatches(t, againWritable, expected, true)

	// 2. Non-writable file with suffix-only mutable index must NOT seal the
	// incomplete index; with no sidecar on disk it must scan f.File and seal
	// full coverage.
	_ = os.Remove(leafGenerationRecordLengthIndexPath(dir, rawID))
	osFileSuffix, err := os.Open(segPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = osFileSuffix.Close() }()
	demotedSuffix := &valuelog.File{ID: fileID, Path: segPath, File: osFileSuffix}
	for _, exp := range expected[1:] {
		demotedSuffix.NoteAppendedLeafFrame(exp.offset, exp.expectedLen, exp.k8, true)
	}
	hopScans.Store(0)
	rebuiltSuffix, err := d.ensureLeafGenerationFrameIndexForFile(ctx, demotedSuffix)
	if err != nil {
		t.Fatalf("ensureLeafGenerationFrameIndexForFile(demoted suffix-only): %v", err)
	}
	if got := hopScans.Load(); got != 1 || !rebuiltSuffix.IsSealed() {
		t.Fatalf("demoted suffix-only scans=%d sealed=%v, want 1 and true", got, rebuiltSuffix.IsSealed())
	}
	e2AssertFrameIndexMatches(t, rebuiltSuffix, expected, true)

	// 3. Non-writable file with prefix-only mutable index (starts at offset 4,
	// contiguous through frame 1, but missing frames 2..3 before EOF) must also
	// detect coveredEnd != fileSize and rebuild full coverage instead of sealing.
	_ = os.Remove(leafGenerationRecordLengthIndexPath(dir, rawID))
	osFilePrefix, err := os.Open(segPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = osFilePrefix.Close() }()
	demotedPrefix := &valuelog.File{ID: fileID, Path: segPath, File: osFilePrefix}
	for _, exp := range expected[:2] {
		demotedPrefix.NoteAppendedLeafFrame(exp.offset, exp.expectedLen, exp.k8, true)
	}
	hopScans.Store(0)
	rebuiltPrefix, err := d.ensureLeafGenerationFrameIndexForFile(ctx, demotedPrefix)
	if err != nil {
		t.Fatalf("ensureLeafGenerationFrameIndexForFile(demoted prefix-only): %v", err)
	}
	if got := hopScans.Load(); got != 1 || !rebuiltPrefix.IsSealed() {
		t.Fatalf("demoted prefix-only scans=%d sealed=%v, want 1 and true", got, rebuiltPrefix.IsSealed())
	}
	e2AssertFrameIndexMatches(t, rebuiltPrefix, expected, true)
}

func e2WriteUncompressedSegmentWithExactBodies(t *testing.T, path string, fileID uint32, frameRecords [][]valuelog.Record) []e2ExpectedFrame {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	w, err := valuelog.NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("NewWriter(%s): %v", path, err)
	}
	defer func() { _ = w.Close() }()
	w.SetBlockCompression(valuelog.BlockCodecNone, false)

	var out []e2ExpectedFrame
	for i, recs := range frameRecords {
		dst := make([]page.ValuePtr, len(recs))
		ptrs, _, err := w.AppendFrameWithStatsInto(0, nil, recs, dst)
		if err != nil {
			t.Fatalf("AppendFrameWithStatsInto[%d]: %v", i, err)
		}
		meta, ok := w.LastLeafFrameMeta()
		if !ok {
			t.Fatalf("missing LastLeafFrameMeta[%d]", i)
		}
		out = append(out, e2ExpectedFrame{
			offset:      ptrs[0].Offset,
			expectedLen: meta.ExpectedLen,
			k8:          uint8(len(recs)),
			grouped:     true,
		})
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("Flush(%s): %v", path, err)
	}
	return out
}

func TestE2EnsureLeafGenerationFrameIndex_SameFirstRecordAndSizeLaterKMismatchBypassesReplacementSidecar(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	fileID, err := valuelog.EncodeFileID(rewriteLeafLogLaneID, 1)
	if err != nil {
		t.Fatal(err)
	}
	rawID := page.ValueLogSegmentID(fileID)
	segPath := leafGenerationFallbackPath(dir, rawID)

	// Uncompressed grouped frame body size = 12 (FrameHeader) + 8*K (RIDs) + 4*(K+1) (offsets) + sum(len(Value)) = 16 + 12*K + V.
	// K=1, V=212 -> 16 + 12 + 212 = 240B body.
	// K=2, V=200 (100+100) -> 16 + 24 + 200 = 240B body!
	sharedFrame0 := []valuelog.Record{{RID: 1, Value: bytes.Repeat([]byte("same-first-record-"), 8)}}
	frame1K1 := []valuelog.Record{{RID: 2, Value: bytes.Repeat([]byte("A"), 212)}}
	frame1K2 := []valuelog.Record{
		{RID: 2, Value: bytes.Repeat([]byte("B"), 100)},
		{RID: 3, Value: bytes.Repeat([]byte("C"), 100)},
	}
	sharedTailFrame := []valuelog.Record{{RID: 9, Value: bytes.Repeat([]byte("same-last-record-"), 8)}}

	// Segment A: [sharedFrame0 (K=1), frame1K1 (K=1, 240B body), sharedTailFrame (K=1)].
	origExpected := e2WriteUncompressedSegmentWithExactBodies(t, segPath, fileID, [][]valuelog.Record{
		sharedFrame0,
		frame1K1,
		sharedTailFrame,
	})
	origStat, err := os.Stat(segPath)
	if err != nil {
		t.Fatal(err)
	}

	var retainedOSFile *os.File
	if runtime.GOOS != "windows" {
		var err error
		retainedOSFile, err = os.Open(segPath)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = retainedOSFile.Close() }()
	}

	// Persist Segment A's .lenidx first, then replace segPath with Segment B
	// having identical first record, identical last record, and identical total
	// size, but middle frame changed from K=1 to K=2!
	if sErr, iErr := d.persistLeafGenerationRecordLengthIndexWithMode(ctx, rawID, false); sErr != nil || iErr != nil {
		t.Fatalf("persist Segment A .lenidx: sErr=%v iErr=%v", sErr, iErr)
	}
	staleSidecarA, err := os.ReadFile(leafGenerationRecordLengthIndexPath(dir, rawID))
	if err != nil {
		t.Fatal(err)
	}

	replTmp := filepath.Join(dir, "replacement-same-size-and-ends.log")
	replExpected := e2WriteUncompressedSegmentWithExactBodies(t, replTmp, fileID, [][]valuelog.Record{
		sharedFrame0,
		frame1K2,
		sharedTailFrame,
	})
	replStat, err := os.Stat(replTmp)
	if err != nil {
		t.Fatal(err)
	}
	if origStat.Size() != replStat.Size() || origExpected[1].expectedLen != replExpected[1].expectedLen {
		t.Fatalf("size mismatch: orig=(%d,%d) repl=(%d,%d)", origStat.Size(), origExpected[1].expectedLen, replStat.Size(), replExpected[1].expectedLen)
	}
	if err := os.Rename(replTmp, segPath); err != nil {
		t.Fatal(err)
	}

	var hopScans atomic.Int64
	defer e2RegisterLeafGenerationFrameIndexScanHook(func(uint32) {
		hopScans.Add(1)
	})()

	// Case A: Stale Segment A .lenidx still on disk while segPath now points to
	// Segment B (same firstRecordCRC, same lastRecordCRC, same total size, but
	// different inode/physical identity and middle frame K=2). Opening Segment B
	// must reject stale Segment A .lenidx and scan Segment B to see K=2!
	segBOSFile, err := os.Open(segPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = segBOSFile.Close() }()
	if err := os.WriteFile(leafGenerationRecordLengthIndexPath(dir, rawID), staleSidecarA, 0o600); err != nil {
		t.Fatal(err)
	}
	hopScans.Store(0)
	segBIdx, err := d.ensureLeafGenerationFrameIndexForFile(ctx, &valuelog.File{ID: fileID, Path: segPath, File: segBOSFile})
	if err != nil {
		t.Fatalf("ensureLeafGenerationFrameIndexForFile(Segment B with stale Segment A .lenidx): %v", err)
	}
	if got := hopScans.Load(); got != 1 {
		t.Fatalf("Segment B unexpectedly accepted stale Segment A .lenidx (scans=%d, want 1)", got)
	}
	e2AssertFrameIndexMatches(t, segBIdx, replExpected, true)

	// Case B: Segment B's valid .lenidx is now on disk at segPath.lenidx, while
	// retainedOSFile still points to unlinked Segment A (!os.SameFile).
	// retainedOSFile must NEVER load Segment B's .lenidx and must scan Segment A
	// directly to recover middle frame K=1!
	t.Run("unlinked_retained_fd", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("Windows cannot rename over an open file handle to simulate POSIX unlink-while-open")
		}
		hopScans.Store(0)
		retainedIdx, err := d.ensureLeafGenerationFrameIndexForFile(ctx, &valuelog.File{ID: fileID, Path: segPath, File: retainedOSFile})
		if err != nil {
			t.Fatalf("ensureLeafGenerationFrameIndexForFile(unlinked retained FD): %v", err)
		}
		if got := hopScans.Load(); got != 1 {
			t.Fatalf("unlinked retained FD loaded replacement .lenidx instead of scanning retained FD (scans=%d, want 1)", got)
		}
		e2AssertFrameIndexMatches(t, retainedIdx, origExpected, true)
	})
}

func TestE2UnparseableGroupedRawRecord_FailsClosedWithoutFabricatingUngroupedMetadata(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	ll := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	ll.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	d.SetLeafPageLog(ll)
	defer func() { _ = ll.Close() }()

	b := d.NewBatch()
	if err := b.Set([]byte("seed/0"), bytes.Repeat([]byte("s"), 128)); err != nil {
		t.Fatal(err)
	}
	if err := b.WriteSync(); err != nil {
		t.Fatal(err)
	}
	_ = b.Close()

	if ll.leafW == nil {
		t.Fatal("expected initialized leaf writer after first commit")
	}
	segs, err := ll.CurrentLeafPageLogSegmentsSnapshot()
	if err != nil || len(segs) != 1 {
		t.Fatalf("CurrentLeafPageLogSegmentsSnapshot: segs=%+v err=%v", segs, err)
	}
	set := d.valueLogManager.CurrentSetNoRefresh()
	regFile := set.Files[segs[0].FileID]
	_ = d.valueLogManager.Release(set)
	if regFile == nil {
		t.Fatal("missing registered active leaf file")
	}

	// Build a raw record marked recordFlagGrouped whose body is shorter than
	// FrameHeaderSize (6B < 12B) so its grouped frame header is unparseable,
	// while AppendRawRecord still accepts it for copy-through.
	shortBody := []byte{valuelog.FrameVersion, 0, 4, 0, 1, 2}
	shortGroupedRaw := make([]byte, valuelog.HeaderSize+len(shortBody))
	shortGroupedRaw[4] = valuelog.Version
	shortGroupedRaw[5] = leafGenerationRecordFlagGrouped
	binary.LittleEndian.PutUint32(shortGroupedRaw[16:20], uint32(len(shortBody)))
	copy(shortGroupedRaw[valuelog.HeaderSize:], shortBody)
	binary.LittleEndian.PutUint32(shortGroupedRaw[:4], crc.Checksum(shortGroupedRaw[4:]))

	expectedLen := uint32(len(shortGroupedRaw) - 4)
	ptr, err := ll.leafW.AppendRawRecord(shortGroupedRaw, page.ValuePtrMarkGrouped(expectedLen, 0))
	if err != nil {
		t.Fatalf("AppendRawRecord copy-through failed: %v", err)
	}

	fidx := regFile.LeafFrameIndex()
	if fidx == nil {
		t.Fatal("nil LeafFrameIndex on registered file")
	}
	if fidx.IsAuthoritative() || fidx.AuthoritativeKKnown() {
		t.Fatalf("unparseable grouped AppendRawRecord left index authoritative: IsAuthoritative=%v AuthoritativeKKnown=%v",
			fidx.IsAuthoritative(), fidx.AuthoritativeKKnown())
	}
	if meta, ok := fidx.Lookup(ptr.Offset, expectedLen); ok {
		t.Fatalf("Lookup on unparseable grouped raw record fabricated metadata (%+v, true); want (_, false)", meta)
	}
}

var (
	w13e2CloneBenchSink       *leafGenerationRecordLengthIndex
	w13e2CloneBenchSinkAtomic atomic.Pointer[leafGenerationRecordLengthIndex]
)

type w13e2FrameSnapshot struct {
	fullOffset uint64
	off32      uint32
	high32     uint32
	length     uint32
	k8         uint8
}

type w13e2IndexSnapshot struct {
	entries              []w13e2FrameSnapshot
	hasK8Slice           bool
	hasHighOffsetsSlice  bool
	unknownCodecCount    int
	unknownKCount        int
	hasFastBlockCodec    bool
	codecObserved        bool
	hasUnknownCodecFrame bool
	sealedFileBytes      uint64
	verifiedFileBytes    uint64
	fileIdentityHash     uint64
	firstRecordCRC       uint32
	lastRecordCRC        uint32
	firstRecordCRCKnown  bool
	lastRecordCRCKnown   bool
	fileIdentityKnown    bool
}

func w13e2CaptureIndexSnapshot(idx *leafGenerationRecordLengthIndex) w13e2IndexSnapshot {
	snap := w13e2IndexSnapshot{
		entries:              make([]w13e2FrameSnapshot, len(idx.offsets)),
		hasK8Slice:           idx.k8s != nil,
		hasHighOffsetsSlice:  idx.highOffsets != nil,
		unknownCodecCount:    len(idx.unknownCodecOffsets),
		unknownKCount:        len(idx.unknownKOffsets),
		hasFastBlockCodec:    idx.hasFastBlockCodec,
		codecObserved:        idx.codecObserved,
		hasUnknownCodecFrame: idx.hasUnknownCodecFrame,
		sealedFileBytes:      idx.sealedFileBytes,
		verifiedFileBytes:    idx.verifiedFileBytes,
		fileIdentityHash:     idx.fileIdentityHash,
		firstRecordCRC:       idx.firstRecordCRC,
		lastRecordCRC:        idx.lastRecordCRC,
		firstRecordCRCKnown:  idx.firstRecordCRCKnown,
		lastRecordCRCKnown:   idx.lastRecordCRCKnown,
		fileIdentityKnown:    idx.fileIdentityKnown,
	}
	for i := range idx.offsets {
		var length uint32
		if i < len(idx.lengths) {
			length = idx.lengths[i]
		}
		snap.entries[i] = w13e2FrameSnapshot{
			fullOffset: idx.fullOffsetAt(i),
			off32:      idx.offsets[i],
			high32:     idx.highOffsetAt(i),
			length:     length,
			k8:         idx.k8At(i),
		}
	}
	return snap
}

func w13e2AssertIndexMatchesSnapshot(t *testing.T, label string, idx *leafGenerationRecordLengthIndex, want w13e2IndexSnapshot) {
	t.Helper()
	got := w13e2CaptureIndexSnapshot(idx)
	if len(got.entries) != len(want.entries) {
		t.Fatalf("%s: len(entries)=%d, want %d", label, len(got.entries), len(want.entries))
	}
	for i := range want.entries {
		if got.entries[i] != want.entries[i] {
			t.Fatalf("%s: entry[%d]=%+v, want %+v", label, i, got.entries[i], want.entries[i])
		}
	}
	if got.hasK8Slice != want.hasK8Slice {
		t.Fatalf("%s: hasK8Slice=%v, want %v", label, got.hasK8Slice, want.hasK8Slice)
	}
	if got.hasHighOffsetsSlice != want.hasHighOffsetsSlice {
		t.Fatalf("%s: hasHighOffsetsSlice=%v, want %v", label, got.hasHighOffsetsSlice, want.hasHighOffsetsSlice)
	}
	if got.unknownCodecCount != want.unknownCodecCount || got.unknownKCount != want.unknownKCount {
		t.Fatalf("%s: unknown counts=(%d,%d), want (%d,%d)",
			label, got.unknownCodecCount, got.unknownKCount, want.unknownCodecCount, want.unknownKCount)
	}
	if got.hasFastBlockCodec != want.hasFastBlockCodec ||
		got.codecObserved != want.codecObserved ||
		got.hasUnknownCodecFrame != want.hasUnknownCodecFrame ||
		got.sealedFileBytes != want.sealedFileBytes ||
		got.verifiedFileBytes != want.verifiedFileBytes ||
		got.fileIdentityHash != want.fileIdentityHash ||
		got.firstRecordCRC != want.firstRecordCRC ||
		got.lastRecordCRC != want.lastRecordCRC ||
		got.firstRecordCRCKnown != want.firstRecordCRCKnown ||
		got.lastRecordCRCKnown != want.lastRecordCRCKnown ||
		got.fileIdentityKnown != want.fileIdentityKnown {
		t.Fatalf("%s: scalar metadata mismatch: got=%+v want=%+v", label, got, want)
	}
}

func w13e2BuildSealedRecordLengthIndex(frameCount int, extraCap int, includeHighOffsets bool) *leafGenerationRecordLengthIndex {
	capLen := frameCount + extraCap
	idx := &leafGenerationRecordLengthIndex{
		offsets:             make([]uint32, 0, capLen),
		lengths:             make([]uint32, 0, capLen),
		k8s:                 make([]uint8, 0, capLen),
		hasFastBlockCodec:   true,
		codecObserved:       true,
		fileIdentityHash:    0x9e3779b97f4a7c15,
		firstRecordCRC:      0x11223344,
		lastRecordCRC:       0x55667788,
		firstRecordCRCKnown: true,
		lastRecordCRCKnown:  true,
		fileIdentityKnown:   true,
	}
	if includeHighOffsets {
		idx.highOffsets = make([]uint32, 0, capLen)
	}
	off := uint64(4)
	if includeHighOffsets {
		off = (uint64(1) << 32) | 4
	}
	for i := 0; i < frameCount; i++ {
		expLen := uint32(1024 + (i%17)*64)
		idx.offsets = append(idx.offsets, uint32(off))
		idx.lengths = append(idx.lengths, expLen)
		idx.k8s = append(idx.k8s, uint8(1+(i%16)))
		if includeHighOffsets {
			idx.highOffsets = append(idx.highOffsets, uint32(off>>32))
		}
		off += uint64(expLen) + 4
	}
	if frameCount > 0 {
		idx.sealedFileBytes = off - 4
		idx.verifiedFileBytes = idx.sealedFileBytes
	}
	return idx
}

func TestLeafGenerationRecordLengthIndex_CloneCOWIsolationAndConcurrentRace(t *testing.T) {
	t.Run("sealed_clone_zero_slice_allocs_and_capacity_fence", func(t *testing.T) {
		sealed := w13e2BuildSealedRecordLengthIndex(4096, 4096, true)
		origCap := cap(sealed.offsets)
		if origCap != 8192 {
			t.Fatalf("precondition cap(sealed.offsets)=%d, want 8192", origCap)
		}

		allocs := testing.AllocsPerRun(100, func() {
			w13e2CloneBenchSink = sealed.clone()
		})
		if allocs > 1 {
			t.Fatalf("sealed.clone() allocs=%v, want <= 1 (struct header only, 0 slice copies)", allocs)
		}

		cp := sealed.clone()
		if cap(sealed.offsets) != origCap || cap(sealed.lengths) != origCap || cap(sealed.k8s) != origCap || cap(sealed.highOffsets) != origCap {
			t.Fatalf("clone() mutated receiver slice capacities: got (%d,%d,%d,%d), want all %d",
				cap(sealed.offsets), cap(sealed.lengths), cap(sealed.k8s), cap(sealed.highOffsets), origCap)
		}
		if cap(cp.offsets) != len(cp.offsets) || cap(cp.lengths) != len(cp.lengths) || cap(cp.k8s) != len(cp.k8s) || cap(cp.highOffsets) != len(cp.highOffsets) {
			t.Fatalf("clone() slices not capacity-fenced: len=(%d,%d,%d,%d) cap=(%d,%d,%d,%d)",
				len(cp.offsets), len(cp.lengths), len(cp.k8s), len(cp.highOffsets),
				cap(cp.offsets), cap(cp.lengths), cap(cp.k8s), cap(cp.highOffsets))
		}
		if &cp.offsets[0] != &sealed.offsets[0] ||
			&cp.lengths[0] != &sealed.lengths[0] ||
			&cp.k8s[0] != &sealed.k8s[0] ||
			&cp.highOffsets[0] != &sealed.highOffsets[0] {
			t.Fatal("expected clone() to share capacity-fenced backing arrays with sealed receiver")
		}

		// Empty pre-allocated slices must stay nil on the clone so spare capacity is never pinned.
		emptyPrealloc := &leafGenerationRecordLengthIndex{
			offsets:     make([]uint32, 0, 64),
			lengths:     make([]uint32, 0, 64),
			k8s:         make([]uint8, 0, 64),
			highOffsets: make([]uint32, 0, 64),
		}
		emptyClone := emptyPrealloc.clone()
		if emptyClone.offsets != nil || emptyClone.lengths != nil || emptyClone.k8s != nil || emptyClone.highOffsets != nil {
			t.Fatalf("expected nil slices on empty pre-allocated clone, got non-nil (%v,%v,%v,%v)",
				emptyClone.offsets != nil, emptyClone.lengths != nil, emptyClone.k8s != nil, emptyClone.highOffsets != nil)
		}
	})

	t.Run("asymmetric_offsets_lengths_error_fixtures", func(t *testing.T) {
		// Error-injection tests (leaf_generation_pack_test.go:190 and compact_storage_test.go:3608)
		// construct tables with len(offsets)==1 && lengths==nil (or vice versa).
		asymA := &leafGenerationRecordLengthIndex{
			offsets: []uint32{4},
			lengths: nil,
		}
		cpA := asymA.clone()
		if len(cpA.offsets) != 1 || cpA.offsets[0] != 4 || cap(cpA.offsets) != 1 || cpA.lengths != nil {
			t.Fatalf("asymmetric clone A mismatch: offsets=%v (cap=%d) lengths=%v", cpA.offsets, cap(cpA.offsets), cpA.lengths)
		}
		db := &DB{}
		db.storeLeafGenerationRecordLengthIndex(77, asymA)
		loadedA, ok := db.loadLeafGenerationRecordLengthIndex(77)
		if !ok || loadedA == nil || len(loadedA.offsets) != 1 || loadedA.lengths != nil {
			t.Fatalf("loaded asymmetric A mismatch: ok=%v loaded=%+v", ok, loadedA)
		}
		if err := saveLeafGenerationRecordLengthIndexFile(filepath.Join(t.TempDir(), "asym.lenidx"), 77, loadedA); err == nil {
			t.Fatal("expected offset/length mismatch error from saveLeafGenerationRecordLengthIndexFile")
		}

		asymB := &leafGenerationRecordLengthIndex{
			offsets: nil,
			lengths: []uint32{32},
		}
		cpB := asymB.clone()
		if cpB.offsets != nil || len(cpB.lengths) != 1 || cpB.lengths[0] != 32 || cap(cpB.lengths) != 1 {
			t.Fatalf("asymmetric clone B mismatch: offsets=%v lengths=%v (cap=%d)", cpB.offsets, cpB.lengths, cap(cpB.lengths))
		}
	})

	t.Run("idempotent_noop_and_map_only_upgrade_preserve_shared_slices_zero_allocs", func(t *testing.T) {
		orig := w13e2BuildSealedRecordLengthIndex(32, 32, false)
		snap := orig.clone()
		snapExpected := w13e2CaptureIndexSnapshot(snap)
		firstOff := orig.fullOffsetAt(0)
		firstLen := orig.lengths[0]
		firstK8 := orig.k8At(0)

		noopAllocs := testing.AllocsPerRun(50, func() {
			if changed := orig.addFrame(firstOff, firstLen, firstK8, true, true, true); changed {
				t.Fatal("expected idempotent addFrame to return false")
			}
		})
		if noopAllocs != 0 {
			t.Fatalf("idempotent no-op addFrame allocs=%v, want 0", noopAllocs)
		}
		if &orig.offsets[0] != &snap.offsets[0] || &orig.lengths[0] != &snap.lengths[0] || &orig.k8s[0] != &snap.k8s[0] {
			t.Fatal("idempotent no-op addFrame unnecessarily unshared backing slices")
		}
		w13e2AssertIndexMatchesSnapshot(t, "snap after idempotent no-op", snap, snapExpected)

		// Map-only authority upgrade (return upgraded == true when lengths[i] == length && curK8 == nextK8)
		// must isolate maps across clones while keeping shared backing slices uncopied.
		hintIdx := &leafGenerationRecordLengthIndex{}
		if !hintIdx.addFrame(4, 96, 0, false, false, false) {
			t.Fatal("expected initial unknown-codec/unknown-K addFrame to return true")
		}
		hintSnap := hintIdx.clone()
		hintSnapExpected := w13e2CaptureIndexSnapshot(hintSnap)
		if &hintIdx.offsets[0] != &hintSnap.offsets[0] || &hintIdx.lengths[0] != &hintSnap.lengths[0] {
			t.Fatal("expected hintIdx and hintSnap to share offsets/lengths before upgrade")
		}
		if upgraded := hintIdx.addFrame(4, 96, 0, false, true, true); !upgraded {
			t.Fatal("expected metadata authority upgrade to return true")
		}
		if len(hintIdx.unknownCodecOffsets) != 0 || len(hintIdx.unknownKOffsets) != 0 {
			t.Fatalf("expected upgraded maps empty on hintIdx, got (%d,%d)", len(hintIdx.unknownCodecOffsets), len(hintIdx.unknownKOffsets))
		}
		if &hintIdx.offsets[0] != &hintSnap.offsets[0] || &hintIdx.lengths[0] != &hintSnap.lengths[0] {
			t.Fatal("map-only authority upgrade unnecessarily unshared offsets/lengths slices")
		}
		w13e2AssertIndexMatchesSnapshot(t, "hintSnap after sibling map-only upgrade", hintSnap, hintSnapExpected)
	})

	t.Run("cow_snapshot_isolation_across_append_insert_inplace_and_lazy_growth", func(t *testing.T) {
		// Start with spare capacity on orig (cap=64, len=4) to verify mutating either
		// orig (which kept cap > len) or a capacity-fenced clone never leaks across clones.
		orig := &leafGenerationRecordLengthIndex{
			offsets: make([]uint32, 0, 64),
			lengths: make([]uint32, 0, 64),
		}
		for _, rec := range [][2]uint64{{16, 80}, {128, 96}, {256, 112}, {512, 128}} {
			if !orig.add(rec[0], uint32(rec[1])) {
				t.Fatalf("seed add(%d,%d) failed", rec[0], rec[1])
			}
		}
		snap0 := orig.clone()
		wantSnap0 := w13e2CaptureIndexSnapshot(snap0)

		// 1. Tail append on orig (with spare capacity) + tail append directly on a clone.
		cloneTail := orig.clone()
		if !orig.add(1024, 144) {
			t.Fatal("expected tail append on orig to succeed")
		}
		if !cloneTail.add(2048, 160) {
			t.Fatal("expected tail append on cloneTail to succeed")
		}
		w13e2AssertIndexMatchesSnapshot(t, "snap0 after tail appends", snap0, wantSnap0)
		if got, ok := orig.lookup(1024); !ok || got != 144 {
			t.Fatalf("orig lookup(1024)=(%d,%v), want (144,true)", got, ok)
		}
		if _, ok := orig.lookup(2048); ok {
			t.Fatal("orig observed cloneTail append")
		}
		if _, ok := cloneTail.lookup(1024); ok {
			t.Fatal("cloneTail observed orig append")
		}

		// 2. Out-of-order mid-slice insert AND head (index 0) insert.
		snap1 := orig.clone()
		wantSnap1 := w13e2CaptureIndexSnapshot(snap1)
		cloneInsert := orig.clone()
		if !orig.addFrame(64, 40, 3, true, true, true) {
			t.Fatal("expected mid-slice insert on orig to succeed")
		}
		if !orig.addFrame(4, 10, 2, true, true, true) {
			t.Fatal("expected head insert at offset 4 on orig to succeed")
		}
		if !cloneInsert.addFrame(384, 72, 5, false, true, true) {
			t.Fatal("expected mid-slice insert on cloneInsert to succeed")
		}
		w13e2AssertIndexMatchesSnapshot(t, "snap0 after mid/head inserts", snap0, wantSnap0)
		w13e2AssertIndexMatchesSnapshot(t, "snap1 after mid/head inserts", snap1, wantSnap1)
		if got, ok := orig.lookup(4); !ok || got != 10 || orig.k8At(0) != 2 {
			t.Fatalf("orig head entry=(%d,%v,k8=%d), want (10,true,2)", got, ok, orig.k8At(0))
		}
		if _, ok := cloneInsert.lookup(4); ok {
			t.Fatal("cloneInsert observed orig head insert")
		}

		// 3. In-place lengths[i] and k8s[i] upgrade on existing offset.
		snap2 := orig.clone()
		wantSnap2 := w13e2CaptureIndexSnapshot(snap2)
		if !orig.addFrame(128, 222, 11, true, true, true) {
			t.Fatal("expected in-place length/k8 update on orig to succeed")
		}
		w13e2AssertIndexMatchesSnapshot(t, "snap2 after in-place length/k8 update", snap2, wantSnap2)
		if got, ok := orig.lookup(128); !ok || got != 222 {
			t.Fatalf("orig updated lookup(128)=(%d,%v), want (222,true)", got, ok)
		}

		// 4. Lazy k8s growth (ensureK8Slice) and lazy highOffsets growth (ensureHighOffsetsSlice),
		// both through addFrame and direct helper calls on clones whose k8s/highOffsets start nil.
		snapNoK8NoHigh := snap0.clone()
		cloneLazyK8 := snap0.clone()
		if !cloneLazyK8.addFrame(128, 96, 9, true, true, true) {
			t.Fatal("expected lazy k8s upgrade on cloneLazyK8 to succeed")
		}
		cloneDirectK8 := snap0.clone()
		cloneDirectK8.ensureK8Slice()
		cloneDirectK8.k8s[0] = 13
		// Also test direct ensureK8Slice when k8s is already populated on a shared index.
		snap2DirectK8 := snap2.clone()
		snap2DirectK8.ensureK8Slice()
		snap2DirectK8.k8s[0] = 99

		cloneLazyHigh := snap0.clone()
		highOff := (uint64(3) << 32) | 64
		if !cloneLazyHigh.addFrame(highOff, 300, 4, true, true, true) {
			t.Fatal("expected >4GiB frame append on cloneLazyHigh to succeed")
		}
		cloneMidHigh := cloneLazyHigh.clone()
		wantLazyHigh := w13e2CaptureIndexSnapshot(cloneLazyHigh)
		if !cloneMidHigh.addFrame((uint64(2)<<32)|32, 260, 6, true, true, true) {
			t.Fatal("expected >4GiB mid-slice insert on cloneMidHigh to succeed")
		}
		cloneDirectHigh := cloneLazyHigh.clone()
		cloneDirectHigh.ensureHighOffsetsSlice()
		cloneDirectHigh.highOffsets[0] = 77

		w13e2AssertIndexMatchesSnapshot(t, "snap0 after lazy k8/highOffsets mutations", snap0, wantSnap0)
		w13e2AssertIndexMatchesSnapshot(t, "snapNoK8NoHigh after lazy k8/highOffsets mutations", snapNoK8NoHigh, wantSnap0)
		w13e2AssertIndexMatchesSnapshot(t, "snap2 after direct ensureK8Slice write", snap2, wantSnap2)
		w13e2AssertIndexMatchesSnapshot(t, "cloneLazyHigh after >4GiB mid-slice insert & direct ensureHighOffsetsSlice", cloneLazyHigh, wantLazyHigh)
	})

	t.Run("concurrent_16_goroutine_load_store_merge_note_race_stress", func(t *testing.T) {
		db := &DB{}
		const numFiles = 4
		for rawID := uint32(1); rawID <= numFiles; rawID++ {
			seed := w13e2BuildSealedRecordLengthIndex(64, 32, rawID%2 == 0)
			db.storeLeafGenerationRecordLengthIndex(rawID, seed)
		}

		const (
			workers = 16
			iters   = 250
		)
		start := make(chan struct{})
		var wg sync.WaitGroup
		errCh := make(chan error, workers)

		for g := 0; g < workers; g++ {
			g := g
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				for it := 0; it < iters; it++ {
					rawID := uint32(1 + ((g + it) % numFiles))
					switch (g + it) % 5 {
					case 0, 1:
						// Concurrent RLock load + repeated clone + post-yield immutability check.
						loaded, ok := db.loadLeafGenerationRecordLengthIndex(rawID)
						if !ok || loaded == nil {
							errCh <- fmt.Errorf("g=%d it=%d: missing index for rawID=%d", g, it, rawID)
							return
						}
						before := w13e2CaptureIndexSnapshot(loaded)
						subClone := loaded.clone()
						for j := 1; j < len(before.entries); j++ {
							if before.entries[j].fullOffset <= before.entries[j-1].fullOffset {
								errCh <- fmt.Errorf("g=%d it=%d: non-increasing offsets %d <= %d",
									g, it, before.entries[j].fullOffset, before.entries[j-1].fullOffset)
								return
							}
						}
						_ = loaded.toLeafFrameIndex(false)
						runtime.Gosched()
						after := w13e2CaptureIndexSnapshot(loaded)
						subSnap := w13e2CaptureIndexSnapshot(subClone)
						if len(after.entries) != len(before.entries) || len(subSnap.entries) != len(before.entries) {
							errCh <- fmt.Errorf("g=%d it=%d: loaded snapshot length mutated concurrently", g, it)
							return
						}
						for j := range before.entries {
							if after.entries[j] != before.entries[j] || subSnap.entries[j] != before.entries[j] {
								errCh <- fmt.Errorf("g=%d it=%d: entry[%d] mutated after load: before=%+v after=%+v sub=%+v",
									g, it, j, before.entries[j], after.entries[j], subSnap.entries[j])
								return
							}
						}
					case 2:
						// Concurrent Lock frame appends, out-of-order mid-slice inserts, idempotent repeats, and >4GiB offsets.
						off := uint64(4 + ((it*37+g*13)%512)*128)
						if it%7 == 0 {
							off |= uint64(1+(it%3)) << 32
						}
						expLen := uint32(96 + ((it+g)%9)*32)
						k8 := uint8((it + g) % 12)
						db.noteLeafGenerationFrameRawWithKnown(rawID, off, expLen, k8, it%2 == 0, it%3 != 0, it%4 != 0)
						// Follow immediately with an idempotent repeat.
						db.noteLeafGenerationFrameRawWithKnown(rawID, off, expLen, k8, it%2 == 0, true, true)
					case 3:
						// Concurrent mergeLeafGenerationRecordLengthIndex + post-merge mutation of caller's src.
						src := &leafGenerationRecordLengthIndex{
							offsets: make([]uint32, 0, 8),
							lengths: make([]uint32, 0, 8),
						}
						baseOff := uint64(8 + ((it*19+g*7)%256)*256)
						src.addFrame(baseOff, 128, uint8(1+(it%8)), true, true, true)
						src.addFrame(baseOff+160, 144, 0, false, false, false)
						db.mergeLeafGenerationRecordLengthIndex(rawID, src)
						src.addFrame(baseOff, 999, 15, true, true, true)
					case 4:
						// Concurrent storeLeafGenerationRecordLengthIndex + post-store mutation of caller's idx.
						fresh := w13e2BuildSealedRecordLengthIndex(16+(it%16), 16, it%3 == 0)
						db.storeLeafGenerationRecordLengthIndex(rawID, fresh)
						// Mutate caller-owned fresh immediately after store (append, mid-insert, in-place update).
						fresh.addFrame(2, 48, 2, true, true, true)
						fresh.addFrame(fresh.fullOffsetAt(len(fresh.offsets)-1)+512, 256, 7, true, true, true)
						fresh.addFrame(fresh.fullOffsetAt(1), 777, 14, true, true, true)
					}
				}
			}()
		}

		close(start)
		wg.Wait()
		close(errCh)
		for err := range errCh {
			if err != nil {
				t.Fatal(err)
			}
		}
	})
}

func BenchmarkLeafGenerationRecordLengthIndexClone(b *testing.B) {
	sealed := w13e2BuildSealedRecordLengthIndex(4096, 0, false)
	w13e2CloneBenchSink = sealed.clone()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		w13e2CloneBenchSink = sealed.clone()
	}
}

func BenchmarkLeafGenerationRecordLengthIndexCloneParallelLoad(b *testing.B) {
	d := &DB{}
	sealed := w13e2BuildSealedRecordLengthIndex(4096, 0, false)
	d.storeLeafGenerationRecordLengthIndex(1, sealed)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var local *leafGenerationRecordLengthIndex
		for pb.Next() {
			local, _ = d.loadLeafGenerationRecordLengthIndex(1)
		}
		w13e2CloneBenchSinkAtomic.Store(local)
	})
}
