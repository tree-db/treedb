package db

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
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
		headerSize  = 32
		trailerSize = 4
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
		if wantLen := 32 + 8*len(expected1) + 4; len(v2Bytes) != wantLen {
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
		// wrong_sealed_bytes / wrong_first_record_crc).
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
			"unknown_flags",
		} {
			t.Run(scenario, func(t *testing.T) {
				corrupt := append([]byte(nil), v2Bytes...)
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
					meta0 := binary.LittleEndian.Uint32(corrupt[36:40])
					binary.LittleEndian.PutUint32(corrupt[36:40], (meta0&0xFF000000)|1)
					corrupt = e2ResealTLGIV2CRC(corrupt)
				case "non_contiguous_offset":
					binary.LittleEndian.PutUint32(corrupt[32:36], 8) // offsets[0] != 4
					corrupt = e2ResealTLGIV2CRC(corrupt)
				case "wrong_sealed_bytes":
					sealed := binary.LittleEndian.Uint64(corrupt[16:24])
					binary.LittleEndian.PutUint64(corrupt[16:24], sealed+64)
					corrupt = e2ResealTLGIV2CRC(corrupt)
				case "wrong_first_record_crc":
					crc0 := binary.LittleEndian.Uint32(corrupt[24:28])
					binary.LittleEndian.PutUint32(corrupt[24:28], crc0^0xDEADBEEF)
					corrupt = e2ResealTLGIV2CRC(corrupt)
				case "unknown_flags":
					flags := binary.LittleEndian.Uint32(corrupt[28:32])
					binary.LittleEndian.PutUint32(corrupt[28:32], flags|(1<<31))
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
