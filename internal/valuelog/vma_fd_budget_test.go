package valuelog

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"treedb.dev/engine/page"
)

type vlogBudgetSegmentFixture struct {
	id   uint32
	path string
	ptr  page.ValuePtr
	want []byte
}

func vlogBudgetWriteSegment(t *testing.T, dir string, lane, seq uint32, payloadSize int) vlogBudgetSegmentFixture {
	t.Helper()
	id, err := EncodeFileID(lane, seq)
	if err != nil {
		t.Fatalf("EncodeFileID(%d, %d): %v", lane, seq, err)
	}
	path := SegmentPath(dir, id)
	w, err := NewWriter(path, id)
	if err != nil {
		t.Fatalf("NewWriter(%s): %v", path, err)
	}
	want := bytes.Repeat([]byte{byte('a' + (seq % 26))}, payloadSize)
	ptr, err := w.Append(0, nil, uint64(seq), want)
	if err != nil {
		_ = w.Close()
		t.Fatalf("Append(seq=%d): %v", seq, err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Writer.Close(seq=%d): %v", seq, err)
	}
	return vlogBudgetSegmentFixture{
		id:   id,
		path: path,
		ptr:  ptr,
		want: want,
	}
}

func vlogBudgetCountLinuxProcMapsForDir(t *testing.T, dir string) int {
	t.Helper()
	raw, err := os.ReadFile("/proc/self/maps")
	if err != nil {
		t.Fatalf("read /proc/self/maps: %v", err)
	}
	cleanDir := filepath.Clean(dir)
	count := 0
	for _, line := range strings.Split(string(raw), "\n") {
		if strings.Contains(line, cleanDir) {
			count++
		}
	}
	return count
}

func vlogBudgetInspectLinuxProcFDs(t *testing.T, dir string) (totalFDs int, dirFDs int) {
	t.Helper()
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatalf("ReadDir(/proc/self/fd): %v", err)
	}
	cleanDir := filepath.Clean(dir) + string(filepath.Separator)
	for _, entry := range entries {
		totalFDs++
		target, err := os.Readlink(filepath.Join("/proc/self/fd", entry.Name()))
		if err != nil {
			// Ephemeral FDs (including the directory handle used by ReadDir) may
			// close between readdir and readlink.
			continue
		}
		if strings.HasPrefix(target, cleanDir) || target == filepath.Clean(dir) {
			dirFDs++
		}
	}
	return totalFDs, dirFDs
}

func TestValuelogBudget_SealedMmapEvictionChurnVMACeiling(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Logf("skipping mmap VMA ceiling assertions on windows")
		return
	}

	const (
		numSegments = 36
		churnRounds = 12
		payloadSize = 8192
	)

	dir := t.TempDir()
	fixtures := make([]vlogBudgetSegmentFixture, numSegments)
	for i := 0; i < numSegments; i++ {
		fixtures[i] = vlogBudgetWriteSegment(t, dir, ReservedLeafLogLaneID, uint32(i+1), payloadSize)
	}

	info, err := os.Stat(fixtures[0].path)
	if err != nil {
		t.Fatalf("stat fixture segment: %v", err)
	}
	// Make MaxMappedLeafSealedBytes the tight binding budget (~4 segments) while
	// allowing segment-count budget > numSegments so every eviction/re-admission
	// is driven by MaxMappedLeafSealedBytes.
	maxMappedBytes := info.Size() * 4
	withMappedLeafSealedBudget(t, numSegments*2)
	withMappedLeafSealedBytesBudget(t, maxMappedBytes)

	m, err := NewManager(dir)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	closed := false
	t.Cleanup(func() {
		if !closed {
			_ = m.Close()
		}
	})

	if runtime.GOOS == "linux" {
		if vmas := vlogBudgetCountLinuxProcMapsForDir(t, dir); vmas != 0 {
			t.Fatalf("expected 0 /proc/self/maps VMAs before reads, got %d", vmas)
		}
	}

	files := make([]*File, numSegments)
	m.mu.RLock()
	for i, fx := range fixtures {
		f := m.files[fx.id]
		if f == nil {
			m.mu.RUnlock()
			t.Fatalf("segment %d (id=%d) missing from manager", i, fx.id)
		}
		files[i] = f
	}
	m.mu.RUnlock()

	var vmasAfterRound1 int
	for round := 0; round < churnRounds; round++ {
		for i, fx := range fixtures {
			got, err := files[i].ReadAppend(fx.ptr, true, nil)
			if err != nil || !bytes.Equal(got, fx.want) {
				t.Fatalf("round=%d seg=%d ReadAppend failed: err=%v match=%v", round, i, err, bytes.Equal(got, fx.want))
			}
		}
		if round == 0 && runtime.GOOS == "linux" {
			vmasAfterRound1 = vlogBudgetCountLinuxProcMapsForDir(t, dir)
		}
	}

	remaps, deadMappings := m.RemapStats()
	_, _, sealedSegs, sealedBytes, residencyDead, _ := m.MmapResidencyStats()

	if sealedBytes > uint64(maxMappedBytes) {
		t.Fatalf("active sealed mmap bytes=%d exceeds MaxMappedLeafSealedBytes=%d", sealedBytes, maxMappedBytes)
	}
	if sealedSegs == 0 {
		t.Fatalf("expected active sealed mappings > 0 under churn")
	}
	if remaps > uint64(numSegments) {
		t.Fatalf("total remaps=%d exceeds O(segments)=%d after %d rounds (eviction/re-admit must reuse mappings)",
			remaps, numSegments, churnRounds)
	}
	if sealedSegs+residencyDead > uint64(numSegments) {
		t.Fatalf("active(%d) + dead(%d) mappings exceeds O(segments)=%d", sealedSegs, residencyDead, numSegments)
	}
	if deadMappings != residencyDead {
		t.Fatalf("RemapStats deadMappings=%d != MmapResidencyStats dead=%d", deadMappings, residencyDead)
	}
	for i, f := range files {
		if rc := f.remapCount.Load(); rc > 1 {
			t.Fatalf("segment %d remapCount=%d want <= 1", i, rc)
		}
		if dc := f.deadMappingsCount.Load(); dc > 1 {
			t.Fatalf("segment %d deadMappingsCount=%d want <= 1", i, dc)
		}
	}

	if runtime.GOOS == "linux" {
		vmasAfterChurn := vlogBudgetCountLinuxProcMapsForDir(t, dir)
		if vmasAfterRound1 > numSegments {
			t.Fatalf("/proc/self/maps VMAs after round 1=%d exceeds O(segments)=%d", vmasAfterRound1, numSegments)
		}
		if vmasAfterChurn > numSegments {
			t.Fatalf("/proc/self/maps VMAs after %d churn rounds=%d exceeds O(segments)=%d (VMA leak)",
				churnRounds, vmasAfterChurn, numSegments)
		}
		if vmasAfterChurn > vmasAfterRound1 {
			t.Fatalf("/proc/self/maps VMAs grew across churn rounds: round1=%d round%d=%d",
				vmasAfterRound1, churnRounds, vmasAfterChurn)
		}
		t.Logf("linux /proc/self/maps VMAs for dir: round1=%d after%dRounds=%d (segments=%d)",
			vmasAfterRound1, churnRounds, vmasAfterChurn, numSegments)
	} else {
		t.Logf("skipping /proc/self/maps check on %s (cross-platform mapping assertions passed)", runtime.GOOS)
	}

	if err := m.Close(); err != nil {
		t.Fatalf("Manager.Close: %v", err)
	}
	closed = true

	_, _, afterSealedSegs, afterSealedBytes, afterDead, afterDeadBytes := m.MmapResidencyStats()
	if afterSealedSegs != 0 || afterSealedBytes != 0 || afterDead != 0 || afterDeadBytes != 0 {
		t.Fatalf("expected zero mappings after Close, got sealed=(%d,%dB) dead=(%d,%dB)",
			afterSealedSegs, afterSealedBytes, afterDead, afterDeadBytes)
	}
	for i, f := range files {
		if dc := f.deadMappingsCount.Load(); dc != 0 {
			t.Fatalf("segment %d deadMappingsCount after Close=%d want 0", i, dc)
		}
	}
	if runtime.GOOS == "linux" {
		if vmasAfterClose := vlogBudgetCountLinuxProcMapsForDir(t, dir); vmasAfterClose != 0 {
			t.Fatalf("/proc/self/maps VMAs after Close=%d want 0", vmasAfterClose)
		}
	}
}

func TestValuelogBudget_ClosedSetReleasesFDs(t *testing.T) {
	dir := t.TempDir()
	leafDir := filepath.Join(dir, "leaf_vlog")
	if err := os.MkdirAll(leafDir, 0o755); err != nil {
		t.Fatalf("MkdirAll(leafDir): %v", err)
	}

	var baselineTotalFDs int
	if runtime.GOOS == "linux" {
		var baselineDirFDs int
		baselineTotalFDs, baselineDirFDs = vlogBudgetInspectLinuxProcFDs(t, dir)
		if baselineDirFDs != 0 {
			t.Fatalf("expected 0 baseline FDs in temp dir, got %d", baselineDirFDs)
		}
	}

	// Create initial ordinary + leaf segments.
	const initialPerLane = 8
	valueFixtures := make([]vlogBudgetSegmentFixture, 0, initialPerLane+4)
	leafFixtures := make([]vlogBudgetSegmentFixture, 0, initialPerLane+4)
	for i := 1; i <= initialPerLane; i++ {
		valueFixtures = append(valueFixtures, vlogBudgetWriteSegment(t, dir, 0, uint32(i), 1024))
		leafFixtures = append(leafFixtures, vlogBudgetWriteSegment(t, leafDir, ReservedLeafLogLaneID, uint32(i), 4096))
	}

	m, err := NewManager(dir)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	if err := m.AddScanDir(leafDir); err != nil {
		_ = m.Close()
		t.Fatalf("AddScanDir: %v", err)
	}

	// Open Set #1 and exercise reads across both ordinary and leaf segments.
	set1 := m.CurrentSet()
	if set1 == nil {
		_ = m.Close()
		t.Fatal("CurrentSet returned nil")
	}
	var win ReadAheadWindow
	for _, fx := range append(append([]vlogBudgetSegmentFixture(nil), valueFixtures...), leafFixtures...) {
		got, err := set1.ReadUnsafeAppend(fx.ptr, nil)
		if err != nil || !bytes.Equal(got, fx.want) {
			_ = m.Release(set1)
			_ = m.Close()
			t.Fatalf("set1 ReadUnsafeAppend(%s): err=%v match=%v", fx.path, err, bytes.Equal(got, fx.want))
		}
		gotWin, _, err := set1.ReadUnsafeToWithWindow(fx.ptr, nil, &win)
		if err != nil || !bytes.Equal(gotWin, fx.want) {
			_ = m.Release(set1)
			_ = m.Close()
			t.Fatalf("set1 ReadUnsafeToWithWindow(%s): err=%v match=%v", fx.path, err, bytes.Equal(gotWin, fx.want))
		}
	}

	// Rotate: write 4 new segments per lane, refresh, open Set #2, read while
	// Set #1 is still pinned, then release Set #1, remove old segments, and
	// release Set #2.
	for i := initialPerLane + 1; i <= initialPerLane+4; i++ {
		valueFixtures = append(valueFixtures, vlogBudgetWriteSegment(t, dir, 0, uint32(i), 1024))
		leafFixtures = append(leafFixtures, vlogBudgetWriteSegment(t, leafDir, ReservedLeafLogLaneID, uint32(i), 4096))
	}
	if err := m.Refresh(); err != nil {
		_ = m.Release(set1)
		_ = m.Close()
		t.Fatalf("Refresh after rotation: %v", err)
	}
	set2 := m.CurrentSet()
	if set2 == nil {
		_ = m.Release(set1)
		_ = m.Close()
		t.Fatal("CurrentSet(set2) returned nil")
	}
	for _, fx := range []vlogBudgetSegmentFixture{valueFixtures[len(valueFixtures)-1], leafFixtures[len(leafFixtures)-1]} {
		got, err := set2.ReadUnsafeAppend(fx.ptr, nil)
		if err != nil || !bytes.Equal(got, fx.want) {
			_ = m.Release(set1)
			_ = m.Release(set2)
			_ = m.Close()
			t.Fatalf("set2 ReadUnsafeAppend(%s): err=%v match=%v", fx.path, err, bytes.Equal(got, fx.want))
		}
	}

	if runtime.GOOS == "linux" {
		_, activeDirFDs := vlogBudgetInspectLinuxProcFDs(t, dir)
		if activeDirFDs < initialPerLane*2 {
			_ = m.Release(set1)
			_ = m.Release(set2)
			_ = m.Close()
			t.Fatalf("expected active FDs in temp dir >= %d while manager is open, got %d", initialPerLane*2, activeDirFDs)
		}
	}

	if err := m.Release(set1); err != nil {
		_ = m.Release(set2)
		_ = m.Close()
		t.Fatalf("Release(set1): %v", err)
	}
	if err := m.Release(set2); err != nil {
		_ = m.Close()
		t.Fatalf("Release(set2): %v", err)
	}

	// Remove rotated initial segments now that sets are released.
	for i := 0; i < 4; i++ {
		removed, err := m.RemoveSegmentIfUnpinned(valueFixtures[i].id)
		if err != nil || !removed {
			_ = m.Close()
			t.Fatalf("RemoveSegmentIfUnpinned(value %d): removed=%v err=%v", i, removed, err)
		}
	}

	if err := m.Close(); err != nil {
		t.Fatalf("Manager.Close: %v", err)
	}

	curSegs, curBytes, sealedSegs, sealedBytes, deadCount, deadBytes := m.MmapResidencyStats()
	if curSegs != 0 || curBytes != 0 || sealedSegs != 0 || sealedBytes != 0 || deadCount != 0 || deadBytes != 0 {
		t.Fatalf("expected zero mmap residency after Manager.Close, got cur=(%d,%dB) sealed=(%d,%dB) dead=(%d,%dB)",
			curSegs, curBytes, sealedSegs, sealedBytes, deadCount, deadBytes)
	}

	if runtime.GOOS == "linux" {
		afterTotalFDs, afterDirFDs := vlogBudgetInspectLinuxProcFDs(t, dir)
		if afterDirFDs != 0 {
			t.Fatalf("leaked %d open file descriptors under %s after Manager.Close", afterDirFDs, dir)
		}
		if afterTotalFDs > baselineTotalFDs {
			t.Fatalf("process FD count did not return to baseline after Manager.Close: baseline=%d after=%d (delta=%+d)",
				baselineTotalFDs, afterTotalFDs, afterTotalFDs-baselineTotalFDs)
		}
		t.Logf("linux /proc/self/fd baseline=%d afterClose=%d dirFDsAfterClose=%d",
			baselineTotalFDs, afterTotalFDs, afterDirFDs)
	} else {
		t.Logf("skipping /proc/self/fd check on %s (full open/read/rotate/close lifecycle verified for %d segments)",
			runtime.GOOS, len(valueFixtures)+len(leafFixtures))
	}

	// Ensure directory cleanup succeeds cleanly without lingering file handles.
	if entries, err := os.ReadDir(dir); err != nil {
		t.Fatalf("ReadDir(dir) after close: %v", err)
	} else if len(entries) == 0 {
		t.Fatalf("expected segment files to exist in %s, got %s", dir, fmt.Sprint(entries))
	}
}
