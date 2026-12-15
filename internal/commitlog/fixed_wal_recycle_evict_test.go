package commitlog

import (
	"os"
	"path/filepath"
	"testing"

	"treedb.dev/internal/rootpublication"
)

func TestRecycledFixedWALPublishEviction_UnlinksEvictedPrivateFileCleanly(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed creation unsupported")
	}
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = DrainFixedWALRecyclePool(dir) })

	createSeg := func(seq uint64, capBytes int64) (string, rootpublication.StableIdentity) {
		t.Helper()
		p := filepath.Join(dir, CommandSegmentName(0, seq))
		f, err := os.OpenFile(p, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := writeInitializedFixedWAL(f, capBytes); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		id, err := rootpublication.StableIdentityFromFile(f)
		_ = f.Close()
		if err != nil {
			t.Fatal(err)
		}
		return p, id
	}

	// Stage and publish 3 fixed-WAL segments (base, base, 2*base) so the 3rd
	// Publish() evicts one of the smaller private recycle files.
	baseCap := int64(fixedWALDefaultCapacity)
	largeCap := 2 * baseCap

	p1, id1 := createSeg(1, baseCap)
	s1, ok, err := StageRecycledFixedWALSegment(p1, id1, baseCap)
	if err != nil || !ok {
		t.Fatalf("stage 1: ok=%v err=%v", ok, err)
	}
	s1.Publish()

	p2, id2 := createSeg(2, baseCap)
	s2, ok, err := StageRecycledFixedWALSegment(p2, id2, baseCap)
	if err != nil || !ok {
		t.Fatalf("stage 2: ok=%v err=%v", ok, err)
	}
	s2.Publish()

	p3, id3 := createSeg(3, largeCap)
	s3, ok, err := StageRecycledFixedWALSegment(p3, id3, largeCap)
	if err != nil || !ok {
		t.Fatalf("stage 3: ok=%v err=%v", ok, err)
	}
	s3.Publish()

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	recycleCount := 0
	for _, entry := range entries {
		if isFixedWALRecycleName(entry.Name()) {
			recycleCount++
		}
	}
	if recycleCount > maxRecycledFixedWALSegments {
		t.Fatalf("recycle files on disk=%d, want <= %d", recycleCount, maxRecycledFixedWALSegments)
	}

	if err := DrainFixedWALRecyclePool(dir); err != nil {
		t.Fatalf("DrainFixedWALRecyclePool: %v", err)
	}
	entries, err = os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if isFixedWALRecycleName(entry.Name()) {
			t.Fatalf("leaked recycle file %q after DrainFixedWALRecyclePool", entry.Name())
		}
	}
}
