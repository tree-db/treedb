package valuelog

import (
	"bytes"
	"errors"
	"testing"

	"treedb.dev/engine/page"
)

func TestGroupedFrameSnapshotWindow(t *testing.T) {
	f, ptrs, want := openGroupedCompressedFileReadFallbackFixture(t)
	var w ReadAheadWindow
	defer w.Reset()
	dst := make([]byte, 0, len(want[0]))
	read := func(p page.ValuePtr, verify bool) ([]byte, error) {
		v, used, err := f.readAtWithDictToWithWindow(p, verify, dst, &w)
		if err == nil && !used {
			t.Fatal("expected caller-owned copy")
		}
		return v, err
	}
	check := func(i int, verify bool) {
		t.Helper()
		v, err := read(ptrs[i], verify)
		if err != nil || !bytes.Equal(v, want[i]) {
			t.Fatalf("record %d mismatch, err=%v", i, err)
		}
		clear(v)
	}
	check(0, true)
	if w.frame != nil {
		t.Fatal("ordinary scan retained a frame")
	}
	w.EnableSnapshotFrameReuse()
	check(0, false)
	if len(w.frame.encoded) != 0 {
		t.Fatal("unchecked read populated cache")
	}
	check(0, true)
	if len(w.frame.encoded) == 0 {
		t.Fatal("verified frame missing")
	}
	// A second subindex must be served from the same decoded backing.
	original := w.frame.raw[len(want[0])]
	w.frame.raw[len(want[0])] ^= 1
	v, err := read(ptrs[1], true)
	if err != nil || v[0] != original^1 {
		t.Fatalf("expected cached subindex, err=%v", err)
	}
	w.frame.raw[len(want[0])] = original
	check(1, true)
	check(0, true)
	bad := ptrs[0]
	bad.Length = page.ValuePtrMarkGrouped(bad.Length, 255)
	if _, err := read(bad, true); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("subindex error %v", err)
	}
	bad = ptrs[0]
	bad.Length++
	if _, err := read(bad, true); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("length error %v", err)
	}
	// Damage a byte in the hot read-ahead range. Even a matching offset
	// must pass record verification before its decoded bytes can be used.
	slot := w.slots[w.active]
	i := int(ptrs[0].Offset-4) - int(slot.start) + w.active*readAheadWindowSlotBytes
	w.buf[i] ^= 1
	if _, err := read(ptrs[0], true); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("CRC error %v", err)
	}
	w.buf[i] ^= 1
	check(2, true)
	w.Bind(ptrs[0].FileID, bytes.NewReader(nil))
	if len(w.frame.encoded) != 0 {
		t.Fatal("rebound reader retained verified frame")
	}
	check(3, true)
	w.Bind(ptrs[0].FileID+1, f.readerAt())
	if len(w.frame.encoded) != 0 {
		t.Fatal("different file retained verified frame")
	}
	check(4, true)
	w.Reset()
	if w.frame != nil {
		t.Fatal("Reset retained frame")
	}
}
