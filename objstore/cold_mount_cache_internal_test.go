package objstore

import (
	"math"
	"path/filepath"
	"testing"
)

func TestMaxMetaCacheArchiveBytesBound(t *testing.T) {
	if got := maxMetaCacheArchiveBytesForMaxInt(math.MaxInt32); got != math.MaxInt32-1 {
		t.Fatalf("32-bit bound: got %d want %d", got, math.MaxInt32-1)
	}
	if got := maxMetaCacheArchiveBytesForMaxInt(math.MaxInt64); got != defaultMaxUnpackedMetaBytes {
		t.Fatalf("64-bit bound: got %d want %d", got, defaultMaxUnpackedMetaBytes)
	}
	if got := maxMetaCacheArchiveBytesForMaxInt(1); got != 0 {
		t.Fatalf("degenerate bound: got %d want 0", got)
	}

	limit := maxMetaCacheArchiveBytes()
	if limit <= 0 || limit > defaultMaxUnpackedMetaBytes || limit > int64(math.MaxInt)-1 {
		t.Fatalf("native maxMetaCacheArchiveBytes()=%d out of valid range", limit)
	}

	// Verify readVerifiedMetaCacheEntry rejects values exceeding native limit without panicking.
	if _, ok := readVerifiedMetaCacheEntry(filepath.Join(t.TempDir(), "missing"), [32]byte{}, limit+1); ok {
		t.Fatal("expected wantBytes > maxMetaCacheArchiveBytes() to be rejected")
	}
	if _, ok := readVerifiedMetaCacheEntry(filepath.Join(t.TempDir(), "missing"), [32]byte{}, math.MaxInt64); ok {
		t.Fatal("expected math.MaxInt64 wantBytes to be rejected")
	}
}

func TestPathComponentsPrefixOverlap(t *testing.T) {
	if !pathComponentsPrefixOverlap([]string{"Mount"}, []string{"mount", "cache"}, true) {
		t.Fatal("expected case-insensitive prefix overlap for Mount vs mount/cache")
	}
	if pathComponentsPrefixOverlap([]string{"Mount"}, []string{"mount", "cache"}, false) {
		t.Fatal("expected case-sensitive non-overlap for Mount vs mount/cache")
	}
	if pathComponentsPrefixOverlap([]string{"Mount"}, []string{"mount2"}, true) {
		t.Fatal("expected sibling prefix Mount vs mount2 not to overlap")
	}
	if pathComponentsPrefixOverlap([]string{"Mount", "a"}, []string{"mount", "b"}, true) {
		t.Fatal("expected sibling children Mount/a vs mount/b not to overlap")
	}
}
