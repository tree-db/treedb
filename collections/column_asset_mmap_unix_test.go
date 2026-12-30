//go:build darwin || linux || freebsd || netbsd || openbsd

package collections

import (
	"bytes"
	"math"
	"os"
	"path/filepath"
	"testing"
)

func TestColumnAssetMmapMadviseWillNeedRange(t *testing.T) {
	const pageSize int64 = 4096
	const minLen = columnAssetMadviseWillNeedMinBytes

	cases := []struct {
		name      string
		mappedLen int64
		off       int64
		length    int64
		pageSize  int64
		wantStart int64
		wantEnd   int64
		wantOK    bool
	}{
		{
			name:      "empty_mapping",
			mappedLen: 0,
			off:       0,
			length:    minLen,
			pageSize:  pageSize,
			wantOK:    false,
		},
		{
			name:      "below_4KiB_noop",
			mappedLen: 1 << 20,
			off:       0,
			length:    minLen - 1,
			pageSize:  pageSize,
			wantOK:    false,
		},
		{
			name:      "zero_length_noop",
			mappedLen: 1 << 20,
			off:       4096,
			length:    0,
			pageSize:  pageSize,
			wantOK:    false,
		},
		{
			name:      "negative_offset_noop",
			mappedLen: 1 << 20,
			off:       -1,
			length:    minLen,
			pageSize:  pageSize,
			wantOK:    false,
		},
		{
			name:      "offset_at_end_noop",
			mappedLen: 1 << 20,
			off:       1 << 20,
			length:    minLen,
			pageSize:  pageSize,
			wantOK:    false,
		},
		{
			name:      "exact_4KiB_aligned",
			mappedLen: 1 << 20,
			off:       8192,
			length:    minLen,
			pageSize:  pageSize,
			wantStart: 8192,
			wantEnd:   8192 + minLen,
			wantOK:    true,
		},
		{
			name:      "small_12KiB_section_advised",
			mappedLen: 1 << 20,
			off:       5000,  // page 1 (4096)
			length:    12288, // end = 17288 -> rounds up to 20480 (5 * 4096)
			pageSize:  pageSize,
			wantStart: 4096,
			wantEnd:   20480,
			wantOK:    true,
		},
		{
			name:      "unaligned_offset_and_length_4KiB_pages",
			mappedLen: 1 << 20,
			off:       5000,   // page 1 (4096)
			length:    70000,  // end = 75000 -> rounds up to 77824 (19 * 4096)
			pageSize:  pageSize,
			wantStart: 4096,
			wantEnd:   77824,
			wantOK:    true,
		},
		{
			name:      "unaligned_16KiB_pages_apple_silicon",
			mappedLen: 1 << 20,
			off:       20000,  // rounds down to 16384
			length:    65536,  // end = 85536 -> rounds up to 98304 (6 * 16384)
			pageSize:  16384,
			wantStart: 16384,
			wantEnd:   98304,
			wantOK:    true,
		},
		{
			name:      "clamp_to_non_page_multiple_mapped_len",
			mappedLen: 100000,
			off:       50000, // rounds down to 49152
			length:    65536, // end = 115536 -> clamps to 100000
			pageSize:  pageSize,
			wantStart: 49152,
			wantEnd:   100000,
			wantOK:    true,
		},
		{
			name:      "overflow_end_clamps_to_mapped_len",
			mappedLen: 128 << 10,
			off:       4096,
			length:    math.MaxInt64,
			pageSize:  pageSize,
			wantStart: 4096,
			wantEnd:   128 << 10,
			wantOK:    true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotStart, gotEnd, gotOK := columnAssetMadviseWillNeedRange(tc.mappedLen, tc.off, tc.length, tc.pageSize)
			if gotOK != tc.wantOK || gotStart != tc.wantStart || gotEnd != tc.wantEnd {
				t.Fatalf("columnAssetMadviseWillNeedRange(%d, %d, %d, %d) = (%d, %d, %v), want (%d, %d, %v)",
					tc.mappedLen, tc.off, tc.length, tc.pageSize, gotStart, gotEnd, gotOK, tc.wantStart, tc.wantEnd, tc.wantOK)
			}
			if gotOK {
				if gotStart < 0 || gotEnd > tc.mappedLen || gotStart >= gotEnd {
					t.Fatalf("invalid bounds [%d:%d] for mappedLen=%d", gotStart, gotEnd, tc.mappedLen)
				}
				if gotStart&(tc.pageSize-1) != 0 {
					t.Fatalf("start=%d not aligned to pageSize=%d", gotStart, tc.pageSize)
				}
			}
		})
	}
}

func TestColumnAssetMmapMadviseWillNeedRealMmapRoundTrip(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "segment-000001.tca")

	// Non-page-multiple file > 256 KiB to exercise aligned, unaligned, and tail-clamped calls.
	payload := make([]byte, 300*1024+137)
	for i := range payload {
		payload[i] = byte((i*31 + 7) & 0xff)
	}
	if err := os.WriteFile(path, payload, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = f.Close() }()

	mapped, err := mmapColumnPhysicalAssetFilePrefix(f, int64(len(payload)))
	if err != nil {
		t.Fatalf("mmapColumnPhysicalAssetFilePrefix: %v", err)
	}
	defer func() {
		if err := munmapColumnPhysicalAssetFile(mapped); err != nil {
			t.Fatalf("munmapColumnPhysicalAssetFile: %v", err)
		}
	}()

	// Exercise boundary and valid calls without panics or data corruption.
	madviseColumnAssetWillNeed(nil, 0, 128<<10)
	madviseColumnAssetWillNeed(mapped, 0, 4095)                               // < 4 KiB no-op
	madviseColumnAssetWillNeed(mapped, 0, 4096)                               // exact 4 KiB
	madviseColumnAssetWillNeed(mapped, -10, 128<<10)                          // negative offset no-op
	madviseColumnAssetWillNeed(mapped, int64(len(mapped)), 128<<10)           // out-of-bounds no-op
	madviseColumnAssetWillNeed(mapped, 0, 64<<10)                             // aligned 64 KiB
	madviseColumnAssetWillNeed(mapped, 12345, 90000)                          // unaligned multi-page
	madviseColumnAssetWillNeed(mapped, int64(len(mapped))-70000, 128<<10)     // clamped tail past EOF

	if !bytes.Equal(mapped, payload) {
		t.Fatalf("mmap payload mismatch after madviseColumnAssetWillNeed calls")
	}
}
