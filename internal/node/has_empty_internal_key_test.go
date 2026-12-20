package node

import (
	"fmt"
	"testing"

	"treedb.dev/engine/page"
)

func TestNodeHasEmptyNonFirstInternalKey(t *testing.T) {
	const count = 137
	badIndices := []int{-1, 1, 15, 16, 17, 136}

	makeRef := func(leafLog bool, i int) page.ChildRef {
		if leafLog {
			fileID := uint32(10 + (i / 10))
			offset := uint64(4096 * (1000 + i*3))
			lenHint := uint32(512 + (i%7)*64)
			subIdx := uint16(0)
			if i%3 == 0 {
				lenHint |= 1 << 31
				subIdx = uint16(i % 16)
			}
			return page.LeafLogChildRef(page.LogRecordRef{
				FileID:           fileID,
				Offset:           offset,
				RecordLengthHint: lenHint,
				SubIndex:         subIdx,
			})
		}
		return page.PageChildRef(uint64(100 + i))
	}

	checkNode := func(t *testing.T, n *Node, want bool) {
		t.Helper()
		got, err := n.HasEmptyNonFirstInternalKey()
		if err != nil {
			t.Fatalf("HasEmptyNonFirstInternalKey error: %v", err)
		}
		refFound := false
		for i := uint16(1); i < n.Count(); i++ {
			k, _, err := n.GetInternalEntryRefView(i)
			if err != nil {
				t.Fatalf("GetInternalEntryRefView(%d): %v", i, err)
			}
			if len(k) == 0 {
				refFound = true
				break
			}
		}
		if got != refFound || got != want {
			t.Fatalf("HasEmptyNonFirstInternalKey=%v refScan=%v want=%v", got, refFound, want)
		}
	}

	t.Run("prefix-compressed", func(t *testing.T) {
		for _, leafLog := range []bool{false, true} {
			for _, compact := range []bool{false, true} {
				for _, badIdx := range badIndices {
					name := fmt.Sprintf("leafLog=%v/compact=%v/bad=%d", leafLog, compact, badIdx)
					t.Run(name, func(t *testing.T) {
						buf := make([]byte, page.PageSize)
						b := NewBuilderWithOptions(buf, page.PageTypeInternal, BuilderOptions{
							InternalPrefixCompression: true,
							InternalCompactChildRefs:  compact,
						})
						b.SetPageID(42)
						for i := 0; i < count; i++ {
							var k []byte
							if i == 0 || i == badIdx {
								k = []byte{}
							} else {
								k = []byte(fmt.Sprintf("e\x00pkg/sub/file_%03d", i))
							}
							if err := b.AddInternalChildRef(k, makeRef(leafLog, i)); err != nil {
								t.Fatalf("AddInternalChildRef(%d): %v", i, err)
							}
						}
						n := b.Finish()
						checkNode(t, n, badIdx >= 1)
					})
				}
			}
		}
	})

	t.Run("plain-and-leaf-log-and-base-delta", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			opts BuilderOptions
			log  bool
			pfx  string
		}{
			{name: "plain", opts: BuilderOptions{}, log: false},
			{name: "leaf-log", opts: BuilderOptions{}, log: true},
			{name: "base-delta-empty-prefix", opts: BuilderOptions{InternalBaseDelta: true}, log: false},
			{name: "base-delta-nonempty-prefix", opts: BuilderOptions{InternalBaseDelta: true}, log: false, pfx: "k"},
		} {
			for _, badIdx := range badIndices {
				if tc.pfx != "" && badIdx >= 1 {
					// Non-empty base-delta prefix cannot encode an empty key.
					continue
				}
				name := fmt.Sprintf("%s/bad=%d", tc.name, badIdx)
				t.Run(name, func(t *testing.T) {
					buf := make([]byte, page.PageSize)
					b := NewBuilderWithOptions(buf, page.PageTypeInternal, tc.opts)
					b.SetPageID(43)
					nEntries := 24
					if badIdx == 136 {
						nEntries = 137
					}
					for i := 0; i < nEntries; i++ {
						var k []byte
						if (i == 0 && tc.pfx == "") || i == badIdx {
							k = []byte{}
						} else {
							k = []byte(fmt.Sprintf("%s%04d", tc.pfx, i))
						}
						if err := b.AddInternalChildRef(k, makeRef(tc.log, i)); err != nil {
							t.Fatalf("AddInternalChildRef(%d): %v", i, err)
						}
					}
					n := b.Finish()
					checkNode(t, n, badIdx >= 1)
				})
			}
		}
	})
}
