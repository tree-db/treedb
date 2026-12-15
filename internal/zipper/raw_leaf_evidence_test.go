package zipper

import (
	"testing"

	"treedb.dev/engine/page"
)

func TestRawLeafEvidence_RetiredOuterLeafPtrsSkipsUnchanged(t *testing.T) {
	unchanged := page.LeafLogPtr{FileID: 1, Offset: 4096}
	replaced := page.LeafLogPtr{FileID: 1, Offset: 8192}
	replacementPtr := page.LeafLogPtr{FileID: 2, Offset: 4096}
	removed := page.LeafLogPtr{FileID: 1, Offset: 12288}
	splitOld := page.LeafLogPtr{FileID: 1, Offset: 16384}
	splitNew := page.LeafLogPtr{FileID: 2, Offset: 8192}

	var e rawLeafEvidence
	// Unchanged leaf (old == next, no splits) must NOT be retired.
	if err := e.replacement(page.LeafLogChildRef(unchanged), page.LeafLogChildRef(unchanged), nil); err != nil {
		t.Fatal(err)
	}
	// Replaced leaf must be retired.
	if err := e.replacement(page.LeafLogChildRef(replaced), page.LeafLogChildRef(replacementPtr), nil); err != nil {
		t.Fatal(err)
	}
	// Removed leaf must be retired.
	if err := e.remove(page.LeafLogChildRef(removed)); err != nil {
		t.Fatal(err)
	}
	// Merged worker evidence with a split leaf must be preserved.
	var child rawLeafEvidence
	if err := child.replacement(page.LeafLogChildRef(splitOld), page.LeafLogChildRef(splitOld), []Split{{Ref: page.LeafLogChildRef(splitNew)}}); err != nil {
		t.Fatal(err)
	}
	if err := e.merge(&child); err != nil {
		t.Fatal(err)
	}

	res := ApplyResult{rawLeaves: e}
	got := res.RetiredOuterLeafPtrs()
	want := []page.LeafLogPtr{replaced, removed, splitOld}
	if len(got) != len(want) {
		t.Fatalf("RetiredOuterLeafPtrs() len=%d (%v), want %d (%v)", len(got), got, len(want), want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("RetiredOuterLeafPtrs()[%d]=%+v, want %+v", i, got[i], want[i])
		}
	}
}
