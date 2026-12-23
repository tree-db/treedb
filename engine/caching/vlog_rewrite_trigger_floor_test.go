package caching

import "testing"

func TestVlogGenerationRewriteFloorMatchesCompactStorageFull(t *testing.T) {
	if vlogGenerationRewriteMinSegmentStaleBytes != 8<<20 {
		t.Fatalf("vlogGenerationRewriteMinSegmentStaleBytes=%d want %d", vlogGenerationRewriteMinSegmentStaleBytes, int64(8<<20))
	}
}
