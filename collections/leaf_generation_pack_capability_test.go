package collections

import (
	"testing"

	"treedb.dev/internal/rootpublication"
)

func requireLeafGenerationPackPromotionSupport(t *testing.T) {
	t.Helper()
	if rootpublication.StableRelativeNamespaceSupported() && rootpublication.StableCrossParentMoveNoReplaceSupported() {
		return
	}
	t.Skip("leaf generation pack promotion requires exact retained-parent namespace support")
}
