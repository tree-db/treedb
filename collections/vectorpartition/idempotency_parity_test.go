package vectorpartition_test

import (
	"testing"

	"treedb.dev/collections/vectorpartition"
	"treedb.dev/replication"
)

func TestIdempotencyConstantsMatchReplication(t *testing.T) {
	if vectorpartition.NoIdempotencyTokenV1 != replication.NoIdempotencyTokenV1 {
		t.Fatalf("NoIdempotencyTokenV1 mismatch: vectorpartition=%q replication=%q",
			vectorpartition.NoIdempotencyTokenV1, replication.NoIdempotencyTokenV1)
	}
	if vectorpartition.MaxIdempotencyKeyBytesV1 != replication.MaxIdempotencyKeyBytesV1 {
		t.Fatalf("MaxIdempotencyKeyBytesV1 mismatch: vectorpartition=%d replication=%d",
			vectorpartition.MaxIdempotencyKeyBytesV1, replication.MaxIdempotencyKeyBytesV1)
	}
}
