package rootpublication

import (
	"encoding/binary"
	"errors"
	"hash/fnv"
	"testing"

	"treedb.dev/internal/retainedalloc"
)

func TestOwnedObligationRefScratchReserveAndRefund(t *testing.T) {
	var owner retainedalloc.Owner
	owner.Initialize(0)
	budget := &registryBudget{cap: 1 << 20}
	enrollment, err := owner.Enroll(budget)
	if err != nil {
		t.Fatal(err)
	}
	defer enrollment.Close()
	baseline := owner.Bytes()

	scratch := ownedObligationRefScratch{owner: &owner}
	defer scratch.close()

	if err := scratch.reserve(32); err != nil {
		t.Fatal(err)
	}
	afterFirst := owner.Bytes()
	if afterFirst <= baseline || cap(scratch.refs) < 32 {
		t.Fatalf("expected admitted capacity >= 32, got bytes=%d baseline=%d cap=%d", afterFirst, baseline, cap(scratch.refs))
	}
	// Reserving <= current cap must be a no-op with zero charge change.
	if err := scratch.reserve(16); err != nil {
		t.Fatal(err)
	}
	if owner.Bytes() != afterFirst {
		t.Fatalf("noop reserve changed bytes: %d -> %d", afterFirst, owner.Bytes())
	}
	// Growing under tight budget must fail without leaking or dropping existing buffer.
	budget.cap = afterFirst
	if err := scratch.reserve(1024); !errors.Is(err, retainedalloc.ErrCapacity) {
		t.Fatalf("expected ErrCapacity, got %v", err)
	}
	if owner.Bytes() != afterFirst || cap(scratch.refs) < 32 {
		t.Fatalf("failed reserve disturbed state: bytes=%d cap=%d", owner.Bytes(), cap(scratch.refs))
	}
	// Growing with enough budget must refund old alloc and retain only new alloc.
	budget.cap = 1 << 20
	if err := scratch.reserve(128); err != nil {
		t.Fatal(err)
	}
	if cap(scratch.refs) < 128 {
		t.Fatalf("expected cap >= 128, got %d", cap(scratch.refs))
	}
	scratch.close()
	if owner.Bytes() != baseline {
		t.Fatalf("close leaked %d bytes (got %d baseline %d)", owner.Bytes()-baseline, owner.Bytes(), baseline)
	}
}

func TestOwnedObligationIndexSlabRefcountAndPartialRelease(t *testing.T) {
	field := ReachabilityColumnManifest
	var owner retainedalloc.Owner
	owner.Initialize(0)

	src := makeBenchObligations(64, field, false)
	backing, err := newResourceObligationBacking(&owner, src, field)
	if err != nil {
		t.Fatal(err)
	}
	withBacking := owner.Bytes()

	root, err := buildOwnedResourceObligationIndex(backing, &owner)
	if err != nil {
		t.Fatal(err)
	}
	if owner.Bytes() <= withBacking {
		t.Fatalf("expected index slab charge > backing bytes (%d <= %d)", owner.Bytes(), withBacking)
	}
	// Retain one subtree alias independently, then release caller's backing ref and root.
	var alias *stableLogicalObligationIndexNode
	if root.left != nil {
		alias = root.left
	} else {
		alias = root.right
	}
	if alias == nil || !alias.retainAllocation() {
		t.Fatal("failed to retain subtree alias")
	}
	backing.release()
	releaseOwnedResourceObligationIndex(root)
	// Subtree alias must remain live and searchable with backing intact.
	if found, ok := findStableLogicalObligationIndex(alias, alias.obligation, nil); !ok || found != alias.obligation {
		t.Fatalf("subtree alias corrupted after parent release: ok=%v", ok)
	}
	if owner.Bytes() == 0 {
		t.Fatal("slab refunded prematurely while subtree alias is live")
	}
	releaseOwnedResourceObligationIndex(alias)
	if owner.Bytes() != 0 {
		t.Fatalf("slab leaked %d bytes after last alias release", owner.Bytes())
	}
}

func TestOwnedObligationIndexFromRefsUnsortedAndConflictUnwind(t *testing.T) {
	field := ReachabilityColumnManifest
	var owner retainedalloc.Owner
	owner.Initialize(0)

	src := makeBenchObligations(40, field, true)
	backing, err := newResourceObligationBacking(&owner, src, field)
	if err != nil {
		t.Fatal(err)
	}
	refs := make([]ownedObligationRef, len(backing.values))
	for i, v := range backing.values {
		// Reverse order to exercise unsorted fallback path with shared slab.
		refs[len(backing.values)-1-i] = ownedObligationRef{
			backing:    backing,
			ordinal:    i,
			key:        stableLogicalObligationKey(v),
			obligation: v,
		}
	}
	root, err := buildOwnedResourceObligationIndexFromRefs(refs, &owner)
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range backing.values {
		if found, ok := findStableLogicalObligationIndex(root, v, nil); !ok || found != v {
			t.Fatalf("missing obligation %v after unsorted build", v.FileID)
		}
	}
	releaseOwnedResourceObligationIndex(root)

	// Conflicting duplicate ref must unwind slab completely.
	bad := refs[0]
	bad.obligation.Digest[0] ^= 0xff
	refs = append(refs, bad)
	before := owner.Bytes()
	if got, err := buildOwnedResourceObligationIndexFromRefs(refs, &owner); got != nil || !errors.Is(err, ErrResourceConflict) {
		t.Fatalf("expected ErrResourceConflict, got (%v, %v)", got, err)
	}
	if owner.Bytes() != before {
		t.Fatalf("conflict unwind leaked %d bytes", owner.Bytes()-before)
	}
	backing.release()
	if owner.Bytes() != 0 {
		t.Fatalf("final owner bytes=%d want 0", owner.Bytes())
	}
}

func TestNormalizeStableLogicalObligationsImmutability(t *testing.T) {
	field := ReachabilityColumnManifest
	for _, n := range []int{1, 8, 32} {
		for _, unsorted := range []bool{false, true} {
			src := makeBenchObligations(n, field, unsorted)
			orig := append([]StableLogicalObligation(nil), src...)
			got, err := normalizeStableLogicalObligations(src, field)
			if err != nil {
				t.Fatalf("n=%d unsorted=%v: %v", n, unsorted, err)
			}
			// Mutate caller slice in place; returned slice must be unaffected.
			for i := range src {
				src[i].Namespace = "caller-mutated"
				src[i].Checksum = 0xdeadbeef
			}
			for i := range got {
				if got[i].Namespace == "caller-mutated" || got[i].Checksum == 0xdeadbeef {
					t.Fatalf("n=%d unsorted=%v: returned slice aliased caller slice at %d", n, unsorted, i)
				}
			}
			if len(got) != len(orig) {
				t.Fatalf("n=%d unsorted=%v: len=%d want %d", n, unsorted, len(got), len(orig))
			}
		}
	}
}

func TestStableLogicalObligationPriorityMatchesFNV64a(t *testing.T) {
	for _, v := range makeBenchObligations(16, ReachabilityColumnManifest, true) {
		key := stableLogicalObligationKey(v)
		got := stableLogicalObligationPriority(key)
		h := fnv.New64a()
		writeString := func(s string) {
			var sz [8]byte
			binary.LittleEndian.PutUint64(sz[:], uint64(len(s)))
			_, _ = h.Write(sz[:])
			_, _ = h.Write([]byte(s))
		}
		writeUint64 := func(x uint64) {
			var raw [8]byte
			binary.LittleEndian.PutUint64(raw[:], x)
			_, _ = h.Write(raw[:])
		}
		writeString(key.class)
		writeString(key.kind)
		writeString(key.namespace)
		writeUint64(key.generation)
		writeUint64(key.partID)
		writeUint64(key.fileID)
		writeUint64(uint64(key.offset))
		writeUint64(uint64(key.length))
		writeString(string(key.reachability))
		if got != h.Sum64() {
			t.Fatalf("priority mismatch: got %x want %x", got, h.Sum64())
		}
	}
}
