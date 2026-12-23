package rootpublication

import (
	"fmt"
	"iter"
	"math"
	"slices"
	"strings"
	"treedb.dev/internal/retainedalloc"
	"unsafe"
)

// The normalized sequence owns its exact array and cloned string allocations.
// Treap nodes independently retain this backing, so neither a token's physical
// handle nor an older sequence node can silently authorize its refund.
type resourceObligationBacking struct {
	allocation *resourceAllocation
	values     []StableLogicalObligation
}

func newResourceObligationBacking(owner *retainedalloc.Owner, source []StableLogicalObligation, field ReachabilityField) (*resourceObligationBacking, error) {
	return combineResourceObligationBackings(owner, source, nil, field)
}

// The union is constructed in its admitted final backing, never a temporary
// ungoverned list. Empty field validates each exact operand's own field.
func combineResourceObligationBackings(owner *retainedalloc.Owner, left, right []StableLogicalObligation, field ReachabilityField) (*resourceObligationBacking, error) {
	if owner == nil {
		return nil, ErrResourceOwnership
	}
	maxInt := int(^uint(0) >> 1)
	if len(right) > maxInt-len(left) {
		return nil, retainedalloc.ErrCapacity
	}
	for _, source := range [2][]StableLogicalObligation{left, right} {
		for _, value := range source {
			actualField := field
			if actualField == "" {
				actualField = value.Reachability
			}
			if err := validateStableLogicalObligation(value, actualField); err != nil {
				return nil, err
			}
		}
	}
	count := len(left) + len(right)
	width := uint64(unsafe.Sizeof(StableLogicalObligation{}))
	if uint64(count) > ^uint64(0)/width {
		return nil, retainedalloc.ErrCapacity
	}
	charge := retainedalloc.AllocationCharge(uint64(unsafe.Sizeof(resourceObligationBacking{})))
	array := retainedalloc.AllocationCharge(uint64(count) * width)
	if array > ^uint64(0)-charge {
		return nil, retainedalloc.ErrCapacity
	}
	charge += array
	for _, source := range [2][]StableLogicalObligation{left, right} {
		for _, value := range source {
			for _, text := range [...]string{value.Class, value.Kind, value.Namespace, string(value.Reachability)} {
				size := retainedalloc.AllocationCharge(uint64(len(text)))
				if size > ^uint64(0)-charge {
					return nil, retainedalloc.ErrCapacity
				}
				charge += size
			}
		}
	}
	allocation, err := newResourceAllocation(owner, charge)
	if err != nil {
		return nil, err
	}
	backing := &resourceObligationBacking{allocation: allocation, values: make([]StableLogicalObligation, count)}
	offset := 0
	for _, source := range [2][]StableLogicalObligation{left, right} {
		for _, value := range source {
			value.Class = strings.Clone(value.Class)
			value.Kind = strings.Clone(value.Kind)
			value.Namespace = strings.Clone(value.Namespace)
			value.Reachability = ReachabilityField(strings.Clone(string(value.Reachability)))
			backing.values[offset] = value
			offset++
		}
	}
	slices.SortFunc(backing.values, compareResourceObligation)
	kept := 0
	for _, value := range backing.values {
		if kept != 0 && stableLogicalObligationSameKey(backing.values[kept-1], value) {
			if backing.values[kept-1] != value {
				backing.release()
				return nil, fmt.Errorf("%w: duplicate logical obligation integrity mismatch", ErrResourceConflict)
			}
			continue
		}
		backing.values[kept] = value
		kept++
	}
	// Capacity and string storage remain conservatively admitted for the exact
	// original allocation until its last alias ends; no count-based refund.
	clear(backing.values[kept:])
	backing.values = backing.values[:kept:len(backing.values)]
	return backing, nil
}
func compareResourceObligation(a, b StableLogicalObligation) int {
	if stableLogicalObligationLess(a, b) {
		return -1
	}
	if stableLogicalObligationLess(b, a) {
		return 1
	}
	return 0
}
func (backing *resourceObligationBacking) retain() bool {
	return backing == nil || backing.allocation.retain()
}
func (backing *resourceObligationBacking) release() {
	if backing == nil {
		return
	}
	_ = releaseResourceMetadataV6(backing.allocation, backing)
}

func (node *stableLogicalObligationIndexNode) retainAllocation() bool {
	return node == nil || node.allocation.retain()
}
func releaseOwnedResourceObligationIndex(node *stableLogicalObligationIndexNode) {
	if node == nil {
		return
	}
	_ = releaseResourceMetadataV6(node.allocation, node)
}
func cloneOwnedResourceObligationIndex(root *stableLogicalObligationIndexNode, owner *retainedalloc.Owner) (*stableLogicalObligationIndexNode, error) {
	if owner == nil || (root != nil && (root.allocation == nil || root.allocation.owner != owner || root.backing == nil || root.backing.allocation == nil || root.backing.allocation.owner != owner)) {
		return nil, ErrResourceOwnership
	}
	allocation, err := newResourceAllocation(owner, retainedalloc.AllocationCharge(uint64(unsafe.Sizeof(stableLogicalObligationIndexNode{}))))
	if err != nil {
		return nil, err
	}
	next := &stableLogicalObligationIndexNode{allocation: allocation}
	if root == nil {
		return next, nil
	}
	if !root.backing.retain() {
		releaseOwnedResourceObligationIndex(next)
		return nil, ErrResourceOwnership
	}
	next.backing = root.backing
	next.key = root.key
	next.obligation = root.obligation
	next.priority = root.priority
	if !root.left.retainAllocation() {
		releaseOwnedResourceObligationIndex(next)
		return nil, ErrResourceOwnership
	}
	next.left = root.left
	if !root.right.retainAllocation() {
		releaseOwnedResourceObligationIndex(next)
		return nil, ErrResourceOwnership
	}
	next.right = root.right
	return next, nil
}

// An unchanged duplicate returns the original root without a new ownership
// edge. A distinct insertion returns one new root; callers retire the replaced
// root only after the new path has been completely admitted.
func insertOwnedResourceObligationIndex(root *stableLogicalObligationIndexNode, backing *resourceObligationBacking, ordinal int, owner *retainedalloc.Owner) (*stableLogicalObligationIndexNode, error) {
	if owner == nil || (root != nil && (root.allocation == nil || root.allocation.owner != owner)) || backing == nil || backing.allocation == nil || backing.allocation.owner != owner || ordinal < 0 || ordinal >= len(backing.values) {
		return nil, ErrResourceOwnership
	}
	// Select the value from the exact retained constructor allocation. A caller
	// cannot pair borrowed strings or a forged value with an unrelated backing.
	value := backing.values[ordinal]
	key := stableLogicalObligationKey(value)
	if root != nil && root.key == key {
		if root.obligation != value {
			return nil, ErrResourceConflict
		}
		return root, nil
	}
	next, err := cloneOwnedResourceObligationIndex(root, owner)
	if err != nil {
		return nil, err
	}
	if root == nil {
		if !backing.retain() {
			releaseOwnedResourceObligationIndex(next)
			return nil, ErrResourceOwnership
		}
		next.key, next.obligation, next.priority, next.backing = key, value, stableLogicalObligationPriority(key), backing
		return next, nil
	}
	if stableLogicalObligationIndexLess(key, root.key) {
		child, e := insertOwnedResourceObligationIndex(root.left, backing, ordinal, owner)
		if e != nil {
			releaseOwnedResourceObligationIndex(next)
			return nil, e
		}
		if child == root.left {
			releaseOwnedResourceObligationIndex(next)
			return root, nil
		}
		releaseOwnedResourceObligationIndex(next.left)
		next.left = child
		if child.priority < next.priority {
			next.left = child.right
			child.right = next
			return child, nil
		}
	} else {
		child, e := insertOwnedResourceObligationIndex(root.right, backing, ordinal, owner)
		if e != nil {
			releaseOwnedResourceObligationIndex(next)
			return nil, e
		}
		if child == root.right {
			releaseOwnedResourceObligationIndex(next)
			return root, nil
		}
		releaseOwnedResourceObligationIndex(next.right)
		next.right = child
		if child.priority < next.priority {
			next.right = child.left
			child.left = next
			return child, nil
		}
	}
	return next, nil
}

// ownedObligationIndexSlabNode pairs a treap node with its own independent
// resourceAllocation header inside a single slab allocation. Each node keeps
// exact per-node refcounting and immediate left/right/backing release, while
// the shared resourceAllocationSlab coalesces allocation count and owner
// pending-byte accounting to a single admission/refund per batch.
type ownedObligationIndexSlabNode struct {
	node  stableLogicalObligationIndexNode
	alloc resourceAllocation
}

func newOwnedObligationIndexSlab(owner *retainedalloc.Owner, count int) (*resourceAllocationSlab, []ownedObligationIndexSlabNode, error) {
	if owner == nil {
		return nil, nil, ErrResourceOwnership
	}
	if count <= 0 {
		return nil, nil, nil
	}
	slotSize := uint64(unsafe.Sizeof(ownedObligationIndexSlabNode{}))
	if uint64(count) > math.MaxUint64/slotSize {
		return nil, nil, retainedalloc.ErrCapacity
	}
	slabHeader := retainedalloc.AllocationCharge(uint64(unsafe.Sizeof(resourceAllocationSlab{})))
	arrayCharge := retainedalloc.AllocationCharge(uint64(count) * slotSize)
	if arrayCharge > math.MaxUint64-slabHeader {
		return nil, nil, retainedalloc.ErrCapacity
	}
	charge := slabHeader + arrayCharge
	if err := owner.AddPending(charge); err != nil {
		return nil, nil, err
	}
	slab := &resourceAllocationSlab{owner: owner, charge: charge}
	slab.live.Store(int64(count))
	nodes := make([]ownedObligationIndexSlabNode, count)
	return slab, nodes, nil
}

func releaseUnusedOwnedObligationIndexSlab(slab *resourceAllocationSlab, unused int) {
	if slab == nil || unused <= 0 {
		return
	}
	n := slab.live.Add(-int64(unused))
	if n < 0 {
		panic("unbalanced resource allocation slab reference")
	}
	if n == 0 {
		owner, charge := slab.owner, slab.charge
		slab.owner, slab.charge = nil, 0
		owner.RemovePending(charge)
	}
}

// unwindCartesianRightSpine restores downward right pointers along the
// pointer-reversed right spine and returns the treap root.
func unwindCartesianRightSpine(spineTop *stableLogicalObligationIndexNode) *stableLogicalObligationIndexNode {
	var root *stableLogicalObligationIndexNode
	for spineTop != nil {
		parent := spineTop.right
		spineTop.right = root
		root = spineTop
		spineTop = parent
	}
	return root
}

// pushCartesianRightSpine inserts curr at the rightmost position using
// in-node right-pointer reversal (zero extra allocations, strict O(N) total).
// Uses strict '>' so earlier equal-priority keys stay above later keys,
// matching insertMut's strict '<' promotion rule.
func pushCartesianRightSpine(spineTop, curr *stableLogicalObligationIndexNode) *stableLogicalObligationIndexNode {
	var lastPopped *stableLogicalObligationIndexNode
	for spineTop != nil && spineTop.priority > curr.priority {
		parent := spineTop.right
		spineTop.right = lastPopped
		lastPopped = spineTop
		spineTop = parent
	}
	curr.left = lastPopped
	curr.right = spineTop
	return curr
}

const ownedObligationIndexSlabChunkSlots = 64

type ownedObligationIndexChunkAlloc struct {
	owner     *retainedalloc.Owner
	remaining int
	slab      *resourceAllocationSlab
	nodes     []ownedObligationIndexSlabNode
	used      int
}

func (c *ownedObligationIndexChunkAlloc) next() (*ownedObligationIndexSlabNode, *resourceAllocationSlab, error) {
	if c.used == len(c.nodes) {
		chunkSize := c.remaining
		if chunkSize <= 0 {
			return nil, nil, retainedalloc.ErrCapacity
		}
		if chunkSize > ownedObligationIndexSlabChunkSlots {
			chunkSize = ownedObligationIndexSlabChunkSlots
		}
		slab, nodes, err := newOwnedObligationIndexSlab(c.owner, chunkSize)
		if err != nil {
			return nil, nil, err
		}
		c.slab = slab
		c.nodes = nodes
		c.used = 0
		c.remaining -= chunkSize
	}
	slot := &c.nodes[c.used]
	c.used++
	return slot, c.slab, nil
}

func (c *ownedObligationIndexChunkAlloc) releaseUnused() {
	if c.slab != nil && c.used < len(c.nodes) {
		releaseUnusedOwnedObligationIndexSlab(c.slab, len(c.nodes)-c.used)
		c.used = len(c.nodes)
	}
}

// buildOwnedResourceObligationIndex constructs a fresh unshared treap from all
// values in backing without path-cloning intermediate nodes. Nodes and their
// resourceAllocation headers are allocated from fixed-size admitted slab chunks
// (at most ownedObligationIndexSlabChunkSlots per chunk) so a surviving leaf
// pins only its own chunk rather than the entire batch. When backing.values is
// strictly sorted (the normal invariant of resourceObligationBacking), the
// treap is built in O(N) time with zero auxiliary heap allocations via
// right-spine pointer reversal.
func buildOwnedResourceObligationIndex(backing *resourceObligationBacking, owner *retainedalloc.Owner) (*stableLogicalObligationIndexNode, error) {
	if owner == nil || backing == nil || backing.allocation == nil || backing.allocation.owner != owner {
		return nil, ErrResourceOwnership
	}
	n := len(backing.values)
	if n == 0 {
		return nil, nil
	}
	chunks := ownedObligationIndexChunkAlloc{owner: owner, remaining: n}
	// Fast path: backing.values is sorted and deduplicated by construction.
	strictlySorted := true
	var spineTop *stableLogicalObligationIndexNode
	for i, value := range backing.values {
		if i > 0 {
			prev := backing.values[i-1]
			if !stableLogicalObligationLess(prev, value) {
				if stableLogicalObligationSameKey(prev, value) {
					if prev != value {
						releaseOwnedResourceObligationIndex(unwindCartesianRightSpine(spineTop))
						chunks.releaseUnused()
						return nil, ErrResourceConflict
					}
					continue
				}
				strictlySorted = false
				break
			}
		}
		if !backing.retain() {
			releaseOwnedResourceObligationIndex(unwindCartesianRightSpine(spineTop))
			chunks.releaseUnused()
			return nil, ErrResourceOwnership
		}
		slot, slab, err := chunks.next()
		if err != nil {
			backing.release()
			releaseOwnedResourceObligationIndex(unwindCartesianRightSpine(spineTop))
			chunks.releaseUnused()
			return nil, err
		}
		key := stableLogicalObligationKey(value)
		prio := stableLogicalObligationPriority(key)
		slot.alloc.owner = owner
		slot.alloc.slab = slab
		slot.alloc.refs.Store(1)
		slot.node = stableLogicalObligationIndexNode{
			allocation: &slot.alloc,
			backing:    backing,
			key:        key,
			obligation: value,
			priority:   prio,
		}
		spineTop = pushCartesianRightSpine(spineTop, &slot.node)
	}
	if strictlySorted {
		chunks.releaseUnused()
		return unwindCartesianRightSpine(spineTop), nil
	}
	// Fallback if an internal caller ever passed unsorted values.
	var root *stableLogicalObligationIndexNode
	if spineTop != nil {
		releaseOwnedResourceObligationIndex(unwindCartesianRightSpine(spineTop))
	}
	chunks.releaseUnused()
	chunks = ownedObligationIndexChunkAlloc{owner: owner, remaining: n}
	var insertMut func(node *stableLogicalObligationIndexNode, key stableLogicalObligationIndex, value StableLogicalObligation) (*stableLogicalObligationIndexNode, error)
	insertMut = func(node *stableLogicalObligationIndexNode, key stableLogicalObligationIndex, value StableLogicalObligation) (*stableLogicalObligationIndexNode, error) {
		if node == nil {
			if !backing.retain() {
				return nil, ErrResourceOwnership
			}
			slot, slab, err := chunks.next()
			if err != nil {
				backing.release()
				return nil, err
			}
			slot.alloc.owner = owner
			slot.alloc.slab = slab
			slot.alloc.refs.Store(1)
			slot.node = stableLogicalObligationIndexNode{
				allocation: &slot.alloc,
				backing:    backing,
				key:        key,
				obligation: value,
				priority:   stableLogicalObligationPriority(key),
			}
			return &slot.node, nil
		}
		if node.key == key {
			if node.obligation != value {
				return nil, ErrResourceConflict
			}
			return node, nil
		}
		if stableLogicalObligationIndexLess(key, node.key) {
			child, err := insertMut(node.left, key, value)
			if err != nil {
				return nil, err
			}
			node.left = child
			if child.priority < node.priority {
				node.left = child.right
				child.right = node
				return child, nil
			}
		} else {
			child, err := insertMut(node.right, key, value)
			if err != nil {
				return nil, err
			}
			node.right = child
			if child.priority < node.priority {
				node.right = child.left
				child.left = node
				return child, nil
			}
		}
		return node, nil
	}
	for _, value := range backing.values {
		next, err := insertMut(root, stableLogicalObligationKey(value), value)
		if err != nil {
			releaseOwnedResourceObligationIndex(root)
			chunks.releaseUnused()
			return nil, err
		}
		root = next
	}
	chunks.releaseUnused()
	return root, nil
}

type ownedObligationRef struct {
	backing    *resourceObligationBacking
	ordinal    int
	key        stableLogicalObligationIndex
	obligation StableLogicalObligation
}

// ownedObligationRefScratch holds a temporary slice of ownedObligationRef whose
// backing array capacity is admitted through owner before allocation and
// released on close.
type ownedObligationRefScratch struct {
	owner *retainedalloc.Owner
	alloc *resourceAllocation
	refs  []ownedObligationRef
}

// reserve ensures capacity for at least n refs under strict
// admission-before-allocation accounting.
func (s *ownedObligationRefScratch) reserve(n int) error {
	if n <= cap(s.refs) {
		return nil
	}
	if uint64(n) > ^uint64(0)/uint64(unsafe.Sizeof(ownedObligationRef{})) {
		return retainedalloc.ErrCapacity
	}
	nextAlloc, err := newResourceAllocation(s.owner, retainedalloc.AllocationCharge(uint64(n)*uint64(unsafe.Sizeof(ownedObligationRef{}))))
	if err != nil {
		return err
	}
	next := make([]ownedObligationRef, len(s.refs), n)
	copy(next, s.refs)
	if s.alloc != nil {
		if s.alloc.drop() {
			s.alloc.refund()
		}
	}
	s.alloc = nextAlloc
	s.refs = next
	return nil
}

func (s *ownedObligationRefScratch) append(ref ownedObligationRef) error {
	if len(s.refs) == cap(s.refs) {
		nextCap := cap(s.refs) * 2
		if nextCap == 0 {
			nextCap = 16
		}
		if nextCap < cap(s.refs) {
			return retainedalloc.ErrCapacity
		}
		if err := s.reserve(nextCap); err != nil {
			return err
		}
	}
	s.refs = append(s.refs, ref)
	return nil
}

func (s *ownedObligationRefScratch) close() {
	if s.alloc != nil {
		clear(s.refs)
		s.refs = nil
		if s.alloc.drop() {
			s.alloc.refund()
		}
		s.alloc = nil
	}
}

func ownedObligationRefKeyLess(a, b stableLogicalObligationIndex) bool {
	return stableLogicalObligationIndexLess(a, b)
}

// buildOwnedResourceObligationIndexFromRefs constructs a fresh unshared treap
// from refs using fixed-size admitted slab chunks so a surviving leaf pins
// only its own chunk rather than the entire batch. When refs is sorted, uses
// an O(N) zero-alloc Cartesian-tree right-spine pointer reversal builder.
func buildOwnedResourceObligationIndexFromRefs(refs []ownedObligationRef, owner *retainedalloc.Owner) (*stableLogicalObligationIndexNode, error) {
	n := len(refs)
	if n == 0 {
		return nil, nil
	}
	chunks := ownedObligationIndexChunkAlloc{owner: owner, remaining: n}
	strictlySorted := true
	var spineTop *stableLogicalObligationIndexNode
	for i, ref := range refs {
		if ref.backing == nil || ref.backing.allocation == nil || ref.backing.allocation.owner != owner || ref.ordinal < 0 || ref.ordinal >= len(ref.backing.values) {
			releaseOwnedResourceObligationIndex(unwindCartesianRightSpine(spineTop))
			chunks.releaseUnused()
			return nil, ErrResourceOwnership
		}
		if i > 0 {
			prev := refs[i-1]
			if !stableLogicalObligationIndexLess(prev.key, ref.key) {
				if prev.key == ref.key {
					if prev.obligation != ref.obligation {
						releaseOwnedResourceObligationIndex(unwindCartesianRightSpine(spineTop))
						chunks.releaseUnused()
						return nil, ErrResourceConflict
					}
					continue
				}
				strictlySorted = false
				break
			}
		}
		if !ref.backing.retain() {
			releaseOwnedResourceObligationIndex(unwindCartesianRightSpine(spineTop))
			chunks.releaseUnused()
			return nil, ErrResourceOwnership
		}
		slot, slab, err := chunks.next()
		if err != nil {
			ref.backing.release()
			releaseOwnedResourceObligationIndex(unwindCartesianRightSpine(spineTop))
			chunks.releaseUnused()
			return nil, err
		}
		prio := stableLogicalObligationPriority(ref.key)
		slot.alloc.owner = owner
		slot.alloc.slab = slab
		slot.alloc.refs.Store(1)
		slot.node = stableLogicalObligationIndexNode{
			allocation: &slot.alloc,
			backing:    ref.backing,
			key:        ref.key,
			obligation: ref.obligation,
			priority:   prio,
		}
		spineTop = pushCartesianRightSpine(spineTop, &slot.node)
	}
	if strictlySorted {
		chunks.releaseUnused()
		return unwindCartesianRightSpine(spineTop), nil
	}
	if spineTop != nil {
		releaseOwnedResourceObligationIndex(unwindCartesianRightSpine(spineTop))
	}
	chunks.releaseUnused()
	chunks = ownedObligationIndexChunkAlloc{owner: owner, remaining: n}
	var root *stableLogicalObligationIndexNode
	var insertMut func(node *stableLogicalObligationIndexNode, ref ownedObligationRef) (*stableLogicalObligationIndexNode, error)
	insertMut = func(node *stableLogicalObligationIndexNode, ref ownedObligationRef) (*stableLogicalObligationIndexNode, error) {
		if node == nil {
			if !ref.backing.retain() {
				return nil, ErrResourceOwnership
			}
			slot, slab, err := chunks.next()
			if err != nil {
				ref.backing.release()
				return nil, err
			}
			slot.alloc.owner = owner
			slot.alloc.slab = slab
			slot.alloc.refs.Store(1)
			slot.node = stableLogicalObligationIndexNode{
				allocation: &slot.alloc,
				backing:    ref.backing,
				key:        ref.key,
				obligation: ref.obligation,
				priority:   stableLogicalObligationPriority(ref.key),
			}
			return &slot.node, nil
		}
		if node.key == ref.key {
			if node.obligation != ref.obligation {
				return nil, ErrResourceConflict
			}
			return node, nil
		}
		if stableLogicalObligationIndexLess(ref.key, node.key) {
			child, err := insertMut(node.left, ref)
			if err != nil {
				return nil, err
			}
			node.left = child
			if child.priority < node.priority {
				node.left = child.right
				child.right = node
				return child, nil
			}
		} else {
			child, err := insertMut(node.right, ref)
			if err != nil {
				return nil, err
			}
			node.right = child
			if child.priority < node.priority {
				node.right = child.left
				child.left = node
				return child, nil
			}
		}
		return node, nil
	}
	for _, ref := range refs {
		if ref.backing == nil || ref.backing.allocation == nil || ref.backing.allocation.owner != owner || ref.ordinal < 0 || ref.ordinal >= len(ref.backing.values) {
			releaseOwnedResourceObligationIndex(root)
			chunks.releaseUnused()
			return nil, ErrResourceOwnership
		}
		next, err := insertMut(root, ref)
		if err != nil {
			releaseOwnedResourceObligationIndex(root)
			chunks.releaseUnused()
			return nil, err
		}
		root = next
	}
	chunks.releaseUnused()
	return root, nil
}

// splitOwnedResourceObligationIndex splits immutable treap root by key into
// (left, dupObligation, dupFound, right) where left holds all keys < key and
// right holds all keys > key. Both non-nil returned subtrees carry a caller-owned
// retain edge (so the caller must release them or transfer them to a new parent)
// and preserve both the BST and min-heap priority invariants.
func splitOwnedResourceObligationIndex(root *stableLogicalObligationIndexNode, key stableLogicalObligationIndex, owner *retainedalloc.Owner) (left *stableLogicalObligationIndexNode, dup StableLogicalObligation, dupFound bool, right *stableLogicalObligationIndexNode, err error) {
	if root == nil {
		return nil, StableLogicalObligation{}, false, nil, nil
	}
	if root.allocation == nil || root.allocation.owner != owner {
		return nil, StableLogicalObligation{}, false, nil, ErrResourceOwnership
	}
	if root.key == key {
		if !root.left.retainAllocation() {
			return nil, StableLogicalObligation{}, false, nil, ErrResourceOwnership
		}
		if !root.right.retainAllocation() {
			releaseOwnedResourceObligationIndex(root.left)
			return nil, StableLogicalObligation{}, false, nil, ErrResourceOwnership
		}
		return root.left, root.obligation, true, root.right, nil
	}
	if stableLogicalObligationIndexLess(key, root.key) {
		ll, d, df, lr, e := splitOwnedResourceObligationIndex(root.left, key, owner)
		if e != nil {
			return nil, StableLogicalObligation{}, false, nil, e
		}
		next, e := cloneOwnedResourceObligationIndex(root, owner)
		if e != nil {
			releaseOwnedResourceObligationIndex(ll)
			releaseOwnedResourceObligationIndex(lr)
			return nil, StableLogicalObligation{}, false, nil, e
		}
		releaseOwnedResourceObligationIndex(next.left)
		next.left = lr
		return ll, d, df, next, nil
	}
	rl, d, df, rr, e := splitOwnedResourceObligationIndex(root.right, key, owner)
	if e != nil {
		return nil, StableLogicalObligation{}, false, nil, e
	}
	next, e := cloneOwnedResourceObligationIndex(root, owner)
	if e != nil {
		releaseOwnedResourceObligationIndex(rl)
		releaseOwnedResourceObligationIndex(rr)
		return nil, StableLogicalObligation{}, false, nil, e
	}
	releaseOwnedResourceObligationIndex(next.right)
	next.right = rl
	return next, d, df, rr, nil
}

// insertOwnedResourceObligationIndexSortedBatch inserts strictly sorted refs
// into an immutable persistent treap while strictly preserving both the BST
// key invariant and the min-heap priority invariant throughout every subtree.
// Returns (nextRoot, addedCount, err). When nextRoot == root, no new root
// allocation was made (matching insertOwnedResourceObligationIndex semantics).
func insertOwnedResourceObligationIndexSortedBatch(root *stableLogicalObligationIndexNode, refs []ownedObligationRef, owner *retainedalloc.Owner) (*stableLogicalObligationIndexNode, int, error) {
	if len(refs) == 0 {
		return root, 0, nil
	}
	if root == nil {
		built, err := buildOwnedResourceObligationIndexFromRefs(refs, owner)
		if err != nil {
			return nil, 0, err
		}
		return built, len(refs), nil
	}
	// Find the minimum-priority element in refs.
	pivotIdx := 0
	pivotPrio := stableLogicalObligationPriority(refs[0].key)
	for i := 1; i < len(refs); i++ {
		if p := stableLogicalObligationPriority(refs[i].key); p < pivotPrio {
			pivotPrio = p
			pivotIdx = i
		}
	}
	// If root already has <= priority than every ref in the batch, root stays
	// at the top of this subtree with no rotation needed.
	if root.priority <= pivotPrio {
		lo, hi := 0, len(refs)
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if ownedObligationRefKeyLess(refs[mid].key, root.key) {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		leftRefs := refs[:lo]
		rightStart := lo
		if rightStart < len(refs) && refs[rightStart].key == root.key {
			if refs[rightStart].obligation != root.obligation {
				return nil, 0, ErrResourceConflict
			}
			rightStart++
		}
		rightRefs := refs[rightStart:]
		newLeft, addedL, err := insertOwnedResourceObligationIndexSortedBatch(root.left, leftRefs, owner)
		if err != nil {
			return nil, 0, err
		}
		newRight, addedR, err := insertOwnedResourceObligationIndexSortedBatch(root.right, rightRefs, owner)
		if err != nil {
			if newLeft != root.left {
				releaseOwnedResourceObligationIndex(newLeft)
			}
			return nil, 0, err
		}
		if newLeft == root.left && newRight == root.right {
			return root, 0, nil
		}
		next, err := cloneOwnedResourceObligationIndex(root, owner)
		if err != nil {
			if newLeft != root.left {
				releaseOwnedResourceObligationIndex(newLeft)
			}
			if newRight != root.right {
				releaseOwnedResourceObligationIndex(newRight)
			}
			return nil, 0, err
		}
		if newLeft != root.left {
			releaseOwnedResourceObligationIndex(next.left)
			next.left = newLeft
		}
		if newRight != root.right {
			releaseOwnedResourceObligationIndex(next.right)
			next.right = newRight
		}
		return next, addedL + addedR, nil
	}

	// Otherwise pivot has strictly higher priority (smaller value) than root,
	// so split root around pivot.key and place pivot at the root of this subtree.
	pivot := refs[pivotIdx]
	if pivot.backing == nil || pivot.backing.allocation == nil || pivot.backing.allocation.owner != owner || pivot.ordinal < 0 || pivot.ordinal >= len(pivot.backing.values) {
		return nil, 0, ErrResourceOwnership
	}
	lRoot, dup, dupFound, rRoot, err := splitOwnedResourceObligationIndex(root, pivot.key, owner)
	if err != nil {
		return nil, 0, err
	}
	if dupFound && dup != pivot.obligation {
		releaseOwnedResourceObligationIndex(lRoot)
		releaseOwnedResourceObligationIndex(rRoot)
		return nil, 0, ErrResourceConflict
	}
	newLeft, addedL, err := insertOwnedResourceObligationIndexSortedBatch(lRoot, refs[:pivotIdx], owner)
	if err != nil {
		releaseOwnedResourceObligationIndex(lRoot)
		releaseOwnedResourceObligationIndex(rRoot)
		return nil, 0, err
	}
	if newLeft != lRoot {
		releaseOwnedResourceObligationIndex(lRoot)
	}
	newRight, addedR, err := insertOwnedResourceObligationIndexSortedBatch(rRoot, refs[pivotIdx+1:], owner)
	if err != nil {
		releaseOwnedResourceObligationIndex(newLeft)
		releaseOwnedResourceObligationIndex(rRoot)
		return nil, 0, err
	}
	if newRight != rRoot {
		releaseOwnedResourceObligationIndex(rRoot)
	}
	allocation, err := newResourceAllocation(owner, retainedalloc.AllocationCharge(uint64(unsafe.Sizeof(stableLogicalObligationIndexNode{}))))
	if err != nil {
		releaseOwnedResourceObligationIndex(newLeft)
		releaseOwnedResourceObligationIndex(newRight)
		return nil, 0, err
	}
	if !pivot.backing.retain() {
		releaseOwnedResourceObligationIndex(newLeft)
		releaseOwnedResourceObligationIndex(newRight)
		_ = releaseResourceMetadataV6(allocation, &stableLogicalObligationIndexNode{allocation: allocation})
		return nil, 0, ErrResourceOwnership
	}
	addedSelf := 1
	if dupFound {
		addedSelf = 0
	}
	return &stableLogicalObligationIndexNode{
		allocation: allocation,
		backing:    pivot.backing,
		key:        pivot.key,
		obligation: pivot.obligation,
		priority:   pivotPrio,
		left:       newLeft,
		right:      newRight,
	}, addedL + addedR + addedSelf, nil
}

// Canonical selected history is the constructor-owned persistent index. Its
// nodes retain exact source arrays; traversal never materializes a second list.
func rangeOwnedResourceObligations(root *stableLogicalObligationIndexNode, visit func(StableLogicalObligation) bool) bool {
	if root == nil {
		return true
	}
	if !rangeOwnedResourceObligations(root.left, visit) {
		return false
	}
	if !visit(root.obligation) {
		return false
	}
	return rangeOwnedResourceObligations(root.right, visit)
}
func (view stableLogicalObligationView) selectedValues() iter.Seq[StableLogicalObligation] {
	return func(yield func(StableLogicalObligation) bool) {
		if view.index != nil && view.index.allocation != nil {
			rangeOwnedResourceObligations(view.index, yield)
		} else if view.ownedValues != nil {
			for _, v := range view.ownedValues.values {
				if !yield(v) {
					return
				}
			}
		}
	}
}

// Full materialization is reserved for exact filtering/import/fallback work.
// The retained index authorizes these borrowed strings only until scratch ends.
func acquireOwnedEntryValues(entry *stableResourceEntry, owner *retainedalloc.Owner) ([]StableLogicalObligation, *resourceAllocation, error) {
	if entry == nil || entry.outgoing == nil || entry.outgoing.allocation.owner != owner || entry.logicalObligations.directory != nil || entry.logicalObligations.count < 0 {
		return nil, nil, ErrResourceOwnership
	}
	n := entry.logicalObligations.count
	if uint64(n) > ^uint64(0)/uint64(unsafe.Sizeof(StableLogicalObligation{})) {
		return nil, nil, retainedalloc.ErrCapacity
	}
	a, err := newResourceAllocation(owner, retainedalloc.AllocationCharge(uint64(n)*uint64(unsafe.Sizeof(StableLogicalObligation{}))))
	if err != nil {
		return nil, nil, err
	}
	values := make([]StableLogicalObligation, 0, n)
	for v := range entry.logicalObligations.selectedValues() {
		if len(values) == cap(values) {
			clear(values)
			a.drop()
			a.refund()
			return nil, nil, ErrResourceOwnership
		}
		values = append(values, v)
	}
	if len(values) != n {
		clear(values)
		a.drop()
		a.refund()
		return nil, nil, ErrResourceOwnership
	}
	return values, a, nil
}
