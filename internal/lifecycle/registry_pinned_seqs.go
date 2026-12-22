package lifecycle

import (
	"math"
	"slices"
)

// MaxPinnedSeqs bounds the distinct sequence entries returned by AppendPinnedSeqs
// so callers can fall back to single-watermark protection without unbounded work.
const MaxPinnedSeqs = 256

// AppendPinnedSeqs appends active pinned commit sequences from both lock-free
// fast shards and fallback slots (covering both readerPin and pageRetentionPin)
// onto dst. If more than MaxPinnedSeqs distinct sequences are active (or dst
// already exceeds MaxPinnedSeqs), overflow is true and the caller must fall
// back to a conservative single watermark (e.g. MinPinnedSeq).
func (r *ReaderRegistry) AppendPinnedSeqs(dst []uint64) (seqs []uint64, overflow bool) {
	if r == nil {
		return dst, false
	}
	distinct := 0
	for i, seq := range dst {
		if !slices.Contains(dst[:i], seq) {
			distinct++
		}
	}
	if distinct > MaxPinnedSeqs {
		return dst, true
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	seqs = dst
	appendSeq := func(seq uint64) bool {
		if slices.Contains(seqs, seq) {
			return true
		}
		if distinct >= MaxPinnedSeqs {
			return false
		}
		seqs = append(seqs, seq)
		distinct++
		return true
	}

	for i := range r.fastShards {
		// Read seq before count to bias concurrent releases conservatively,
		// matching loadFastMinForPurpose.
		seq := r.fastShards[i].seq.Load()
		if r.fastShards[i].count.Load() <= 0 {
			continue
		}
		if !appendSeq(seq) {
			return seqs, true
		}
	}

	for _, pin := range r.seqs {
		if pin.seq == math.MaxUint64 {
			continue
		}
		if !appendSeq(pin.seq) {
			return seqs, true
		}
	}
	return seqs, false
}

// isExactPointPinOwner reports whether owner strictly pins a single commit
// sequence rather than a multi-commit retention floor (>= seq).
//
// PinOwnerRecoverableRoot (used by RecoverableRootSet / PhysicalSnapshotCutV1),
// PinOwnerPageRetention, and PinOwnerUnknown are conservatively routed to
// rayFloor so deferred exports and unknown callers never see post-floor pages
// recycled between point pins.
func isExactPointPinOwner(owner PinOwner) bool {
	switch owner {
	case PinOwnerSnapshot, PinOwnerBuildGroup, PinOwnerOptimisticWrite, PinOwnerVlogRewrite:
		return true
	default:
		return false
	}
}

// AppendPointAndRayPinnedSeqs partitions active pins into exact single-commit
// point pins (appended to pointDst) and range/unknown pins folded into
// rayFloor (0 means no ray pin is active).
//
// If any active pin has seq == 0, hasZero is true and callers must fail closed
// (block all reuse). If more than MaxPinnedSeqs distinct point pins are active
// (or pointDst already exceeds MaxPinnedSeqs), overflow is true and callers
// must fall back to a complete single-watermark minimum scan (e.g.
// MinPinnedSeq) rather than passing a partial slice to NewIntervalCapability.
func (r *ReaderRegistry) AppendPointAndRayPinnedSeqs(pointDst []uint64) (pointSeqs []uint64, rayFloor uint64, hasZero bool, overflow bool) {
	if r == nil {
		return pointDst, 0, false, false
	}
	distinct := 0
	for i, seq := range pointDst {
		if seq == 0 {
			return pointDst, 0, true, false
		}
		if !slices.Contains(pointDst[:i], seq) {
			distinct++
		}
	}
	if distinct > MaxPinnedSeqs {
		return pointDst, 0, false, true
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	pointSeqs = pointDst
	addRay := func(seq uint64) {
		if rayFloor == 0 || seq < rayFloor {
			rayFloor = seq
		}
	}
	appendPoint := func(seq uint64) bool {
		if slices.Contains(pointSeqs, seq) {
			return true
		}
		if distinct >= MaxPinnedSeqs {
			return false
		}
		pointSeqs = append(pointSeqs, seq)
		distinct++
		return true
	}

	for i := range r.fastShards {
		// Read seq before count to bias concurrent releases conservatively,
		// matching loadFastMinForPurpose. Holding r.mu prevents first claims
		// from overwriting seq/purpose on this shard during the scan.
		seq := r.fastShards[i].seq.Load()
		c1 := r.fastShards[i].count.Load()
		if c1 <= 0 {
			continue
		}
		if seq == 0 {
			return pointSeqs, 0, true, false
		}
		var ownerSum int64
		hasRayOwner := false
		for o := PinOwner(0); o < pinOwnerCount; o++ {
			oc := r.fastShards[i].ownerCounts[o].Load()
			if oc <= 0 {
				continue
			}
			ownerSum += int64(oc)
			if !isExactPointPinOwner(o) {
				hasRayOwner = true
			}
		}
		c2 := r.fastShards[i].count.Load()
		// If a ray owner is present or a concurrent lock-free join/unregister
		// is mid-flight updating ownerCounts, conservatively fold seq into
		// rayFloor instead of trusting point-only classification.
		if hasRayOwner || c2 != c1 || ownerSum != int64(c1) {
			addRay(seq)
			continue
		}
		if !appendPoint(seq) {
			return pointSeqs, rayFloor, false, true
		}
	}

	for _, pin := range r.seqs {
		if pin.seq == math.MaxUint64 {
			continue
		}
		if pin.seq == 0 {
			return pointSeqs, 0, true, false
		}
		if !isExactPointPinOwner(pin.owner) {
			addRay(pin.seq)
			continue
		}
		if !appendPoint(pin.seq) {
			return pointSeqs, rayFloor, false, true
		}
	}
	return pointSeqs, rayFloor, false, false
}
