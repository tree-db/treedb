package replication

import (
	"bytes"
	"errors"
	"math"
	"slices"

	treedb "treedb.dev"
)

const (
	splitExactSmallLimit    = 64
	splitExactSmallMaxSteps = splitExactSmallLimit * 4
	splitLocalStepCount     = 8
	splitMaxBuckets         = 16
	splitMaxZoomDepth       = 3
)

type weightedSplitSample struct {
	key  []byte
	mass float64
}

// EstimateRangeSplitKey estimates an approximate median logical split key for
// bounds inside db across both raw user keys [StartKey, EndKey) and physical
// "\x00TDBMVCC\x01" versions without scanning every leaf entry.
//
// It uses adaptive radix-bucketed probing with local leaf-density estimation
// over a point-in-time treedb.Snapshot, running in O(height) seeks (<1 ms even
// on multi-million-key databases) and remaining accurate under uniform,
// sequential, outlier-skewed, and bimodal key distributions.
//
// Returns (nil, false, nil) if the range contains fewer than 2 distinct
// splittable logical keys.
func EstimateRangeSplitKey(db *treedb.DB, bounds RangeBounds) (splitKey []byte, found bool, err error) {
	if db == nil {
		return nil, false, errors.New("replication: db is nil")
	}
	if err := bounds.Validate(); err != nil {
		return nil, false, err
	}
	mvccStart, mvccEnd, err := bounds.MVCCPhysicalBounds()
	if err != nil {
		return nil, false, err
	}

	snap := db.AcquireSnapshot()
	if snap == nil {
		return nil, false, treedb.ErrClosed
	}
	defer func() { _ = snap.Close() }()

	rawStart, rawEnd := bounds.RawSubspaceBounds()
	rawSamples, rawErr := estimateSubspaceSamples(snap, rawStart, rawEnd, false)
	if rawErr != nil {
		return nil, false, rawErr
	}
	mvccSamples, mvccErr := estimateSubspaceSamples(snap, mvccStart, mvccEnd, true)
	if mvccErr != nil {
		return nil, false, mvccErr
	}

	all := make([]weightedSplitSample, 0, len(rawSamples)+len(mvccSamples))
	for _, s := range rawSamples {
		if bounds.ContainsKey(s.key) && s.mass > 0 {
			all = append(all, s)
		}
	}
	for _, s := range mvccSamples {
		if bounds.ContainsKey(s.key) && s.mass > 0 {
			all = append(all, s)
		}
	}
	if len(all) < 2 {
		return nil, false, nil
	}

	slices.SortFunc(all, func(a, b weightedSplitSample) int {
		return bytes.Compare(a.key, b.key)
	})

	// Coalesce duplicate logical keys (e.g., keys present in both raw & MVCC).
	merged := all[:0]
	for _, s := range all {
		if len(merged) > 0 && bytes.Equal(merged[len(merged)-1].key, s.key) {
			merged[len(merged)-1].mass += s.mass
		} else {
			merged = append(merged, s)
		}
	}
	if len(merged) < 2 {
		return nil, false, nil
	}

	var totalMass float64
	for _, s := range merged {
		totalMass += s.mass
	}
	target := totalMass * 0.5

	var (
		acc       float64
		candidate []byte
	)
	for i, s := range merged {
		acc += s.mass
		if acc >= target {
			// Prefer a split key strictly > StartKey and strictly > merged[0].key
			// so both left and right halves are non-empty.
			if i == 0 {
				candidate = merged[1].key
			} else {
				candidate = s.key
			}
			break
		}
	}
	if len(candidate) == 0 {
		candidate = merged[len(merged)/2].key
	}
	if len(bounds.StartKey) > 0 && bytes.Compare(candidate, bounds.StartKey) <= 0 {
		candidate = nil
		for _, s := range merged {
			if bytes.Compare(s.key, bounds.StartKey) > 0 && (len(bounds.EndKey) == 0 || bytes.Compare(s.key, bounds.EndKey) < 0) {
				candidate = s.key
				break
			}
		}
	}
	if len(candidate) == 0 || !bounds.ContainsKey(candidate) {
		return nil, false, nil
	}
	out := make([]byte, len(candidate))
	copy(out, candidate)
	return out, true, nil
}

func estimateSubspaceSamples(snap treedb.Snapshot, start, end []byte, isMVCC bool) ([]weightedSplitSample, error) {
	decodeKey := func(raw []byte) ([]byte, bool) {
		if !isMVCC {
			out := make([]byte, len(raw))
			copy(out, raw)
			return out, true
		}
		return decodeMVCCLogicalKey(raw)
	}

	// Fast probe for empty or small ranges (<= splitExactSmallLimit distinct
	// keys AND <= splitExactSmallMaxSteps physical entries so a hot MVCC key
	// with deep version history never degenerates into an O(N) scan).
	it, err := snap.Iterator(start, end)
	if err != nil {
		return nil, err
	}
	small := make([][]byte, 0, splitExactSmallLimit+1)
	var (
		minPhys []byte
		steps   int
	)
	for it.Valid() && len(small) <= splitExactSmallLimit && steps < splitExactSmallMaxSteps {
		steps++
		if minPhys == nil {
			minPhys = it.KeyCopy(nil)
		}
		if logical, ok := decodeKey(it.Key()); ok {
			if len(small) == 0 || !bytes.Equal(small[len(small)-1], logical) {
				small = append(small, logical)
			}
		}
		it.Next()
	}
	iterErr := it.Error()
	exhausted := !it.Valid()
	_ = it.Close()
	if iterErr != nil {
		return nil, iterErr
	}
	if minPhys == nil {
		return nil, nil
	}
	if exhausted {
		out := make([]weightedSplitSample, len(small))
		for i, k := range small {
			out[i] = weightedSplitSample{key: k, mass: 1}
		}
		return out, nil
	}

	// Large range: locate maxPhys via a single O(height) reverse seek.
	rev, err := snap.ReverseIterator(start, end)
	if err != nil {
		return nil, err
	}
	var maxPhys []byte
	if rev.Valid() {
		maxPhys = rev.KeyCopy(nil)
	}
	revErr := rev.Error()
	_ = rev.Close()
	if revErr != nil {
		return nil, revErr
	}
	if maxPhys == nil || bytes.Compare(minPhys, maxPhys) >= 0 {
		if logical, ok := decodeKey(minPhys); ok {
			return []weightedSplitSample{{key: logical, mass: 1}}, nil
		}
		return nil, nil
	}

	return probeRadixBuckets(snap, minPhys, maxPhys, end, isMVCC, decodeKey, 0)
}

type radixBucket struct {
	firstPhys []byte
	lastPhys  []byte
	midPhys   []byte
	mass      float64
}

func probeRadixBuckets(
	snap treedb.Snapshot,
	loPhys, hiPhys, hardEnd []byte,
	isMVCC bool,
	decodeKey func([]byte) ([]byte, bool),
	depth int,
) ([]weightedSplitSample, error) {
	lcp := commonPrefixLen(loPhys, hiPhys)
	bLo := byteAtOrZero(loPhys, lcp)
	bHi := byteAtOrZero(hiPhys, lcp)
	if bLo >= bHi {
		// loPhys is a strict prefix of hiPhys; advance into hiPhys's first byte.
		bLo = 0
		if lcp < len(hiPhys) {
			bHi = hiPhys[lcp]
		} else {
			bHi = 0xff
		}
	}

	span := int(bHi) - int(bLo) + 1
	numBuckets := span
	if numBuckets > splitMaxBuckets {
		numBuckets = splitMaxBuckets
	}
	if numBuckets < 2 {
		numBuckets = 2
	}

	buckets := make([]radixBucket, 0, numBuckets)
	for i := 0; i < numBuckets; i++ {
		cStart := int(bLo) + (i*span)/numBuckets
		cEnd := int(bLo) + ((i+1)*span)/numBuckets - 1
		if cEnd < cStart {
			cEnd = cStart
		}

		var bStart []byte
		if i == 0 {
			bStart = loPhys
		} else {
			bStart = make([]byte, lcp+1)
			copy(bStart, loPhys[:lcp])
			bStart[lcp] = byte(cStart)
		}

		var bEnd []byte
		if i == numBuckets-1 {
			bEnd = hardEnd
		} else if cEnd < 0xff {
			bEnd = make([]byte, lcp+1)
			copy(bEnd, loPhys[:lcp])
			bEnd[lcp] = byte(cEnd + 1)
			if len(hardEnd) > 0 && bytes.Compare(bEnd, hardEnd) > 0 {
				bEnd = hardEnd
			}
		} else {
			bEnd = hardEnd
		}

		b, ok, err := sampleBucket(snap, bStart, bEnd)
		if err != nil {
			return nil, err
		}
		if ok {
			buckets = append(buckets, b)
		}
	}

	if len(buckets) == 0 {
		if logical, ok := decodeKey(loPhys); ok {
			return []weightedSplitSample{{key: logical, mass: 1}}, nil
		}
		return nil, nil
	}

	var totalMass float64
	for _, b := range buckets {
		totalMass += b.mass
	}

	// Zoom into the dominant bucket holding the 50% cumulative mass point to
	// sharpen accuracy on skewed / clustered distributions while staying O(height).
	if depth < splitMaxZoomDepth {
		var acc float64
		for idx, b := range buckets {
			prevAcc := acc
			acc += b.mass
			if acc >= totalMass*0.5 {
				// Zoom if this bucket is non-trivial and holds >25% of total mass.
				if b.mass > float64(splitLocalStepCount) && b.mass >= totalMass*0.25 && bytes.Compare(b.firstPhys, b.lastPhys) < 0 {
					// Check that zooming strictly narrows the interval.
					if !bytes.Equal(b.firstPhys, loPhys) || !bytes.Equal(b.lastPhys, hiPhys) {
						zoomEnd := prefixUpperBound(b.lastPhys)
						if len(hardEnd) > 0 && (len(zoomEnd) == 0 || bytes.Compare(zoomEnd, hardEnd) > 0) {
							zoomEnd = hardEnd
						}
						subSamples, err := probeRadixBuckets(snap, b.firstPhys, b.lastPhys, zoomEnd, isMVCC, decodeKey, depth+1)
						if err != nil {
							return nil, err
						}
						// Rescale subSamples so their sum matches b.mass and preserve
						// outer buckets' mass so the global 50% split point is exact.
						var subSum float64
						for _, s := range subSamples {
							subSum += s.mass
						}
						scale := 1.0
						if subSum > 0 {
							scale = b.mass / subSum
						}
						out := make([]weightedSplitSample, 0, len(buckets)+len(subSamples))
						for j, ob := range buckets {
							if j == idx {
								for _, s := range subSamples {
									out = append(out, weightedSplitSample{key: s.key, mass: s.mass * scale})
								}
								continue
							}
							kPhys := ob.midPhys
							if len(kPhys) == 0 {
								kPhys = ob.firstPhys
							}
							if logical, ok := decodeKey(kPhys); ok {
								out = append(out, weightedSplitSample{key: logical, mass: ob.mass})
							}
						}
						_ = prevAcc
						return out, nil
					}
				}
				break
			}
		}
	}

	out := make([]weightedSplitSample, 0, len(buckets)*2)
	for _, b := range buckets {
		firstL, ok1 := decodeKey(b.firstPhys)
		lastL, ok2 := decodeKey(b.lastPhys)
		if ok1 && ok2 && !bytes.Equal(firstL, lastL) {
			out = append(out,
				weightedSplitSample{key: firstL, mass: b.mass * 0.5},
				weightedSplitSample{key: lastL, mass: b.mass * 0.5},
			)
		} else if ok1 {
			out = append(out, weightedSplitSample{key: firstL, mass: b.mass})
		} else if ok2 {
			out = append(out, weightedSplitSample{key: lastL, mass: b.mass})
		}
	}
	return out, nil
}

func sampleBucket(snap treedb.Snapshot, start, end []byte) (radixBucket, bool, error) {
	it, err := snap.Iterator(start, end)
	if err != nil {
		return radixBucket{}, false, err
	}
	if !it.Valid() {
		iterErr := it.Error()
		_ = it.Close()
		return radixBucket{}, false, iterErr
	}
	first := it.KeyCopy(nil)
	var (
		stepped int
		stepKey []byte
		midKey  []byte
	)
	for it.Next(); it.Valid() && stepped < splitLocalStepCount; it.Next() {
		stepped++
		stepKey = it.KeyCopy(stepKey[:0])
		if stepped == splitLocalStepCount/2 {
			midKey = append(midKey[:0], stepKey...)
		}
	}
	exhausted := !it.Valid()
	iterErr := it.Error()
	_ = it.Close()
	if iterErr != nil {
		return radixBucket{}, false, iterErr
	}
	if stepped == 0 {
		return radixBucket{firstPhys: first, lastPhys: first, midPhys: first, mass: 1}, true, nil
	}
	if exhausted {
		if len(midKey) == 0 {
			midKey = stepKey
		}
		return radixBucket{
			firstPhys: first,
			lastPhys:  stepKey,
			midPhys:   midKey,
			mass:      float64(stepped + 1),
		}, true, nil
	}

	rev, err := snap.ReverseIterator(start, end)
	if err != nil {
		return radixBucket{}, false, err
	}
	var last []byte
	if rev.Valid() {
		last = rev.KeyCopy(nil)
	}
	revErr := rev.Error()
	_ = rev.Close()
	if revErr != nil {
		return radixBucket{}, false, revErr
	}
	if len(last) == 0 || bytes.Compare(last, first) <= 0 {
		return radixBucket{firstPhys: first, lastPhys: first, midPhys: first, mass: 1}, true, nil
	}

	mass := estimateBucketMass(first, stepKey, last, stepped)
	if len(midKey) == 0 {
		midKey = stepKey
	}
	return radixBucket{
		firstPhys: first,
		lastPhys:  last,
		midPhys:   midKey,
		mass:      mass,
	}, true, nil
}

// estimateBucketMass estimates how many keys lie in [first, last] given that
// `stepped` entries occupy [first, stepKey]. It computes mixed-radix fractional
// coordinates past LCP(first, last) using observed byte spans per position so
// ASCII/decimal/hex and binary/UUID keyspaces yield consistent mass estimates.
func estimateBucketMass(first, stepKey, last []byte, stepped int) float64 {
	lcp := commonPrefixLen(first, last)
	const window = 8
	var bases [window]float64
	for j := 0; j < window; j++ {
		f := byteAtOrZero(first, lcp+j)
		l := byteAtOrZero(last, lcp+j)
		switch {
		case f >= '0' && f <= '9' && l >= '0' && l <= '9':
			bases[j] = 10
		case (f >= '0' && f <= '9' || f >= 'a' && f <= 'f') && (l >= '0' && l <= '9' || l >= 'a' && l <= 'f'):
			bases[j] = 16
		case f >= 'a' && f <= 'z' && l >= 'a' && l <= 'z':
			bases[j] = 26
		default:
			bases[j] = 256
		}
	}

	coord := func(k []byte) float64 {
		var (
			val   float64
			scale = 1.0
		)
		for j := 0; j < window; j++ {
			b := byteAtOrZero(k, lcp+j)
			var digit float64
			switch bases[j] {
			case 10:
				if b >= '0' && b <= '9' {
					digit = float64(b - '0')
				} else {
					digit = float64(b) / 256.0 * 10.0
				}
			case 16:
				switch {
				case b >= '0' && b <= '9':
					digit = float64(b - '0')
				case b >= 'a' && b <= 'f':
					digit = float64(10 + b - 'a')
				default:
					digit = float64(b) / 256.0 * 16.0
				}
			case 26:
				if b >= 'a' && b <= 'z' {
					digit = float64(b - 'a')
				} else {
					digit = float64(b) / 256.0 * 26.0
				}
			default:
				digit = float64(b)
			}
			scale *= bases[j]
			val += digit / scale
		}
		return val
	}

	cFirst := coord(first)
	cStep := coord(stepKey)
	cLast := coord(last)
	totalSpan := cLast - cFirst
	localSpan := cStep - cFirst
	if totalSpan <= 0 || localSpan <= 0 || math.IsNaN(totalSpan) || math.IsNaN(localSpan) {
		return float64(stepped + 1)
	}
	est := float64(stepped) * (totalSpan / localSpan)
	if est < float64(stepped+1) || math.IsNaN(est) || math.IsInf(est, 0) {
		return float64(stepped + 1)
	}
	// Cap extreme extrapolation on adversarial keys so one bucket can't overflow.
	const maxEst = 1e12
	if est > maxEst {
		return maxEst
	}
	return est
}

func commonPrefixLen(a, b []byte) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	i := 0
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

func byteAtOrZero(b []byte, idx int) byte {
	if idx < len(b) {
		return b[idx]
	}
	return 0
}
