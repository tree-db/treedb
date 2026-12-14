package valuelog

import (
	"sync/atomic"
	"unsafe"
)

const (
	tinyLFURows          = 4
	tinyLFUMinWidth      = 64
	tinyLFUAdmitMargin   = 2
	tinyLFUAccessBatch   = 64
	tinyLFUHalveMask     = uint64(0x7777777777777777)
	tinyLFUNibbleMask    = uint64(0xF)
	tinyLFUMaxCounter    = uint8(15)
	tinyLFUMaxCASRetries = 4
)

// groupedFrameTinyLFU is a pointer-free, lock-free, -race-safe 4-bit Count-Min
// Sketch with a 1-bit Doorkeeper Bloom filter and periodic halving for
// groupedFrameCache admission control.
//
// Each atomic.Uint64 word in rows packs 16 x 4-bit saturating counters (0..15).
// Hot hits that already saturate at 15 perform zero atomic writes (read-only
// saturation check), and window aging is batched via striped cache counters so
// steady-state hot-hit paths avoid shared atomic contention.
type groupedFrameTinyLFU struct {
	width          uint64
	widthMask      uint64
	wordsPerRow    uint64
	dkMask         uint64
	resetThreshold uint64

	// rows holds tinyLFURows contiguous rows of wordsPerRow atomic.Uint64 words.
	rows []atomic.Uint64
	// dkWords holds a 2*width-bit Doorkeeper Bloom filter cleared on every halve.
	dkWords []atomic.Uint64

	accesses atomic.Uint64
	halving  atomic.Bool
	gen      atomic.Uint64 // seqlock generation: odd while aging active, even when stable
	resets   atomic.Uint64
}

func newGroupedFrameTinyLFU(capacity int) *groupedFrameTinyLFU {
	// Target 8 x 4-bit counters per cache entry across 4 rows (width = 2 * capacity,
	// rounded up to power-of-two >= 64). Total memory is ~4.25 bytes per entry
	// (~1.1 KiB for 256 entries, ~9 KiB for 2048 entries).
	targetWidth := uint64(tinyLFUMinWidth)
	if capacity > 0 {
		if want := uint64(capacity) * 2; want > targetWidth {
			targetWidth = want
		}
	}
	width := uint64(tinyLFUMinWidth)
	for width < targetWidth {
		width <<= 1
	}
	wordsPerRow := width >> 4 // 16 x 4-bit counters per uint64
	dkBits := width * 2       // 2 bits per width slot for low false-positive Doorkeeper
	dkWords := dkBits >> 6

	return &groupedFrameTinyLFU{
		width:          width,
		widthMask:      width - 1,
		wordsPerRow:    wordsPerRow,
		dkMask:         dkBits - 1,
		resetThreshold: 10 * width,
		rows:           make([]atomic.Uint64, tinyLFURows*wordsPerRow),
		dkWords:        make([]atomic.Uint64, dkWords),
	}
}

func (s *groupedFrameTinyLFU) memoryBytes() uint64 {
	if s == nil {
		return 0
	}
	return uint64(unsafe.Sizeof(*s)) +
		uint64(len(s.rows))*uint64(unsafe.Sizeof(atomic.Uint64{})) +
		uint64(len(s.dkWords))*uint64(unsafe.Sizeof(atomic.Uint64{}))
}

func (s *groupedFrameTinyLFU) dkIndices(h uint64) (uint64, uint64) {
	h1 := h & s.dkMask
	h2 := ((h >> 32) ^ (h * 0x9e3779b97f4a7c15 >> 32)) & s.dkMask
	return h1, h2
}

// increment records one observation of hash h in the Doorkeeper / 4-bit CMS.
// First-time observations set only the Doorkeeper bits so one-hit sequential
// scans do not pollute the 4-bit Count-Min Sketch. Already-saturated counters
// skip CAS writes entirely.
func (s *groupedFrameTinyLFU) increment(h uint64) {
	if s == nil {
		return
	}
	b0Idx, b1Idx := s.dkIndices(h)
	w0 := &s.dkWords[b0Idx>>6]
	m0 := uint64(1) << (b0Idx & 63)
	w1 := &s.dkWords[b1Idx>>6]
	m1 := uint64(1) << (b1Idx & 63)

	in0 := (w0.Load() & m0) != 0
	in1 := (w1.Load() & m1) != 0
	if !in0 || !in1 {
		if !in0 {
			w0.Or(m0)
		}
		if !in1 {
			w1.Or(m1)
		}
		return
	}

	h1 := uint32(h)
	h2 := uint32(h>>32) | 1
	mask := uint32(s.widthMask)
	for row := uint64(0); row < tinyLFURows; row++ {
		col := uint64((h1 + uint32(row)*h2) & mask)
		wordIdx := row*s.wordsPerRow + (col >> 4)
		shift := (col & 15) << 2
		word := &s.rows[wordIdx]

		for retry := 0; retry < tinyLFUMaxCASRetries; retry++ {
			cur := word.Load()
			nib := (cur >> shift) & tinyLFUNibbleMask
			if nib == uint64(tinyLFUMaxCounter) {
				break
			}
			next := cur + (uint64(1) << shift)
			if word.CompareAndSwap(cur, next) {
				break
			}
		}
	}
}

// estimate returns the estimated frequency (0..15) of hash h combining the
// 4-row Count-Min Sketch minimum and the Doorkeeper presence bit.
func (s *groupedFrameTinyLFU) estimate(h uint64) uint8 {
	if s == nil {
		return 0
	}
	h1 := uint32(h)
	h2 := uint32(h>>32) | 1
	mask := uint32(s.widthMask)

	minVal := tinyLFUMaxCounter
	for row := uint64(0); row < tinyLFURows; row++ {
		col := uint64((h1 + uint32(row)*h2) & mask)
		wordIdx := row*s.wordsPerRow + (col >> 4)
		shift := (col & 15) << 2
		v := uint8((s.rows[wordIdx].Load() >> shift) & tinyLFUNibbleMask)
		if v < minVal {
			minVal = v
			if minVal == 0 {
				break
			}
		}
	}

	b0Idx, b1Idx := s.dkIndices(h)
	if (s.dkWords[b0Idx>>6].Load()&(uint64(1)<<(b0Idx&63))) != 0 &&
		(s.dkWords[b1Idx>>6].Load()&(uint64(1)<<(b1Idx&63))) != 0 {
		if minVal < tinyLFUMaxCounter {
			minVal++
		}
	}
	return minVal
}

// advanceWindow adds a batched access count and triggers atomic halving when
// the aging window (10 * width accesses) elapses. Rechecks the threshold after
// acquiring halving, subtracts one window while preserving concurrent excess
// accesses, and loops after releasing halving if another full window arrived
// concurrently during halving.
func (s *groupedFrameTinyLFU) advanceWindow(delta uint64, c *groupedFrameCache) {
	if s == nil || delta == 0 {
		return
	}
	if s.accesses.Add(delta) < s.resetThreshold {
		return
	}
	for {
		if !s.halving.CompareAndSwap(false, true) {
			return
		}
		consumed := false
		for {
			cur := s.accesses.Load()
			if cur < s.resetThreshold {
				break
			}
			if s.accesses.CompareAndSwap(cur, cur-s.resetThreshold) {
				consumed = true
				break
			}
		}
		if consumed {
			s.halve()
		}
		s.halving.Store(false)
		if s.accesses.Load() < s.resetThreshold {
			return
		}
	}
}

func (s *groupedFrameTinyLFU) halve() {
	// Bump generation to odd before mutating counters/Doorkeeper and back to
	// even afterwards so shard admitFloors tagged with an older generation are
	// invalidated atomically in O(1) without a cross-shard clear race.
	s.gen.Add(1)
	for i := range s.rows {
		word := &s.rows[i]
		for retry := 0; retry < tinyLFUMaxCASRetries; retry++ {
			cur := word.Load()
			if cur == 0 {
				break
			}
			next := (cur >> 1) & tinyLFUHalveMask
			if word.CompareAndSwap(cur, next) {
				break
			}
		}
	}
	for i := range s.dkWords {
		if s.dkWords[i].Load() != 0 {
			s.dkWords[i].Store(0)
		}
	}
	s.gen.Add(1)
	s.resets.Add(1)
}

func (s *groupedFrameTinyLFU) clear() {
	if s == nil {
		return
	}
	s.gen.Add(1)
	for i := range s.rows {
		if s.rows[i].Load() != 0 {
			s.rows[i].Store(0)
		}
	}
	for i := range s.dkWords {
		if s.dkWords[i].Load() != 0 {
			s.dkWords[i].Store(0)
		}
	}
	s.accesses.Store(0)
	s.gen.Add(1)
}
