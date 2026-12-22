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
	if len(dst) > MaxPinnedSeqs {
		return dst, true
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	seqs = dst
	appendSeq := func(seq uint64) bool {
		if len(seqs) < MaxPinnedSeqs {
			seqs = append(seqs, seq)
			return true
		}
		// Deduplicate before declaring overflow so many cohorts sharing the
		// same sequence do not force an unnecessary watermark fallback.
		if slices.Contains(seqs, seq) {
			return true
		}
		return false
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
