package valuelog

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/tree-db/compress/zstd"
)

const (
	// DefaultPromotionProbeMaxFrames bounds the number of frames decoded and
	// trial-encoded during a per-segment promotion probe.
	DefaultPromotionProbeMaxFrames = 12
	// DefaultPromotionProbeMaxRawBytes bounds the cumulative raw payload bytes
	// trial-encoded during a per-segment promotion probe.
	DefaultPromotionProbeMaxRawBytes int64 = 192 << 10

	maxPromotionProbeFrameBodyBytes int64 = 4 << 20
	maxPromotionProbeFrameRawBytes  int64 = 4 << 20
	probeRegroupTargetRawBytes            = 128 << 10
	probeHeaderCtxCheckInterval           = 64
	probeScanBufBytes               int64 = 256 << 10
)

// probeReadAtWindow coalesces sequential/nearby ReadAt calls into a bounded
// read-ahead buffer (mirroring ReaderAtHasAnyBlockCodecFramesContext) so local
// *os.File scans avoid per-frame ReadAt syscalls on many-small-frame segments.
type probeReadAtWindow struct {
	r     io.ReaderAt
	size  int64
	buf   []byte
	start int64
	end   int64
}

func newProbeReadAtWindow(r io.ReaderAt, size int64, maxBuf int64) probeReadAtWindow {
	if maxBuf <= 0 {
		maxBuf = probeScanBufBytes
	}
	bufSize := size
	if bufSize > maxBuf {
		bufSize = maxBuf
	}
	minPrefix := int64(HeaderSize + FrameHeaderSize)
	if bufSize < minPrefix {
		bufSize = minPrefix
	}
	return probeReadAtWindow{
		r:    r,
		size: size,
		buf:  make([]byte, int(bufSize)),
	}
}

// readSlice returns a slice of length need starting at off from the coalesced
// read-ahead window (or dst when need > len(w.buf)). If skipAhead is true (e.g.
// consecutive records are >= maxBuf apart), it fetches only need bytes so it
// does not read payload bytes that will immediately be skipped.
func (w *probeReadAtWindow) readSlice(off int64, need int, skipAhead bool, dst []byte) ([]byte, []byte, error) {
	if need <= 0 {
		return nil, dst, nil
	}
	if off < 0 || off > w.size {
		return nil, dst, io.EOF
	}
	if off >= w.start && off+int64(need) <= w.end {
		rel := int(off - w.start)
		return w.buf[rel : rel+need], dst, nil
	}
	if need > len(w.buf) {
		if cap(dst) < need {
			dst = make([]byte, need)
		} else {
			dst = dst[:need]
		}
		n, err := w.r.ReadAt(dst, off)
		if n < need {
			if err == nil {
				err = io.ErrUnexpectedEOF
			}
			return nil, dst, err
		}
		return dst, dst, nil
	}
	want := int64(len(w.buf))
	if skipAhead && int64(need) < want {
		want = int64(need)
	}
	if rem := w.size - off; rem < want {
		want = rem
	}
	if want < int64(need) {
		return nil, dst, io.ErrUnexpectedEOF
	}
	n, err := w.r.ReadAt(w.buf[:want], off)
	if n < need {
		if err == nil {
			err = io.ErrUnexpectedEOF
		}
		return nil, dst, err
	}
	w.start = off
	w.end = off + int64(n)
	return w.buf[:need], dst, nil
}

// SegmentProbeResult reports bounded empirical compression measurements for a
// value-log segment. Callers translate this result into
// compresspolicy.SegmentProbeObservation without introducing an import cycle.
type SegmentProbeResult struct {
	CurrentCodec         BlockCodec
	CurrentStoredBytes   int64
	RawBytes             int64
	MinLZBytes           int64
	CandidateStoredBytes int64
	CandidateCodec       BlockCodec
	CandidateZSTDLevel   zstd.EncoderLevel
	TotalRecords         int
	AvgRecordBytes       int
	SampledFrames        int
	DictFramesSkipped    int
	Complete             bool
}

// PromotionProbeCandidate describes one trial compression configuration for
// ProbeSegmentWithOptionsContext.
type PromotionProbeCandidate struct {
	Codec     BlockCodec
	ZSTDLevel zstd.EncoderLevel
	DictID    uint64
	Dict      []byte
}

// PromotionProbeCandidateResult reports measured stored bytes and encode/decode
// timings for one trial compression candidate.
type PromotionProbeCandidateResult struct {
	Codec       BlockCodec
	ZSTDLevel   zstd.EncoderLevel
	DictID      uint64
	StoredBytes int64
	EncodeNs    int64
	DecodeNs    int64
	TrialCount  int
	ErrorCount  int
}

// PromotionProbeOptions configures ProbeSegmentWithOptionsContext.
type PromotionProbeOptions struct {
	TargetCodec           BlockCodec
	TargetZSTDLevel       zstd.EncoderLevel
	MaxSampleFrames       int
	MaxSampleRawBytes     int64
	TargetRegroupRawBytes int
	MaxRegroupK           int
	DictLookup            func(dictID uint64) ([]byte, error)
	Candidates            []PromotionProbeCandidate
	Clock                 func() time.Time
}

// PromotionProbeResult extends SegmentProbeResult with per-candidate measured
// sizes and encode/decode CPU timings.
type PromotionProbeResult struct {
	SegmentProbeResult
	Candidates    []PromotionProbeCandidateResult
	MinLZEncodeNs int64
	MinLZDecodeNs int64
}

type probeFrameLoc struct {
	off     int64
	bodyLen int64
	region  uint8 // 0=head, 1=mid, 2=tail
}

// collectProbeFrameLocationsContext scans record headers across r[0:size) and
// selects up to maxFrames non-encrypted grouped frames distributed across the
// head, middle, and tail of the segment using O(maxFrames) memory. Dictionary
// frames are skipped unless allowDict is true.
func collectProbeFrameLocationsContext(ctx context.Context, r io.ReaderAt, size int64, maxFrames int, allowDict bool) (selected []probeFrameLoc, dictSkipped int, complete bool, err error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, 0, false, err
		}
	}
	if r == nil || size < int64(HeaderSize+FrameHeaderSize) || maxFrames <= 0 {
		return nil, 0, true, nil
	}

	headQuota := maxFrames / 3
	if headQuota < 1 {
		headQuota = 1
	}
	midQuota := maxFrames / 3
	tailQuota := maxFrames - headQuota - midQuota
	if tailQuota < 0 {
		tailQuota = 0
	}

	initial := make([]probeFrameLoc, 0, maxFrames)
	mid := make([]probeFrameLoc, 0, midQuota)
	var tail []probeFrameLoc
	if tailQuota > 0 {
		tail = make([]probeFrameLoc, 0, tailQuota)
	}
	tailRingIdx := 0
	tailFilled := false

	const headerAndFrameSize = HeaderSize + FrameHeaderSize
	win := newProbeReadAtWindow(r, size, probeScanBufBytes)
	var (
		off         int64
		totalSeen   int
		headersRead int
		prevSpan    int64
	)
	midStartOff := size / 2

	for size-off >= int64(headerAndFrameSize) {
		if ctx != nil && headersRead%probeHeaderCtxCheckInterval == 0 {
			if err := ctx.Err(); err != nil {
				return nil, dictSkipped, false, err
			}
		}
		headersRead++
		hdr, _, readErr := win.readSlice(off, headerAndFrameSize, prevSpan >= probeScanBufBytes, nil)
		if readErr != nil {
			if errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF) {
				break
			}
			return nil, dictSkipped, false, readErr
		}
		if hdr[4] != Version {
			break
		}
		bodyLen := int64(binary.LittleEndian.Uint32(hdr[16:20]))
		if bodyLen < 0 || bodyLen > size-off-int64(HeaderSize) {
			break
		}
		if hdr[5]&recordFlagGrouped != 0 && bodyLen >= int64(FrameHeaderSize) && bodyLen <= maxPromotionProbeFrameBodyBytes {
			frameHeader := hdr[HeaderSize:]
			if frameHeader[0] == FrameVersion && frameHeader[2] > 0 {
				flags := frameHeader[1]
				dictID := binary.LittleEndian.Uint64(frameHeader[4:12])
				if flags&FrameFlagEncrypted == 0 {
					if dictID != 0 && !allowDict {
						dictSkipped++
					} else {
						loc := probeFrameLoc{off: off, bodyLen: bodyLen}
						totalSeen++
						if len(initial) < maxFrames {
							initial = append(initial, loc)
						}
						if midQuota > 0 && len(mid) < midQuota && off >= midStartOff {
							mid = append(mid, loc)
						}
						if tailQuota > 0 {
							if len(tail) < tailQuota {
								tail = append(tail, loc)
							} else {
								tail[tailRingIdx] = loc
								tailRingIdx = (tailRingIdx + 1) % tailQuota
								tailFilled = true
							}
						}
					}
				}
			}
		}
		prevSpan = int64(HeaderSize) + bodyLen
		off += prevSpan
	}

	if totalSeen <= maxFrames {
		// Partition small segments into head/mid/tail regions by frame index so
		// large head frames (>= 64 KiB) cannot starve mid/tail frames out of
		// maxSampleRawBytes.
		n := len(initial)
		if n >= 3 {
			firstCut := n / 3
			secondCut := (2 * n) / 3
			for i := range initial {
				switch {
				case i < firstCut:
					initial[i].region = 0
				case i < secondCut:
					initial[i].region = 1
				default:
					initial[i].region = 2
				}
			}
		} else if n == 2 {
			initial[0].region = 0
			initial[1].region = 2
		}
		return initial, dictSkipped, true, nil
	}

	// Merge head + mid + tail in ascending offset order without duplicates.
	out := make([]probeFrameLoc, 0, maxFrames)
	addUnique := func(loc probeFrameLoc, region uint8) {
		if len(out) >= maxFrames {
			return
		}
		for _, existing := range out {
			if existing.off == loc.off {
				return
			}
		}
		loc.region = region
		out = append(out, loc)
	}
	for i := 0; i < headQuota && i < len(initial); i++ {
		addUnique(initial[i], 0)
	}
	for _, loc := range mid {
		addUnique(loc, 1)
	}
	if tailQuota > 0 && len(tail) > 0 {
		if tailFilled {
			for i := 0; i < len(tail); i++ {
				addUnique(tail[(tailRingIdx+i)%len(tail)], 2)
			}
		} else {
			for _, loc := range tail {
				addUnique(loc, 2)
			}
		}
	}
	// Backfill any remaining slots from initial if mid/tail overlapped.
	for _, loc := range initial {
		if len(out) >= maxFrames {
			break
		}
		addUnique(loc, 0)
	}
	// Keep ascending offset order for sequential-friendly I/O.
	for i := 1; i < len(out); i++ {
		cur := out[i]
		j := i - 1
		for j >= 0 && out[j].off > cur.off {
			out[j+1] = out[j]
			j--
		}
		out[j+1] = cur
	}
	return out, dictSkipped, true, nil
}

// ProbeSegmentForPromotionContext samples up to maxSampleFrames (default 12)
// and maxSampleRawBytes (default 192 KiB) distributed across the head, middle,
// and tail of a value-log segment, decodes the raw payloads, and trial-encodes
// them with MinLZ and targetCodec@targetZSTDLevel to compare directly against
// the segment's actual on-disk stored bytes.
func ProbeSegmentForPromotionContext(
	ctx context.Context,
	r io.ReaderAt,
	size int64,
	targetCodec BlockCodec,
	targetZSTDLevel zstd.EncoderLevel,
	maxSampleFrames int,
	maxSampleRawBytes int64,
) (SegmentProbeResult, error) {
	res, err := probeSegmentWithOptionsContext(ctx, r, size, PromotionProbeOptions{
		TargetCodec:       targetCodec,
		TargetZSTDLevel:   targetZSTDLevel,
		MaxSampleFrames:   maxSampleFrames,
		MaxSampleRawBytes: maxSampleRawBytes,
	}, false)
	return res.SegmentProbeResult, err
}

func ensureProbeDecodeScratch(dst []byte, need int) []byte {
	if need <= 0 {
		return dst[:0]
	}
	if cap(dst) < need {
		return make([]byte, 0, need)
	}
	return dst[:0]
}

func probeTrialCandidate(
	cand PromotionProbeCandidate,
	raw []byte,
	minLZBytes int64,
	minLZValid bool,
	measureTimingAndDecode bool,
	encScratch []byte,
	decScratch []byte,
	clock func() time.Time,
) (storedBytes int64, encNs int64, decNs int64, nextEncScratch []byte, nextDecScratch []byte, ok bool) {
	rawLen64 := int64(len(raw))
	nextEncScratch = encScratch
	nextDecScratch = decScratch
	switch {
	case cand.Codec == BlockCodecNone && cand.DictID == 0:
		return rawLen64, 0, 0, nextEncScratch, nextDecScratch, true
	case cand.Codec == BlockCodecMinLZ && cand.DictID == 0:
		if minLZValid {
			return minLZBytes, 0, 0, nextEncScratch, nextDecScratch, true
		}
		var t0 time.Time
		if measureTimingAndDecode {
			t0 = clock()
		}
		out, encErr := EncodeMinLZAuto(nextEncScratch[:0], raw)
		if measureTimingAndDecode {
			encNs = clock().Sub(t0).Nanoseconds()
		}
		if encErr != nil {
			if errors.Is(encErr, errEncodedTooLarge) {
				return rawLen64, encNs, 0, nextEncScratch, nextDecScratch, true
			}
			return rawLen64, encNs, 0, nextEncScratch, nextDecScratch, false
		}
		nextEncScratch = out[:0]
		stored := int64(len(out))
		if stored > rawLen64 {
			stored = rawLen64
		}
		if measureTimingAndDecode {
			t1 := clock()
			dec, decErr := decodeBlockPayload(uint8(BlockCodecMinLZ), out, uint32(len(raw)), nextDecScratch[:0])
			decNs = clock().Sub(t1).Nanoseconds()
			if decErr != nil || len(dec) != len(raw) {
				return rawLen64, encNs, decNs, nextEncScratch, nextDecScratch, false
			}
			nextDecScratch = dec[:0]
		}
		return stored, encNs, decNs, nextEncScratch, nextDecScratch, true
	case cand.DictID != 0 && len(cand.Dict) > 0 && cand.Codec == BlockCodecLZ4:
		var t0 time.Time
		if measureTimingAndDecode {
			t0 = clock()
		}
		out, encErr := encodeDictLZ4PayloadWithScratch(raw, cand.Dict, nextEncScratch[:0], nil)
		if measureTimingAndDecode {
			encNs = clock().Sub(t0).Nanoseconds()
		}
		if encErr != nil {
			if errors.Is(encErr, errEncodedTooLarge) {
				return rawLen64, encNs, 0, nextEncScratch, nextDecScratch, true
			}
			return rawLen64, encNs, 0, nextEncScratch, nextDecScratch, false
		}
		nextEncScratch = out[:0]
		stored := int64(len(out))
		if stored > rawLen64 {
			stored = rawLen64
		}
		if measureTimingAndDecode {
			t1 := clock()
			dec, decErr := decodeDictLZ4Payload(out, cand.Dict, uint32(len(raw)), nextDecScratch[:0])
			decNs = clock().Sub(t1).Nanoseconds()
			if decErr != nil || len(dec) != len(raw) {
				return rawLen64, encNs, decNs, nextEncScratch, nextDecScratch, false
			}
			nextDecScratch = dec[:0]
		}
		return stored, encNs, decNs, nextEncScratch, nextDecScratch, true
	case cand.DictID != 0 && len(cand.Dict) > 0 && (cand.Codec == BlockCodecNone || cand.Codec == BlockCodecZSTD):
		level := normalizeDictFrameEncodeLevel(cand.ZSTDLevel)
		codecs := getDictCodecsWithOpts(cand.DictID, cand.Dict, level, true)
		if codecs == nil || codecs.encPool == nil || codecs.decPool == nil {
			return rawLen64, 0, 0, nextEncScratch, nextDecScratch, false
		}
		enc := codecs.encPool.Get().(*zstd.Encoder)
		var t0 time.Time
		if measureTimingAndDecode {
			t0 = clock()
		}
		out := enc.EncodeAll(raw, nextEncScratch[:0])
		if measureTimingAndDecode {
			encNs = clock().Sub(t0).Nanoseconds()
		}
		codecs.encPool.Put(enc)
		nextEncScratch = out[:0]
		stored := int64(len(out))
		if stored > rawLen64 {
			stored = rawLen64
		}
		if measureTimingAndDecode {
			nextDecScratch = ensureProbeDecodeScratch(nextDecScratch, zstdDecodeDstCap(uint32(len(raw))))
			dec := codecs.decPool.Get().(*zstd.Decoder)
			t1 := clock()
			decOut, decErr := dec.DecodeAll(out, nextDecScratch[:0])
			decNs = clock().Sub(t1).Nanoseconds()
			codecs.decPool.Put(dec)
			if decErr != nil || len(decOut) != len(raw) {
				return rawLen64, encNs, decNs, nextEncScratch, nextDecScratch, false
			}
			nextDecScratch = decOut[:0]
		}
		return stored, encNs, decNs, nextEncScratch, nextDecScratch, true
	default:
		nextEncScratch = ensureBlockEncodeScratch(nextEncScratch, cand.Codec, len(raw))
		var t0 time.Time
		if measureTimingAndDecode {
			t0 = clock()
		}
		out, encErr := encodeBlockPayloadWithLevelAndScratch(cand.Codec, normalizeBlockZSTDLevel(cand.ZSTDLevel), raw, nextEncScratch[:0], nil)
		if measureTimingAndDecode {
			encNs = clock().Sub(t0).Nanoseconds()
		}
		if encErr != nil {
			if errors.Is(encErr, errEncodedTooLarge) {
				return rawLen64, encNs, 0, nextEncScratch, nextDecScratch, true
			}
			return rawLen64, encNs, 0, nextEncScratch, nextDecScratch, false
		}
		nextEncScratch = out[:0]
		stored := int64(len(out))
		if stored > rawLen64 {
			stored = rawLen64
		}
		if measureTimingAndDecode {
			t1 := clock()
			dec, decErr := decodeBlockPayload(uint8(cand.Codec), out, uint32(len(raw)), nextDecScratch[:0])
			decNs = clock().Sub(t1).Nanoseconds()
			if decErr != nil || len(dec) != len(raw) {
				return rawLen64, encNs, decNs, nextEncScratch, nextDecScratch, false
			}
			nextDecScratch = dec[:0]
		}
		return stored, encNs, decNs, nextEncScratch, nextDecScratch, true
	}
}

// ProbeSegmentWithOptionsContext samples frames across r[0:size), optionally
// decodes dictionary-compressed source frames via opts.DictLookup, regroups
// contiguous payloads up to opts.TargetRegroupRawBytes / opts.MaxRegroupK, and
// runs timed trial encode+decode measurements for each configured candidate.
func ProbeSegmentWithOptionsContext(
	ctx context.Context,
	r io.ReaderAt,
	size int64,
	opts PromotionProbeOptions,
) (PromotionProbeResult, error) {
	return probeSegmentWithOptionsContext(ctx, r, size, opts, true)
}

func probeSegmentWithOptionsContext(
	ctx context.Context,
	r io.ReaderAt,
	size int64,
	opts PromotionProbeOptions,
	measureTimingAndDecode bool,
) (PromotionProbeResult, error) {
	maxSampleFrames := opts.MaxSampleFrames
	if maxSampleFrames <= 0 {
		maxSampleFrames = DefaultPromotionProbeMaxFrames
	}
	maxSampleRawBytes := opts.MaxSampleRawBytes
	if maxSampleRawBytes <= 0 {
		maxSampleRawBytes = DefaultPromotionProbeMaxRawBytes
	}
	regroupTarget := opts.TargetRegroupRawBytes
	if regroupTarget <= 0 {
		regroupTarget = probeRegroupTargetRawBytes
	}
	clock := opts.Clock
	if clock == nil {
		clock = time.Now
	}
	targetZSTDLevel := normalizeBlockZSTDLevel(opts.TargetZSTDLevel)

	candidates := opts.Candidates
	if len(candidates) == 0 {
		candidates = []PromotionProbeCandidate{{
			Codec:     opts.TargetCodec,
			ZSTDLevel: targetZSTDLevel,
		}}
	} else {
		cp := make([]PromotionProbeCandidate, len(opts.Candidates))
		for i, c := range opts.Candidates {
			if c.DictID != 0 {
				if len(c.Dict) == 0 {
					return PromotionProbeResult{}, fmt.Errorf("valuelog: probe candidate %d (dict_id=%d) missing dictionary bytes: %w", i, c.DictID, ErrMissingDict)
				}
				switch c.Codec {
				case BlockCodecNone, BlockCodecZSTD:
					c.ZSTDLevel = normalizeDictFrameEncodeLevel(c.ZSTDLevel)
				case BlockCodecLZ4:
				default:
					return PromotionProbeResult{}, fmt.Errorf("valuelog: probe candidate %d (dict_id=%d) unsupported dict codec %d: %w", i, c.DictID, c.Codec, UnsupportedBlockCodecError{CodecID: uint8(c.Codec)})
				}
			} else {
				c.ZSTDLevel = normalizeBlockZSTDLevel(c.ZSTDLevel)
			}
			cp[i] = c
		}
		candidates = cp
	}

	res := PromotionProbeResult{
		SegmentProbeResult: SegmentProbeResult{
			CandidateCodec:     candidates[0].Codec,
			CandidateZSTDLevel: candidates[0].ZSTDLevel,
		},
		Candidates: make([]PromotionProbeCandidateResult, len(candidates)),
	}
	for i, c := range candidates {
		res.Candidates[i] = PromotionProbeCandidateResult{
			Codec:     c.Codec,
			ZSTDLevel: c.ZSTDLevel,
			DictID:    c.DictID,
		}
	}

	allowDict := opts.DictLookup != nil
	locs, dictSkipped, complete, err := collectProbeFrameLocationsContext(ctx, r, size, maxSampleFrames, allowDict)
	res.DictFramesSkipped = dictSkipped
	if err != nil {
		return res, err
	}
	if len(locs) == 0 {
		res.Complete = complete
		return res, nil
	}

	var (
		bodyBuf         []byte
		decodeScratch   []byte
		encScratch      []byte
		trialDecScratch []byte
		groupRawBuf     []byte
		groupK          int
		groupMinLZKnown int64
		groupAllMinLZ         = true
		prevEndOff      int64 = -1
		codecRawTotals  [8]int64
		dictCache       map[uint64][]byte
	)
	lookupDict := func(dictID uint64) ([]byte, bool) {
		if opts.DictLookup == nil {
			return nil, false
		}
		if dictCache == nil {
			dictCache = make(map[uint64][]byte)
		}
		if d, ok := dictCache[dictID]; ok {
			return d, len(d) > 0
		}
		d, err := opts.DictLookup(dictID)
		if err != nil || len(d) == 0 {
			dictCache[dictID] = nil
			return nil, false
		}
		dictCache[dictID] = d
		return d, true
	}

	flushGroup := func() {
		if len(groupRawBuf) == 0 {
			return
		}
		rawLen64 := int64(len(groupRawBuf))
		// Trial MinLZ: reuse exact on-disk MinLZ bytes when every frame in the
		// contiguous window was already MinLZ. Only skip the encode+decode
		// timing trial when timings are not requested or there are no competing
		// candidates; otherwise time MinLZ with the same clock and buffers as
		// every other candidate so policy competition never mixes an unmeasured
		// prior/EWMA for MinLZ against live wall-clock timings for competitors.
		minLZLen := rawLen64
		minLZEncNs := int64(0)
		minLZDecNs := int64(0)
		minLZOK := true
		if groupAllMinLZ && (!measureTimingAndDecode || len(candidates) <= 1) {
			minLZLen = groupMinLZKnown
		} else {
			var t0 time.Time
			if measureTimingAndDecode {
				t0 = clock()
			}
			out, encErr := EncodeMinLZAuto(encScratch[:0], groupRawBuf)
			if measureTimingAndDecode {
				minLZEncNs = clock().Sub(t0).Nanoseconds()
			}
			if encErr == nil {
				encScratch = out[:0]
				if !groupAllMinLZ && int64(len(out)) < minLZLen {
					minLZLen = int64(len(out))
				}
				if measureTimingAndDecode {
					t1 := clock()
					dec, decErr := decodeBlockPayload(uint8(BlockCodecMinLZ), out, uint32(len(groupRawBuf)), trialDecScratch[:0])
					minLZDecNs = clock().Sub(t1).Nanoseconds()
					if decErr != nil || len(dec) != len(groupRawBuf) {
						minLZOK = false
						if !groupAllMinLZ {
							minLZLen = rawLen64
						}
					} else {
						trialDecScratch = dec[:0]
					}
				}
			} else if !errors.Is(encErr, errEncodedTooLarge) {
				minLZOK = false
			}
			if groupAllMinLZ {
				minLZLen = groupMinLZKnown
			}
		}
		res.MinLZBytes += minLZLen
		res.MinLZEncodeNs += minLZEncNs
		res.MinLZDecodeNs += minLZDecNs

		for i, cand := range candidates {
			var stored, encNs, decNs int64
			var ok bool
			if cand.Codec == BlockCodecMinLZ && cand.DictID == 0 {
				stored, encNs, decNs, ok = minLZLen, minLZEncNs, minLZDecNs, minLZOK
			} else {
				stored, encNs, decNs, encScratch, trialDecScratch, ok = probeTrialCandidate(
					cand, groupRawBuf, minLZLen, false, measureTimingAndDecode, encScratch, trialDecScratch, clock,
				)
			}
			res.Candidates[i].StoredBytes += stored
			res.Candidates[i].EncodeNs += encNs
			res.Candidates[i].DecodeNs += decNs
			if ok {
				res.Candidates[i].TrialCount++
			} else {
				res.Candidates[i].ErrorCount++
			}
		}
		res.CandidateStoredBytes = res.Candidates[0].StoredBytes
		groupRawBuf = groupRawBuf[:0]
		groupK = 0
		groupMinLZKnown = 0
		groupAllMinLZ = true
	}

	// Partition maxSampleRawBytes across the spatial regions (head/mid/tail)
	// present in locs so large (>= 64 KiB) head frames cannot exhaust the byte
	// budget before mid and tail frames are sampled.
	var regionPresent [3]bool
	presentRegions := 0
	for _, loc := range locs {
		rIdx := loc.region
		if rIdx > 2 {
			rIdx = 2
		}
		if !regionPresent[rIdx] {
			regionPresent[rIdx] = true
			presentRegions++
		}
	}
	if presentRegions < 1 {
		presentRegions = 1
	}
	baseRegionQuota := maxSampleRawBytes / int64(presentRegions)
	if baseRegionQuota < 1 {
		baseRegionQuota = 1
	}
	var (
		regionRawBytes [3]int64
		regionFrames   [3]int
	)

	bodyWin := newProbeReadAtWindow(r, size, probeScanBufBytes)
	for _, loc := range locs {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return res, err
			}
		}
		rIdx := loc.region
		if rIdx > 2 {
			rIdx = 2
		}
		// Guarantee at least one sampled frame per present region, and cap each
		// region to its share (plus any unused budget from earlier regions).
		if regionFrames[rIdx] > 0 {
			remainingRegions := int64(0)
			for rr := int(rIdx); rr < 3; rr++ {
				if regionPresent[rr] {
					remainingRegions++
				}
			}
			if remainingRegions < 1 {
				remainingRegions = 1
			}
			quota := baseRegionQuota
			if rem := maxSampleRawBytes - res.RawBytes; rem > 0 {
				if share := rem / remainingRegions; share > quota {
					quota = share
				}
			}
			if regionRawBytes[rIdx] >= quota {
				continue
			}
		}
		// Flush when jumping to a non-adjacent segment region (head -> mid -> tail)
		// so trial grouping only spans genuinely contiguous records.
		if prevEndOff >= 0 && loc.off != prevEndOff {
			flushGroup()
		}
		var bodySlice []byte
		var readErr error
		bodySlice, bodyBuf, readErr = bodyWin.readSlice(loc.off+int64(HeaderSize), int(loc.bodyLen), false, bodyBuf)
		if readErr != nil {
			if errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF) {
				break
			}
			return res, readErr
		}
		nextEndOff := loc.off + int64(HeaderSize) + loc.bodyLen
		fh, _, offsets, payload, err := DecodeFrame(bodySlice)
		if err != nil || fh.K == 0 || fh.Flags&FrameFlagEncrypted != 0 || len(offsets) != int(fh.K)+1 {
			flushGroup()
			prevEndOff = -1
			continue
		}
		rawLen := offsets[len(offsets)-1]
		if rawLen == 0 || int64(rawLen) > maxPromotionProbeFrameRawBytes {
			flushGroup()
			prevEndOff = -1
			continue
		}

		var (
			frameCodec       BlockCodec
			frameStoredBytes int64
			rawPayload       []byte
		)
		if fh.DictID != 0 {
			dict, ok := lookupDict(fh.DictID)
			if !ok {
				res.DictFramesSkipped++
				flushGroup()
				prevEndOff = -1
				continue
			}
			if fh.Flags&FrameFlagCompressed != 0 {
				frameStoredBytes = int64(len(payload))
				switch BlockCodec(fh.Reserved) {
				case BlockCodecLZ4:
					frameCodec = BlockCodecLZ4
					decoded, decErr := decodeDictLZ4Payload(payload, dict, rawLen, decodeScratch[:0])
					if decErr != nil {
						flushGroup()
						prevEndOff = -1
						continue
					}
					decodeScratch = decoded[:0]
					rawPayload = decoded
				case BlockCodecNone:
					frameCodec = BlockCodecZSTD
					codecs := getDictCodecs(fh.DictID, dict)
					if codecs == nil || codecs.decPool == nil {
						res.DictFramesSkipped++
						flushGroup()
						prevEndOff = -1
						continue
					}
					decodeScratch = ensureProbeDecodeScratch(decodeScratch, zstdDecodeDstCap(rawLen))
					dec := codecs.decPool.Get().(*zstd.Decoder)
					decoded, decErr := dec.DecodeAll(payload, decodeScratch[:0])
					codecs.decPool.Put(dec)
					if decErr != nil || uint32(len(decoded)) != rawLen {
						flushGroup()
						prevEndOff = -1
						continue
					}
					decodeScratch = decoded[:0]
					rawPayload = decoded
				default:
					flushGroup()
					prevEndOff = -1
					continue
				}
			} else {
				if int(rawLen) > len(payload) {
					flushGroup()
					prevEndOff = -1
					continue
				}
				frameCodec = BlockCodecNone
				frameStoredBytes = int64(rawLen)
				rawPayload = payload[:rawLen]
			}
		} else if fh.Flags&FrameFlagCompressed != 0 {
			frameCodec = BlockCodec(fh.Reserved)
			frameStoredBytes = int64(len(payload))
			decoded, decErr := decodeBlockPayload(fh.Reserved, payload, rawLen, decodeScratch[:0])
			if decErr != nil {
				flushGroup()
				prevEndOff = -1
				continue
			}
			decodeScratch = decoded[:0]
			rawPayload = decoded
		} else {
			if int(rawLen) > len(payload) {
				flushGroup()
				prevEndOff = -1
				continue
			}
			frameCodec = BlockCodecNone
			frameStoredBytes = int64(rawLen)
			rawPayload = payload[:rawLen]
		}

		rawLen64 := int64(len(rawPayload))
		if int(frameCodec) < len(codecRawTotals) {
			codecRawTotals[frameCodec] += rawLen64
		}
		res.RawBytes += rawLen64
		res.CurrentStoredBytes += frameStoredBytes
		res.TotalRecords += int(fh.K)
		res.SampledFrames++
		regionRawBytes[rIdx] += rawLen64
		regionFrames[rIdx]++

		if opts.MaxRegroupK > 0 && int(fh.K) > opts.MaxRegroupK {
			// Split oversized source frame at decoded record boundaries so
			// trial groups never exceed opts.MaxRegroupK.
			for recIdx := 0; recIdx < int(fh.K); recIdx++ {
				start, end := offsets[recIdx], offsets[recIdx+1]
				if end < start || int(end) > len(rawPayload) {
					continue
				}
				rec := rawPayload[start:end]
				if len(groupRawBuf) > 0 && (len(groupRawBuf)+len(rec) > regroupTarget || groupK >= opts.MaxRegroupK) {
					flushGroup()
				}
				groupRawBuf = append(groupRawBuf, rec...)
				groupK++
				groupAllMinLZ = false
				if len(groupRawBuf) >= regroupTarget || groupK >= opts.MaxRegroupK {
					flushGroup()
				}
			}
		} else {
			if len(groupRawBuf) > 0 && (len(groupRawBuf)+len(rawPayload) > regroupTarget || (opts.MaxRegroupK > 0 && groupK+int(fh.K) > opts.MaxRegroupK)) {
				flushGroup()
			}
			groupRawBuf = append(groupRawBuf, rawPayload...)
			groupK += int(fh.K)
			if frameCodec == BlockCodecMinLZ && fh.DictID == 0 {
				groupMinLZKnown += frameStoredBytes
			} else {
				groupAllMinLZ = false
			}
			if len(groupRawBuf) >= regroupTarget || (opts.MaxRegroupK > 0 && groupK >= opts.MaxRegroupK) {
				flushGroup()
			}
		}
		prevEndOff = nextEndOff
	}
	flushGroup()

	// Select dominant observed on-disk codec by raw bytes covered.
	var bestCodec BlockCodec
	var bestRaw int64
	for c, total := range codecRawTotals {
		if total > bestRaw || (total > 0 && total == bestRaw && bestCodec == BlockCodecNone) {
			bestRaw = total
			bestCodec = BlockCodec(c)
		}
	}
	res.CurrentCodec = bestCodec
	if res.TotalRecords > 0 {
		res.AvgRecordBytes = int(res.RawBytes / int64(res.TotalRecords))
	}
	res.Complete = complete
	return res, nil
}

// EncodeBlockPayloadForProbe encodes raw with codec and zstdLevel into dst for
// bounded promotion and dictionary holdout verification probes.
func EncodeBlockPayloadForProbe(codec BlockCodec, zstdLevel zstd.EncoderLevel, raw, dst []byte) ([]byte, error) {
	if codec == BlockCodecNone || len(raw) == 0 {
		if dst == nil {
			return append([]byte(nil), raw...), nil
		}
		return append(dst[:0], raw...), nil
	}
	dst = ensureBlockEncodeScratch(dst, codec, len(raw))
	return encodeBlockPayloadWithLevelAndScratch(codec, normalizeBlockZSTDLevel(zstdLevel), raw, dst, nil)
}

// SampleSegmentPayloadsContext extracts up to maxSamples individual record
// payloads (bounded by maxRawBytes total) distributed across r[0:size) for
// bounded holdout verification such as dictionary admission checks.
func SampleSegmentPayloadsContext(ctx context.Context, r io.ReaderAt, size int64, maxSamples int, maxRawBytes int64) ([][]byte, error) {
	if maxSamples <= 0 {
		maxSamples = 24
	}
	if maxRawBytes <= 0 {
		maxRawBytes = DefaultPromotionProbeMaxRawBytes
	}
	locs, _, _, err := collectProbeFrameLocationsContext(ctx, r, size, DefaultPromotionProbeMaxFrames, false)
	if err != nil || len(locs) == 0 {
		return nil, err
	}

	samples := make([][]byte, 0, maxSamples)
	var (
		totalRaw      int64
		bodyBuf       []byte
		decodeScratch []byte
	)
	bodyWin := newProbeReadAtWindow(r, size, probeScanBufBytes)
	for _, loc := range locs {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		if len(samples) >= maxSamples || (len(samples) > 0 && totalRaw >= maxRawBytes) {
			break
		}
		var bodySlice []byte
		var readErr error
		bodySlice, bodyBuf, readErr = bodyWin.readSlice(loc.off+int64(HeaderSize), int(loc.bodyLen), false, bodyBuf)
		if readErr != nil {
			if errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF) {
				break
			}
			return nil, readErr
		}
		fh, _, offsets, payload, err := DecodeFrame(bodySlice)
		if err != nil || fh.K == 0 || fh.DictID != 0 || fh.Flags&FrameFlagEncrypted != 0 || len(offsets) != int(fh.K)+1 {
			continue
		}
		rawLen := offsets[len(offsets)-1]
		if rawLen == 0 || int64(rawLen) > maxPromotionProbeFrameRawBytes {
			continue
		}
		var rawPayload []byte
		if fh.Flags&FrameFlagCompressed != 0 {
			decoded, decErr := decodeBlockPayload(fh.Reserved, payload, rawLen, decodeScratch[:0])
			if decErr != nil {
				continue
			}
			decodeScratch = decoded[:0]
			rawPayload = decoded
		} else {
			if int(rawLen) > len(payload) {
				continue
			}
			rawPayload = payload[:rawLen]
		}
		k := int(fh.K)
		stride := 1
		if k > 4 && len(locs) > 1 {
			// Sample spread across each grouped frame rather than taking all
			// holdout samples from the first frame alone.
			perFrame := maxSamples / len(locs)
			if perFrame < 2 {
				perFrame = 2
			}
			if k > perFrame {
				stride = k / perFrame
			}
		}
		for i := 0; i < k && len(samples) < maxSamples; i += stride {
			start, end := offsets[i], offsets[i+1]
			if end <= start || int(end) > len(rawPayload) {
				continue
			}
			recLen := int64(end - start)
			if len(samples) > 0 && totalRaw+recLen > maxRawBytes {
				break
			}
			cp := make([]byte, int(recLen))
			copy(cp, rawPayload[start:end])
			samples = append(samples, cp)
			totalRaw += recLen
		}
	}
	return samples, nil
}
