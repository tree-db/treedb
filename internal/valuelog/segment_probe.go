package valuelog

import (
	"context"
	"encoding/binary"
	"errors"
	"io"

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

type probeFrameLoc struct {
	off     int64
	bodyLen int64
	region  uint8 // 0=head, 1=mid, 2=tail
}

// collectProbeFrameLocationsContext scans record headers across r[0:size) and
// selects up to maxFrames non-encrypted, non-dict grouped frames distributed
// across the head, middle, and tail of the segment using O(maxFrames) memory.
func collectProbeFrameLocationsContext(ctx context.Context, r io.ReaderAt, size int64, maxFrames int) (selected []probeFrameLoc, dictSkipped int, complete bool, err error) {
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
					if dictID != 0 {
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
	if maxSampleFrames <= 0 {
		maxSampleFrames = DefaultPromotionProbeMaxFrames
	}
	if maxSampleRawBytes <= 0 {
		maxSampleRawBytes = DefaultPromotionProbeMaxRawBytes
	}
	targetZSTDLevel = normalizeBlockZSTDLevel(targetZSTDLevel)

	res := SegmentProbeResult{
		CandidateCodec:     targetCodec,
		CandidateZSTDLevel: targetZSTDLevel,
	}

	locs, dictSkipped, complete, err := collectProbeFrameLocationsContext(ctx, r, size, maxSampleFrames)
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
		groupRawBuf     []byte
		groupMinLZKnown int64
		groupAllMinLZ         = true
		prevEndOff      int64 = -1
		codecRawTotals  [8]int64
	)

	flushGroup := func() {
		if len(groupRawBuf) == 0 {
			return
		}
		rawLen64 := int64(len(groupRawBuf))
		// Trial MinLZ: reuse exact on-disk MinLZ bytes when every frame in the
		// contiguous window was already MinLZ; otherwise trial-encode MinLZ.
		minLZLen := rawLen64
		if groupAllMinLZ {
			minLZLen = groupMinLZKnown
		} else {
			if out, encErr := EncodeMinLZAuto(encScratch[:0], groupRawBuf); encErr == nil {
				encScratch = out[:0]
				if int64(len(out)) < minLZLen {
					minLZLen = int64(len(out))
				}
			}
		}
		res.MinLZBytes += minLZLen

		// Trial candidate target codec/level on the contiguous window (up to
		// 128 KiB, reflecting Gen >= 1 grouped-frame rewrite/pack width).
		candLen := rawLen64
		switch targetCodec {
		case BlockCodecNone:
			candLen = rawLen64
		case BlockCodecMinLZ:
			candLen = minLZLen
		default:
			encScratch = ensureBlockEncodeScratch(encScratch, targetCodec, len(groupRawBuf))
			if out, encErr := encodeBlockPayloadWithLevelAndScratch(targetCodec, targetZSTDLevel, groupRawBuf, encScratch, nil); encErr == nil {
				encScratch = out[:0]
				if int64(len(out)) < candLen {
					candLen = int64(len(out))
				}
			}
		}
		res.CandidateStoredBytes += candLen
		groupRawBuf = groupRawBuf[:0]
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
		prevEndOff = loc.off + int64(HeaderSize) + loc.bodyLen
		fh, _, offsets, payload, err := DecodeFrame(bodySlice)
		if err != nil || fh.K == 0 || fh.DictID != 0 || fh.Flags&FrameFlagEncrypted != 0 || len(offsets) != int(fh.K)+1 {
			continue
		}
		rawLen := offsets[len(offsets)-1]
		if rawLen == 0 || int64(rawLen) > maxPromotionProbeFrameRawBytes {
			continue
		}

		var (
			frameCodec       BlockCodec
			frameStoredBytes int64
			rawPayload       []byte
		)
		if fh.Flags&FrameFlagCompressed != 0 {
			frameCodec = BlockCodec(fh.Reserved)
			frameStoredBytes = int64(len(payload))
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

		if len(groupRawBuf) > 0 && len(groupRawBuf)+len(rawPayload) > probeRegroupTargetRawBytes {
			flushGroup()
		}
		groupRawBuf = append(groupRawBuf, rawPayload...)
		if frameCodec == BlockCodecMinLZ {
			groupMinLZKnown += frameStoredBytes
		} else {
			groupAllMinLZ = false
		}
		if len(groupRawBuf) >= probeRegroupTargetRawBytes {
			flushGroup()
		}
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
	locs, _, _, err := collectProbeFrameLocationsContext(ctx, r, size, DefaultPromotionProbeMaxFrames)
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
