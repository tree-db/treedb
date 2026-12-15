package nativewire

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"time"

	"treedb.dev/collections"
	iwire "treedb.dev/internal/nativewire"
)

const (
	// readPipelineMaxFrames caps the number of contiguous buffered CommandGetMany
	// v1 frames coalesced from a single connection's bufio.Reader into one
	// Collection.GetManyView wave.
	readPipelineMaxFrames = 32

	// readPipelineMaxIDs caps total document IDs across a single coalesced
	// pipelined GetMany wave so AMAC prefetching and per-connection scratch stay
	// bounded.
	readPipelineMaxIDs = 256

	// readPipelineMaxWavePayloadBytes bounds total document bytes staged across
	// one coalesced wave before falling back to one-at-a-time FIFO delivery.
	// This prevents pipelined multi-MiB documents from multiplying per-connection
	// peak memory by readPipelineMaxFrames while never rejecting valid reads.
	readPipelineMaxWavePayloadBytes = 1 << 20

	// maxRetainedPipelineScratchBytes caps retained per-connection pipelining
	// buffers so a full 32-frame pipelined wave of multi-KiB documents reuses
	// scratch with zero allocations while occasional multi-MiB jumbo docs are
	// not pinned across idle periods.
	maxRetainedPipelineScratchBytes = 256 << 10
)

var errReadPipelineWaveBudget = errors.New("nativewire: read pipeline wave byte budget exceeded")

type readPipelineFrame struct {
	header       iwire.Header
	bodyLen      uint64
	idStart      int
	idCount      int
	payloadBytes uint64
	limitErr     error
}

// readPipelineScratch holds per-connection reusable buffers for single-connection
// wire-pipelining coalescing. It is accessed exclusively by the connection's
// serveRegisteredConn goroutine (zero mutexes, zero channels, zero goroutines).
type readPipelineScratch struct {
	frames [readPipelineMaxFrames]readPipelineFrame

	// flatIDs holds all IDs across frames [0..waveLen-1]. Frame 0's IDs borrow
	// directly from readBody; frames 1..waveLen-1 borrow from idsArena copied
	// before bufio.Reader.Discard.
	flatIDs   [readPipelineMaxIDs][]byte
	idOffsets [readPipelineMaxIDs]int
	idLens    [readPipelineMaxIDs]int
	flatFrame [readPipelineMaxIDs]uint8

	flatFound   [readPipelineMaxIDs]bool
	flatLengths [readPipelineMaxIDs]int
	flatOffsets [readPipelineMaxIDs]int

	presenceBuf [(readPipelineMaxIDs + 7) / 8]byte
	lengthsBuf  [readPipelineMaxIDs]int

	peekIDs  [][]byte
	idsArena []byte
	payload  []byte
	maxVec   uint64

	visitFn func(index int, id, doc []byte, found bool) error
}

func (s *connState) ensureReadPipelineScratch() *readPipelineScratch {
	if s.readPipeline == nil {
		ps := &readPipelineScratch{
			idsArena: make([]byte, 0, 512),
			payload:  make([]byte, 0, 4096),
		}
		ps.visitFn = ps.visit
		s.readPipeline = ps
	}
	return s.readPipeline
}

func (ps *readPipelineScratch) visit(flatIdx int, _, doc []byte, found bool) error {
	if !found {
		return nil
	}
	wf := &ps.frames[ps.flatFrame[flatIdx]]
	if wf.limitErr != nil {
		return nil
	}
	n := len(doc)
	if n > maxInt-int(wf.payloadBytes) {
		wf.limitErr = protocolError(iwire.ErrResourceExhausted, "documents byte-vector length exceeds int capacity")
		return nil
	}
	if ps.maxVec > 0 && uint64(n) > ps.maxVec-wf.payloadBytes {
		wf.limitErr = protocolError(iwire.ErrResourceExhausted, "documents byte-vector length %d exceeds limit %d", wf.payloadBytes+uint64(n), ps.maxVec)
		return nil
	}
	if n > readPipelineMaxWavePayloadBytes || len(ps.payload) > readPipelineMaxWavePayloadBytes-n {
		return errReadPipelineWaveBudget
	}
	wf.payloadBytes += uint64(n)
	ps.flatFound[flatIdx] = true
	ps.flatLengths[flatIdx] = n
	if n > 0 {
		ps.flatOffsets[flatIdx] = len(ps.payload)
		ps.payload = append(ps.payload, doc...)
	}
	return nil
}

func (s *Server) decodeEligiblePipelinedGetMany(
	state *connState,
	body []byte,
	idsBuf [][]byte,
	maxIDs int,
) (string, *collections.Collection, [][]byte, bool) {
	if maxIDs <= 0 {
		return "", nil, idsBuf, false
	}
	sections, err := iwire.DecodeSectionsInto(state.sections, body, s.limits)
	if err != nil {
		return "", nil, idsBuf, false
	}
	state.sections = sections

	cmd, err := s.registry.ValidateRequestSectionsInto(sections, &state.commandScratch)
	if err != nil {
		return "", nil, idsBuf, false
	}
	if cmd.Header.ID != iwire.CommandGetMany || cmd.Header.Version != 1 {
		return "", nil, idsBuf, false
	}
	if _, scoped, scopeErr := singletonSection(cmd.Known, iwire.SectionColocatedVectorMutationScopeV1); scopeErr != nil || scoped {
		return "", nil, idsBuf, false
	}
	if _, hasLimits, limErr := singletonSection(cmd.Known, iwire.SectionCursorLimits); limErr != nil || hasLimits {
		return "", nil, idsBuf, false
	}
	policy, err := consistencyPolicyFromSections(cmd.Known)
	if err != nil || policy != iwire.ConsistencyLocalStale {
		return "", nil, idsBuf, false
	}
	colName, col, err := s.openCollectionRef(state, cmd.Known)
	if err != nil || col == nil || col.RLSEnabled() {
		return "", nil, idsBuf, false
	}
	rawIDs, err := metadataSection(cmd.Known, iwire.SectionDocumentIDs)
	if err != nil {
		return "", nil, idsBuf, false
	}
	// Check declared byte-vector item count against the remaining wave budget
	// BEFORE decoding so oversized requests never allocate or retain a large
	// peekIDs slice.
	count64, n := binary.Uvarint(rawIDs)
	if n <= 0 || count64 == 0 || count64 > uint64(maxIDs) {
		return "", nil, idsBuf, false
	}
	ids, err := decodeByteVectorBorrowedInto(idsBuf, rawIDs, s.limits)
	if err != nil || len(ids) == 0 || len(ids) > maxIDs {
		return "", nil, ids, false
	}
	for _, id := range ids {
		if len(id) == 0 {
			return "", nil, ids, false
		}
	}
	return colName, col, ids, true
}

// tryHandlePipelinedGetMany coalesces consecutive already-buffered v1
// CommandGetMany frames on a single connection into one Collection.GetManyView
// call and one coalesced writeAll syscall.
//
// Invariants:
//   - Only called when state.reader.Buffered() > 0 (0 overhead on non-pipelined
//     request/response traffic).
//   - Strictly non-blocking Peek-before-Discard: any incomplete, incompatible,
//     mutating, compressed, v2, or malformed subsequent frame is left untouched
//     in state.reader so the main loop handles it in exact FIFO order.
//   - If fewer than 2 compatible frames are ready, returns (false, nil) with
//     zero side effects so s.handleFrame handles frame 0 identically.
func (s *Server) tryHandlePipelinedGetMany(
	ctx context.Context,
	w io.Writer,
	state *connState,
	header iwire.Header,
	body []byte,
) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil {
		return false, nil
	}
	if s.maxInFlight < 2 {
		return false, nil
	}
	v1 := iwire.Version{Major: iwire.ProtocolMajorV1, Minor: iwire.ProtocolMinorV1}
	if err := iwire.ValidateHeaderVersion(header, v1); err != nil {
		return false, nil
	}

	colName0, col0, ids0, ok := s.decodeEligiblePipelinedGetMany(state, body, state.idsScratch, readPipelineMaxIDs)
	state.idsScratch = ids0
	if !ok {
		return false, nil
	}

	ps := state.ensureReadPipelineScratch()
	ps.idsArena = ps.idsArena[:0]

	ps.frames[0] = readPipelineFrame{
		header:  header,
		bodyLen: uint64(len(body)),
		idStart: 0,
		idCount: len(ids0),
	}
	for j, id := range ids0 {
		ps.flatIDs[j] = id
		ps.flatFrame[j] = 0
	}
	waveLen := 1
	totalIDs := len(ids0)
	reserved := 0

	defer func() {
		if reserved > 0 {
			s.inFlight.Add(-int64(reserved))
		}
		clear(ps.flatIDs[:totalIDs])
		clear(ps.peekIDs)
		if cap(ps.peekIDs) > readPipelineMaxIDs {
			ps.peekIDs = nil
		} else {
			ps.peekIDs = ps.peekIDs[:0]
		}
		if cap(ps.idsArena) > maxRetainedPipelineScratchBytes {
			ps.idsArena = nil
		} else {
			ps.idsArena = ps.idsArena[:0]
		}
		if cap(ps.payload) > maxRetainedPipelineScratchBytes {
			ps.payload = nil
		} else {
			ps.payload = ps.payload[:0]
		}
	}()

	const hdrLen = int(iwire.FrameHeaderLenV1)
	for waveLen < readPipelineMaxFrames && totalIDs < readPipelineMaxIDs {
		buffered := state.reader.Buffered()
		if buffered < hdrLen {
			break
		}
		hdrBytes, err := state.reader.Peek(hdrLen)
		if err != nil {
			break
		}
		nextHdr, err := iwire.DecodeHeader(hdrBytes, s.limits)
		if err != nil ||
			nextHdr.Type != iwire.FrameRequest ||
			nextHdr.Flags&iwire.FrameFlagCompressed != 0 {
			break
		}
		if err := iwire.ValidateHeaderVersion(nextHdr, v1); err != nil {
			break
		}
		if nextHdr.BodyLen > s.limits.MaxFrameSize || nextHdr.BodyLen > uint64(maxInt-hdrLen) {
			break
		}
		frameLen := hdrLen + int(nextHdr.BodyLen)
		if frameLen > buffered {
			break
		}
		rawFrame, err := state.reader.Peek(frameLen)
		if err != nil {
			break
		}
		nextBody := rawFrame[hdrLen:]
		_, nextCol, nextIDs, eligible := s.decodeEligiblePipelinedGetMany(state, nextBody, ps.peekIDs, readPipelineMaxIDs-totalIDs)
		ps.peekIDs = nextIDs
		if !eligible || nextCol != col0 {
			break
		}

		// Reserve in-flight admission BEFORE discarding from state.reader so
		// capacity overflows leave the frame untouched for handleFrame.
		if reserved == 0 {
			if s.inFlight.Add(2) > int64(s.maxInFlight) {
				s.inFlight.Add(-2)
				break
			}
			reserved = 2
		} else {
			if s.inFlight.Add(1) > int64(s.maxInFlight) {
				s.inFlight.Add(-1)
				break
			}
			reserved++
		}

		// Copy ID bytes into idsArena BEFORE Discard invalidates the Peek slice.
		idStart := totalIDs
		for _, id := range nextIDs {
			off := len(ps.idsArena)
			ps.idsArena = append(ps.idsArena, id...)
			ps.idOffsets[totalIDs] = off
			ps.idLens[totalIDs] = len(id)
			ps.flatFrame[totalIDs] = uint8(waveLen)
			totalIDs++
		}
		ps.frames[waveLen] = readPipelineFrame{
			header:  nextHdr,
			bodyLen: nextHdr.BodyLen,
			idStart: idStart,
			idCount: len(nextIDs),
		}
		waveLen++
		if _, err := state.reader.Discard(frameLen); err != nil {
			return true, err
		}
	}

	if waveLen < 2 {
		return false, nil
	}

	// Materialize slice headers for frames 1..waveLen-1 after idsArena finished
	// growing so no earlier append reallocation can invalidate slice pointers.
	for idx := len(ids0); idx < totalIDs; idx++ {
		off := ps.idOffsets[idx]
		ps.flatIDs[idx] = ps.idsArena[off : off+ps.idLens[idx]]
	}

	start := time.Now()
	s.reapExpiredCursors()
	for f := 0; f < waveLen; f++ {
		s.counters.incFramesIn()
		s.counters.addBytesIn(uint64(iwire.FrameHeaderLenV1) + ps.frames[f].bodyLen)
		s.counters.incRequestsStarted()
		s.counters.incCommandRequest(iwire.CommandGetMany, "get_many")
	}

	ps.payload = ps.payload[:0]
	ps.maxVec = s.limits.MaxByteVectorBytes
	clear(ps.flatFound[:totalIDs])
	clear(ps.flatLengths[:totalIDs])

	waveErr := col0.GetManyView(ctx, ps.flatIDs[:totalIDs], ps.visitFn)
	if errors.Is(waveErr, errReadPipelineWaveBudget) {
		ps.payload = ps.payload[:0]
		readMeta := ReadMetadata{Valid: true, ActualConsistency: iwire.ConsistencyLocalStale}
		err := s.executePipelinedWaveFallbackFIFO(ctx, w, state, colName0, col0, ps, waveLen, readMeta, &reserved)
		s.counters.addDispatchNanos(uint64(time.Since(start).Nanoseconds()))
		return true, err
	}
	if waveErr != nil {
		if errors.Is(waveErr, collections.ErrCollectionNotFound) {
			state.evictCachedCollectionIfSame(colName0, col0)
		}
		waveErr = metadataWrap(waveErr)
	}
	s.counters.addDispatchNanos(uint64(time.Since(start).Nanoseconds()))

	readMeta := ReadMetadata{Valid: true, ActualConsistency: iwire.ConsistencyLocalStale}
	writeBuf := state.writeBody[:0]
	var zeroHeader [iwire.FrameHeaderLenV1]byte
	framesOut := 0
	var bytesOut uint64

	for f := 0; f < waveLen; f++ {
		wf := &ps.frames[f]
		frameErr := waveErr
		if frameErr == nil {
			frameErr = wf.limitErr
		}
		if frameErr == nil {
			if state.compression == CompressionNone {
				frameStart := len(writeBuf)
				writeBuf = append(writeBuf, zeroHeader[:]...)
				var encErr error
				writeBuf, encErr = s.appendPipelinedGetManyResponseBody(writeBuf, ps, wf, readMeta)
				if encErr != nil {
					writeBuf = writeBuf[:frameStart]
					frameErr = encErr
				} else {
					bodyLen := len(writeBuf) - frameStart - hdrLen
					if err := s.validateFrameSize(writeBuf[frameStart+hdrLen:]); err != nil {
						writeBuf = writeBuf[:frameStart]
						frameErr = err
					} else {
						respHdr := iwire.Header{
							Version:   v1,
							Type:      iwire.FrameResponse,
							StreamID:  wf.header.StreamID,
							RequestID: wf.header.RequestID,
							BodyLen:   uint64(bodyLen),
						}
						if _, err := iwire.AppendHeader(writeBuf[frameStart:frameStart], respHdr); err != nil {
							state.writeBody = retainSmallPayloadScratch(writeBuf)
							return true, err
						}
						s.counters.incRequestsCompleted()
						framesOut++
						bytesOut += uint64(iwire.FrameHeaderLenV1) + uint64(bodyLen)
					}
				}
			} else {
				frameBody, encErr := s.appendPipelinedGetManyResponseBody(state.responseBody[:0], ps, wf, readMeta)
				if encErr != nil {
					state.responseBody = retainSmallPayloadScratch(frameBody)
					frameErr = encErr
				} else {
					wireBody := frameBody
					var flags uint32
					compressed, ok, compErr := compressFrameBody(state.compression, frameBody, state.compressScratch)
					if compErr != nil {
						state.responseBody = retainSmallPayloadScratch(frameBody)
						state.writeBody = retainSmallPayloadScratch(writeBuf)
						return true, compErr
					}
					if ok {
						wireBody = compressed
						state.compressScratch = compressed[:0]
						flags |= iwire.FrameFlagCompressed
					}
					if err := s.validateFrameSize(wireBody); err != nil {
						state.responseBody = retainSmallPayloadScratch(frameBody)
						frameErr = err
					} else {
						respHdr := iwire.Header{
							Version:   v1,
							Type:      iwire.FrameResponse,
							Flags:     flags,
							StreamID:  wf.header.StreamID,
							RequestID: wf.header.RequestID,
							BodyLen:   uint64(len(wireBody)),
						}
						var hdrErr error
						writeBuf, hdrErr = iwire.AppendHeader(writeBuf, respHdr)
						if hdrErr != nil {
							state.responseBody = retainSmallPayloadScratch(frameBody)
							state.writeBody = retainSmallPayloadScratch(writeBuf)
							return true, hdrErr
						}
						writeBuf = append(writeBuf, wireBody...)
						state.responseBody = retainSmallPayloadScratch(frameBody)
						s.counters.incRequestsCompleted()
						framesOut++
						bytesOut += uint64(iwire.FrameHeaderLenV1) + uint64(len(wireBody))
					}
				}
			}
		}
		if frameErr != nil {
			s.counters.incRequestsFailed()
			s.counters.incCommandError(iwire.CommandGetMany, "get_many")
			var errLen int
			var encErr error
			writeBuf, errLen, encErr = s.appendPipelinedErrorFrame(writeBuf, v1, wf.header, frameErr)
			if encErr != nil {
				state.writeBody = retainSmallPayloadScratch(writeBuf)
				return true, encErr
			}
			framesOut++
			bytesOut += uint64(iwire.FrameHeaderLenV1) + uint64(errLen)
		}
	}

	if s.connectionIdleTimeout > 0 {
		if conn, ok := w.(net.Conn); ok {
			if err := conn.SetWriteDeadline(time.Now().Add(s.connectionIdleTimeout)); err != nil {
				state.writeBody = retainSmallPayloadScratch(writeBuf)
				return true, err
			}
		}
	}

	writeErr := writeAll(w, writeBuf)
	if cap(writeBuf) > maxRetainedPipelineScratchBytes+hdrLen {
		state.writeBody = nil
	} else {
		state.writeBody = writeBuf[:0]
	}
	if writeErr != nil {
		return true, writeErr
	}
	for i := 0; i < framesOut; i++ {
		s.counters.incFramesOut()
	}
	s.counters.addBytesOut(bytesOut)
	return true, nil
}

func (s *Server) appendPipelinedGetManyResponseBody(
	dst []byte,
	ps *readPipelineScratch,
	wf *readPipelineFrame,
	readMeta ReadMetadata,
) ([]byte, error) {
	idCount := wf.idCount
	presenceLen := (idCount + 7) / 8
	presence := ps.presenceBuf[:presenceLen]
	clear(presence)
	lengths := ps.lengthsBuf[:idCount]

	payloadBytes := 0
	for j := 0; j < idCount; j++ {
		flatIdx := wf.idStart + j
		if ps.flatFound[flatIdx] {
			presence[j/8] |= 1 << uint(j%8)
			ln := ps.flatLengths[flatIdx]
			lengths[j] = ln
			payloadBytes += ln
		} else {
			lengths[j] = 0
		}
	}

	docSectionLen, err := iwire.ByteVectorPayloadEncodedLen(lengths, payloadBytes)
	if err != nil {
		return dst, err
	}
	if err := s.checkResponseSectionLen("presence_bitmap", presenceLen); err != nil {
		return dst, err
	}
	if err := s.checkResponseSectionLen("documents", docSectionLen); err != nil {
		return dst, err
	}
	if err := s.checkResponseByteVectorLen("documents", payloadBytes); err != nil {
		return dst, err
	}
	sectionCount := 2
	var metaSection iwire.Section
	if readMeta.Valid {
		sectionCount++
		metaSection = readMetaSection(readMeta)
		if err := s.checkResponseSectionCount(sectionCount); err != nil {
			return dst, err
		}
		if err := s.checkResponseSectionLen("response_meta", len(metaSection.Bytes)); err != nil {
			return dst, err
		}
	} else if err := s.checkResponseSectionCount(sectionCount); err != nil {
		return dst, err
	}

	presenceBodyLen, err := responseSectionBodyLen(iwire.SectionPresenceBitmap, presenceLen)
	if err != nil {
		return dst, err
	}
	docBodyLen, err := responseSectionBodyLen(iwire.SectionDocuments, docSectionLen)
	if err != nil {
		return dst, err
	}
	bodyLen := presenceBodyLen + docBodyLen
	if bodyLen < presenceBodyLen {
		return dst, protocolError(iwire.ErrResourceExhausted, "response body length overflow")
	}
	if readMeta.Valid {
		metaBodyLen, err := responseSectionBodyLen(metaSection.ID, len(metaSection.Bytes))
		if err != nil {
			return dst, err
		}
		nextBodyLen := bodyLen + metaBodyLen
		if nextBodyLen < bodyLen {
			return dst, protocolError(iwire.ErrResourceExhausted, "response body length overflow")
		}
		bodyLen = nextBodyLen
	}
	if err := s.checkResponseBodyLen(bodyLen); err != nil {
		return dst, err
	}

	dst, err = iwire.AppendSectionHeader(dst, iwire.SectionPresenceBitmap, 0, presenceLen)
	if err != nil {
		return dst, err
	}
	dst = append(dst, presence...)
	dst, err = iwire.AppendSectionHeader(dst, iwire.SectionDocuments, 0, docSectionLen)
	if err != nil {
		return dst, err
	}
	dst = appendByteVectorIndexedPayload(dst, docSectionLen, lengths, ps.flatOffsets[wf.idStart:wf.idStart+idCount], ps.payload)
	if readMeta.Valid {
		dst, err = iwire.AppendSection(dst, metaSection)
		if err != nil {
			return dst, err
		}
	}
	return dst, nil
}

func (s *Server) appendPipelinedErrorFrame(dst []byte, v1 iwire.Version, request iwire.Header, err error) ([]byte, int, error) {
	code := errorCodeFor(err)
	if code == 0 {
		code = iwire.ErrInternal
	}
	message := wireErrorMessage(code, err)
	body, sectionErr := iwire.AppendSection(nil, iwire.Section{
		ID:    iwire.SectionError,
		Bytes: appendErrorPayload(nil, code, retryableError(err, code), message),
	})
	if sectionErr != nil {
		return dst, 0, sectionErr
	}
	if sizeErr := s.validateFrameSize(body); sizeErr != nil {
		return dst, 0, sizeErr
	}
	s.counters.incErrorsTotal()
	s.counters.incErrorCode(code)
	hdr := iwire.Header{
		Version:   v1,
		Type:      iwire.FrameError,
		StreamID:  request.StreamID,
		RequestID: request.RequestID,
		BodyLen:   uint64(len(body)),
	}
	var hdrErr error
	dst, hdrErr = iwire.AppendHeader(dst, hdr)
	if hdrErr != nil {
		return dst, 0, hdrErr
	}
	dst = append(dst, body...)
	return dst, len(body), nil
}

// executePipelinedWaveFallbackFIFO executes an already-drained pipelined wave
// one frame at a time in exact FIFO order when total staged bytes would exceed
// readPipelineMaxWavePayloadBytes. This preserves single-frame peak memory
// bounds without rejecting valid large reads.
func (s *Server) executePipelinedWaveFallbackFIFO(
	ctx context.Context,
	w io.Writer,
	state *connState,
	colName string,
	col *collections.Collection,
	ps *readPipelineScratch,
	waveLen int,
	readMeta ReadMetadata,
	reserved *int,
) error {
	for f := 0; f < waveLen; f++ {
		wf := &ps.frames[f]
		frameIDs := ps.flatIDs[wf.idStart : wf.idStart+wf.idCount]
		respBody, frameErr := s.executePipelinedSingleGetMany(ctx, state, colName, col, frameIDs, readMeta)
		if frameErr != nil {
			s.counters.incRequestsFailed()
			s.counters.incCommandError(iwire.CommandGetMany, "get_many")
			if writeErr := s.writeError(w, wf.header, frameErr); writeErr != nil {
				return writeErr
			}
			if reserved != nil && *reserved > 0 {
				s.inFlight.Add(-1)
				*reserved--
			}
			continue
		}
		s.counters.incRequestsCompleted()
		if writeErr := s.writeSimpleFrameBuffered(w, state, iwire.Header{
			Type:      iwire.FrameResponse,
			StreamID:  wf.header.StreamID,
			RequestID: wf.header.RequestID,
		}, respBody); writeErr != nil {
			return writeErr
		}
		if reserved != nil && *reserved > 0 {
			s.inFlight.Add(-1)
			*reserved--
		}
	}
	return nil
}

func (s *Server) executePipelinedSingleGetMany(
	ctx context.Context,
	state *connState,
	colName string,
	col *collections.Collection,
	ids [][]byte,
	readMeta ReadMetadata,
) ([]byte, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, metadataWrap(err)
		}
	}
	lengths := getManyLengthsScratch(state, len(ids))
	presence := getManyPresenceScratch(state, len(ids))
	payload := getManyPayloadScratch(state, len(ids), s.limits)

	bs := getNativewireGetManyBatchScratch(len(ids), false)
	defer putNativewireGetManyBatchScratch(bs)
	bs.payload = payload
	bs.lengths = lengths
	bs.presence = presence
	bs.maxVec = s.limits.MaxByteVectorBytes
	bs.checkLimit = s.limits.MaxByteVectorBytes > 0

	err := col.GetManyView(ctx, ids, bs.visitFn)
	payload = bs.payload
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			state.evictCachedCollectionIfSame(colName, col)
		}
		retainGetManyScratch(state, lengths, presence, payload)
		if errors.Is(err, errNativewireBatchLimit) && bs.limitErr != nil {
			return nil, bs.limitErr
		}
		return nil, metadataWrap(err)
	}
	return s.appendGetManyBodyOrdered(state, state.responseScratch(), lengths, presence, payload, bs.offsets, bs.inOrder, readMeta)
}
