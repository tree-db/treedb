package nativewire

import (
	"context"
	"encoding/binary"
	"errors"
	"sync"
	"time"

	"treedb.dev/collections"
	iwire "treedb.dev/internal/nativewire"
	"treedb.dev/internal/raftplacement"
)

func (s *Server) handleRead(ctx context.Context, header iwire.Header, state *connState, cmd iwire.ValidatedCommand) ([]iwire.Section, []byte, bool, error) {
	if cmd.Header.ID == iwire.CommandGetMany && cmd.Header.Version == 2 {
		if err := rejectUnsupportedReadConsistencyPolicy(cmd); err != nil {
			return nil, nil, false, err
		}
		body, err := s.handleTypedGetManyBody(ctx, state, cmd.Known, state.responseScratch())
		return nil, body, true, err
	}
	var readMeta ReadMetadata
	var err error
	if cmd.Header.ID != iwire.CommandCursorNext {
		if err := s.preflightClusterReadRoute(ctx, state, cmd); err != nil {
			return nil, nil, false, err
		}
		readMeta, err = s.readMetadataForCommand(ctx, header, cmd)
		if err != nil {
			return nil, nil, false, err
		}
	}
	var responseSections []iwire.Section
	var responseBody []byte
	responseBodySet := false
	switch cmd.Header.ID {
	case iwire.CommandGetMany:
		responseBody, err = s.handleGetManyBodyContext(ctx, state, cmd.Known, state.responseScratch(), readMeta)
		responseBodySet = true
	case iwire.CommandIndexLookup:
		if cmd.Header.Flags&iwire.CommandFlagIncludeDocuments != 0 {
			responseBody, err = s.handleIndexLookupDocumentsBody(ctx, state, cmd.Known, state.responseScratch(), readMeta)
			responseBodySet = true
		} else {
			responseSections, err = s.handleIndexLookup(state, cmd.Known)
		}
	case iwire.CommandIndexRange:
		if cmd.Header.Flags&iwire.CommandFlagIncludeDocuments != 0 {
			responseBody, err = s.handleIndexRangeDocumentsBody(ctx, state, cmd.Known, state.responseScratch(), readMeta)
			responseBodySet = true
		} else {
			responseSections, err = s.handleIndexRange(state, cmd.Known)
		}
	case iwire.CommandOpenScan:
		responseSections, err = s.handleOpenScan(ctx, state, cmd.Known, readMeta)
	case iwire.CommandCursorNext:
		responseSections, readMeta, err = s.handleCursorNext(state, header.StreamID, cmd.Known)
	case iwire.CommandCursorClose:
		responseSections, err = s.handleCursorClose(state, header.StreamID, cmd.Known)
	default:
		name := "<unknown>"
		if cmd.Schema != nil {
			name = cmd.Schema.Name
		}
		err = protocolError(iwire.ErrUnsupportedFeature, "command %s is not implemented as a native read", name)
	}
	if err != nil {
		return nil, nil, false, err
	}
	if responseBodySet {
		return nil, responseBody, true, nil
	}
	responseSections, err = s.appendReadMetaSection(responseSections, readMeta)
	if err != nil {
		return nil, nil, false, err
	}
	return responseSections, nil, false, nil
}

func (s *Server) handleTypedGetManyBody(ctx context.Context, state *connState, sections []iwire.Section, dst []byte) ([]byte, error) {
	if s.documentService == nil {
		return nil, protocolError(iwire.ErrUnsupportedFeature, "typed document service is not configured")
	}
	deadline, err := deadlineUnixNanosFromSections(sections)
	if err != nil || deadline <= 0 {
		return nil, denseDecodeError(err, "positive typed fetch deadline required")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithDeadline(ctx, time.Unix(0, deadline))
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	name, err := collectionNameFromSections(sections)
	if err != nil {
		return nil, err
	}
	raw, err := metadataSection(sections, iwire.SectionExpectedGeneration)
	if err != nil {
		return nil, err
	}
	off := 0
	generation, err := readUvarintField(raw, &off, "generation")
	if err != nil || generation == 0 || off != len(raw) {
		return nil, denseDecodeError(err, "invalid expected generation")
	}
	rawIDs, err := metadataSection(sections, iwire.SectionDocumentIDs)
	if err != nil {
		return nil, err
	}
	ids, err := decodeByteVectorBorrowedInto(state.idsScratch, rawIDs, s.limits)
	if err != nil {
		return nil, err
	}
	state.idsScratch = ids
	fetched, err := s.documentService.FetchTypedDocuments(ctx, name, generation, ids)
	if err != nil {
		return nil, err
	}
	lengths := getManyLengthsScratch(state, len(ids))
	presence := getManyPresenceScratch(state, len(ids))
	payload := getManyPayloadScratch(state, len(ids), s.limits)
	for i, result := range fetched.Results {
		if !result.Found {
			continue
		}
		if uint64(len(result.Document)) > s.limits.MaxByteVectorBytes-uint64(len(payload)) {
			return nil, protocolError(iwire.ErrResourceExhausted, "typed document payload exceeds limit")
		}
		presence[i/8] |= 1 << uint(i%8)
		lengths[i] = len(result.Document)
		payload = append(payload, result.Document...)
	}
	return s.appendGetManyBody(state, dst, lengths, presence, payload, ReadMetadata{})
}

func (s *Server) appendReadMetaSection(sections []iwire.Section, meta ReadMetadata) ([]iwire.Section, error) {
	if !meta.Valid {
		return sections, nil
	}
	sections = append(sections, readMetaSection(meta))
	if err := s.checkResponseSectionsBounds(sections); err != nil {
		return nil, err
	}
	return sections, nil
}

func (s *Server) checkResponseSectionCount(sections int) error {
	if s == nil || s.limits.MaxSections == 0 || sections <= s.limits.MaxSections {
		return nil
	}
	return protocolError(iwire.ErrResourceExhausted, "response sections %d exceeds limit %d", sections, s.limits.MaxSections)
}

func (s *Server) checkResponseSectionsBounds(sections []iwire.Section) error {
	if s == nil {
		return nil
	}
	if err := s.checkResponseSectionCount(len(sections)); err != nil {
		return err
	}
	var bodyLen uint64
	for _, section := range sections {
		if err := s.checkResponseSectionLen(responseSectionName(section.ID), len(section.Bytes)); err != nil {
			return err
		}
		sectionLen, err := responseSectionBodyLen(section.ID, len(section.Bytes))
		if err != nil {
			return err
		}
		bodyLen, err = addResponseLen(bodyLen, sectionLen)
		if err != nil {
			return err
		}
	}
	return s.checkResponseBodyLen(bodyLen)
}

func responseSectionName(id iwire.SectionID) string {
	switch id {
	case iwire.SectionDocumentIDs:
		return "document_ids"
	case iwire.SectionDocuments:
		return "documents"
	case iwire.SectionPresenceBitmap:
		return "presence_bitmap"
	case iwire.SectionCursorMeta:
		return "cursor_meta"
	case iwire.SectionTruncated:
		return "truncated"
	case iwire.SectionResponseMeta:
		return "response_meta"
	default:
		return "response"
	}
}

func coordinatedReadCommand(commandID iwire.CommandID) bool {
	switch commandID {
	case iwire.CommandGetMany,
		iwire.CommandIndexLookup,
		iwire.CommandIndexRange,
		iwire.CommandOpenScan,
		iwire.CommandCursorNext,
		iwire.CommandCursorClose:
		return true
	default:
		return false
	}
}

func (s *Server) preflightClusterReadRoute(ctx context.Context, state *connState, cmd iwire.ValidatedCommand) error {
	if s == nil || s.clusterSubmitter == nil {
		return nil
	}
	if _, ok := s.clusterSubmitter.(ClusterRouteProvider); !ok {
		return nil
	}
	switch cmd.Header.ID {
	case iwire.CommandGetMany, iwire.CommandIndexLookup, iwire.CommandIndexRange, iwire.CommandOpenScan:
	default:
		return nil
	}
	s.counters.inc("cluster_read_route.requests_total")
	request, err := clusterReadRouteRequest(state, cmd, s.limits)
	if err != nil {
		s.counters.inc("cluster_read_route.errors_total")
		return err
	}
	target, routed, err := PreflightClusterRoute(ctx, s.clusterSubmitter, request)
	if err != nil {
		s.counters.inc("cluster_read_route.errors_total")
		if request.Shape == ClusterRouteShapeQuery {
			s.counters.inc("cluster_read_route.unsupported_total")
		}
		return err
	}
	if !routed {
		return nil
	}
	if target.PlacementMode != string(raftplacement.PlacementModeTokenV1) &&
		target.PlacementMode != string(raftplacement.PlacementModeRingV1) {
		s.counters.inc("cluster_read_route.errors_total")
		s.counters.inc("cluster_read_route.unsupported_total")
		return protocolError(iwire.ErrReadOnly, "cluster routed _id read requires token/ring placement; got %q", target.PlacementMode)
	}
	s.counters.inc("cluster_read_route.errors_total")
	s.counters.inc("cluster_read_route.unsupported_total")
	s.counters.inc("cluster_read_route.owner_store_unbound_total")
	return clusterRouteTargetProtocolError(
		iwire.ErrReadOnly,
		request,
		target,
		"owner_store_unbound",
		"cluster token/ring public read is disabled until the serving collection-store identity is bound to the owner Raft proof",
	)
}

func clusterReadRouteRequest(state *connState, cmd iwire.ValidatedCommand, limits iwire.Limits) (ClusterRouteRequest, error) {
	collection, err := clusterReadRouteCollection(state, cmd.Known)
	if err != nil {
		return ClusterRouteRequest{}, err
	}
	name := ""
	if cmd.Schema != nil {
		name = cmd.Schema.Name
	}
	request := ClusterRouteRequest{
		Database:    "default",
		Catalog:     "default",
		Collection:  collection,
		CommandID:   cmd.Header.ID,
		CommandName: name,
		Shape:       ClusterRouteShapeQuery,
	}
	if cmd.Header.ID != iwire.CommandGetMany {
		return request, nil
	}
	rawIDs, err := metadataSection(cmd.Known, iwire.SectionDocumentIDs)
	if err != nil {
		return ClusterRouteRequest{}, err
	}
	ids, err := decodeByteVectorBorrowed(rawIDs, limits)
	if err != nil {
		return ClusterRouteRequest{}, err
	}
	if len(ids) != 1 {
		return request, nil
	}
	request.Shape = ClusterRouteShapeToken
	request.TokenKnown = true
	request.Token = raftplacement.DocumentIDTokenV1(ids[0])
	return request, nil
}

func clusterReadRouteCollection(state *connState, sections []iwire.Section) (string, error) {
	raw, err := metadataSection(sections, iwire.SectionCollectionRef)
	if err != nil {
		return "", err
	}
	collection, _, err := decodeCollectionRef(state, raw)
	if err != nil {
		return "", err
	}
	return collection, nil
}

func rejectUnsupportedReadConsistencyPolicy(cmd iwire.ValidatedCommand) error {
	raw, ok, err := singletonSection(cmd.Known, iwire.SectionConsistencyPolicy)
	if err != nil || !ok {
		return err
	}
	if _, err := consistencyPolicyFromPayload(raw); err != nil {
		return err
	}
	name := "<unknown>"
	if cmd.Schema != nil {
		name = cmd.Schema.Name
	}
	return protocolError(iwire.ErrUnsupportedFeature, "consistency_policy is not supported for command %s", name)
}

func (s *Server) handleGetMany(state *connState, sections []iwire.Section) ([]iwire.Section, error) {
	_, docs, present, err := s.getManyDocuments(state, sections)
	if err != nil {
		return nil, err
	}
	return []iwire.Section{
		{ID: iwire.SectionPresenceBitmap, Bytes: encodePresenceBitmap(present)},
		{ID: iwire.SectionDocuments, Bytes: iwire.AppendByteVector(nil, docs...)},
	}, nil
}

var errNativewireBatchLimit = errors.New("nativewire: batch byte limit reached")

const indexDocumentsMaxBytesWindow = 64

type nativewireGetManyBatchScratch struct {
	offsets    []int
	present    []bool
	lens       []int
	stage      []byte
	payload    []byte
	lengths    []int
	presence   []byte
	maxVec     uint64
	checkLimit bool
	inOrder    bool
	lastIdx    int
	limitErr   error
	indexMode  bool
	visitFn    func(index int, id, doc []byte, found bool) error
}

var nativewireGetManyBatchScratchPool = sync.Pool{
	New: func() any {
		bs := &nativewireGetManyBatchScratch{}
		bs.visitFn = bs.visit
		return bs
	},
}

func getNativewireGetManyBatchScratch(n int, indexMode bool) *nativewireGetManyBatchScratch {
	bs := nativewireGetManyBatchScratchPool.Get().(*nativewireGetManyBatchScratch)
	if cap(bs.offsets) < n {
		bs.offsets = make([]int, n)
	} else {
		bs.offsets = bs.offsets[:n]
		clear(bs.offsets)
	}
	if indexMode {
		if cap(bs.present) < n {
			bs.present = make([]bool, n)
		} else {
			bs.present = bs.present[:n]
			clear(bs.present)
		}
		if cap(bs.lens) < n {
			bs.lens = make([]int, n)
		} else {
			bs.lens = bs.lens[:n]
			clear(bs.lens)
		}
	} else {
		bs.present = bs.present[:0]
		bs.lens = bs.lens[:0]
	}
	bs.stage = bs.stage[:0]
	bs.payload = nil
	bs.lengths = nil
	bs.presence = nil
	bs.maxVec = 0
	bs.checkLimit = false
	bs.inOrder = true
	bs.lastIdx = -1
	bs.limitErr = nil
	bs.indexMode = indexMode
	return bs
}

func putNativewireGetManyBatchScratch(bs *nativewireGetManyBatchScratch) {
	if bs == nil {
		return
	}
	bs.payload = nil
	bs.lengths = nil
	bs.presence = nil
	bs.limitErr = nil
	if cap(bs.offsets) > maxRetainedGetManyScratchItems {
		bs.offsets = nil
	} else {
		bs.offsets = bs.offsets[:0]
	}
	if cap(bs.present) > maxRetainedGetManyScratchItems {
		bs.present = nil
	} else {
		bs.present = bs.present[:0]
	}
	if cap(bs.lens) > maxRetainedGetManyScratchItems {
		bs.lens = nil
	} else {
		bs.lens = bs.lens[:0]
	}
	if cap(bs.stage) > maxRetainedGetManyPayloadBytes {
		bs.stage = nil
	} else {
		bs.stage = bs.stage[:0]
	}
	nativewireGetManyBatchScratchPool.Put(bs)
}

func (bs *nativewireGetManyBatchScratch) visit(index int, _, doc []byte, found bool) error {
	if !found {
		return nil
	}
	n := len(doc)
	if bs.indexMode {
		bs.present[index] = true
		bs.lens[index] = n
	} else {
		bs.presence[index/8] |= 1 << uint(index%8)
		bs.lengths[index] = n
	}
	if n == 0 {
		return nil
	}
	p := bs.payload
	if n > maxInt-len(p) {
		bs.limitErr = protocolError(iwire.ErrResourceExhausted, "documents byte-vector length exceeds int capacity")
		return errNativewireBatchLimit
	}
	if bs.checkLimit && uint64(n) > bs.maxVec-uint64(len(p)) {
		if bs.indexMode {
			bs.limitErr = protocolError(iwire.ErrResourceExhausted, "documents byte-vector length exceeds limit %d", bs.maxVec)
		} else {
			bs.limitErr = protocolError(iwire.ErrResourceExhausted, "documents byte-vector length %d exceeds limit %d", uint64(len(p))+uint64(n), bs.maxVec)
		}
		return errNativewireBatchLimit
	}
	if index < bs.lastIdx {
		bs.inOrder = false
	} else {
		bs.lastIdx = index
	}
	bs.offsets[index] = len(p)
	bs.payload = append(p, doc...)
	return nil
}

func appendByteVectorIndexedPayload(dst []byte, encodedLen int, lengths []int, offsets []int, payload []byte) []byte {
	if cap(dst)-len(dst) < encodedLen {
		grown := make([]byte, len(dst), len(dst)+encodedLen)
		copy(grown, dst)
		dst = grown
	}
	dst = binary.AppendUvarint(dst, uint64(len(lengths)))
	for _, length := range lengths {
		dst = binary.AppendUvarint(dst, uint64(length))
	}
	for i, length := range lengths {
		if length > 0 {
			off := offsets[i]
			dst = append(dst, payload[off:off+length]...)
		}
	}
	return dst
}

func (s *Server) handleGetManyBody(state *connState, sections []iwire.Section, dst []byte, readMeta ReadMetadata) ([]byte, error) {
	return s.handleGetManyBodyContext(context.Background(), state, sections, dst, readMeta)
}

func (s *Server) handleGetManyBodyContext(ctx context.Context, state *connState, sections []iwire.Section, dst []byte, readMeta ReadMetadata) ([]byte, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, metadataWrap(err)
		}
	}
	_, collection, err := s.openCollectionRef(state, sections)
	if err != nil {
		return nil, err
	}
	rawIDs, err := metadataSection(sections, iwire.SectionDocumentIDs)
	if err != nil {
		return nil, err
	}
	var ids [][]byte
	if state != nil {
		ids, err = decodeByteVectorBorrowedInto(state.idsScratch, rawIDs, s.limits)
		state.idsScratch = ids
	} else {
		ids, err = decodeByteVectorBorrowed(rawIDs, s.limits)
	}
	if err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return s.appendGetManyBody(state, dst, nil, nil, nil, readMeta)
	}

	lengths := getManyLengthsScratch(state, len(ids))
	presence := getManyPresenceScratch(state, len(ids))
	payload := getManyPayloadScratch(state, len(ids), s.limits)

	if len(ids) == 1 {
		doc, found, err := collection.GetInto(ids[0], payload[:0])
		if err != nil {
			retainGetManyScratch(state, lengths, presence, payload)
			return nil, metadataWrap(err)
		}
		if found {
			presence[0] = 1
			lengths[0] = len(doc)
			if len(doc) > 0 {
				if cap(payload) >= len(doc) && &doc[0] == &payload[:len(doc)][0] {
					payload = payload[:len(doc)]
				} else {
					payload = append(payload, doc...)
				}
			}
		}
		return s.appendGetManyBody(state, dst, lengths, presence, payload, readMeta)
	}

	bs := getNativewireGetManyBatchScratch(len(ids), false)
	defer putNativewireGetManyBatchScratch(bs)
	bs.payload = payload
	bs.lengths = lengths
	bs.presence = presence
	bs.maxVec = s.limits.MaxByteVectorBytes
	bs.checkLimit = s.limits.MaxByteVectorBytes > 0

	err = collection.GetManyView(ctx, ids, bs.visitFn)
	payload = bs.payload
	if err != nil {
		retainGetManyScratch(state, lengths, presence, payload)
		if errors.Is(err, errNativewireBatchLimit) && bs.limitErr != nil {
			return nil, bs.limitErr
		}
		return nil, metadataWrap(err)
	}

	return s.appendGetManyBodyOrdered(state, dst, lengths, presence, payload, bs.offsets, bs.inOrder, readMeta)
}

func (s *Server) appendGetManyBody(state *connState, dst []byte, lengths []int, presence, payload []byte, readMeta ReadMetadata) ([]byte, error) {
	return s.appendGetManyBodyOrdered(state, dst, lengths, presence, payload, nil, true, readMeta)
}

func (s *Server) appendGetManyBodyOrdered(state *connState, dst []byte, lengths []int, presence, payload []byte, offsets []int, inOrder bool, readMeta ReadMetadata) ([]byte, error) {
	docSectionLen, err := iwire.ByteVectorPayloadEncodedLen(lengths, len(payload))
	if err != nil {
		retainGetManyScratch(state, lengths, presence, payload)
		return nil, err
	}
	if err := s.checkResponseSectionLen("presence_bitmap", len(presence)); err != nil {
		retainGetManyScratch(state, lengths, presence, payload)
		return nil, err
	}
	if err := s.checkResponseSectionLen("documents", docSectionLen); err != nil {
		retainGetManyScratch(state, lengths, presence, payload)
		return nil, err
	}
	if err := s.checkResponseByteVectorLen("documents", len(payload)); err != nil {
		retainGetManyScratch(state, lengths, presence, payload)
		return nil, err
	}
	sectionCount := 2
	var metaSection iwire.Section
	if readMeta.Valid {
		sectionCount++
		metaSection = readMetaSection(readMeta)
		if err := s.checkResponseSectionCount(sectionCount); err != nil {
			retainGetManyScratch(state, lengths, presence, payload)
			return nil, err
		}
		if err := s.checkResponseSectionLen("response_meta", len(metaSection.Bytes)); err != nil {
			retainGetManyScratch(state, lengths, presence, payload)
			return nil, err
		}
	} else if err := s.checkResponseSectionCount(sectionCount); err != nil {
		retainGetManyScratch(state, lengths, presence, payload)
		return nil, err
	}
	presenceBodyLen, err := responseSectionBodyLen(iwire.SectionPresenceBitmap, len(presence))
	if err != nil {
		retainGetManyScratch(state, lengths, presence, payload)
		return nil, err
	}
	docBodyLen, err := responseSectionBodyLen(iwire.SectionDocuments, docSectionLen)
	if err != nil {
		retainGetManyScratch(state, lengths, presence, payload)
		return nil, err
	}
	bodyLen := presenceBodyLen + docBodyLen
	if bodyLen < presenceBodyLen {
		retainGetManyScratch(state, lengths, presence, payload)
		return nil, protocolError(iwire.ErrResourceExhausted, "response body length overflow")
	}
	if readMeta.Valid {
		metaBodyLen, err := responseSectionBodyLen(metaSection.ID, len(metaSection.Bytes))
		if err != nil {
			retainGetManyScratch(state, lengths, presence, payload)
			return nil, err
		}
		nextBodyLen := bodyLen + metaBodyLen
		if nextBodyLen < bodyLen {
			retainGetManyScratch(state, lengths, presence, payload)
			return nil, protocolError(iwire.ErrResourceExhausted, "response body length overflow")
		}
		bodyLen = nextBodyLen
	}
	if err := s.checkResponseBodyLen(bodyLen); err != nil {
		retainGetManyScratch(state, lengths, presence, payload)
		return nil, err
	}
	body, err := iwire.AppendSectionHeader(dst, iwire.SectionPresenceBitmap, 0, len(presence))
	if err != nil {
		retainGetManyScratch(state, lengths, presence, payload)
		return nil, err
	}
	body = append(body, presence...)
	body, err = iwire.AppendSectionHeader(body, iwire.SectionDocuments, 0, docSectionLen)
	if err != nil {
		retainGetManyScratch(state, lengths, presence, payload)
		return nil, err
	}
	if inOrder {
		body, err = iwire.AppendByteVectorPayload(body, lengths, payload)
		if err != nil {
			retainGetManyScratch(state, lengths, presence, payload)
			return nil, err
		}
	} else {
		body = appendByteVectorIndexedPayload(body, docSectionLen, lengths, offsets, payload)
	}
	if readMeta.Valid {
		body, err = iwire.AppendSection(body, metaSection)
		if err != nil {
			retainGetManyScratch(state, lengths, presence, payload)
			return nil, err
		}
	}
	retainGetManyScratch(state, lengths, presence, payload)
	return body, nil
}

func (s *Server) checkResponseSectionLen(name string, sectionLen int) error {
	if sectionLen < 0 {
		return protocolError(iwire.ErrResourceExhausted, "%s section length is negative", name)
	}
	if uint64(sectionLen) > s.limits.MaxSectionLen {
		return protocolError(iwire.ErrResourceExhausted, "%s section length %d exceeds limit %d", name, sectionLen, s.limits.MaxSectionLen)
	}
	return nil
}

func (s *Server) checkResponseByteVectorLen(name string, payloadLen int) error {
	if payloadLen < 0 {
		return protocolError(iwire.ErrResourceExhausted, "%s byte-vector length is negative", name)
	}
	if uint64(payloadLen) > s.limits.MaxByteVectorBytes {
		return protocolError(iwire.ErrResourceExhausted, "%s byte-vector length %d exceeds limit %d", name, payloadLen, s.limits.MaxByteVectorBytes)
	}
	return nil
}

func responseSectionBodyLen(id iwire.SectionID, sectionLen int) (uint64, error) {
	if sectionLen < 0 {
		return 0, protocolError(iwire.ErrResourceExhausted, "response section length is negative")
	}
	headerLen := iwire.SectionHeaderEncodedLen(id, 0, sectionLen)
	if headerLen < 0 {
		return 0, protocolError(iwire.ErrResourceExhausted, "response section header length overflow")
	}
	return uint64(headerLen) + uint64(sectionLen), nil
}

func (s *Server) checkResponseBodyLen(bodyLen uint64) error {
	frameLen := uint64(iwire.FrameHeaderLenV1) + bodyLen
	if frameLen < bodyLen {
		return protocolError(iwire.ErrResourceExhausted, "response frame length overflow")
	}
	if frameLen > s.limits.MaxFrameSize {
		return protocolError(iwire.ErrResourceExhausted, "response frame length %d exceeds limit %d", frameLen, s.limits.MaxFrameSize)
	}
	return nil
}

func addPayloadLen(start, n int) (int, bool) {
	if n < 0 || start < 0 || start > maxInt-n {
		return 0, false
	}
	return start + n, true
}

func getManyPayloadCapacityHint(count int, limits iwire.Limits) int {
	if count <= 0 || count > maxInt/64 {
		return 0
	}
	hint := count * 64
	maxBytes := limits.MaxByteVectorBytes
	if maxBytes > 0 && uint64(hint) > maxBytes {
		return int(maxBytes)
	}
	return hint
}

const (
	maxRetainedGetManyScratchItems = 4096
	maxRetainedGetManyPayloadBytes = maxBufferedWriteFrameBody
)

func getManyLengthsScratch(state *connState, count int) []int {
	if count <= 0 {
		return nil
	}
	if state != nil && count <= cap(state.getManyLengths) {
		out := state.getManyLengths[:count]
		clear(out)
		return out
	}
	return make([]int, count)
}

func getManyPresenceScratch(state *connState, idCount int) []byte {
	count := (idCount + 7) / 8
	if count <= 0 {
		return nil
	}
	if state != nil && count <= cap(state.getManyPresence) {
		out := state.getManyPresence[:count]
		clear(out)
		return out
	}
	return make([]byte, count)
}

func getManyPayloadScratch(state *connState, idCount int, limits iwire.Limits) []byte {
	hint := getManyPayloadCapacityHint(idCount, limits)
	if hint <= 0 {
		return nil
	}
	if state != nil && hint <= cap(state.getManyPayload) {
		return state.getManyPayload[:0]
	}
	return make([]byte, 0, hint)
}

func retainGetManyScratch(state *connState, lengths []int, presence []byte, payload []byte) {
	if state == nil {
		return
	}
	if cap(lengths) <= maxRetainedGetManyScratchItems {
		state.getManyLengths = lengths[:0]
	} else {
		state.getManyLengths = nil
	}
	if cap(presence) <= (maxRetainedGetManyScratchItems+7)/8 {
		state.getManyPresence = presence[:0]
	} else {
		state.getManyPresence = nil
	}
	if cap(payload) <= maxRetainedGetManyPayloadBytes {
		state.getManyPayload = payload[:0]
	} else {
		state.getManyPayload = nil
	}
}

func (s *Server) getManyDocuments(state *connState, sections []iwire.Section) ([][]byte, [][]byte, []bool, error) {
	_, collection, err := s.openCollectionRef(state, sections)
	if err != nil {
		return nil, nil, nil, err
	}
	rawIDs, err := metadataSection(sections, iwire.SectionDocumentIDs)
	if err != nil {
		return nil, nil, nil, err
	}
	var ids [][]byte
	if state != nil {
		ids, err = decodeByteVectorBorrowedInto(state.idsScratch, rawIDs, s.limits)
		state.idsScratch = ids
	} else {
		ids, err = decodeByteVectorBorrowed(rawIDs, s.limits)
	}
	if err != nil {
		return nil, nil, nil, err
	}
	docs := make([][]byte, len(ids))
	present := make([]bool, len(ids))
	for i, id := range ids {
		doc, err := collection.Get(id)
		if err != nil {
			return nil, nil, nil, metadataWrap(err)
		}
		if doc != nil {
			docs[i] = doc
			present[i] = true
		} else {
			docs[i] = []byte{}
		}
	}
	return ids, docs, present, nil
}

func (s *Server) handleIndexLookup(state *connState, sections []iwire.Section) ([]iwire.Section, error) {
	_, collection, err := s.openCollectionRef(state, sections)
	if err != nil {
		return nil, err
	}
	indexName, value, err := indexLookupRequest(sections)
	if err != nil {
		return nil, err
	}
	limits, err := optionalCursorLimits(sections)
	if err != nil {
		return nil, err
	}
	var ids [][]byte
	truncated := false
	queryLimit := s.indexLookupResultLimit(limits)
	ids, truncated, err = collection.FindByIndexValueLimit(indexName, value, queryLimit)
	if err != nil {
		return nil, metadataWrap(err)
	}
	ids, truncated = applyIDByteLimit(ids, limits.MaxBytes, truncated)
	return []iwire.Section{
		{ID: iwire.SectionDocumentIDs, Bytes: iwire.AppendByteVector(nil, ids...)},
		{ID: iwire.SectionTruncated, Bytes: appendBool(nil, truncated)},
	}, nil
}

func (s *Server) indexLookupResultLimit(limits CursorLimits) int {
	limit := s.limits.MaxByteVectorItems
	if limit <= 0 {
		limit = iwire.DefaultLimits().MaxByteVectorItems
	}
	if limits.MaxItems > 0 && limits.MaxItems < limit {
		limit = limits.MaxItems
	}
	if limits.MaxBytes > 0 && limits.MaxBytes < maxInt {
		byteBound := limits.MaxBytes + 1
		if byteBound < limit {
			limit = byteBound
		}
	}
	if limit <= 0 {
		return 1
	}
	return limit
}

func (s *Server) indexRangeResultLimit(limits CursorLimits) int {
	limit := s.limits.MaxByteVectorItems
	if limit <= 0 {
		limit = iwire.DefaultLimits().MaxByteVectorItems
	}
	if limits.MaxItems > 0 && limits.MaxItems < limit {
		limit = limits.MaxItems
	}
	if limit <= 0 {
		return 1
	}
	return limit
}

func applyIDByteLimit(ids [][]byte, maxBytes int, truncated bool) ([][]byte, bool) {
	if maxBytes <= 0 || len(ids) == 0 {
		return ids, truncated
	}
	end := 0
	bytes := 0
	for end < len(ids) {
		nextBytes := len(ids[end])
		if bytes+nextBytes > maxBytes {
			break
		}
		bytes += nextBytes
		end++
		if bytes >= maxBytes {
			break
		}
	}
	if end < len(ids) {
		return ids[:end], true
	}
	return ids, truncated
}

func (s *Server) handleIndexLookupDocumentsBody(ctx context.Context, state *connState, sections []iwire.Section, dst []byte, readMeta ReadMetadata) ([]byte, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, metadataWrap(err)
		}
	}
	_, collection, err := s.openCollectionRef(state, sections)
	if err != nil {
		return nil, err
	}
	indexName, value, err := indexLookupRequest(sections)
	if err != nil {
		return nil, err
	}
	limits, err := optionalCursorLimits(sections)
	if err != nil {
		return nil, err
	}
	queryLimit := s.indexLookupResultLimit(limits)
	ids, truncated, err := collection.FindByIndexValueLimit(indexName, value, queryLimit)
	if err != nil {
		return nil, metadataWrap(err)
	}
	return s.appendIndexDocumentsBody(ctx, state, collection, dst, ids, limits.MaxBytes, truncated, readMeta)
}

func (s *Server) handleIndexRangeDocumentsBody(ctx context.Context, state *connState, sections []iwire.Section, dst []byte, readMeta ReadMetadata) ([]byte, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, metadataWrap(err)
		}
	}
	_, collection, err := s.openCollectionRef(state, sections)
	if err != nil {
		return nil, err
	}
	indexName, opts, limits, err := s.indexRangeRequest(sections)
	if err != nil {
		return nil, err
	}
	opts.Limit = s.indexRangeResultLimit(limits)
	ids, truncated, err := collection.FindByIndexRange(indexName, opts)
	if err != nil {
		return nil, metadataWrap(err)
	}
	return s.appendIndexDocumentsBody(ctx, state, collection, dst, ids, limits.MaxBytes, truncated, readMeta)
}

func (s *Server) appendIndexDocumentsBody(ctx context.Context, state *connState, collection *collections.Collection, dst []byte, ids [][]byte, maxBytes int, truncated bool, readMeta ReadMetadata) ([]byte, error) {
	lengths := getManyLengthsScratch(state, len(ids))
	payload := getManyPayloadScratch(state, len(ids), s.limits)
	kept := 0
	matchedBytes := 0
	idsPayloadLen := 0
	inOrder := true
	var keptOffsets []int

	if len(ids) == 0 {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				retainIndexDocumentsScratch(state, lengths, payload)
				return nil, metadataWrap(err)
			}
		}
	} else if len(ids) == 1 {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				retainIndexDocumentsScratch(state, lengths, payload)
				return nil, metadataWrap(err)
			}
		}
		doc, found, err := collection.GetInto(ids[0], payload[:0])
		if err != nil {
			retainIndexDocumentsScratch(state, lengths, payload)
			return nil, metadataWrap(err)
		}
		if found {
			nextBytes := len(ids[0]) + len(doc)
			if maxBytes > 0 && nextBytes > maxBytes {
				truncated = true
			} else {
				if s.limits.MaxByteVectorBytes > 0 && uint64(len(doc)) > s.limits.MaxByteVectorBytes {
					retainIndexDocumentsScratch(state, lengths, payload)
					return nil, protocolError(iwire.ErrResourceExhausted, "documents byte-vector length exceeds limit %d", s.limits.MaxByteVectorBytes)
				}
				if len(doc) > 0 {
					if cap(payload) >= len(doc) && &doc[0] == &payload[:len(doc)][0] {
						payload = payload[:len(doc)]
					} else {
						payload = append(payload, doc...)
					}
				}
				lengths[0] = len(doc)
				idsPayloadLen = len(ids[0])
				kept = 1
			}
		}
	} else if len(ids) > 1 && maxBytes <= 0 {
		bs := getNativewireGetManyBatchScratch(len(ids), true)
		defer putNativewireGetManyBatchScratch(bs)
		bs.payload = payload
		bs.maxVec = s.limits.MaxByteVectorBytes
		bs.checkLimit = s.limits.MaxByteVectorBytes > 0

		err := collection.GetManyView(ctx, ids, bs.visitFn)
		payload = bs.payload
		if err != nil {
			retainIndexDocumentsScratch(state, lengths, payload)
			if errors.Is(err, errNativewireBatchLimit) && bs.limitErr != nil {
				return nil, bs.limitErr
			}
			return nil, metadataWrap(err)
		}
		inOrder = bs.inOrder
		for i, id := range ids {
			if !bs.present[i] {
				continue
			}
			ids[kept] = id
			lengths[kept] = bs.lens[i]
			bs.offsets[kept] = bs.offsets[i]
			idsPayloadLen += len(id)
			kept++
		}
		keptOffsets = bs.offsets[:kept]
	} else if len(ids) > 1 {
		window := min(len(ids), indexDocumentsMaxBytesWindow)
		bs := getNativewireGetManyBatchScratch(window, true)
		defer putNativewireGetManyBatchScratch(bs)

		done := false
		for winStart := 0; winStart < len(ids) && !done; winStart += window {
			winEnd := min(winStart+window, len(ids))
			winIDs := ids[winStart:winEnd]
			winLen := len(winIDs)
			clear(bs.present[:winLen])
			clear(bs.lens[:winLen])
			clear(bs.offsets[:winLen])
			bs.payload = bs.stage[:0]
			remaining := uint64(maxBytes - matchedBytes)
			if s.limits.MaxByteVectorBytes > 0 {
				vecRem := s.limits.MaxByteVectorBytes - uint64(len(payload))
				if vecRem < remaining {
					remaining = vecRem
				}
			}
			bs.maxVec = remaining
			bs.checkLimit = true
			bs.inOrder = true
			bs.lastIdx = -1
			bs.limitErr = nil

			err := collection.GetManyView(ctx, winIDs, bs.visitFn)
			bs.stage = bs.payload
			if err != nil {
				if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || (ctx != nil && ctx.Err() != nil) {
					retainIndexDocumentsScratch(state, lengths, payload)
					return nil, metadataWrap(err)
				}
				// Either temporary staging exceeded the remaining byte cap or a
				// batch read error occurred on a row that may lie after the
				// MaxBytes cutoff. Retry this uncommitted window in exact input
				// order so peak staging stays bounded and valid prefixes are
				// preserved with Truncated=true.
				for j := 0; j < winLen; j++ {
					if ctx != nil {
						if ctxErr := ctx.Err(); ctxErr != nil {
							retainIndexDocumentsScratch(state, lengths, payload)
							return nil, metadataWrap(ctxErr)
						}
					}
					id := winIDs[j]
					start := len(payload)
					var (
						doc   []byte
						found bool
					)
					if collection.RLSEnabled() {
						err = collection.GetManyView(ctx, winIDs[j:j+1], func(_ int, _ []byte, val []byte, ok bool) error {
							found = ok
							if ok && len(val) > 0 {
								doc = append(payload[start:start], val...)
							}
							return nil
						})
					} else {
						doc, found, err = collection.GetInto(id, payload[start:start])
					}
					if err != nil {
						retainIndexDocumentsScratch(state, lengths, payload)
						return nil, metadataWrap(err)
					}
					if !found {
						continue
					}
					nextBytes := len(id) + len(doc)
					if matchedBytes+nextBytes > maxBytes {
						payload = payload[:start]
						truncated = true
						done = true
						break
					}
					if s.limits.MaxByteVectorBytes > 0 && uint64(len(doc)) > s.limits.MaxByteVectorBytes-uint64(start) {
						retainIndexDocumentsScratch(state, lengths, payload[:start])
						return nil, protocolError(iwire.ErrResourceExhausted, "documents byte-vector length exceeds limit %d", s.limits.MaxByteVectorBytes)
					}
					if len(doc) > 0 {
						if cap(payload)-start >= len(doc) && &doc[0] == &payload[start : start+len(doc)][0] {
							payload = payload[:start+len(doc)]
						} else {
							payload = append(payload[:start], doc...)
						}
					}
					ids[kept] = id
					lengths[kept] = len(doc)
					idsPayloadLen += len(id)
					kept++
					matchedBytes += nextBytes
					if matchedBytes >= maxBytes {
						if winStart+j+1 < len(ids) {
							truncated = true
						}
						done = true
						break
					}
				}
				continue
			}

			for j := 0; j < winLen; j++ {
				if !bs.present[j] {
					continue
				}
				id := winIDs[j]
				docLen := bs.lens[j]
				nextBytes := len(id) + docLen
				if matchedBytes+nextBytes > maxBytes {
					truncated = true
					done = true
					break
				}
				if s.limits.MaxByteVectorBytes > 0 && uint64(docLen) > s.limits.MaxByteVectorBytes-uint64(len(payload)) {
					retainIndexDocumentsScratch(state, lengths, payload)
					return nil, protocolError(iwire.ErrResourceExhausted, "documents byte-vector length exceeds limit %d", s.limits.MaxByteVectorBytes)
				}
				if docLen > 0 {
					off := bs.offsets[j]
					payload = append(payload, bs.stage[off:off+docLen]...)
				}
				ids[kept] = id
				lengths[kept] = docLen
				idsPayloadLen += len(id)
				kept++
				matchedBytes += nextBytes
				if matchedBytes >= maxBytes {
					if winStart+j+1 < len(ids) {
						truncated = true
					}
					done = true
					break
				}
			}
		}
	}
	matchedIDs := ids[:kept]
	matchedLengths := lengths[:kept]

	idsSectionLen := iwire.ByteVectorEncodedLen(matchedIDs)
	docSectionLen, err := iwire.ByteVectorPayloadEncodedLen(matchedLengths, len(payload))
	if err != nil {
		retainIndexDocumentsScratch(state, lengths, payload)
		return nil, err
	}
	if err := s.checkResponseSectionLen("document_ids", idsSectionLen); err != nil {
		retainIndexDocumentsScratch(state, lengths, payload)
		return nil, err
	}
	if err := s.checkResponseByteVectorLen("document_ids", idsPayloadLen); err != nil {
		retainIndexDocumentsScratch(state, lengths, payload)
		return nil, err
	}
	if err := s.checkResponseSectionLen("documents", docSectionLen); err != nil {
		retainIndexDocumentsScratch(state, lengths, payload)
		return nil, err
	}
	if err := s.checkResponseByteVectorLen("documents", len(payload)); err != nil {
		retainIndexDocumentsScratch(state, lengths, payload)
		return nil, err
	}
	if err := s.checkResponseSectionLen("truncated", 1); err != nil {
		retainIndexDocumentsScratch(state, lengths, payload)
		return nil, err
	}

	sectionCount := 3
	var metaSection iwire.Section
	if readMeta.Valid {
		sectionCount++
		metaSection = readMetaSection(readMeta)
		if err := s.checkResponseSectionCount(sectionCount); err != nil {
			retainIndexDocumentsScratch(state, lengths, payload)
			return nil, err
		}
		if err := s.checkResponseSectionLen("response_meta", len(metaSection.Bytes)); err != nil {
			retainIndexDocumentsScratch(state, lengths, payload)
			return nil, err
		}
	} else if err := s.checkResponseSectionCount(sectionCount); err != nil {
		retainIndexDocumentsScratch(state, lengths, payload)
		return nil, err
	}

	idsBodyLen, err := responseSectionBodyLen(iwire.SectionDocumentIDs, idsSectionLen)
	if err != nil {
		retainIndexDocumentsScratch(state, lengths, payload)
		return nil, err
	}
	docBodyLen, err := responseSectionBodyLen(iwire.SectionDocuments, docSectionLen)
	if err != nil {
		retainIndexDocumentsScratch(state, lengths, payload)
		return nil, err
	}
	truncBodyLen, err := responseSectionBodyLen(iwire.SectionTruncated, 1)
	if err != nil {
		retainIndexDocumentsScratch(state, lengths, payload)
		return nil, err
	}
	bodyLen, err := addResponseLen(idsBodyLen, docBodyLen)
	if err != nil {
		retainIndexDocumentsScratch(state, lengths, payload)
		return nil, err
	}
	bodyLen, err = addResponseLen(bodyLen, truncBodyLen)
	if err != nil {
		retainIndexDocumentsScratch(state, lengths, payload)
		return nil, err
	}
	if readMeta.Valid {
		metaBodyLen, err := responseSectionBodyLen(metaSection.ID, len(metaSection.Bytes))
		if err != nil {
			retainIndexDocumentsScratch(state, lengths, payload)
			return nil, err
		}
		bodyLen, err = addResponseLen(bodyLen, metaBodyLen)
		if err != nil {
			retainIndexDocumentsScratch(state, lengths, payload)
			return nil, err
		}
	}
	if err := s.checkResponseBodyLen(bodyLen); err != nil {
		retainIndexDocumentsScratch(state, lengths, payload)
		return nil, err
	}

	body, err := iwire.AppendSectionHeader(dst, iwire.SectionDocumentIDs, 0, idsSectionLen)
	if err != nil {
		retainIndexDocumentsScratch(state, lengths, payload)
		return nil, err
	}
	body = iwire.AppendByteVectorWithEncodedLen(body, idsSectionLen, matchedIDs...)
	body, err = iwire.AppendSectionHeader(body, iwire.SectionDocuments, 0, docSectionLen)
	if err != nil {
		retainIndexDocumentsScratch(state, lengths, payload)
		return nil, err
	}
	if inOrder {
		body, err = iwire.AppendByteVectorPayload(body, matchedLengths, payload)
		if err != nil {
			retainIndexDocumentsScratch(state, lengths, payload)
			return nil, err
		}
	} else {
		body = appendByteVectorIndexedPayload(body, docSectionLen, matchedLengths, keptOffsets, payload)
	}
	body, err = iwire.AppendSectionHeader(body, iwire.SectionTruncated, 0, 1)
	if err != nil {
		retainIndexDocumentsScratch(state, lengths, payload)
		return nil, err
	}
	body = appendBool(body, truncated)
	if readMeta.Valid {
		body, err = iwire.AppendSection(body, metaSection)
		if err != nil {
			retainIndexDocumentsScratch(state, lengths, payload)
			return nil, err
		}
	}
	retainIndexDocumentsScratch(state, lengths, payload)
	return body, nil
}

func retainIndexDocumentsScratch(state *connState, lengths []int, payload []byte) {
	if state == nil {
		return
	}
	if cap(lengths) <= maxRetainedGetManyScratchItems {
		state.getManyLengths = lengths[:0]
	} else {
		state.getManyLengths = nil
	}
	if cap(payload) <= maxRetainedGetManyPayloadBytes {
		state.getManyPayload = payload[:0]
	} else {
		state.getManyPayload = nil
	}
}

func (s *Server) handleIndexRange(state *connState, sections []iwire.Section) ([]iwire.Section, error) {
	_, collection, err := s.openCollectionRef(state, sections)
	if err != nil {
		return nil, err
	}
	indexName, opts, limits, err := s.indexRangeRequest(sections)
	if err != nil {
		return nil, err
	}
	opts.Limit = s.indexRangeResultLimit(limits)
	ids, truncated, err := collection.FindByIndexRange(indexName, opts)
	if err != nil {
		return nil, metadataWrap(err)
	}
	ids, truncated = applyIDByteLimit(ids, limits.MaxBytes, truncated)
	return []iwire.Section{
		{ID: iwire.SectionDocumentIDs, Bytes: iwire.AppendByteVector(nil, ids...)},
		{ID: iwire.SectionTruncated, Bytes: appendBool(nil, truncated)},
	}, nil
}

func (s *Server) handleOpenScan(ctx context.Context, state *connState, sections []iwire.Section, readMeta ReadMetadata) ([]iwire.Section, error) {
	limits, err := optionalCursorLimits(sections)
	if err != nil {
		return nil, err
	}
	name, collection, err := s.openCollectionRef(state, sections)
	if err != nil {
		return nil, err
	}
	filterPayload, hasFilter, err := singletonSection(sections, iwire.SectionTier1Payload)
	if err != nil {
		return nil, err
	}
	var (
		records   []collections.DocumentRecord
		truncated bool
	)
	if hasFilter {
		filter, resultLimit, err := decodeScanFilterReq(filterPayload)
		if err != nil {
			return nil, err
		}
		records, truncated, err = collection.ScanDocumentsByFilter(ctx, filter, resultLimit, s.maxScanDocuments)
		if err != nil {
			return nil, metadataWrap(err)
		}
	} else {
		records, truncated, err = collection.ScanDocuments(s.maxScanDocuments)
		if err != nil {
			return nil, metadataWrap(err)
		}
	}
	end, bytes, err := s.splitCursorBatchForWire(records, 0, limits, truncated, readMeta)
	if err != nil {
		return nil, err
	}
	retentionTruncated := end < len(records) && documentRecordsBytes(records[end:]) > s.maxCursorRetainedBytes
	if retentionTruncated && !truncated {
		end, bytes, err = s.splitCursorBatchForWire(records, 0, limits, true, readMeta)
		if err != nil {
			return nil, err
		}
		retentionTruncated = end < len(records) && documentRecordsBytes(records[end:]) > s.maxCursorRetainedBytes
	}
	if retentionTruncated {
		return responseForRecords(records[:end], CursorMeta{Items: end, Bytes: bytes}, true)
	}
	batch := append([]collections.DocumentRecord(nil), records[:end]...)
	cursorID, err := s.storeCursor(state.id, name, records, end, truncated, readMeta)
	if err != nil {
		return nil, err
	}
	hasMore := cursorID != 0
	return responseForRecords(batch, CursorMeta{CursorID: cursorID, Items: end, Bytes: bytes, HasMore: hasMore}, truncated)
}

func (s *Server) handleCursorNext(state *connState, cursorID uint64, sections []iwire.Section) ([]iwire.Section, ReadMetadata, error) {
	if state == nil {
		return nil, ReadMetadata{}, protocolError(iwire.ErrInvalidCommand, "cursor_next requires connection state")
	}
	sectionCursorID, err := cursorRefFromSections(sections)
	if err != nil {
		return nil, ReadMetadata{}, err
	}
	if cursorID != 0 && cursorID != sectionCursorID {
		return nil, ReadMetadata{}, protocolError(iwire.ErrInvalidCommand, "cursor_ref %d does not match stream_id %d", sectionCursorID, cursorID)
	}
	cursorID = sectionCursorID
	limits, err := requiredCursorLimits(sections)
	if err != nil {
		return nil, ReadMetadata{}, err
	}
	requestedPolicy, err := consistencyPolicyFromSections(sections)
	if err != nil {
		return nil, ReadMetadata{}, err
	}
	s.cursorMu.Lock()
	cursor := s.cursors[cursorID]
	if cursor == nil || cursor.owner != state.id {
		s.cursorMu.Unlock()
		return nil, ReadMetadata{}, protocolError(iwire.ErrCursorNotFound, "cursor %d not found", cursorID)
	}
	readMeta := cursor.readMeta
	if !readMeta.Valid || !readConsistencySatisfies(requestedPolicy, readMeta.ActualConsistency) {
		s.cursorMu.Unlock()
		if !readMeta.Valid {
			return nil, ReadMetadata{}, protocolError(iwire.ErrConsistencyUnavailable, "cursor %d has no recorded read consistency", cursorID)
		}
		return nil, ReadMetadata{}, protocolError(iwire.ErrConsistencyUnavailable, "cursor %d actual consistency %s does not satisfy requested %s", cursorID, consistencyPolicyName(readMeta.ActualConsistency), consistencyPolicyName(requestedPolicy))
	}
	delete(s.cursors, cursorID)
	start := cursor.pos
	records := cursor.records
	truncated := cursor.truncated
	s.cursorMu.Unlock()

	end, bytes, err := s.splitCursorBatchForWire(cursor.records, start, limits, truncated, readMeta)
	if err != nil {
		s.restoreCursor(cursorID, cursor)
		return nil, ReadMetadata{}, err
	}
	batch := append([]collections.DocumentRecord(nil), records[start:end]...)
	cursor.lastUsed = time.Now()
	hasMore := end < len(records)
	if !hasMore {
		s.cursorCount.Add(-1)
		s.counters.inc("cursors.closed_total")
	} else {
		clear(records[:end])
		cursor.records = records[end:]
		cursor.pos = 0
		cursor.bytes = documentRecordsBytes(cursor.records)
		s.restoreCursor(cursorID, cursor)
	}
	meta := CursorMeta{CursorID: cursorID, Items: len(batch), Bytes: bytes, HasMore: hasMore}
	if !hasMore {
		meta.CursorID = 0
	}
	responseSections, err := responseForRecords(batch, meta, truncated)
	return responseSections, readMeta, err
}

func (s *Server) handleCursorClose(state *connState, cursorID uint64, sections []iwire.Section) ([]iwire.Section, error) {
	if state == nil {
		return nil, protocolError(iwire.ErrInvalidCommand, "cursor_close requires connection state")
	}
	sectionCursorID, err := cursorRefFromSections(sections)
	if err != nil {
		return nil, err
	}
	if cursorID != 0 && cursorID != sectionCursorID {
		return nil, protocolError(iwire.ErrInvalidCommand, "cursor_ref %d does not match stream_id %d", sectionCursorID, cursorID)
	}
	cursorID = sectionCursorID
	s.cursorMu.Lock()
	cursor := s.cursors[cursorID]
	if cursor == nil || cursor.owner != state.id {
		s.cursorMu.Unlock()
		return nil, protocolError(iwire.ErrCursorNotFound, "cursor %d not found", cursorID)
	}
	delete(s.cursors, cursorID)
	s.cursorMu.Unlock()
	s.cursorCount.Add(-1)
	s.counters.inc("cursors.closed_total")
	return nil, nil
}

func (s *Server) restoreCursor(cursorID uint64, cursor *serverCursor) {
	if s == nil || cursor == nil {
		return
	}
	s.cursorMu.Lock()
	if s.cursors == nil {
		s.cursors = make(map[uint64]*serverCursor)
	}
	s.cursors[cursorID] = cursor
	s.cursorMu.Unlock()
}

func cursorRefFromSections(sections []iwire.Section) (uint64, error) {
	raw, err := metadataSection(sections, iwire.SectionCursorRef)
	if err != nil {
		return 0, err
	}
	cursorID, err := decodeCursorRef(raw)
	if err != nil {
		return 0, err
	}
	if cursorID == 0 {
		return 0, protocolError(iwire.ErrInvalidCommand, "cursor_ref cannot be zero")
	}
	return cursorID, nil
}

func optionalCursorLimits(sections []iwire.Section) (CursorLimits, error) {
	raw, ok, err := singletonSection(sections, iwire.SectionCursorLimits)
	if err != nil || !ok {
		return CursorLimits{}, err
	}
	return decodeCursorLimits(raw)
}

func requiredCursorLimits(sections []iwire.Section) (CursorLimits, error) {
	raw, ok, err := singletonSection(sections, iwire.SectionCursorLimits)
	if err != nil {
		return CursorLimits{}, err
	}
	if !ok {
		return CursorLimits{}, protocolError(iwire.ErrInvalidCommand, "missing cursor_limits")
	}
	return decodeCursorLimits(raw)
}

func indexLookupRequest(sections []iwire.Section) (string, any, error) {
	raw, err := metadataSection(sections, iwire.SectionIndexName)
	if err != nil {
		return "", nil, err
	}
	indexName, err := decodeIndexName(raw)
	if err != nil {
		return "", nil, err
	}
	raw, err = metadataSection(sections, iwire.SectionIndexValue)
	if err != nil {
		return "", nil, err
	}
	value, err := decodeScalar(raw)
	return indexName, value, err
}

func (s *Server) indexRangeRequest(sections []iwire.Section) (string, collections.IndexRangeOptions, CursorLimits, error) {
	raw, err := metadataSection(sections, iwire.SectionIndexName)
	if err != nil {
		return "", collections.IndexRangeOptions{}, CursorLimits{}, err
	}
	indexName, err := decodeIndexName(raw)
	if err != nil {
		return "", collections.IndexRangeOptions{}, CursorLimits{}, err
	}
	opts := collections.IndexRangeOptions{
		Lower: collections.IndexRangeBound{Unbounded: true},
		Upper: collections.IndexRangeBound{Unbounded: true},
	}
	if raw, ok, err := singletonSection(sections, iwire.SectionIndexLowerBound); err != nil {
		return "", collections.IndexRangeOptions{}, CursorLimits{}, err
	} else if ok {
		opts.Lower, err = decodeIndexBound(raw)
		if err != nil {
			return "", collections.IndexRangeOptions{}, CursorLimits{}, err
		}
	}
	if raw, ok, err := singletonSection(sections, iwire.SectionIndexUpperBound); err != nil {
		return "", collections.IndexRangeOptions{}, CursorLimits{}, err
	} else if ok {
		opts.Upper, err = decodeIndexBound(raw)
		if err != nil {
			return "", collections.IndexRangeOptions{}, CursorLimits{}, err
		}
	}
	limits, err := optionalCursorLimits(sections)
	if err != nil {
		return "", collections.IndexRangeOptions{}, CursorLimits{}, err
	}
	opts.Limit = limits.MaxItems
	return indexName, opts, limits, nil
}
