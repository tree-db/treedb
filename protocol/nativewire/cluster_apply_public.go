package nativewire

import (
	"context"
	"encoding/binary"
	"errors"
	"sync"

	"treedb.dev/collections"
	iwire "treedb.dev/internal/nativewire"
)

// ClusterCommandEntryMetadataV1 exposes public decoded metadata from a
// deterministic CommandEntryV1 payload so external cluster engines (such as
// treedb-distributed) can route and deduplicate commands without importing
// treedb.dev/internal/nativewire.
type ClusterCommandEntryMetadataV1 struct {
	Version        uint64
	CommandID      uint16
	IdempotencyKey string
	Collection     string
	DocumentTokens []uint64
}

// InspectClusterCommandEntryV1 validates entry as a v1 deterministic cluster
// mutation command and extracts its public routing and idempotency metadata.
func InspectClusterCommandEntryV1(entry []byte) (ClusterCommandEntryMetadataV1, error) {
	limits := iwire.DefaultLimits()
	decoded, err := decodeValidatedClusterCommandEntryV1(entry, limits)
	if err != nil {
		return ClusterCommandEntryMetadataV1{}, err
	}
	idem, _, err := singletonSection(decoded.Sections, iwire.SectionIdempotencyKey)
	if err != nil {
		return ClusterCommandEntryMetadataV1{}, err
	}
	validated := iwire.ValidatedCommand{
		Header: iwire.CommandHeader{ID: decoded.CommandID, Version: 1},
		Known:  decoded.Sections,
	}
	collection, err := clusterMutationRouteCollection(validated)
	if err != nil {
		return ClusterCommandEntryMetadataV1{}, err
	}
	tokens, _, err := clusterMutationDocumentTokens(validated, limits)
	if err != nil {
		return ClusterCommandEntryMetadataV1{}, err
	}
	return ClusterCommandEntryMetadataV1{
		Version:        decoded.Version,
		CommandID:      uint16(decoded.CommandID),
		IdempotencyKey: string(idem),
		Collection:     collection,
		DocumentTokens: tokens,
	}, nil
}

const (
	clusterSubmitResultFlagCommittedRecoverable byte = 1 << 0
	clusterSubmitResultFlagCommittedApplied     byte = 1 << 1
	clusterSubmitResultFlagHasCatalogVersion    byte = 1 << 2
	clusterSubmitResultKnownFlags                    = clusterSubmitResultFlagCommittedRecoverable |
		clusterSubmitResultFlagCommittedApplied |
		clusterSubmitResultFlagHasCatalogVersion
)

func validClusterSubmitResultAck(ack AckPolicy) bool {
	switch ack {
	case 0, AckVisible, AckFlushed, AckSynced, AckRaftCommitted:
		return true
	default:
		return false
	}
}

// EncodeClusterSubmitResultV1 serializes result into a deterministic binary
// payload suitable for caching in a replication idempotency ring or returning
// across a peer RPC forwarding hop.
func EncodeClusterSubmitResultV1(result ClusterSubmitResult) ([]byte, error) {
	if !validClusterSubmitResultAck(result.ActualAck) {
		return nil, protocolError(iwire.ErrInvalidCommand, "unsupported ClusterSubmitResultV1 ack policy %d", result.ActualAck)
	}
	limits := iwire.DefaultLimits()
	if limits.MaxSections > 0 && len(result.ResponseSections) > limits.MaxSections {
		return nil, protocolError(iwire.ErrResourceExhausted, "ClusterSubmitResultV1 section count %d exceeds limit %d", len(result.ResponseSections), limits.MaxSections)
	}
	var flags byte
	if result.CommittedRecoverable {
		flags |= clusterSubmitResultFlagCommittedRecoverable
	}
	if result.CommittedApplied {
		flags |= clusterSubmitResultFlagCommittedApplied
	}
	if result.HasCatalogVersion {
		flags |= clusterSubmitResultFlagHasCatalogVersion
	}
	out := make([]byte, 0, 16)
	out = append(out, 'T', 'C', 'R', '1', flags, byte(result.ActualAck))
	out = binary.AppendUvarint(out, result.CatalogVersion)
	out = binary.AppendUvarint(out, uint64(len(result.ResponseSections)))
	for _, sec := range result.ResponseSections {
		if limits.MaxSectionLen > 0 && uint64(len(sec.Bytes)) > limits.MaxSectionLen {
			return nil, protocolError(iwire.ErrResourceExhausted, "ClusterSubmitResultV1 section %d length %d exceeds limit %d", sec.ID, len(sec.Bytes), limits.MaxSectionLen)
		}
		var err error
		out, err = iwire.AppendSection(out, sec)
		if err != nil {
			return nil, err
		}
		if limits.MaxFrameSize > 0 && uint64(len(out)) > limits.MaxFrameSize {
			return nil, protocolError(iwire.ErrResourceExhausted, "ClusterSubmitResultV1 encoded size %d exceeds limit %d", len(out), limits.MaxFrameSize)
		}
	}
	return out, nil
}

// DecodeClusterSubmitResultV1 decodes a payload produced by
// EncodeClusterSubmitResultV1.
func DecodeClusterSubmitResultV1(raw []byte) (ClusterSubmitResult, error) {
	limits := iwire.DefaultLimits()
	if limits.MaxFrameSize > 0 && uint64(len(raw)) > limits.MaxFrameSize {
		return ClusterSubmitResult{}, protocolError(iwire.ErrResourceExhausted, "ClusterSubmitResultV1 payload length %d exceeds limit %d", len(raw), limits.MaxFrameSize)
	}
	if len(raw) < 6 || string(raw[:4]) != "TCR1" {
		return ClusterSubmitResult{}, protocolError(iwire.ErrMalformedFrame, "invalid encoded ClusterSubmitResultV1 header")
	}
	flags := raw[4]
	if flags&^clusterSubmitResultKnownFlags != 0 {
		return ClusterSubmitResult{}, protocolError(iwire.ErrUnsupportedFeature, "ClusterSubmitResultV1 contains unknown flags 0x%02x", flags)
	}
	ack := AckPolicy(raw[5])
	if !validClusterSubmitResultAck(ack) {
		return ClusterSubmitResult{}, protocolError(iwire.ErrMalformedFrame, "ClusterSubmitResultV1 has unsupported ack policy %d", ack)
	}
	off := 6
	catVer, n, err := readUvarint(raw[off:])
	if err != nil {
		return ClusterSubmitResult{}, err
	}
	off += n
	secCount, n, err := readUvarint(raw[off:])
	if err != nil {
		return ClusterSubmitResult{}, err
	}
	off += n
	if limits.MaxSections > 0 && secCount > uint64(limits.MaxSections) {
		return ClusterSubmitResult{}, protocolError(iwire.ErrResourceExhausted, "ClusterSubmitResultV1 section count %d exceeds limit %d", secCount, limits.MaxSections)
	}
	sections, err := iwire.DecodeSections(raw[off:], limits)
	if err != nil {
		return ClusterSubmitResult{}, err
	}
	if uint64(len(sections)) != secCount {
		return ClusterSubmitResult{}, protocolError(iwire.ErrMalformedFrame, "ClusterSubmitResultV1 section count mismatch (%d != %d)", len(sections), secCount)
	}
	return ClusterSubmitResult{
		ActualAck:            ack,
		CommittedRecoverable: flags&clusterSubmitResultFlagCommittedRecoverable != 0,
		CommittedApplied:     flags&clusterSubmitResultFlagCommittedApplied != 0,
		HasCatalogVersion:    flags&clusterSubmitResultFlagHasCatalogVersion != 0,
		CatalogVersion:       catVer,
		ResponseSections:     cloneSections(sections),
	}, nil
}

var clusterApplyServerPool = sync.Pool{
	New: func() any {
		return &Server{
			maxMetadataIdempotencyEntries: 1,
		}
	},
}

func acquireClusterApplyServer(limits iwire.Limits, localAck, actualAck AckPolicy, mgr *collections.CollectionManager, catalogVersion uint64, hasCatalogVersion bool) *Server {
	srv := clusterApplyServerPool.Get().(*Server)
	srv.limits = limits
	srv.defaultAckPolicy = localAck
	srv.responseAckOverride = actualAck
	srv.collections = mgr
	srv.allowCatalogVersionWithoutBackend = hasCatalogVersion
	srv.catalogVersion.Store(catalogVersion)
	return srv
}

func releaseClusterApplyServer(srv *Server) {
	srv.collections = nil
	srv.responseAckOverride = 0
	srv.allowCatalogVersionWithoutBackend = false
	srv.catalogVersion.Store(0)
	if len(srv.metadataIdempotency) > 0 {
		clear(srv.metadataIdempotency)
		srv.metadataIdemOrder = srv.metadataIdemOrder[:0]
	}
	clusterApplyServerPool.Put(srv)
}

// ApplyClusterCommandEntryV1 deterministically validates and applies a single
// replicated CommandEntryV1 payload against mgr, returning the shaped
// ClusterSubmitResult ready for nativewire.Server and mongo_gateway.Server.
//
// This public helper lets external distributed consensus/replication layers
// (such as github.com/tree-db/treedb-distributed) apply committed native-wire
// command entries without importing treedb.dev/internal/nativewire.
func ApplyClusterCommandEntryV1(
	ctx context.Context,
	mgr *collections.CollectionManager,
	entry []byte,
	metadata ClusterRequestMetadata,
) (ClusterSubmitResult, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return ClusterSubmitResult{}, err
		}
	}
	if mgr == nil {
		return ClusterSubmitResult{}, errors.New("nativewire: collection manager is nil")
	}
	limits := iwire.DefaultLimits()
	decoded, err := decodeValidatedClusterCommandEntryV1(entry, limits)
	if err != nil {
		return ClusterSubmitResult{}, err
	}

	requestedAck := metadata.AckPolicy
	if requestedAck == 0 {
		requestedAck = AckVisible
	}
	var localAck AckPolicy
	switch requestedAck {
	case AckVisible, AckFlushed:
		localAck = requestedAck
	case AckRaftCommitted:
		localAck = AckVisible
	case AckSynced:
		return ClusterSubmitResult{}, protocolError(
			iwire.ErrDurabilityUnavailable,
			"ApplyClusterCommandEntryV1 cannot satisfy AckSynced without a backend checkpoint owner (use AckRaftCommitted or AckVisible/AckFlushed)",
		)
	default:
		return ClusterSubmitResult{}, protocolError(
			iwire.ErrInvalidCommand,
			"ApplyClusterCommandEntryV1 unsupported ack policy %d",
			requestedAck,
		)
	}

	expectedCatVer, hasExpectedCatVer, err := expectedCatalogVersionFromSections(decoded.Sections)
	if err != nil {
		return ClusterSubmitResult{}, err
	}
	if !hasExpectedCatVer && metadata.HasExpectedCatalogVersion {
		expectedCatVer = metadata.ExpectedCatalogVersion
		hasExpectedCatVer = true
	}

	// Reuse a pooled local non-cluster Server facade over mgr so we execute
	// the exact production validation, BSON/JSON decoding, and response
	// section encoding logic with zero duplicated protocol semantics and zero
	// per-apply Server/registry/channel allocations.
	actualAck := requestedAck
	localSrv := acquireClusterApplyServer(limits, localAck, actualAck, mgr, expectedCatVer, hasExpectedCatVer)
	defer releaseClusterApplyServer(localSrv)

	// Strip request-level AckPolicy/CatalogVersion overrides so local handlers
	// do not reject AckRaftCommitted or perform single-node catalog fencing
	// (fencing is enforced at cluster admission/route preflight).
	var execBuf [16]iwire.Section
	var ackBuf [binary.MaxVarintLen64]byte
	execSections := rewriteSectionsForLocalApplyInto(execBuf[:0], decoded.Sections, localAck, ackBuf[:0])

	var respSections []iwire.Section
	switch decoded.CommandID {
	case iwire.CommandCreateCollection:
		respSections, err = localSrv.handleCreateCollection(execSections)
	case iwire.CommandInsertBatch:
		var resultIDs [][]byte
		var insertedCount int
		var catVer uint64
		var hasCatVer bool
		resultIDs, insertedCount, _, catVer, hasCatVer, err = localSrv.insertBatch(nil, execSections, !metadata.OmitResultIDs)
		if err == nil {
			n := 0
			if !metadata.OmitResultIDs {
				n++
			}
			if !metadata.OmitResponseMeta {
				n++
			}
			if n > 0 {
				respSections = make([]iwire.Section, 0, n)
				if !metadata.OmitResultIDs {
					respSections = append(respSections, iwire.Section{
						ID:    iwire.SectionDocumentIDs,
						Bytes: iwire.AppendByteVector(nil, resultIDs...),
					})
				}
				if !metadata.OmitResponseMeta {
					respSections = append(respSections, ackMetaCountsVersion(actualAck, catVer, hasCatVer, responseMetaCount{key: "inserted_count", value: insertedCount}))
				}
			}
		}
	case iwire.CommandReplaceBatch:
		respSections, err = localSrv.handleReplaceBatch(nil, execSections)
		if err == nil && metadata.OmitResponseMeta {
			respSections = nil
		}
	case iwire.CommandDeleteBatch:
		respSections, err = localSrv.handleDeleteBatch(nil, execSections)
		if err == nil && metadata.OmitResponseMeta {
			respSections = nil
		}
	case iwire.CommandUpdateBSONSet:
		respSections, err = localSrv.handleUpdateBSONSet(nil, execSections)
		if err == nil && metadata.OmitResponseMeta {
			respSections = nil
		}
	default:
		return ClusterSubmitResult{}, protocolError(
			iwire.ErrUnsupportedFeature,
			"ApplyClusterCommandEntryV1 does not support command %d",
			decoded.CommandID,
		)
	}
	if err != nil {
		return ClusterSubmitResult{}, err
	}

	catVer, hasCatVer := localSrv.mutationCatalogVersion()
	if hasCatVer && decoded.CommandID == iwire.CommandCreateCollection && expectedCatVer == ^uint64(0) && catVer == 0 {
		catVer = ^uint64(0)
	}
	return ClusterSubmitResult{
		ActualAck:            actualAck,
		CommittedRecoverable: actualAck == AckRaftCommitted,
		CommittedApplied:     true,
		ResponseSections:     respSections,
		CatalogVersion:       catVer,
		HasCatalogVersion:    hasCatVer,
	}, nil
}

func rewriteSectionsForLocalApplyInto(dst []iwire.Section, sections []iwire.Section, localAck AckPolicy, ackBuf []byte) []iwire.Section {
	var ackPayload []byte
	for _, sec := range sections {
		switch sec.ID {
		case iwire.SectionAckPolicy:
			if ackPayload == nil {
				ackPayload = binary.AppendUvarint(ackBuf[:0], uint64(localAck))
			}
			dst = append(dst, iwire.Section{ID: iwire.SectionAckPolicy, Bytes: ackPayload})
		case iwire.SectionExpectedCatalogVersion:
			// Catalog version fencing is enforced at cluster admission/route
			// preflight; skipping the local single-node counter prevents false
			// mismatches when replicas apply commands via a transient Server.
			continue
		default:
			dst = append(dst, sec)
		}
	}
	return dst
}
