package nativewire

import (
	"bytes"
	"context"
	"strings"
	"sync"
	"testing"

	"treedb.dev/collections"
	iwire "treedb.dev/internal/nativewire"
	"treedb.dev/replication"
)

type fakeClusterSubmitCall struct {
	raw      []byte
	decoded  iwire.DeterministicEntry
	metadata ClusterRequestMetadata
}

type fakeClusterSubmitter struct {
	mu                   sync.Mutex
	calls                []fakeClusterSubmitCall
	status               ClusterAdmissionStatus
	admissionErr         error
	vectorAdmissionErr   error
	vectorAdmissionCalls []iwire.CommandID
	resultHook           func(iwire.DeterministicEntry, ClusterRequestMetadata, ClusterSubmitResult) (ClusterSubmitResult, error)
}

func (f *fakeClusterSubmitter) ClusterAdmissionStatus(context.Context) (ClusterAdmissionStatus, error) {
	if f.admissionErr != nil {
		return ClusterAdmissionStatus{}, f.admissionErr
	}
	if f.status == (ClusterAdmissionStatus{}) {
		return ClusterLeaderAdmission(), nil
	}
	return f.status, nil
}

func (f *fakeClusterSubmitter) AdmitVectorPartitionMutationV1(_ context.Context, command iwire.CommandID, _ []iwire.Section) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.vectorAdmissionCalls = append(f.vectorAdmissionCalls, command)
	return f.vectorAdmissionErr
}

func (f *fakeClusterSubmitter) SubmitCommandEntryV1(_ context.Context, entry []byte, metadata ClusterRequestMetadata) (ClusterSubmitResult, error) {
	if err := ValidateClusterCommandEntryV1(entry, iwire.Limits{}); err != nil {
		return ClusterSubmitResult{}, err
	}
	decoded, err := iwire.DecodeDeterministicEntry(entry, iwire.Limits{})
	if err != nil {
		return ClusterSubmitResult{}, err
	}
	call := fakeClusterSubmitCall{
		raw:      bytes.Clone(entry),
		decoded:  decoded,
		metadata: cloneClusterRequestMetadata(metadata),
	}
	f.mu.Lock()
	f.calls = append(f.calls, call)
	f.mu.Unlock()
	result, err := fakeClusterSubmitResponse(decoded, metadata)
	if err != nil {
		return ClusterSubmitResult{}, err
	}
	if f.resultHook != nil {
		return f.resultHook(decoded, metadata, result)
	}
	return result, nil
}

func (f *fakeClusterSubmitter) snapshot() []fakeClusterSubmitCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]fakeClusterSubmitCall, len(f.calls))
	copy(out, f.calls)
	return out
}

type confirmingVectorPartitionClusterSubmitterV1 struct {
	*fakeClusterSubmitter
	mu                        sync.Mutex
	confirmations             []iwire.CommandID
	confirmationContextErrors []error
}

func (s *confirmingVectorPartitionClusterSubmitterV1) RequiresVectorPartitionMutationAdmissionV1(context.Context) (bool, error) {
	return true, nil
}

func (s *confirmingVectorPartitionClusterSubmitterV1) SubmitCommandEntryWithPreCommitV1(ctx context.Context, entry []byte, metadata ClusterRequestMetadata, preCommit func(context.Context) error) (ClusterSubmitResult, error) {
	if err := preCommit(ctx); err != nil {
		return ClusterSubmitResult{}, err
	}
	return s.SubmitCommandEntryV1(ctx, entry, metadata)
}

func (s *confirmingVectorPartitionClusterSubmitterV1) ConfirmVectorPartitionMutationV1(ctx context.Context, command iwire.CommandID, _ []iwire.Section) error {
	s.mu.Lock()
	s.confirmations = append(s.confirmations, command)
	s.confirmationContextErrors = append(s.confirmationContextErrors, ctx.Err())
	s.mu.Unlock()
	return nil
}

type admissionClusterSubmitter struct {
	*fakeClusterSubmitter
	status ClusterAdmissionStatus
	err    error
}

func (f *admissionClusterSubmitter) ClusterAdmissionStatus(context.Context) (ClusterAdmissionStatus, error) {
	if f.err != nil {
		return ClusterAdmissionStatus{}, f.err
	}
	return f.status, nil
}

type routingClusterSubmitter struct {
	*fakeClusterSubmitter
	routeMu sync.Mutex
	target  ClusterRouteTarget
	err     error
	routes  []ClusterRouteRequest
}

func (r *routingClusterSubmitter) ClusterRoute(_ context.Context, req ClusterRouteRequest) (ClusterRouteTarget, error) {
	r.routeMu.Lock()
	r.routes = append(r.routes, req)
	r.routeMu.Unlock()
	if r.err != nil {
		return ClusterRouteTarget{}, r.err
	}
	target := r.target
	target.Members = append([]string(nil), target.Members...)
	return target, nil
}

func (r *routingClusterSubmitter) snapshotRoutes() []ClusterRouteRequest {
	r.routeMu.Lock()
	defer r.routeMu.Unlock()
	return append([]ClusterRouteRequest(nil), r.routes...)
}

type noAdmissionClusterSubmitter struct{}

func (noAdmissionClusterSubmitter) SubmitCommandEntryV1(context.Context, []byte, ClusterRequestMetadata) (ClusterSubmitResult, error) {
	panic("unexpected submit")
}

type staticClusterRouteProvider struct {
	mu     sync.Mutex
	target ClusterRouteTarget
	err    error
	routes []ClusterRouteRequest
}

func (p *staticClusterRouteProvider) ClusterRoute(_ context.Context, req ClusterRouteRequest) (ClusterRouteTarget, error) {
	p.mu.Lock()
	p.routes = append(p.routes, req)
	p.mu.Unlock()
	if p.err != nil {
		return ClusterRouteTarget{}, p.err
	}
	target := p.target
	if target.PlacementMode == clusterPlacementModeToken || target.PlacementMode == clusterPlacementModeRing {
		if req.TokenKnown {
			target.TokenKnown = true
			target.Token = req.Token
		}
	}
	return target, nil
}

type routedFakeClusterSubmitter struct {
	*fakeClusterSubmitter
	provider ClusterRouteProvider
}

func (r *routedFakeClusterSubmitter) ClusterRoute(ctx context.Context, req ClusterRouteRequest) (ClusterRouteTarget, error) {
	return r.provider.ClusterRoute(ctx, req)
}

func fakeClusterSubmitResponse(decoded iwire.DeterministicEntry, metadata ClusterRequestMetadata) (ClusterSubmitResult, error) {
	actualAck := metadata.AckPolicy
	if actualAck == 0 {
		actualAck = AckVisible
	}
	var sections []iwire.Section
	switch decoded.CommandID {
	case iwire.CommandCreateCollection:
		meta, err := metadataSection(decoded.Sections, iwire.SectionCollectionMeta)
		if err != nil {
			return ClusterSubmitResult{}, err
		}
		sections = []iwire.Section{{ID: iwire.SectionCollectionMeta, Bytes: bytes.Clone(meta)}}
	case iwire.CommandInsertBatch:
		rawIDs, err := metadataSection(decoded.Sections, iwire.SectionDocumentIDs)
		if err != nil {
			return ClusterSubmitResult{}, err
		}
		ids, err := iwire.DecodeByteVectorItems(rawIDs, iwire.Limits{})
		if err != nil {
			return ClusterSubmitResult{}, err
		}
		if !metadata.OmitResultIDs {
			sections = append(sections, iwire.Section{ID: iwire.SectionDocumentIDs, Bytes: bytes.Clone(rawIDs)})
		}
		if !metadata.OmitResponseMeta {
			sections = append(sections, ackMetaCountsVersion(actualAck, 0, true, responseMetaCount{key: "inserted_count", value: len(ids)}))
		}
	case iwire.CommandReplaceBatch, iwire.CommandUpdateBSONSet:
		rawIDs, err := metadataSection(decoded.Sections, iwire.SectionDocumentIDs)
		if err != nil {
			return ClusterSubmitResult{}, err
		}
		ids, err := iwire.DecodeByteVectorItems(rawIDs, iwire.Limits{})
		if err != nil {
			return ClusterSubmitResult{}, err
		}
		sections = append(sections, ackMetaCountsVersion(actualAck, 0, true,
			responseMetaCount{key: "matched_count", value: len(ids)},
			responseMetaCount{key: "modified_count", value: len(ids)},
		))
	case iwire.CommandDeleteBatch:
		rawIDs, err := metadataSection(decoded.Sections, iwire.SectionDocumentIDs)
		if err != nil {
			return ClusterSubmitResult{}, err
		}
		ids, err := iwire.DecodeByteVectorItems(rawIDs, iwire.Limits{})
		if err != nil {
			return ClusterSubmitResult{}, err
		}
		sections = append(sections, ackMetaCountsVersion(actualAck, 0, true, responseMetaCount{key: "deleted_count", value: len(ids)}))
	default:
		return ClusterSubmitResult{}, protocolError(iwire.ErrUnsupportedFeature, "fake submitter does not support command %d", decoded.CommandID)
	}
	return ClusterSubmitResult{
		ActualAck:            actualAck,
		CommittedRecoverable: actualAck == iwire.AckRaftCommitted,
		CommittedApplied:     true,
		ResponseSections:     sections,
	}, nil
}

func cloneClusterRequestMetadata(metadata ClusterRequestMetadata) ClusterRequestMetadata {
	metadata.TraceContext = bytes.Clone(metadata.TraceContext)
	metadata.ClusterRouteMembers = append([]string(nil), metadata.ClusterRouteMembers...)
	return metadata
}

func TestClusterRouteErrorMetadataRoundTripAndRedaction(t *testing.T) {
	orig := ClusterRouteErrorMetadata{
		Class:         "remote_owner_redirect",
		Database:      "sales db",
		Catalog:       "default",
		Collection:    "orders",
		Shape:         string(ClusterRouteShapeToken),
		GroupID:       "group-z",
		Members:       []string{"node z", "node-y"},
		LeaderHint:    "node z",
		PlacementMode: clusterPlacementModeRing,
		RouteKey:      clusterRouteKeyDocumentID,
		TokenKnown:    true,
		Token:         42,
		PartitionID:   "p9",
		LocalGroupID:  "group-a",
	}
	fields := clusterRouteErrorMetadataFields(orig)
	if strings.Contains(fields, "sales") || strings.Contains(fields, "orders") {
		t.Fatalf("namespace leaked in route error fields: %s", fields)
	}
	wireErr := &WireError{Code: iwire.ErrReadOnly, Message: "redirect; " + fields}
	got, ok := ClusterRouteErrorMetadataOf(wireErr)
	if !ok {
		t.Fatalf("ClusterRouteErrorMetadataOf failed for %q", wireErr.Message)
	}
	if got.Class != orig.Class || got.GroupID != orig.GroupID || got.LeaderHint != orig.LeaderHint || got.Token != orig.Token || got.PartitionID != orig.PartitionID || got.Database != "" || got.Collection != "" {
		t.Fatalf("parsed metadata mismatch: %+v", got)
	}
	if len(got.Members) != 2 || got.Members[0] != "node z" || got.Members[1] != "node-y" {
		t.Fatalf("members mismatch: %v", got.Members)
	}
	// Non-ReadOnly errors must be ignored.
	if _, ok := ClusterRouteErrorMetadataOf(&WireError{Code: iwire.ErrInternal, Message: wireErr.Message}); ok {
		t.Fatal("non-ReadOnly WireError should not parse route metadata")
	}
}

func TestClusterAdmissionAndRoutePreflight(t *testing.T) {
	ctx := context.Background()

	// Missing admission provider fails closed.
	if err := AdmitClusterMutation(ctx, noAdmissionClusterSubmitter{}); err == nil {
		t.Fatal("expected missing ClusterAdmissionProvider to fail closed")
	}

	// Follower admission rejects with leader_hint.
	follower := &fakeClusterSubmitter{status: ClusterFollowerAdmission("node-b", "not leader")}
	err := AdmitClusterMutation(ctx, follower)
	if code, ok := iwire.ErrorCodeOf(err); !ok || code != iwire.ErrReadOnly || !strings.Contains(err.Error(), "leader_hint=node-b") {
		t.Fatalf("follower admission err = %v", err)
	}

	// Unavailable admission rejects with ErrDurabilityUnavailable.
	unavail := &fakeClusterSubmitter{status: ClusterUnavailableAdmission("quorum lost")}
	err = AdmitClusterMutation(ctx, unavail)
	if code, ok := iwire.ErrorCodeOf(err); !ok || code != iwire.ErrDurabilityUnavailable {
		t.Fatalf("unavailable admission err = %v", err)
	}

	// Leader admission succeeds.
	leader := &fakeClusterSubmitter{status: ClusterLeaderAdmission()}
	if err := AdmitClusterMutation(ctx, leader); err != nil {
		t.Fatalf("leader admission: %v", err)
	}

	// Collection route preflight populates metadata cleanly.
	routed := &routedFakeClusterSubmitter{
		fakeClusterSubmitter: leader,
		provider: &staticClusterRouteProvider{
			target: ClusterRouteTarget{
				GroupID:       "group-a",
				Members:       []string{"node-a", "node-b"},
				LeaderHint:    "node-a",
				PlacementMode: clusterPlacementModeCollection,
				Shape:         ClusterRouteShapeCollection,
			},
		},
	}
	req := ClusterRouteRequest{
		Database:   "app",
		Catalog:    "default",
		Collection: "users",
		Shape:      ClusterRouteShapeCollection,
	}
	target, ok, err := PreflightClusterRoute(ctx, routed, req)
	if err != nil || !ok || target.GroupID != "group-a" {
		t.Fatalf("PreflightClusterRoute(collection) = (%+v, %v, %v)", target, ok, err)
	}

	// Query route shape must fail closed.
	if _, _, err := PreflightClusterRoute(ctx, routed, ClusterRouteRequest{
		Database: "app", Catalog: "default", Collection: "users", Shape: ClusterRouteShapeQuery,
	}); err == nil {
		t.Fatal("expected query route shape to fail closed")
	}
}

func TestClusterSubmitterCreateAndInsertEndToEnd(t *testing.T) {
	ctx := context.Background()
	submitter := &confirmingVectorPartitionClusterSubmitterV1{
		fakeClusterSubmitter: &fakeClusterSubmitter{status: ClusterLeaderAdmission()},
	}
	server := NewServer(ServerOptions{ClusterSubmitter: submitter})
	defer server.Close()
	client, cleanup, err := NewInProcessClient(ctx, server)
	if err != nil {
		t.Fatalf("NewInProcessClient: %v", err)
	}
	defer cleanup()
	if err := client.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}

	createCtx := WithExpectedCatalogVersion(WithIdempotencyKey(ctx, []byte("test-key/create")), 1)
	if _, err := client.CreateCollection(createCtx, collections.CollectionMeta{
		Name:    "docs",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	insertCtx := WithExpectedCatalogVersion(WithIdempotencyKey(ctx, []byte("test-key/insert")), 1)
	ids, err := client.InsertBatch(insertCtx, "docs", collections.DocumentFormatJSON, [][]byte{[]byte("id-1")}, [][]byte{[]byte(`{"x":1}`)}, AckVisible)
	if err != nil || len(ids) != 1 || string(ids[0]) != "id-1" {
		t.Fatalf("InsertBatch = (%v, %v)", ids, err)
	}

	calls := submitter.snapshot()
	if len(calls) != 2 {
		t.Fatalf("submitter calls = %d, want 2", len(calls))
	}
	if len(submitter.confirmations) != 2 {
		t.Fatalf("vector partition confirmations = %d, want 2", len(submitter.confirmations))
	}

	// Verify reserved NoIdempotencyTokenV1 is rejected by ValidateClusterCommandEntryV1.
	badCtx := WithExpectedCatalogVersion(WithIdempotencyKey(ctx, []byte(replication.NoIdempotencyTokenV1)), 1)
	if _, err := client.InsertBatch(badCtx, "docs", collections.DocumentFormatJSON, [][]byte{[]byte("id-2")}, [][]byte{[]byte(`{"x":2}`)}, AckVisible); err == nil {
		t.Fatal("expected reserved NoIdempotencyTokenV1 to fail")
	}
}
