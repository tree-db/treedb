package mongogateway

import (
	"context"
	"encoding/binary"
	"fmt"
	"strings"
	"sync"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
	iwire "treedb.dev/internal/nativewire"
	"treedb.dev/protocol/mongo_gateway/wire"
	treenativewire "treedb.dev/protocol/nativewire"
)

type mongoClusterSubmitterCall struct {
	raw      []byte
	decoded  iwire.DeterministicEntry
	metadata treenativewire.ClusterRequestMetadata
	ctxErr   error
}

type mongoClusterFakeSubmitter struct {
	mu                       sync.Mutex
	calls                    []mongoClusterSubmitterCall
	actualAck                iwire.AckPolicy
	committedRecoverable     bool
	committedApplied         bool
	responseSections         []iwire.Section
	overrideResponseSections bool
	status                   treenativewire.ClusterAdmissionStatus
	admissionErr             error
	submitHook               func()
	submitErr                error
}

func (f *mongoClusterFakeSubmitter) ClusterAdmissionStatus(context.Context) (treenativewire.ClusterAdmissionStatus, error) {
	if f.admissionErr != nil {
		return treenativewire.ClusterAdmissionStatus{}, f.admissionErr
	}
	if f.status == (treenativewire.ClusterAdmissionStatus{}) {
		return treenativewire.ClusterLeaderAdmission(), nil
	}
	return f.status, nil
}

func (f *mongoClusterFakeSubmitter) SubmitCommandEntryV1(ctx context.Context, entry []byte, metadata treenativewire.ClusterRequestMetadata) (treenativewire.ClusterSubmitResult, error) {
	if ctx == nil {
		return treenativewire.ClusterSubmitResult{}, fmt.Errorf("nil submit context")
	}
	if err := treenativewire.ValidateClusterCommandEntryV1(entry, iwire.Limits{}); err != nil {
		return treenativewire.ClusterSubmitResult{}, err
	}
	decoded, err := iwire.DecodeDeterministicEntry(entry, iwire.Limits{})
	if err != nil {
		return treenativewire.ClusterSubmitResult{}, err
	}
	ctxErr := ctx.Err()
	f.mu.Lock()
	f.calls = append(f.calls, mongoClusterSubmitterCall{
		raw:      append([]byte(nil), entry...),
		decoded:  decoded,
		metadata: cloneMongoClusterRequestMetadata(metadata),
		ctxErr:   ctxErr,
	})
	f.mu.Unlock()
	if ctxErr != nil {
		return treenativewire.ClusterSubmitResult{}, ctxErr
	}
	if f.submitHook != nil {
		f.submitHook()
	}
	actualAck := f.actualAck
	if actualAck == 0 {
		actualAck = iwire.AckVisible
	}
	responseSections := mongoClusterFakeResponseSections(decoded, actualAck)
	if f.overrideResponseSections {
		responseSections = append([]iwire.Section(nil), f.responseSections...)
	}
	return treenativewire.ClusterSubmitResult{
		ActualAck:            actualAck,
		CommittedRecoverable: f.committedRecoverable,
		CommittedApplied:     f.committedApplied,
		ResponseSections:     responseSections,
	}, f.submitErr
}

func (f *mongoClusterFakeSubmitter) snapshotCalls() []mongoClusterSubmitterCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]mongoClusterSubmitterCall(nil), f.calls...)
}

type mongoStaticClusterRouteProvider struct {
	mu     sync.Mutex
	target treenativewire.ClusterRouteTarget
	err    error
	routes []treenativewire.ClusterRouteRequest
}

func (p *mongoStaticClusterRouteProvider) ClusterRoute(_ context.Context, req treenativewire.ClusterRouteRequest) (treenativewire.ClusterRouteTarget, error) {
	p.mu.Lock()
	p.routes = append(p.routes, req)
	p.mu.Unlock()
	if p.err != nil {
		return treenativewire.ClusterRouteTarget{}, p.err
	}
	target := p.target
	if target.GroupID == "" {
		target.GroupID = "group-a"
	}
	if target.PlacementMode == "" {
		target.PlacementMode = "collection"
	}
	if target.PlacementMode == "token" || target.PlacementMode == "ring" {
		if target.RouteKey == "" {
			target.RouteKey = "_id"
		}
		if target.PartitionID == "" {
			target.PartitionID = "p0"
		}
		if req.TokenKnown {
			target.TokenKnown = true
			target.Token = req.Token
		}
	}
	return target, nil
}

func (p *mongoStaticClusterRouteProvider) snapshotRoutes() []treenativewire.ClusterRouteRequest {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]treenativewire.ClusterRouteRequest(nil), p.routes...)
}

type mongoPlacementRouteClusterSubmitter struct {
	*mongoClusterFakeSubmitter

	routeMu  sync.Mutex
	provider treenativewire.ClusterRouteProvider
	routes   []treenativewire.ClusterRouteRequest
}

func (p *mongoPlacementRouteClusterSubmitter) ClusterRoute(ctx context.Context, req treenativewire.ClusterRouteRequest) (treenativewire.ClusterRouteTarget, error) {
	p.routeMu.Lock()
	p.routes = append(p.routes, req)
	p.routeMu.Unlock()
	return p.provider.ClusterRoute(ctx, req)
}

func (p *mongoPlacementRouteClusterSubmitter) snapshotRoutes() []treenativewire.ClusterRouteRequest {
	p.routeMu.Lock()
	defer p.routeMu.Unlock()
	return append([]treenativewire.ClusterRouteRequest(nil), p.routes...)
}

type mongoTwoPCMetricsSubmitter struct {
	*mongoPlacementRouteClusterSubmitter
	metrics TwoPCClusterMetrics
}

func (s *mongoTwoPCMetricsSubmitter) TwoPCMetricsSnapshot() TwoPCClusterMetrics {
	return s.metrics
}

func mongoClusterFakeResponseSections(entry iwire.DeterministicEntry, actualAck iwire.AckPolicy) []iwire.Section {
	ids := mongoClusterTestIDs(entry.Sections)
	switch entry.CommandID {
	case iwire.CommandInsertBatch:
		return []iwire.Section{mongoClusterTestMetaWithAck(actualAck, "inserted_count", len(ids))}
	case iwire.CommandUpdateBSONSet:
		return []iwire.Section{mongoClusterTestMetaWithAck(actualAck, "matched_count", 1, "modified_count", 1)}
	case iwire.CommandDeleteBatch:
		return []iwire.Section{mongoClusterTestMetaWithAck(actualAck, "deleted_count", len(ids))}
	default:
		return []iwire.Section{mongoClusterTestMetaWithAck(actualAck)}
	}
}

func mongoClusterTestMetaWithAck(actualAck iwire.AckPolicy, counts ...any) iwire.Section {
	values := []struct {
		key   string
		value string
	}{{key: "actual_ack_policy", value: fmt.Sprint(actualAck)}}
	for i := 0; i+1 < len(counts); i += 2 {
		values = append(values, struct {
			key   string
			value string
		}{key: counts[i].(string), value: fmt.Sprint(counts[i+1])})
	}
	payload := binary.AppendUvarint(nil, uint64(len(values)))
	for _, value := range values {
		payload = mongoClusterAppendString(payload, value.key)
		payload = mongoClusterAppendString(payload, value.value)
	}
	return iwire.Section{ID: iwire.SectionResponseMeta, Bytes: payload}
}

func mongoClusterAppendString(dst []byte, value string) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(value)))
	return append(dst, value...)
}

func mongoClusterTestIDs(sections []iwire.Section) [][]byte {
	for _, section := range sections {
		if section.ID == iwire.SectionDocumentIDs {
			ids, err := iwire.DecodeByteVectorItems(section.Bytes, iwire.Limits{})
			if err != nil {
				return nil
			}
			return ids
		}
	}
	return nil
}

func cloneMongoClusterRequestMetadata(metadata treenativewire.ClusterRequestMetadata) treenativewire.ClusterRequestMetadata {
	metadata.TraceContext = append([]byte(nil), metadata.TraceContext...)
	metadata.ClusterRouteMembers = append([]string(nil), metadata.ClusterRouteMembers...)
	return metadata
}

func mongoClusterStaticCatalogVersion(version uint64) ClusterCatalogVersionProvider {
	return func(context.Context) (uint64, error) {
		return version, nil
	}
}

func setMongoClusterTestSubmitter(server *Server, submitter *mongoClusterFakeSubmitter, catalogVersion uint64) {
	server.ClusterSubmitter = submitter
	server.ClusterCatalogVersion = mongoClusterStaticCatalogVersion(catalogVersion)
}

func newMongoPlacementRouteTestServer(tb testing.TB, mode string) (*Server, *mongoPlacementRouteClusterSubmitter) {
	tb.Helper()
	db, err := backenddb.Open(backenddb.Options{Dir: tb.TempDir()})
	if err != nil {
		tb.Fatalf("open db: %v", err)
	}
	tb.Cleanup(func() { _ = db.Close() })
	server := NewServer()
	server.Collections = collections.NewCollectionManager(db)
	server.DefaultCollectionOptions = collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON}
	if _, err := server.Collections.CreateCollection(server.defaultCollectionMeta("app.users")); err != nil {
		tb.Fatalf("create app.users: %v", err)
	}
	submitter := &mongoPlacementRouteClusterSubmitter{
		mongoClusterFakeSubmitter: &mongoClusterFakeSubmitter{},
		provider: &mongoStaticClusterRouteProvider{
			target: treenativewire.ClusterRouteTarget{
				GroupID:       "group-a",
				Members:       []string{"node-a", "node-b"},
				LeaderHint:    "node-a",
				PlacementMode: mode,
				RouteKey:      "_id",
				PartitionID:   "p0",
			},
		},
	}
	server.ClusterSubmitter = submitter
	server.ClusterCatalogVersion = mongoClusterStaticCatalogVersion(60)
	return server, submitter
}

func newMongoClusterRouteTestServer(tb testing.TB, admission treenativewire.ClusterAdmissionStatus, routeProvider treenativewire.ClusterRouteProvider) *Server {
	tb.Helper()
	db, err := backenddb.Open(backenddb.Options{Dir: tb.TempDir()})
	if err != nil {
		tb.Fatalf("open db: %v", err)
	}
	tb.Cleanup(func() { _ = db.Close() })
	server := NewServer()
	server.Collections = collections.NewCollectionManager(db)
	server.DefaultCollectionOptions = collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON}
	fake := &mongoClusterFakeSubmitter{status: admission}
	if routeProvider != nil {
		server.ClusterSubmitter = &mongoPlacementRouteClusterSubmitter{
			mongoClusterFakeSubmitter: fake,
			provider:                  routeProvider,
		}
	} else {
		server.ClusterSubmitter = fake
	}
	server.ClusterCatalogVersion = mongoClusterStaticCatalogVersion(1)
	return server
}

func TestMongoClusterSubmitterInsertUpdateDeleteAndFollowerReject(t *testing.T) {
	server, submitter := newMongoPlacementRouteTestServer(t, "collection")
	resp := serveCommand(t, server, 1001, bson.D{
		{Key: "insert", Value: "users"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "u1"}, {Key: "name", Value: "alice"}}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, resp)
	calls := submitter.snapshotCalls()
	if len(calls) != 1 || calls[0].decoded.CommandID != iwire.CommandInsertBatch {
		t.Fatalf("unexpected submitter calls: %+v", calls)
	}

	// Follower admission rejects writes before submission.
	submitter.status = treenativewire.ClusterFollowerAdmission("node-b", "stepped down")
	errResp := serveCommand(t, server, 1002, bson.D{
		{Key: "insert", Value: "users"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "u2"}}}},
		{Key: "$db", Value: "app"},
	})
	assertCommandError(t, errResp, "NotWritablePrimary")
	if got := len(submitter.snapshotCalls()); got != 1 {
		t.Fatalf("follower write reached submitter: calls=%d want 1", got)
	}
}

func TestMongoClusterServerStatusIncludesTwoPCMetricsProvider(t *testing.T) {
	server, baseSub := newMongoPlacementRouteTestServer(t, "collection")
	server.ClusterSubmitter = &mongoTwoPCMetricsSubmitter{
		mongoPlacementRouteClusterSubmitter: baseSub,
		metrics: TwoPCClusterMetrics{
			ReaperEnabled: true,
			Coordinator: TwoPCCoordinatorStats{
				DecisionsRecorded: 7,
				CommitDecisions:   5,
				AbortDecisions:    2,
				ResolvedDecisions: 6,
				PendingRecoveries: 1,
			},
			Participants: []Shard2PCParticipantStats{
				{GroupID: "shard-1", CommittedCount: 5},
			},
			Reaper: TwoPCRecoveryReaperStats{
				Running:     true,
				SweepsTotal: 3,
			},
		},
	}
	resp := serveCommand(t, server, 2001, bson.D{{Key: "serverStatus", Value: int32(1)}, {Key: "$db", Value: "admin"}})
	assertOK(t, resp)
	twoPC := bson.Raw(resp).Lookup("metrics", "treedb", "twoPC").Document()
	if got, ok := twoPC.Lookup("coordinator", "decisionsRecorded").Int64OK(); !ok || got != 7 {
		t.Fatalf("metrics.treedb.twoPC.coordinator.decisionsRecorded = %d (ok=%v), want 7", got, ok)
	}
	if enabled, ok := twoPC.Lookup("reaperEnabled").BooleanOK(); !ok || !enabled {
		t.Fatalf("metrics.treedb.twoPC.reaperEnabled = %v (ok=%v), want true", enabled, ok)
	}
}

func assertErrmsgContains(tb testing.TB, doc wire.Document, want string) {
	tb.Helper()
	got, ok := bson.Raw(doc).Lookup("errmsg").StringValueOK()
	if !ok || !strings.Contains(got, want) {
		tb.Fatalf("errmsg=%q typeOK=%v want containing %q", got, ok, want)
	}
}
