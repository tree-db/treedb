package nativewire_test

import (
	"context"
	"encoding/json"
	"sync"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	treedb "treedb.dev"
	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/protocol/nativewire"
)

type applyingClusterSubmitter struct {
	t        *testing.T
	mu       sync.Mutex
	mgr      *collections.CollectionManager
	entries  [][]byte
	metadata []nativewire.ClusterRequestMetadata
}

func (a *applyingClusterSubmitter) ClusterAdmissionStatus(context.Context) (nativewire.ClusterAdmissionStatus, error) {
	return nativewire.ClusterLeaderAdmission(), nil
}

func (a *applyingClusterSubmitter) SubmitCommandEntryV1(ctx context.Context, entry []byte, metadata nativewire.ClusterRequestMetadata) (nativewire.ClusterSubmitResult, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, err := nativewire.InspectClusterCommandEntryV1(entry); err != nil {
		return nativewire.ClusterSubmitResult{}, err
	}
	a.entries = append(a.entries, append([]byte(nil), entry...))
	a.metadata = append(a.metadata, metadata)
	res, err := nativewire.ApplyClusterCommandEntryV1(ctx, a.mgr, entry, metadata)
	if err != nil {
		if a.t != nil {
			a.t.Logf("ApplyClusterCommandEntryV1 err: %v", err)
		}
		return nativewire.ClusterSubmitResult{}, err
	}
	// Round-trip through Encode/DecodeClusterSubmitResultV1 to verify wire codec.
	encoded, err := nativewire.EncodeClusterSubmitResultV1(res)
	if err != nil {
		if a.t != nil {
			a.t.Logf("EncodeClusterSubmitResultV1 err: %v", err)
		}
		return nativewire.ClusterSubmitResult{}, err
	}
	dec, err := nativewire.DecodeClusterSubmitResultV1(encoded)
	if err != nil && a.t != nil {
		a.t.Logf("DecodeClusterSubmitResultV1 err: %v", err)
	}
	return dec, err
}

func openTestCollectionManager(t *testing.T) (*collections.CollectionManager, *backenddb.DB) {
	t.Helper()
	opts := treedb.OptionsForEmbedded(treedb.ProfileFast, t.TempDir())
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	t.Cleanup(func() { _ = cleanup() })
	return collections.NewCollectionManager(backend), backend
}

func TestApplyClusterCommandEntryV1_PublicReplayParityAcrossReplicas(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	primaryMgr, primaryBackend := openTestCollectionManager(t)
	followerMgr, _ := openTestCollectionManager(t)

	submitter := &applyingClusterSubmitter{t: t, mgr: primaryMgr}
	srv := nativewire.NewServer(nativewire.ServerOptions{
		Collections:      primaryMgr,
		Backend:          primaryBackend,
		ClusterSubmitter: submitter,
	})
	defer func() { _ = srv.Close() }()

	client, cleanup, err := nativewire.NewInProcessClient(ctx, srv)
	if err != nil {
		t.Fatalf("NewInProcessClient: %v", err)
	}
	defer cleanup()
	if err := client.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}

	// 1. CreateCollection (BSON) through ClusterSubmitter + AckRaftCommitted.
	createCtx := nativewire.WithExpectedCatalogVersion(nativewire.WithIdempotencyKey(ctx, []byte("idem/create-users")), 1)
	if _, err := client.CreateCollection(createCtx, collections.CollectionMeta{
		Name:    "users",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	// 2. InsertBatch (BSON) with AckRaftCommitted.
	doc1, err := bson.Marshal(bson.D{{Key: "_id", Value: "u1"}, {Key: "name", Value: "alice"}, {Key: "balance", Value: int64(100)}})
	if err != nil {
		t.Fatalf("marshal doc1: %v", err)
	}
	doc2, err := bson.Marshal(bson.D{{Key: "_id", Value: "u2"}, {Key: "name", Value: "bob"}, {Key: "balance", Value: int64(200)}})
	if err != nil {
		t.Fatalf("marshal doc2: %v", err)
	}
	insertCtx := nativewire.WithExpectedCatalogVersion(nativewire.WithIdempotencyKey(ctx, []byte("idem/insert-users")), 1)
	ids, err := client.InsertBatch(insertCtx, "users", collections.DocumentFormatBSON, [][]byte{[]byte("u1"), []byte("u2")}, [][]byte{doc1, doc2}, nativewire.AckRaftCommitted)
	if err != nil || len(ids) != 2 {
		t.Fatalf("InsertBatch: ids=%v err=%v", ids, err)
	}

	// 3. ReplaceBatch on u1.
	doc1Replaced, err := bson.Marshal(bson.D{{Key: "_id", Value: "u1"}, {Key: "name", Value: "alice-v2"}, {Key: "balance", Value: int64(150)}})
	if err != nil {
		t.Fatalf("marshal doc1Replaced: %v", err)
	}
	replaceCtx := nativewire.WithExpectedCatalogVersion(nativewire.WithIdempotencyKey(ctx, []byte("idem/replace-u1")), 1)
	matched, modified, err := client.ReplaceBatch(replaceCtx, "users", collections.DocumentFormatBSON, [][]byte{[]byte("u1")}, [][]byte{doc1Replaced}, nativewire.AckRaftCommitted)
	if err != nil || matched != 1 || modified != 1 {
		t.Fatalf("ReplaceBatch: matched=%d modified=%d err=%v", matched, modified, err)
	}

	// 4. UpdateBSONSet on u2.
	valType, valBytes, err := bson.MarshalValue(int64(275))
	if err != nil {
		t.Fatalf("MarshalValue: %v", err)
	}
	updateCtx := nativewire.WithExpectedCatalogVersion(nativewire.WithIdempotencyKey(ctx, []byte("idem/update-u2")), 1)
	uMatched, uModified, err := client.UpdateBSONSet(updateCtx, "users", []byte("u2"), []collections.BSONSetField{
		{Key: "balance", Value: bson.RawValue{Type: valType, Value: valBytes}},
	}, nativewire.AckRaftCommitted)
	if err != nil || uMatched != 1 || uModified != 1 {
		t.Fatalf("UpdateBSONSet: matched=%d modified=%d err=%v", uMatched, uModified, err)
	}

	// 5. DeleteBatch on u1.
	deleteCtx := nativewire.WithExpectedCatalogVersion(nativewire.WithIdempotencyKey(ctx, []byte("idem/delete-u1")), 1)
	deleted, err := client.DeleteBatch(deleteCtx, "users", [][]byte{[]byte("u1")}, nativewire.AckRaftCommitted)
	if err != nil || deleted != 1 {
		t.Fatalf("DeleteBatch: deleted=%d err=%v", deleted, err)
	}

	// Replay every captured deterministic CommandEntryV1 onto an independent
	// follower CollectionManager and assert bit-identical collection state.
	if len(submitter.entries) != 5 {
		t.Fatalf("captured entries = %d, want 5", len(submitter.entries))
	}
	for i, rawEntry := range submitter.entries {
		meta, err := nativewire.InspectClusterCommandEntryV1(rawEntry)
		if err != nil {
			t.Fatalf("InspectClusterCommandEntryV1[%d]: %v", i, err)
		}
		if meta.Collection != "users" || meta.IdempotencyKey == "" {
			t.Fatalf("InspectClusterCommandEntryV1[%d] unexpected meta: %+v", i, meta)
		}
		if _, err := nativewire.ApplyClusterCommandEntryV1(ctx, followerMgr, rawEntry, submitter.metadata[i]); err != nil {
			t.Fatalf("follower ApplyClusterCommandEntryV1[%d]: %v", i, err)
		}
	}

	pCol, err := primaryMgr.OpenCollection("users")
	if err != nil {
		t.Fatalf("primary OpenCollection: %v", err)
	}
	fCol, err := followerMgr.OpenCollection("users")
	if err != nil {
		t.Fatalf("follower OpenCollection: %v", err)
	}
	if doc, err := fCol.Get([]byte("u1")); err != nil || doc != nil {
		t.Fatalf("expected u1 deleted on follower, got doc=%q err=%v", doc, err)
	}
	pDoc, err := pCol.Get([]byte("u2"))
	if err != nil {
		t.Fatalf("primary Get(u2): %v", err)
	}
	fDoc, err := fCol.Get([]byte("u2"))
	if err != nil {
		t.Fatalf("follower Get(u2): %v", err)
	}
	if string(pDoc) != string(fDoc) {
		t.Fatalf("replica state diverged: primary=%x follower=%x", pDoc, fDoc)
	}

	// Also verify JSON collection round-trip cleanly.
	jCreateCtx := nativewire.WithExpectedCatalogVersion(nativewire.WithIdempotencyKey(ctx, []byte("idem/create-events")), 1)
	if _, err := client.CreateCollection(jCreateCtx, collections.CollectionMeta{
		Name:    "events",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection(events): %v", err)
	}
	jPayload, _ := json.Marshal(map[string]any{"kind": "signup", "n": 7})
	jInsertCtx := nativewire.WithExpectedCatalogVersion(nativewire.WithIdempotencyKey(ctx, []byte("idem/insert-events")), 1)
	if _, err := client.InsertBatch(jInsertCtx, "events", collections.DocumentFormatJSON, [][]byte{[]byte("e1")}, [][]byte{jPayload}, nativewire.AckVisible); err != nil {
		t.Fatalf("InsertBatch(events): %v", err)
	}
	for i := 5; i < len(submitter.entries); i++ {
		if _, err := nativewire.ApplyClusterCommandEntryV1(ctx, followerMgr, submitter.entries[i], submitter.metadata[i]); err != nil {
			t.Fatalf("follower JSON ApplyClusterCommandEntryV1[%d]: %v", i, err)
		}
	}
	fEvents, err := followerMgr.OpenCollection("events")
	if err != nil {
		t.Fatalf("follower OpenCollection(events): %v", err)
	}
	gotEvent, err := fEvents.Get([]byte("e1"))
	if err != nil || string(gotEvent) != string(jPayload) {
		t.Fatalf("follower event mismatch: got=(%q, %v) want=%q", gotEvent, err, jPayload)
	}

	// Verify OmitResultIDs / OmitResponseMeta shaping on ApplyClusterCommandEntryV1.
	shapedMeta := submitter.metadata[6]
	shapedMeta.OmitResultIDs = true
	shapedMeta.OmitResponseMeta = true
	omitMgr, _ := openTestCollectionManager(t)
	if _, err := nativewire.ApplyClusterCommandEntryV1(ctx, omitMgr, submitter.entries[5], submitter.metadata[5]); err != nil {
		t.Fatalf("omitMgr create: %v", err)
	}
	shapedRes, err := nativewire.ApplyClusterCommandEntryV1(ctx, omitMgr, submitter.entries[6], shapedMeta)
	if err != nil {
		t.Fatalf("omitMgr insert: %v", err)
	}
	if len(shapedRes.ResponseSections) != 0 {
		t.Fatalf("expected 0 response sections when OmitResultIDs && OmitResponseMeta, got %d", len(shapedRes.ResponseSections))
	}

	// Verify upfront AckPolicy validation on CommandCreateCollection fails closed
	// WITHOUT mutating CollectionManager (neither AckSynced nor invalid policies).
	strictMgr, _ := openTestCollectionManager(t)
	for _, badAck := range []nativewire.AckPolicy{nativewire.AckSynced, nativewire.AckPolicy(99)} {
		meta := submitter.metadata[0]
		meta.AckPolicy = badAck
		if _, err := nativewire.ApplyClusterCommandEntryV1(ctx, strictMgr, submitter.entries[0], meta); err == nil {
			t.Fatalf("expected CommandCreateCollection with ack=%d to fail closed", badAck)
		}
		if cols, err := strictMgr.ListCollections(); err != nil || len(cols) != 0 {
			t.Fatalf("failed CommandCreateCollection mutated CollectionManager: cols=%v err=%v", cols, err)
		}
	}

	// Verify canceled context and nil CollectionManager fail closed.
	canceledCtx, cancelNow := context.WithCancel(ctx)
	cancelNow()
	if _, err := nativewire.ApplyClusterCommandEntryV1(canceledCtx, strictMgr, submitter.entries[0], submitter.metadata[0]); err == nil {
		t.Fatalf("expected canceled ctx to fail")
	}
	if _, err := nativewire.ApplyClusterCommandEntryV1(ctx, nil, submitter.entries[0], submitter.metadata[0]); err == nil {
		t.Fatalf("expected nil CollectionManager to fail")
	}

	// Verify Encode/DecodeClusterSubmitResultV1 fail-closed validation.
	if _, err := nativewire.EncodeClusterSubmitResultV1(nativewire.ClusterSubmitResult{ActualAck: nativewire.AckPolicy(260)}); err == nil {
		t.Fatalf("expected >255 ActualAck to be rejected by EncodeClusterSubmitResultV1")
	}
	if _, err := nativewire.DecodeClusterSubmitResultV1([]byte("BAD!")); err == nil {
		t.Fatalf("expected bad magic to fail")
	}
	if _, err := nativewire.DecodeClusterSubmitResultV1([]byte{'T', 'C', 'R', '1', 0x80, byte(nativewire.AckVisible), 0, 0}); err == nil {
		t.Fatalf("expected unknown flags byte to fail")
	}
	if _, err := nativewire.DecodeClusterSubmitResultV1([]byte{'T', 'C', 'R', '1', 0x00, 99, 0, 0}); err == nil {
		t.Fatalf("expected invalid ack policy byte to fail")
	}
	if _, err := nativewire.DecodeClusterSubmitResultV1([]byte{'T', 'C', 'R', '1', 0x00, byte(nativewire.AckVisible), 0, 2}); err == nil {
		t.Fatalf("expected section count mismatch to fail")
	}
	if _, err := nativewire.DecodeClusterSubmitResultV1(make([]byte, (64<<20)+1)); err == nil {
		t.Fatalf("expected >MaxFrameSize payload to fail")
	}
}
