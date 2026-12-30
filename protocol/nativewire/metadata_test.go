package nativewire

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"net"
	"reflect"
	"strings"
	"testing"
	"time"

	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
	iwire "treedb.dev/internal/nativewire"
)

func serveCollectionPipe(t *testing.T) (*Client, *collections.CollectionManager, *backenddb.DB) {
	t.Helper()
	return serveCollectionPipeWithOptions(t, ServerOptions{})
}

func serveCollectionPipeWithOptions(t *testing.T, opts ServerOptions) (*Client, *collections.CollectionManager, *backenddb.DB) {
	t.Helper()
	client, _, mgr, db := serveCollectionPipeWithServerAndOptions(t, opts)
	return client, mgr, db
}

func serveCollectionPipeWithServer(t *testing.T) (*Client, *Server, *collections.CollectionManager, *backenddb.DB) {
	t.Helper()
	return serveCollectionPipeWithServerAndOptions(t, ServerOptions{})
}

func serveCollectionPipeWithServerAndOptions(t *testing.T, opts ServerOptions) (*Client, *Server, *collections.CollectionManager, *backenddb.DB) {
	t.Helper()
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	mgr := collections.NewCollectionManager(db)
	opts.Collections = mgr
	opts.Backend = db
	server := NewServer(opts)
	t.Cleanup(func() { _ = server.Close() })
	client, _ := servePipe(t, server)
	t.Cleanup(func() { _ = db.Close() })
	return client, server, mgr, db
}

func serveCommandWALCollectionPipe(t *testing.T) (*Client, *collections.CollectionManager, *backenddb.DB) {
	t.Helper()
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir(), CommandWAL: true})
	if err != nil {
		t.Fatalf("open command WAL db: %v", err)
	}
	mgr := collections.NewCollectionManager(db)
	server := NewServer(ServerOptions{Collections: mgr, Backend: db})
	t.Cleanup(func() { _ = server.Close() })
	client, _ := servePipe(t, server)
	t.Cleanup(func() { _ = db.Close() })
	return client, mgr, db
}

func TestMetadataCommandsRoundTrip(t *testing.T) {
	client, mgr, _ := serveCollectionPipe(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}

	meta, err := client.CreateCollection(ctx, collections.CollectionMeta{
		Name: "users",
		Options: collections.CollectionOptions{
			DocumentFormat:        collections.DocumentFormatJSON,
			DataRootStoragePolicy: collections.RootStorageCompressed,
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	if meta.Name != "users" ||
		meta.Options.DataRootStoragePolicy != collections.RootStorageFast ||
		meta.Options.IndexStateStoragePolicy != collections.RootStorageFast {
		t.Fatalf("created meta=%+v", meta)
	}

	handle, err := client.OpenCollection(ctx, "users")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if handle == 0 {
		t.Fatal("zero collection handle")
	}
	if _, err := mgr.OpenCollection("users"); err != nil {
		t.Fatalf("direct OpenCollection: %v", err)
	}

	meta, err = client.CreateIndex(ctx, "users", collections.IndexDefinition{
		Name:      "email",
		Field:     "email",
		ValueType: collections.IndexValueString,
		Unique:    true,
	})
	if err != nil {
		t.Fatalf("CreateIndex: %v", err)
	}
	if len(meta.Indexes) != 1 || meta.Indexes[0].Name != "email" {
		t.Fatalf("indexes after create=%+v", meta.Indexes)
	}
	indexes, err := client.ListIndexes(ctx, "users")
	if err != nil {
		t.Fatalf("ListIndexes: %v", err)
	}
	if len(indexes) != 1 || indexes[0].Name != "email" || !indexes[0].Unique {
		t.Fatalf("indexes=%+v", indexes)
	}
	metas, err := client.ListCollections(ctx)
	if err != nil {
		t.Fatalf("ListCollections: %v", err)
	}
	if len(metas) != 1 || metas[0].Name != "users" {
		t.Fatalf("collections=%+v", metas)
	}
	meta, err = client.DropIndex(ctx, "users", "email")
	if err != nil {
		t.Fatalf("DropIndex: %v", err)
	}
	if len(meta.Indexes) != 0 {
		t.Fatalf("indexes after drop=%+v", meta.Indexes)
	}
	if err := client.CloseCollection(ctx, handle); err != nil {
		t.Fatalf("CloseCollection: %v", err)
	}
}

func TestMetadataCommandsPreserveVectorIndexes(t *testing.T) {
	client, _, _ := serveCollectionPipe(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}

	meta, err := client.CreateCollection(ctx, collections.CollectionMeta{
		Name: "docs",
		VectorIndexes: []collections.VectorIndexDefinition{{
			Name:           "embedding",
			Field:          "embedding",
			Metric:         collections.VectorMetricCosine,
			Dimensions:     64,
			M:              12,
			EfConstruction: 96,
			EfSearch:       48,
			Strategy:       collections.VectorIndexStrategyColumnGraph,
			QuantizedIndexes: []collections.QuantizedVectorIndexDefinition{{
				Name: "embedding.scalar_u8.fast",
			}},
		}},
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	if len(meta.VectorIndexes) != 1 {
		t.Fatalf("created vector indexes=%+v", meta.VectorIndexes)
	}
	got := meta.VectorIndexes[0]
	if got.Name != "embedding" || got.Field != "embedding" || got.Metric != collections.VectorMetricCosine || got.Dimensions != 64 || got.Encoding != collections.VectorIndexEncodingFloat32 || got.Strategy != collections.VectorIndexStrategyColumnGraph {
		t.Fatalf("created vector index=%+v", got)
	}
	if len(got.QuantizedIndexes) != 1 || got.QuantizedIndexes[0].Name != "embedding.scalar_u8.fast" || got.QuantizedIndexes[0].Codec != collections.QuantizedVectorCodecScalarU8 || got.QuantizedIndexes[0].Version != 1 {
		t.Fatalf("created quantized vector indexes=%+v", got.QuantizedIndexes)
	}

	metas, err := client.ListCollections(ctx)
	if err != nil {
		t.Fatalf("ListCollections: %v", err)
	}
	if len(metas) != 1 || len(metas[0].VectorIndexes) != 1 {
		t.Fatalf("listed collections=%+v", metas)
	}
	if !reflect.DeepEqual(metas[0].VectorIndexes[0], got) {
		t.Fatalf("listed vector index=%+v want %+v", metas[0].VectorIndexes[0], got)
	}
}

func TestMetadataCommandsPreserveScalarU8Calibration2842(t *testing.T) {
	client, _, _ := serveCollectionPipe(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}

	wantCalibration := &collections.ScalarU8CalibrationConfig{
		Mode:     collections.ScalarU8CalibrationModePerGranuleAlpha,
		Grouping: collections.ScalarU8CalibrationGroupingStorageLayoutGranule,
		AlphaPolicy: collections.ScalarU8AlphaPolicy{
			Name:        collections.ScalarU8AlphaPolicyAbsQuantile,
			QuantilePPM: collections.ScalarU8AlphaPolicyAbsQuantilePPM999,
		},
	}
	meta, err := client.CreateCollection(ctx, collections.CollectionMeta{
		Name: "docs",
		VectorIndexes: []collections.VectorIndexDefinition{{
			Name:       "embedding",
			Field:      "embedding",
			Metric:     collections.VectorMetricCosine,
			Dimensions: 64,
			Strategy:   collections.VectorIndexStrategyColumnGraph,
			QuantizedIndexes: []collections.QuantizedVectorIndexDefinition{{
				Name:                "embedding.scalar_u8.alpha",
				Codec:               collections.QuantizedVectorCodecScalarU8,
				ScalarU8Calibration: wantCalibration,
			}},
		}},
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	if len(meta.VectorIndexes) != 1 || len(meta.VectorIndexes[0].QuantizedIndexes) != 1 {
		t.Fatalf("created vector indexes=%+v", meta.VectorIndexes)
	}
	gotCalibration := meta.VectorIndexes[0].QuantizedIndexes[0].ScalarU8Calibration
	if !reflect.DeepEqual(gotCalibration, wantCalibration) {
		t.Fatalf("created scalar_u8 calibration=%+v want %+v", gotCalibration, wantCalibration)
	}
	metas, err := client.ListCollections(ctx)
	if err != nil {
		t.Fatalf("ListCollections: %v", err)
	}
	if len(metas) != 1 || len(metas[0].VectorIndexes) != 1 || len(metas[0].VectorIndexes[0].QuantizedIndexes) != 1 {
		t.Fatalf("listed collections=%+v", metas)
	}
	listedCalibration := metas[0].VectorIndexes[0].QuantizedIndexes[0].ScalarU8Calibration
	if !reflect.DeepEqual(listedCalibration, wantCalibration) {
		t.Fatalf("listed scalar_u8 calibration=%+v want %+v", listedCalibration, wantCalibration)
	}
}

func TestDecodeCollectionMetaRejectsInvalidScalarU8Calibration2842(t *testing.T) {
	base := collections.CollectionMeta{
		Name: "docs",
		VectorIndexes: []collections.VectorIndexDefinition{{
			Name:       "embedding",
			Field:      "embedding",
			Metric:     collections.VectorMetricCosine,
			Dimensions: 64,
			Strategy:   collections.VectorIndexStrategyColumnGraph,
		}},
	}
	tests := []struct {
		name string
		q    collections.QuantizedVectorIndexDefinition
		want string
	}{
		{
			name: "unsupported_mode",
			q: collections.QuantizedVectorIndexDefinition{
				Name:    "embedding.scalar_u8.bad",
				Codec:   collections.QuantizedVectorCodecScalarU8,
				Version: 1,
				ScalarU8Calibration: &collections.ScalarU8CalibrationConfig{
					Mode: "per_vector_alpha",
				},
			},
			want: "mode",
		},
		{
			name: "scalar_config_on_rabitq",
			q: collections.QuantizedVectorIndexDefinition{
				Name:    "embedding.rabitq.bad",
				Codec:   "rabitq_1bit",
				Version: 1,
				ScalarU8Calibration: &collections.ScalarU8CalibrationConfig{
					Mode: collections.ScalarU8CalibrationModeLegacy,
				},
			},
			want: "requires codec",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			meta := base
			meta.VectorIndexes = append([]collections.VectorIndexDefinition(nil), base.VectorIndexes...)
			meta.VectorIndexes[0].QuantizedIndexes = []collections.QuantizedVectorIndexDefinition{tt.q}
			_, err := decodeCollectionMeta(mustEncodeCollectionMeta(meta))
			if nativeCodeOf(err) != iwire.ErrInvalidCommand || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("decodeCollectionMeta err=%v code=%d want invalid command containing %q", err, nativeCodeOf(err), tt.want)
			}
		})
	}
}

func TestMetadataHandleRefWorksForListIndexes(t *testing.T) {
	client, _, _ := serveCollectionPipe(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}
	if _, err := client.CreateCollection(ctx, collections.CollectionMeta{Name: "users"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	handle, err := client.OpenCollection(ctx, "users")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	sections, err := client.commandSections(ctx, iwire.CommandListIndexes, collectionHandleRef(handle))
	if err != nil {
		t.Fatalf("ListIndexes by handle: %v", err)
	}
	indexes, err := firstIndexVectorFromResponse(sections, client.limits)
	if err != nil {
		t.Fatalf("decode indexes: %v", err)
	}
	if len(indexes) != 0 {
		t.Fatalf("indexes=%+v want none", indexes)
	}
}

func TestMetadataDuplicateIndexReturnsInvalidCommand(t *testing.T) {
	client, _, _ := serveCollectionPipe(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}
	if _, err := client.CreateCollection(ctx, collections.CollectionMeta{Name: "users"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	def := collections.IndexDefinition{Name: "email", Field: "email", ValueType: collections.IndexValueString}
	if _, err := client.CreateIndex(ctx, "users", def); err != nil {
		t.Fatalf("CreateIndex first: %v", err)
	}
	if _, err := client.CreateIndex(ctx, "users", def); !isRemoteError(err, iwire.ErrInvalidCommand) {
		t.Fatalf("CreateIndex duplicate err=%v want invalid command", err)
	}
}

func TestDecodeCollectionRefPreservesRawNameCompatibility(t *testing.T) {
	name, wasHandle, err := decodeCollectionRef(nil, []byte("users"))
	if err != nil {
		t.Fatalf("decodeCollectionRef raw: %v", err)
	}
	if wasHandle || name != "users" {
		t.Fatalf("decodeCollectionRef raw name=%q handle=%v", name, wasHandle)
	}
}

func TestMetadataHandleRefsWorkForIndexMetadata(t *testing.T) {
	client, _, _ := serveCollectionPipe(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}
	if _, err := client.CreateCollection(ctx, collections.CollectionMeta{Name: "users"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	handle, err := client.OpenCollection(ctx, "users")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := client.commandSections(ctx, iwire.CommandOpenCollection, collectionHandleRef(handle)); !isRemoteError(err, iwire.ErrInvalidCommand) {
		t.Fatalf("OpenCollection by handle err=%v want invalid command", err)
	}

	version := clientCatalogVersion(t, client, ctx)
	createIndexReq := append(replicatedTestGuard("create_index_handle", version),
		collectionHandleRef(handle),
		iwire.Section{ID: iwire.SectionIndexDefinition, Bytes: mustEncodeIndexDefinitionForTest(t, collections.IndexDefinition{
			Name:      "email",
			Field:     "email",
			ValueType: collections.IndexValueString,
		})},
	)
	if _, err := client.commandSections(ctx, iwire.CommandCreateIndex, createIndexReq...); err != nil {
		t.Fatalf("CreateIndex by handle: %v", err)
	}

	version = clientCatalogVersion(t, client, ctx)
	dropIndexReq := append(replicatedTestGuard("drop_index_handle", version),
		collectionHandleRef(handle),
		iwire.Section{ID: iwire.SectionIndexName, Bytes: encodeIndexName("email")},
	)
	if _, err := client.commandSections(ctx, iwire.CommandDropIndex, dropIndexReq...); err != nil {
		t.Fatalf("DropIndex by handle: %v", err)
	}
}

func TestMetadataUnsupportedCatalogCommandsReturnUnsupportedFeature(t *testing.T) {
	client, _, _ := serveCommandWALCollectionPipe(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}
	if _, err := client.CreateCollection(ctx, collections.CollectionMeta{Name: "users"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	// Command WAL now supports native index DDL (CreateIndex / DropIndex) via
	// collections.nativeMutateIndexes; verify the full round-trip rather than
	// expecting the legacy ErrUnsupportedFeature rejection.
	if _, err := client.CreateIndex(ctx, "users", collections.IndexDefinition{Name: "email", Field: "email", ValueType: collections.IndexValueString}); err != nil {
		t.Fatalf("CreateIndex under command WAL: %v", err)
	}
	indexes, err := client.ListIndexes(ctx, "users")
	if err != nil || len(indexes) != 1 || indexes[0].Name != "email" {
		t.Fatalf("ListIndexes under command WAL = (%+v, %v), want [email]", indexes, err)
	}
	if _, err := client.DropIndex(ctx, "users", "email"); err != nil {
		t.Fatalf("DropIndex under command WAL: %v", err)
	}
	indexes, err = client.ListIndexes(ctx, "users")
	if err != nil || len(indexes) != 0 {
		t.Fatalf("ListIndexes after DropIndex under command WAL = (%+v, %v), want []", indexes, err)
	}
	dropped, err := client.DropCollection(ctx, "users")
	if err != nil || !dropped {
		t.Fatalf("DropCollection under command WAL = (%v, %v), want (true, nil)", dropped, err)
	}
}

func TestMetadataCatalogGuard(t *testing.T) {
	client, _, _ := serveCollectionPipe(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}

	version := clientCatalogVersion(t, client, ctx)
	createStaleReq := append(replicatedTestGuard("create_collection_stale", version+1),
		iwire.Section{ID: iwire.SectionCollectionMeta, Bytes: mustEncodeCollectionMeta(collections.CollectionMeta{Name: "users"})},
	)
	if _, err := client.commandSections(ctx, iwire.CommandCreateCollection, createStaleReq...); !isRemoteError(err, iwire.ErrCatalogVersionMismatch) {
		t.Fatalf("CreateCollection stale guard err=%v want catalog mismatch", err)
	}
	createReq := append(replicatedTestGuard("create_collection", version),
		iwire.Section{ID: iwire.SectionCollectionMeta, Bytes: mustEncodeCollectionMeta(collections.CollectionMeta{Name: "users"})},
	)
	if _, err := client.commandSections(ctx, iwire.CommandCreateCollection, createReq...); err != nil {
		t.Fatalf("CreateCollection guarded: %v", err)
	}

	version = clientCatalogVersion(t, client, ctx)
	indexStaleReq := append(replicatedTestGuard("create_index_stale", version+1),
		collectionNameRef("users"),
		iwire.Section{ID: iwire.SectionIndexDefinition, Bytes: mustEncodeIndexDefinitionForTest(t, collections.IndexDefinition{
			Name:      "email",
			Field:     "email",
			ValueType: collections.IndexValueString,
		})},
	)
	if _, err := client.commandSections(ctx, iwire.CommandCreateIndex, indexStaleReq...); !isRemoteError(err, iwire.ErrCatalogVersionMismatch) {
		t.Fatalf("CreateIndex stale guard err=%v want catalog mismatch", err)
	}
	indexReq := append(replicatedTestGuard("create_index", version),
		collectionNameRef("users"),
		iwire.Section{ID: iwire.SectionIndexDefinition, Bytes: mustEncodeIndexDefinitionForTest(t, collections.IndexDefinition{
			Name:      "email",
			Field:     "email",
			ValueType: collections.IndexValueString,
		})},
	)
	if _, err := client.commandSections(ctx, iwire.CommandCreateIndex, indexReq...); err != nil {
		t.Fatalf("CreateIndex guarded: %v", err)
	}
}

func TestMetadataClientAllowsCallerSuppliedGuards(t *testing.T) {
	client, _, _ := serveCollectionPipe(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}

	key := []byte("stable-create-users")
	guardedCtx := WithExpectedCatalogVersion(WithIdempotencyKey(ctx, key), clientCatalogVersion(t, client, ctx))
	key[0] = 'X'
	if _, err := client.CreateCollection(guardedCtx, collections.CollectionMeta{Name: "users"}); err != nil {
		t.Fatalf("CreateCollection guarded: %v", err)
	}

	sections, err := client.replicatedMetadataGuard(guardedCtx, "create_collection")
	if err != nil {
		t.Fatalf("replicatedMetadataGuard: %v", err)
	}
	if got := string(sectionBytes(t, sections, iwire.SectionIdempotencyKey)); got != "stable-create-users" {
		t.Fatalf("idempotency key=%q", got)
	}
	rawVersion := sectionBytes(t, sections, iwire.SectionExpectedCatalogVersion)
	version, n := binary.Uvarint(rawVersion)
	current := clientCatalogVersion(t, client, ctx)
	if n != len(rawVersion) || version+1 != current {
		t.Fatalf("expected version raw=%v decoded=%d n=%d current=%d", rawVersion, version, n, current)
	}
}

func TestMetadataClientRejectsEmptyCallerIdempotencyKey(t *testing.T) {
	client := &Client{}
	ctx := WithExpectedCatalogVersion(WithIdempotencyKey(context.Background(), nil), 7)
	if _, err := client.replicatedMetadataGuard(ctx, "create_collection"); nativeCodeOf(err) != iwire.ErrInvalidCommand {
		t.Fatalf("replicatedMetadataGuard err=%v code=%d want invalid command", err, nativeCodeOf(err))
	}
}

func TestMetadataClientRejectsInvalidCollectionNamesBeforeSend(t *testing.T) {
	client := &Client{}
	ctx := context.Background()
	if _, err := client.OpenCollection(ctx, "bad/name"); nativeCodeOf(err) != iwire.ErrInvalidCommand {
		t.Fatalf("OpenCollection err=%v code=%d want invalid command", err, nativeCodeOf(err))
	}
	if _, err := client.CreateIndex(ctx, "bad/name", collections.IndexDefinition{Name: "email", Field: "email", ValueType: collections.IndexValueString}); nativeCodeOf(err) != iwire.ErrInvalidCommand {
		t.Fatalf("CreateIndex err=%v code=%d want invalid command", err, nativeCodeOf(err))
	}
	if _, err := client.ListIndexes(ctx, "bad/name"); nativeCodeOf(err) != iwire.ErrInvalidCommand {
		t.Fatalf("ListIndexes err=%v code=%d want invalid command", err, nativeCodeOf(err))
	}
	if _, err := client.DropIndex(ctx, "bad/name", "email"); nativeCodeOf(err) != iwire.ErrInvalidCommand {
		t.Fatalf("DropIndex err=%v code=%d want invalid command", err, nativeCodeOf(err))
	}
}

func TestMetadataIdempotencyReplayPrecedesCatalogGuard(t *testing.T) {
	client, _, _ := serveCollectionPipe(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}

	guardedCtx := WithExpectedCatalogVersion(WithIdempotencyKey(ctx, []byte("create-users-once")), clientCatalogVersion(t, client, ctx))
	first, err := client.CreateCollection(guardedCtx, collections.CollectionMeta{Name: "users"})
	if err != nil {
		t.Fatalf("CreateCollection first: %v", err)
	}
	if got, want := clientCatalogVersion(t, client, ctx), guardedCatalogVersion(t, guardedCtx)+1; got != want {
		t.Fatalf("catalog version after first=%d want %d", got, want)
	}
	second, err := client.CreateCollection(guardedCtx, collections.CollectionMeta{Name: "users"})
	if err != nil {
		t.Fatalf("CreateCollection replay with stale guard: %v", err)
	}
	if second.Name != first.Name {
		t.Fatalf("replayed meta=%+v want %+v", second, first)
	}

	if _, err := client.CreateIndex(guardedCtx, "users", collections.IndexDefinition{Name: "email", Field: "email", ValueType: collections.IndexValueString}); !isRemoteError(err, iwire.ErrIdempotencyConflict) {
		t.Fatalf("CreateIndex reused idempotency key err=%v want idempotency conflict", err)
	}
}

func TestMetadataIndexMutationsRememberCommittedResponses(t *testing.T) {
	client, _, _ := serveCollectionPipe(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}
	if _, err := client.CreateCollection(ctx, collections.CollectionMeta{Name: "users"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	createCtx := WithExpectedCatalogVersion(WithIdempotencyKey(ctx, []byte("create-email")), clientCatalogVersion(t, client, ctx))
	definition := collections.IndexDefinition{Name: "email", Field: "email", ValueType: collections.IndexValueString}
	first, err := client.CreateIndex(createCtx, "users", definition)
	if err != nil {
		t.Fatalf("CreateIndex first: %v", err)
	}
	second, err := client.CreateIndex(createCtx, "users", definition)
	if err != nil {
		t.Fatalf("CreateIndex replay: %v", err)
	}
	if !reflect.DeepEqual(second, first) {
		t.Fatalf("CreateIndex replay=%+v want %+v", second, first)
	}

	dropCtx := WithExpectedCatalogVersion(WithIdempotencyKey(ctx, []byte("drop-email")), clientCatalogVersion(t, client, ctx))
	first, err = client.DropIndex(dropCtx, "users", "email")
	if err != nil {
		t.Fatalf("DropIndex first: %v", err)
	}
	second, err = client.DropIndex(dropCtx, "users", "email")
	if err != nil {
		t.Fatalf("DropIndex replay: %v", err)
	}
	if !reflect.DeepEqual(second, first) {
		t.Fatalf("DropIndex replay=%+v want %+v", second, first)
	}
}

func TestMetadataIdempotencyCacheEvictsOldestEntry(t *testing.T) {
	server := NewServer(ServerOptions{MaxMetadataIdempotencyEntries: 2})
	defer server.Close()
	for i := 0; i < 3; i++ {
		key := string([]byte{'k', byte('0' + i)})
		sections := []iwire.Section{
			{ID: iwire.SectionIdempotencyKey, Bytes: []byte(key)},
			{ID: iwire.SectionCollectionMeta, Bytes: []byte{byte(i)}},
		}
		replay, remember, err := server.beginMetadataIdempotency(iwire.CommandCreateCollection, sections)
		if err != nil {
			t.Fatalf("beginMetadataIdempotency[%d]: %v", i, err)
		}
		if replay != nil {
			t.Fatalf("beginMetadataIdempotency[%d] replay=%v want nil", i, replay)
		}
		remember([]iwire.Section{{ID: iwire.SectionCollectionMeta, Bytes: []byte{byte('r'), byte(i)}}})
	}
	if got := len(server.metadataIdempotency); got != 2 {
		t.Fatalf("metadata idempotency cache len=%d want 2", got)
	}
	if _, ok := server.metadataIdempotency["k0"]; ok {
		t.Fatal("oldest idempotency key was not evicted")
	}
	for _, key := range []string{"k1", "k2"} {
		if _, ok := server.metadataIdempotency[key]; !ok {
			t.Fatalf("idempotency key %q missing after eviction", key)
		}
	}
}

func replicatedTestGuard(id string, version uint64) []iwire.Section {
	return []iwire.Section{
		{ID: iwire.SectionIdempotencyKey, Bytes: []byte(id)},
		{ID: iwire.SectionExpectedCatalogVersion, Bytes: binary.AppendUvarint(nil, version)},
	}
}

func TestMetadataCloseUnknownHandle(t *testing.T) {
	client, _, _ := serveCollectionPipe(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}
	if err := client.CloseCollection(ctx, CollectionHandle(99)); !isRemoteError(err, iwire.ErrCollectionNotFound) {
		t.Fatalf("CloseCollection unknown handle err=%v want collection not found", err)
	}
}

func catalogVersion(t *testing.T, db *backenddb.DB) uint64 {
	t.Helper()
	snap := db.AcquireSnapshot()
	if snap == nil || snap.State() == nil {
		t.Fatal("missing DB snapshot state")
	}
	defer func() { _ = snap.Close() }()
	return snap.State().CommitSeq
}

func clientCatalogVersion(t testing.TB, client *Client, ctx context.Context) uint64 {
	t.Helper()
	version, err := client.CurrentCatalogVersion(ctx)
	if err != nil {
		t.Fatalf("CurrentCatalogVersion: %v", err)
	}
	return version
}

func guardedCatalogVersion(t *testing.T, ctx context.Context) uint64 {
	t.Helper()
	opts := metadataGuardOptionsFromContext(ctx)
	if !opts.hasExpectedCatalogVersion {
		t.Fatal("missing expected catalog version")
	}
	return opts.expectedCatalogVersion
}

func TestReadVarintRejectsInvalidOffsets(t *testing.T) {
	if _, err := readVarint(nil, nil); nativeCodeOf(err) != iwire.ErrMalformedFrame {
		t.Fatalf("nil offset err=%v code=%d", err, nativeCodeOf(err))
	}
	off := -1
	if _, err := readVarint([]byte{0}, &off); nativeCodeOf(err) != iwire.ErrMalformedFrame {
		t.Fatalf("negative offset err=%v code=%d", err, nativeCodeOf(err))
	}
	off = 2
	if _, err := readVarint([]byte{0}, &off); nativeCodeOf(err) != iwire.ErrMalformedFrame {
		t.Fatalf("oversized offset err=%v code=%d", err, nativeCodeOf(err))
	}
}

func TestReadBoolRejectsInvalidOffsets(t *testing.T) {
	if _, err := readBool(nil, nil); nativeCodeOf(err) != iwire.ErrMalformedFrame {
		t.Fatalf("nil offset err=%v code=%d", err, nativeCodeOf(err))
	}
	off := -1
	if _, err := readBool([]byte{0}, &off); nativeCodeOf(err) != iwire.ErrMalformedFrame {
		t.Fatalf("negative offset err=%v code=%d", err, nativeCodeOf(err))
	}
	off = 1
	if _, err := readBool([]byte{0}, &off); nativeCodeOf(err) != iwire.ErrMalformedFrame {
		t.Fatalf("oversized offset err=%v code=%d", err, nativeCodeOf(err))
	}
}

func TestMetadataOpenCollectionHandleLimit(t *testing.T) {
	client, _, _ := serveCollectionPipeWithOptions(t, ServerOptions{MaxCollectionHandles: 1})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}
	if _, err := client.CreateCollection(ctx, collections.CollectionMeta{Name: "users"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	if _, err := client.OpenCollection(ctx, "users"); err != nil {
		t.Fatalf("OpenCollection first: %v", err)
	}
	if _, err := client.OpenCollection(ctx, "users"); !isRemoteError(err, iwire.ErrResourceExhausted) {
		t.Fatalf("OpenCollection second error=%v want resource exhausted", err)
	}
}

func TestMetadataCachedCollectionLimitIsIndependentOfHandles(t *testing.T) {
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()
	mgr := collections.NewCollectionManager(db)
	for _, name := range []string{"users", "orders"} {
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: name}); err != nil {
			t.Fatalf("CreateCollection %s: %v", name, err)
		}
	}
	server := NewServer(ServerOptions{
		Collections:          mgr,
		Backend:              db,
		MaxCollectionHandles: 2,
		MaxCachedCollections: 1,
	})
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	client, cleanup, err := NewInProcessClient(ctx, server)
	if err != nil {
		t.Fatalf("NewInProcessClient: %v", err)
	}
	defer func() { _ = cleanup() }()
	if _, err := client.OpenCollection(ctx, "users"); err != nil {
		t.Fatalf("OpenCollection users: %v", err)
	}
	if _, err := client.OpenCollection(ctx, "orders"); err != nil {
		t.Fatalf("OpenCollection orders: %v", err)
	}
	state := client.local.state
	state.mu.Lock()
	cached := len(state.collections)
	handles := len(state.handles)
	state.mu.Unlock()
	if cached > 1 {
		t.Fatalf("cached collections=%d want <=1", cached)
	}
	if handles != 2 {
		t.Fatalf("handles=%d want 2", handles)
	}
}

func TestMetadataOpenCollectionNegativeHandleLimitIsUnlimited(t *testing.T) {
	client, _, _ := serveCollectionPipeWithOptions(t, ServerOptions{MaxCollectionHandles: -1})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}
	if _, err := client.CreateCollection(ctx, collections.CollectionMeta{Name: "users"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	if _, err := client.OpenCollection(ctx, "users"); err != nil {
		t.Fatalf("OpenCollection first: %v", err)
	}
	if _, err := client.OpenCollection(ctx, "users"); err != nil {
		t.Fatalf("OpenCollection second: %v", err)
	}
}

func TestDecodeCollectionMetaRejectsOversizedIndexCount(t *testing.T) {
	payload := testCollectionMetaPayload(0, 0, 0, maxCollectionMetaIndexDefinitions+1)
	if _, err := decodeCollectionMeta(payload); nativeCodeOf(err) != iwire.ErrResourceExhausted {
		t.Fatalf("decodeCollectionMeta err=%v code=%d want resource exhausted", err, nativeCodeOf(err))
	}
}

func TestDecodeCollectionMetaRejectsUnknownEnums(t *testing.T) {
	for _, tc := range []struct {
		name        string
		docFormat   uint64
		dataPolicy  uint64
		indexPolicy uint64
	}{
		{name: "document_format", docFormat: 99},
		{name: "data_root_storage", dataPolicy: 99},
		{name: "index_state_root_storage", indexPolicy: 99},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload := testCollectionMetaPayload(tc.docFormat, tc.dataPolicy, tc.indexPolicy, 0)
			if _, err := decodeCollectionMeta(payload); nativeCodeOf(err) != iwire.ErrInvalidCommand {
				t.Fatalf("decodeCollectionMeta err=%v code=%d want invalid command", err, nativeCodeOf(err))
			}
		})
	}
}

func TestReadEnumRejectsInvalidOffset(t *testing.T) {
	off := -1
	if _, err := readEnum([]byte{1}, &off); nativeCodeOf(err) != iwire.ErrMalformedFrame {
		t.Fatalf("readEnum negative err=%v code=%d want malformed", err, nativeCodeOf(err))
	}
	off = 2
	if _, err := readEnum([]byte{1}, &off); nativeCodeOf(err) != iwire.ErrMalformedFrame {
		t.Fatalf("readEnum err=%v code=%d want malformed", err, nativeCodeOf(err))
	}
}

func TestCollectionNameFromSectionsRejectsHandleRefBeforeStateDecode(t *testing.T) {
	_, err := collectionNameFromSections([]iwire.Section{collectionHandleRef(1)})
	if nativeCodeOf(err) != iwire.ErrInvalidCommand {
		t.Fatalf("collectionNameFromSections err=%v code=%d want invalid command", err, nativeCodeOf(err))
	}
	if got := err.Error(); got != "nativewire: error code 6: collection handle is not valid for this command" {
		t.Fatalf("collectionNameFromSections err=%q", got)
	}
}

func TestDecodeCollectionRefRejectsHandleWithoutState(t *testing.T) {
	if _, _, err := decodeCollectionRef(nil, collectionHandleRef(1).Bytes); nativeCodeOf(err) != iwire.ErrInvalidCommand {
		t.Fatalf("decodeCollectionRef err=%v code=%d want invalid command", err, nativeCodeOf(err))
	}
}

func TestDecodeCollectionMetaRejectsInvalidCounterValues(t *testing.T) {
	for _, tc := range []struct {
		name        string
		maxDocs     int64
		maxBytes    int64
		maxRootRuns int64
		maxQueued   int64
	}{
		{name: "max_documents", maxDocs: -1},
		{name: "max_bytes", maxBytes: -1},
		{name: "max_root_runs", maxRootRuns: -1},
		{name: "max_queued", maxQueued: -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload := testCollectionMetaPayloadWithCounters(0, 0, 0, tc.maxDocs, tc.maxBytes, tc.maxRootRuns, tc.maxQueued, 0)
			if _, err := decodeCollectionMeta(payload); nativeCodeOf(err) != iwire.ErrInvalidCommand {
				t.Fatalf("decodeCollectionMeta err=%v code=%d want invalid command", err, nativeCodeOf(err))
			}
		})
	}
}

func TestNormalizeClientCollectionMetaRejectsInvalidOptions(t *testing.T) {
	for _, tc := range []struct {
		name string
		meta collections.CollectionMeta
	}{
		{
			name: "data_root_storage",
			meta: collections.CollectionMeta{
				Name: "users",
				Options: collections.CollectionOptions{
					DataRootStoragePolicy: collections.RootStoragePolicy("mystery"),
				},
			},
		},
		{
			name: "index_state_root_storage",
			meta: collections.CollectionMeta{
				Name: "users",
				Options: collections.CollectionOptions{
					IndexStateStoragePolicy: collections.RootStoragePolicy("mystery"),
				},
			},
		},
		{
			name: "max_documents",
			meta: collections.CollectionMeta{
				Name: "users",
				Options: collections.CollectionOptions{
					BufferedIndexedWriteMaxDocuments: -1,
				},
			},
		},
		{
			name: "max_root_runs",
			meta: collections.CollectionMeta{
				Name: "users",
				Options: collections.CollectionOptions{
					BufferedIndexedWriteMaxRootRuns: -1,
				},
			},
		},
		{
			name: "max_queued",
			meta: collections.CollectionMeta{
				Name: "users",
				Options: collections.CollectionOptions{
					BufferedIndexedAsyncFlushMaxQueuedUnits: -1,
				},
			},
		},
		{
			name: "index_field",
			meta: collections.CollectionMeta{
				Name:    "users",
				Indexes: []collections.IndexDefinition{{Name: "email", Field: ".email", ValueType: collections.IndexValueString}},
			},
		},
		{
			name: "index_value_type",
			meta: collections.CollectionMeta{
				Name:    "users",
				Indexes: []collections.IndexDefinition{{Name: "email", Field: "email", ValueType: collections.IndexValueType("dynamic")}},
			},
		},
		{
			name: "index_storage",
			meta: collections.CollectionMeta{
				Name:    "users",
				Indexes: []collections.IndexDefinition{{Name: "email", Field: "email", ValueType: collections.IndexValueString, StoragePolicy: collections.RootStoragePolicy("mystery")}},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := normalizeClientCollectionMeta(tc.meta); nativeCodeOf(err) != iwire.ErrInvalidCommand {
				t.Fatalf("normalizeClientCollectionMeta err=%v code=%d want invalid command", err, nativeCodeOf(err))
			}
		})
	}
}

func TestDropCollectionReserved(t *testing.T) {
	client, _, _ := serveCollectionPipe(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}
	if _, err := client.CreateCollection(ctx, collections.CollectionMeta{Name: "users"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	handle, err := client.OpenCollection(ctx, "users")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	dropped, err := client.DropCollection(ctx, "users")
	if err != nil || !dropped {
		t.Fatalf("DropCollection = (%v, %v), want (true, nil)", dropped, err)
	}
	if _, _, err := client.GetManyHandle(ctx, handle, [][]byte{[]byte("k1")}); !isRemoteError(err, iwire.ErrCollectionNotFound) {
		t.Fatalf("stale handle GetManyHandle err=%v want collection not found", err)
	}
	// Recreating the same collection name must NOT revive a pre-drop handle.
	if _, err := client.CreateCollection(ctx, collections.CollectionMeta{Name: "users"}); err != nil {
		t.Fatalf("recreate CreateCollection: %v", err)
	}
	if _, _, err := client.GetManyHandle(ctx, handle, [][]byte{[]byte("k1")}); !isRemoteError(err, iwire.ErrCollectionNotFound) {
		t.Fatalf("pre-drop handle after recreate err=%v want collection not found", err)
	}
}

func testCollectionMetaPayload(docFormat, dataPolicy, indexStatePolicy, indexCount uint64) []byte {
	return testCollectionMetaPayloadWithCounters(docFormat, dataPolicy, indexStatePolicy, 0, 0, 0, 0, indexCount)
}

func sectionBytes(t *testing.T, sections []iwire.Section, id iwire.SectionID) []byte {
	t.Helper()
	for _, section := range sections {
		if section.ID == id {
			return section.Bytes
		}
	}
	t.Fatalf("missing section %d", id)
	return nil
}

func testCollectionMetaPayloadWithCounters(docFormat, dataPolicy, indexStatePolicy uint64, maxDocs, maxBytes, maxRootRuns, maxQueued int64, indexCount uint64) []byte {
	dst := binary.AppendUvarint(nil, 1)
	dst = appendString(dst, "users")
	dst = binary.AppendUvarint(dst, docFormat)
	dst = binary.AppendUvarint(dst, dataPolicy)
	dst = binary.AppendUvarint(dst, indexStatePolicy)
	dst = appendBool(dst, false)
	dst = appendBool(dst, false)
	dst = appendBool(dst, false)
	dst = binary.AppendVarint(dst, maxDocs)
	dst = binary.AppendVarint(dst, maxBytes)
	dst = binary.AppendVarint(dst, maxRootRuns)
	dst = appendBool(dst, false)
	dst = appendBool(dst, false)
	dst = binary.AppendVarint(dst, maxQueued)
	return binary.AppendUvarint(dst, indexCount)
}

func nativeCodeOf(err error) iwire.ErrorCode {
	code, _ := iwire.ErrorCodeOf(err)
	return code
}

func mustCommandBody(t *testing.T, commandID iwire.CommandID, sections ...iwire.Section) []byte {
	t.Helper()
	body, err := appendCommandRequestBody(nil, commandID, sections...)
	if err != nil {
		t.Fatalf("append command body: %v", err)
	}
	return body
}

// Test fixtures explicitly require an encodable metadata image.
func mustEncodeCollectionMeta(meta collections.CollectionMeta) []byte {
	raw, err := encodeCollectionMeta(meta)
	if err != nil {
		panic(err)
	}
	return raw
}

func mustEncodeIndexDefinitionForTest(t *testing.T, def collections.IndexDefinition) []byte {
	t.Helper()
	b, err := encodeIndexDefinition(def)
	if err != nil {
		t.Fatalf("encodeIndexDefinition(%+v): %v", def, err)
	}
	return b
}

func TestCollectionMetaEngineV7RoundTrip(t *testing.T) {
	cols := []collections.ColumnStoreColumn{
		{Name: "row_id", Path: "row_id", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "kind", Path: "kind", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
	}

	// Legacy plain metadata must remain on wire version 5.
	legacyRaw, err := encodeCollectionMeta(collections.CollectionMeta{Name: "legacy_v5"})
	if err != nil {
		t.Fatalf("encodeCollectionMeta(legacy): %v", err)
	}
	if ver, _, err := readUvarint(legacyRaw); err != nil || ver != 5 {
		t.Fatalf("legacy wire version=%d err=%v, want 5", ver, err)
	}

	docOpts, err := collections.NewDocumentCollectionOptions(collections.DocumentFormatDefault)
	if err != nil {
		t.Fatal(err)
	}
	docJSONOpts, err := collections.NewDocumentCollectionOptions(collections.DocumentFormatJSON)
	if err != nil {
		t.Fatal(err)
	}
	rowOpts, err := collections.NewRowCollectionOptions(collections.DocumentFormatBSON)
	if err != nil {
		t.Fatal(err)
	}
	colOpts, err := collections.NewColumnCollectionOptions(collections.EnginePresetConfig{
		Columns:         cols,
		RetainedPayload: collections.ColumnRetainedPayloadNonColumn,
	})
	if err != nil {
		t.Fatal(err)
	}
	hybOpts, err := collections.NewHybridCollectionOptions(collections.EnginePresetConfig{
		Columns: cols,
	})
	if err != nil {
		t.Fatal(err)
	}
	vecOpts, err := collections.NewVectorCollectionOptions(collections.EnginePresetConfig{})
	if err != nil {
		t.Fatal(err)
	}

	v7Cases := []collections.CollectionMeta{
		{Name: "eng_doc", Options: docOpts},
		{Name: "eng_doc_json", Options: docJSONOpts},
		{Name: "eng_row", Options: rowOpts},
		{Name: "eng_col", Options: colOpts},
		{Name: "eng_hyb", Options: hybOpts},
		{
			Name:    "eng_vec",
			Options: vecOpts,
			VectorIndexes: []collections.VectorIndexDefinition{{
				Name:       "emb",
				Field:      "embedding",
				Dimensions: 4,
				Metric:     collections.VectorMetricCosine,
				Strategy:   collections.VectorIndexStrategyColumnGraph,
			}},
		},
		{
			Name:    "layout_only",
			Options: collections.CollectionOptions{PrimaryLayout: collections.PrimaryLayoutRow},
		},
		{
			Name: "sidecars_only",
			Options: collections.CollectionOptions{
				ColumnSidecars: &collections.ProjectedColumnSidecarsConfig{Columns: cols},
			},
		},
	}

	for _, tc := range v7Cases {
		t.Run("wire/"+tc.Name, func(t *testing.T) {
			raw, err := encodeCollectionMeta(tc)
			if err != nil {
				t.Fatalf("encodeCollectionMeta(%s): %v", tc.Name, err)
			}
			ver, _, err := readUvarint(raw)
			if err != nil || ver != 7 {
				t.Fatalf("wire version=%d err=%v, want 7", ver, err)
			}
			decoded, err := decodeCollectionMetaForPurpose(raw, true)
			if err != nil {
				t.Fatalf("decodeCollectionMetaForPurpose(%s): %v", tc.Name, err)
			}
			want, err := collections.NormalizeCollectionMetaV1(tc)
			if err != nil {
				t.Fatalf("NormalizeCollectionMetaV1(%s): %v", tc.Name, err)
			}
			if !reflect.DeepEqual(decoded, want) {
				t.Fatalf("decoded mismatch:\ngot:  %+v\nwant: %+v", decoded, want)
			}
		})
	}

	// Live Client/Server CreateCollection + ListCollections round-trip across all 5 engines.
	client, mgr, _ := serveCommandWALCollectionPipe(t)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := client.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}

	// Reject invalid engine fail-closed before crossing catalog/WAL.
	if _, err := client.CreateCollection(ctx, collections.CollectionMeta{
		Name:    "bad_eng",
		Options: collections.CollectionOptions{Engine: collections.CollectionEngine("kv")},
	}); nativeCodeOf(err) != iwire.ErrInvalidCommand {
		t.Fatalf("invalid engine err=%v code=%d, want ErrInvalidCommand", err, nativeCodeOf(err))
	}

	expected := make(map[string]collections.CollectionMeta, len(v7Cases))
	for _, tc := range v7Cases {
		created, err := client.CreateCollection(ctx, tc)
		if err != nil {
			t.Fatalf("client.CreateCollection(%s): %v", tc.Name, err)
		}
		wantNorm, err := collections.NormalizeCollectionMetaV1(tc)
		if err != nil {
			t.Fatalf("NormalizeCollectionMetaV1(%s): %v", tc.Name, err)
		}
		if created.Options.Engine != wantNorm.Options.Engine ||
			created.Options.PrimaryLayout != wantNorm.Options.PrimaryLayout ||
			created.Options.DocumentFormat != wantNorm.Options.DocumentFormat {
			t.Fatalf("CreateCollection(%s) options mismatch: got=(engine=%q layout=%q format=%q) want=(engine=%q layout=%q format=%q)",
				tc.Name,
				created.Options.Engine, created.Options.PrimaryLayout, created.Options.DocumentFormat,
				wantNorm.Options.Engine, wantNorm.Options.PrimaryLayout, wantNorm.Options.DocumentFormat)
		}
		local, err := mgr.OpenCollection(tc.Name)
		if err != nil {
			t.Fatalf("mgr.OpenCollection(%s): %v", tc.Name, err)
		}
		want := local.Meta()
		createdNorm, err := collections.NormalizeCollectionMetaV1(created)
		if err != nil {
			t.Fatalf("NormalizeCollectionMetaV1(created %s): %v", tc.Name, err)
		}
		wantCanon, err := collections.NormalizeCollectionMetaV1(want)
		if err != nil {
			t.Fatalf("NormalizeCollectionMetaV1(want %s): %v", tc.Name, err)
		}
		if !reflect.DeepEqual(createdNorm, wantCanon) {
			t.Fatalf("CreateCollection(%s) mismatch vs durable meta:\ngot:  %+v\nwant: %+v", tc.Name, createdNorm, wantCanon)
		}
		if tc.Options.Engine != "" || tc.Options.PrimaryLayout != "" {
			if !reflect.DeepEqual(created, want) {
				t.Fatalf("CreateCollection(%s) exact v7 mismatch:\ngot:  %+v\nwant: %+v", tc.Name, created, want)
			}
		}
		expected[tc.Name] = wantCanon
	}

	listed, err := client.ListCollections(ctx)
	if err != nil {
		t.Fatalf("ListCollections: %v", err)
	}
	if len(listed) != len(expected) {
		t.Fatalf("ListCollections len=%d, want %d", len(listed), len(expected))
	}
	for _, got := range listed {
		want, ok := expected[got.Name]
		if !ok {
			t.Fatalf("unexpected listed collection %q", got.Name)
		}
		gotNorm, err := collections.NormalizeCollectionMetaV1(got)
		if err != nil {
			t.Fatalf("NormalizeCollectionMetaV1(listed %s): %v", got.Name, err)
		}
		if !reflect.DeepEqual(gotNorm, want) {
			t.Fatalf("ListCollections(%s) mismatch:\ngot:  %+v\nwant: %+v", got.Name, gotNorm, want)
		}
	}
}

func TestCollectionMetaV7RowSchemaRoundTrip(t *testing.T) {
	schema := &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
			{Name: "u64", Type: collections.RowColUint64},
			{Name: "payload", Type: collections.RowColBytes, Nullable: true},
			{Name: "meta", Type: collections.RowColJSON, Nullable: true},
		},
	}
	opts, err := collections.NewRowCollectionOptionsWithSchema(collections.DocumentFormatTemplateV1, schema)
	if err != nil {
		t.Fatalf("NewRowCollectionOptionsWithSchema: %v", err)
	}
	meta := collections.CollectionMeta{
		Name:    "strict_rows",
		Options: opts,
		Indexes: []collections.IndexDefinition{
			{Name: "idx_u64", Field: "u64", ValueType: collections.IndexValueInt64},
		},
	}
	if !collectionMetaNeedsV7(meta) {
		t.Fatal("expected collectionMetaNeedsV7=true for RowSchema")
	}
	encoded, err := encodeCollectionMeta(meta)
	if err != nil {
		t.Fatalf("encodeCollectionMeta: %v", err)
	}
	ver, _, err := readUvarint(encoded)
	if err != nil || ver != 7 {
		t.Fatalf("wire version = %d (err=%v), want 7", ver, err)
	}
	decoded, err := decodeCollectionMeta(encoded)
	if err != nil {
		t.Fatalf("decodeCollectionMeta: %v", err)
	}
	wantNorm, err := collections.NormalizeCollectionMetaV1(meta)
	if err != nil {
		t.Fatalf("NormalizeCollectionMetaV1(want): %v", err)
	}
	gotNorm, err := collections.NormalizeCollectionMetaV1(decoded)
	if err != nil {
		t.Fatalf("NormalizeCollectionMetaV1(got): %v", err)
	}
	if !reflect.DeepEqual(gotNorm, wantNorm) {
		t.Fatalf("RowSchema v7 round-trip mismatch:\ngot:  %+v\nwant: %+v", gotNorm, wantNorm)
	}
	if gotNorm.Options.RowSchema == nil || !reflect.DeepEqual(gotNorm.Options.RowSchema, schema) {
		t.Fatalf("decoded RowSchema = %+v, want %+v", gotNorm.Options.RowSchema, schema)
	}
}

func TestCollectionMetaV7DocumentConstraintsRoundTripAndMissingEngine(t *testing.T) {
	dc := &collections.DocumentConstraints{
		Columns: []collections.DocumentColumnConstraint{
			{Name: "id", Type: collections.RowColInt64, DeclaredType: "BIGSERIAL", NotNull: true, PrimaryKey: true, AutoIncrement: true},
			{Name: "name", Type: collections.RowColString, DeclaredType: "TEXT", FoldName: true, NotNull: true},
			{Name: "status", Type: collections.RowColString, DeclaredType: "TEXT", DefaultExpr: "'open'"},
		},
		OrderedPrimaryKeyIDs: true,
	}

	// Valid EngineDocument + DocumentConstraints round-trips over v7.
	meta := collections.CollectionMeta{
		Name: "doc_constraints_v7",
		Options: collections.CollectionOptions{
			Engine:              collections.EngineDocument,
			DocumentFormat:      collections.DocumentFormatJSON,
			DocumentConstraints: dc,
		},
	}
	if !collectionMetaNeedsV7(meta) {
		t.Fatal("expected collectionMetaNeedsV7=true for DocumentConstraints")
	}
	encoded, err := encodeCollectionMeta(meta)
	if err != nil {
		t.Fatalf("encodeCollectionMeta: %v", err)
	}
	ver, _, err := readUvarint(encoded)
	if err != nil || ver != 7 {
		t.Fatalf("wire version = %d (err=%v), want 7", ver, err)
	}
	decoded, err := decodeCollectionMeta(encoded)
	if err != nil {
		t.Fatalf("decodeCollectionMeta: %v", err)
	}
	wantNorm, err := collections.NormalizeCollectionMetaV1(meta)
	if err != nil {
		t.Fatalf("NormalizeCollectionMetaV1(want): %v", err)
	}
	gotNorm, err := collections.NormalizeCollectionMetaV1(decoded)
	if err != nil {
		t.Fatalf("NormalizeCollectionMetaV1(got): %v", err)
	}
	if !reflect.DeepEqual(gotNorm, wantNorm) {
		t.Fatalf("DocumentConstraints v7 round-trip mismatch:\ngot:  %+v\nwant: %+v", gotNorm, wantNorm)
	}
	if gotNorm.Options.DocumentConstraints == nil || !reflect.DeepEqual(gotNorm.Options.DocumentConstraints, dc) {
		t.Fatalf("decoded DocumentConstraints = %+v, want %+v", gotNorm.Options.DocumentConstraints, dc)
	}

	// Omitted Engine with non-nil DocumentConstraints must still trigger v7 and
	// fail closed rather than falling back to v5/v6 and silently dropping constraints.
	missingEngineMeta := collections.CollectionMeta{
		Name: "doc_constraints_no_engine",
		Options: collections.CollectionOptions{
			DocumentFormat:      collections.DocumentFormatJSON,
			DocumentConstraints: dc,
		},
	}
	if !collectionMetaNeedsV7(missingEngineMeta) {
		t.Fatal("expected collectionMetaNeedsV7=true when DocumentConstraints is set without Engine")
	}
	if _, err := encodeCollectionMeta(missingEngineMeta); err == nil {
		t.Fatal("encodeCollectionMeta with DocumentConstraints and omitted Engine succeeded, want error")
	}
	if _, err := normalizeClientCollectionMeta(missingEngineMeta); err == nil {
		t.Fatal("normalizeClientCollectionMeta with DocumentConstraints and omitted Engine succeeded, want error")
	}
	client, _, _ := serveCollectionPipe(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}
	if _, err := client.CreateCollection(ctx, missingEngineMeta); err == nil {
		t.Fatal("CreateCollection with DocumentConstraints and omitted Engine succeeded, want error")
	}
}

func TestCollectionMetaMixedVersionDocumentConstraintsCompatibility(t *testing.T) {
	dc := &collections.DocumentConstraints{
		Columns: []collections.DocumentColumnConstraint{
			{Name: "id", Type: collections.RowColInt64, DeclaredType: "BIGSERIAL", NotNull: true, PrimaryKey: true, AutoIncrement: true},
			{Name: "email", Type: collections.RowColString, DeclaredType: "TEXT", NotNull: true},
		},
		OrderedPrimaryKeyIDs: true,
	}
	client, server, mgr, _ := serveCollectionPipeWithServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}
	if !client.documentConstraintsNegotiated {
		t.Fatal("expected new client to negotiate document_constraints_versions=1")
	}
	created, err := client.CreateCollection(ctx, collections.CollectionMeta{
		Name: "constrained_mixed",
		Options: collections.CollectionOptions{
			Engine:              collections.EngineDocument,
			DocumentFormat:      collections.DocumentFormatJSON,
			DocumentConstraints: dc,
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	if !reflect.DeepEqual(created.Options.DocumentConstraints, dc) {
		t.Fatalf("created DocumentConstraints = %+v, want %+v", created.Options.DocumentConstraints, dc)
	}
	listedNew, err := client.ListCollections(ctx)
	if err != nil {
		t.Fatalf("ListCollections(new client): %v", err)
	}
	if len(listedNew) != 1 || !reflect.DeepEqual(listedNew[0].Options.DocumentConstraints, dc) {
		t.Fatalf("new client ListCollections = %+v, want DocumentConstraints preserved", listedNew)
	}

	// Simulate an older client whose FrameHello omits document_constraints_versions.
	legacyState := &connState{documentConstraints: true}
	if err := server.validateHelloBody(nil, legacyState); err != nil {
		t.Fatalf("validateHelloBody(legacy): %v", err)
	}
	if legacyState.documentConstraints {
		t.Fatal("legacy client without capability must not negotiate document_constraints")
	}

	// Older peer decoding v7 strictly (without document_constraints field).
	assertLegacyV7Meta := func(label string, rawMeta []byte) collections.CollectionMeta {
		t.Helper()
		decoded, err := decodeCollectionMeta(rawMeta)
		if err != nil {
			t.Fatalf("%s decodeCollectionMeta: %v", label, err)
		}
		if decoded.Options.DocumentConstraints != nil {
			t.Fatalf("%s leaked DocumentConstraints to legacy peer: %+v", label, decoded.Options.DocumentConstraints)
		}
		// Verify the wire JSON envelope itself uses version 7 and omits document_constraints.
		ver, off, err := readUvarint(rawMeta)
		if err != nil || ver != 7 {
			t.Fatalf("%s wire version=%d (err=%v), want 7", label, ver, err)
		}
		if bytes.Contains(rawMeta[off:], []byte(`"document_constraints"`)) {
			t.Fatalf("%s wire payload unexpectedly contains document_constraints key", label)
		}
		if !bytes.Contains(rawMeta[off:], []byte(`"version":7`)) {
			t.Fatalf("%s wire JSON payload did not encode version 7", label)
		}
		return decoded
	}

	// 1. ListCollections for legacy peer omits document_constraints cleanly.
	listResp, err := server.handleListCollectionsForState(legacyState)
	if err != nil {
		t.Fatalf("handleListCollectionsForState(legacy): %v", err)
	}
	listVec, err := iwire.DecodeByteVector(listResp[0].Bytes, server.limits)
	if err != nil || listVec.Len() != 1 {
		t.Fatalf("DecodeByteVector(list): len=%d err=%v", listVec.Len(), err)
	}
	item, _ := listVec.Item(0)
	assertLegacyV7Meta("ListCollections", item)

	// 2. CreateIndex for legacy peer applies mutation, returns v7 without document_constraints,
	//    and keeps persisted DocumentConstraints intact on server.
	idxDef := collections.IndexDefinition{
		Name:          "idx_email",
		Field:         "email",
		ValueType:     collections.IndexValueString,
		StoragePolicy: collections.RootStorageFast,
	}
	encodedIdxDef, err := encodeIndexDefinition(idxDef)
	if err != nil {
		t.Fatalf("encodeIndexDefinition: %v", err)
	}
	createIdxResp, err := server.handleCreateIndex(legacyState, []iwire.Section{
		{ID: iwire.SectionIdempotencyKey, Bytes: []byte("legacy-create-idx-1")},
		collectionNameRef("constrained_mixed"),
		{ID: iwire.SectionIndexDefinition, Bytes: encodedIdxDef},
	})
	if err != nil {
		t.Fatalf("handleCreateIndex(legacy): %v", err)
	}
	createdIdxMeta := assertLegacyV7Meta("CreateIndex", createIdxResp[0].Bytes)
	if len(createdIdxMeta.Indexes) != 1 || createdIdxMeta.Indexes[0].Name != "idx_email" {
		t.Fatalf("CreateIndex legacy response indexes = %+v, want idx_email", createdIdxMeta.Indexes)
	}
	col, err := mgr.OpenCollection("constrained_mixed")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if !reflect.DeepEqual(col.Meta().Options.DocumentConstraints, dc) {
		t.Fatalf("server lost DocumentConstraints after legacy CreateIndex: %+v", col.Meta().Options.DocumentConstraints)
	}

	// 3. DropIndex for legacy peer applies mutation, returns v7 without document_constraints,
	//    and keeps persisted DocumentConstraints intact on server.
	dropIdxResp, err := server.handleDropIndex(legacyState, []iwire.Section{
		{ID: iwire.SectionIdempotencyKey, Bytes: []byte("legacy-drop-idx-1")},
		collectionNameRef("constrained_mixed"),
		{ID: iwire.SectionIndexName, Bytes: encodeIndexName("idx_email")},
	})
	if err != nil {
		t.Fatalf("handleDropIndex(legacy): %v", err)
	}
	droppedIdxMeta := assertLegacyV7Meta("DropIndex", dropIdxResp[0].Bytes)
	if len(droppedIdxMeta.Indexes) != 0 {
		t.Fatalf("DropIndex legacy response indexes = %+v, want empty", droppedIdxMeta.Indexes)
	}
	if !reflect.DeepEqual(col.Meta().Options.DocumentConstraints, dc) {
		t.Fatalf("server lost DocumentConstraints after legacy DropIndex: %+v", col.Meta().Options.DocumentConstraints)
	}
}

func TestCollectionMetaMixedVersionIdempotencyReplay(t *testing.T) {
	dc := &collections.DocumentConstraints{
		Columns: []collections.DocumentColumnConstraint{
			{Name: "id", Type: collections.RowColInt64, DeclaredType: "BIGSERIAL", NotNull: true, PrimaryKey: true, AutoIncrement: true},
			{Name: "email", Type: collections.RowColString, DeclaredType: "TEXT", NotNull: true},
		},
		OrderedPrimaryKeyIDs: true,
	}
	_, server, mgr, _ := serveCollectionPipeWithServer(t)
	newState := &connState{documentConstraints: true}
	legacyState := &connState{documentConstraints: false}

	assertV8WithConstraints := func(label string, rawMeta []byte) collections.CollectionMeta {
		t.Helper()
		decoded, err := decodeCollectionMeta(rawMeta)
		if err != nil {
			t.Fatalf("%s decodeCollectionMeta(new): %v", label, err)
		}
		if !reflect.DeepEqual(decoded.Options.DocumentConstraints, dc) {
			t.Fatalf("%s new peer DocumentConstraints = %+v, want %+v", label, decoded.Options.DocumentConstraints, dc)
		}
		_, off, err := readUvarint(rawMeta)
		if err != nil {
			t.Fatalf("%s readUvarint: %v", label, err)
		}
		if !bytes.Contains(rawMeta[off:], []byte(`"version":8`)) {
			t.Fatalf("%s new peer JSON payload did not encode version 8", label)
		}
		return decoded
	}
	assertV7WithoutConstraints := func(label string, rawMeta []byte) collections.CollectionMeta {
		t.Helper()
		decoded, err := decodeCollectionMeta(rawMeta)
		if err != nil {
			t.Fatalf("%s decodeCollectionMeta(legacy): %v", label, err)
		}
		if decoded.Options.DocumentConstraints != nil {
			t.Fatalf("%s legacy peer received DocumentConstraints: %+v", label, decoded.Options.DocumentConstraints)
		}
		_, off, err := readUvarint(rawMeta)
		if err != nil {
			t.Fatalf("%s readUvarint: %v", label, err)
		}
		if bytes.Contains(rawMeta[off:], []byte(`"document_constraints"`)) {
			t.Fatalf("%s legacy peer payload contains document_constraints", label)
		}
		if !bytes.Contains(rawMeta[off:], []byte(`"version":7`)) {
			t.Fatalf("%s legacy peer JSON payload did not encode version 7", label)
		}
		return decoded
	}

	colMeta := collections.CollectionMeta{
		Name: "idem_mixed",
		Options: collections.CollectionOptions{
			Engine:              collections.EngineDocument,
			DocumentFormat:      collections.DocumentFormatJSON,
			DocumentConstraints: dc,
		},
	}
	encodedCreate, err := encodeCollectionMeta(colMeta)
	if err != nil {
		t.Fatalf("encodeCollectionMeta: %v", err)
	}
	createSections := []iwire.Section{
		{ID: iwire.SectionIdempotencyKey, Bytes: []byte("idem-create-1")},
		{ID: iwire.SectionCollectionMeta, Bytes: encodedCreate},
	}
	// CreateCollection: new -> legacy replay
	catBefore := server.catalogVersion.Load()
	createNewResp, err := server.handleCreateCollectionForState(newState, createSections)
	if err != nil {
		t.Fatalf("handleCreateCollectionForState(new): %v", err)
	}
	assertV8WithConstraints("CreateCollection(new)", createNewResp[0].Bytes)
	catAfter := server.catalogVersion.Load()
	if catAfter != catBefore+1 {
		t.Fatalf("catalogVersion=%d, want %d", catAfter, catBefore+1)
	}
	createLegacyReplay, err := server.handleCreateCollectionForState(legacyState, createSections)
	if err != nil {
		t.Fatalf("handleCreateCollectionForState(legacy replay): %v", err)
	}
	assertV7WithoutConstraints("CreateCollection(legacy replay)", createLegacyReplay[0].Bytes)
	if server.catalogVersion.Load() != catAfter {
		t.Fatal("CreateCollection replay re-executed mutation")
	}

	// CreateIndex: new -> legacy replay (executes once)
	idxDef, err := encodeIndexDefinition(collections.IndexDefinition{
		Name:          "idx_email",
		Field:         "email",
		ValueType:     collections.IndexValueString,
		StoragePolicy: collections.RootStorageFast,
	})
	if err != nil {
		t.Fatalf("encodeIndexDefinition: %v", err)
	}
	createIdxSections := []iwire.Section{
		{ID: iwire.SectionIdempotencyKey, Bytes: []byte("idem-create-idx-1")},
		collectionNameRef("idem_mixed"),
		{ID: iwire.SectionIndexDefinition, Bytes: idxDef},
	}
	idxCatBefore := server.catalogVersion.Load()
	idxNewResp, err := server.handleCreateIndex(newState, createIdxSections)
	if err != nil {
		t.Fatalf("handleCreateIndex(new): %v", err)
	}
	if m := assertV8WithConstraints("CreateIndex(new)", idxNewResp[0].Bytes); len(m.Indexes) != 1 {
		t.Fatalf("CreateIndex(new) indexes=%+v, want 1", m.Indexes)
	}
	idxCatAfter := server.catalogVersion.Load()
	idxLegacyReplay, err := server.handleCreateIndex(legacyState, createIdxSections)
	if err != nil {
		t.Fatalf("handleCreateIndex(legacy replay): %v", err)
	}
	if m := assertV7WithoutConstraints("CreateIndex(legacy replay)", idxLegacyReplay[0].Bytes); len(m.Indexes) != 1 {
		t.Fatalf("CreateIndex(legacy replay) indexes=%+v, want 1", m.Indexes)
	}
	if server.catalogVersion.Load() != idxCatAfter || idxCatAfter != idxCatBefore+1 {
		t.Fatalf("CreateIndex replay mutated catalog version: before=%d after=%d now=%d", idxCatBefore, idxCatAfter, server.catalogVersion.Load())
	}

	// DropIndex: legacy -> new replay (executes once, capable client still gets v8 with DocumentConstraints!)
	dropIdxSections := []iwire.Section{
		{ID: iwire.SectionIdempotencyKey, Bytes: []byte("idem-drop-idx-1")},
		collectionNameRef("idem_mixed"),
		{ID: iwire.SectionIndexName, Bytes: encodeIndexName("idx_email")},
	}
	dropCatBefore := server.catalogVersion.Load()
	dropLegacyResp, err := server.handleDropIndex(legacyState, dropIdxSections)
	if err != nil {
		t.Fatalf("handleDropIndex(legacy): %v", err)
	}
	if m := assertV7WithoutConstraints("DropIndex(legacy)", dropLegacyResp[0].Bytes); len(m.Indexes) != 0 {
		t.Fatalf("DropIndex(legacy) indexes=%+v, want 0", m.Indexes)
	}
	dropCatAfter := server.catalogVersion.Load()
	dropNewReplay, err := server.handleDropIndex(newState, dropIdxSections)
	if err != nil {
		t.Fatalf("handleDropIndex(new replay): %v", err)
	}
	if m := assertV8WithConstraints("DropIndex(new replay)", dropNewReplay[0].Bytes); len(m.Indexes) != 0 {
		t.Fatalf("DropIndex(new replay) indexes=%+v, want 0", m.Indexes)
	}
	if server.catalogVersion.Load() != dropCatAfter || dropCatAfter != dropCatBefore+1 {
		t.Fatalf("DropIndex replay mutated catalog version: before=%d after=%d now=%d", dropCatBefore, dropCatAfter, server.catalogVersion.Load())
	}

	// Persisted collection metadata still carries DocumentConstraints intact.
	col, err := mgr.OpenCollection("idem_mixed")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if !reflect.DeepEqual(col.Meta().Options.DocumentConstraints, dc) {
		t.Fatalf("server lost DocumentConstraints after mixed-version replays: %+v", col.Meta().Options.DocumentConstraints)
	}
}

type staticClusterCreateSubmitter struct {
	replicated []byte
}

func (s *staticClusterCreateSubmitter) ClusterAdmissionStatus(context.Context) (ClusterAdmissionStatus, error) {
	return ClusterLeaderAdmission(), nil
}

func (s *staticClusterCreateSubmitter) SubmitCommandEntryV1(_ context.Context, _ []byte, metadata ClusterRequestMetadata) (ClusterSubmitResult, error) {
	return ClusterSubmitResult{
		ActualAck:            metadata.AckPolicy,
		CommittedRecoverable: true,
		CommittedApplied:     true,
		ResponseSections: []iwire.Section{
			{ID: iwire.SectionCollectionMeta, Bytes: s.replicated},
		},
	}, nil
}

func TestClusteredCreateCollectionReplyCapabilityFiltering(t *testing.T) {
	dc := &collections.DocumentConstraints{
		Columns: []collections.DocumentColumnConstraint{
			{Name: "id", Type: collections.RowColInt64, DeclaredType: "BIGSERIAL", NotNull: true, PrimaryKey: true, AutoIncrement: true},
			{Name: "email", Type: collections.RowColString, DeclaredType: "TEXT", NotNull: true},
		},
		OrderedPrimaryKeyIDs: true,
	}
	colMeta := collections.CollectionMeta{
		Name: "clustered_doc_constraints",
		Options: collections.CollectionOptions{
			Engine:              collections.EngineDocument,
			DocumentFormat:      collections.DocumentFormatJSON,
			DocumentConstraints: dc,
		},
	}
	encodedV8, err := encodeCollectionMeta(colMeta)
	if err != nil {
		t.Fatalf("encodeCollectionMeta: %v", err)
	}
	submitter := &staticClusterCreateSubmitter{replicated: append([]byte(nil), encodedV8...)}
	server := NewServer(ServerOptions{
		ClusterSubmitter: submitter,
	})
	defer func() { _ = server.Close() }()

	reqSections := []iwire.Section{
		{ID: iwire.SectionCommandHeader, Bytes: iwire.AppendCommandHeader(nil, iwire.CommandHeader{ID: iwire.CommandCreateCollection, Version: 1})},
		{ID: iwire.SectionIdempotencyKey, Bytes: []byte("cluster-create-1")},
		{ID: iwire.SectionExpectedCatalogVersion, Bytes: binary.AppendUvarint(nil, 1)},
		{ID: iwire.SectionCollectionMeta, Bytes: encodedV8},
	}
	var reqBody []byte
	for _, sec := range reqSections {
		reqBody, err = iwire.AppendSection(reqBody, sec)
		if err != nil {
			t.Fatalf("AppendSection: %v", err)
		}
	}
	reqHeader := iwire.Header{
		Version:   iwire.Version{Major: iwire.ProtocolMajorV1, Minor: iwire.ProtocolMinorV1},
		Type:      iwire.FrameRequest,
		StreamID:  1,
		RequestID: 1,
	}

	callForState := func(label string, supportsDocConstraints bool) []byte {
		t.Helper()
		var out bytes.Buffer
		st := &connState{hello: true, documentConstraints: supportsDocConstraints}
		if err := server.handleFrame(context.Background(), &out, st, reqHeader, reqBody); err != nil {
			t.Fatalf("%s handleFrame: %v", label, err)
		}
		respHeader, respBody, err := readFrame(&out, server.limits)
		if err != nil {
			t.Fatalf("%s readFrame: %v", label, err)
		}
		if respHeader.Type != iwire.FrameResponse {
			t.Fatalf("%s response type=%d, want FrameResponse (body=%q)", label, respHeader.Type, respBody)
		}
		secs, err := iwire.DecodeSections(respBody, server.limits)
		if err != nil {
			t.Fatalf("%s DecodeSections: %v", label, err)
		}
		raw, found, err := singletonSection(secs, iwire.SectionCollectionMeta)
		if err != nil || !found {
			t.Fatalf("%s missing SectionCollectionMeta (found=%v err=%v)", label, found, err)
		}
		return raw
	}

	// Legacy peer (no document_constraints_versions capability) gets v7 without document_constraints.
	legacyRaw := callForState("legacy", false)
	legacyMeta, err := decodeCollectionMeta(legacyRaw)
	if err != nil {
		t.Fatalf("decodeCollectionMeta(legacy): %v", err)
	}
	if legacyMeta.Options.DocumentConstraints != nil {
		t.Fatalf("legacy peer leaked DocumentConstraints: %+v", legacyMeta.Options.DocumentConstraints)
	}
	if bytes.Contains(legacyRaw, []byte(`"document_constraints"`)) || !bytes.Contains(legacyRaw, []byte(`"version":7`)) {
		t.Fatalf("legacy peer payload must be v7 without document_constraints, got %q", legacyRaw)
	}

	// Capable peer gets full v8 with DocumentConstraints.
	newRaw := callForState("capable", true)
	newMeta, err := decodeCollectionMeta(newRaw)
	if err != nil {
		t.Fatalf("decodeCollectionMeta(capable): %v", err)
	}
	if !reflect.DeepEqual(newMeta.Options.DocumentConstraints, dc) {
		t.Fatalf("capable peer DocumentConstraints = %+v, want %+v", newMeta.Options.DocumentConstraints, dc)
	}
	if !bytes.Contains(newRaw, []byte(`"version":8`)) {
		t.Fatalf("capable peer payload must be v8, got %q", newRaw)
	}

	// Replicated response slice must remain untouched.
	if !bytes.Equal(submitter.replicated, encodedV8) {
		t.Fatal("clustered CreateCollection mutated replicated response bytes")
	}
}

func TestClientCreateCollectionRequiresDocumentConstraintsCapability(t *testing.T) {
	clientConn, serverConn := net.Pipe()
	defer func() { _ = clientConn.Close() }()
	defer func() { _ = serverConn.Close() }()

	gotRequest := make(chan iwire.Header, 1)
	serverDone := make(chan struct{})
	go func() {
		defer close(serverDone)
		limits := iwire.DefaultLimits()
		hdr, _, err := readFrame(serverConn, limits)
		if err != nil {
			t.Errorf("server readFrame(hello): %v", err)
			return
		}
		if hdr.Type != iwire.FrameHello {
			t.Errorf("first frame type = %d, want FrameHello", hdr.Type)
			return
		}
		// Respond with FrameHelloOK omitting document_constraints_versions.
		body, err := iwire.AppendSection(nil, iwire.Section{
			ID:    iwire.SectionCapabilitySet,
			Bytes: appendStringMap(nil, map[string]string{"protocol": "treedb-native-wire"}),
		})
		if err != nil {
			t.Errorf("AppendSection: %v", err)
			return
		}
		if err := writeFrame(serverConn, iwire.Header{Type: iwire.FrameHelloOK, StreamID: hdr.StreamID, RequestID: hdr.RequestID}, body); err != nil {
			t.Errorf("writeFrame(HelloOK): %v", err)
			return
		}
		// Wait briefly for any unexpected create frame.
		_ = serverConn.SetReadDeadline(time.Now().Add(150 * time.Millisecond))
		nextHdr, _, err := readFrame(serverConn, limits)
		if err == nil {
			gotRequest <- nextHdr
		}
	}()

	client := NewClient(clientConn)
	defer func() { _ = client.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}
	if client.documentConstraintsNegotiated {
		t.Fatal("client erroneously marked document_constraints negotiated")
	}

	_, err := client.CreateCollection(ctx, collections.CollectionMeta{
		Name: "unnegotiated_dc",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatJSON,
			DocumentConstraints: &collections.DocumentConstraints{
				Columns: []collections.DocumentColumnConstraint{
					{Name: "id", Type: collections.RowColInt64, NotNull: true, PrimaryKey: true},
				},
			},
		},
	})
	if err == nil {
		t.Fatal("CreateCollection with DocumentConstraints succeeded without negotiated capability, want ErrUnsupportedFeature")
	}
	var perr *iwire.ProtocolError
	if !errors.As(err, &perr) || perr.Code != iwire.ErrUnsupportedFeature {
		t.Fatalf("CreateCollection err = %v, want ErrUnsupportedFeature", err)
	}
	select {
	case hdr := <-gotRequest:
		t.Fatalf("unexpected frame sent to server without capability: %+v", hdr)
	case <-serverDone:
	}
}

func TestRejectedSecondHelloPreservesDocumentConstraintsCapability(t *testing.T) {
	dc := &collections.DocumentConstraints{
		Columns: []collections.DocumentColumnConstraint{
			{Name: "id", Type: collections.RowColInt64, NotNull: true, PrimaryKey: true},
		},
		OrderedPrimaryKeyIDs: true,
	}
	_, server, mgr, _ := serveCollectionPipeWithServer(t)
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "hello_preserve_dc",
		Options: collections.CollectionOptions{
			Engine:              collections.EngineDocument,
			DocumentFormat:      collections.DocumentFormatJSON,
			DocumentConstraints: dc,
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	validHello, err := iwire.AppendSection(nil, iwire.Section{
		ID:    iwire.SectionCapabilitySet,
		Bytes: appendStringMap(nil, map[string]string{documentConstraintsCapabilityKey: documentConstraintsCapabilityVersion}),
	})
	if err != nil {
		t.Fatalf("AppendSection(validHello): %v", err)
	}
	state := &connState{}
	if err := server.validateHelloBody(validHello, state); err != nil {
		t.Fatalf("validateHelloBody(validHello): %v", err)
	}
	if !state.documentConstraints {
		t.Fatal("expected state.documentConstraints=true after valid Hello")
	}

	// Rejected second Hello omitting document_constraints_versions with invalid compression codec 255.
	badHello, err := iwire.AppendSection(nil, iwire.Section{
		ID:    iwire.SectionCompression,
		Bytes: []byte{255},
	})
	if err != nil {
		t.Fatalf("AppendSection(badHello): %v", err)
	}
	if err := server.validateHelloBody(badHello, state); err == nil {
		t.Fatal("validateHelloBody(badHello) succeeded, want error")
	}
	if !state.documentConstraints {
		t.Fatal("rejected second Hello cleared state.documentConstraints")
	}

	// ListCollections must still return v8 with DocumentConstraints intact.
	listResp, err := server.handleListCollectionsForState(state)
	if err != nil {
		t.Fatalf("handleListCollectionsForState: %v", err)
	}
	listVec, err := iwire.DecodeByteVector(listResp[0].Bytes, server.limits)
	if err != nil || listVec.Len() != 1 {
		t.Fatalf("DecodeByteVector: len=%d err=%v", listVec.Len(), err)
	}
	item, _ := listVec.Item(0)
	if !bytes.Contains(item, []byte(`"version":8`)) {
		t.Fatalf("expected v8 metadata payload after rejected Hello, got %q", item)
	}
	decoded, err := decodeCollectionMeta(item)
	if err != nil {
		t.Fatalf("decodeCollectionMeta: %v", err)
	}
	if !reflect.DeepEqual(decoded.Options.DocumentConstraints, dc) {
		t.Fatalf("decoded DocumentConstraints = %+v, want %+v", decoded.Options.DocumentConstraints, dc)
	}
}

func TestMetadataCommandsPreserveAllMetricsAndHalfPrecisionQuantizedCodecs(t *testing.T) {
	client, _, _ := serveCollectionPipe(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}

	metrics := []struct {
		name   string
		metric collections.VectorMetric
	}{
		{"cosine", collections.VectorMetricCosine},
		{"l2", collections.VectorMetricL2},
		{"inner_product", collections.VectorMetricInnerProduct},
	}
	for _, m := range metrics {
		colName := "vec_meta_" + m.name
		meta, err := client.CreateCollection(ctx, collections.CollectionMeta{
			Name: colName,
			VectorIndexes: []collections.VectorIndexDefinition{{
				Name:       "emb",
				Field:      "emb",
				Metric:     m.metric,
				Dimensions: 16,
				Strategy:   collections.VectorIndexStrategyColumnGraph,
				QuantizedIndexes: []collections.QuantizedVectorIndexDefinition{
					{Name: "q_u8", Codec: collections.QuantizedVectorCodecScalarU8},
					{Name: "q_fp16", Codec: "fp16"},
					{Name: "q_bf16", Codec: "bf16"},
					{Name: "q_rabitq", Codec: "rabitq_1bit"},
				},
			}},
		})
		if err != nil {
			t.Fatalf("CreateCollection(%s): %v", colName, err)
		}
		if len(meta.VectorIndexes) != 1 {
			t.Fatalf("%s vector indexes=%+v", colName, meta.VectorIndexes)
		}
		got := meta.VectorIndexes[0]
		if got.Metric != m.metric || len(got.QuantizedIndexes) != 4 ||
			got.QuantizedIndexes[0].Codec != collections.QuantizedVectorCodecScalarU8 ||
			got.QuantizedIndexes[1].Codec != collections.QuantizedVectorCodecFloat16 ||
			got.QuantizedIndexes[2].Codec != collections.QuantizedVectorCodecBFloat16 ||
			got.QuantizedIndexes[3].Codec != "rabitq_1bit" {
			t.Fatalf("%s round-trip mismatch: %+v", colName, got)
		}

		updated, err := client.CreateVectorIndex(ctx, colName, collections.VectorIndexDefinition{
			Name:       "emb2",
			Field:      "emb2",
			Metric:     m.metric,
			Dimensions: 8,
			Strategy:   collections.VectorIndexStrategyColumnGraph,
			QuantizedIndexes: []collections.QuantizedVectorIndexDefinition{
				{Name: "q_fp16_online", Codec: collections.QuantizedVectorCodecFloat16},
				{Name: "q_bf16_online", Codec: collections.QuantizedVectorCodecBFloat16},
			},
		})
		if err != nil {
			t.Fatalf("CreateVectorIndex(%s): %v", colName, err)
		}
		if len(updated.VectorIndexes) != 2 || len(updated.VectorIndexes[1].QuantizedIndexes) != 2 ||
			updated.VectorIndexes[1].QuantizedIndexes[0].Codec != collections.QuantizedVectorCodecFloat16 ||
			updated.VectorIndexes[1].QuantizedIndexes[1].Codec != collections.QuantizedVectorCodecBFloat16 {
			t.Fatalf("CreateVectorIndex(%s) round-trip mismatch: %+v", colName, updated.VectorIndexes)
		}
	}
}

func TestMetadataRequiresRLS_NegotiationAndCreateRejection(t *testing.T) {
	// PRRT_kwDOWSOVKs7Kfg14:
	// 1. CreateCollection explicitly rejects server-owned RequiresRLS (never silently
	//    dropping it in V5/V6 or accepting it in V7).
	// 2. ListCollections and CreateIndex (including saved idempotency replies)
	//    round-trip RequiresRLS=true cleanly for upgraded peers and adapt cleanly
	//    without requires_rls for legacy peers.
	client, server, mgr, _ := serveCollectionPipeWithServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}
	if !client.requiresRLSNegotiated {
		t.Fatal("expected upgraded client to negotiate requires_rls_versions")
	}

	// 1a. Client CreateCollection rejects RequiresRLS=true explicitly.
	if _, err := client.CreateCollection(ctx, collections.CollectionMeta{
		Name:        "reject_client_rls",
		RequiresRLS: true,
	}); nativeCodeOf(err) != iwire.ErrInvalidCommand {
		t.Fatalf("client CreateCollection(RequiresRLS=true) err=%v code=%d, want ErrInvalidCommand", err, nativeCodeOf(err))
	}

	// 1b. Raw V7 wire CreateCollection rejects RequiresRLS=true on server decode.
	rawCreateV7, err := encodeCollectionMeta(collections.CollectionMeta{
		Name:        "reject_wire_rls",
		RequiresRLS: true,
	})
	if err != nil {
		t.Fatalf("encodeCollectionMeta(RequiresRLS=true): %v", err)
	}
	if rawCreateV7[0] != 7 {
		t.Fatalf("expected V7 wire encoding for RequiresRLS=true, got version %d", rawCreateV7[0])
	}
	if _, err := decodeCollectionMetaForPurpose(rawCreateV7, true); nativeCodeOf(err) != iwire.ErrInvalidCommand {
		t.Fatalf("decodeCollectionMetaForPurpose(create=true, RequiresRLS=true) err=%v code=%d, want ErrInvalidCommand", err, nativeCodeOf(err))
	}
	// Response decode (create=false) must succeed and preserve RequiresRLS=true.
	decResp, err := decodeCollectionMeta(rawCreateV7)
	if err != nil || !decResp.RequiresRLS || decResp.Name != "reject_wire_rls" {
		t.Fatalf("decodeCollectionMeta(RequiresRLS=true) = (%+v, %v), want RequiresRLS=true", decResp, err)
	}

	// 2. Create one protected (RequiresRLS=true) and one normal collection in manager.
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:        "rls_protected",
		RequiresRLS: true,
		Options:     collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection(rls_protected): %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "plain_col",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection(plain_col): %v", err)
	}

	// 2a. Upgraded peer ListCollections preserves RequiresRLS=true without canonical error.
	listed, err := client.ListCollections(ctx)
	if err != nil {
		t.Fatalf("upgraded ListCollections: %v", err)
	}
	byName := make(map[string]collections.CollectionMeta, len(listed))
	for _, m := range listed {
		byName[m.Name] = m
	}
	if !byName["rls_protected"].RequiresRLS {
		t.Fatalf("upgraded ListCollections lost RequiresRLS on rls_protected: %+v", byName["rls_protected"])
	}
	if byName["plain_col"].RequiresRLS {
		t.Fatalf("upgraded ListCollections set RequiresRLS on plain_col: %+v", byName["plain_col"])
	}

	// 2b. Legacy peer (requiresRLS=false) ListCollections succeeds with decodable payload
	//     and omits requires_rls from wire bytes.
	legacyState := &connState{hello: true, documentConstraints: false, requiresRLS: false}
	upgradedState := &connState{hello: true, documentConstraints: true, requiresRLS: true}
	legacyListSecs, err := server.handleListCollectionsForState(legacyState)
	if err != nil {
		t.Fatalf("legacy handleListCollectionsForState: %v", err)
	}
	if bytes.Contains(legacyListSecs[0].Bytes, []byte(`"requires_rls"`)) {
		t.Fatalf("legacy ListCollections leaked requires_rls in wire bytes")
	}
	legacyMetas, err := decodeCollectionMetaVector(legacyListSecs[0].Bytes, server.limits)
	if err != nil || len(legacyMetas) != 2 {
		t.Fatalf("decodeCollectionMetaVector(legacy) = (len=%d, err=%v), want (2, nil)", len(legacyMetas), err)
	}
	for _, m := range legacyMetas {
		if m.RequiresRLS {
			t.Fatalf("legacy ListCollections decoded RequiresRLS=true for %q", m.Name)
		}
	}

	// 3. CreateIndex on RequiresRLS=true collection (with policy configured so
	//    OpenCollection succeeds):
	//    - Legacy peer executes CreateIndex (commit succeeds, response adapted without requires_rls).
	//    - Upgraded peer replays the SAME idempotency key and gets RequiresRLS=true from saved reply.
	//    - Upgraded peer executes a second CreateIndex and legacy peer replays it cleanly.
	mgr.SetCollectionRLSPolicy("rls_protected", collections.RLSPolicy{Enabled: true, TenantField: "tenant"})
	idxDef1 := collections.IndexDefinition{Name: "idx_a", Field: "a", ValueType: collections.IndexValueString}
	encIdx1, err := encodeIndexDefinition(idxDef1)
	if err != nil {
		t.Fatalf("encodeIndexDefinition(idx_a): %v", err)
	}
	reqIdx1 := []iwire.Section{
		{ID: iwire.SectionIdempotencyKey, Bytes: []byte("rls-create-idx-1")},
		collectionNameRef("rls_protected"),
		{ID: iwire.SectionIndexDefinition, Bytes: encIdx1},
	}
	legResp1, err := server.handleCreateIndex(legacyState, reqIdx1)
	if err != nil {
		t.Fatalf("legacy handleCreateIndex(idx_a): %v", err)
	}
	if bytes.Contains(legResp1[0].Bytes, []byte(`"requires_rls"`)) {
		t.Fatalf("legacy CreateIndex response leaked requires_rls")
	}
	legMeta1, err := decodeCollectionMeta(legResp1[0].Bytes)
	if err != nil || legMeta1.RequiresRLS || len(legMeta1.Indexes) != 1 || legMeta1.Indexes[0].Name != "idx_a" {
		t.Fatalf("legacy CreateIndex decoded = (%+v, %v), want idx_a with RequiresRLS=false", legMeta1, err)
	}
	upgReplay1, err := server.handleCreateIndex(upgradedState, reqIdx1)
	if err != nil {
		t.Fatalf("upgraded idempotency replay handleCreateIndex(idx_a): %v", err)
	}
	upgMeta1, err := decodeCollectionMeta(upgReplay1[0].Bytes)
	if err != nil || !upgMeta1.RequiresRLS || len(upgMeta1.Indexes) != 1 || upgMeta1.Indexes[0].Name != "idx_a" {
		t.Fatalf("upgraded replay CreateIndex decoded = (%+v, %v), want idx_a with RequiresRLS=true", upgMeta1, err)
	}

	idxDef2 := collections.IndexDefinition{Name: "idx_b", Field: "b", ValueType: collections.IndexValueString}
	encIdx2, err := encodeIndexDefinition(idxDef2)
	if err != nil {
		t.Fatalf("encodeIndexDefinition(idx_b): %v", err)
	}
	reqIdx2 := []iwire.Section{
		{ID: iwire.SectionIdempotencyKey, Bytes: []byte("rls-create-idx-2")},
		collectionNameRef("rls_protected"),
		{ID: iwire.SectionIndexDefinition, Bytes: encIdx2},
	}
	upgResp2, err := server.handleCreateIndex(upgradedState, reqIdx2)
	if err != nil {
		t.Fatalf("upgraded handleCreateIndex(idx_b): %v", err)
	}
	upgMeta2, err := decodeCollectionMeta(upgResp2[0].Bytes)
	if err != nil || !upgMeta2.RequiresRLS || len(upgMeta2.Indexes) != 2 {
		t.Fatalf("upgraded CreateIndex(idx_b) decoded = (%+v, %v), want 2 indexes with RequiresRLS=true", upgMeta2, err)
	}
	legReplay2, err := server.handleCreateIndex(legacyState, reqIdx2)
	if err != nil {
		t.Fatalf("legacy idempotency replay handleCreateIndex(idx_b): %v", err)
	}
	if bytes.Contains(legReplay2[0].Bytes, []byte(`"requires_rls"`)) {
		t.Fatalf("legacy replay CreateIndex response leaked requires_rls")
	}
	legMeta2, err := decodeCollectionMeta(legReplay2[0].Bytes)
	if err != nil || legMeta2.RequiresRLS || len(legMeta2.Indexes) != 2 {
		t.Fatalf("legacy replay CreateIndex(idx_b) decoded = (%+v, %v), want 2 indexes with RequiresRLS=false", legMeta2, err)
	}
}
