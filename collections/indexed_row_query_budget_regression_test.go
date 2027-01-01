package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	treedb "treedb.dev"
)

func TestBoundedBSONExtJSON_MaxInt64NoOverflow(t *testing.T) {
	emptyDoc, err := bson.Marshal(bson.D{})
	if err != nil {
		t.Fatalf("marshal empty bson: %v", err)
	}
	nonEmptyDoc, err := bson.Marshal(bson.D{{Key: "k", Value: "v"}, {Key: "n", Value: int32(7)}})
	if err != nil {
		t.Fatalf("marshal bson: %v", err)
	}
	for _, limit := range []int64{math.MaxInt64, math.MaxInt64 - 1} {
		for _, tc := range []struct {
			name string
			raw  bson.Raw
		}{
			{name: "empty", raw: emptyDoc},
			{name: "non_empty", raw: nonEmptyDoc},
		} {
			gotCanon, err := AppendBSONExtJSONWithMaxBytes(nil, tc.raw, limit)
			if err != nil {
				t.Fatalf("AppendBSONExtJSONWithMaxBytes(%s, %d): %v", tc.name, limit, err)
			}
			if len(gotCanon) == 0 || gotCanon[0] != '{' {
				t.Fatalf("canonical extjson(%s, %d) = %q, want JSON object", tc.name, limit, gotCanon)
			}
			gotRelaxed, err := AppendBSONRelaxedExtJSONWithMaxBytes(nil, tc.raw, limit)
			if err != nil {
				t.Fatalf("AppendBSONRelaxedExtJSONWithMaxBytes(%s, %d): %v", tc.name, limit, err)
			}
			if len(gotRelaxed) == 0 || gotRelaxed[0] != '{' {
				t.Fatalf("relaxed extjson(%s, %d) = %q, want JSON object", tc.name, limit, gotRelaxed)
			}
		}
	}
}

func TestAppendBSONExtJSONWithMaxBytes_ZeroIsUncapped(t *testing.T) {
	emptyDoc, err := bson.Marshal(bson.D{})
	if err != nil {
		t.Fatalf("marshal empty bson: %v", err)
	}
	nonEmptyDoc, err := bson.Marshal(bson.D{{Key: "k", Value: "v"}, {Key: "n", Value: int32(7)}})
	if err != nil {
		t.Fatalf("marshal bson: %v", err)
	}
	wantNonEmpty, err := bson.MarshalExtJSON(bson.Raw(nonEmptyDoc), true, false)
	if err != nil {
		t.Fatalf("bson.MarshalExtJSON: %v", err)
	}

	prefix := []byte("PRE:")
	gotEmpty, err := AppendBSONExtJSONWithMaxBytes(append([]byte(nil), prefix...), emptyDoc, 0)
	if err != nil {
		t.Fatalf("AppendBSONExtJSONWithMaxBytes(prefix, {}, 0): %v", err)
	}
	if want := "PRE:{}"; string(gotEmpty) != want {
		t.Fatalf("got %q, want %q", gotEmpty, want)
	}

	gotNonEmpty, err := AppendBSONExtJSONWithMaxBytes(nil, nonEmptyDoc, 0)
	if err != nil {
		t.Fatalf("AppendBSONExtJSONWithMaxBytes(nil, nonEmpty, 0): %v", err)
	}
	if !bytes.Equal(gotNonEmpty, wantNonEmpty) {
		t.Fatalf("got %q, want %q", gotNonEmpty, wantNonEmpty)
	}

	// Negative maxBytes still fails closed on the exported canonical wrapper.
	if _, err := AppendBSONExtJSONWithMaxBytes(nil, emptyDoc, -1); !errors.Is(err, ErrIndexedRawDocBudgetExceeded) {
		t.Fatalf("AppendBSONExtJSONWithMaxBytes({}, -1) = %v, want ErrIndexedRawDocBudgetExceeded", err)
	}
	// Internal canonical and exported relaxed bounded helpers preserve strict 0 rejection.
	if _, err := appendBSONExtJSONWithMaxBytes(nil, emptyDoc, 0); !errors.Is(err, ErrIndexedRawDocBudgetExceeded) {
		t.Fatalf("appendBSONExtJSONWithMaxBytes({}, 0) = %v, want ErrIndexedRawDocBudgetExceeded", err)
	}
	if _, err := AppendBSONRelaxedExtJSONWithMaxBytes(nil, emptyDoc, 0); !errors.Is(err, ErrIndexedRawDocBudgetExceeded) {
		t.Fatalf("AppendBSONRelaxedExtJSONWithMaxBytes({}, 0) = %v, want ErrIndexedRawDocBudgetExceeded", err)
	}
}

func TestTemplateV1InputEnvelopeRLS_BoundedBeforeMaterialization(t *testing.T) {
	_, mgr := openRLSTestManager(t)
	meta := &CollectionMeta{
		Name:    "rls_td1i_bounded",
		Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	rawJSON := []byte(`{"tenant_id":"t1","blob":"` + strings.Repeat("a", 8192) + `"}`)
	envelope, err := EncodeTemplateV1DocumentJSON(rawJSON)
	if err != nil {
		t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
	}
	if !hasTemplateV1Magic(envelope, templateV1InputMagic) {
		t.Fatalf("expected TD1I input envelope magic")
	}

	policy := RLSPolicy{Enabled: true, TenantField: "tenant_id"}
	principal := Principal{TenantID: "t1"}

	// Cap strictly smaller than expanded JSON must fail with ErrIndexedRawDocBudgetExceeded
	// during measurement before allocating output JSON.
	allowed, err := col.CheckRLSReadBounded(context.Background(), principal, policy, envelope, 256)
	if !errors.Is(err, ErrIndexedRawDocBudgetExceeded) || allowed {
		t.Fatalf("CheckRLSReadBounded(cap=256) = (%v, %v), want (false, ErrIndexedRawDocBudgetExceeded)", allowed, err)
	}
	// Pre-sized dst scratch must not be written to when measurement rejects.
	var scratch [64]byte
	out, err := materializeTemplateV1InputEnvelopeJSONBounded(envelope, scratch[:0], 256)
	if !errors.Is(err, ErrIndexedRawDocBudgetExceeded) || out != nil {
		t.Fatalf("materializeTemplateV1InputEnvelopeJSONBounded(cap=256) = (%q, %v), want (nil, ErrIndexedRawDocBudgetExceeded)", out, err)
	}
	// Sufficient cap succeeds.
	allowed, err = col.CheckRLSReadBounded(context.Background(), principal, policy, envelope, int64(len(rawJSON)+64))
	if err != nil || !allowed {
		t.Fatalf("CheckRLSReadBounded(sufficient) = (%v, %v), want (true, nil)", allowed, err)
	}
}

func TestIndexedRowQuery_NativeInlineChargeReentrantReadNoCorruption(t *testing.T) {
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")
	dir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileDurable, dir)
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold, opts.MaxWALBytes = 1<<30, -1
	opts.BackgroundCheckpointInterval, opts.BackgroundCheckpointIdleDuration = -1, -1
	opts.BackgroundIndexVacuumInterval = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = owner.Close() }()

	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	native, err := NewNativeJSONManager(backend)
	if err != nil {
		t.Fatalf("NewNativeJSONManager: %v", err)
	}
	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	meta := &CollectionMeta{
		Name: "native_inline_reentrant",
		Indexes: []IndexDefinition{
			{Name: "idx_grp", Field: "grp", ValueType: IndexValueString},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	doc1 := []byte(`{"grp":"g1","payload":"FIRST_ROW_DATA_` + strings.Repeat("1", 120) + `"}`)
	doc2 := []byte(`{"grp":"g2","payload":"SECOND_ROW_DATA_` + strings.Repeat("2", 120) + `"}`)
	if _, err := col.Insert([]byte("k1"), doc1); err != nil {
		t.Fatalf("Insert k1: %v", err)
	}
	if _, err := col.Insert([]byte("k2"), doc2); err != nil {
		t.Fatalf("Insert k2: %v", err)
	}
	if err := owner.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	readView, err := native.Capture(meta.Name)
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}
	defer func() { _ = readView.Close() }()

	var live int64
	reentrantDone := false
	req := IndexedRowQueryRequest{
		Predicates: []IndexedScalarPredicate{
			{IndexName: "idx_grp", Op: IndexedPredicateEq, Value: "g1"},
		},
		IncludeRawDoc: true,
		ChargeLiveRawBytes: func(delta int64) error {
			live += delta
			if delta > 0 && !reentrantDone {
				reentrantDone = true
				// Reentrantly read another row on the SAME NativeJSONRead view
				// while r.mu is unlocked to overwrite its shared leaf scratch.
				other, gErr := readView.Get([]byte("k2"))
				if gErr != nil {
					return gErr
				}
				if !bytes.Equal(other, doc2) {
					return errors.New("reentrant Get(k2) mismatch")
				}
			}
			return nil
		},
	}
	var visited [][]byte
	_, _, err = col.queryNativeReadRowsWithIndexes(context.Background(), readView, req, IndexedPredicateAnd, nil, nil, nil, nil, nil, func(row IndexedRowResult) (bool, error) {
		visited = append(visited, bytes.Clone(row.RawDoc))
		return true, nil
	})
	if err != nil {
		t.Fatalf("queryNativeReadRowsWithIndexes: %v", err)
	}
	if !reentrantDone {
		t.Fatalf("expected reentrant read callback to fire on inline row")
	}
	if live != 0 {
		t.Fatalf("final live charged bytes = %d, want 0", live)
	}
	if len(visited) != 1 || !bytes.Equal(visited[0], doc1) {
		t.Fatalf("visited[0] = %q, want %q", visited, doc1)
	}
}

func TestIndexedRowQuery_ReconstructedColumnLiveChargeReconciled(t *testing.T) {
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")
	bigText := strings.Repeat("X", 2048)

	runMode := func(t *testing.T, useNative bool) {
		t.Helper()
		var (
			mgr *CollectionManager
			col *Collection
		)
		meta := &CollectionMeta{
			Name: "col_recon_charge",
			Options: CollectionOptions{
				DocumentFormat: DocumentFormatJSON,
				ColumnStore: &ColumnStoreConfig{
					Enabled: true,
					Columns: []ColumnStoreColumn{
						{Name: "big", Path: "big", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
					},
					RetainedPayload:         ColumnRetainedPayloadNonColumn,
					RetainedPayloadEncoding: ColumnRetainedPayloadEncodingJSON,
					Reconstruction:          ColumnReconstructionRetainedPayloadAndColumns,
				},
			},
		}
		doc := []byte(`{"grp":"g1","big":"` + bigText + `","s":1}`)
		if useNative {
			dir := t.TempDir()
			opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
			opts.MemtableMode = "cow_btree"
			opts.FlushThreshold, opts.MaxWALBytes = 1<<30, -1
			opts.BackgroundCheckpointInterval, opts.BackgroundCheckpointIdleDuration = -1, -1
			opts.BackgroundIndexVacuumInterval = -1
			owner, err := treedb.Open(opts)
			if err != nil {
				t.Fatalf("treedb.Open: %v", err)
			}
			t.Cleanup(func() { _ = owner.Close() })
			backend, err := owner.NativeSemanticBackend()
			if err != nil {
				t.Fatalf("NativeSemanticBackend: %v", err)
			}
			mgr = NewCollectionManager(backend)
			t.Cleanup(func() { _ = mgr.Close() })
			nativeMeta := &CollectionMeta{
				Name: "col_recon_charge",
				Options: CollectionOptions{
					ColumnStore: &ColumnStoreConfig{
						Enabled: true,
						Columns: []ColumnStoreColumn{
							{Name: "grp", Path: "grp", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerRowAsset},
							{Name: "big", Path: "big", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerRowAsset},
						},
						RetainedPayload:         ColumnRetainedPayloadNonColumn,
						RetainedPayloadEncoding: ColumnRetainedPayloadEncodingJSON,
					},
				},
				Indexes: []IndexDefinition{
					{Name: "idx_grp", Field: "grp", ValueType: IndexValueString},
				},
			}
			if _, err := mgr.CreateCollection(nativeMeta); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			var err2 error
			col, err2 = mgr.OpenCollection(nativeMeta.Name)
			if err2 != nil {
				t.Fatalf("OpenCollection: %v", err2)
			}
			if ids, _, err := col.InsertTypedBatchWithStats(
				[][]byte{[]byte("d1")},
				[][]byte{[]byte(`{"id":"d1","s":1}`)},
				[]TypedColumnBatch{
					{Name: "grp", Strings: []string{"g1"}},
					{Name: "big", Strings: []string{bigText}},
				},
			); err != nil || len(ids) != 1 {
				t.Fatalf("InsertTypedBatchWithStats: ids=%v err=%v", ids, err)
			}
			if err := owner.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint: %v", err)
			}
		} else {
			dir := t.TempDir()
			d := evolveSidecarOpenDB(t, dir)
			t.Cleanup(func() { _ = d.Close() })
			mgr = NewCollectionManager(d)
			t.Cleanup(func() { _ = mgr.Close() })
			if _, err := mgr.CreateCollection(meta); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			var err error
			col, err = mgr.OpenCollection(meta.Name)
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}
			if _, err := col.Insert([]byte("d1"), doc); err != nil {
				t.Fatalf("Insert: %v", err)
			}
			if _, err := col.CreateIndex(IndexDefinition{Name: "idx_grp", Field: "grp", ValueType: IndexValueString}); err != nil {
				t.Fatalf("CreateIndex: %v", err)
			}
		}

		// 1. Sufficient budget: visitor must observe live charge == reconstructed length,
		//    and peak live charge during reconstruction must account for BOTH retained
		//    payload + reconstructed buffer simultaneously before dropping back.
		var live, peakLive, seenLiveInVisit int64
		var gotLen int64
		_, err := col.VisitRowsWithIndexes(context.Background(), IndexedRowQueryRequest{
			Predicates: []IndexedScalarPredicate{
				{IndexName: "idx_grp", Op: IndexedPredicateEq, Value: "g1"},
			},
			IncludeRawDoc: true,
			ChargeLiveRawBytes: func(delta int64) error {
				live += delta
				if live > peakLive {
					peakLive = live
				}
				return nil
			},
		}, func(row IndexedRowResult) (bool, error) {
			seenLiveInVisit = live
			gotLen = int64(len(row.RawDoc))
			var m map[string]any
			if uErr := json.Unmarshal(row.RawDoc, &m); uErr != nil {
				return false, uErr
			}
			if m["big"] != bigText {
				return false, errors.New("reconstructed big field mismatch")
			}
			return true, nil
		})
		if err != nil {
			t.Fatalf("QueryRowsWithIndexesVisitContext(sufficient): %v", err)
		}
		if gotLen < int64(len(bigText)) {
			t.Fatalf("gotLen = %d, want >= %d", gotLen, len(bigText))
		}
		if seenLiveInVisit != gotLen {
			t.Fatalf("live charge inside visitor = %d, want reconstructed length %d", seenLiveInVisit, gotLen)
		}
		if peakLive <= gotLen {
			t.Fatalf("peakLive during reconstruction = %d, want > reconstructed length %d (retained + reconstructed both live)", peakLive, gotLen)
		}
		if live != 0 {
			t.Fatalf("final live charge = %d, want 0", live)
		}

		// 2. Budget strictly between small retained JSON (~16 bytes) and reconstructed
		//    document (~2080 bytes) must reject BEFORE reaching the visitor (even with a
		//    residual filter that would drop the row, and with RemainingDecodeBytes set)
		//    and release all charges.
		for _, withResidual := range []bool{false, true} {
			live = 0
			budget := int64(256)
			visitorCalled := false
			req := IndexedRowQueryRequest{
				Predicates: []IndexedScalarPredicate{
					{IndexName: "idx_grp", Op: IndexedPredicateEq, Value: "g1"},
				},
				IncludeRawDoc: true,
				ChargeLiveRawBytes: func(delta int64) error {
					if live+delta > budget {
						return ErrIndexedRawDocBudgetExceeded
					}
					live += delta
					return nil
				},
				RemainingDecodeBytes: func() (int64, error) {
					return budget - live, nil
				},
			}
			if withResidual {
				req.ResidualFilter = &IndexPartialFilter{
					Conditions: []IndexPartialCondition{
						{Field: "s", Op: IndexPartialOpEq, Value: int64(999)}, // would drop row if reached
					},
				}
			}
			_, err = col.VisitRowsWithIndexes(context.Background(), req, func(row IndexedRowResult) (bool, error) {
				visitorCalled = true
				return true, nil
			})
			if !errors.Is(err, ErrIndexedRawDocBudgetExceeded) {
				t.Fatalf("VisitRowsWithIndexes(tight budget, residual=%v) err = %v, want ErrIndexedRawDocBudgetExceeded", withResidual, err)
			}
			if visitorCalled {
				t.Fatalf("visitor must not be called when reconstructed doc exceeds live budget (residual=%v)", withResidual)
			}
			if live != 0 {
				t.Fatalf("final live charge after rejection (residual=%v) = %d, want 0", withResidual, live)
			}
		}
	}

	t.Run("native", func(t *testing.T) { runMode(t, true) })
	t.Run("legacy", func(t *testing.T) { runMode(t, false) })
}

func TestIndexedRowQuery_TemplateV1RLSIgnoresMaxRawDocBytes(t *testing.T) {
	_, mgr := openRLSTestManager(t)
	meta := &CollectionMeta{
		Name: "td1_rls_max_raw_cap",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatTemplateV1,
		},
		Indexes: []IndexDefinition{
			{Name: "idx_k", Field: "k", ValueType: IndexValueString},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	mgr.SetCollectionRLSPolicy(meta.Name, RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
	})
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	// Long repeated field names compress heavily in stored TD1D while expanding
	// significantly in temporary JSON during RLS evaluation.
	var sb strings.Builder
	sb.WriteString(`{"tenant_id":"t1","k":"v1"`)
	for i := 0; i < 40; i++ {
		sb.WriteString(`,"very_long_template_field_name_for_compression_ratio_`)
		sb.WriteByte(byte('a' + (i / 26)))
		sb.WriteByte(byte('a' + (i % 26)))
		sb.WriteString(`":1`)
	}
	sb.WriteByte('}')
	expandedJSON := []byte(sb.String())
	encoded, err := EncodeTemplateV1DocumentJSON(expandedJSON)
	if err != nil {
		t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
	}
	ctx := WithPrincipal(context.Background(), Principal{TenantID: "t1"})
	if _, err := col.InsertContext(ctx, []byte("d1"), encoded); err != nil {
		t.Fatalf("InsertContext: %v", err)
	}

	// Measure stored TD1D raw payload size.
	probe, err := col.QueryRowsWithIndexes(ctx, IndexedRowQueryRequest{
		Predicates: []IndexedScalarPredicate{
			{IndexName: "idx_k", Op: IndexedPredicateEq, Value: "v1"},
		},
		IncludeRawDoc: true,
	})
	if err != nil || len(probe.Rows) != 1 {
		t.Fatalf("probe query = (rows=%d, err=%v), want (1, nil)", len(probe.Rows), err)
	}
	storedLen := int64(len(probe.Rows[0].RawDoc))
	expandedLen := int64(len(expandedJSON))
	if storedLen >= expandedLen {
		t.Fatalf("expected stored TD1D (%d) < expanded JSON (%d)", storedLen, expandedLen)
	}

	// MaxRawDocBytes fits stored TD1D payload (storedLen) while being strictly
	// smaller than expanded JSON (expandedLen). RLS materialization must use
	// MaxDecodeBytes (not MaxRawDocBytes), so the query succeeds!
	res, err := col.QueryRowsWithIndexes(ctx, IndexedRowQueryRequest{
		Predicates: []IndexedScalarPredicate{
			{IndexName: "idx_k", Op: IndexedPredicateEq, Value: "v1"},
		},
		IncludeRawDoc:  true,
		MaxRawDocBytes: storedLen,
		MaxDecodeBytes: expandedLen + 128,
	})
	if err != nil || len(res.Rows) != 1 {
		t.Fatalf("QueryRowsWithIndexesContext(MaxRawDocBytes=%d < expanded=%d) = (rows=%d, err=%v), want (1, nil)",
			storedLen, expandedLen, len(res.Rows), err)
	}

	// Post-RLS raw output check still enforces MaxRawDocBytes when storedLen > MaxRawDocBytes.
	_, err = col.QueryRowsWithIndexes(ctx, IndexedRowQueryRequest{
		Predicates: []IndexedScalarPredicate{
			{IndexName: "idx_k", Op: IndexedPredicateEq, Value: "v1"},
		},
		IncludeRawDoc:  true,
		MaxRawDocBytes: storedLen - 1,
		MaxDecodeBytes: expandedLen + 128,
	})
	if !errors.Is(err, ErrIndexedRawDocBudgetExceeded) {
		t.Fatalf("QueryRowsWithIndexesContext(MaxRawDocBytes=%d) err = %v, want ErrIndexedRawDocBudgetExceeded", storedLen-1, err)
	}
}

func TestIndexedRowQuery_PendingTypedMaxScanDocsBeforeMaterialization(t *testing.T) {
	// PRRT_kwDOWSOVKs7KgrEv: Enforce MaxScanDocs before cloning/reconstructing
	// pending typed rows, while still delivering any buffered prefix before erroring
	// (or stopping cleanly if the visitor stops early).
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")
	dir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold, opts.MaxWALBytes = 1<<30, -1
	opts.BackgroundCheckpointInterval, opts.BackgroundCheckpointIdleDuration = -1, -1
	opts.BackgroundIndexVacuumInterval = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = owner.Close() }()
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	meta := &CollectionMeta{
		Name: "pending_typed_scan_quota",
		Options: CollectionOptions{
			ColumnStore: &ColumnStoreConfig{
				Enabled: true,
				Columns: []ColumnStoreColumn{
					{Name: "grp", Path: "grp", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerRowAsset},
					{Name: "big", Path: "big", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerRowAsset},
				},
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingJSON,
			},
		},
		Indexes: []IndexDefinition{
			{Name: "idx_grp", Field: "grp", ValueType: IndexValueString},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	// Do NOT checkpoint so both rows remain in pending typed delta.
	bigVal := strings.Repeat("Z", 1024)
	if ids, _, err := col.InsertTypedBatchWithStats(
		[][]byte{[]byte("d1"), []byte("d2")},
		[][]byte{[]byte(`{"id":"d1","s":1}`), []byte(`{"id":"d2","s":2}`)},
		[]TypedColumnBatch{
			{Name: "grp", Strings: []string{"g1", "g1"}},
			{Name: "big", Strings: []string{bigVal, bigVal}},
		},
	); err != nil || len(ids) != 2 {
		t.Fatalf("InsertTypedBatchWithStats: ids=%v err=%v", ids, err)
	}

	// 1. MaxScanDocs=0 with EnforceMaxScanDocs=true rejects immediately with ErrIndexedScanLimitExceeded
	//    even when MaxDecodeBytes=1 would reject reconstruction if reached first.
	_, err = col.VisitRowsWithIndexes(context.Background(), IndexedRowQueryRequest{
		Predicates: []IndexedScalarPredicate{
			{IndexName: "idx_grp", Op: IndexedPredicateEq, Value: "g1"},
		},
		IncludeRawDoc:      true,
		EnforceMaxScanDocs: true,
		MaxScanDocs:        0,
		MaxDecodeBytes:     1,
	}, func(row IndexedRowResult) (bool, error) {
		return true, nil
	})
	if !errors.Is(err, ErrIndexedScanLimitExceeded) {
		t.Fatalf("MaxScanDocs=0 err = %v, want ErrIndexedScanLimitExceeded (checked before materialization)", err)
	}

	// 2. MaxScanDocs=1 delivers row 1 to visitor and stops cleanly if visitor returns false.
	visited := 0
	_, err = col.VisitRowsWithIndexes(context.Background(), IndexedRowQueryRequest{
		Predicates: []IndexedScalarPredicate{
			{IndexName: "idx_grp", Op: IndexedPredicateEq, Value: "g1"},
		},
		IncludeRawDoc:      true,
		EnforceMaxScanDocs: true,
		MaxScanDocs:        1,
	}, func(row IndexedRowResult) (bool, error) {
		visited++
		return false, nil
	})
	if err != nil || visited != 1 {
		t.Fatalf("MaxScanDocs=1 early stop = (visited=%d, err=%v), want (1, nil)", visited, err)
	}

	// 3. MaxScanDocs=1 when visitor keeps going delivers row 1 then returns ErrIndexedScanLimitExceeded.
	visited = 0
	_, err = col.VisitRowsWithIndexes(context.Background(), IndexedRowQueryRequest{
		Predicates: []IndexedScalarPredicate{
			{IndexName: "idx_grp", Op: IndexedPredicateEq, Value: "g1"},
		},
		IncludeRawDoc:      true,
		EnforceMaxScanDocs: true,
		MaxScanDocs:        1,
	}, func(row IndexedRowResult) (bool, error) {
		visited++
		return true, nil
	})
	if !errors.Is(err, ErrIndexedScanLimitExceeded) || visited != 1 {
		t.Fatalf("MaxScanDocs=1 continue = (visited=%d, err=%v), want (1, ErrIndexedScanLimitExceeded)", visited, err)
	}
}

func TestReconstructColumnJSON_BoundedEscapedStringNestedObjectAndByteVector(t *testing.T) {
	// 1. Codex PRRT_kwDOWSOVKs7KhAkD: Escaped string ('<' expands 6x as \u003c)
	//    must be rejected before marshaling when escaped JSON exceeds maxBytes.
	escStr := strings.Repeat("<", 1024) // 1024 raw bytes -> 6146 JSON bytes
	cfgStr := ColumnStoreConfig{
		Enabled: true,
		Columns: []ColumnStoreColumn{{Name: "s", Path: "s", ValueType: ColumnStoreValueString}},
	}
	valsStr := []columnDeclaredValue{{Type: ColumnStoreValueString, Present: true, String: escStr}}
	if _, err := reconstructColumnJSONDocumentBounded(cfgStr, []byte(`{}`), valsStr, 2048); !errors.Is(err, ErrIndexedRawDocBudgetExceeded) {
		t.Fatalf("escaped string cap=2048 err=%v, want ErrIndexedRawDocBudgetExceeded", err)
	}
	gotEsc, err := reconstructColumnJSONDocumentBounded(cfgStr, []byte(`{}`), valsStr, 8192)
	if err != nil {
		t.Fatalf("escaped string sufficient cap: %v", err)
	}
	wantEsc, err := reconstructColumnJSONDocument(cfgStr, []byte(`{}`), valsStr)
	if err != nil || !bytes.Equal(gotEsc, wantEsc) {
		t.Fatalf("bounded escaped string mismatch vs unbounded: len(got)=%d len(want)=%d err=%v", len(gotEsc), len(wantEsc), err)
	}

	// 2. Autoreview PRRT_kwDOWSOVKs7KhL0o: Large retained nested object must stop
	//    encoding before exceeding budget and preserve exact escaping & key order
	//    when sufficient budget is given.
	cfgEmpty := ColumnStoreConfig{Enabled: true}
	bigRetained := []byte(`{"z":"a<b&c>d","nested":{"b":"` + strings.Repeat("v", 2048) + `","a":[1,2,3,"x<y"]}}`)
	if _, err := reconstructColumnJSONDocumentBounded(cfgEmpty, bigRetained, nil, 128); !errors.Is(err, ErrIndexedRawDocBudgetExceeded) {
		t.Fatalf("nested object cap=128 err=%v, want ErrIndexedRawDocBudgetExceeded", err)
	}
	gotNested, err := reconstructColumnJSONDocumentBounded(cfgEmpty, bigRetained, nil, 4096)
	if err != nil {
		t.Fatalf("nested object sufficient cap: %v", err)
	}
	wantNested, err := reconstructColumnJSONDocument(cfgEmpty, bigRetained, nil)
	if err != nil || !bytes.Equal(gotNested, wantNested) {
		t.Fatalf("bounded nested object mismatch:\ngot:  %s\nwant: %s\nerr:  %v", gotNested, wantNested, err)
	}

	// 3. Autoreview PRRT_kwDOWSOVKs7KhL08: Oversized ByteVector must be rejected
	//    by columnDeclaredValuesMinJSONBytes BEFORE converting into []int.
	cfgVec := ColumnStoreConfig{
		Enabled: true,
		Columns: []ColumnStoreColumn{{Name: "bv", Path: "bv", ValueType: ColumnStoreValueByteVector}},
	}
	bigBytes := bytes.Repeat([]byte{42}, 4096)
	valsVec := []columnDeclaredValue{{Type: ColumnStoreValueByteVector, Present: true, Bytes: bigBytes}}
	if _, err := reconstructColumnJSONDocumentBounded(cfgVec, []byte(`{}`), valsVec, 512); !errors.Is(err, ErrIndexedRawDocBudgetExceeded) {
		t.Fatalf("byte vector cap=512 err=%v, want ErrIndexedRawDocBudgetExceeded", err)
	}
	gotVec, err := reconstructColumnJSONDocumentBounded(cfgVec, []byte(`{}`), valsVec, 32768)
	if err != nil {
		t.Fatalf("byte vector sufficient cap: %v", err)
	}
	wantVec, err := reconstructColumnJSONDocument(cfgVec, []byte(`{}`), valsVec)
	if err != nil || !bytes.Equal(gotVec, wantVec) {
		t.Fatalf("bounded byte vector mismatch: len(got)=%d len(want)=%d err=%v", len(gotVec), len(wantVec), err)
	}
}

func TestIndexedRowQuery_PendingFullTypedRowIgnoresMaxDecodeBytes(t *testing.T) {
	// PRRT_kwDOWSOVKs7KhL1D: MaxDecodeBytes is scoped strictly to external
	// value-log decodes; an in-memory pending Full-retention typed row larger
	// than MaxDecodeBytes must succeed when MaxRawDocBytes is unlimited.
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")
	dir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold, opts.MaxWALBytes = 1<<30, -1
	opts.BackgroundCheckpointInterval, opts.BackgroundCheckpointIdleDuration = -1, -1
	opts.BackgroundIndexVacuumInterval = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = owner.Close() }()
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	meta := &CollectionMeta{
		Name: "pending_full_ignore_max_decode",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				RetainedPayload:         ColumnRetainedPayloadFull,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingJSON,
				Columns: []ColumnStoreColumn{{
					Name: "embedding", Path: "embedding", Owner: TypedStorageOwnerColumnPart,
					ValueType: ColumnStoreValueFloat32Vector, VectorDims: 2,
				}},
			},
		},
		VectorIndexes: []VectorIndexDefinition{{
			Name: "vec", Field: "embedding", Dimensions: 2,
			Metric: VectorMetricCosine, Strategy: VectorIndexStrategyColumnGraph,
		}},
		Indexes: []IndexDefinition{
			{Name: "idx_grp", Field: "grp", ValueType: IndexValueString},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	fullDoc := []byte(`{"id":"d1","grp":"g1","embedding":[1,0],"pad":"` + strings.Repeat("P", 1024) + `"}`)
	if _, err := col.Insert([]byte("d1"), fullDoc); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	res, err := col.QueryRowsWithIndexes(context.Background(), IndexedRowQueryRequest{
		Predicates: []IndexedScalarPredicate{
			{IndexName: "idx_grp", Op: IndexedPredicateEq, Value: "g1"},
		},
		IncludeRawDoc:  true,
		MaxDecodeBytes: 64, // strictly smaller than in-memory fullDoc; must NOT reject!
	})
	if err != nil || len(res.Rows) != 1 || !bytes.Equal(res.Rows[0].RawDoc, fullDoc) {
		t.Fatalf("QueryRowsWithIndexes(pending Full, MaxDecodeBytes=64) = (rows=%d, err=%v), want (1, nil)", len(res.Rows), err)
	}
}

func TestIndexedRowQuery_OrderedPageBoundsColumnReconstruction(t *testing.T) {
	// PRRT_kwDOWSOVKs7KhL0y: Ordered second-pass read bounds column reconstruction
	// output by remaining MaxRawDocBytes independently of MaxDecodeBytes.
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")
	dir := t.TempDir()
	d := evolveSidecarOpenDB(t, dir)
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()
	bigVal := strings.Repeat("Q", 2048)
	meta := &CollectionMeta{
		Name: "ord_page_recon_bound",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled: true,
				Columns: []ColumnStoreColumn{
					{Name: "big", Path: "big", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
				},
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingJSON,
				Reconstruction:          ColumnReconstructionRetainedPayloadAndColumns,
			},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	for i, k := range []string{"d1", "d2"} {
		doc := []byte(`{"grp":"g1","ord":` + string(byte('1'+i)) + `,"big":"` + bigVal + `"}`)
		if _, err := col.Insert([]byte(k), doc); err != nil {
			t.Fatalf("Insert %s: %v", k, err)
		}
	}
	if _, err := col.CreateIndex(IndexDefinition{Name: "idx_grp", Field: "grp", ValueType: IndexValueString}); err != nil {
		t.Fatalf("CreateIndex: %v", err)
	}
	// Ordered page with MaxRawDocBytes allowing 1 row (~2100B) but not 2 rows (~4200B):
	_, err = col.QueryRowsWithIndexes(context.Background(), IndexedRowQueryRequest{
		Predicates: []IndexedScalarPredicate{
			{IndexName: "idx_grp", Op: IndexedPredicateEq, Value: "g1"},
		},
		OrderBy:        []SortSpec{{Field: "ord"}},
		Limit:          2,
		IncludeRawDoc:  true,
		MaxRawDocBytes: 2500,
	})
	if !errors.Is(err, ErrIndexedRawDocBudgetExceeded) {
		t.Fatalf("ordered page 2-row recon exceeding MaxRawDocBytes err = %v, want ErrIndexedRawDocBudgetExceeded", err)
	}
	// Limit=1 fits inside 2500 bytes and succeeds.
	res, err := col.QueryRowsWithIndexes(context.Background(), IndexedRowQueryRequest{
		Predicates: []IndexedScalarPredicate{
			{IndexName: "idx_grp", Op: IndexedPredicateEq, Value: "g1"},
		},
		OrderBy:        []SortSpec{{Field: "ord"}},
		Limit:          1,
		IncludeRawDoc:  true,
		MaxRawDocBytes: 2500,
	})
	if err != nil || len(res.Rows) != 1 {
		t.Fatalf("ordered page 1-row recon = (rows=%d, err=%v), want (1, nil)", len(res.Rows), err)
	}
}

func TestAutoreview6563010547_RLSMaxDecodeInlineResidualOrderedOverlapAndSemanticStream(t *testing.T) {
	t.Run("template_v1_inline_rls_ignores_max_decode_bytes", func(t *testing.T) {
		// PRRT_kwDOWSOVKs7Khx2N: MaxDecodeBytes is scoped strictly to external
		// value-log decodes; an inline TemplateV1 document under RLS must not
		// be rejected solely because its expanded JSON exceeds MaxDecodeBytes.
		dir := t.TempDir()
		d := evolveSidecarOpenDB(t, dir)
		defer func() { _ = d.Close() }()
		mgr := NewCollectionManager(d)
		defer func() { _ = mgr.Close() }()

		meta := &CollectionMeta{
			Name: "ar6563_tpl_rls",
			Options: CollectionOptions{
				DocumentFormat: DocumentFormatTemplateV1,
			},
			Indexes: []IndexDefinition{
				{Name: "idx_grp", Field: "grp", ValueType: IndexValueString},
			},
		}
		if _, err := mgr.CreateCollection(meta); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		mgr.SetCollectionRLSPolicy(meta.Name, RLSPolicy{
			Enabled:     true,
			TenantField: "tenant",
		})
		col, err := mgr.OpenCollection(meta.Name)
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		rawJSON := []byte(`{"tenant":"t1","grp":"g1","pad":"` + strings.Repeat("A", 256) + `"}`)
		encoded, err := EncodeTemplateV1DocumentJSON(rawJSON)
		if err != nil {
			t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
		}
		ctx := WithPrincipal(context.Background(), Principal{TenantID: "t1"})
		if _, err := col.InsertContext(ctx, []byte("d1"), encoded); err != nil {
			t.Fatalf("InsertContext: %v", err)
		}
		res, err := col.QueryRowsWithIndexes(ctx, IndexedRowQueryRequest{
			Predicates: []IndexedScalarPredicate{
				{IndexName: "idx_grp", Op: IndexedPredicateEq, Value: "g1"},
			},
			IncludeRawDoc:  true,
			MaxDecodeBytes: 32, // smaller than expanded JSON; inline doc must succeed
		})
		if err != nil || len(res.Rows) != 1 {
			t.Fatalf("inline TemplateV1 RLS with small MaxDecodeBytes = (rows=%d, err=%v), want (1, nil)", len(res.Rows), err)
		}
	})

	t.Run("inline_residual_admits_before_clone_and_refunds_on_drop", func(t *testing.T) {
		// PRRT_kwDOWSOVKs7Khx2e: Inline primary rows must check live raw-byte
		// headroom BEFORE cloning even when ResidualFilter is set, and refund
		// bytes when ResidualFilter drops the row.
		dir := t.TempDir()
		opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
		opts.MemtableMode = "cow_btree"
		opts.ValueLog.PointerThreshold = 64 << 10
		owner, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("treedb.Open: %v", err)
		}
		defer func() { _ = owner.Close() }()
		backend, err := owner.NativeSemanticBackend()
		if err != nil {
			t.Fatalf("NativeSemanticBackend: %v", err)
		}
		mgr := NewCollectionManager(backend)
		defer func() { _ = mgr.Close() }()

		meta := &CollectionMeta{
			Name: "ar6563_inline_resid",
			Options: CollectionOptions{
				DocumentFormat: DocumentFormatJSON,
			},
			Indexes: []IndexDefinition{
				{Name: "idx_grp", Field: "grp", ValueType: IndexValueString},
			},
		}
		if _, err := mgr.CreateCollection(meta); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection(meta.Name)
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		doc := []byte(`{"grp":"g1","keep":false,"pad":"` + strings.Repeat("R", 512) + `"}`)
		if _, err := col.Insert([]byte("d1"), doc); err != nil {
			t.Fatalf("Insert: %v", err)
		}

		// Tight live budget (128B < len(doc)): must fail BEFORE cloning even
		// though residual would drop the row.
		var live int64
		const tightMax = 128
		_, err = col.QueryRowsWithIndexes(context.Background(), IndexedRowQueryRequest{
			Predicates: []IndexedScalarPredicate{
				{IndexName: "idx_grp", Op: IndexedPredicateEq, Value: "g1"},
			},
			ResidualFilter: &IndexPartialFilter{
				Conditions: []IndexPartialCondition{
					{Field: "keep", Op: IndexPartialOpEq, Value: true},
				},
			},
			IncludeRawDoc: true,
			ChargeLiveRawBytes: func(delta int64) error {
				if live+delta > tightMax {
					return ErrIndexedRawDocBudgetExceeded
				}
				live += delta
				return nil
			},
		})
		if !errors.Is(err, ErrIndexedRawDocBudgetExceeded) {
			t.Fatalf("inline residual exceeding live budget err = %v, want ErrIndexedRawDocBudgetExceeded", err)
		}
		if live != 0 {
			t.Fatalf("leaked live bytes after error: got %d, want 0", live)
		}

		// Sufficient live budget: residual drops row and refunds all charged bytes.
		live = 0
		var peak int64
		res, err := col.QueryRowsWithIndexes(context.Background(), IndexedRowQueryRequest{
			Predicates: []IndexedScalarPredicate{
				{IndexName: "idx_grp", Op: IndexedPredicateEq, Value: "g1"},
			},
			ResidualFilter: &IndexPartialFilter{
				Conditions: []IndexPartialCondition{
					{Field: "keep", Op: IndexPartialOpEq, Value: true},
				},
			},
			IncludeRawDoc: true,
			ChargeLiveRawBytes: func(delta int64) error {
				live += delta
				if live > peak {
					peak = live
				}
				return nil
			},
		})
		if err != nil || len(res.Rows) != 0 {
			t.Fatalf("inline residual sufficient budget = (rows=%d, err=%v), want (0, nil)", len(res.Rows), err)
		}
		if peak < int64(len(doc)) || live != 0 {
			t.Fatalf("inline residual live accounting = (peak=%d, final=%d), want (peak>=%d, final=0)", peak, live, len(doc))
		}
	})

	t.Run("ordered_pass2_overlap_headroom_and_row_locator", func(t *testing.T) {
		// PRRT_kwDOWSOVKs7Khx2Z + PRRT_kwDOWSOVKs7Khx2U:
		// Ordered pass-2 reconstruction reserves retained payload while both
		// retained and reconstructed buffers are live, and preserves the
		// legacy row-locator fast path when maxReconstructBytes > 0.
		t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")
		dir := t.TempDir()
		d := evolveSidecarOpenDB(t, dir)
		defer func() { _ = d.Close() }()
		mgr := NewCollectionManager(d)
		defer func() { _ = mgr.Close() }()

		meta := &CollectionMeta{
			Name: "ar6563_ord_overlap",
			Options: CollectionOptions{
				DocumentFormat: DocumentFormatJSON,
				ColumnStore: &ColumnStoreConfig{
					Enabled: true,
					Columns: []ColumnStoreColumn{
						{Name: "big", Path: "big", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerRowAsset},
					},
					RetainedPayload:         ColumnRetainedPayloadNonColumn,
					RetainedPayloadEncoding: ColumnRetainedPayloadEncodingJSON,
					Reconstruction:          ColumnReconstructionRetainedPayloadAndColumns,
				},
			},
		}
		if _, err := mgr.CreateCollection(meta); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection(meta.Name)
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		retPad := strings.Repeat("r", 700)
		colPad := strings.Repeat("c", 900)
		doc := []byte(`{"grp":"g1","ord":1,"ret":"` + retPad + `","big":"` + colPad + `"}`)
		if _, err := col.Insert([]byte("d1"), doc); err != nil {
			t.Fatalf("Insert: %v", err)
		}
		if _, err := col.CreateIndex(IndexDefinition{Name: "idx_grp", Field: "grp", ValueType: IndexValueString}); err != nil {
			t.Fatalf("CreateIndex: %v", err)
		}

		// Retained payload is ~730B and reconstructed doc is ~1660B; combined
		// peak during reconstruction is ~2390B. A liveMax of 2000B exceeds
		// reconstructed alone (1660B) yet MUST fail because retained+reconstructed
		// overlap simultaneously while live.
		var live int64
		const overlapLiveMax = 2000
		_, err = col.QueryRowsWithIndexes(context.Background(), IndexedRowQueryRequest{
			Predicates: []IndexedScalarPredicate{
				{IndexName: "idx_grp", Op: IndexedPredicateEq, Value: "g1"},
			},
			OrderBy:       []SortSpec{{Field: "ord"}},
			Limit:         1,
			IncludeRawDoc: true,
			RemainingDecodeBytes: func() (int64, error) {
				return overlapLiveMax - live, nil
			},
			ChargeLiveRawBytes: func(delta int64) error {
				if live+delta > overlapLiveMax {
					return ErrIndexedRawDocBudgetExceeded
				}
				live += delta
				return nil
			},
		})
		if !errors.Is(err, ErrIndexedRawDocBudgetExceeded) {
			t.Fatalf("ordered recon exceeding overlapping liveMax=2000 err = %v, want ErrIndexedRawDocBudgetExceeded", err)
		}
		if live != 0 {
			t.Fatalf("ordered recon leaked live bytes on error: got %d, want 0", live)
		}

		live = 0
		const generousMax = 8192
		res, err := col.QueryRowsWithIndexes(context.Background(), IndexedRowQueryRequest{
			Predicates: []IndexedScalarPredicate{
				{IndexName: "idx_grp", Op: IndexedPredicateEq, Value: "g1"},
			},
			OrderBy:       []SortSpec{{Field: "ord"}},
			Limit:         1,
			IncludeRawDoc: true,
			RemainingDecodeBytes: func() (int64, error) {
				return generousMax - live, nil
			},
			ChargeLiveRawBytes: func(delta int64) error {
				if live+delta > generousMax {
					return ErrIndexedRawDocBudgetExceeded
				}
				live += delta
				return nil
			},
		})
		if err != nil || len(res.Rows) != 1 {
			t.Fatalf("ordered recon generous budget = (rows=%d, err=%v), want (1, nil)", len(res.Rows), err)
		}
		if !bytes.Contains(res.Rows[0].RawDoc, []byte(retPad)) || !bytes.Contains(res.Rows[0].RawDoc, []byte(colPad)) {
			t.Fatalf("reconstructed doc missing expected fields: %s", res.Rows[0].RawDoc)
		}
	})

	t.Run("semantic_stream_bounded_reconstruction", func(t *testing.T) {
		// Cross-file 1: Semantic-stream retained payloads decode directly to
		// map[string]any and stream into the bounded reconstruction writer
		// without an intermediate json.Marshal allocation.
		t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")
		dir := t.TempDir()
		d := evolveSidecarOpenDB(t, dir)
		defer func() { _ = d.Close() }()
		mgr := NewCollectionManager(d)
		defer func() { _ = mgr.Close() }()

		meta := &CollectionMeta{
			Name: "ar6563_semstream_recon",
			Options: CollectionOptions{
				DocumentFormat: DocumentFormatJSON,
				ColumnStore: &ColumnStoreConfig{
					Enabled: true,
					Columns: []ColumnStoreColumn{
						{Name: "big", Path: "big", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerRowAsset},
					},
					RetainedPayload:         ColumnRetainedPayloadNonColumn,
					RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
					Reconstruction:          ColumnReconstructionRetainedPayloadAndColumns,
				},
			},
		}
		if _, err := mgr.CreateCollection(meta); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection(meta.Name)
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		retPad := strings.Repeat("s", 700)
		colPad := strings.Repeat("t", 900)
		doc := []byte(`{"ret":"` + retPad + `","big":"` + colPad + `"}`)
		if _, err := col.Insert([]byte("d1"), doc); err != nil {
			t.Fatalf("Insert: %v", err)
		}
		view, err := col.OpenCollectionReadView()
		if err != nil {
			t.Fatalf("OpenCollectionReadView: %v", err)
		}
		defer func() { _ = view.Close() }()

		if _, _, _, err := view.getIntoWithFormatUncheckedBounded([]byte("d1"), nil, 0, nil, nil, 512, nil); !errors.Is(err, ErrIndexedRawDocBudgetExceeded) {
			t.Fatalf("semantic-stream bounded read cap=512 err = %v, want ErrIndexedRawDocBudgetExceeded", err)
		}
		got, _, found, err := view.getIntoWithFormatUncheckedBounded([]byte("d1"), nil, 0, nil, nil, 8192, nil)
		if err != nil || !found {
			t.Fatalf("semantic-stream bounded read cap=8192 = (found=%v, err=%v), want (true, nil)", found, err)
		}
		if !bytes.Contains(got, []byte(retPad)) || !bytes.Contains(got, []byte(colPad)) {
			t.Fatalf("semantic-stream bounded doc missing expected fields: %s", got)
		}
	})
}

func TestAutoreview6563384306_RemainingOnlyOverlapZeroCopyDstAndPreCopyInline(t *testing.T) {
	t.Run("remaining_decode_only_subtracts_uncharged_retained_payload", func(t *testing.T) {
		// PRRT_kwDOWSOVKs7KifIM: Supplying RemainingDecodeBytes WITHOUT
		// ChargeLiveRawBytes must subtract uncharged live retained payloads
		// before deriving reconCap on unordered scan reconstruction.
		t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")
		dir := t.TempDir()
		d := evolveSidecarOpenDB(t, dir)
		defer func() { _ = d.Close() }()
		mgr := NewCollectionManager(d)
		defer func() { _ = mgr.Close() }()

		meta := &CollectionMeta{
			Name: "ar65633_rem_only",
			Options: CollectionOptions{
				DocumentFormat: DocumentFormatJSON,
				ColumnStore: &ColumnStoreConfig{
					Enabled: true,
					Columns: []ColumnStoreColumn{
						{Name: "big", Path: "big", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerRowAsset},
					},
					RetainedPayload:         ColumnRetainedPayloadNonColumn,
					RetainedPayloadEncoding: ColumnRetainedPayloadEncodingJSON,
					Reconstruction:          ColumnReconstructionRetainedPayloadAndColumns,
				},
			},
		}
		if _, err := mgr.CreateCollection(meta); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection(meta.Name)
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		retPad := strings.Repeat("r", 700)
		colPad := strings.Repeat("c", 900)
		doc := []byte(`{"grp":"g1","ret":"` + retPad + `","big":"` + colPad + `"}`)
		if _, err := col.Insert([]byte("d1"), doc); err != nil {
			t.Fatalf("Insert: %v", err)
		}
		if _, err := col.CreateIndex(IndexDefinition{Name: "idx_grp", Field: "grp", ValueType: IndexValueString}); err != nil {
			t.Fatalf("CreateIndex: %v", err)
		}

		// Retained payload (~720B) + reconstructed (~1650B) = ~2370B > 2000B,
		// even though reconstructed alone (1650B) < 2000B.
		_, err = col.QueryRowsWithIndexes(context.Background(), IndexedRowQueryRequest{
			Predicates: []IndexedScalarPredicate{
				{IndexName: "idx_grp", Op: IndexedPredicateEq, Value: "g1"},
			},
			IncludeRawDoc: true,
			RemainingDecodeBytes: func() (int64, error) {
				return 2000, nil
			},
		})
		if !errors.Is(err, ErrIndexedRawDocBudgetExceeded) {
			t.Fatalf("RemainingDecodeBytes-only (2000) err = %v, want ErrIndexedRawDocBudgetExceeded", err)
		}

		res, err := col.QueryRowsWithIndexes(context.Background(), IndexedRowQueryRequest{
			Predicates: []IndexedScalarPredicate{
				{IndexName: "idx_grp", Op: IndexedPredicateEq, Value: "g1"},
			},
			IncludeRawDoc: true,
			RemainingDecodeBytes: func() (int64, error) {
				return 4096, nil
			},
		})
		if err != nil || len(res.Rows) != 1 {
			t.Fatalf("RemainingDecodeBytes-only (4096) = (rows=%d, err=%v), want (1, nil)", len(res.Rows), err)
		}
		if !bytes.Contains(res.Rows[0].RawDoc, []byte(retPad)) || !bytes.Contains(res.Rows[0].RawDoc, []byte(colPad)) {
			t.Fatalf("reconstructed doc missing expected fields: %s", res.Rows[0].RawDoc)
		}
	})

	t.Run("native_undersized_dst_no_duplicate_and_persisted_inline_precap", func(t *testing.T) {
		// Cross-file 2 & 3:
		// (a) Native pending & persisted reconstruction return owned bytes
		//     directly when cap(dst) < len(out), and reuse dst when cap(dst) >= len(out).
		// (b) Persisted native inline value checks remainingInlineLiveBytes via
		//     NativeEntryAtRootBounded BEFORE copying the inline value.
		t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")
		dir := t.TempDir()
		opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
		opts.MemtableMode = "cow_btree"
		opts.ValueLog.PointerThreshold = 64 << 10
		owner, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("treedb.Open: %v", err)
		}
		defer func() { _ = owner.Close() }()
		backend, err := owner.NativeSemanticBackend()
		if err != nil {
			t.Fatalf("NativeSemanticBackend: %v", err)
		}
		mgr := NewCollectionManager(backend)
		defer func() { _ = mgr.Close() }()

		// 1. Persisted inline pre-copy cap via GetIntoWithFormatBoundedContext.
		inlMeta := &CollectionMeta{
			Name:    "ar65633_persisted_inline",
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		}
		if _, err := mgr.CreateCollection(inlMeta); err != nil {
			t.Fatalf("CreateCollection inline: %v", err)
		}
		inlCol, err := mgr.OpenCollection(inlMeta.Name)
		if err != nil {
			t.Fatalf("OpenCollection inline: %v", err)
		}
		inlDoc := []byte(`{"id":"i1","pad":"` + strings.Repeat("X", 1024) + `"}`)
		if _, err := inlCol.Insert([]byte("i1"), inlDoc); err != nil {
			t.Fatalf("Insert inline: %v", err)
		}
		if err := owner.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		_, _, _, err = inlCol.GetIntoWithFormatBoundedContext(context.Background(), []byte("i1"), make([]byte, 0, 16), 0, func() (int64, error) {
			return 128, nil
		})
		if !errors.Is(err, ErrIndexedRawDocBudgetExceeded) {
			t.Fatalf("persisted native inline cap=128 err = %v, want ErrIndexedRawDocBudgetExceeded", err)
		}
		smallDst := make([]byte, 0, 16)
		gotInl, _, found, err := inlCol.GetIntoWithFormatBoundedContext(context.Background(), []byte("i1"), smallDst, 0, func() (int64, error) {
			return 4096, nil
		})
		if err != nil || !found || !bytes.Equal(gotInl, inlDoc) {
			t.Fatalf("persisted native inline cap=4096 = (found=%v, len=%d, err=%v)", found, len(gotInl), err)
		}
		// PRRT_kwDOWSOVKs7Kjnmz: Missing key and persisted tombstone must NOT
		// invoke remainingLiveBytes or fail with a budget error.
		if _, err := inlCol.Insert([]byte("tomb1"), []byte(`{"id":"tomb1"}`)); err != nil {
			t.Fatalf("Insert tomb1: %v", err)
		}
		if err := inlCol.Delete([]byte("tomb1")); err != nil {
			t.Fatalf("Delete tomb1: %v", err)
		}
		if err := owner.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint tombstone: %v", err)
		}
		for _, missingID := range [][]byte{[]byte("never_existed"), []byte("tomb1")} {
			cbCalls := 0
			_, _, f, gErr := inlCol.GetIntoWithFormatBoundedContext(context.Background(), missingID, nil, 0, func() (int64, error) {
				cbCalls++
				return 0, errors.New("inline callback must not be called for miss/tombstone")
			})
			if gErr != nil || f || cbCalls != 0 {
				t.Fatalf("bounded get(%s) = (found=%v, calls=%d, err=%v), want (false, 0, nil)", missingID, f, cbCalls, gErr)
			}
		}

		// 2. Native pending & persisted typed reconstruction with undersized vs
		//    sufficient non-nil dst buffers.
		typedMeta := &CollectionMeta{
			Name: "ar65633_native_typed_dst",
			Options: CollectionOptions{
				DocumentFormat: DocumentFormatJSON,
				ColumnStore: &ColumnStoreConfig{
					Enabled:                 true,
					RetainedPayload:         ColumnRetainedPayloadNonColumn,
					RetainedPayloadEncoding: ColumnRetainedPayloadEncodingJSON,
					Reconstruction:          ColumnReconstructionRetainedPayloadAndColumns,
					Columns: []ColumnStoreColumn{{
						Name: "big", Path: "big", Owner: TypedStorageOwnerRowAsset,
						ValueType: ColumnStoreValueString,
					}},
				},
			},
		}
		if _, err := mgr.CreateCollection(typedMeta); err != nil {
			t.Fatalf("CreateCollection typed: %v", err)
		}
		typedCol, err := mgr.OpenCollection(typedMeta.Name)
		if err != nil {
			t.Fatalf("OpenCollection typed: %v", err)
		}
		bigVal := strings.Repeat("V", 512)
		if ids, _, err := typedCol.InsertTypedBatchWithStats(
			[][]byte{[]byte("t1")},
			[][]byte{[]byte(`{"id":"t1"}`)},
			[]TypedColumnBatch{{Name: "big", Strings: []string{bigVal}}},
		); err != nil || len(ids) != 1 {
			t.Fatalf("InsertTypedBatchWithStats: ids=%v err=%v", ids, err)
		}
		checkDstReuse := func(phase string) {
			t.Helper()
			view, err := typedCol.OpenCollectionReadView()
			if err != nil {
				t.Fatalf("%s OpenCollectionReadView: %v", phase, err)
			}
			defer func() { _ = view.Close() }()
			tinyDst := make([]byte, 0, 8)
			gotTiny, _, found, err := view.getIntoWithFormatUncheckedBounded([]byte("t1"), tinyDst, 0, nil, nil, 4096, nil)
			if err != nil || !found || !bytes.Contains(gotTiny, []byte(bigVal)) {
				t.Fatalf("%s undersized dst = (found=%v, len=%d, err=%v)", phase, found, len(gotTiny), err)
			}
			bigDst := make([]byte, 0, 4096)
			gotBig, _, found, err := view.getIntoWithFormatUncheckedBounded([]byte("t1"), bigDst, 0, nil, nil, 4096, nil)
			if err != nil || !found || !bytes.Equal(gotBig, gotTiny) {
				t.Fatalf("%s sufficient dst = (found=%v, len=%d, err=%v)", phase, found, len(gotBig), err)
			}
			if len(gotBig) > 0 && &gotBig[0] != &bigDst[:1][0] {
				t.Fatalf("%s sufficient dst did not reuse caller backing array", phase)
			}
		}
		checkDstReuse("pending")
		if err := owner.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint typed: %v", err)
		}
		checkDstReuse("persisted")
	})
}

func TestAutoreview6565142304_BoundedBSONPackedVectorAndSemanticStream(t *testing.T) {
	t.Run("exact_limit_bson_extjson_nul_bytes_and_undersized_dst", func(t *testing.T) {
		raw, err := bson.Marshal(bson.D{{Key: "s", Value: strings.Repeat("\x00", 100)}})
		if err != nil {
			t.Fatalf("bson.Marshal: %v", err)
		}
		wantCanon, err := bson.MarshalExtJSON(bson.Raw(raw), true, false)
		if err != nil {
			t.Fatalf("bson.MarshalExtJSON canonical: %v", err)
		}
		wantRelaxed, err := bson.MarshalExtJSON(bson.Raw(raw), false, false)
		if err != nil {
			t.Fatalf("bson.MarshalExtJSON relaxed: %v", err)
		}
		for _, tc := range []struct {
			name string
			want []byte
			fn   func([]byte, bson.Raw, int64) ([]byte, error)
		}{
			{name: "canonical", want: wantCanon, fn: AppendBSONExtJSONWithMaxBytes},
			{name: "relaxed", want: wantRelaxed, fn: AppendBSONRelaxedExtJSONWithMaxBytes},
		} {
			exactLimit := int64(len(tc.want))
			// 1. Exact limit with nil dst must succeed with exact capacity.
			gotNil, err := tc.fn(nil, bson.Raw(raw), exactLimit)
			if err != nil {
				t.Fatalf("%s nil dst at exact limit %d: %v", tc.name, exactLimit, err)
			}
			if !bytes.Equal(gotNil, tc.want) {
				t.Fatalf("%s nil dst mismatch: len=%d want=%d", tc.name, len(gotNil), len(tc.want))
			}
			if int64(cap(gotNil)) != exactLimit {
				t.Fatalf("%s nil dst cap=%d want %d", tc.name, cap(gotNil), exactLimit)
			}
			// 2. Exact limit with undersized reusable dst must also succeed.
			gotSmall, err := tc.fn(make([]byte, 0, 64), bson.Raw(raw), exactLimit)
			if err != nil {
				t.Fatalf("%s undersized dst at exact limit %d: %v", tc.name, exactLimit, err)
			}
			if !bytes.Equal(gotSmall, tc.want) {
				t.Fatalf("%s undersized dst mismatch", tc.name)
			}
			if int64(cap(gotSmall)) != exactLimit {
				t.Fatalf("%s undersized dst cap=%d want %d", tc.name, cap(gotSmall), exactLimit)
			}
			// 3. Exact limit with non-empty prefix dst must preserve prefix and exact cap.
			prefix := []byte("PRE:")
			gotPrefix, err := tc.fn(append(make([]byte, 0, 16), prefix...), bson.Raw(raw), exactLimit)
			if err != nil {
				t.Fatalf("%s prefix dst at exact limit %d: %v", tc.name, exactLimit, err)
			}
			if !bytes.HasPrefix(gotPrefix, prefix) || !bytes.Equal(gotPrefix[len(prefix):], tc.want) {
				t.Fatalf("%s prefix dst content mismatch", tc.name)
			}
			if int64(cap(gotPrefix)-len(prefix)) != exactLimit {
				t.Fatalf("%s prefix dst added cap=%d want %d", tc.name, cap(gotPrefix)-len(prefix), exactLimit)
			}
			// 4. exactLimit - 1 must reject with ErrIndexedRawDocBudgetExceeded.
			if _, err := tc.fn(nil, bson.Raw(raw), exactLimit-1); !errors.Is(err, ErrIndexedRawDocBudgetExceeded) {
				t.Fatalf("%s limit-1 err=%v want ErrIndexedRawDocBudgetExceeded", tc.name, err)
			}
		}
	})

	t.Run("packed_uint_and_byte_vectors_bounded_zero_scratch", func(t *testing.T) {
		packedBits := make([]byte, 128) // 1024 1-bit elements -> ~2049 JSON bytes (vs 8192B []int)
		for i := range packedBits {
			packedBits[i] = byte(i*37 + 1)
		}
		nestedU2 := []byte{0b11_10_01_00, 0b00_11_10_01} // 8 2-bit elements
		rawBytes := []byte{0, 1, 127, 255}
		cfg := ColumnStoreConfig{
			Enabled:        true,
			Reconstruction: ColumnReconstructionRetainedPayloadAndColumns,
			Columns: []ColumnStoreColumn{
				{Name: "bits", Path: "bits", Owner: TypedStorageOwnerRowAsset, ValueType: ColumnStoreValuePackedBitVector, ElementsPerRow: 1024},
				{Name: "nested_q2", Path: "meta.q2", Owner: TypedStorageOwnerRowAsset, ValueType: ColumnStoreValuePackedUint2Vector, ElementsPerRow: 8},
				{Name: "raw_bytes", Path: "raw_bytes", Owner: TypedStorageOwnerRowAsset, ValueType: ColumnStoreValueByteVector},
			},
		}
		values := []columnDeclaredValue{
			{Type: ColumnStoreValuePackedBitVector, Present: true, BitsPerElement: 1, ElementsPerRow: 1024, Bytes: packedBits},
			{Type: ColumnStoreValuePackedUint2Vector, Present: true, BitsPerElement: 2, ElementsPerRow: 8, Bytes: nestedU2},
			{Type: ColumnStoreValueByteVector, Present: true, Bytes: rawBytes},
		}
		unbounded, err := reconstructColumnJSONDocumentBounded(cfg, []byte(`{"id":"v1"}`), values, 0)
		if err != nil {
			t.Fatalf("unbounded reconstruct: %v", err)
		}
		exactLimit := int64(len(unbounded))
		bounded, err := reconstructColumnJSONDocumentBounded(cfg, []byte(`{"id":"v1"}`), values, exactLimit)
		if err != nil {
			t.Fatalf("bounded reconstruct at exact limit %d: %v", exactLimit, err)
		}
		var wantObj, gotObj map[string]any
		if err := json.Unmarshal(unbounded, &wantObj); err != nil {
			t.Fatalf("unmarshal unbounded: %v", err)
		}
		if err := json.Unmarshal(bounded, &gotObj); err != nil {
			t.Fatalf("unmarshal bounded: %v", err)
		}
		wantNorm, _ := json.Marshal(wantObj)
		gotNorm, _ := json.Marshal(gotObj)
		if !bytes.Equal(gotNorm, wantNorm) {
			t.Fatalf("bounded JSON mismatch:\ngot:  %s\nwant: %s", gotNorm, wantNorm)
		}
		if _, err := reconstructColumnJSONDocumentBounded(cfg, []byte(`{"id":"v1"}`), values, exactLimit-1); !errors.Is(err, ErrIndexedRawDocBudgetExceeded) {
			t.Fatalf("reconstruct at exactLimit-1 err=%v want ErrIndexedRawDocBudgetExceeded", err)
		}
	})

	t.Run("semantic_stream_v1_bounded_blocks_before_decompression", func(t *testing.T) {
		t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")
		dir := t.TempDir()
		opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
		opts.MemtableMode = "cow_btree"
		opts.FlushThreshold = 1 << 30
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		opts.MaxWALBytes = -1
		owner, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("treedb.Open: %v", err)
		}
		defer func() { _ = owner.Close() }()

		backend, err := owner.NativeSemanticBackend()
		if err != nil {
			t.Fatalf("NativeSemanticBackend: %v", err)
		}
		mgr := NewCollectionManager(backend)
		defer func() { _ = mgr.Close() }()

		meta := &CollectionMeta{
			Name: "ar656514_semstream_bounded",
			Options: CollectionOptions{
				DocumentFormat: DocumentFormatJSON,
				ColumnStore: &ColumnStoreConfig{
					Enabled:                 true,
					RetainedPayload:         ColumnRetainedPayloadNonColumn,
					RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
					Reconstruction:          ColumnReconstructionRetainedPayloadAndColumns,
					Columns: []ColumnStoreColumn{{
						Name: "kind", Path: "kind", Owner: TypedStorageOwnerColumnPart,
						ValueType: ColumnStoreValueString,
					}},
				},
			},
		}
		if _, err := mgr.CreateCollection(meta); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection(meta.Name)
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		if col.nativeJSON == nil {
			t.Fatalf("expected nativeJSON to be enabled on NativeSemanticBackend")
		}

		// Insert a multi-row batch so the retained semantic-stream block is
		// significantly larger than a single small row while staying within the
		// default COW native build reservation.
		const numDocs = 12
		ids := make([][]byte, numDocs)
		docs := make([][]byte, numDocs)
		for i := 0; i < numDocs; i++ {
			ids[i] = []byte("doc-" + string(rune('a'+i)))
			docs[i] = []byte(`{"id":"doc-` + string(rune('a'+i)) + `","kind":"post","text":"` + strings.Repeat("semantic-payload-", 8) + `"}`)
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		if err := owner.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}

		// Native typed read path:
		// (a) An output-only cap (maxReconstructBytes=512, no decode/live cap)
		//     must ACCEPT the ~180B row even though the shared semantic-stream
		//     block is much larger than 512 bytes.
		// (b) A decode/live cap (maxExternalDecodeBytes=512 or
		//     remainingExternalDecodeBytes=512) must REJECT before decompressing
		//     the shared semantic-stream block.
		view, err := col.OpenCollectionReadView()
		if err != nil {
			t.Fatalf("OpenCollectionReadView (native): %v", err)
		}
		gotNativeOutputOnly, _, found, err := view.getIntoWithFormatUncheckedBounded(ids[0], nil, 0, nil, nil, 512, nil)
		if err != nil || !found || !bytes.Contains(gotNativeOutputOnly, []byte("semantic-payload-")) {
			_ = view.Close()
			t.Fatalf("native semantic-stream output-only cap(512) found=%v len=%d err=%v, want row accepted", found, len(gotNativeOutputOnly), err)
		}
		if _, _, _, err := view.getIntoWithFormatUncheckedBounded(ids[0], nil, 512, nil, nil, 1<<20, nil); !errors.Is(err, ErrIndexedRawDocBudgetExceeded) {
			_ = view.Close()
			t.Fatalf("native semantic-stream decode cap(512) err=%v want ErrIndexedRawDocBudgetExceeded", err)
		}
		if _, _, _, err := view.getIntoWithFormatUncheckedBounded(ids[0], nil, 0, func() (int64, error) { return 512, nil }, nil, 1<<20, nil); !errors.Is(err, ErrIndexedRawDocBudgetExceeded) {
			_ = view.Close()
			t.Fatalf("native semantic-stream live headroom(512) err=%v want ErrIndexedRawDocBudgetExceeded", err)
		}
		gotNative, _, found, err := view.getIntoWithFormatUncheckedBounded(ids[0], nil, 1<<20, nil, nil, 1<<20, nil)
		_ = view.Close()
		if err != nil || !found || !bytes.Equal(gotNative, gotNativeOutputOnly) {
			t.Fatalf("native semantic-stream bounded(1MiB) found=%v len=%d err=%v", found, len(gotNative), err)
		}

		// Legacy snapshot path (non-native backend): same separation between
		// output-only cap (accepts ~180B row) and decode/live cap (rejects block).
		legacyOpts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
		legacyOpts.DisableBackgroundPrune = true
		legacyOpts.IndexOuterLeavesInValueLog = true
		legacyOpts.ValueLog.PointerThreshold = 1
		legacyDB, legacyCleanup, err := treedb.OpenBackendWithCachedLeafLog(legacyOpts)
		if err != nil {
			t.Fatalf("OpenBackendWithCachedLeafLog (legacy): %v", err)
		}
		defer func() { _ = legacyCleanup() }()
		legacyMgr := NewCollectionManager(legacyDB)
		defer func() { _ = legacyMgr.Close() }()
		if _, err := legacyMgr.CreateCollection(meta); err != nil {
			t.Fatalf("CreateCollection (legacy): %v", err)
		}
		legacyCol, err := legacyMgr.OpenCollection(meta.Name)
		if err != nil {
			t.Fatalf("OpenCollection (legacy): %v", err)
		}
		if _, err := legacyCol.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch (legacy): %v", err)
		}
		legacyView, err := legacyCol.OpenCollectionReadView()
		if err != nil {
			t.Fatalf("OpenCollectionReadView (legacy): %v", err)
		}
		defer func() { _ = legacyView.Close() }()
		gotLegacyOutputOnly, _, found, err := legacyView.getIntoWithFormatUncheckedBounded(ids[0], nil, 0, nil, nil, 512, nil)
		if err != nil || !found || !bytes.Equal(gotLegacyOutputOnly, gotNative) {
			t.Fatalf("legacy semantic-stream output-only cap(512) found=%v len=%d err=%v, want row accepted", found, len(gotLegacyOutputOnly), err)
		}
		if _, _, _, err := legacyView.getIntoWithFormatUncheckedBounded(ids[0], nil, 512, nil, nil, 1<<20, nil); !errors.Is(err, ErrIndexedRawDocBudgetExceeded) {
			t.Fatalf("legacy semantic-stream decode cap(512) err=%v want ErrIndexedRawDocBudgetExceeded", err)
		}
		if _, _, _, err := legacyView.getIntoWithFormatUncheckedBounded(ids[0], nil, 0, func() (int64, error) { return 512, nil }, nil, 1<<20, nil); !errors.Is(err, ErrIndexedRawDocBudgetExceeded) {
			t.Fatalf("legacy semantic-stream live headroom(512) err=%v want ErrIndexedRawDocBudgetExceeded", err)
		}
		gotLegacy, _, found, err := legacyView.getIntoWithFormatUncheckedBounded(ids[0], nil, 1<<20, nil, nil, 1<<20, nil)
		if err != nil || !found || !bytes.Equal(gotLegacy, gotNative) {
			t.Fatalf("legacy semantic-stream bounded(1MiB) found=%v len=%d err=%v", found, len(gotLegacy), err)
		}
	})

	t.Run("non_visitor_and_ordered_inline_live_accounting", func(t *testing.T) {
		for _, useNative := range []bool{false, true} {
			mode := "legacy"
			if useNative {
				mode = "native"
			}
			t.Run(mode, func(t *testing.T) {
				var (
					col     *Collection
					cleanup func()
				)
				if useNative {
					t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")
					opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, t.TempDir())
					opts.MemtableMode = "cow_btree"
					opts.ValueLog.PointerThreshold = 64 << 10
					owner, err := treedb.Open(opts)
					if err != nil {
						t.Fatalf("treedb.Open: %v", err)
					}
					backend, err := owner.NativeSemanticBackend()
					if err != nil {
						_ = owner.Close()
						t.Fatalf("NativeSemanticBackend: %v", err)
					}
					mgr := NewCollectionManager(backend)
					meta := &CollectionMeta{
						Name:    "ar656547_live_acct",
						Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
						Indexes: []IndexDefinition{{Name: "grp", Field: "grp", ValueType: IndexValueString}},
					}
					if _, err := mgr.CreateCollection(meta); err != nil {
						_ = mgr.Close()
						_ = owner.Close()
						t.Fatalf("CreateCollection: %v", err)
					}
					col, err = mgr.OpenCollection(meta.Name)
					if err != nil {
						_ = mgr.Close()
						_ = owner.Close()
						t.Fatalf("OpenCollection: %v", err)
					}
					cleanup = func() {
						_ = mgr.Close()
						_ = owner.Close()
					}
				} else {
					opts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
					opts.ValueLog.PointerThreshold = 64 << 10
					d, cFn, err := treedb.OpenBackendWithCachedLeafLog(opts)
					if err != nil {
						t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
					}
					mgr := NewCollectionManager(d)
					meta := &CollectionMeta{
						Name:    "ar656547_live_acct",
						Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
						Indexes: []IndexDefinition{{Name: "grp", Field: "grp", ValueType: IndexValueString}},
					}
					if _, err := mgr.CreateCollection(meta); err != nil {
						_ = mgr.Close()
						_ = cFn()
						t.Fatalf("CreateCollection: %v", err)
					}
					col, err = mgr.OpenCollection(meta.Name)
					if err != nil {
						_ = mgr.Close()
						_ = cFn()
						t.Fatalf("OpenCollection: %v", err)
					}
					cleanup = func() {
						_ = mgr.Close()
						_ = cFn()
					}
				}
				defer cleanup()

				payload := strings.Repeat("Z", 400)
				doc1 := []byte(`{"grp":"g1","ord":1,"pad":"` + payload + `"}`)
				doc2 := []byte(`{"grp":"g1","ord":2,"pad":"` + payload + `"}`)
				if _, err := col.InsertBatch([][]byte{[]byte("d1"), []byte("d2")}, [][]byte{doc1, doc2}); err != nil {
					t.Fatalf("InsertBatch: %v", err)
				}

				// 1. PRRT_kwDOWSOVKs7KmeQJ: Non-visitor QueryRowsWithIndexes keeps
				//    accumulated res.Rows raw documents charged across rows, rejecting
				//    when 2 rows exceed the live budget (each row ~430B, cap=600B).
				const capBytes int64 = 600
				var live, peak int64
				_, err := col.QueryRowsWithIndexes(context.Background(), IndexedRowQueryRequest{
					Predicates:    []IndexedScalarPredicate{{IndexName: "grp", Op: IndexedPredicateEq, Value: "g1"}},
					IncludeRawDoc: true,
					ChargeLiveRawBytes: func(delta int64) error {
						if live+delta > capBytes {
							return ErrIndexedRawDocBudgetExceeded
						}
						live += delta
						if live > peak {
							peak = live
						}
						return nil
					},
				})
				if !errors.Is(err, ErrIndexedRawDocBudgetExceeded) {
					t.Fatalf("%s non-visitor QueryRowsWithIndexes err=%v want ErrIndexedRawDocBudgetExceeded", mode, err)
				}
				if live != 0 {
					t.Fatalf("%s non-visitor live bytes leaked after error: %d", mode, live)
				}

				// 2. PRRT_kwDOWSOVKs7KmeQN: Ordered QueryRowsWithIndexes admits
				//    inline winners against live headroom BEFORE copying raw bytes
				//    in pass 2, rejecting row 2 when capBytes=600 without leaking charges.
				live, peak = 0, 0
				_, err = col.QueryRowsWithIndexes(context.Background(), IndexedRowQueryRequest{
					Predicates:    []IndexedScalarPredicate{{IndexName: "grp", Op: IndexedPredicateEq, Value: "g1"}},
					OrderBy:       []SortSpec{{Field: "ord", Desc: false}},
					Limit:         2,
					IncludeRawDoc: true,
					ChargeLiveRawBytes: func(delta int64) error {
						if live+delta > capBytes {
							return ErrIndexedRawDocBudgetExceeded
						}
						live += delta
						if live > peak {
							peak = live
						}
						return nil
					},
				})
				if !errors.Is(err, ErrIndexedRawDocBudgetExceeded) {
					t.Fatalf("%s ordered inline QueryRowsWithIndexes err=%v want ErrIndexedRawDocBudgetExceeded", mode, err)
				}
				if live != 0 {
					t.Fatalf("%s ordered inline live bytes leaked after error: %d", mode, live)
				}
			})
		}
	})

	t.Run("autoreview6565728688_raw_json_bytes_wide_keys_templatev1_and_close_pin", func(t *testing.T) {
		// 1. PRRT_kwDOWSOVKs7Km8_w: json.RawMessage and []byte values in
		//    appendBoundedJSONValue respect maxBytes before marshaling,
		//    preserve nil []byte as null, and compact/HTML-escape RawMessage.
		var rawBuf []byte
		var err error
		rawBuf, err = appendBoundedJSONValue(nil, 0, 128, 0, json.RawMessage(`{ "a" : "<x&y>" , "b" : [ 1 , 2 ] }`))
		if err != nil {
			t.Fatalf("appendBoundedJSONValue(RawMessage) failed: %v", err)
		}
		if string(rawBuf) != `{"a":"\u003cx\u0026y\u003e","b":[1,2]}` {
			t.Fatalf("appendBoundedJSONValue(RawMessage) = %q", string(rawBuf))
		}
		if _, err := appendBoundedJSONValue(nil, 0, 16, 0, json.RawMessage(`{"big":"`+strings.Repeat("a", 64)+`"}`)); !errors.Is(err, ErrIndexedRawDocBudgetExceeded) {
			t.Fatalf("oversized RawMessage err=%v want ErrIndexedRawDocBudgetExceeded", err)
		}
		if gotNil, err := appendBoundedJSONValue(nil, 0, 16, 0, []byte(nil)); err != nil || string(gotNil) != "null" {
			t.Fatalf("nil []byte = (%q, %v), want (\"null\", nil)", string(gotNil), err)
		}
		if gotB64, err := appendBoundedJSONValue(nil, 0, 16, 0, []byte("hi")); err != nil || string(gotB64) != `"aGk="` {
			t.Fatalf("[]byte(\"hi\") = (%q, %v), want (\"\\\"aGk=\\\"\", nil)", string(gotB64), err)
		}
		if _, err := appendBoundedJSONValue(nil, 0, 8, 0, []byte("0123456789")); !errors.Is(err, ErrIndexedRawDocBudgetExceeded) {
			t.Fatalf("oversized []byte err=%v want ErrIndexedRawDocBudgetExceeded", err)
		}

		// 2. Cross-file 2: wide retained object fails before allocating sort scratch.
		wideRetained := make(map[string]any, 200)
		for i := 0; i < 200; i++ {
			wideRetained[strings.Repeat("k", 8)+string(rune('a'+i%26))+string(rune('0'+i/26))] = i
		}
		cfgWide := ColumnStoreConfig{Enabled: true, Reconstruction: ColumnReconstructionRetainedPayloadAndColumns}
		if _, err := marshalColumnReconstructedJSONObjectProjectedIntoBounded(nil, cfgWide, wideRetained, nil, nil, nil, 64); !errors.Is(err, ErrIndexedRawDocBudgetExceeded) {
			t.Fatalf("wide retained object with maxBytes=64 err=%v want ErrIndexedRawDocBudgetExceeded", err)
		}

		// 3. Cross-file 1 (HIGH): Closing the CollectionReadView inside a visitor
		//    callback keeps the native snapshot pinned via r.visits so remaining
		//    rows still complete without ErrClosed.
		t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")
		opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, t.TempDir())
		opts.MemtableMode = "cow_btree"
		opts.ValueLog.PointerThreshold = 64 << 10
		owner, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("treedb.Open: %v", err)
		}
		defer func() { _ = owner.Close() }()
		backend, err := owner.NativeSemanticBackend()
		if err != nil {
			t.Fatalf("NativeSemanticBackend: %v", err)
		}
		mgr := NewCollectionManager(backend)
		defer func() { _ = mgr.Close() }()
		meta := &CollectionMeta{
			Name:    "ar656572_close_pin",
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			Indexes: []IndexDefinition{{Name: "grp", Field: "grp", ValueType: IndexValueString}},
		}
		if _, err := mgr.CreateCollection(meta); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection(meta.Name)
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		if _, err := col.InsertBatch(
			[][]byte{[]byte("k1"), []byte("k2"), []byte("k3")},
			[][]byte{
				[]byte(`{"grp":"g1","v":1}`),
				[]byte(`{"grp":"g1","v":2}`),
				[]byte(`{"grp":"g1","v":3}`),
			},
		); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		view, err := col.OpenCollectionReadView()
		if err != nil {
			t.Fatalf("OpenCollectionReadView: %v", err)
		}
		seen := 0
		_, _, err = col.queryNativeReadRowsWithIndexes(context.Background(), view.nativeRead, IndexedRowQueryRequest{
			Predicates:         []IndexedScalarPredicate{{IndexName: "grp", Op: IndexedPredicateEq, Value: "g1"}},
			ProjectFields:      []string{"v"},
			IncludeRawDoc:      true,
			ChargeLiveRawBytes: func(int64) error { return nil }, // chunkCap=1 so row 2 re-locks r.mu after callback
		}, IndexedPredicateAnd, nil, []string{"v"}, map[string]int{"v": 0}, nil, nil, func(row IndexedRowResult) (bool, error) {
			seen++
			if seen == 1 {
				// Close view from inside callback: snapshot must stay pinned until query exits.
				if cErr := view.Close(); cErr != nil {
					return false, cErr
				}
			}
			return true, nil
		})
		if err != nil {
			t.Fatalf("visitNativeRowsWithIndexes with Close inside callback failed: %v", err)
		}
		if seen != 3 {
			t.Fatalf("seen = %d, want all 3 rows", seen)
		}

		// 5. PRRT_kwDOWSOVKs7Km8_p: AdmitValueLogScratch admits legacy grouped
		//    value-log frame scratch separately from the selected-document cap
		//    (RemainingDecodeBytes), rejecting oversized frames before decode
		//    while allowing a small selected doc under a sufficient scratch cap.
		legDir := t.TempDir()
		legDB := evolveSidecarOpenDB(t, legDir)
		t.Cleanup(func() { _ = legDB.Close() })
		legMgr := NewCollectionManager(legDB)
		t.Cleanup(func() { _ = legMgr.Close() })
		if _, err := legMgr.CreateCollection(&CollectionMeta{
			Name:    "ar_grouped_scratch",
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			Indexes: []IndexDefinition{{Name: "idx_g", Field: "g", ValueType: IndexValueString}},
		}); err != nil {
			t.Fatalf("CreateCollection ar_grouped_scratch: %v", err)
		}
		legCol, err := legMgr.OpenCollection("ar_grouped_scratch")
		if err != nil {
			t.Fatalf("OpenCollection ar_grouped_scratch: %v", err)
		}
		pad := strings.Repeat("S", 2500)
		ids := make([][]byte, 4)
		docs := make([][]byte, 4)
		for i := range ids {
			ids[i] = []byte(fmt.Sprintf("gs_%d", i))
			docs[i] = []byte(fmt.Sprintf(`{"g":"g1","i":%d,"pad":%q}`, i, pad))
		}
		if _, err := legCol.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch ar_grouped_scratch: %v", err)
		}
		if err := legDB.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint ar_grouped_scratch: %v", err)
		}
		var scratchLive, scratchPeak int64
		_, err = legCol.VisitRowsWithIndexes(context.Background(), IndexedRowQueryRequest{
			Predicates:           []IndexedScalarPredicate{{IndexName: "idx_g", Op: IndexedPredicateEq, Value: "g1"}},
			ProjectFields:        []string{"i"},
			IncludeRawDoc:        true,
			RemainingDecodeBytes: func() (int64, error) { return 4096, nil },
			AdmitValueLogScratch: func(delta int64) error {
				if scratchLive+delta > 4096 {
					return ErrIndexedRawDocBudgetExceeded
				}
				scratchLive += delta
				return nil
			},
		}, func(IndexedRowResult) (bool, error) { return true, nil })
		if !errors.Is(err, ErrIndexedRawDocBudgetExceeded) {
			t.Fatalf("tight AdmitValueLogScratch(4096) err = %v, want ErrIndexedRawDocBudgetExceeded", err)
		}
		if scratchLive != 0 {
			t.Fatalf("scratchLive after rejection = %d, want 0", scratchLive)
		}
		var scratchVisited int
		_, err = legCol.VisitRowsWithIndexes(context.Background(), IndexedRowQueryRequest{
			Predicates:           []IndexedScalarPredicate{{IndexName: "idx_g", Op: IndexedPredicateEq, Value: "g1"}},
			ProjectFields:        []string{"i"},
			IncludeRawDoc:        true,
			RemainingDecodeBytes: func() (int64, error) { return 4096, nil }, // fits 2.5KB doc, smaller than ~10KB grouped frame
			AdmitValueLogScratch: func(delta int64) error {
				if scratchLive+delta > 32768 {
					return ErrIndexedRawDocBudgetExceeded
				}
				scratchLive += delta
				if scratchLive > scratchPeak {
					scratchPeak = scratchLive
				}
				return nil
			},
		}, func(IndexedRowResult) (bool, error) {
			scratchVisited++
			return true, nil
		})
		if err != nil {
			t.Fatalf("sufficient AdmitValueLogScratch(32768) with RemainingDecodeBytes(4096) err = %v", err)
		}
		if scratchVisited != 4 || scratchPeak <= 4096 || scratchLive != 0 {
			t.Fatalf("AdmitValueLogScratch stats: visited=%d peak=%d final=%d, want visited=4 peak>4096 final=0", scratchVisited, scratchPeak, scratchLive)
		}

		// 6. PRRT_kwDOWSOVKs7Kn3qB: wide nested map[string]any rejects before
		//    allocating sort keys when min serialized size exceeds remaining budget.
		nestedWide := make(map[string]any, 256)
		for i := 0; i < 256; i++ {
			nestedWide[fmt.Sprintf("nk_%04d", i)] = 1
		}
		if _, err := appendBoundedJSONValue(nil, 0, 64, 0, nestedWide); !errors.Is(err, ErrIndexedRawDocBudgetExceeded) {
			t.Fatalf("wide nested map[string]any under 64B cap err = %v, want ErrIndexedRawDocBudgetExceeded", err)
		}
	})
}
