package collections

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
)

func TestRLS_UpdateBatchContext_BypassTenantIsolationAndWriteCheck(t *testing.T) {
	for _, format := range []DocumentFormat{DocumentFormatJSON, DocumentFormatTemplateV1} {
		t.Run(string(format), func(t *testing.T) {
			_, mgr := openRLSTestManager(t)
			meta := &CollectionMeta{
				Name:    "rls_update_batch_" + string(format),
				Options: CollectionOptions{DocumentFormat: format},
			}
			if _, err := mgr.CreateCollection(meta); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("rls_update_batch_" + string(format))
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}
			col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})

			ctxA := WithPrincipal(context.Background(), Principal{TenantID: "tenant-a"})
			ctxB := WithPrincipal(context.Background(), Principal{TenantID: "tenant-b"})
			ctxBypass := WithPrincipal(context.Background(), Principal{AllowBypass: true})

			mustEncode := func(raw string) []byte {
				if format == DocumentFormatTemplateV1 {
					enc, err := EncodeTemplateV1DocumentJSON([]byte(raw))
					if err != nil {
						t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
					}
					return enc
				}
				return []byte(raw)
			}

			readVal := func(id string) string {
				raw, err := col.GetContext(ctxBypass, []byte(id))
				if err != nil {
					t.Fatalf("GetContext(%s): err=%v", id, err)
				}
				if format == DocumentFormatTemplateV1 {
					mat, err := col.NewStoredDocumentJSONMaterializer()
					if err != nil {
						t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
					}
					defer func() { _ = mat.Close() }()
					raw, err = mat.StoredDocumentJSON(raw)
					if err != nil {
						t.Fatalf("StoredDocumentJSON(%s): %v", id, err)
					}
				}
				var obj map[string]string
				if err := json.Unmarshal(raw, &obj); err != nil {
					t.Fatalf("Unmarshal(%s): %v", id, err)
				}
				return obj["val"]
			}

			for _, doc := range []struct{ id, raw string }{
				{"a1", `{"id":"a1","tenant_id":"tenant-a","val":"v1"}`},
				{"a2", `{"id":"a2","tenant_id":"tenant-a","val":"v1"}`},
				{"b1", `{"id":"b1","tenant_id":"tenant-b","val":"v1"}`},
			} {
				ctx := ctxA
				if doc.id == "b1" {
					ctx = ctxB
				}
				if _, err := col.InsertContext(ctx, []byte(doc.id), mustEncode(doc.raw)); err != nil {
					t.Fatalf("InsertContext(%s): %v", doc.id, err)
				}
			}

			// 1. Missing principal must fail closed.
			if _, err := col.UpdateBatchContext(context.Background(), []UpdateBatchItem{
				{DocumentID: []byte("a1"), Update: func(cur []byte) ([]byte, bool, error) { return cur, false, nil }},
			}); !errors.Is(err, ErrRLSMissingPrincipal) {
				t.Fatalf("missing principal err=%v, want ErrRLSMissingPrincipal", err)
			}

			// 2. Tenant A updates [a1, b1, a2]: a1 and a2 update atomically, b1 is
			// hidden (Matched=false, Modified=false) and untouched.
			res, err := col.UpdateBatchContext(ctxA, []UpdateBatchItem{
				{DocumentID: []byte("a1"), Update: func([]byte) ([]byte, bool, error) {
					return mustEncode(`{"id":"a1","tenant_id":"tenant-a","val":"v2"}`), true, nil
				}},
				{DocumentID: []byte("b1"), Update: func([]byte) ([]byte, bool, error) {
					t.Error("update callback must not run for hidden cross-tenant document b1")
					return mustEncode(`{"id":"b1","tenant_id":"tenant-a","val":"pwn"}`), true, nil
				}},
				{DocumentID: []byte("a2"), Update: func([]byte) ([]byte, bool, error) {
					return mustEncode(`{"id":"a2","tenant_id":"tenant-a","val":"v2"}`), true, nil
				}},
			})
			if err != nil {
				t.Fatalf("UpdateBatchContext(tenant-a): %v", err)
			}
			if len(res) != 3 || !res[0].Matched || !res[0].Modified || res[1].Matched || res[1].Modified || !res[2].Matched || !res[2].Modified {
				t.Fatalf("unexpected tenant-a results: %+v", res)
			}

			// 3. Cross-tenant write attempt in batch must fail closed and leave a1 unchanged.
			if _, err := col.UpdateBatchContext(ctxA, []UpdateBatchItem{
				{DocumentID: []byte("a1"), Update: func([]byte) ([]byte, bool, error) {
					return mustEncode(`{"id":"a1","tenant_id":"tenant-a","val":"v3"}`), true, nil
				}},
				{DocumentID: []byte("a2"), Update: func([]byte) ([]byte, bool, error) {
					return mustEncode(`{"id":"a2","tenant_id":"tenant-b","val":"hijack"}`), true, nil
				}},
			}); !errors.Is(err, ErrRLSDenied) {
				t.Fatalf("cross-tenant write err=%v, want ErrRLSDenied", err)
			}
			// Verify atomicity immediately before the bypass batch overwrites a1.
			if got := readVal("a1"); got != "v2" {
				t.Fatalf("denied batch partially mutated a1: got=%q want %q", got, "v2")
			}

			// 4. Bypass principal updates across both tenants in a single atomic batch.
			bypassRes, err := col.UpdateBatchContext(ctxBypass, []UpdateBatchItem{
				{DocumentID: []byte("a1"), Update: func([]byte) ([]byte, bool, error) {
					return mustEncode(`{"id":"a1","tenant_id":"tenant-a","val":"stripped"}`), true, nil
				}},
				{DocumentID: []byte("b1"), Update: func([]byte) ([]byte, bool, error) {
					return mustEncode(`{"id":"b1","tenant_id":"tenant-b","val":"stripped"}`), true, nil
				}},
			})
			if err != nil {
				t.Fatalf("UpdateBatchContext(bypass): %v", err)
			}
			if len(bypassRes) != 2 || !bypassRes[0].Modified || !bypassRes[1].Modified {
				t.Fatalf("unexpected bypass results: %+v", bypassRes)
			}

			for id, wantVal := range map[string]string{"a1": "stripped", "a2": "v2", "b1": "stripped"} {
				if got := readVal(id); got != wantVal {
					t.Fatalf("doc %s val=%q want %q", id, got, wantVal)
				}
			}
		})
	}
}

func TestRLS_UpdateBatchContext_TemplateV1ConcurrentNewTemplateRefreshesMaterializer(t *testing.T) {
	_, mgr := openRLSTestManager(t)
	meta := &CollectionMeta{
		Name:    "rls_update_batch_concurrent_tpl",
		Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("rls_update_batch_concurrent_tpl")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	ctxA := WithPrincipal(context.Background(), Principal{TenantID: "tenant-a"})
	mustEncode := func(raw string) []byte {
		enc, err := EncodeTemplateV1DocumentJSON([]byte(raw))
		if err != nil {
			t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
		}
		return enc
	}

	// Publish a brand-new TemplateV1 schema AFTER UpdateBatchContext captures
	// its initial materializer and BEFORE updateBatchUnchecked acquires its
	// planning snapshot.
	testUpdateBatchContextAfterMaterializerHook = func() {
		if _, err := col.InsertContext(ctxA, []byte("new-tpl-doc"), mustEncode(`{"id":"new-tpl-doc","tenant_id":"tenant-a","brand_new_field_xyz":"published-concurrently","val":"v1"}`)); err != nil {
			t.Errorf("concurrent InsertContext: %v", err)
		}
	}
	defer func() { testUpdateBatchContextAfterMaterializerHook = nil }()

	res, err := col.UpdateBatchContext(ctxA, []UpdateBatchItem{
		{
			DocumentID: []byte("new-tpl-doc"),
			Update: func([]byte) ([]byte, bool, error) {
				return mustEncode(`{"id":"new-tpl-doc","tenant_id":"tenant-a","brand_new_field_xyz":"updated","val":"v2"}`), true, nil
			},
		},
	})
	if err != nil {
		t.Fatalf("UpdateBatchContext failed across concurrent new template publication: %v", err)
	}
	if len(res) != 1 || !res[0].Matched || !res[0].Modified {
		t.Fatalf("unexpected results: %+v", res)
	}
}

func TestCollectionUpdateBatchContext_PolicyHookPanicDoesNotDeadlock(t *testing.T) {
	_, mgr := openRLSTestManager(t)
	meta := &CollectionMeta{
		Name:    "rls_update_batch_panic_tpl",
		Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("rls_update_batch_panic_tpl")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	mustEncode := func(raw string) []byte {
		enc, err := EncodeTemplateV1DocumentJSON([]byte(raw))
		if err != nil {
			t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
		}
		return enc
	}
	if _, err := col.Insert([]byte("d1"), mustEncode(`{"id":"d1","tenant_id":"tenant-a","val":"v1"}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}

	ctxA := WithPrincipal(context.Background(), Principal{TenantID: "tenant-a"})
	cases := []struct {
		name   string
		policy RLSPolicy
	}{
		{
			name: "ReadPredicatePanic",
			policy: RLSPolicy{
				Enabled: true,
				ReadPredicate: func(context.Context, Principal, []byte) (bool, error) {
					panic("boom-read")
				},
			},
		},
		{
			name: "WritePreimageCheckPanic",
			policy: RLSPolicy{
				Enabled:     true,
				TenantField: "tenant_id",
				WritePreimageCheck: func(context.Context, Principal, []byte) error {
					panic("boom-preimage")
				},
			},
		},
		{
			name: "WriteCheckPanic",
			policy: RLSPolicy{
				Enabled:     true,
				TenantField: "tenant_id",
				WriteCheck: func(context.Context, Principal, []byte) error {
					panic("boom-write")
				},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			col.SetRLSPolicy(tc.policy)
			_, err := col.UpdateBatchContext(ctxA, []UpdateBatchItem{
				{
					DocumentID: []byte("d1"),
					Update: func([]byte) ([]byte, bool, error) {
						return mustEncode(`{"id":"d1","tenant_id":"tenant-a","val":"v2"}`), true, nil
					},
				},
			})
			if err == nil {
				t.Fatalf("%s: expected recovered panic error, got nil", tc.name)
			}
		})
	}
}

func TestCollectionUpdateBatchContext_DoesNotRetryPolicyHookErrors(t *testing.T) {
	_, mgr := openRLSTestManager(t)
	meta := &CollectionMeta{
		Name:    "rls_update_batch_no_hook_retry_tpl",
		Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("rls_update_batch_no_hook_retry_tpl")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	mustEncode := func(raw string) []byte {
		enc, err := EncodeTemplateV1DocumentJSON([]byte(raw))
		if err != nil {
			t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
		}
		return enc
	}
	if _, err := col.Insert([]byte("d1"), mustEncode(`{"id":"d1","tenant_id":"tenant-a","val":"v1"}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}

	ctxA := WithPrincipal(context.Background(), Principal{TenantID: "tenant-a"})
	sentinel := errors.New("custom policy failure")

	for _, tc := range []struct {
		name      string
		policyErr error
	}{
		{name: "CustomSentinel", policyErr: sentinel},
		{name: "ErrConcurrentMutation", policyErr: ErrConcurrentMutation},
	} {
		t.Run("WritePreimageCheckNotRetried/"+tc.name, func(t *testing.T) {
			calls := 0
			col.SetRLSPolicy(RLSPolicy{
				Enabled:     true,
				TenantField: "tenant_id",
				WritePreimageCheck: func(context.Context, Principal, []byte) error {
					calls++
					if calls == 1 {
						return tc.policyErr
					}
					return nil
				},
			})
			_, err := col.UpdateBatchContext(ctxA, []UpdateBatchItem{
				{
					DocumentID: []byte("d1"),
					Update: func([]byte) ([]byte, bool, error) {
						return mustEncode(`{"id":"d1","tenant_id":"tenant-a","val":"v2"}`), true, nil
					},
				},
			})
			if !errors.Is(err, tc.policyErr) {
				t.Fatalf("err=%v want %v", err, tc.policyErr)
			}
			if calls != 1 {
				t.Fatalf("WritePreimageCheck calls=%d want 1 (must not retry policy errors)", calls)
			}
		})

		t.Run("WriteCheckNotRetried/"+tc.name, func(t *testing.T) {
			calls := 0
			col.SetRLSPolicy(RLSPolicy{
				Enabled:     true,
				TenantField: "tenant_id",
				WriteCheck: func(context.Context, Principal, []byte) error {
					calls++
					if calls == 1 {
						return tc.policyErr
					}
					return nil
				},
			})
			_, err := col.UpdateBatchContext(ctxA, []UpdateBatchItem{
				{
					DocumentID: []byte("d1"),
					Update: func([]byte) ([]byte, bool, error) {
						return mustEncode(`{"id":"d1","tenant_id":"tenant-a","val":"v2"}`), true, nil
					},
				},
			})
			if !errors.Is(err, tc.policyErr) {
				t.Fatalf("err=%v want %v", err, tc.policyErr)
			}
			if calls != 1 {
				t.Fatalf("WriteCheck calls=%d want 1 (must not retry policy errors)", calls)
			}
		})
	}
}

func TestCollectionUpdateBatchContext_HiddenRowExcludedFromLastUpdateStats(t *testing.T) {
	_, mgr := openRLSTestManager(t)
	meta := &CollectionMeta{
		Name:    "rls_update_batch_stats_no_leak",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("rls_update_batch_stats_no_leak")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.Insert([]byte("a1"), []byte(`{"id":"a1","tenant_id":"tenant-a","val":"v1"}`)); err != nil {
		t.Fatalf("Insert a1: %v", err)
	}
	if _, err := col.Insert([]byte("b1"), []byte(`{"id":"b1","tenant_id":"tenant-b","val":"secret"}`)); err != nil {
		t.Fatalf("Insert b1: %v", err)
	}
	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	ctxA := WithPrincipal(context.Background(), Principal{TenantID: "tenant-a"})

	hiddenRes, err := col.UpdateBatchContext(ctxA, []UpdateBatchItem{
		{
			DocumentID: []byte("b1"),
			Update: func([]byte) ([]byte, bool, error) {
				t.Fatal("callback must not run for hidden row")
				return nil, false, nil
			},
		},
	})
	if err != nil {
		t.Fatalf("UpdateBatchContext(hidden): %v", err)
	}
	hiddenStats := col.LastUpdateStats()

	missingRes, err := col.UpdateBatchContext(ctxA, []UpdateBatchItem{
		{
			DocumentID: []byte("does-not-exist"),
			Update: func([]byte) ([]byte, bool, error) {
				t.Fatal("callback must not run for missing row")
				return nil, false, nil
			},
		},
	})
	if err != nil {
		t.Fatalf("UpdateBatchContext(missing): %v", err)
	}
	missingStats := col.LastUpdateStats()

	if hiddenRes[0] != missingRes[0] || hiddenRes[0].Matched || hiddenRes[0].Modified {
		t.Fatalf("hidden vs missing item result mismatch: hidden=%+v missing=%+v", hiddenRes[0], missingRes[0])
	}
	if hiddenStats.Matched != 0 || missingStats.Matched != 0 {
		t.Fatalf("LastUpdateStats().Matched leaked hidden row: hidden=%d missing=%d", hiddenStats.Matched, missingStats.Matched)
	}

	// Mixed batch: 1 visible + 1 hidden must report Matched=1, Modified=1.
	mixedRes, err := col.UpdateBatchContext(ctxA, []UpdateBatchItem{
		{
			DocumentID: []byte("a1"),
			Update: func([]byte) ([]byte, bool, error) {
				return []byte(`{"id":"a1","tenant_id":"tenant-a","val":"v2"}`), true, nil
			},
		},
		{
			DocumentID: []byte("b1"),
			Update: func([]byte) ([]byte, bool, error) {
				t.Fatal("callback must not run for hidden row in mixed batch")
				return nil, false, nil
			},
		},
	})
	if err != nil {
		t.Fatalf("UpdateBatchContext(mixed): %v", err)
	}
	if !mixedRes[0].Matched || !mixedRes[0].Modified || mixedRes[1].Matched || mixedRes[1].Modified {
		t.Fatalf("unexpected mixed results: %+v", mixedRes)
	}
	mixedStats := col.LastUpdateStats()
	if mixedStats.Matched != 1 || mixedStats.Modified != 1 {
		t.Fatalf("mixed batch LastUpdateStats() = {Matched:%d Modified:%d}, want {1, 1}", mixedStats.Matched, mixedStats.Modified)
	}
}

func TestCollectionUpdateBatchContext_TemplateV1TD1HBatchAndStoredTemplates(t *testing.T) {
	_, mgr := openRLSTestManager(t)
	meta := &CollectionMeta{
		Name:    "rls_update_batch_td1h",
		Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("rls_update_batch_td1h")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	ctxA := WithPrincipal(context.Background(), Principal{TenantID: "tenant-a"})
	ctxBypass := WithPrincipal(context.Background(), Principal{AllowBypass: true})

	// Seed two tenant-a docs using a stored schema (storedEnc1 is TD1I, storedEnc2 is TD1H).
	var storedEnc TemplateV1Encoder
	seed1, err := storedEnc.EncodeDocumentJSON([]byte(`{"id":"d1","tenant_id":"tenant-a","val":"v1"}`))
	if err != nil {
		t.Fatalf("EncodeDocumentJSON seed1: %v", err)
	}
	seed2, err := storedEnc.EncodeDocumentJSON([]byte(`{"id":"d2","tenant_id":"tenant-a","val":"v1"}`))
	if err != nil {
		t.Fatalf("EncodeDocumentJSON seed2: %v", err)
	}
	if _, err := col.InsertContext(ctxBypass, []byte("d1"), seed1); err != nil {
		t.Fatalf("Insert d1: %v", err)
	}
	if _, err := col.InsertContext(ctxBypass, []byte("d2"), seed2); err != nil {
		t.Fatalf("Insert d2: %v", err)
	}

	// Case 1: TD1H replacement referencing an already-stored template (allowed for tenant-a).
	storedTD1H, err := storedEnc.EncodeDocumentJSON([]byte(`{"id":"d1","tenant_id":"tenant-a","val":"stored-td1h"}`))
	if err != nil {
		t.Fatalf("EncodeDocumentJSON storedTD1H: %v", err)
	}
	if !hasTemplateV1Magic(storedTD1H, templateV1InsertDocumentMagic) {
		t.Fatalf("expected TD1H magic for second encoded doc, got %q", storedTD1H[:min(4, len(storedTD1H))])
	}
	res, err := col.UpdateBatchContext(ctxA, []UpdateBatchItem{
		{
			DocumentID: []byte("d1"),
			Update: func([]byte) ([]byte, bool, error) {
				return storedTD1H, true, nil
			},
		},
	})
	if err != nil {
		t.Fatalf("UpdateBatchContext(stored TD1H): %v", err)
	}
	if len(res) != 1 || !res[0].Matched || !res[0].Modified {
		t.Fatalf("unexpected results for stored TD1H: %+v", res)
	}

	// Case 2: TD1H replacement appearing BEFORE its defining TD1I in the same batch (allowed).
	var batchEnc TemplateV1Encoder
	batchTD1I, err := batchEnc.EncodeDocumentJSON([]byte(`{"id":"d2","tenant_id":"tenant-a","batch_only_field":"ok-i","val":"v2"}`))
	if err != nil {
		t.Fatalf("EncodeDocumentJSON batchTD1I: %v", err)
	}
	batchTD1H, err := batchEnc.EncodeDocumentJSON([]byte(`{"id":"d1","tenant_id":"tenant-a","batch_only_field":"ok-h","val":"v2"}`))
	if err != nil {
		t.Fatalf("EncodeDocumentJSON batchTD1H: %v", err)
	}
	if !hasTemplateV1Magic(batchTD1I, templateV1InputMagic) || !hasTemplateV1Magic(batchTD1H, templateV1InsertDocumentMagic) {
		t.Fatalf("expected TD1I + TD1H pair")
	}
	res, err = col.UpdateBatchContext(ctxA, []UpdateBatchItem{
		{
			DocumentID: []byte("d1"),
			Update: func([]byte) ([]byte, bool, error) {
				return batchTD1H, true, nil
			},
		},
		{
			DocumentID: []byte("d2"),
			Update: func([]byte) ([]byte, bool, error) {
				return batchTD1I, true, nil
			},
		},
	})
	if err != nil {
		t.Fatalf("UpdateBatchContext(TD1H before TD1I): %v", err)
	}
	if len(res) != 2 || !res[0].Modified || !res[1].Modified {
		t.Fatalf("unexpected results for TD1H+TD1I batch: %+v", res)
	}

	// Case 3: Cross-tenant smuggling via TD1H before its defining TD1I must fail
	// with ErrRLSDenied and roll back atomically (neither d1 nor d2 updated).
	var smuggleEnc TemplateV1Encoder
	smuggleTD1I, err := smuggleEnc.EncodeDocumentJSON([]byte(`{"id":"d2","tenant_id":"tenant-a","smuggle_field":"a-ok","val":"v3"}`))
	if err != nil {
		t.Fatalf("EncodeDocumentJSON smuggleTD1I: %v", err)
	}
	smuggleTD1H, err := smuggleEnc.EncodeDocumentJSON([]byte(`{"id":"d1","tenant_id":"tenant-b","smuggle_field":"forged","val":"v3"}`))
	if err != nil {
		t.Fatalf("EncodeDocumentJSON smuggleTD1H: %v", err)
	}
	_, err = col.UpdateBatchContext(ctxA, []UpdateBatchItem{
		{
			DocumentID: []byte("d1"),
			Update: func([]byte) ([]byte, bool, error) {
				return smuggleTD1H, true, nil
			},
		},
		{
			DocumentID: []byte("d2"),
			Update: func([]byte) ([]byte, bool, error) {
				return smuggleTD1I, true, nil
			},
		},
	})
	if !errors.Is(err, ErrRLSDenied) {
		t.Fatalf("expected ErrRLSDenied for cross-tenant TD1H replacement, got %v", err)
	}
	// Verify atomic rollback: d2 must still have val="v2" (not "v3").
	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
	}
	defer func() { _ = mat.Close() }()
	rawD2, err := col.GetContext(ctxBypass, []byte("d2"))
	if err != nil {
		t.Fatalf("GetContext d2: %v", err)
	}
	jsonD2, err := mat.MaterializeJSONInto(nil, rawD2)
	if err != nil {
		t.Fatalf("MaterializeJSONInto d2: %v", err)
	}
	var obj map[string]any
	if err := json.Unmarshal(jsonD2, &obj); err != nil {
		t.Fatalf("Unmarshal d2: %v", err)
	}
	if obj["val"] != "v2" {
		t.Fatalf("atomic rollback failed: d2 val=%v want v2", obj["val"])
	}
}
