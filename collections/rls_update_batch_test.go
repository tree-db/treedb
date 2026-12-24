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

			// Verify stored values via JSON materializer.
			mat, err := col.NewStoredDocumentJSONMaterializer()
			if err != nil {
				t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
			}
			defer func() { _ = mat.Close() }()
			for id, wantVal := range map[string]string{"a1": "stripped", "a2": "v2", "b1": "stripped"} {
				raw, err := col.GetContext(ctxBypass, []byte(id))
				if err != nil {
					t.Fatalf("GetContext(%s): err=%v", id, err)
				}
				if format == DocumentFormatTemplateV1 {
					raw, err = mat.StoredDocumentJSON(raw)
					if err != nil {
						t.Fatalf("StoredDocumentJSON(%s): %v", id, err)
					}
				}
				var obj map[string]string
				if err := json.Unmarshal(raw, &obj); err != nil {
					t.Fatalf("Unmarshal(%s): %v", id, err)
				}
				if obj["val"] != wantVal {
					t.Fatalf("doc %s val=%q want %q", id, obj["val"], wantVal)
				}
			}
		})
	}
}
