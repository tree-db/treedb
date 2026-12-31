package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"
)

func TestAutoreview_AccessFlagsRequireMetaVersionV9(t *testing.T) {
	for _, tc := range []struct {
		name string
		meta CollectionMeta
	}{
		{
			name: "requires_rls",
			meta: CollectionMeta{
				Name:        "v9_rls",
				RequiresRLS: true,
				Options:     CollectionOptions{DocumentFormat: DocumentFormatJSON},
			},
		},
		{
			name: "private_staging",
			meta: CollectionMeta{
				Name:           "v9_staging",
				PrivateStaging: true,
				Options:        CollectionOptions{DocumentFormat: DocumentFormatJSON},
			},
		},
		{
			name: "requires_rls_and_document_constraints",
			meta: CollectionMeta{
				Name:        "v9_rls_dc",
				RequiresRLS: true,
				Options: CollectionOptions{
					Engine:         EngineDocument,
					DocumentFormat: DocumentFormatJSON,
					DocumentConstraints: &DocumentConstraints{
						Columns: []DocumentColumnConstraint{{Name: "id", Type: RowColInt64}},
					},
				},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := encodeCollectionMeta(tc.meta)
			if err != nil {
				t.Fatalf("encodeCollectionMeta: %v", err)
			}
			unwrapped, err := decodeCollectionMetaEnvelope(raw)
			if err != nil {
				t.Fatalf("decodeCollectionMetaEnvelope: %v", err)
			}
			var disk collectionMetaDisk
			if err := json.Unmarshal(unwrapped, &disk); err != nil {
				t.Fatalf("json.Unmarshal: %v", err)
			}
			if disk.Version != collectionMetaVersionV9 {
				t.Fatalf("encoded version = %d, want %d", disk.Version, collectionMetaVersionV9)
			}
			got, err := decodeCollectionMeta(raw)
			if err != nil {
				t.Fatalf("decodeCollectionMeta(v9): %v", err)
			}
			if got.RequiresRLS != tc.meta.RequiresRLS || got.PrivateStaging != tc.meta.PrivateStaging {
				t.Fatalf("decoded flags = (rls=%v, staging=%v), want (%v, %v)", got.RequiresRLS, got.PrivateStaging, tc.meta.RequiresRLS, tc.meta.PrivateStaging)
			}

			// Older disk versions (V7/V8) smuggling RequiresRLS or PrivateStaging must fail closed.
			for _, badVer := range []int{collectionMetaVersion, collectionMetaVersionV8} {
				badDisk := disk
				badDisk.Version = badVer
				badJSON, err := json.Marshal(badDisk)
				if err != nil {
					t.Fatalf("json.Marshal(bad v%d): %v", badVer, err)
				}
				badEnv, err := encodeCollectionMetaEnvelope(badJSON)
				if err != nil {
					t.Fatalf("encodeCollectionMetaEnvelope(bad v%d): %v", badVer, err)
				}
				if _, err := decodeCollectionMeta(badEnv); err == nil {
					t.Fatalf("decodeCollectionMeta accepted v%d record with access flags", badVer)
				}
			}

			// Wire/WAL payload round-trip for V9 (when !create).
			if !tc.meta.PrivateStaging {
				walPayload, err := EncodeCatalogCreateCollectionCommandWALPayload(tc.meta)
				if err != nil {
					t.Fatalf("EncodeCatalogCreateCollectionCommandWALPayload: %v", err)
				}
				decWAL, err := DecodeCatalogCreateCollectionCommandWALPayload(walPayload, false)
				if err != nil {
					t.Fatalf("DecodeCatalogCreateCollectionCommandWALPayload(v9): %v", err)
				}
				if decWAL.RequiresRLS != tc.meta.RequiresRLS {
					t.Fatalf("decoded WAL RequiresRLS = %v, want %v", decWAL.RequiresRLS, tc.meta.RequiresRLS)
				}
			}
		})
	}
}

func TestAutoreview_ProtectionFlagsChangeCatalogFingerprints(t *testing.T) {
	baseMeta := CollectionMeta{
		Name: "fp_flags",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
		},
	}
	baseCat := &collectionCatalog{
		meta:  baseMeta,
		roots: map[string]uint64{"primary": 42},
	}

	baseMetaFP, err := collectionMetaSchemaFingerprint(baseMeta)
	if err != nil {
		t.Fatalf("collectionMetaSchemaFingerprint(base): %v", err)
	}
	baseSchemaFP, err := legacyCatalogSchemaFingerprint(baseCat)
	if err != nil {
		t.Fatalf("legacyCatalogSchemaFingerprint(base): %v", err)
	}
	baseFullFP, err := legacyCatalogFingerprint(baseCat)
	if err != nil {
		t.Fatalf("legacyCatalogFingerprint(base): %v", err)
	}

	for _, tc := range []struct {
		name   string
		mutate func(*CollectionMeta)
	}{
		{
			name:   "private_staging",
			mutate: func(m *CollectionMeta) { m.PrivateStaging = true },
		},
		{
			name:   "requires_rls",
			mutate: func(m *CollectionMeta) { m.RequiresRLS = true },
		},
		{
			name: "both_flags",
			mutate: func(m *CollectionMeta) {
				m.PrivateStaging = true
				m.RequiresRLS = true
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			meta := baseMeta
			tc.mutate(&meta)
			cat := &collectionCatalog{
				meta:  meta,
				roots: map[string]uint64{"primary": 42},
			}
			metaFP, err := collectionMetaSchemaFingerprint(meta)
			if err != nil {
				t.Fatalf("collectionMetaSchemaFingerprint(%s): %v", tc.name, err)
			}
			if metaFP == baseMetaFP {
				t.Fatalf("collectionMetaSchemaFingerprint(%s) unchanged", tc.name)
			}
			schemaFP, err := legacyCatalogSchemaFingerprint(cat)
			if err != nil {
				t.Fatalf("legacyCatalogSchemaFingerprint(%s): %v", tc.name, err)
			}
			if schemaFP == baseSchemaFP {
				t.Fatalf("legacyCatalogSchemaFingerprint(%s) unchanged", tc.name)
			}
			fullFP, err := legacyCatalogFingerprint(cat)
			if err != nil {
				t.Fatalf("legacyCatalogFingerprint(%s): %v", tc.name, err)
			}
			if fullFP == baseFullFP {
				t.Fatalf("legacyCatalogFingerprint(%s) unchanged", tc.name)
			}
		})
	}
}

func TestAutoreview_StaleHandleEnforcesPersistedRequiresRLSOnSwap(t *testing.T) {
	for _, legacy := range []bool{true, false} {
		name := "native"
		if legacy {
			name = "legacy"
		}
		t.Run(name, func(t *testing.T) {
			mgr, _, cleanup := openSwapTestManager(t, legacy)
			defer cleanup()

			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name:    "protected",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("CreateCollection(protected): %v", err)
			}
			staleCol, err := mgr.OpenCollection("protected")
			if err != nil {
				t.Fatalf("OpenCollection(protected): %v", err)
			}
			if _, err := staleCol.Insert([]byte("k1"), []byte(`{"tenant":"a","v":"before"}`)); err != nil {
				t.Fatalf("Insert(before): %v", err)
			}
			// Prime handle-local and write-domain catalog caches before the swap.
			if got, found, err := staleCol.GetInto([]byte("k1"), nil); err != nil || !found || !bytes.Contains(got, []byte(`"before"`)) {
				t.Fatalf("pre-swap GetInto = (%q, %v, %v), want before", got, found, err)
			}

			// Create a replacement catalog with persisted RequiresRLS=true, populate
			// it under its own temporary policy, swap it into "protected", and then
			// disable the in-memory manager policy so staleCol.RLSEnabled() is false
			// while the persisted replacement catalog in storage has RequiresRLS=true.
			mgr.SetCollectionRLSPolicy("protected_repl", RLSPolicy{
				Enabled:     true,
				TenantField: "tenant",
			})
			mgr.SetCollectionRLSPolicy("protected", RLSPolicy{
				Enabled:     true,
				TenantField: "tenant",
			})
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name:        "protected_repl",
				RequiresRLS: true,
				Options:     CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("CreateCollection(protected_repl): %v", err)
			}
			replCol, err := mgr.OpenCollection("protected_repl")
			if err != nil {
				t.Fatalf("OpenCollection(protected_repl): %v", err)
			}
			bypassCtx := WithPrincipal(context.Background(), Principal{AllowBypass: true})
			if _, err := replCol.InsertContext(bypassCtx, []byte("k1"), []byte(`{"tenant":"a","v":"secret_a"}`)); err != nil {
				t.Fatalf("InsertContext(k1): %v", err)
			}
			if _, err := replCol.InsertContext(bypassCtx, []byte("k2"), []byte(`{"tenant":"b","v":"secret_b"}`)); err != nil {
				t.Fatalf("InsertContext(k2): %v", err)
			}
			if _, err := mgr.SwapCollections([]CollectionSwapSpec{{
				Target:      "protected",
				Replacement: "protected_repl",
				Backup:      "protected_bak",
			}}); err != nil {
				t.Fatalf("SwapCollections: %v", err)
			}
			// Open a live handle to the swapped-in RequiresRLS=true replacement while
			// the manager policy is still active, then disable the manager policy so
			// staleCol (pre-swap) reports RLSEnabled()==false while persisted storage
			// has RequiresRLS=true, and liveCol tests both public and inner-gate paths.
			liveCol, err := mgr.OpenCollection("protected")
			if err != nil {
				t.Fatalf("OpenCollection(protected post-swap): %v", err)
			}
			mgr.SetCollectionRLSPolicy("protected", RLSPolicy{Enabled: false})
			if staleCol.RLSEnabled() {
				t.Fatalf("precondition failed: staleCol.RLSEnabled() = true, want false")
			}

			// Prime the write-domain catalog cache with an authorized bypass read so
			// the one-shot cache also holds the RequiresRLS=true replacement catalog.
			if got, err := staleCol.GetContext(bypassCtx, []byte("k1")); err != nil || !bytes.Contains(got, []byte(`"secret_a"`)) {
				t.Fatalf("GetContext(bypass) = (%q, %v), want secret_a", got, err)
			}

			// All context-free read and scan APIs on the pre-swap handle must fail
			// closed with ErrRLSMissingPrincipal and deliver zero rows.
			if _, err := staleCol.Get([]byte("k1")); !errors.Is(err, ErrRLSMissingPrincipal) {
				t.Fatalf("stale Get err = %v, want ErrRLSMissingPrincipal", err)
			}
			if _, _, err := staleCol.GetInto([]byte("k1"), nil); !errors.Is(err, ErrRLSMissingPrincipal) {
				t.Fatalf("stale GetInto err = %v, want ErrRLSMissingPrincipal", err)
			}
			if _, _, _, err := staleCol.GetIntoWithFormat([]byte("k1"), nil); !errors.Is(err, ErrRLSMissingPrincipal) {
				t.Fatalf("stale GetIntoWithFormat err = %v, want ErrRLSMissingPrincipal", err)
			}
			if _, err := staleCol.GetContext(context.Background(), []byte("k1")); !errors.Is(err, ErrRLSMissingPrincipal) {
				t.Fatalf("stale GetContext(no principal) err = %v, want ErrRLSMissingPrincipal", err)
			}
			if _, _, _, err := staleCol.GetIntoWithFormatContext(context.Background(), []byte("k1"), nil); !errors.Is(err, ErrRLSMissingPrincipal) {
				t.Fatalf("stale GetIntoWithFormatContext(no principal) err = %v, want ErrRLSMissingPrincipal", err)
			}

			delivered := 0
			if _, err := staleCol.ScanDocumentsFunc(10, func(DocumentRecord) (bool, error) {
				delivered++
				return true, nil
			}); !errors.Is(err, ErrRLSMissingPrincipal) || delivered != 0 {
				t.Fatalf("stale ScanDocumentsFunc = (delivered=%d, err=%v), want (0, ErrRLSMissingPrincipal)", delivered, err)
			}
			if _, err := staleCol.ScanDocumentIDsFunc(10, func([]byte) (bool, error) {
				delivered++
				return true, nil
			}); !errors.Is(err, ErrRLSMissingPrincipal) || delivered != 0 {
				t.Fatalf("stale ScanDocumentIDsFunc = (delivered=%d, err=%v), want (0, ErrRLSMissingPrincipal)", delivered, err)
			}
			if _, _, err := staleCol.ScanDocumentIDsPhysicalFunc(10, func([]byte) (bool, error) {
				delivered++
				return true, nil
			}); !errors.Is(err, ErrRLSMissingPrincipal) || delivered != 0 {
				t.Fatalf("stale ScanDocumentIDsPhysicalFunc = (delivered=%d, err=%v), want (0, ErrRLSMissingPrincipal)", delivered, err)
			}
			if _, err := staleCol.ScanBorrowedDocumentsFunc(10, func(BorrowedDocumentRecord) (bool, error) {
				delivered++
				return true, nil
			}); !errors.Is(err, ErrRLSMissingPrincipal) || delivered != 0 {
				t.Fatalf("stale ScanBorrowedDocumentsFunc = (delivered=%d, err=%v), want (0, ErrRLSMissingPrincipal)", delivered, err)
			}
			if _, err := staleCol.ScanDocumentsAfterFuncContext(context.Background(), nil, 10, func(DocumentRecord) (bool, error) {
				delivered++
				return true, nil
			}); !errors.Is(err, ErrRLSMissingPrincipal) || delivered != 0 {
				t.Fatalf("stale ScanDocumentsAfterFuncContext(no principal) = (delivered=%d, err=%v), want (0, ErrRLSMissingPrincipal)", delivered, err)
			}

			// PRRT_kwDOWSOVKs7KsHuL: context-free write APIs and inner unleased write
			// gates (simulating a concurrent RLS toggle or stale cached handle where
			// c.RLSEnabled() was false at entry) must fail closed with
			// ErrRLSMissingPrincipal on both native prepared opens and legacy write
			// paths, while authorized context-aware writes succeed.
			if _, err := liveCol.insertWithAccess([]byte("k_stale_ins"), []byte(`{"tenant":"a","v":"denied"}`), false); !errors.Is(err, ErrRLSMissingPrincipal) {
				t.Fatalf("liveCol insertWithAccess(false) err = %v, want ErrRLSMissingPrincipal", err)
			}
			if _, err := liveCol.insertBatchWithLockContextAccess(nil, [][]byte{[]byte("k_stale_b1"), []byte("k_stale_b2")}, [][]byte{[]byte(`{"tenant":"a","v":"d1"}`), []byte(`{"tenant":"a","v":"d2"}`)}, false); !errors.Is(err, ErrRLSMissingPrincipal) {
				t.Fatalf("liveCol insertBatchWithLockContextAccess(false) err = %v, want ErrRLSMissingPrincipal", err)
			}
			if _, _, err := liveCol.updateWithChangeOpWithAccess([]byte("k1"), func(cur []byte) ([]byte, bool, error) {
				return []byte(`{"tenant":"a","v":"mut"}`), true, nil
			}, ChangeOpUpdate, nil, false); !errors.Is(err, ErrRLSMissingPrincipal) {
				t.Fatalf("liveCol updateWithChangeOpWithAccess(false) err = %v, want ErrRLSMissingPrincipal", err)
			}
			if _, err := liveCol.updateBatchUnchecked([]UpdateBatchItem{{
				DocumentID: []byte("k1"),
				Update: func(cur []byte) ([]byte, bool, error) {
					return []byte(`{"tenant":"a","v":"mut_batch"}`), true, nil
				},
			}}); !errors.Is(err, ErrRLSMissingPrincipal) {
				t.Fatalf("liveCol updateBatchUnchecked err = %v, want ErrRLSMissingPrincipal", err)
			}
			if _, err := liveCol.deleteDocumentIfWithAccess([]byte("k1"), nil, false); !errors.Is(err, ErrRLSMissingPrincipal) {
				t.Fatalf("liveCol deleteDocumentIfWithAccess(false) err = %v, want ErrRLSMissingPrincipal", err)
			}
			if _, err := liveCol.deleteBatchWithAccess([][]byte{[]byte("k1")}, nil, false); !errors.Is(err, ErrRLSMissingPrincipal) {
				t.Fatalf("liveCol deleteBatchWithAccess(false) err = %v, want ErrRLSMissingPrincipal", err)
			}
			if _, err := liveCol.mutateDocumentUnchecked([]byte("k1"), DocumentMutation{Ops: []FieldMutation{{Op: FieldOpSet, Path: "v", Value: FieldString("mutated")}}}, MutateOptions{}); !errors.Is(err, ErrRLSMissingPrincipal) {
				t.Fatalf("liveCol mutateDocumentUnchecked err = %v, want ErrRLSMissingPrincipal", err)
			}
			if _, err := liveCol.InsertContext(context.Background(), []byte("k_no_p"), []byte(`{"tenant":"a","v":"denied"}`)); !errors.Is(err, ErrRLSMissingPrincipal) {
				t.Fatalf("liveCol InsertContext(no principal) err = %v, want ErrRLSMissingPrincipal", err)
			}
			if _, _, err := liveCol.UpdateContext(context.Background(), []byte("k1"), func(cur []byte) ([]byte, bool, error) {
				return []byte(`{"tenant":"a","v":"denied"}`), true, nil
			}); !errors.Is(err, ErrRLSMissingPrincipal) {
				t.Fatalf("liveCol UpdateContext(no principal) err = %v, want ErrRLSMissingPrincipal", err)
			}
			if err := liveCol.DeleteContext(context.Background(), []byte("k1")); !errors.Is(err, ErrRLSMissingPrincipal) {
				t.Fatalf("liveCol DeleteContext(no principal) err = %v, want ErrRLSMissingPrincipal", err)
			}
			// Pre-swap native handle (where staleCol.RLSEnabled() == false) must reject
			// all context-free public writes with ErrRLSMissingPrincipal.
			if !legacy {
				if _, err := staleCol.Insert([]byte("k_stale_ins"), []byte(`{"tenant":"a","v":"denied"}`)); !errors.Is(err, ErrRLSMissingPrincipal) {
					t.Fatalf("staleCol Insert err = %v, want ErrRLSMissingPrincipal", err)
				}
				if _, err := staleCol.InsertBatch([][]byte{[]byte("k_stale_b1"), []byte("k_stale_b2")}, [][]byte{[]byte(`{"tenant":"a","v":"d1"}`), []byte(`{"tenant":"a","v":"d2"}`)}); !errors.Is(err, ErrRLSMissingPrincipal) {
					t.Fatalf("staleCol InsertBatch err = %v, want ErrRLSMissingPrincipal", err)
				}
				if _, _, err := staleCol.Update([]byte("k1"), func(cur []byte) ([]byte, bool, error) {
					return []byte(`{"tenant":"a","v":"mut"}`), true, nil
				}); !errors.Is(err, ErrRLSMissingPrincipal) {
					t.Fatalf("staleCol Update err = %v, want ErrRLSMissingPrincipal", err)
				}
				if _, err := staleCol.UpdateBatch([]UpdateBatchItem{{
					DocumentID: []byte("k1"),
					Update: func(cur []byte) ([]byte, bool, error) {
						return []byte(`{"tenant":"a","v":"mut_stale_batch"}`), true, nil
					},
				}}); !errors.Is(err, ErrRLSMissingPrincipal) {
					t.Fatalf("staleCol UpdateBatch err = %v, want ErrRLSMissingPrincipal", err)
				}
				if _, err := staleCol.Replace([]byte("k1"), []byte(`{"tenant":"a","v":"rep"}`)); !errors.Is(err, ErrRLSMissingPrincipal) {
					t.Fatalf("staleCol Replace err = %v, want ErrRLSMissingPrincipal", err)
				}
				if err := staleCol.Delete([]byte("k1")); !errors.Is(err, ErrRLSMissingPrincipal) {
					t.Fatalf("staleCol Delete err = %v, want ErrRLSMissingPrincipal", err)
				}
				if _, err := staleCol.DeleteBatch([][]byte{[]byte("k1")}); !errors.Is(err, ErrRLSMissingPrincipal) {
					t.Fatalf("staleCol DeleteBatch err = %v, want ErrRLSMissingPrincipal", err)
				}
				if _, err := staleCol.MutateDocument([]byte("k1"), DocumentMutation{Ops: []FieldMutation{{Op: FieldOpSet, Path: "v", Value: FieldString("mutated")}}}, MutateOptions{}); !errors.Is(err, ErrRLSMissingPrincipal) {
					t.Fatalf("staleCol MutateDocument err = %v, want ErrRLSMissingPrincipal", err)
				}
			}
			// Authorized bypass writes on the live handle must still succeed.
			if _, err := liveCol.InsertContext(bypassCtx, []byte("k_bypass"), []byte(`{"tenant":"a","v":"ok_bypass"}`)); err != nil {
				t.Fatalf("liveCol InsertContext(bypass) err = %v", err)
			}
			if _, err := liveCol.InsertBatchContext(bypassCtx, [][]byte{[]byte("k_bypass_b1"), []byte("k_bypass_b2")}, [][]byte{[]byte(`{"tenant":"a","v":"b1"}`), []byte(`{"tenant":"a","v":"b2"}`)}); err != nil {
				t.Fatalf("liveCol InsertBatchContext(bypass) err = %v", err)
			}
			if matched, modified, err := liveCol.UpdateContext(bypassCtx, []byte("k_bypass"), func(cur []byte) ([]byte, bool, error) {
				return []byte(`{"tenant":"a","v":"ok_bypass_upd"}`), true, nil
			}); err != nil || !matched || !modified {
				t.Fatalf("liveCol UpdateContext(bypass) = (%v, %v, %v), want (true, true, nil)", matched, modified, err)
			}
			if matched, err := liveCol.ReplaceContext(bypassCtx, []byte("k_bypass"), []byte(`{"tenant":"a","v":"ok_bypass_rep"}`)); err != nil || !matched {
				t.Fatalf("liveCol ReplaceContext(bypass) = (%v, %v), want (true, nil)", matched, err)
			}
			if deleted, err := liveCol.DeleteBatchContext(bypassCtx, [][]byte{[]byte("k_bypass"), []byte("k_bypass_b1"), []byte("k_bypass_b2")}); err != nil || deleted != 3 {
				t.Fatalf("liveCol DeleteBatchContext(bypass) = (%d, %v), want (3, nil)", deleted, err)
			}

			// Now install an active manager RLS policy on "protected":
			// - Tenant "a" context-aware reads/scans must see only tenant "a".
			// - Direct nativeScanDocuments (simulating a concurrent RLS toggle
			//   between outer check and capture) must STILL fail closed!
			mgr.SetCollectionRLSPolicy("protected", RLSPolicy{
				Enabled:     true,
				TenantField: "tenant",
			})
			tenantACtx := WithPrincipal(context.Background(), Principal{TenantID: "a"})
			if got, err := staleCol.GetContext(tenantACtx, []byte("k1")); err != nil || !bytes.Contains(got, []byte(`"secret_a"`)) {
				t.Fatalf("GetContext(tenant a, k1) = (%q, %v), want secret_a", got, err)
			}
			if _, err := staleCol.GetContext(tenantACtx, []byte("k2")); !errors.Is(err, ErrNotFound) {
				t.Fatalf("GetContext(tenant a, k2) err = %v, want ErrNotFound", err)
			}
			var ids []string
			if _, err := staleCol.ScanDocumentsAfterFuncContext(tenantACtx, nil, 10, func(rec DocumentRecord) (bool, error) {
				ids = append(ids, string(rec.ID))
				return true, nil
			}); err != nil {
				t.Fatalf("ScanDocumentsAfterFuncContext(tenant a): %v", err)
			}
			if len(ids) != 1 || ids[0] != "k1" {
				t.Fatalf("ScanDocumentsAfterFuncContext(tenant a) ids = %v, want [k1]", ids)
			}

			// Even with c.RLSEnabled() == true, direct context-free native capture
			// helpers must NEVER admit a RequiresRLS catalog without an explicit
			// authorization decision.
			if !legacy {
				if _, err := staleCol.nativeScanDocuments(nil, 10, true, func(DocumentRecord) (bool, error) {
					delivered++
					return true, nil
				}); !errors.Is(err, ErrRLSMissingPrincipal) || delivered != 0 {
					t.Fatalf("nativeScanDocuments with RLSEnabled()=true = (delivered=%d, err=%v), want (0, ErrRLSMissingPrincipal)", delivered, err)
				}
				if _, err := staleCol.nativeScanBorrowedDocuments(nil, 10, func(BorrowedDocumentRecord) (bool, error) {
					delivered++
					return true, nil
				}); !errors.Is(err, ErrRLSMissingPrincipal) || delivered != 0 {
					t.Fatalf("nativeScanBorrowedDocuments with RLSEnabled()=true = (delivered=%d, err=%v), want (0, ErrRLSMissingPrincipal)", delivered, err)
				}
				if _, _, err := staleCol.nativeScanDocumentIDsPhysical(10, func([]byte) (bool, error) {
					delivered++
					return true, nil
				}); !errors.Is(err, ErrRLSMissingPrincipal) || delivered != 0 {
					t.Fatalf("nativeScanDocumentIDsPhysical with RLSEnabled()=true = (delivered=%d, err=%v), want (0, ErrRLSMissingPrincipal)", delivered, err)
				}
			}

			// PRRT_kwDOWSOVKs7Ko8De: nil callback must be rejected upfront even on
			// empty/no-row scans without panicking.
			if _, err := staleCol.ScanDocumentsAfterFuncContext(tenantACtx, nil, 10, nil); err == nil {
				t.Fatalf("ScanDocumentsAfterFuncContext(nil fn) err = nil, want non-nil error")
			}

			// PRRT_kwDOWSOVKs7Ko8Dj + PRRT_kwDOWSOVKs7Ko8Do:
			// Single-snapshot isolation + view-bound TemplateV1 materializer:
			// Insert TemplateV1 docs with tenant b (denied) followed by tenant a (allowed),
			// then inside the first callback drop the collection AND insert another row on
			// a replacement — the scan must finish using its original pinned read view
			// (no template resolution failure and no post-snapshot row leakage).
			mgr.SetCollectionRLSPolicy("tpl_rls_scan", RLSPolicy{
				Enabled:     true,
				TenantField: "tenant",
			})
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name:        "tpl_rls_scan",
				RequiresRLS: true,
				Options:     CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
			}); err != nil {
				t.Fatalf("CreateCollection(tpl_rls_scan): %v", err)
			}
			tplCol, err := mgr.OpenCollection("tpl_rls_scan")
			if err != nil {
				t.Fatalf("OpenCollection(tpl_rls_scan): %v", err)
			}
			for _, row := range []struct {
				id  string
				doc string
			}{
				{"r1", `{"tenant":"b","v":"skip1"}`},
				{"r2", `{"tenant":"a","v":"keep1"}`},
				{"r3", `{"tenant":"b","v":"skip2"}`},
				{"r4", `{"tenant":"a","v":"keep2"}`},
				{"r5", `{"tenant":"a","v":"keep3"}`},
			} {
				enc, encErr := EncodeTemplateV1DocumentJSON([]byte(row.doc))
				if encErr != nil {
					t.Fatalf("EncodeTemplateV1DocumentJSON(%s): %v", row.id, encErr)
				}
				if _, insErr := tplCol.InsertContext(bypassCtx, []byte(row.id), enc); insErr != nil {
					t.Fatalf("InsertContext(%s): %v", row.id, insErr)
				}
			}
			var tplIDs []string
			droppedOnce := false
			trunc, err := tplCol.ScanDocumentsAfterFuncContext(tenantACtx, nil, 2, func(rec DocumentRecord) (bool, error) {
				tplIDs = append(tplIDs, string(rec.ID))
				if !droppedOnce {
					droppedOnce = true
					// Drop the live collection mid-scan while the pinned read view is active.
					if _, dropErr := mgr.DropCollection("tpl_rls_scan"); dropErr != nil {
						return false, dropErr
					}
				}
				return true, nil
			})
			if err != nil {
				t.Fatalf("TemplateV1 ScanDocumentsAfterFuncContext across mid-scan drop: %v", err)
			}
			if !trunc {
				t.Fatalf("TemplateV1 ScanDocumentsAfterFuncContext truncated = false, want true (r5 remains on snapshot)")
			}
			if len(tplIDs) != 2 || tplIDs[0] != "r2" || tplIDs[1] != "r4" {
				t.Fatalf("TemplateV1 ScanDocumentsAfterFuncContext ids = %v, want [r2 r4]", tplIDs)
			}

			// PRRT_kwDOWSOVKs7Kri9N + PRRT_kwDOWSOVKs7KsHuL: unleased context-free
			// native beginWithPrivateLease, beginPreparedWithLease, and
			// beginPreparedPooledWithLease must reject a RequiresRLS=true replacement
			// on a stale handle, while authorized tenant context writes succeed.
			if _, err := liveCol.InsertContext(tenantACtx, []byte("k_tenant_a"), []byte(`{"tenant":"a","v":"ok_a"}`)); err != nil {
				t.Fatalf("liveCol InsertContext(tenant a) err = %v", err)
			}
			if _, err := liveCol.InsertBatchContext(tenantACtx, [][]byte{[]byte("k_tenant_a_b1"), []byte("k_tenant_a_b2")}, [][]byte{[]byte(`{"tenant":"a","v":"b1"}`), []byte(`{"tenant":"a","v":"b2"}`)}); err != nil {
				t.Fatalf("liveCol InsertBatchContext(tenant a) err = %v", err)
			}
			if matched, modified, err := liveCol.UpdateContext(tenantACtx, []byte("k_tenant_a"), func(cur []byte) ([]byte, bool, error) {
				return []byte(`{"tenant":"a","v":"ok_a_upd"}`), true, nil
			}); err != nil || !matched || !modified {
				t.Fatalf("liveCol UpdateContext(tenant a) = (%v, %v, %v), want (true, true, nil)", matched, modified, err)
			}
			if matched, err := liveCol.ReplaceContext(tenantACtx, []byte("k_tenant_a"), []byte(`{"tenant":"a","v":"ok_a_rep"}`)); err != nil || !matched {
				t.Fatalf("liveCol ReplaceContext(tenant a) = (%v, %v), want (true, nil)", matched, err)
			}
			if deleted, err := liveCol.DeleteBatchContext(tenantACtx, [][]byte{[]byte("k_tenant_a"), []byte("k_tenant_a_b1"), []byte("k_tenant_a_b2")}); err != nil || deleted != 3 {
				t.Fatalf("liveCol DeleteBatchContext(tenant a) = (%d, %v), want (3, nil)", deleted, err)
			}
			if !legacy {
				if tx, err := staleCol.nativeJSON.beginWithPrivateLease(staleCol.privateStagingLease, staleCol.name); !errors.Is(err, ErrRLSMissingPrincipal) {
					if tx != nil {
						_ = tx.Close()
					}
					t.Fatalf("stale unleased beginWithPrivateLease err = %v, want ErrRLSMissingPrincipal", err)
				}
				if tx, err := staleCol.nativeJSON.beginPreparedWithLease(staleCol.privateStagingLease, staleCol.name); !errors.Is(err, ErrRLSMissingPrincipal) {
					if tx != nil {
						_ = tx.Close()
					}
					t.Fatalf("stale unleased beginPreparedWithLease err = %v, want ErrRLSMissingPrincipal", err)
				}
				if tx, err := staleCol.nativeJSON.beginPreparedPooledWithLease(staleCol.privateStagingLease, staleCol.name); !errors.Is(err, ErrRLSMissingPrincipal) {
					if tx != nil {
						_ = tx.releasePooled()
					}
					t.Fatalf("stale unleased beginPreparedPooledWithLease err = %v, want ErrRLSMissingPrincipal", err)
				}
			}
		})
	}
}
