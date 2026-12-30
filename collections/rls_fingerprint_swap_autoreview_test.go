package collections

import (
	"bytes"
	"context"
	"errors"
	"testing"
)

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
		})
	}
}
