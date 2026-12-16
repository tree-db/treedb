package collections

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"
	"unsafe"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/memtable"

	treedb "treedb.dev"
)

// The same ordinary APIs must backfill captured physical plus pending primary
// rows and keep old text cuts usable after the current declaration is dropped.
func TestNativeTextPublicDDL(t *testing.T) {
	for _, version := range []TextIndexVersion{TextIndexVersionV2} {
		for _, route := range []string{"legacy", "native"} {
			t.Run(string(version)+"/"+route, func(t *testing.T) {
				dir := t.TempDir()
				var manager *CollectionManager
				var closeOwner func() error
				var checkpoint func() error
				open := func() {
					t.Helper()
					opts := treedb.OptionsFor(treedb.ProfileNoWALFast, dir)
					opts.MemtableMode = "cow_btree"
					opts.BackgroundCheckpointInterval = -1
					opts.BackgroundCheckpointIdleDuration = -1
					if route == "native" {
						owner, err := treedb.Open(opts)
						if err != nil {
							t.Fatal(err)
						}
						closeOwner, checkpoint = owner.Close, owner.Checkpoint
						backend, err := owner.NativeSemanticBackend()
						if err != nil {
							t.Fatal(err)
						}
						manager = NewCollectionManager(backend)
					} else {
						backend, close, err := treedb.OpenBackendWithCachedLeafLog(opts)
						if err != nil {
							t.Fatal(err)
						}
						closeOwner, checkpoint = close, backend.Checkpoint
						manager = NewCollectionManager(backend)
					}
				}
				close := func() {
					t.Helper()
					if manager != nil {
						if err := manager.Close(); err != nil {
							t.Error(err)
						}
						manager = nil
					}
					if closeOwner != nil {
						if err := closeOwner(); err != nil {
							t.Error(err)
						}
						closeOwner = nil
					}
				}
				defer close()
				open()
				if _, err := manager.CreateCollection(&CollectionMeta{Name: "docs", Indexes: []IndexDefinition{{Name: "tenant", Field: "tenant", ValueType: IndexValueString}}}); err != nil {
					t.Fatal(err)
				}
				c, err := manager.OpenCollection("docs")
				if err != nil {
					t.Fatal(err)
				}
				if _, err = c.Insert([]byte("a"), []byte(`{"content":"alpha beta","tenant":"one","embedding":[1,0]}`)); err != nil {
					t.Fatal(err)
				}
				if err = checkpoint(); err != nil {
					t.Fatal(err)
				}
				if _, err = c.Insert([]byte("b"), []byte(`{"content":"alpha gamma","tenant":"two","embedding":[0,1]}`)); err != nil {
					t.Fatal(err)
				}
				def := TextIndexDefinition{Name: "content", Version: version, Fields: []TextIndexField{{Field: "content"}}, Analyzer: TextAnalyzerSimple, StorePositions: version == TextIndexVersionV2}
				meta, stats, err := c.CreateTextIndex(def)
				if err != nil {
					t.Fatalf("ordinary CreateTextIndex with seeded primary: %v", err)
				}
				if len(meta.TextIndexes) != 1 || stats.DocumentsScanned != 2 {
					t.Fatalf("backfill metadata=%+v stats=%+v", meta, stats)
				}
				requireNativeTextIDs(t, c, "alpha", "a", "b")
				if route == "native" {
					// Exercise the existing shared mutation owner: an unrelated text
					// family changes schema while the ordinary facade updates scalar state.
					done := make(chan error, 2)
					go func() {
						other := def
						other.Name = "secondary"
						for i := 0; i < 3; i++ {
							if _, _, e := c.CreateTextIndex(other); e != nil {
								done <- fmt.Errorf("concurrent text create round=%d: %w", i, e)
								return
							}
							if _, e := c.DropTextIndex(other.Name); e != nil {
								done <- fmt.Errorf("concurrent text drop round=%d: %w", i, e)
								return
							}
						}
						done <- nil
					}()
					go func() {
						for i := 0; i < 3; i++ {
							_, _, e := c.Update([]byte("a"), func([]byte) ([]byte, bool, error) {
								return []byte(`{"content":"alpha beta","tenant":"one","embedding":[1,0]}`), true, nil
							})
							if e != nil {
								done <- fmt.Errorf("concurrent document update round=%d: %w", i, e)
								return
							}
						}
						done <- nil
					}()
					var concurrentErr error
					for i := 0; i < 2; i++ {
						concurrentErr = errors.Join(concurrentErr, <-done)
					}
					if concurrentErr != nil {
						t.Fatal(concurrentErr)
					}
				}
				if rows, e := c.SearchVectorsExact([]float32{1, 0}, VectorSearchOptions{Field: "embedding", TopK: 2}); e != nil || len(rows) != 2 {
					t.Fatalf("explicit exact read after text create: rows=%d err=%v", len(rows), e)
				}
				view, err := c.OpenCollectionReadView()
				if err != nil {
					t.Fatal(err)
				}
				defer view.Close()
				if _, _, err = c.Update([]byte("a"), func([]byte) ([]byte, bool, error) {
					return []byte(`{"content":"delta beta","tenant":"one","embedding":[1,0]}`), true, nil
				}); err != nil {
					t.Fatal(err)
				}
				if err = c.Delete([]byte("b")); err != nil {
					t.Fatal(err)
				}
				requireNativeTextIDs(t, c, "delta", "a")
				requireNativeTextIDs(t, c, "alpha")
				if _, err = c.DropTextIndex("content"); err != nil {
					t.Fatal(err)
				}
				if _, err = c.SearchText(TextSearchOptions{IndexName: "content", Query: "alpha", TopK: 8}); !errors.Is(err, ErrIndexNotFound) {
					t.Fatalf("current dropped text query: %v", err)
				}
				held, err := c.searchTextAtReadView(TextSearchOptions{IndexName: "content", Query: "alpha", TopK: 8}, textSearchResultFull, view)
				if err != nil {
					t.Fatal(err)
				}
				var ids []string
				for _, row := range held.Results {
					ids = append(ids, string(row.DocumentID))
				}
				sort.Strings(ids)
				if !reflect.DeepEqual(ids, []string{"a", "b"}) {
					t.Fatalf("old text cut after mutation/drop: %v", ids)
				}
				if err = view.Close(); err != nil {
					t.Fatal(err)
				}
				if rows, e := c.SearchVectorsExact([]float32{1, 0}, VectorSearchOptions{Field: "embedding", TopK: 1}); e != nil || len(rows) != 1 || string(rows[0].DocumentID) != "a" {
					t.Fatalf("explicit exact read after text drop: rows=%v err=%v", rows, e)
				}
				if ids, e := c.FindByIndex("tenant", "one"); e != nil || len(ids) != 1 || string(ids[0]) != "a" {
					t.Fatalf("scalar index after text DDL: ids=%q err=%v", ids, e)
				}
				if err = checkpoint(); err != nil {
					t.Fatal(err)
				}
				close()
				open()
				c, err = manager.OpenCollection("docs")
				if err != nil {
					t.Fatal(err)
				}
				if len(c.Meta().TextIndexes) != 0 {
					t.Fatal("text drop did not survive reopen")
				}
				if _, stats, err = c.CreateTextIndex(def); err != nil || stats.DocumentsScanned != 1 {
					t.Fatalf("recreated backfill: %+v %v", stats, err)
				}
				requireNativeTextIDs(t, c, "delta", "a")
			})
		}
	}
}

// Pin each accepted setup cut, so unrelated prior-cut teardown cannot hide a
// refused operation's added receipts. Both create and drop refuse before any
// assignment; releasing only the blocker makes the identical operation succeed.
func TestNativeTextPublicDDLAdmissionCleanup(t *testing.T) {
	for _, version := range []TextIndexVersion{TextIndexVersionV2} {
		t.Run(string(version), func(t *testing.T) {
			opts := treedb.OptionsFor(treedb.ProfileNoWALFast, t.TempDir())
			opts.MemtableMode = "cow_btree"
			opts.BackgroundCheckpointInterval, opts.BackgroundCheckpointIdleDuration = -1, -1
			owner, err := treedb.Open(opts)
			if err != nil {
				t.Fatal(err)
			}
			backend, err := owner.NativeSemanticBackend()
			if err != nil {
				t.Fatal(err)
			}
			manager := NewCollectionManager(backend)
			var pins []backenddb.NativeSemanticCapture
			var budget nativeHNSWAdmissionBudget
			defer func() {
				for i := len(pins) - 1; i >= 0; i-- {
					if e := pins[i].Close(); e != nil {
						t.Error(e)
					}
				}
				if e := manager.Close(); e != nil {
					t.Error(e)
				}
				if e := owner.Close(); e != nil {
					t.Error(e)
				}
				if budget != nil {
					stats := budget.Stats()
					if stats.TotalBytes != 0 || stats.ExternalLeases != 0 {
						t.Errorf("full Close retained DDL receipts: %+v", stats)
					}
				}
			}()
			pin := func() {
				t.Helper()
				cut, e := backend.CaptureNativeSemanticState()
				if e != nil {
					t.Fatal(e)
				}
				pins = append(pins, cut)
			}
			pin()
			budget = pins[0].NativeAllocator().(nativeHNSWAdmissionBudget)
			if _, err = manager.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
				t.Fatal(err)
			}
			pin()
			c, err := manager.OpenCollection("docs")
			if err != nil {
				t.Fatal(err)
			}
			if _, err = c.Insert([]byte("a"), []byte(`{"content":"alpha beta"}`)); err != nil {
				t.Fatal(err)
			}
			pin()
			def := TextIndexDefinition{Name: "content", Version: version, Fields: []TextIndexField{{Field: "content"}}, Analyzer: TextAnalyzerSimple, StorePositions: version == TextIndexVersionV2}
			for _, drop := range []bool{false, true} {
				func() {
					read, e := c.nativeJSON.Capture(c.name)
					if e != nil {
						t.Fatal(e)
					}
					defer read.Close()
					beforeMeta := read.meta
					beforeSequence := read.capture.LogicalSequence()
					beforeLSN := backend.CommandWALNextLSN()
					captureBytes := nativeHNSWAdmissionCaptureBytes(t, c, budget)
					blocker, e := read.capture.NativeAllocator().AdmitNativeBytes(0)
					if e != nil {
						t.Fatal(e)
					}
					defer blocker.Close()
					available := budget.Limits().MaxInFlightBytes - budget.Stats().ReservedBytes
					leave := captureBytes + memtable.COWAllocationCharge(uint64(unsafe.Sizeof(memtable.COWExternalLease{})))
					if available < leave {
						t.Fatalf("insufficient setup budget %d < %d", available, leave)
					}
					if e = blocker.Resize(available - leave); e != nil {
						t.Fatal(e)
					}
					for attempt := 0; attempt < 3; attempt++ {
						before := budget.Stats()
						if drop {
							_, e = c.DropTextIndex(def.Name)
						} else {
							_, _, e = c.CreateTextIndex(def)
						}
						if !errors.Is(e, memtable.ErrCOWCapacity) || backenddb.CommitPublicationAccepted(e) {
							t.Fatalf("drop=%v attempt%d expected preassignment capacity refusal: %v", drop, attempt, e)
						}
						after := budget.Stats()
						// Producer preflight can retire checkpoint-owned receipts,
						// independently of pinned semantic cuts. Refusal must add
						// no retained private reservation or lease on any attempt.
						if after.ReservedBytes > before.ReservedBytes || after.ExternalLeases > before.ExternalLeases {
							t.Fatalf("refused DDL added receipts: before=%+v after=%+v", before, after)
						}
					}
					blocker.Close()
					current, e := c.nativeJSON.Capture(c.name)
					if e != nil {
						t.Fatal(e)
					}
					defer current.Close()
					if current.capture.LogicalSequence() != beforeSequence || backend.CommandWALNextLSN() != beforeLSN ||
						current.collection.incarnation != read.collection.incarnation ||
						current.collection.documentGeneration != read.collection.documentGeneration ||
						current.collection.schema != read.collection.schema || !sameCollectionMeta(current.meta, beforeMeta) {
						t.Fatal("refused DDL changed logical/schema/incarnation/document/command identity")
					}
					for _, captured := range []*NativeJSONRead{read, current} {
						if got, e := captured.Get([]byte("a")); e != nil || string(got) != `{"content":"alpha beta"}` {
							t.Fatalf("refused DDL changed held/current primary: %s %v", got, e)
						}
					}
				}()
				if drop {
					if _, err = c.DropTextIndex(def.Name); err != nil {
						t.Fatal(err)
					}
				} else {
					if _, _, err = c.CreateTextIndex(def); err != nil {
						t.Fatal(err)
					}
					requireNativeTextIDs(t, c, "alpha", "a")
				}
				pin()
			}
		})
	}
}

func TestNativeTextPublicDDLCommandWALGuard(t *testing.T) {
	// Native semantic backend now supports CREATE/DROP TEXT INDEX under command_wal_v2
	// with durable uncheckpointed replay across durable and relaxed profiles.
	for _, profile := range []treedb.Profile{treedb.ProfileCommandWALDurable, treedb.ProfileCommandWALRelaxed} {
		t.Run("native/"+string(profile), func(t *testing.T) {
			dir := t.TempDir()
			openNative := func(create bool) (*treedb.DB, *CollectionManager, *Collection) {
				t.Helper()
				opts := treedb.OptionsForSemantic(profile, dir)
				opts.BackgroundCheckpointInterval = -1
				opts.BackgroundCheckpointIdleDuration = -1
				owner, err := treedb.Open(opts)
				if err != nil {
					t.Fatal(err)
				}
				backend, err := owner.NativeSemanticBackend()
				if err != nil {
					_ = owner.Close()
					t.Fatal(err)
				}
				mgr := NewCollectionManager(backend)
				if create {
					if _, err := mgr.CreateCollection(nativeTextPublicMeta(TextIndexVersionV2)); err != nil {
						_ = mgr.Close()
						_ = owner.Close()
						t.Fatal(err)
					}
				}
				c, err := mgr.OpenCollection("docs")
				if err != nil {
					_ = mgr.Close()
					_ = owner.Close()
					t.Fatal(err)
				}
				return owner, mgr, c
			}
			owner, mgr, c := openNative(true)
			if _, err := c.Insert([]byte("a"), []byte(`{"content":"alpha beta","tenant":"one"}`)); err != nil {
				t.Fatal(err)
			}
			other := TextIndexDefinition{
				Name:           "other",
				Version:        TextIndexVersionV2,
				Fields:         []TextIndexField{{Field: "content"}},
				Analyzer:       TextAnalyzerSimple,
				StorePositions: true,
			}
			if _, _, err := c.CreateTextIndex(other); err != nil {
				t.Fatalf("native CreateTextIndex under %s: %v", profile, err)
			}
			if _, err := c.DropTextIndex("content"); err != nil {
				t.Fatalf("native DropTextIndex under %s: %v", profile, err)
			}
			crashDir := t.TempDir()
			copyDirTreeForCrashTest(t, dir, crashDir)
			if err := mgr.Close(); err != nil {
				t.Fatal(err)
			}
			if err := owner.Close(); err != nil {
				t.Fatal(err)
			}
			// Reopen the pre-close crash snapshot so command_wal_v2 replay actually runs.
			dir = crashDir
			owner, mgr, c = openNative(false)
			defer func() {
				if err := mgr.Close(); err != nil {
					t.Error(err)
				}
				if err := owner.Close(); err != nil {
					t.Error(err)
				}
			}()
			resp, err := c.SearchText(TextSearchOptions{IndexName: "other", Query: "alpha", TopK: 8})
			if err != nil || len(resp.Results) != 1 || string(resp.Results[0].DocumentID) != "a" {
				t.Fatalf("reopen SearchText(other) got=%+v err=%v", resp.Results, err)
			}
			if _, err := c.SearchText(TextSearchOptions{IndexName: "content", Query: "alpha", TopK: 8}); err == nil {
				t.Fatalf("expected dropped index 'content' to fail after reopen")
			}
		})
	}

	// Legacy non-native OpenBackend with CommandWAL enabled must continue failing closed.
	t.Run("legacy_command_wal_rejected", func(t *testing.T) {
		opts := treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, t.TempDir())
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		backend, closeBackend, err := treedb.OpenBackendWithCachedLeafLog(opts)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := closeBackend(); err != nil {
				t.Error(err)
			}
		}()
		mgr := NewCollectionManager(backend)
		defer func() {
			if err := mgr.Close(); err != nil {
				t.Error(err)
			}
		}()
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "legacy_docs"}); err != nil {
			t.Fatal(err)
		}
		c, err := mgr.OpenCollection("legacy_docs")
		if err != nil {
			t.Fatal(err)
		}
		def := TextIndexDefinition{
			Name:     "body_idx",
			Version:  TextIndexVersionV2,
			Fields:   []TextIndexField{{Field: "body"}},
			Analyzer: TextAnalyzerSimple,
		}
		if _, _, err := c.CreateTextIndex(def); !errors.Is(err, backenddb.ErrCommandWALRejected) {
			t.Fatalf("expected ErrCommandWALRejected on legacy command-wal backend, got %v", err)
		}
	})
}

func TestNativeTextIndexCommandWAL_DecodeRejectsInvalidPayload(t *testing.T) {
	baseJSON := CollectionMeta{
		Name: "docs",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
		},
	}
	validTextDef := TextIndexDefinition{
		Name:     "fts",
		Version:  TextIndexVersionV2,
		Fields:   []TextIndexField{{Field: "body"}},
		Analyzer: TextAnalyzerSimple,
	}

	encodeCase := func(t *testing.T, before, after CollectionMeta) []byte {
		t.Helper()
		bBytes, err := encodeNormalizedCollectionMeta(before)
		if err != nil {
			t.Fatalf("encode before: %v", err)
		}
		aBytes, err := encodeNormalizedCollectionMeta(after)
		if err != nil {
			t.Fatalf("encode after: %v", err)
		}
		payload, err := commitlog.EncodeCatalogIndexMutationPayload(commitlog.CatalogIndexMutationPayload{
			Collection:     before.Name,
			Incarnation:    1,
			BeforeMetadata: bBytes,
			Metadata:       aBytes,
		})
		if err != nil {
			t.Fatalf("encode payload: %v", err)
		}
		return payload
	}

	t.Run("column_store_rejected", func(t *testing.T) {
		before := baseJSON
		before.Options.ColumnStore = &ColumnStoreConfig{
			Enabled: true,
			Columns: []ColumnStoreColumn{{Name: "body", Path: "body", ValueType: ColumnStoreValueString}},
		}
		after := before
		after.TextIndexes = []TextIndexDefinition{validTextDef}
		payload := encodeCase(t, before, after)
		if _, _, _, err := decodeNativeIndexMutation(payload); !errors.Is(err, backenddb.ErrNativeSemanticUnsupported) {
			t.Fatalf("expected ErrNativeSemanticUnsupported for column store text index, got %v", err)
		}
	})

	t.Run("unrelated_option_change_rejected", func(t *testing.T) {
		before := baseJSON
		after := baseJSON
		after.Options.DocumentFormat = DocumentFormatTemplateV1
		after.TextIndexes = []TextIndexDefinition{validTextDef}
		payload := encodeCase(t, before, after)
		if _, _, _, err := decodeNativeIndexMutation(payload); !errors.Is(err, backenddb.ErrNativeSemanticUnsupported) {
			t.Fatalf("expected ErrNativeSemanticUnsupported for mutated document format, got %v", err)
		}
	})

	t.Run("v1_text_version_rejected", func(t *testing.T) {
		before := baseJSON
		after := baseJSON
		after.TextIndexes = []TextIndexDefinition{validTextDef}
		bBytes, err := encodeNormalizedCollectionMeta(before)
		if err != nil {
			t.Fatalf("encode before: %v", err)
		}
		validAfterBytes, err := encodeNormalizedCollectionMeta(after)
		if err != nil {
			t.Fatalf("encode valid after: %v", err)
		}
		// Control: valid v2 payload must decode cleanly.
		validPayload, err := commitlog.EncodeCatalogIndexMutationPayload(commitlog.CatalogIndexMutationPayload{
			Collection:     before.Name,
			Incarnation:    1,
			BeforeMetadata: bBytes,
			Metadata:       validAfterBytes,
		})
		if err != nil {
			t.Fatalf("encode valid payload: %v", err)
		}
		if _, _, _, err := decodeNativeIndexMutation(validPayload); err != nil {
			t.Fatalf("expected valid v2 text index WAL payload to decode, got %v", err)
		}
		// Mutate only the nested text index version from "v2" to retired "v1"
		// while preserving the valid top-level collectionMetaVersion envelope.
		tamperedAfter := bytes.Replace(validAfterBytes, []byte(`"version":"v2"`), []byte(`"version":"v1"`), 1)
		if bytes.Equal(tamperedAfter, validAfterBytes) {
			t.Fatalf("failed to replace nested text index version in %s", validAfterBytes)
		}
		payload, err := commitlog.EncodeCatalogIndexMutationPayload(commitlog.CatalogIndexMutationPayload{
			Collection:     before.Name,
			Incarnation:    1,
			BeforeMetadata: bBytes,
			Metadata:       tamperedAfter,
		})
		if err != nil {
			t.Fatalf("encode tampered payload: %v", err)
		}
		_, _, _, err = decodeNativeIndexMutation(payload)
		if err == nil {
			t.Fatalf("expected error for retired v1 text index version in WAL payload, got nil")
		}
		if !strings.Contains(strings.ToLower(err.Error()), "v1") {
			t.Fatalf("expected retired v1 text index version error, got %v", err)
		}
	})
}

func TestNativeTextIndexCommandWAL_AutocommitTxnAndCrashReplay(t *testing.T) {
	for _, profile := range []treedb.Profile{treedb.ProfileCommandWALDurable, treedb.ProfileCommandWALRelaxed} {
		for _, format := range []DocumentFormat{DocumentFormatJSON, DocumentFormatTemplateV1} {
			t.Run(string(profile)+"/"+string(format), func(t *testing.T) {
				dir := t.TempDir()
				openStore := func() (*treedb.DB, *CollectionManager) {
					t.Helper()
					opts := treedb.OptionsForSemantic(profile, dir)
					opts.BackgroundCheckpointInterval = -1
					opts.BackgroundCheckpointIdleDuration = -1
					owner, err := treedb.Open(opts)
					if err != nil {
						t.Fatalf("open %s: %v", profile, err)
					}
					backend, err := owner.NativeSemanticBackend()
					if err != nil {
						_ = owner.Close()
						t.Fatalf("native backend: %v", err)
					}
					return owner, NewCollectionManager(backend)
				}

				owner, manager := openStore()
				meta := &CollectionMeta{
					Name: "articles",
					Options: CollectionOptions{
						DocumentFormat: format,
					},
					Indexes: []IndexDefinition{{Name: "tenant", Field: "tenant", ValueType: IndexValueString}},
				}
				if _, err := manager.CreateCollection(meta); err != nil {
					t.Fatalf("CreateCollection: %v", err)
				}
				c, err := manager.OpenCollection("articles")
				if err != nil {
					t.Fatalf("OpenCollection: %v", err)
				}
				encodeDoc := func(raw string) []byte {
					t.Helper()
					data := []byte(raw)
					if format == DocumentFormatTemplateV1 {
						encoded, err := EncodeTemplateV1DocumentJSON(data)
						if err != nil {
							t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
						}
						return encoded
					}
					return data
				}
				if _, err := c.Insert([]byte("d1"), encodeDoc(`{"title":"alpha guide","body":"treedb storage engine","tenant":"t1"}`)); err != nil {
					t.Fatalf("Insert d1: %v", err)
				}
				if _, err := c.Insert([]byte("d2"), encodeDoc(`{"title":"beta notes","body":"alpha search ranking","tenant":"t2"}`)); err != nil {
					t.Fatalf("Insert d2: %v", err)
				}

				def1 := TextIndexDefinition{
					Name:           "fts_main",
					Version:        TextIndexVersionV2,
					Fields:         []TextIndexField{{Field: "title"}, {Field: "body"}},
					Analyzer:       TextAnalyzerSimple,
					StorePositions: true,
				}
				createdMeta, stats, err := c.CreateTextIndex(def1)
				if err != nil {
					t.Fatalf("CreateTextIndex fts_main: %v", err)
				}
				if len(createdMeta.TextIndexes) != 1 || stats.DocumentsScanned != 2 {
					t.Fatalf("unexpected create result: meta=%+v stats=%+v", createdMeta.TextIndexes, stats)
				}
				// Insert another document after creating the text index (without checkpointing).
				if _, err := c.Insert([]byte("d3"), encodeDoc(`{"title":"gamma","body":"alpha treedb","tenant":"t1"}`)); err != nil {
					t.Fatalf("Insert d3: %v", err)
				}
				// Create a second coexisting text index.
				def2 := TextIndexDefinition{
					Name:           "fts_title",
					Version:        TextIndexVersionV2,
					Fields:         []TextIndexField{{Field: "title"}},
					Analyzer:       TextAnalyzerSimple,
					StorePositions: false,
				}
				if _, _, err := c.CreateTextIndex(def2); err != nil {
					t.Fatalf("CreateTextIndex fts_title: %v", err)
				}
				// Drop the second index, keeping fts_main.
				if _, err := c.DropTextIndex("fts_title"); err != nil {
					t.Fatalf("DropTextIndex fts_title: %v", err)
				}

				// Snapshot the live uncheckpointed directory BEFORE owner.Close() (which
				// runs a shutdown checkpoint) so reopen genuinely replays command_wal_v2.
				crashDir := t.TempDir()
				copyDirTreeForCrashTest(t, dir, crashDir)
				if err := manager.Close(); err != nil {
					t.Fatalf("manager.Close: %v", err)
				}
				if err := owner.Close(); err != nil {
					t.Fatalf("owner.Close: %v", err)
				}

				// Reopen the crash snapshot and verify WAL replay restored fts_main, dropped fts_title, and preserved scalar index "tenant".
				dir = crashDir
				owner, manager = openStore()
				defer func() {
					if err := manager.Close(); err != nil {
						t.Errorf("reopen manager.Close: %v", err)
					}
					if err := owner.Close(); err != nil {
						t.Errorf("reopen owner.Close: %v", err)
					}
				}()
				c, err = manager.OpenCollection("articles")
				if err != nil {
					t.Fatalf("reopen OpenCollection: %v", err)
				}
				reopenedMeta := c.Meta()
				if len(reopenedMeta.TextIndexes) != 1 || reopenedMeta.TextIndexes[0].Name != "fts_main" {
					t.Fatalf("reopen TextIndexes mismatch: %+v", reopenedMeta.TextIndexes)
				}
				resp, err := c.SearchText(TextSearchOptions{IndexName: "fts_main", Query: "alpha", TopK: 10})
				if err != nil {
					t.Fatalf("reopen SearchText(alpha): %v", err)
				}
				gotIDs := make([]string, len(resp.Results))
				for i, r := range resp.Results {
					gotIDs[i] = string(r.DocumentID)
				}
				sort.Strings(gotIDs)
				if !reflect.DeepEqual(gotIDs, []string{"d1", "d2", "d3"}) {
					t.Fatalf("reopen SearchText(alpha) got=%v want=[d1 d2 d3]", gotIDs)
				}
				// Verify dropped index is rejected.
				if _, err := c.SearchText(TextSearchOptions{IndexName: "fts_title", Query: "alpha", TopK: 10}); err == nil {
					t.Fatalf("expected SearchText on dropped fts_title to fail")
				}
				// Verify scalar index "tenant" survived text index WAL replay intact.
				docs, err := c.FindByIndex("tenant", "t1")
				if err != nil {
					t.Fatalf("reopen FindByIndex(tenant=t1): %v", err)
				}
				if len(docs) != 2 {
					t.Fatalf("reopen FindByIndex(tenant=t1) got %d docs, want 2", len(docs))
				}
			})
		}
	}
}
