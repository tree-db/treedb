package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
)

func cbGetManyEncodeDoc(tb testing.TB, format DocumentFormat, jsonDoc string) []byte {
	tb.Helper()
	switch format {
	case DocumentFormatJSON, "":
		return []byte(jsonDoc)
	case DocumentFormatBSON:
		var doc bson.D
		if err := bson.UnmarshalExtJSON([]byte(jsonDoc), false, &doc); err != nil {
			tb.Fatalf("UnmarshalExtJSON(%s): %v", jsonDoc, err)
		}
		raw, err := bson.Marshal(doc)
		if err != nil {
			tb.Fatalf("bson.Marshal(%s): %v", jsonDoc, err)
		}
		return raw
	case DocumentFormatTemplateV1:
		raw, err := EncodeTemplateV1DocumentJSON([]byte(jsonDoc))
		if err != nil {
			tb.Fatalf("EncodeTemplateV1DocumentJSON(%s): %v", jsonDoc, err)
		}
		return raw
	default:
		tb.Fatalf("unsupported format %q", format)
		return nil
	}
}

func cbGetManyOpenLegacyManager(tb testing.TB) (*backenddb.DB, *CollectionManager, func()) {
	tb.Helper()
	db, err := backenddb.Open(backenddb.Options{Dir: tb.TempDir()})
	if err != nil {
		tb.Fatalf("backenddb.Open: %v", err)
	}
	mgr := NewCollectionManager(db)
	return db, mgr, func() {
		_ = mgr.Close()
		_ = db.Close()
	}
}

func cbGetManyOpenNativeManager(tb testing.TB) (*treedb.DB, *CollectionManager, func()) {
	tb.Helper()
	opts := treedb.OptionsFor(treedb.ProfileDurable, tb.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		tb.Fatalf("treedb.Open: %v", err)
	}
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		tb.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(backend)
	if mgr.nativeJSON == nil {
		_ = mgr.Close()
		_ = owner.Close()
		tb.Fatalf("expected nativeJSON manager to be active")
	}
	return owner, mgr, func() {
		_ = mgr.Close()
		_ = owner.Close()
	}
}

func cbGetManyAssertParity(t *testing.T, ctx context.Context, col *Collection, ids [][]byte, rlsCtx bool) {
	t.Helper()

	type expectedRow struct {
		doc    []byte
		format DocumentFormat
		found  bool
	}
	want := make([]expectedRow, len(ids))
	var wantCollectionFmt DocumentFormat
	for i, id := range ids {
		var (
			val   []byte
			fmtID DocumentFormat
			found bool
			err   error
		)
		if rlsCtx {
			val, fmtID, found, err = col.GetIntoWithFormatContext(ctx, id, nil)
		} else {
			val, fmtID, found, err = col.GetIntoWithFormat(id, nil)
		}
		if err != nil {
			t.Fatalf("reference GetIntoWithFormat(%q): %v", id, err)
		}
		if found {
			want[i] = expectedRow{
				doc:    append([]byte(nil), val...),
				format: fmtID,
				found:  true,
			}
			wantCollectionFmt = fmtID
		} else if fmtID != "" && wantCollectionFmt == "" {
			wantCollectionFmt = fmtID
		}
	}
	if wantCollectionFmt == "" {
		wantCollectionFmt = col.currentMeta().Options.DocumentFormat
	}

	// Verify GetManyView.
	seen := make([]int, len(ids))
	gotDocs := make([][]byte, len(ids))
	gotFound := make([]bool, len(ids))
	if err := col.GetManyView(ctx, ids, func(index int, id, doc []byte, found bool) error {
		if index < 0 || index >= len(ids) {
			t.Fatalf("GetManyView out-of-range index %d (len=%d)", index, len(ids))
		}
		if !bytes.Equal(id, ids[index]) {
			t.Fatalf("GetManyView index=%d id=%q want %q", index, id, ids[index])
		}
		seen[index]++
		gotFound[index] = found
		if found {
			if cap(doc) != len(doc) {
				t.Fatalf("GetManyView index=%d cap(doc)=%d != len(doc)=%d", index, cap(doc), len(doc))
			}
			gotDocs[index] = append([]byte(nil), doc...)
		} else if doc != nil {
			t.Fatalf("GetManyView index=%d found=false but doc=%x want nil", index, doc)
		}
		return nil
	}); err != nil {
		t.Fatalf("GetManyView: %v", err)
	}
	for i := range ids {
		if seen[i] != 1 {
			t.Fatalf("GetManyView index=%d (%q) visited %d times, want 1", i, ids[i], seen[i])
		}
		if gotFound[i] != want[i].found {
			t.Fatalf("GetManyView index=%d (%q) found=%v, want %v", i, ids[i], gotFound[i], want[i].found)
		}
		if want[i].found && !bytes.Equal(gotDocs[i], want[i].doc) {
			t.Fatalf("GetManyView index=%d (%q) doc mismatch:\n got=%x\nwant=%x", i, ids[i], gotDocs[i], want[i].doc)
		}
	}

	// Verify GetManyViewWithFormat.
	clear(seen)
	clear(gotDocs)
	clear(gotFound)
	gotFmts := make([]DocumentFormat, len(ids))
	retFmt, err := col.GetManyViewWithFormat(ctx, ids, func(index int, id, doc []byte, format DocumentFormat, found bool) error {
		if index < 0 || index >= len(ids) {
			t.Fatalf("GetManyViewWithFormat out-of-range index %d (len=%d)", index, len(ids))
		}
		if !bytes.Equal(id, ids[index]) {
			t.Fatalf("GetManyViewWithFormat index=%d id=%q want %q", index, id, ids[index])
		}
		seen[index]++
		gotFound[index] = found
		gotFmts[index] = format
		if found {
			if cap(doc) != len(doc) {
				t.Fatalf("GetManyViewWithFormat index=%d cap(doc)=%d != len(doc)=%d", index, cap(doc), len(doc))
			}
			gotDocs[index] = append([]byte(nil), doc...)
		} else if doc != nil {
			t.Fatalf("GetManyViewWithFormat index=%d found=false but doc=%x want nil", index, doc)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("GetManyViewWithFormat: %v", err)
	}
	if retFmt != wantCollectionFmt {
		t.Fatalf("GetManyViewWithFormat returned format=%q, want %q", retFmt, wantCollectionFmt)
	}
	for i := range ids {
		if seen[i] != 1 {
			t.Fatalf("GetManyViewWithFormat index=%d (%q) visited %d times, want 1", i, ids[i], seen[i])
		}
		if gotFound[i] != want[i].found {
			t.Fatalf("GetManyViewWithFormat index=%d (%q) found=%v, want %v", i, ids[i], gotFound[i], want[i].found)
		}
		if gotFmts[i] != wantCollectionFmt {
			t.Fatalf("GetManyViewWithFormat index=%d (%q) callback format=%q, want %q", i, ids[i], gotFmts[i], wantCollectionFmt)
		}
		if want[i].found && !bytes.Equal(gotDocs[i], want[i].doc) {
			t.Fatalf("GetManyViewWithFormat index=%d (%q) doc mismatch:\n got=%x\nwant=%x", i, ids[i], gotDocs[i], want[i].doc)
		}
	}
}

func TestCollectionGetManyViewParity(t *testing.T) {
	formats := []DocumentFormat{
		DocumentFormatJSON,
		DocumentFormatBSON,
		DocumentFormatTemplateV1,
	}

	t.Run("LegacyFormatsAndEdgeCases", func(t *testing.T) {
		for _, format := range formats {
			t.Run(string(format), func(t *testing.T) {
				_, mgr, cleanup := cbGetManyOpenLegacyManager(t)
				defer cleanup()

				colName := "parity_" + string(format)
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name:    colName,
					Options: CollectionOptions{DocumentFormat: format},
				}); err != nil {
					t.Fatalf("CreateCollection: %v", err)
				}
				col, err := mgr.OpenCollection(colName)
				if err != nil {
					t.Fatalf("OpenCollection: %v", err)
				}

				const total = 48
				ids := make([][]byte, total)
				docs := make([][]byte, total)
				for i := 0; i < total; i++ {
					id := fmt.Sprintf("doc-%03d", i)
					ids[i] = []byte(id)
					docs[i] = cbGetManyEncodeDoc(t, format, fmt.Sprintf(`{"_id":%q,"n":%d,"tag":"v1"}`, id, i))
				}
				if _, err := col.InsertBatch(ids, docs); err != nil {
					t.Fatalf("InsertBatch: %v", err)
				}
				// Delete a few keys to exercise tombstones, update a few to exercise overwrites.
				for _, delID := range []string{"doc-003", "doc-017", "doc-040"} {
					if _, err := col.DeleteDocument([]byte(delID)); err != nil {
						t.Fatalf("DeleteDocument(%s): %v", delID, err)
					}
				}
				if _, _, err := col.Update([]byte("doc-010"), func([]byte) ([]byte, bool, error) {
					return cbGetManyEncodeDoc(t, format, `{"_id":"doc-010","n":1010,"tag":"v2"}`), true, nil
				}); err != nil {
					t.Fatalf("Update(doc-010): %v", err)
				}

				queryIDs := [][]byte{
					[]byte("doc-000"),
					[]byte("missing-a"),
					[]byte("doc-003"),   // deleted
					[]byte("doc-010"),   // updated
					[]byte("doc-000"),   // duplicate existing
					[]byte("missing-a"), // duplicate missing
					[]byte("doc-017"),   // deleted
					[]byte("doc-047"),
					[]byte("doc-010"), // duplicate updated
					[]byte("doc-025"),
				}
				ctx := context.Background()
				cbGetManyAssertParity(t, ctx, col, queryIDs, false)

				// TemplateV1 decoded JSON check.
				if format == DocumentFormatTemplateV1 {
					if _, err := col.GetManyViewWithFormat(ctx, [][]byte{[]byte("doc-010")}, func(_ int, _, doc []byte, gotFmt DocumentFormat, found bool) error {
						if !found || gotFmt != DocumentFormatTemplateV1 {
							t.Fatalf("template lookup found=%v fmt=%q", found, gotFmt)
						}
						js, err := col.StoredDocumentJSON(doc)
						if err != nil {
							return err
						}
						if !bytes.Contains(js, []byte(`"v2"`)) || !bytes.Contains(js, []byte(`1010`)) {
							t.Fatalf("decoded template JSON=%s, want updated v2/1010", string(js))
						}
						return nil
					}); err != nil {
						t.Fatalf("template decode check: %v", err)
					}
				}

				// Empty ids slice returns collection format and invokes callback 0 times.
				wantEmptyFmt := col.currentMeta().Options.DocumentFormat
				calls := 0
				gotFmt, err := col.GetManyViewWithFormat(ctx, nil, func(int, []byte, []byte, DocumentFormat, bool) error {
					calls++
					return nil
				})
				if err != nil || gotFmt != wantEmptyFmt || calls != 0 {
					t.Fatalf("empty ids: fmt=%q err=%v calls=%d, want %q/nil/0", gotFmt, err, calls, wantEmptyFmt)
				}
				if err := col.GetManyView(ctx, [][]byte{}, func(int, []byte, []byte, bool) error {
					calls++
					return nil
				}); err != nil || calls != 0 {
					t.Fatalf("empty ids GetManyView: err=%v calls=%d, want nil/0", err, calls)
				}

				// Cancelled context fails before executing callbacks.
				cancelCtx, cancel := context.WithCancel(ctx)
				cancel()
				if err := col.GetManyView(cancelCtx, queryIDs, func(int, []byte, []byte, bool) error {
					t.Fatal("callback invoked on cancelled ctx")
					return nil
				}); !errors.Is(err, context.Canceled) {
					t.Fatalf("cancelled ctx GetManyView err=%v want context.Canceled", err)
				}
				if _, err := col.GetManyViewWithFormat(cancelCtx, queryIDs, func(int, []byte, []byte, DocumentFormat, bool) error {
					t.Fatal("callback invoked on cancelled ctx")
					return nil
				}); !errors.Is(err, context.Canceled) {
					t.Fatalf("cancelled ctx GetManyViewWithFormat err=%v want context.Canceled", err)
				}

				// Empty ID fails with error and 0 callbacks.
				if err := col.GetManyView(ctx, [][]byte{[]byte("doc-000"), {}}, func(int, []byte, []byte, bool) error {
					t.Fatal("callback invoked on empty ID")
					return nil
				}); err == nil {
					t.Fatal("expected error for empty ID in GetManyView")
				}
				if _, err := col.GetManyViewWithFormat(ctx, [][]byte{nil}, func(int, []byte, []byte, DocumentFormat, bool) error {
					t.Fatal("callback invoked on nil ID")
					return nil
				}); err == nil {
					t.Fatal("expected error for nil ID in GetManyViewWithFormat")
				}

				// Nil callback fails cleanly.
				if err := col.GetManyView(ctx, queryIDs, nil); err == nil {
					t.Fatal("expected error for nil GetManyView callback")
				}
				if _, err := col.GetManyViewWithFormat(ctx, queryIDs, nil); err == nil {
					t.Fatal("expected error for nil GetManyViewWithFormat callback")
				}

				// Nil collection fails cleanly.
				var nilCol *Collection
				if err := nilCol.GetManyView(ctx, queryIDs, func(int, []byte, []byte, bool) error { return nil }); err == nil {
					t.Fatal("expected error for nil collection in GetManyView")
				}
				if _, err := nilCol.GetManyViewWithFormat(ctx, queryIDs, func(int, []byte, []byte, DocumentFormat, bool) error { return nil }); err == nil {
					t.Fatal("expected error for nil collection in GetManyViewWithFormat")
				}

				// Early callback error abort stops immediately and releases snapshot cleanly.
				errStop := errors.New("cb-getmany-stop")
				seenBeforeStop := 0
				err = col.GetManyView(ctx, queryIDs, func(int, []byte, []byte, bool) error {
					seenBeforeStop++
					if seenBeforeStop == 3 {
						return errStop
					}
					return nil
				})
				if !errors.Is(err, errStop) || seenBeforeStop != 3 {
					t.Fatalf("early abort GetManyView: err=%v seen=%d, want errStop/3", err, seenBeforeStop)
				}
				seenBeforeStop = 0
				_, err = col.GetManyViewWithFormat(ctx, queryIDs, func(int, []byte, []byte, DocumentFormat, bool) error {
					seenBeforeStop++
					if seenBeforeStop == 2 {
						return errStop
					}
					return nil
				})
				if !errors.Is(err, errStop) || seenBeforeStop != 2 {
					t.Fatalf("early abort GetManyViewWithFormat: err=%v seen=%d, want errStop/2", err, seenBeforeStop)
				}
				// Subsequent call still succeeds after early abort.
				cbGetManyAssertParity(t, ctx, col, queryIDs[:4], false)

				// Callback returning tree/treedb.ErrKeyNotFound (direct or wrapped) must abort
				// immediately on item 1 without replaying missing callbacks.
				for _, cbErr := range []error{
					treedb.ErrKeyNotFound,
					fmt.Errorf("wrap: %w", treedb.ErrKeyNotFound),
				} {
					cbCalls := 0
					gotErr := col.GetManyView(ctx, queryIDs[:4], func(int, []byte, []byte, bool) error {
						cbCalls++
						return cbErr
					})
					if !errors.Is(gotErr, cbErr) || cbCalls != 1 {
						t.Fatalf("GetManyView callback ErrKeyNotFound: err=%v calls=%d, want %v/1", gotErr, cbCalls, cbErr)
					}
					cbCalls = 0
					_, gotErr = col.GetManyViewWithFormat(ctx, queryIDs[:4], func(int, []byte, []byte, DocumentFormat, bool) error {
						cbCalls++
						return cbErr
					})
					if !errors.Is(gotErr, cbErr) || cbCalls != 1 {
						t.Fatalf("GetManyViewWithFormat callback ErrKeyNotFound: err=%v calls=%d, want %v/1", gotErr, cbCalls, cbErr)
					}
				}
			})
		}
	})

	t.Run("BufferedWritesZeroFlush", func(t *testing.T) {
		for _, format := range formats {
			t.Run(string(format), func(t *testing.T) {
				_, mgr, cleanup := cbGetManyOpenLegacyManager(t)
				defer cleanup()

				colName := "buf_zero_flush_" + string(format)
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name: colName,
					Options: CollectionOptions{
						DocumentFormat:                   format,
						BufferedIndexedWrites:            true,
						BufferedIndexedWriteMaxDocuments: 10000,
						BufferedIndexedWriteMaxRootRuns:  10000,
						DisableBufferedIndexedAsyncFlush: true,
					},
					Indexes: []IndexDefinition{
						{Name: "email_idx", Field: "email", ValueType: IndexValueString},
					},
				}); err != nil {
					t.Fatalf("CreateCollection: %v", err)
				}
				col, err := mgr.OpenCollection(colName)
				if err != nil {
					t.Fatalf("OpenCollection: %v", err)
				}

				// Seed committed baseline and flush it once explicitly.
				baseIDs := make([][]byte, 24)
				baseDocs := make([][]byte, 24)
				for i := range baseIDs {
					id := fmt.Sprintf("base-%03d", i)
					baseIDs[i] = []byte(id)
					baseDocs[i] = cbGetManyEncodeDoc(t, format, fmt.Sprintf(`{"_id":%q,"email":"%s@example.com","gen":1}`, id, id))
				}
				if _, err := col.InsertBatch(baseIDs, baseDocs); err != nil {
					t.Fatalf("InsertBatch baseline: %v", err)
				}
				if err := col.flushBufferedWrites(); err != nil {
					t.Fatalf("initial flushBufferedWrites: %v", err)
				}

				// Sub-case A: live buffered inserts and overwrites (verified live in buffer before batch read).
				bufIDs := make([][]byte, 12)
				bufDocs := make([][]byte, 12)
				for i := range bufIDs {
					id := fmt.Sprintf("buf-%03d", i)
					bufIDs[i] = []byte(id)
					bufDocs[i] = cbGetManyEncodeDoc(t, format, fmt.Sprintf(`{"_id":%q,"email":"%s@example.com","gen":2}`, id, id))
				}
				if _, err := col.InsertBatch(bufIDs, bufDocs); err != nil {
					t.Fatalf("InsertBatch buffered: %v", err)
				}
				if _, _, err := col.Update([]byte("base-005"), func([]byte) ([]byte, bool, error) {
					return cbGetManyEncodeDoc(t, format, `{"_id":"base-005","email":"base-005-v2@example.com","gen":2}`), true, nil
				}); err != nil {
					t.Fatalf("buffered Update(base-005): %v", err)
				}

				if col.writeDomain == nil || col.writeDomain.bufferedEmpty.Load() {
					t.Fatalf("expected active unflushed buffered writes in writeDomain")
				}
				for _, liveID := range [][]byte{[]byte("buf-000"), []byte("buf-011"), []byte("base-005")} {
					if _, buffered, found, bErr := col.getBufferedDocumentInto(liveID, nil); bErr != nil || !buffered || !found {
						t.Fatalf("expected %q to be live in buffer before read: buffered=%v found=%v err=%v", liveID, buffered, found, bErr)
					}
				}
				if _, buffered, _, bErr := col.getBufferedDocumentInto([]byte("base-000"), nil); bErr != nil || buffered {
					t.Fatalf("expected base-000 to be committed/unbuffered: buffered=%v err=%v", buffered, bErr)
				}
				beforeStats := mgr.StatsSnapshot()
				col.writeDomain.mu.RLock()
				beforeCount := col.writeDomain.count
				col.writeDomain.mu.RUnlock()
				if beforeCount == 0 {
					t.Fatalf("expected non-zero buffered write count")
				}

				ctx := context.Background()
				// 1. Mixed buffered + committed + overwrite + missing + duplicates.
				mixedIDs := [][]byte{
					[]byte("base-000"), // committed
					[]byte("buf-000"),  // buffered new
					[]byte("base-005"), // buffered overwrite of committed
					[]byte("missing-1"),
					[]byte("buf-000"),  // duplicate buffered (dedup copy path)
					[]byte("base-000"), // duplicate committed
					[]byte("base-005"), // duplicate buffered overwrite
					[]byte("buf-011"),  // buffered new
					[]byte("base-023"), // committed
				}
				cbGetManyAssertParity(t, ctx, col, mixedIDs, false)

				// 2. All-buffered batch (including duplicates).
				cbGetManyAssertParity(t, ctx, col, [][]byte{
					[]byte("buf-001"),
					[]byte("buf-002"),
					[]byte("base-005"),
					[]byte("buf-001"),
				}, false)

				// 3. All-unbuffered batch while buffer is non-empty.
				cbGetManyAssertParity(t, ctx, col, [][]byte{
					[]byte("base-001"),
					[]byte("base-002"),
					[]byte("missing-2"),
				}, false)

				// 4. Early abort during buffered delivery AND during unbuffered snapshot delivery.
				errStop := errors.New("cb-buf-stop")
				n := 0
				err = col.GetManyView(ctx, mixedIDs, func(int, []byte, []byte, bool) error {
					n++
					if n == 1 {
						return errStop
					}
					return nil
				})
				if !errors.Is(err, errStop) || n != 1 {
					t.Fatalf("buffered early abort err=%v n=%d want errStop/1", err, n)
				}
				n = 0
				err = col.GetManyView(ctx, [][]byte{[]byte("buf-000"), []byte("base-001"), []byte("base-002")}, func(int, []byte, []byte, bool) error {
					n++
					if n == 2 {
						return errStop
					}
					return nil
				})
				if !errors.Is(err, errStop) || n != 2 {
					t.Fatalf("unbuffered-after-buffered early abort err=%v n=%d want errStop/2", err, n)
				}

				// CRITICAL INVARIANT: 0 forced flushes and buffer remains intact.
				afterStats := mgr.StatsSnapshot()
				if got := afterStats.IndexedFlushForcedDrains - beforeStats.IndexedFlushForcedDrains; got != 0 {
					t.Fatalf("IndexedFlushForcedDrains delta=%d, want 0", got)
				}
				if got := afterStats.IndexedFlushCalls - beforeStats.IndexedFlushCalls; got != 0 {
					t.Fatalf("IndexedFlushCalls delta=%d, want 0", got)
				}
				if col.writeDomain.bufferedEmpty.Load() {
					t.Fatalf("writeDomain unexpectedly became empty (forced flush occurred)")
				}
				col.writeDomain.mu.RLock()
				afterCount := col.writeDomain.count
				col.writeDomain.mu.RUnlock()
				if afterCount != beforeCount {
					t.Fatalf("writeDomain buffered count changed %d -> %d, want unchanged", beforeCount, afterCount)
				}

				// Sub-case B: live buffered tombstone (DeleteDocument flushes prior non-delete writes first,
				// so stage the tombstone separately and verify it is live in the buffer before reading).
				if _, err := col.DeleteDocument([]byte("base-010")); err != nil {
					t.Fatalf("buffered DeleteDocument(base-010): %v", err)
				}
				if _, buffered, found, bErr := col.getBufferedDocumentInto([]byte("base-010"), nil); bErr != nil || !buffered || found {
					t.Fatalf("expected base-010 to be live buffered tombstone: buffered=%v found=%v err=%v", buffered, found, bErr)
				}
				if _, buffered, _, bErr := col.getBufferedDocumentInto([]byte("base-000"), nil); bErr != nil || buffered {
					t.Fatalf("expected base-000 to be committed/unbuffered before tombstone read: buffered=%v err=%v", buffered, bErr)
				}
				beforeTombStats := mgr.StatsSnapshot()
				col.writeDomain.mu.RLock()
				beforeTombCount := col.writeDomain.count
				col.writeDomain.mu.RUnlock()
				cbGetManyAssertParity(t, ctx, col, [][]byte{
					[]byte("base-000"),
					[]byte("base-010"), // live buffered tombstone
					[]byte("base-010"), // duplicate live buffered tombstone
					[]byte("missing-tomb"),
				}, false)
				afterTombStats := mgr.StatsSnapshot()
				if got := afterTombStats.IndexedFlushForcedDrains - beforeTombStats.IndexedFlushForcedDrains; got != 0 {
					t.Fatalf("tombstone IndexedFlushForcedDrains delta=%d, want 0", got)
				}
				if got := afterTombStats.IndexedFlushCalls - beforeTombStats.IndexedFlushCalls; got != 0 {
					t.Fatalf("tombstone IndexedFlushCalls delta=%d, want 0", got)
				}
				col.writeDomain.mu.RLock()
				afterTombCount := col.writeDomain.count
				col.writeDomain.mu.RUnlock()
				if afterTombCount != beforeTombCount {
					t.Fatalf("tombstone buffered count changed %d -> %d, want unchanged", beforeTombCount, afterTombCount)
				}
			})
		}
	})

	t.Run("PinnedCutAcrossBufferedCallbackMutationAndFlush", func(t *testing.T) {
		_, mgr, cleanup := cbGetManyOpenLegacyManager(t)
		defer cleanup()

		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name: "pinned_cut",
			Options: CollectionOptions{
				DocumentFormat:                   DocumentFormatJSON,
				BufferedIndexedWrites:            true,
				BufferedIndexedWriteMaxDocuments: 10000,
				BufferedIndexedWriteMaxRootRuns:  10000,
				DisableBufferedIndexedAsyncFlush: true,
			},
			Indexes: []IndexDefinition{
				{Name: "email_idx", Field: "email", ValueType: IndexValueString},
			},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("pinned_cut")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}

		// Commit initial v1 state for both k1 and k2.
		if _, err := col.InsertBatch(
			[][]byte{[]byte("k1"), []byte("k2")},
			[][]byte{
				[]byte(`{"_id":"k1","email":"k1@v1","ver":1}`),
				[]byte(`{"_id":"k2","email":"k2@v1","ver":1}`),
			},
		); err != nil {
			t.Fatalf("InsertBatch v1: %v", err)
		}
		if err := col.flushBufferedWrites(); err != nil {
			t.Fatalf("flushBufferedWrites v1: %v", err)
		}

		// Stage buffered v2 update for k1 only; k2 remains committed at v1.
		if _, _, err := col.Update([]byte("k1"), func([]byte) ([]byte, bool, error) {
			return []byte(`{"_id":"k1","email":"k1@v2","ver":2}`), true, nil
		}); err != nil {
			t.Fatalf("Update k1->v2: %v", err)
		}

		ctx := context.Background()
		got := make(map[string]string, 2)
		mutatedInCallback := false
		if err := col.GetManyView(ctx, [][]byte{[]byte("k1"), []byte("k2")}, func(_ int, id, doc []byte, found bool) error {
			if !found {
				t.Fatalf("expected %q to be found", id)
			}
			got[string(id)] = string(doc)
			if string(id) == "k1" && !mutatedInCallback {
				mutatedInCallback = true
				// Mutate both k1 and k2 to v3 and flush while GetManyView is in-flight!
				// Because the base snapshot was pinned together with the buffered overlay,
				// k2 in this batch MUST still observe v1, never v3.
				if _, _, uErr := col.Update([]byte("k1"), func([]byte) ([]byte, bool, error) {
					return []byte(`{"_id":"k1","email":"k1@v3","ver":3}`), true, nil
				}); uErr != nil {
					return uErr
				}
				if _, _, uErr := col.Update([]byte("k2"), func([]byte) ([]byte, bool, error) {
					return []byte(`{"_id":"k2","email":"k2@v3","ver":3}`), true, nil
				}); uErr != nil {
					return uErr
				}
				if fErr := col.flushBufferedWrites(); fErr != nil {
					return fErr
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("GetManyView pinned cut: %v", err)
		}
		if !mutatedInCallback {
			t.Fatal("expected buffered callback for k1 to run")
		}
		if got["k1"] != `{"_id":"k1","email":"k1@v2","ver":2}` {
			t.Fatalf("k1=%s, want v2", got["k1"])
		}
		if got["k2"] != `{"_id":"k2","email":"k2@v1","ver":1}` {
			t.Fatalf("k2=%s, want v1 (mixed-cut read observed newer flushed v3!)", got["k2"])
		}

		// Repeat for GetManyViewWithFormat: stage k1->v4 in buffer, mutate+flush k2->v5 inside k1 callback.
		if _, _, err := col.Update([]byte("k1"), func([]byte) ([]byte, bool, error) {
			return []byte(`{"_id":"k1","email":"k1@v4","ver":4}`), true, nil
		}); err != nil {
			t.Fatalf("Update k1->v4: %v", err)
		}
		clear(got)
		mutatedInCallback = false
		if _, err := col.GetManyViewWithFormat(ctx, [][]byte{[]byte("k1"), []byte("k2")}, func(_ int, id, doc []byte, _ DocumentFormat, found bool) error {
			if !found {
				t.Fatalf("expected %q to be found", id)
			}
			got[string(id)] = string(doc)
			if string(id) == "k1" && !mutatedInCallback {
				mutatedInCallback = true
				if _, _, uErr := col.Update([]byte("k2"), func([]byte) ([]byte, bool, error) {
					return []byte(`{"_id":"k2","email":"k2@v5","ver":5}`), true, nil
				}); uErr != nil {
					return uErr
				}
				if fErr := col.flushBufferedWrites(); fErr != nil {
					return fErr
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("GetManyViewWithFormat pinned cut: %v", err)
		}
		if got["k1"] != `{"_id":"k1","email":"k1@v4","ver":4}` {
			t.Fatalf("GetManyViewWithFormat k1=%s, want v4", got["k1"])
		}
		if got["k2"] != `{"_id":"k2","email":"k2@v3","ver":3}` {
			t.Fatalf("GetManyViewWithFormat k2=%s, want v3 (mixed-cut read observed newer flushed v5!)", got["k2"])
		}

		// Early abort during buffered callback when base snapshot is already pinned releases snapshot cleanly.
		if _, _, err := col.Update([]byte("k1"), func([]byte) ([]byte, bool, error) {
			return []byte(`{"_id":"k1","email":"k1@v6","ver":6}`), true, nil
		}); err != nil {
			t.Fatalf("Update k1->v6: %v", err)
		}
		errAbort := errors.New("cb-pinned-abort")
		if err := col.GetManyView(ctx, [][]byte{[]byte("k1"), []byte("k2")}, func(_ int, id, _ []byte, _ bool) error {
			if string(id) == "k1" {
				return errAbort
			}
			t.Fatal("should not visit k2 after early abort in buffered callback")
			return nil
		}); !errors.Is(err, errAbort) {
			t.Fatalf("early abort err=%v want errAbort", err)
		}
	})

	t.Run("MidBatchCancellationAndRLSPredicateIsolation", func(t *testing.T) {
		// 1. Mid-batch ctx cancellation stops remaining callbacks on legacy and nativeJSON.
		for _, native := range []bool{false, true} {
			name := "legacy"
			if native {
				name = "native_json"
			}
			t.Run("mid_cancel/"+name, func(t *testing.T) {
				var (
					mgr     *CollectionManager
					cleanup func()
				)
				if native {
					_, mgr, cleanup = cbGetManyOpenNativeManager(t)
				} else {
					_, mgr, cleanup = cbGetManyOpenLegacyManager(t)
				}
				defer cleanup()
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name:    "mid_cancel",
					Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
				}); err != nil {
					t.Fatalf("CreateCollection: %v", err)
				}
				col, err := mgr.OpenCollection("mid_cancel")
				if err != nil {
					t.Fatalf("OpenCollection: %v", err)
				}
				ids := [][]byte{[]byte("c0"), []byte("c1"), []byte("c2"), []byte("c3")}
				docs := [][]byte{
					[]byte(`{"n":0}`),
					[]byte(`{"n":1}`),
					[]byte(`{"n":2}`),
					[]byte(`{"n":3}`),
				}
				if _, err := col.InsertBatch(ids, docs); err != nil {
					t.Fatalf("InsertBatch: %v", err)
				}
				cancelCtx, cancel := context.WithCancel(context.Background())
				defer cancel()
				calls := 0
				err = col.GetManyView(cancelCtx, ids, func(_ int, _, _ []byte, _ bool) error {
					calls++
					cancel()
					return nil
				})
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("mid-batch cancel err=%v want context.Canceled", err)
				}
				if calls != 1 {
					t.Fatalf("mid-batch cancel invoked callback %d times, want 1", calls)
				}
			})
		}

		// 2. Mutating RLS ReadPredicate must not corrupt stored native pending generation bytes.
		_, mgr, cleanup := cbGetManyOpenNativeManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    "rls_mutating_pred",
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("rls_mutating_pred")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		origDoc := `{"tenant_id":"tenant-a","secret":"intact"}`
		if _, err := col.InsertBatch([][]byte{[]byte("p1")}, [][]byte{[]byte(origDoc)}); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		col.SetRLSPolicy(RLSPolicy{
			Enabled:     true,
			TenantField: "tenant_id",
			ReadPredicate: func(_ context.Context, _ Principal, doc []byte) (bool, error) {
				// Deliberately overwrite bytes inside ReadPredicate to test isolation.
				for i := range doc {
					doc[i] = 'X'
				}
				return true, nil
			},
		})
		ctxA := WithPrincipal(context.Background(), Principal{TenantID: "tenant-a"})
		var gotFirst string
		if err := col.GetManyView(ctxA, [][]byte{[]byte("p1")}, func(_ int, _, doc []byte, found bool) error {
			if !found {
				t.Fatal("expected p1 found")
			}
			gotFirst = string(doc)
			return nil
		}); err != nil {
			t.Fatalf("GetManyView with mutating ReadPredicate: %v", err)
		}
		if gotFirst != origDoc {
			t.Fatalf("doc returned after mutating ReadPredicate=%q, want %q", gotFirst, origDoc)
		}
		// Re-read with bypass to prove stored pending bytes were never mutated.
		ctxBypass := WithPrincipal(context.Background(), Principal{AllowBypass: true})
		gotStored, _, found, err := col.GetIntoWithFormatContext(ctxBypass, []byte("p1"), nil)
		if err != nil || !found || string(gotStored) != origDoc {
			t.Fatalf("stored pending doc corrupted=%q found=%v err=%v, want %q", string(gotStored), found, err, origDoc)
		}
	})

	t.Run("NativeJSONFormats", func(t *testing.T) {
		for _, format := range formats {
			t.Run(string(format), func(t *testing.T) {
				owner, mgr, cleanup := cbGetManyOpenNativeManager(t)
				defer cleanup()

				colName := "native_parity_" + string(format)
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name:    colName,
					Options: CollectionOptions{DocumentFormat: format},
				}); err != nil {
					t.Fatalf("CreateCollection: %v", err)
				}
				col, err := mgr.OpenCollection(colName)
				if err != nil {
					t.Fatalf("OpenCollection: %v", err)
				}

				// Insert committed baseline + checkpoint.
				baseIDs := make([][]byte, 24)
				baseDocs := make([][]byte, 24)
				for i := range baseIDs {
					id := fmt.Sprintf("ndoc-%03d", i)
					baseIDs[i] = []byte(id)
					baseDocs[i] = cbGetManyEncodeDoc(t, format, fmt.Sprintf(`{"_id":%q,"n":%d,"phase":"ckpt"}`, id, i))
				}
				if _, err := col.InsertBatch(baseIDs, baseDocs); err != nil {
					t.Fatalf("InsertBatch base: %v", err)
				}
				if err := owner.Checkpoint(); err != nil {
					t.Fatalf("Checkpoint: %v", err)
				}

				// Add uncheckpointed pending writes, overwrite, and delete.
				pendIDs := [][]byte{[]byte("npend-000"), []byte("npend-001")}
				pendDocs := [][]byte{
					cbGetManyEncodeDoc(t, format, `{"_id":"npend-000","n":100,"phase":"pend"}`),
					cbGetManyEncodeDoc(t, format, `{"_id":"npend-001","n":101,"phase":"pend"}`),
				}
				if _, err := col.InsertBatch(pendIDs, pendDocs); err != nil {
					t.Fatalf("InsertBatch pending: %v", err)
				}
				if _, _, err := col.Update([]byte("ndoc-004"), func([]byte) ([]byte, bool, error) {
					return cbGetManyEncodeDoc(t, format, `{"_id":"ndoc-004","n":404,"phase":"updated"}`), true, nil
				}); err != nil {
					t.Fatalf("Update(ndoc-004): %v", err)
				}
				if _, err := col.DeleteDocument([]byte("ndoc-008")); err != nil {
					t.Fatalf("DeleteDocument(ndoc-008): %v", err)
				}

				queryIDs := [][]byte{
					[]byte("ndoc-000"),
					[]byte("npend-000"),
					[]byte("ndoc-004"), // updated in pending
					[]byte("ndoc-008"), // deleted in pending
					[]byte("nmissing"),
					[]byte("ndoc-000"),  // duplicate checkpointed
					[]byte("npend-000"), // duplicate pending
					[]byte("ndoc-023"),
				}
				ctx := context.Background()
				cbGetManyAssertParity(t, ctx, col, queryIDs, false)

				// Early abort on nativeJSON path releases borrowed cut cleanly.
				errStop := errors.New("cb-native-stop")
				calls := 0
				if err := col.GetManyView(ctx, queryIDs, func(int, []byte, []byte, bool) error {
					calls++
					if calls == 3 {
						return errStop
					}
					return nil
				}); !errors.Is(err, errStop) || calls != 3 {
					t.Fatalf("native early abort err=%v calls=%d want errStop/3", err, calls)
				}
				// Verify checkpointed-only path (d.pending == nil).
				if err := owner.Checkpoint(); err != nil {
					t.Fatalf("Checkpoint 2: %v", err)
				}
				cbGetManyAssertParity(t, ctx, col, queryIDs, false)
			})
		}
	})

	t.Run("RLS", func(t *testing.T) {
		runRLS := func(t *testing.T, name string, openMgr func(testing.TB) (*CollectionManager, func()), format DocumentFormat, buffered bool) {
			t.Run(name+"/"+string(format), func(t *testing.T) {
				mgr, cleanup := openMgr(t)
				defer cleanup()

				opts := CollectionOptions{DocumentFormat: format}
				var idxs []IndexDefinition
				if buffered {
					opts.BufferedIndexedWrites = true
					opts.BufferedIndexedWriteMaxDocuments = 10000
					opts.BufferedIndexedWriteMaxRootRuns = 10000
					opts.DisableBufferedIndexedAsyncFlush = true
					idxs = []IndexDefinition{{Name: "tenant_idx", Field: "tenant_id", ValueType: IndexValueString}}
				}
				colName := "rls_getmany_" + string(format)
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name:    colName,
					Options: opts,
					Indexes: idxs,
				}); err != nil {
					t.Fatalf("CreateCollection: %v", err)
				}
				col, err := mgr.OpenCollection(colName)
				if err != nil {
					t.Fatalf("OpenCollection: %v", err)
				}
				col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})

				ctxA := WithPrincipal(context.Background(), Principal{TenantID: "tenant-a"})
				ctxB := WithPrincipal(context.Background(), Principal{TenantID: "tenant-b"})
				ctxBypass := WithPrincipal(context.Background(), Principal{AllowBypass: true})

				if _, err := col.InsertContext(ctxA, []byte("a1"), cbGetManyEncodeDoc(t, format, `{"tenant_id":"tenant-a","v":1}`)); err != nil {
					t.Fatalf("InsertContext(a1): %v", err)
				}
				if _, err := col.InsertContext(ctxB, []byte("b1"), cbGetManyEncodeDoc(t, format, `{"tenant_id":"tenant-b","v":2}`)); err != nil {
					t.Fatalf("InsertContext(b1): %v", err)
				}
				if buffered {
					if err := col.flushBufferedWrites(); err != nil {
						t.Fatalf("flushBufferedWrites: %v", err)
					}
					// Stage buffered writes for both tenants without flushing.
					if _, err := col.InsertContext(ctxA, []byte("a2"), cbGetManyEncodeDoc(t, format, `{"tenant_id":"tenant-a","v":3}`)); err != nil {
						t.Fatalf("InsertContext(a2): %v", err)
					}
					if _, err := col.InsertContext(ctxB, []byte("b2"), cbGetManyEncodeDoc(t, format, `{"tenant_id":"tenant-b","v":4}`)); err != nil {
						t.Fatalf("InsertContext(b2): %v", err)
					}
				}

				ids := [][]byte{[]byte("a1"), []byte("b1"), []byte("missing")}
				if buffered {
					ids = append(ids, []byte("a2"), []byte("b2"))
				}

				var beforeStats CollectionManagerStats
				if buffered {
					beforeStats = mgr.StatsSnapshot()
				}

				// Fail closed without principal (both non-empty and empty ids).
				if err := col.GetManyView(context.Background(), ids, func(int, []byte, []byte, bool) error {
					t.Fatal("callback invoked without RLS principal")
					return nil
				}); !errors.Is(err, ErrRLSMissingPrincipal) {
					t.Fatalf("GetManyView(no principal) err=%v want ErrRLSMissingPrincipal", err)
				}
				if _, err := col.GetManyViewWithFormat(context.Background(), nil, func(int, []byte, []byte, DocumentFormat, bool) error {
					t.Fatal("callback invoked without RLS principal")
					return nil
				}); !errors.Is(err, ErrRLSMissingPrincipal) {
					t.Fatalf("GetManyViewWithFormat(no principal, empty ids) err=%v want ErrRLSMissingPrincipal", err)
				}

				// Tenant A sees only tenant A docs; tenant B docs are hidden as found=false, doc=nil.
				cbGetManyAssertParity(t, ctxA, col, ids, true)
				// Tenant B sees only tenant B docs.
				cbGetManyAssertParity(t, ctxB, col, ids, true)
				// Bypass principal sees all docs.
				cbGetManyAssertParity(t, ctxBypass, col, ids, true)

				if buffered {
					afterStats := mgr.StatsSnapshot()
					if got := afterStats.IndexedFlushForcedDrains - beforeStats.IndexedFlushForcedDrains; got != 0 {
						t.Fatalf("RLS buffered IndexedFlushForcedDrains delta=%d want 0", got)
					}
					if got := afterStats.IndexedFlushCalls - beforeStats.IndexedFlushCalls; got != 0 {
						t.Fatalf("RLS buffered IndexedFlushCalls delta=%d want 0", got)
					}
				}

				// ReadPredicate error propagates cleanly.
				errPred := errors.New("cb-rls-predicate-err")
				col.SetRLSPolicy(RLSPolicy{
					Enabled:     true,
					TenantField: "tenant_id",
					ReadPredicate: func(context.Context, Principal, []byte) (bool, error) {
						return false, errPred
					},
				})
				if err := col.GetManyView(ctxA, ids, func(int, []byte, []byte, bool) error {
					return nil
				}); !errors.Is(err, errPred) {
					t.Fatalf("ReadPredicate error=%v want errPred", err)
				}
			})
		}

		for _, format := range formats {
			runRLS(t, "legacy", func(tb testing.TB) (*CollectionManager, func()) {
				_, mgr, cleanup := cbGetManyOpenLegacyManager(tb)
				return mgr, cleanup
			}, format, false)
			runRLS(t, "legacy_buffered", func(tb testing.TB) (*CollectionManager, func()) {
				_, mgr, cleanup := cbGetManyOpenLegacyManager(tb)
				return mgr, cleanup
			}, format, true)
			runRLS(t, "native_json", func(tb testing.TB) (*CollectionManager, func()) {
				_, mgr, cleanup := cbGetManyOpenNativeManager(tb)
				return mgr, cleanup
			}, format, false)
		}
	})

	t.Run("OmitPrimaryKeyIndex", func(t *testing.T) {
		db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir(), CommandWAL: true})
		if err != nil {
			t.Fatalf("backenddb.Open: %v", err)
		}
		mgr := NewCollectionManager(db)
		defer func() {
			_ = mgr.Close()
			_ = db.Close()
		}()

		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name: "omit_pk_getmany",
			Options: CollectionOptions{
				PrimaryLayout: PrimaryLayoutColumnShredded,
				ColumnStore: &ColumnStoreConfig{
					Enabled:             true,
					OmitPrimaryKeyIndex: true,
					RetainedPayload:     ColumnRetainedPayloadNone,
					Columns: []ColumnStoreColumn{
						{Name: "ServiceName", Path: "ServiceName", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
						{Name: "Timestamp", Path: "Timestamp", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					},
				},
			},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("omit_pk_getmany")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		if _, err := col.InsertBatch([][]byte{[]byte("r1")}, [][]byte{[]byte(`{"ServiceName":"auth","Timestamp":42}`)}); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}

		ctx := context.Background()
		if err := col.GetManyView(ctx, [][]byte{[]byte("r1")}, func(int, []byte, []byte, bool) error {
			t.Fatal("callback invoked when primary key index is omitted")
			return nil
		}); !errors.Is(err, ErrPrimaryKeyIndexOmitted) {
			t.Fatalf("GetManyView err=%v want ErrPrimaryKeyIndexOmitted", err)
		}
		if _, err := col.GetManyViewWithFormat(ctx, nil, func(int, []byte, []byte, DocumentFormat, bool) error {
			t.Fatal("callback invoked when primary key index is omitted")
			return nil
		}); !errors.Is(err, ErrPrimaryKeyIndexOmitted) {
			t.Fatalf("GetManyViewWithFormat err=%v want ErrPrimaryKeyIndexOmitted", err)
		}
	})

	t.Run("ConcurrentMutationsRace", func(t *testing.T) {
		runRace := func(t *testing.T, name string, openMgr func(testing.TB) (*CollectionManager, func()), buffered bool) {
			t.Run(name, func(t *testing.T) {
				mgr, cleanup := openMgr(t)
				defer cleanup()

				opts := CollectionOptions{DocumentFormat: DocumentFormatJSON}
				var idxs []IndexDefinition
				if buffered {
					opts.BufferedIndexedWrites = true
					opts.BufferedIndexedWriteMaxDocuments = 64
					opts.BufferedIndexedWriteMaxRootRuns = 64
					idxs = []IndexDefinition{{Name: "v_idx", Field: "v", ValueType: IndexValueInt64}}
				}
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name:    "race_col",
					Options: opts,
					Indexes: idxs,
				}); err != nil {
					t.Fatalf("CreateCollection: %v", err)
				}
				col, err := mgr.OpenCollection("race_col")
				if err != nil {
					t.Fatalf("OpenCollection: %v", err)
				}

				const numKeys = 64
				seedIDs := make([][]byte, numKeys)
				seedDocs := make([][]byte, numKeys)
				for i := 0; i < numKeys; i++ {
					id := fmt.Sprintf("rk-%03d", i)
					seedIDs[i] = []byte(id)
					seedDocs[i] = []byte(fmt.Sprintf(`{"_id":%q,"v":%d}`, id, i))
				}
				if _, err := col.InsertBatch(seedIDs, seedDocs); err != nil {
					t.Fatalf("InsertBatch seed: %v", err)
				}

				var stop atomic.Bool
				var wg sync.WaitGroup
				errCh := make(chan error, 8)
				ctx := context.Background()

				// Concurrent writers mutating, deleting, and reinserting each key in turn.
				wg.Add(1)
				go func() {
					defer wg.Done()
					defer stop.Store(true)
					for iter := 0; iter < 120; iter++ {
						idx := (iter / 3) % numKeys
						id := seedIDs[idx]
						switch iter % 3 {
						case 0:
							doc := []byte(fmt.Sprintf(`{"_id":%q,"v":%d}`, string(id), 1000+iter))
							if _, _, err := col.Update(id, func([]byte) ([]byte, bool, error) {
								return doc, true, nil
							}); err != nil {
								errCh <- fmt.Errorf("writer Update(%s): %w", id, err)
								return
							}
						case 1:
							deleted, err := col.DeleteDocument(id)
							if err != nil {
								errCh <- fmt.Errorf("writer Delete(%s): %w", id, err)
								return
							}
							if !deleted {
								errCh <- fmt.Errorf("writer Delete(%s): expected existing document", id)
								return
							}
						case 2:
							doc := []byte(fmt.Sprintf(`{"_id":%q,"v":%d}`, string(id), 2000+iter))
							if _, err := col.InsertBatch([][]byte{id}, [][]byte{doc}); err != nil {
								errCh <- fmt.Errorf("writer Insert(%s): %w", id, err)
								return
							}
						}
					}
					stop.Store(true)
				}()

				// Concurrent GetManyView / GetManyViewWithFormat readers.
				for r := 0; r < 3; r++ {
					wg.Add(1)
					go func(readerID int) {
						defer wg.Done()
						batch := make([][]byte, 16)
						for i := range batch {
							batch[i] = seedIDs[(readerID*7+i*3)%numKeys]
						}
						for iter := 0; !stop.Load() || iter < 20; iter++ {
							visited := 0
							if iter%2 == 0 {
								if err := col.GetManyView(ctx, batch, func(_ int, _ []byte, doc []byte, found bool) error {
									visited++
									if found && (len(doc) < 2 || doc[0] != '{' || doc[len(doc)-1] != '}') {
										return fmt.Errorf("corrupt doc: %q", doc)
									}
									return nil
								}); err != nil {
									errCh <- fmt.Errorf("reader %d GetManyView: %w", readerID, err)
									return
								}
							} else {
								gotFmt, err := col.GetManyViewWithFormat(ctx, batch, func(_ int, _ []byte, doc []byte, fmtID DocumentFormat, found bool) error {
									visited++
									if normalizedDocumentFormat(fmtID) != DocumentFormatJSON {
										return fmt.Errorf("unexpected format %q", fmtID)
									}
									if found && (len(doc) < 2 || doc[0] != '{' || doc[len(doc)-1] != '}') {
										return fmt.Errorf("corrupt doc: %q", doc)
									}
									return nil
								})
								if err != nil {
									errCh <- fmt.Errorf("reader %d GetManyViewWithFormat: %w", readerID, err)
									return
								}
								if normalizedDocumentFormat(gotFmt) != DocumentFormatJSON {
									errCh <- fmt.Errorf("reader %d format=%q", readerID, gotFmt)
									return
								}
							}
							if visited != len(batch) {
								errCh <- fmt.Errorf("reader %d visited=%d want %d", readerID, visited, len(batch))
								return
							}
						}
					}(r)
				}

				wg.Wait()
				close(errCh)
				for err := range errCh {
					t.Fatal(err)
				}
			})
		}

		runRace(t, "legacy_buffered", func(tb testing.TB) (*CollectionManager, func()) {
			_, mgr, cleanup := cbGetManyOpenLegacyManager(tb)
			return mgr, cleanup
		}, true)
		runRace(t, "native_json", func(tb testing.TB) (*CollectionManager, func()) {
			_, mgr, cleanup := cbGetManyOpenNativeManager(tb)
			return mgr, cleanup
		}, false)
	})
}

func BenchmarkCollectionGetManyView(b *testing.B) {
	const (
		totalDocs     = 4096
		bufferedCount = 512
	)
	batchSizes := []int{1, 8, 32, 128, 256}

	setupLegacy := func(b *testing.B, withBuffered bool) (*CollectionManager, *Collection, [][]byte, func()) {
		b.Helper()
		_, mgr, cleanup := cbGetManyOpenLegacyManager(b)
		opts := CollectionOptions{DocumentFormat: DocumentFormatBSON}
		var idxs []IndexDefinition
		if withBuffered {
			opts.BufferedIndexedWrites = true
			opts.BufferedIndexedWriteMaxDocuments = totalDocs * 4
			opts.BufferedIndexedWriteMaxRootRuns = totalDocs * 4
			opts.DisableBufferedIndexedAsyncFlush = true
			idxs = []IndexDefinition{{Name: "k_idx", Field: "k", ValueType: IndexValueString}}
		}
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    "bench_getmany",
			Options: opts,
			Indexes: idxs,
		}); err != nil {
			cleanup()
			b.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("bench_getmany")
		if err != nil {
			cleanup()
			b.Fatalf("OpenCollection: %v", err)
		}

		allIDs := make([][]byte, totalDocs)
		for start := 0; start < totalDocs; start += 256 {
			end := min(start+256, totalDocs)
			ids := make([][]byte, end-start)
			docs := make([][]byte, end-start)
			for i := start; i < end; i++ {
				id := fmt.Sprintf("k-%06d", i)
				rawID := []byte(id)
				allIDs[i] = rawID
				ids[i-start] = rawID
				docs[i-start] = cbGetManyEncodeDoc(b, DocumentFormatBSON, fmt.Sprintf(`{"_id":%q,"k":%q,"val":%d,"pad":"0123456789abcdef0123456789abcdef"}`, id, id, i))
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				cleanup()
				b.Fatalf("InsertBatch: %v", err)
			}
		}
		if withBuffered {
			if err := col.flushBufferedWrites(); err != nil {
				cleanup()
				b.Fatalf("flushBufferedWrites: %v", err)
			}
			// Stage buffered writes (mix of overwrites and new rows) without flushing.
			bufIDs := make([][]byte, bufferedCount)
			bufDocs := make([][]byte, bufferedCount)
			for i := 0; i < bufferedCount; i++ {
				id := fmt.Sprintf("b-%06d", i)
				rawID := []byte(id)
				bufIDs[i] = rawID
				bufDocs[i] = cbGetManyEncodeDoc(b, DocumentFormatBSON, fmt.Sprintf(`{"_id":%q,"k":%q,"val":%d,"pad":"fedcba9876543210fedcba9876543210"}`, id, id, 100000+i))
			}
			if _, err := col.InsertBatch(bufIDs, bufDocs); err != nil {
				cleanup()
				b.Fatalf("InsertBatch buffered: %v", err)
			}
			// Interleave buffered and committed IDs for the benchmark key pool.
			mixed := make([][]byte, 0, totalDocs+bufferedCount)
			for i := 0; i < max(totalDocs, bufferedCount); i++ {
				if i < bufferedCount {
					mixed = append(mixed, bufIDs[i])
				}
				if i < totalDocs {
					mixed = append(mixed, allIDs[i])
				}
			}
			allIDs = mixed
		}
		return mgr, col, allIDs, cleanup
	}

	buildBatches := func(allIDs [][]byte, batchSize int) [][][]byte {
		const numBatches = 64
		batches := make([][][]byte, numBatches)
		stride := 37
		pos := 0
		for bi := 0; bi < numBatches; bi++ {
			batch := make([][]byte, batchSize)
			for j := 0; j < batchSize; j++ {
				batch[j] = allIDs[pos%len(allIDs)]
				pos += stride
			}
			batches[bi] = batch
		}
		return batches
	}

	for _, mode := range []struct {
		name         string
		withBuffered bool
		native       bool
	}{
		{name: "checkpointed", withBuffered: false},
		{name: "buffered", withBuffered: true},
		{name: "native_checkpointed", native: true},
	} {
		b.Run(mode.name, func(b *testing.B) {
			var (
				mgr     *CollectionManager
				col     *Collection
				allIDs  [][]byte
				cleanup func()
			)
			if mode.native {
				owner, nativeMgr, nativeCleanup := cbGetManyOpenNativeManager(b)
				mgr = nativeMgr
				cleanup = nativeCleanup
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name:    "bench_getmany_native",
					Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
				}); err != nil {
					cleanup()
					b.Fatalf("CreateCollection(native): %v", err)
				}
				var err error
				col, err = mgr.OpenCollection("bench_getmany_native")
				if err != nil {
					cleanup()
					b.Fatalf("OpenCollection(native): %v", err)
				}
				allIDs = make([][]byte, totalDocs)
				for start := 0; start < totalDocs; start += 256 {
					end := min(start+256, totalDocs)
					ids := make([][]byte, end-start)
					docs := make([][]byte, end-start)
					for i := start; i < end; i++ {
						id := fmt.Sprintf("k-%06d", i)
						rawID := []byte(id)
						allIDs[i] = rawID
						ids[i-start] = rawID
						docs[i-start] = cbGetManyEncodeDoc(b, DocumentFormatBSON, fmt.Sprintf(`{"_id":%q,"k":%q,"val":%d,"pad":"0123456789abcdef0123456789abcdef"}`, id, id, i))
					}
					if _, err := col.InsertBatch(ids, docs); err != nil {
						cleanup()
						b.Fatalf("InsertBatch(native): %v", err)
					}
				}
				if err := owner.Checkpoint(); err != nil {
					cleanup()
					b.Fatalf("Checkpoint(native): %v", err)
				}
			} else {
				mgr, col, allIDs, cleanup = setupLegacy(b, mode.withBuffered)
			}
			defer func() {
				b.StopTimer()
				cleanup()
			}()

			ctx := context.Background()
			for _, batchSize := range batchSizes {
				batches := buildBatches(allIDs, batchSize)

				b.Run(fmt.Sprintf("batch=%d/GetIntoWithFormat_loop", batchSize), func(b *testing.B) {
					var dst []byte
					var sink int
					beforeStats := mgr.StatsSnapshot()
					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						ids := batches[i%len(batches)]
						for _, id := range ids {
							var (
								doc   []byte
								found bool
								err   error
							)
							doc, _, found, err = col.GetIntoWithFormat(id, dst[:0])
							if err != nil || !found {
								b.Fatalf("GetIntoWithFormat(%q) found=%v err=%v", id, found, err)
							}
							dst = doc
							sink += len(doc)
						}
					}
					b.StopTimer()
					b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*batchSize), "ns/key")
					if mode.withBuffered {
						afterStats := mgr.StatsSnapshot()
						if afterStats.IndexedFlushForcedDrains != beforeStats.IndexedFlushForcedDrains {
							b.Fatalf("unexpected forced flush during loop benchmark")
						}
					}
					_ = sink
				})

				b.Run(fmt.Sprintf("batch=%d/GetManyViewWithFormat", batchSize), func(b *testing.B) {
					var sink int
					cb := func(_ int, _ []byte, doc []byte, _ DocumentFormat, found bool) error {
						if !found {
							return errors.New("missing benchmark doc")
						}
						sink += len(doc)
						return nil
					}
					beforeStats := mgr.StatsSnapshot()
					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						ids := batches[i%len(batches)]
						_, err := col.GetManyViewWithFormat(ctx, ids, cb)
						if err != nil {
							b.Fatalf("GetManyViewWithFormat: %v", err)
						}
					}
					b.StopTimer()
					b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*batchSize), "ns/key")
					if mode.withBuffered {
						afterStats := mgr.StatsSnapshot()
						if afterStats.IndexedFlushForcedDrains != beforeStats.IndexedFlushForcedDrains || afterStats.IndexedFlushCalls != beforeStats.IndexedFlushCalls {
							b.Fatalf("unexpected forced flush during GetManyViewWithFormat benchmark: forced=%d->%d calls=%d->%d",
								beforeStats.IndexedFlushForcedDrains, afterStats.IndexedFlushForcedDrains,
								beforeStats.IndexedFlushCalls, afterStats.IndexedFlushCalls)
						}
					}
					_ = sink
				})
			}
		})
	}
}

func TestCollectionGetManyViewRLSPredicateIsolationAndPostEvalCancel(t *testing.T) {
	t.Run("read_predicate_mutates_and_retains_slices", func(t *testing.T) {
		for _, native := range []bool{false, true} {
			name := "legacy"
			if native {
				name = "native"
			}
			t.Run(name, func(t *testing.T) {
				var (
					mgr     *CollectionManager
					cleanup func()
				)
				if native {
					_, mgr, cleanup = cbGetManyOpenNativeManager(t)
				} else {
					_, mgr, cleanup = cbGetManyOpenLegacyManager(t)
				}
				defer cleanup()

				if _, err := mgr.CreateCollection(&CollectionMeta{Name: "rls_iso"}); err != nil {
					t.Fatalf("CreateCollection: %v", err)
				}
				col, err := mgr.OpenCollection("rls_iso")
				if err != nil {
					t.Fatalf("OpenCollection: %v", err)
				}
				docs := map[string]string{
					"k1": `{"_id":"k1","tenant_id":"t1","payload":"alpha-111"}`,
					"k2": `{"_id":"k2","tenant_id":"t1","payload":"bravo-222"}`,
					"k3": `{"_id":"k3","tenant_id":"t1","payload":"charlie-333"}`,
				}
				for id, body := range docs {
					if _, err := col.Insert([]byte(id), []byte(body)); err != nil {
						t.Fatalf("Insert(%s): %v", id, err)
					}
				}

				var retained [][]byte
				var retainedCopies []string
				col.SetRLSPolicy(RLSPolicy{
					Enabled: true,
					ReadPredicate: func(_ context.Context, _ Principal, doc []byte) (bool, error) {
						// Mutate the slice handed to ReadPredicate and retain it across rows.
						if len(doc) > 0 {
							doc[0] = 'X'
						}
						retained = append(retained, doc)
						retainedCopies = append(retainedCopies, string(doc))
						return true, nil
					},
				})

				ctx := WithPrincipal(context.Background(), Principal{TenantID: "t1"})
				ids := [][]byte{[]byte("k1"), []byte("k2"), []byte("k3")}
				got := make(map[string]string, len(ids))
				if err := col.GetManyView(ctx, ids, func(_ int, id, doc []byte, found bool) error {
					if !found {
						return fmt.Errorf("expected %s to be found", id)
					}
					got[string(id)] = string(doc)
					return nil
				}); err != nil {
					t.Fatalf("GetManyView: %v", err)
				}
				for id, want := range docs {
					if got[id] != want {
						t.Fatalf("callback doc[%s] corrupted by ReadPredicate mutation: got=%q want=%q", id, got[id], want)
					}
				}
				if len(retained) != len(ids) {
					t.Fatalf("retained predicate slices=%d want %d", len(retained), len(ids))
				}
				for i := range retained {
					if string(retained[i]) != retainedCopies[i] {
						t.Fatalf("retained predicate slice[%d] overwritten by subsequent row: got=%q want=%q", i, string(retained[i]), retainedCopies[i])
					}
				}
			})
		}
	})

	t.Run("cancel_during_read_predicate_skips_callback", func(t *testing.T) {
		for _, native := range []bool{false, true} {
			name := "legacy"
			if native {
				name = "native"
			}
			t.Run(name, func(t *testing.T) {
				var (
					mgr     *CollectionManager
					cleanup func()
				)
				if native {
					_, mgr, cleanup = cbGetManyOpenNativeManager(t)
				} else {
					_, mgr, cleanup = cbGetManyOpenLegacyManager(t)
				}
				defer cleanup()

				if _, err := mgr.CreateCollection(&CollectionMeta{Name: "rls_cancel"}); err != nil {
					t.Fatalf("CreateCollection: %v", err)
				}
				col, err := mgr.OpenCollection("rls_cancel")
				if err != nil {
					t.Fatalf("OpenCollection: %v", err)
				}
				if _, err := col.Insert([]byte("k1"), []byte(`{"_id":"k1","tenant_id":"t1"}`)); err != nil {
					t.Fatalf("Insert: %v", err)
				}

				baseCtx, cancel := context.WithCancel(context.Background())
				defer cancel()
				ctx := WithPrincipal(baseCtx, Principal{TenantID: "t1"})

				col.SetRLSPolicy(RLSPolicy{
					Enabled: true,
					ReadPredicate: func(_ context.Context, _ Principal, _ []byte) (bool, error) {
						cancel()
						return true, nil
					},
				})

				callbacks := 0
				err = col.GetManyView(ctx, [][]byte{[]byte("k1")}, func(_ int, _, _ []byte, _ bool) error {
					callbacks++
					return nil
				})
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("GetManyView err=%v want context.Canceled", err)
				}
				if callbacks != 0 {
					t.Fatalf("expected 0 callbacks after predicate canceled ctx, got %d", callbacks)
				}
			})
		}
	})
}
