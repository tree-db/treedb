package collections

import (
	"bytes"
	"fmt"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
)

func w13_4_makeDoc(tb testing.TB, tag string, v int32) []byte {
	tb.Helper()
	doc, err := bson.Marshal(bson.D{
		{Key: "tag", Value: tag},
		{Key: "val", Value: v},
	})
	if err != nil {
		tb.Fatal(err)
	}
	return doc
}

func TestW13_4_PrepareCombinedNativePrimaryUpdates_SingleAndMultiCollectionNoAliasing(t *testing.T) {
	metas := []CollectionMeta{
		{Name: "w13_4_comb_a", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
		{Name: "w13_4_comb_b", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
	}
	_, _, cols, _ := w7_1381_openFixture(t, metas)
	for i, c := range cols {
		if _, err := c.Insert([]byte("seed"), w13_4_makeDoc(t, fmt.Sprintf("seed-%d", i), int32(i))); err != nil {
			t.Fatal(err)
		}
	}

	probe, err := cols[0].nativeJSON.Capture(metas[0].Name)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = probe.Close() }()
	base := probe.capture.State().(*nativeEngineVersion)
	exact := probe.capture.Snapshot()
	colA, _ := base.names.Get(metas[0].Name)
	colB, _ := base.names.Get(metas[1].Name)

	// Exercise <= 64 (pooled), 65..256 (pooled up to 256 cap), and > 256 (unpooled
	// fallback) across consecutive waves for both 1-collection and 2-collection
	// combinations to verify zero slice aliasing and exact committed values.
	for _, tc := range []struct {
		name      string
		twoCols   bool
		members   int
		perMember int
	}{
		{name: "SingleCol_Small16", twoCols: false, members: 4, perMember: 4},
		{name: "MultiCol_Small32", twoCols: true, members: 8, perMember: 2},
		{name: "SingleCol_Medium160", twoCols: false, members: 16, perMember: 10},
		{name: "MultiCol_Medium192", twoCols: true, members: 16, perMember: 6},
		{name: "SingleCol_Large300", twoCols: false, members: 10, perMember: 30},
		{name: "MultiCol_Large320", twoCols: true, members: 10, perMember: 16},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var prevNext *nativeEngineVersion
			prevWantA := make(map[string][]byte)
			for wave := 0; wave < 3; wave++ {
				plans := make([]backenddb.NativePrimaryBatchCombinable, tc.members)
				wantA := make(map[string][]byte)
				wantB := make(map[string][]byte)
				for m := 0; m < tc.members; m++ {
					mutsA := make([]memtable.COWMutation, tc.perMember)
					for j := 0; j < tc.perMember; j++ {
						key := []byte(fmt.Sprintf("w%d-m%02d-a%03d", wave, m, j))
						val := w13_4_makeDoc(t, fmt.Sprintf("a-%d-%d-%d", wave, m, j), int32(wave*1000+m*100+j))
						mutsA[j] = memtable.COWMutation{Key: key, Value: val, Flags: node.FlagInline}
						wantA[string(key)] = val
					}
					g := &nativeJSONLogicalGroup{
						count:   1,
						custody: &nativeMutationCustody{},
						bindings: []nativeJSONTxnBinding{{
							name:        colA.schema.meta.Name,
							incarnation: colA.incarnation,
							plan: &nativeJSONLogicalInsert{
								name:        colA.schema.meta.Name,
								incarnation: colA.incarnation,
								mutations:   mutsA,
							},
						}},
					}
					if tc.twoCols {
						mutsB := make([]memtable.COWMutation, tc.perMember)
						for j := 0; j < tc.perMember; j++ {
							key := []byte(fmt.Sprintf("w%d-m%02d-b%03d", wave, m, j))
							val := w13_4_makeDoc(t, fmt.Sprintf("b-%d-%d-%d", wave, m, j), int32(wave*2000+m*100+j))
							mutsB[j] = memtable.COWMutation{Key: key, Value: val, Flags: node.FlagInline}
							wantB[string(key)] = val
						}
						g.count = 2
						g.bindings = append(g.bindings, nativeJSONTxnBinding{
							name:        colB.schema.meta.Name,
							incarnation: colB.incarnation,
							plan: &nativeJSONLogicalInsert{
								name:        colB.schema.meta.Name,
								incarnation: colB.incarnation,
								mutations:   mutsB,
							},
						})
					}
					plans[m] = g
				}
				pub, err := prepareCombinedNativePrimaryUpdates(base, exact, plans)
				if err != nil {
					if pub.State != nil {
						_ = finishPrivateNative(pub.State.Release())
					}
					if prevNext != nil {
						_ = finishPrivateNative(prevNext.Release())
					}
					t.Fatalf("wave %d prepareCombinedNativePrimaryUpdates: %v", wave, err)
				}
				next := pub.State.(*nativeEngineVersion)
				next.CommitDeferredRoots()
				// Verify previous wave's version was NOT mutated by pooled buffer reuse!
				if prevNext != nil {
					prevColA, _ := prevNext.names.Get(metas[0].Name)
					prevDomA, _ := prevColA.domains.Get("primary")
					for k, wantVal := range prevWantA {
						row, ok := prevDomA.pending.Get([]byte(k))
						if !ok || row.Value != string(wantVal) {
							_ = finishPrivateNative(prevNext.Release())
							_ = finishPrivateNative(next.Release())
							t.Fatalf("wave %d aliased/corrupted previous wave key %q", wave, k)
						}
					}
					if err := finishPrivateNative(prevNext.Release()); err != nil {
						_ = finishPrivateNative(next.Release())
						t.Fatal(err)
					}
				}
				gotColA, _ := next.names.Get(metas[0].Name)
				gotDomA, _ := gotColA.domains.Get("primary")
				for k, wantVal := range wantA {
					row, ok := gotDomA.pending.Get([]byte(k))
					if !ok || row.Value != string(wantVal) {
						_ = finishPrivateNative(next.Release())
						t.Fatalf("wave %d colA key %q mismatch: ok=%v", wave, k, ok)
					}
				}
				if tc.twoCols {
					gotColB, _ := next.names.Get(metas[1].Name)
					gotDomB, _ := gotColB.domains.Get("primary")
					for k, wantVal := range wantB {
						row, ok := gotDomB.pending.Get([]byte(k))
						if !ok || row.Value != string(wantVal) {
							_ = finishPrivateNative(next.Release())
							t.Fatalf("wave %d colB key %q mismatch: ok=%v", wave, k, ok)
						}
					}
				}
				prevNext = next
				prevWantA = wantA
			}
			if prevNext != nil {
				if err := finishPrivateNative(prevNext.Release()); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestW13_4_MultiCollectionAndMultiMemberPooledWALPayloadReplay(t *testing.T) {
	for _, tc := range []struct {
		name    string
		profile treedb.Profile
	}{
		{name: "Durable", profile: treedb.ProfileCommandWALDurable},
		{name: "Relaxed", profile: treedb.ProfileCommandWALRelaxed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			openDB := func() (*treedb.DB, *CollectionManager) {
				opts := treedb.OptionsFor(tc.profile, dir)
				opts.MemtableMode = "cow_btree"
				opts.FlushThreshold = 1 << 30
				opts.BackgroundCheckpointInterval = -1
				opts.BackgroundCheckpointIdleDuration = -1
				db, err := treedb.Open(opts)
				if err != nil {
					t.Fatalf("Open: %v", err)
				}
				backend, err := db.NativeSemanticBackend()
				if err != nil {
					_ = db.Close()
					t.Fatalf("NativeSemanticBackend: %v", err)
				}
				return db, NewCollectionManager(backend)
			}

			db, mgr := openDB()
			colNames := []string{"w13_4_wal_a", "w13_4_wal_b", "w13_4_wal_c"}
			for _, name := range colNames {
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name:    name,
					Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
				}); err != nil {
					t.Fatalf("CreateCollection(%s): %v", name, err)
				}
			}

			expected := make(map[string]map[string][]byte, len(colNames))
			for _, name := range colNames {
				expected[name] = make(map[string][]byte)
			}

			// Run repeated 3-collection + multi-member pooled transactions (including
			// batches large enough to exercise compression under Durable and aborted
			// txns interspersed to verify zero payload aliasing across pool reuse).
			for round := 0; round < 6; round++ {
				tx, err := mgr.nativeJSON.beginPooled(colNames[0], colNames[1], colNames[2])
				if err != nil {
					t.Fatalf("round %d beginPooled: %v", round, err)
				}
				// Member 0: insert into col A (uses updatePayloadBuf).
				idsA := [][]byte{
					[]byte(fmt.Sprintf("r%d-a0", round)),
					[]byte(fmt.Sprintf("r%d-a1", round)),
				}
				docsA := [][]byte{
					w13_4_makeDoc(t, fmt.Sprintf("alpha-%d-0-padding-for-distinct-bytes", round), int32(round*10+1)),
					w13_4_makeDoc(t, fmt.Sprintf("alpha-%d-1-padding-for-distinct-bytes", round), int32(round*10+2)),
				}
				if err := tx.InsertBatchInto(colNames[0], idsA, docsA); err != nil {
					_ = tx.releasePooled()
					t.Fatalf("round %d InsertBatchInto(A): %v", round, err)
				}
				// Member 1: insert into col B (uses pooled depKeyChunks chunk #1).
				idsB := [][]byte{
					[]byte(fmt.Sprintf("r%d-b0", round)),
					[]byte(fmt.Sprintf("r%d-b1", round)),
				}
				docsB := [][]byte{
					w13_4_makeDoc(t, fmt.Sprintf("beta-%d-0-different-payload", round), int32(round*100+1)),
					w13_4_makeDoc(t, fmt.Sprintf("beta-%d-1-different-payload", round), int32(round*100+2)),
				}
				if err := tx.InsertBatchInto(colNames[1], idsB, docsB); err != nil {
					_ = tx.releasePooled()
					t.Fatalf("round %d InsertBatchInto(B): %v", round, err)
				}
				// Member 2: insert into col C (uses pooled depKeyChunks chunk #2).
				idsC := [][]byte{[]byte(fmt.Sprintf("r%d-c0", round))}
				docsC := [][]byte{w13_4_makeDoc(t, fmt.Sprintf("gamma-%d-0", round), int32(round*1000+1))}
				if err := tx.InsertBatchInto(colNames[2], idsC, docsC); err != nil {
					_ = tx.releasePooled()
					t.Fatalf("round %d InsertBatchInto(C): %v", round, err)
				}
				// Member 3: update one row in col A in the same txn (multi-member!).
				updA := w13_4_makeDoc(t, fmt.Sprintf("alpha-%d-0-updated", round), int32(round*10+99))
				if _, err := tx.replaceBatchInto(colNames[0], [][]byte{idsA[0]}, [][]byte{updA}); err != nil {
					_ = tx.releasePooled()
					t.Fatalf("round %d replaceBatchInto(A): %v", round, err)
				}

				if round%2 == 1 {
					// Abort odd rounds without committing to verify clean pool reset.
					if err := tx.releasePooled(); err != nil {
						t.Fatalf("round %d abort releasePooled: %v", round, err)
					}
					continue
				}
				if err := tx.Commit(); err != nil {
					_ = tx.releasePooled()
					t.Fatalf("round %d Commit: %v", round, err)
				}
				if err := tx.releasePooled(); err != nil {
					t.Fatalf("round %d commit releasePooled: %v", round, err)
				}
				expected[colNames[0]][string(idsA[0])] = updA
				expected[colNames[0]][string(idsA[1])] = docsA[1]
				expected[colNames[1]][string(idsB[0])] = docsB[0]
				expected[colNames[1]][string(idsB[1])] = docsB[1]
				expected[colNames[2]][string(idsC[0])] = docsC[0]
			}

			// Close WITHOUT checkpointing so reopen must replay every multi-collection
			// composite Command WAL record from disk!
			if err := mgr.Close(); err != nil {
				t.Fatalf("mgr.Close: %v", err)
			}
			if err := db.Close(); err != nil {
				t.Fatalf("db.Close: %v", err)
			}

			db2, mgr2 := openDB()
			defer func() {
				_ = mgr2.Close()
				_ = db2.Close()
			}()
			for _, name := range colNames {
				col, err := mgr2.OpenCollection(name)
				if err != nil {
					t.Fatalf("reopen OpenCollection(%s): %v", name, err)
				}
				for id, wantDoc := range expected[name] {
					gotDoc, err := col.Get([]byte(id))
					if err != nil {
						t.Fatalf("reopen %s Get(%q): %v", name, id, err)
					}
					if !bytes.Equal(gotDoc, wantDoc) {
						t.Fatalf("reopen %s Get(%q) payload mismatch: got %x want %x", name, id, gotDoc, wantDoc)
					}
				}
				// Verify aborted odd rounds did not leak into WAL.
				if doc, found, err := col.GetInto([]byte("r1-a0"), nil); err != nil || found || len(doc) != 0 {
					t.Fatalf("aborted round 1 row r1-a0 unexpectedly visible after replay in %s: found=%v doc=%x err=%v", name, found, doc, err)
				}
			}
		})
	}
}

func BenchmarkW13_4_PrepareCombinedNativePrimaryUpdates(b *testing.B) {
	for _, tc := range []struct {
		name    string
		twoCols bool
		members int
	}{
		{name: "1Col_8Members", twoCols: false, members: 8},
		{name: "2Cols_8Members", twoCols: true, members: 8},
		{name: "2Cols_32Members", twoCols: true, members: 32},
	} {
		b.Run(tc.name, func(b *testing.B) {
			metas := []CollectionMeta{
				{Name: "w13_4_b_a", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
				{Name: "w13_4_b_b", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
			}
			owner, _, cols, _ := w7_1381_openFixture(b, metas)
			var (
				probe *NativeJSONRead
				base  *nativeEngineVersion
				exact *backenddb.Snapshot
				plans []backenddb.NativePrimaryBatchCombinable
			)
			setupBase := func() {
				if probe != nil {
					if err := probe.Close(); err != nil {
						b.Fatal(err)
					}
					probe = nil
				}
				if err := owner.Checkpoint(); err != nil {
					b.Fatal(err)
				}
				for i, c := range cols {
					if _, err := c.Replace([]byte("seed"), w13_4_makeDoc(b, fmt.Sprintf("s%d", i), int32(i))); err != nil {
						if _, insErr := c.Insert([]byte("seed"), w13_4_makeDoc(b, fmt.Sprintf("s%d", i), int32(i))); insErr != nil {
							b.Fatal(insErr)
						}
					}
				}
				var err error
				probe, err = cols[0].nativeJSON.Capture(metas[0].Name)
				if err != nil {
					b.Fatal(err)
				}
				base = probe.capture.State().(*nativeEngineVersion)
				exact = probe.capture.Snapshot()
				colA, _ := base.names.Get(metas[0].Name)
				colB, _ := base.names.Get(metas[1].Name)

				plans = make([]backenddb.NativePrimaryBatchCombinable, tc.members)
				for m := 0; m < tc.members; m++ {
					g := &nativeJSONLogicalGroup{
						count:   1,
						custody: &nativeMutationCustody{},
						bindings: []nativeJSONTxnBinding{{
							name:        colA.schema.meta.Name,
							incarnation: colA.incarnation,
							plan: &nativeJSONLogicalInsert{
								name:        colA.schema.meta.Name,
								incarnation: colA.incarnation,
								mutations: []memtable.COWMutation{{
									Key:   []byte(fmt.Sprintf("k-a-%03d", m)),
									Value: w13_4_makeDoc(b, "va", int32(m)),
									Flags: node.FlagInline,
								}},
							},
						}},
					}
					if tc.twoCols {
						g.count = 2
						g.bindings = append(g.bindings, nativeJSONTxnBinding{
							name:        colB.schema.meta.Name,
							incarnation: colB.incarnation,
							plan: &nativeJSONLogicalInsert{
								name:        colB.schema.meta.Name,
								incarnation: colB.incarnation,
								mutations: []memtable.COWMutation{{
									Key:   []byte(fmt.Sprintf("k-b-%03d", m)),
									Value: w13_4_makeDoc(b, "vb", int32(m)),
									Flags: node.FlagInline,
								}},
							},
						})
					}
					plans[m] = g
				}
			}
			setupBase()
			defer func() {
				if probe != nil {
					_ = probe.Close()
				}
			}()
			const refreshEvery = 2048
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if i > 0 && i%refreshEvery == 0 {
					b.StopTimer()
					setupBase()
					b.StartTimer()
				}
				pub, err := prepareCombinedNativePrimaryUpdates(base, exact, plans)
				if err != nil {
					if pub.State != nil {
						_ = finishPrivateNative(pub.State.Release())
					}
					b.Fatal(err)
				}
				if err := finishPrivateNative(pub.State.Release()); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkW13_4_MultiCollectionPooledStageNativeInsert(b *testing.B) {
	for _, tc := range []struct {
		name    string
		profile treedb.Profile
	}{
		{name: "Relaxed_2Cols_4RowsEach", profile: treedb.ProfileCommandWALRelaxed},
		{name: "Durable_2Cols_4RowsEach", profile: treedb.ProfileCommandWALDurable},
	} {
		b.Run(tc.name, func(b *testing.B) {
			opts := treedb.OptionsFor(tc.profile, b.TempDir())
			opts.MemtableMode = "cow_btree"
			opts.FlushThreshold = 1 << 30
			opts.BackgroundCheckpointInterval = -1
			opts.BackgroundCheckpointIdleDuration = -1
			db, err := treedb.Open(opts)
			if err != nil {
				b.Fatal(err)
			}
			defer func() { _ = db.Close() }()
			backend, err := db.NativeSemanticBackend()
			if err != nil {
				b.Fatal(err)
			}
			mgr := NewCollectionManager(backend)
			defer func() { _ = mgr.Close() }()
			for _, name := range []string{"w13_4_st_a", "w13_4_st_b"} {
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name:    name,
					Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
				}); err != nil {
					b.Fatal(err)
				}
			}
			idsA := [][]byte{[]byte("a0"), []byte("a1"), []byte("a2"), []byte("a3")}
			idsB := [][]byte{[]byte("b0"), []byte("b1"), []byte("b2"), []byte("b3")}
			doc := w13_4_makeDoc(b, "multi-collection-pooled-payload", 42)
			docsA := [][]byte{doc, doc, doc, doc}
			docsB := [][]byte{doc, doc, doc, doc}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				tx, err := mgr.nativeJSON.beginPooled("w13_4_st_a", "w13_4_st_b")
				if err != nil {
					b.Fatal(err)
				}
				if err := tx.InsertBatchInto("w13_4_st_a", idsA, docsA); err != nil {
					_ = tx.releasePooled()
					b.Fatal(err)
				}
				if err := tx.InsertBatchInto("w13_4_st_b", idsB, docsB); err != nil {
					_ = tx.releasePooled()
					b.Fatal(err)
				}
				if err := tx.releasePooled(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
