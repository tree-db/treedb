package collections

import (
	"bytes"
	"errors"
	"fmt"
	"runtime"
	"testing"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
	"treedb.dev/internal/tree"
	"treedb.dev/internal/txnhistory"
)

func TestVisitSortedBatchAndTrackReadsFastAndStagedPaths(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, dir)
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold = 1 << 30
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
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
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "w39_visit",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	// Seed docs including an empty JSON value edge case ("{}" and raw empty []byte{} via direct test).
	seedTx, err := mgr.nativeJSON.Begin("w39_visit")
	if err != nil {
		t.Fatalf("seed Begin: %v", err)
	}
	if err := seedTx.InsertBatchInto("w39_visit",
		[][]byte{[]byte("k1"), []byte("k3"), []byte("k5")},
		[][]byte{[]byte(`{"v":1}`), []byte(`{"v":3}`), []byte(`{"v":5}`)},
	); err != nil {
		_ = seedTx.Close()
		t.Fatalf("seed InsertBatchInto: %v", err)
	}
	if err := seedTx.Commit(); err != nil {
		t.Fatalf("seed Commit: %v", err)
	}

	ids := [][]byte{[]byte("k1"), []byte("k2"), []byte("k3"), []byte("k4"), []byte("k5")}

	// 1. Fast path (no staged rows, no typed rows): parity with GetFromInto + recorded read deps.
	for _, dst := range [][]byte{nil, make([]byte, 0, 64)} {
		tx, err := mgr.nativeJSON.Begin("w39_visit")
		if err != nil {
			t.Fatalf("fast Begin: %v", err)
		}
		got := make(map[string]struct {
			doc   []byte
			found bool
		})
		if err := tx.VisitSortedBatchAndTrackReads("w39_visit", ids, dst, func(idx int, id, doc []byte, found bool) error {
			if found && doc == nil {
				t.Errorf("idx=%d id=%q: found=true with nil doc", idx, id)
			}
			var cp []byte
			if found {
				cp = bytes.Clone(doc)
			}
			got[string(id)] = struct {
				doc   []byte
				found bool
			}{doc: cp, found: found}
			return nil
		}); err != nil {
			_ = tx.Close()
			t.Fatalf("fast VisitSortedBatchAndTrackReads: %v", err)
		}
		if len(tx.dependencies) < len(ids) {
			_ = tx.Close()
			t.Fatalf("expected >= %d recorded read dependencies, got %d", len(ids), len(tx.dependencies))
		}
		for _, id := range ids {
			want, gErr := tx.GetFromInto("w39_visit", id, nil)
			wantFound := !errors.Is(gErr, tree.ErrKeyNotFound)
			if gErr != nil && wantFound {
				_ = tx.Close()
				t.Fatalf("GetFromInto(%q): %v", id, gErr)
			}
			rec := got[string(id)]
			if rec.found != wantFound || !bytes.Equal(rec.doc, want) {
				_ = tx.Close()
				t.Fatalf("dstNil=%v id=%q: got=(%q,%v) want=(%q,%v)", dst == nil, id, rec.doc, rec.found, want, wantFound)
			}
		}
		if err := tx.Close(); err != nil {
			t.Fatalf("fast Close: %v", err)
		}
	}

	// 2. Staged fallback path (g.rows overlay) including empty []byte{} doc with nil and non-nil dst.
	for _, dst := range [][]byte{nil, make([]byte, 0, 64)} {
		tx, err := mgr.nativeJSON.Begin("w39_visit")
		if err != nil {
			t.Fatalf("staged Begin: %v", err)
		}
		g := tx.binding("w39_visit")
		// Overlay k2 with empty []byte{}, k3 with updated doc, k5 with nil tombstone.
		g.rows.rows = append(g.rows.rows,
			nativeJSONRow{id: []byte("k2"), current: []byte{}},
			nativeJSONRow{id: []byte("k3"), current: []byte(`{"v":30}`)},
			nativeJSONRow{id: []byte("k5"), current: nil},
		)

		got := make(map[string]struct {
			doc   []byte
			found bool
		})
		if err := tx.VisitSortedBatchAndTrackReads("w39_visit", ids, dst, func(idx int, id, doc []byte, found bool) error {
			if found && doc == nil {
				t.Errorf("staged dstNil=%v idx=%d id=%q: found=true with nil doc", dst == nil, idx, id)
			}
			var cp []byte
			if found {
				cp = bytes.Clone(doc)
			}
			got[string(id)] = struct {
				doc   []byte
				found bool
			}{doc: cp, found: found}
			return nil
		}); err != nil {
			_ = tx.Close()
			t.Fatalf("staged VisitSortedBatchAndTrackReads: %v", err)
		}
		want := map[string]struct {
			doc   string
			found bool
		}{
			"k1": {`{"v":1}`, true},
			"k2": {"", true},
			"k3": {`{"v":30}`, true},
			"k4": {"", false},
			"k5": {"", false},
		}
		for k, w := range want {
			rec := got[k]
			if rec.found != w.found || string(rec.doc) != w.doc {
				_ = tx.Close()
				t.Fatalf("staged dstNil=%v key=%q: got=(%q,%v) want=(%q,%v)", dst == nil, k, rec.doc, rec.found, w.doc, w.found)
			}
		}
		// t.failure propagation.
		sentinel := errors.New("boom-failure")
		tx.failure = sentinel
		if err := tx.VisitSortedBatchAndTrackReads("w39_visit", ids, dst, func(int, []byte, []byte, bool) error { return nil }); !errors.Is(err, sentinel) {
			_ = tx.Close()
			t.Fatalf("expected t.failure=%v, got %v", sentinel, err)
		}
		tx.failure = nil
		_ = tx.Close()
	}

	_ = txnhistory.PointEffect
}

func TestCommandWALIntentTrustedPayloadReplacedLifecycle(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, dir)
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold = 1 << 30
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = owner.Close() }()
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}

	mpOrig, err := commitlog.EncodeCollectionUpdateBatchByIDPayload("w39_intent", []commitlog.CollectionDocument{
		{ID: []byte("k1"), Document: []byte(`{"v":1}`)},
	})
	if err != nil {
		t.Fatalf("encode member orig: %v", err)
	}
	mpRepl, err := commitlog.EncodeCollectionUpdateBatchByIDPayload("w39_intent", []commitlog.CollectionDocument{
		{ID: []byte("k1"), Document: []byte(`{"v":2}`)},
	})
	if err != nil {
		t.Fatalf("encode member repl: %v", err)
	}
	orig, err := commitlog.EncodeCompositeMutationPayloadTrustedTo(nil, []commitlog.CompositeMutationMember{
		{
			Kind:          commitlog.CommandKindCollectionUpdateBatchByID,
			Incarnation:   1,
			PayloadFormat: commitlog.PayloadFormatCollectionUpdateBatchByIDV1,
			Payload:       mpOrig,
		},
	})
	if err != nil {
		t.Fatalf("encode orig: %v", err)
	}
	repl, err := commitlog.EncodeCompositeMutationPayloadTrustedTo(nil, []commitlog.CompositeMutationMember{
		{
			Kind:          commitlog.CommandKindCollectionUpdateBatchByID,
			Incarnation:   1,
			PayloadFormat: commitlog.PayloadFormatCollectionUpdateBatchByIDV1,
			Payload:       mpRepl,
		},
	})
	if err != nil {
		t.Fatalf("encode repl: %v", err)
	}

	intent, err := backend.NewPooledTrustedCommandWALIntent(
		commitlog.CommandKindCompositeMutation,
		commitlog.CommandScopeSystem,
		commitlog.PayloadFormatCompositeMutationV1,
		orig,
	)
	if err != nil {
		t.Fatalf("NewPooledTrustedCommandWALIntent: %v", err)
	}
	if intent.TrustedPayloadReplaced() {
		t.Fatal("expected TrustedPayloadReplaced() == false initially")
	}
	backup, err := intent.ReplaceTrustedPayloadAndPrecomputeCRC(repl)
	if err != nil {
		intent.Release()
		t.Fatalf("ReplaceTrustedPayloadAndPrecomputeCRC: %v", err)
	}
	if !intent.TrustedPayloadReplaced() {
		intent.Release()
		t.Fatal("expected TrustedPayloadReplaced() == true after replace")
	}
	intent.RestoreTrustedPayload(backup)
	if intent.TrustedPayloadReplaced() {
		intent.Release()
		t.Fatal("expected TrustedPayloadReplaced() == false after RestoreTrustedPayload")
	}
	if _, err := intent.ReplaceTrustedPayloadAndPrecomputeCRC(repl); err != nil {
		intent.Release()
		t.Fatalf("second ReplaceTrustedPayloadAndPrecomputeCRC: %v", err)
	}
	if !intent.TrustedPayloadReplaced() {
		intent.Release()
		t.Fatal("expected TrustedPayloadReplaced() == true after second replace")
	}
	intent.Release()
	if intent.TrustedPayloadReplaced() {
		t.Fatal("expected TrustedPayloadReplaced() == false after Release()")
	}
}

func TestCompositeWALPayloadBufSurvivesGC(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, dir)
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold = 1 << 30
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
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
	for _, name := range []string{"w39_gc_a", "w39_gc_b"} {
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    name,
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection(%s): %v", name, err)
		}
	}

	commitOnce := func(round int) *byte {
		tx, err := mgr.nativeJSON.beginPooled("w39_gc_a", "w39_gc_b")
		if err != nil {
			t.Fatalf("beginPooled(%d): %v", round, err)
		}
		if err := tx.InsertBatchInto("w39_gc_a",
			[][]byte{[]byte(fmt.Sprintf("a-%04d", round))},
			[][]byte{[]byte(fmt.Sprintf(`{"n":%d,"pad":"%032d"}`, round, round))},
		); err != nil {
			_ = tx.releasePooled()
			t.Fatalf("insert a(%d): %v", round, err)
		}
		if err := tx.InsertBatchInto("w39_gc_b",
			[][]byte{[]byte(fmt.Sprintf("b-%04d", round))},
			[][]byte{[]byte(fmt.Sprintf(`{"n":%d,"pad":"%032d"}`, round, round))},
		); err != nil {
			_ = tx.releasePooled()
			t.Fatalf("insert b(%d): %v", round, err)
		}
		if err := tx.Commit(); err != nil {
			_ = tx.releasePooled()
			t.Fatalf("commit(%d): %v", round, err)
		}
		if got := tx.CommittedWaveRebasedCount(); got != 0 {
			_ = tx.releasePooled()
			t.Fatalf("commit(%d): CommittedWaveRebasedCount()=%d, want 0", round, got)
		}
		var ptr *byte
		if cap(tx.compositeWALPayloadBuf) > 0 {
			ptr = &tx.compositeWALPayloadBuf[:1][0]
		}
		if err := tx.releasePooled(); err != nil {
			t.Fatalf("releasePooled(%d): %v", round, err)
		}
		return ptr
	}

	if ((*NativeJSONTxn)(nil)).CommittedWaveRebasedCount() != 0 {
		t.Fatal("expected nil NativeJSONTxn CommittedWaveRebasedCount() == 0")
	}
	p1 := commitOnce(1)
	if p1 == nil {
		t.Fatal("expected non-nil compositeWALPayloadBuf after commit 1")
	}
	runtime.GC()
	runtime.GC()
	p2 := commitOnce(2)
	if p2 != p1 {
		t.Fatalf("expected compositeWALPayloadBuf backing pointer to survive GC: p1=%p p2=%p", p1, p2)
	}
}

func TestStageWaveRebasedIntentIntoSetsWaveRebasedCount(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, dir)
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold = 1 << 30
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = owner.Close() }()
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}

	for _, count := range []int{1, 2} {
		t.Run(fmt.Sprintf("count_%d", count), func(t *testing.T) {
			grp := &nativeJSONLogicalGroup{
				count:    count,
				custody:  &nativeMutationCustody{},
				bindings: make([]nativeJSONTxnBinding, count),
				rebase: &nativeJSONWaveRebasePlan{
					entries: make([]nativeWaveRebaseEntry, count),
				},
			}
			members := make([]commitlog.CompositeMutationMember, count)
			for i := 0; i < count; i++ {
				id := []byte(fmt.Sprintf("k-%d", i+1))
				doc := []byte(fmt.Sprintf(`{"v":%d}`, i+1))
				grp.bindings[i] = nativeJSONTxnBinding{
					name:        fmt.Sprintf("c_%d", i+1),
					incarnation: uint64(i + 1),
					plan: &nativeJSONLogicalInsert{
						mutations: []memtable.COWMutation{{Key: id, Value: doc, Flags: node.FlagInline}},
					},
				}
				grp.rebase.entries[i] = nativeWaveRebaseEntry{
					incarnation: uint64(i + 1),
					key:         id,
					stagedDoc:   doc,
				}
				mp, mErr := commitlog.EncodeCollectionUpdateBatchByIDPayloadTo(nil, grp.bindings[i].name, []commitlog.CollectionDocument{{ID: id, Document: doc}})
				if mErr != nil {
					t.Fatalf("encode member %d: %v", i, mErr)
				}
				members[i] = commitlog.CompositeMutationMember{
					Kind:          commitlog.CommandKindCollectionUpdateBatchByID,
					Incarnation:   uint64(i + 1),
					PayloadFormat: commitlog.PayloadFormatCollectionUpdateBatchByIDV1,
					Payload:       mp,
				}
				grp.rebase.origMembersBuf[i] = members[i]
				grp.rebase.bindingsBuf[i] = nativeWaveRebaseBindingMeta{hasRebase: true}
			}
			grp.rebase.origMembers = grp.rebase.origMembersBuf[:count]
			grp.rebase.bindings = grp.rebase.bindingsBuf[:count]
			var (
				kind    commitlog.CommandKind
				fmtCode commitlog.PayloadFormat
				payload []byte
			)
			if count == 1 {
				kind = commitlog.CommandKindCollectionUpdateBatchByID
				fmtCode = commitlog.PayloadFormatCollectionUpdateBatchByIDV1
				payload, err = commitlog.EncodeCollectionUpdateBatchByIDPayloadTo(nil, grp.bindings[0].name, []commitlog.CollectionDocument{{ID: []byte("k-1"), Document: []byte(`{"v":1}`)}})
			} else {
				kind = commitlog.CommandKindCompositeMutation
				fmtCode = commitlog.PayloadFormatCompositeMutationV1
				payload, err = commitlog.EncodeCompositeMutationPayloadTrustedTo(nil, members)
			}
			if err != nil {
				t.Fatalf("encode initial payload: %v", err)
			}
			intent, err := backend.NewPooledTrustedCommandWALIntent(kind, commitlog.CommandScopeSystem, fmtCode, payload)
			if err != nil {
				t.Fatalf("NewPooledTrustedCommandWALIntent: %v", err)
			}
			defer intent.Release()

			reb := make([]backenddb.NativeWaveRebasedDoc, count)
			for i := 0; i < count; i++ {
				reb[i] = backenddb.NativeWaveRebasedDoc{
					Incarnation: uint64(i + 1),
					Key:         []byte(fmt.Sprintf("k-%d", i+1)),
					Doc:         []byte(fmt.Sprintf(`{"v":%d}`, (i+1)*10)),
				}
			}
			bk, changed, dst, err := grp.StageWaveRebasedIntentInto(intent, reb, nil)
			if err != nil || !changed {
				t.Fatalf("StageWaveRebasedIntentInto: changed=%v err=%v", changed, err)
			}
			if got := grp.waveRebasedCount.Load(); got != uint32(count) {
				t.Fatalf("waveRebasedCount=%d, want %d", got, count)
			}
			if !intent.TrustedPayloadReplaced() {
				t.Fatal("expected intent.TrustedPayloadReplaced() == true")
			}
			intent.RestoreTrustedPayload(bk)

			// Calling again with non-matching doc must reset waveRebasedCount to 0.
			noMatch := []backenddb.NativeWaveRebasedDoc{{Incarnation: 999, Key: []byte("miss"), Doc: []byte(`{"v":0}`)}}
			if _, changed2, _, err2 := grp.StageWaveRebasedIntentInto(intent, noMatch, dst[:0]); err2 != nil || changed2 {
				t.Fatalf("no-match call: changed=%v err=%v", changed2, err2)
			}
			if got := grp.waveRebasedCount.Load(); got != 0 {
				t.Fatalf("waveRebasedCount after no-match=%d, want 0", got)
			}
		})
	}
}
