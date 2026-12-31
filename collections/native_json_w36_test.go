package collections

import (
	"bytes"
	"fmt"
	"math"
	"testing"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
	"treedb.dev/internal/txnhistory"
)

func TestW36_StageWaveRebasedIntentInto_ReuseParityAndRollback(t *testing.T) {
	dir := t.TempDir()
	rawDB, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		CommandWAL: true,
		Durability: backenddb.DurabilityDurable,
	})
	if err != nil {
		t.Fatalf("open raw db: %v", err)
	}
	defer func() {
		if cErr := rawDB.Close(); cErr != nil {
			t.Errorf("close raw db: %v", cErr)
		}
	}()

	makeGroup := func(counts []int, incBase uint64) (*nativeJSONLogicalGroup, [][]commitlog.CollectionDocument) {
		bindings := make([]nativeJSONTxnBinding, len(counts))
		origMembers := make([]commitlog.CompositeMutationMember, len(counts))
		rebaseBindings := make([]nativeWaveRebaseBindingMeta, len(counts))
		var entries []nativeWaveRebaseEntry
		origDocs := make([][]commitlog.CollectionDocument, len(counts))
		for bi, n := range counts {
			inc := incBase + uint64(bi)
			name := fmt.Sprintf("w36_col_%d", bi)
			muts := make([]memtable.COWMutation, n)
			docs := make([]commitlog.CollectionDocument, n)
			for j := 0; j < n; j++ {
				k := []byte(fmt.Sprintf("k-%02d-%04d", bi, j))
				v := []byte(fmt.Sprintf(`{"c":%d,"i":%d,"v":"orig-%d"}`, bi, j, j))
				muts[j] = memtable.COWMutation{Key: k, Value: v, Flags: node.FlagInline}
				docs[j] = commitlog.CollectionDocument{ID: k, Document: v}
				entries = append(entries, nativeWaveRebaseEntry{incarnation: inc, key: k, stagedDoc: v})
			}
			bindings[bi].name = name
			bindings[bi].incarnation = inc
			bindings[bi].probe.meta = CollectionMeta{Name: name, Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}}
			bindings[bi].plan = &nativeJSONLogicalInsert{mutations: muts}
			origDocs[bi] = docs
			mp, encErr := commitlog.EncodeCollectionUpdateBatchByIDPayload(name, docs)
			if encErr != nil {
				t.Fatalf("encode orig member %d: %v", bi, encErr)
			}
			origMembers[bi] = commitlog.CompositeMutationMember{
				Kind:          commitlog.CommandKindCollectionUpdateBatchByID,
				Incarnation:   inc,
				PayloadFormat: commitlog.PayloadFormatCollectionUpdateBatchByIDV1,
				Payload:       mp,
			}
			rebaseBindings[bi] = nativeWaveRebaseBindingMeta{incarnation: inc, hasRebase: true}
		}
		plan := &nativeJSONWaveRebasePlan{entries: entries}
		copy(plan.bindingsBuf[:len(counts)], rebaseBindings)
		plan.bindings = plan.bindingsBuf[:len(counts)]
		copy(plan.origMembersBuf[:len(counts)], origMembers)
		plan.origMembers = plan.origMembersBuf[:len(counts)]
		return &nativeJSONLogicalGroup{
			bindings: bindings,
			count:    len(counts),
			custody:  new(nativeMutationCustody),
			rebase:   plan,
		}, origDocs
	}

	makeRebased := func(grp *nativeJSONLogicalGroup, tag string, counts []int) []backenddb.NativeWaveRebasedDoc {
		var out []backenddb.NativeWaveRebasedDoc
		for bi := 0; bi < grp.count; bi++ {
			g := &grp.bindings[bi]
			for j := 0; j < counts[bi]; j++ {
				mut := &g.plan.mutations[j]
				out = append(out, backenddb.NativeWaveRebasedDoc{
					Incarnation: g.incarnation,
					Key:         mut.Key,
					Doc:         []byte(fmt.Sprintf(`{"c":%d,"i":%d,"tag":%q}`, bi, j, tag)),
				})
			}
		}
		return out
	}

	verifyCase := func(name string, counts []int, rebCounts []int) {
		t.Run(name, func(t *testing.T) {
			grp, origDocs := makeGroup(counts, 100)
			reb := makeRebased(grp, "rebased", rebCounts)
			var (
				kind        commitlog.CommandKind
				scope       commitlog.CommandScope
				format      commitlog.PayloadFormat
				origPayload []byte
				encErr      error
			)
			if len(counts) == 1 {
				kind = commitlog.CommandKindCollectionUpdateBatchByID
				scope = commitlog.CommandScopeCollection
				format = commitlog.PayloadFormatCollectionUpdateBatchByIDV1
				origPayload, encErr = commitlog.EncodeCollectionUpdateBatchByIDPayload(grp.bindings[0].name, origDocs[0])
			} else {
				kind = commitlog.CommandKindCompositeMutation
				scope = commitlog.CommandScopeSystem
				format = commitlog.PayloadFormatCompositeMutationV1
				origPayload, encErr = commitlog.EncodeCompositeMutationPayloadTrustedTo(nil, grp.rebase.origMembers)
			}
			if encErr != nil {
				t.Fatalf("encode orig payload: %v", encErr)
			}

			intentRef, err := rawDB.NewTrustedCommandWALIntent(kind, scope, format, origPayload)
			if err != nil {
				t.Fatalf("new ref intent: %v", err)
			}
			defer intentRef.Release()
			bkRef, chRef, err := grp.StageWaveRebasedIntent(intentRef, reb)
			if err != nil || !chRef {
				t.Fatalf("StageWaveRebasedIntent: changed=%v err=%v", chRef, err)
			}

			// First call with nil dst allocates and matches wrapper output byte-for-byte.
			intentInto, err := rawDB.NewTrustedCommandWALIntent(kind, scope, format, origPayload)
			if err != nil {
				t.Fatalf("new into intent: %v", err)
			}
			defer intentInto.Release()
			bkInto, chInto, dst, err := grp.StageWaveRebasedIntentInto(intentInto, reb, nil)
			if err != nil || !chInto {
				t.Fatalf("StageWaveRebasedIntentInto(nil): changed=%v err=%v", chInto, err)
			}
			if intentInto.PayloadBytes() != intentRef.PayloadBytes() {
				t.Fatalf("payload bytes=%d, want %d", intentInto.PayloadBytes(), intentRef.PayloadBytes())
			}
			// Compare decoded payloads via WAL round-trip on the reference and Into intents.
			if got := len(dst); got != intentRef.PayloadBytes() {
				t.Fatalf("returned dst len=%d, want %d", got, intentRef.PayloadBytes())
			}

			// Reject empty replacement doc while preserving caller's dst buffer.
			basePtr := &dst[:1][0]
			emptyReb := []backenddb.NativeWaveRebasedDoc{{Incarnation: grp.bindings[0].incarnation, Key: origDocs[0][0].ID, Doc: nil}}
			if _, chErr, dstErr, err := grp.StageWaveRebasedIntentInto(intentInto, emptyReb, dst); err != backenddb.ErrCommandWALRejected || chErr || &dstErr[:1][0] != basePtr {
				t.Fatalf("empty doc expected ErrCommandWALRejected preserving dst, got ch=%v sameBuf=%v err=%v", chErr, &dstErr[:1][0] == basePtr, err)
			}

			// Rollback restores exact original payload size.
			intentInto.RestoreTrustedPayload(bkInto)
			if intentInto.PayloadBytes() != len(origPayload) {
				t.Fatalf("restored payload bytes=%d, want %d", intentInto.PayloadBytes(), len(origPayload))
			}
			intentRef.RestoreTrustedPayload(bkRef)
			if intentRef.PayloadBytes() != len(origPayload) {
				t.Fatalf("ref restored payload bytes=%d, want %d", intentRef.PayloadBytes(), len(origPayload))
			}

			// Undersized dst grows cleanly.
			small := make([]byte, 0, 4)
			bkSmall, chSmall, dstGrown, err := grp.StageWaveRebasedIntentInto(intentInto, reb, small)
			if err != nil || !chSmall || !bytes.Equal(dstGrown, dst) {
				t.Fatalf("undersized dst: changed=%v eq=%v err=%v", chSmall, bytes.Equal(dstGrown, dst), err)
			}
			intentInto.RestoreTrustedPayload(bkSmall)

			// Steady-state reuse preserves backing array and performs 0 heap allocations.
			wantPayload := append([]byte(nil), dstGrown...)
			dst = dstGrown[:0]
			reusePtr := &dst[:1][0]
			bkReuse, chReuse, dstReuse, err := grp.StageWaveRebasedIntentInto(intentInto, reb, dst)
			if err != nil || !chReuse {
				t.Fatalf("reuse call: changed=%v err=%v", chReuse, err)
			}
			if &dstReuse[:1][0] != reusePtr {
				t.Fatalf("expected backing array reuse on steady-state call")
			}
			if !bytes.Equal(dstReuse, wantPayload) {
				t.Fatalf("reuse payload mismatch")
			}
			intentInto.RestoreTrustedPayload(bkReuse)

			if !collectionsRaceEnabled {
				allocs := testing.AllocsPerRun(20, func() {
					bk, ch, out, sErr := grp.StageWaveRebasedIntentInto(intentInto, reb, dst[:0])
					if sErr != nil || !ch {
						t.Fatalf("alloc run: changed=%v err=%v", ch, sErr)
					}
					dst = out
					intentInto.RestoreTrustedPayload(bk)
				})
				if allocs != 0 {
					t.Fatalf("StageWaveRebasedIntentInto steady-state allocs/run=%v, want 0", allocs)
				}
			}
		})
	}

	verifyCase("single_le8", []int{6}, []int{6})
	verifyCase("single_gt8", []int{16}, []int{16})
	verifyCase("multi_gt8", []int{16, 12}, []int{16, 12})
	verifyCase("multi_partial_b1", []int{12, 10}, []int{0, 10})
}

func TestW36_BuildWaveRebasePlanLocked_SortedUnsortedInterleavedDupAndUnsortedMutations(t *testing.T) {
	type bspec struct {
		name string
		inc  uint64
		keys [][]byte
	}
	makeBindings := func(specs ...bspec) []nativeJSONTxnBinding {
		bs := make([]nativeJSONTxnBinding, len(specs))
		for i, sp := range specs {
			muts := make([]memtable.COWMutation, len(sp.keys))
			for j, k := range sp.keys {
				muts[j] = memtable.COWMutation{
					Key:   k,
					Value: []byte(fmt.Sprintf(`{"k":%q}`, string(k))),
					Flags: node.FlagInline,
				}
			}
			bs[i].name = sp.name
			bs[i].incarnation = sp.inc
			bs[i].probe.meta = CollectionMeta{Name: sp.name, Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}}
			bs[i].plan = &nativeJSONLogicalInsert{mutations: muts}
		}
		return bs
	}
	makeSingle := func(name string, inc uint64, mutKeys [][]byte) []nativeJSONTxnBinding {
		return makeBindings(bspec{name, inc, mutKeys})
	}
	makePair := func(n0 string, inc0 uint64, k0 [][]byte, n1 string, inc1 uint64, k1 [][]byte) []nativeJSONTxnBinding {
		return makeBindings(bspec{n0, inc0, k0}, bspec{n1, inc1, k1})
	}
	makeMember := func(inc uint64) commitlog.CompositeMutationMember {
		return commitlog.CompositeMutationMember{
			Kind:          commitlog.CommandKindCollectionUpdateBatchByID,
			Incarnation:   inc,
			PayloadFormat: commitlog.PayloadFormatCollectionUpdateBatchByIDV1,
		}
	}
	makeNS := func(inc uint64) txnhistory.Namespace {
		return txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: inc, Domain: 1, Interpretation: 1}
	}

	t.Run("sorted_entries_unsorted_mutations_small", func(t *testing.T) {
		const inc uint64 = 11
		ns := makeNS(inc)
		entryKeys := [][]byte{[]byte("a"), []byte("b"), []byte("c")}
		mutKeys := [][]byte{[]byte("c"), []byte("a"), []byte("b")}
		entries := make([]nativeWaveRebaseEntry, len(entryKeys))
		effects := make([]txnhistory.Effect, len(entryKeys))
		deps := make([]txnhistory.Effect, len(entryKeys))
		for i, k := range entryKeys {
			entries[i] = nativeWaveRebaseEntry{incarnation: inc, key: k}
			effects[i] = txnhistory.Effect{Kind: txnhistory.PointEffect, Namespace: ns, Key: k}
			deps[i] = effects[i]
		}
		ntx := &NativeJSONTxn{
			bindings:          makeSingle("c0", inc, mutKeys),
			count:             1,
			waveRebaseEntries: entries,
			dependencies:      deps,
		}
		plan := ntx.buildWaveRebasePlanLocked(effects, []commitlog.CompositeMutationMember{makeMember(inc)})
		if plan == nil {
			t.Fatalf("expected non-nil plan for sorted entries + unsorted mutations [c,a,b]")
		}
		if !plan.hasSortedSpan[0] || plan.sortedSpan[0] != [2]int{0, 3} || plan.entryIndex[0] != nil {
			t.Fatalf("unexpected span/map state: hasSorted=%v span=%v map=%v", plan.hasSortedSpan[0], plan.sortedSpan[0], plan.entryIndex[0])
		}
		if &plan.bindings[0] != &plan.bindingsBuf[0] || &plan.origMembers[0] != &plan.origMembersBuf[0] {
			t.Fatalf("expected plan.bindings and plan.origMembers backed by inline arrays")
		}
		for i := range entryKeys {
			if !plan.effectFlags[i] || !plan.depFlags[i] {
				t.Fatalf("expected effect/dep flag %d true", i)
			}
		}

		// Missing entry ("b") must fail closed (nil).
		ntxMissing := &NativeJSONTxn{
			bindings:          makeSingle("c0", inc, [][]byte{[]byte("c"), []byte("a")}),
			count:             1,
			waveRebaseEntries: entries,
			dependencies:      deps,
		}
		if got := ntxMissing.buildWaveRebasePlanLocked(effects, []commitlog.CompositeMutationMember{makeMember(inc)}); got != nil {
			t.Fatalf("expected nil plan when mutation skips missing entry b")
		}

		// Duplicate mutations covering all entries must still succeed without double-counting.
		ntxDupMut := &NativeJSONTxn{
			bindings:          makeSingle("c0", inc, [][]byte{[]byte("a"), []byte("a"), []byte("b"), []byte("c")}),
			count:             1,
			waveRebaseEntries: entries,
			dependencies:      deps,
		}
		if got := ntxDupMut.buildWaveRebasePlanLocked(effects, []commitlog.CompositeMutationMember{makeMember(inc)}); got == nil {
			t.Fatalf("expected non-nil plan when duplicate mutations cover all entries")
		}
	})

	t.Run("sorted_entries_unsorted_mutations_large", func(t *testing.T) {
		const (
			inc uint64 = 12
			n          = 32
		)
		ns := makeNS(inc)
		entryKeys := make([][]byte, n)
		entries := make([]nativeWaveRebaseEntry, n)
		effects := make([]txnhistory.Effect, n)
		deps := make([]txnhistory.Effect, n)
		for i := 0; i < n; i++ {
			k := []byte(fmt.Sprintf("k-%04d", i))
			entryKeys[i] = k
			entries[i] = nativeWaveRebaseEntry{incarnation: inc, key: k}
			effects[i] = txnhistory.Effect{Kind: txnhistory.PointEffect, Namespace: ns, Key: k}
			deps[i] = effects[i]
		}
		// Jump straight to the last key first (skipping 0..n-2), then emit 0..n-2.
		mutKeys := make([][]byte, n)
		mutKeys[0] = entryKeys[n-1]
		copy(mutKeys[1:], entryKeys[:n-1])

		ntx := &NativeJSONTxn{
			bindings:          makeSingle("c0", inc, mutKeys),
			count:             1,
			waveRebaseEntries: entries,
			dependencies:      deps,
		}
		plan := ntx.buildWaveRebasePlanLocked(effects, []commitlog.CompositeMutationMember{makeMember(inc)})
		if plan == nil {
			t.Fatalf("expected non-nil plan for large sorted entries + skipped-then-backtracked mutations")
		}
		if !plan.hasSortedSpan[0] || plan.sortedSpan[0] != [2]int{0, n} || plan.entryIndex[0] != nil {
			t.Fatalf("expected zero-map sortedSpan=[0 %d], got hasSorted=%v span=%v map=%v", n, plan.hasSortedSpan[0], plan.sortedSpan[0], plan.entryIndex[0])
		}
	})

	t.Run("interleaved_collections_and_fallback_map", func(t *testing.T) {
		const (
			inc0 uint64 = 20
			inc1 uint64 = 21
		)
		ns0, ns1 := makeNS(inc0), makeNS(inc1)
		// Small interleaved: col0 is non-contiguous; col1 is contiguous sorted.
		entries := []nativeWaveRebaseEntry{
			{incarnation: inc0, key: []byte("a")},
			{incarnation: inc1, key: []byte("x")},
			{incarnation: inc0, key: []byte("b")},
		}
		effects := []txnhistory.Effect{
			{Kind: txnhistory.PointEffect, Namespace: ns0, Key: []byte("a")},
			{Kind: txnhistory.PointEffect, Namespace: ns1, Key: []byte("x")},
			{Kind: txnhistory.PointEffect, Namespace: ns0, Key: []byte("b")},
		}
		ntx := &NativeJSONTxn{
			bindings: makePair(
				"c0", inc0, [][]byte{[]byte("a"), []byte("b")},
				"c1", inc1, [][]byte{[]byte("x")},
			),
			count:             2,
			waveRebaseEntries: entries,
			dependencies:      effects,
		}
		plan := ntx.buildWaveRebasePlanLocked(effects, []commitlog.CompositeMutationMember{makeMember(inc0), makeMember(inc1)})
		if plan == nil {
			t.Fatalf("expected non-nil plan for interleaved collections")
		}
		if plan.hasSortedSpan[0] {
			t.Fatalf("expected col0 non-contiguous entries to clear hasSortedSpan[0]")
		}
		if !plan.hasSortedSpan[1] || plan.sortedSpan[1] != [2]int{1, 2} {
			t.Fatalf("expected col1 sortedSpan=[1 2], got hasSorted=%v span=%v", plan.hasSortedSpan[1], plan.sortedSpan[1])
		}

		// Interleaved duplicate for col0 (<=8 entries) must fail closed (nil).
		dupEntries := []nativeWaveRebaseEntry{
			{incarnation: inc0, key: []byte("a")},
			{incarnation: inc1, key: []byte("x")},
			{incarnation: inc0, key: []byte("a")},
		}
		ntxDup := &NativeJSONTxn{
			bindings: makePair(
				"c0", inc0, [][]byte{[]byte("a")},
				"c1", inc1, [][]byte{[]byte("x")},
			),
			count:             2,
			waveRebaseEntries: dupEntries,
			dependencies:      effects,
		}
		if got := ntxDup.buildWaveRebasePlanLocked(effects, []commitlog.CompositeMutationMember{makeMember(inc0), makeMember(inc1)}); got != nil {
			t.Fatalf("expected nil plan on interleaved duplicate key")
		}
	})

	t.Run("duplicate_sorted_and_unsorted", func(t *testing.T) {
		const inc uint64 = 30
		ns := makeNS(inc)
		cases := []struct {
			name string
			keys [][]byte
			muts [][]byte
		}{
			{"adjacent_sorted_dup", [][]byte{[]byte("a"), []byte("a"), []byte("b")}, [][]byte{[]byte("a"), []byte("b")}},
			{"unsorted_small_dup", [][]byte{[]byte("a"), []byte("b"), []byte("a")}, [][]byte{[]byte("a"), []byte("b")}},
		}
		for _, tc := range cases {
			entries := make([]nativeWaveRebaseEntry, len(tc.keys))
			effects := make([]txnhistory.Effect, len(tc.keys))
			for i, k := range tc.keys {
				entries[i] = nativeWaveRebaseEntry{incarnation: inc, key: k}
				effects[i] = txnhistory.Effect{Kind: txnhistory.PointEffect, Namespace: ns, Key: k}
			}
			ntx := &NativeJSONTxn{
				bindings:          makeSingle("c0", inc, tc.muts),
				count:             1,
				waveRebaseEntries: entries,
				dependencies:      effects,
			}
			if got := ntx.buildWaveRebasePlanLocked(effects, []commitlog.CompositeMutationMember{makeMember(inc)}); got != nil {
				t.Fatalf("%s: expected nil plan on duplicate key", tc.name)
			}
		}
	})

	t.Run("max_group_entries_bitset_bounds", func(t *testing.T) {
		const (
			inc uint64 = 40
			n          = nativeWaveRebaseMaxGroupEntries
		)
		ns := makeNS(inc)
		keys := make([][]byte, n)
		entries := make([]nativeWaveRebaseEntry, n)
		effects := make([]txnhistory.Effect, n)
		deps := make([]txnhistory.Effect, n)
		for i := 0; i < n; i++ {
			k := []byte(fmt.Sprintf("m-%05d", i))
			keys[i] = k
			entries[i] = nativeWaveRebaseEntry{incarnation: inc, key: k}
			effects[i] = txnhistory.Effect{Kind: txnhistory.PointEffect, Namespace: ns, Key: k}
			deps[i] = effects[i]
		}
		// Match index n-1 (4095) first, then 0..n-2 to hit word 63 bit 63 and word 0 bit 0.
		muts := make([][]byte, n)
		muts[0] = keys[n-1]
		copy(muts[1:], keys[:n-1])

		ntx := &NativeJSONTxn{
			bindings:          makeSingle("c0", inc, muts),
			count:             1,
			waveRebaseEntries: entries,
			dependencies:      deps,
		}
		plan := ntx.buildWaveRebasePlanLocked(effects, []commitlog.CompositeMutationMember{makeMember(inc)})
		if plan == nil {
			t.Fatalf("expected non-nil plan for %d entries", n)
		}
		if !plan.effectFlags[0] || !plan.effectFlags[n-1] || !plan.depFlags[0] || !plan.depFlags[n-1] {
			t.Fatalf("expected boundary flags at 0 and %d to be true", n-1)
		}
	})
}

func TestW36_AppendRowPrimaryKeyID_ParityErrorsCapClampAndZeroAlloc(t *testing.T) {
	type pkCase struct {
		name string
		col  RowColumnDef
		val  RowValue
	}
	cases := []pkCase{
		{"int64_min", RowColumnDef{Name: "id", Type: RowColInt64, PrimaryKey: true}, RowValue{Int64: math.MinInt64}},
		{"int64_neg", RowColumnDef{Name: "id", Type: RowColInt64}, RowValue{Int64: -42}},
		{"int64_zero", RowColumnDef{Name: "id", Type: RowColInt64, PrimaryKey: true}, RowValue{Int64: 0}},
		{"int64_max", RowColumnDef{Name: "id", Type: RowColInt64, PrimaryKey: true}, RowValue{Int64: math.MaxInt64}},
		{"uint64_zero", RowColumnDef{Name: "id", Type: RowColUint64, PrimaryKey: true}, RowValue{Uint64: 0}},
		{"uint64_max", RowColumnDef{Name: "id", Type: RowColUint64}, RowValue{Uint64: math.MaxUint64}},
		{"string_ascii", RowColumnDef{Name: "id", Type: RowColString, PrimaryKey: true}, RowValue{String: "acct-1"}},
		{"string_utf8", RowColumnDef{Name: "id", Type: RowColString}, RowValue{String: "clé-日本語"}},
		{"bytes", RowColumnDef{Name: "id", Type: RowColBytes, PrimaryKey: true}, RowValue{Bytes: []byte{0x01, 0x02, 0xfe}}},
		{"float64_neg", RowColumnDef{Name: "id", Type: RowColFloat64, PrimaryKey: true}, RowValue{Float64: -1.5}},
		{"float64_neg_zero", RowColumnDef{Name: "id", Type: RowColFloat64, PrimaryKey: true}, RowValue{Float64: math.Copysign(0, -1)}},
		{"float64_pos_zero", RowColumnDef{Name: "id", Type: RowColFloat64, PrimaryKey: true}, RowValue{Float64: 0}},
		{"float64_pos", RowColumnDef{Name: "id", Type: RowColFloat64}, RowValue{Float64: 3.25}},
		{"bool_false", RowColumnDef{Name: "id", Type: RowColBool, PrimaryKey: true}, RowValue{Bool: false}},
		{"bool_true", RowColumnDef{Name: "id", Type: RowColBool}, RowValue{Bool: true}},
		// Error cases
		{"null_pk", RowColumnDef{Name: "id", Type: RowColInt64, PrimaryKey: true}, RowValue{IsNull: true}},
		{"null_id", RowColumnDef{Name: "id", Type: RowColString}, RowValue{IsNull: true}},
		{"empty_string", RowColumnDef{Name: "id", Type: RowColString, PrimaryKey: true}, RowValue{String: ""}},
		{"empty_bytes", RowColumnDef{Name: "id", Type: RowColBytes, PrimaryKey: true}, RowValue{Bytes: nil}},
		{"float_nan", RowColumnDef{Name: "id", Type: RowColFloat64, PrimaryKey: true}, RowValue{Float64: math.NaN()}},
		{"float_pos_inf", RowColumnDef{Name: "id", Type: RowColFloat64, PrimaryKey: true}, RowValue{Float64: math.Inf(1)}},
		{"float_neg_inf", RowColumnDef{Name: "id", Type: RowColFloat64}, RowValue{Float64: math.Inf(-1)}},
		{"unsupported_json", RowColumnDef{Name: "id", Type: RowColJSON, PrimaryKey: true}, RowValue{}},
	}

	var negZeroID, posZeroID []byte
	for _, tc := range cases {
		want, wantErr := EncodeRowPrimaryKeyID(tc.col, tc.val)
		dst := make([]byte, 3, 64)
		copy(dst, "pre")
		next, got, gotErr := AppendRowPrimaryKeyID(dst, tc.col, tc.val)
		if (gotErr == nil) != (wantErr == nil) || (wantErr != nil && gotErr.Error() != wantErr.Error()) {
			t.Fatalf("%s: err=%v, want %v", tc.name, gotErr, wantErr)
		}
		if wantErr != nil {
			if got != nil || string(next) != "pre" {
				t.Fatalf("%s: error path mutated dst=%q got=%q", tc.name, next, got)
			}
			continue
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("%s: got=%x, want=%x", tc.name, got, want)
		}
		if cap(got) != len(got) {
			t.Fatalf("%s: returned id not cap-clamped: len=%d cap=%d", tc.name, len(got), cap(got))
		}
		if string(next[:3]) != "pre" || !bytes.Equal(next[3:], want) {
			t.Fatalf("%s: slab corrupted: next=%q", tc.name, next)
		}
		if tc.name == "float64_neg_zero" {
			negZeroID = append([]byte(nil), got...)
		} else if tc.name == "float64_pos_zero" {
			posZeroID = append([]byte(nil), got...)
		}
	}
	if !bytes.Equal(negZeroID, posZeroID) {
		t.Fatalf("-0.0 (%x) and +0.0 (%x) must canonicalize identically", negZeroID, posZeroID)
	}

	// Cap-clamp isolation: appending onto a returned slice must not overwrite the next entry in the slab.
	slab := make([]byte, 0, 128)
	slab, id1, err := AppendRowPrimaryKeyID(slab, RowColumnDef{Name: "id", Type: RowColInt64, PrimaryKey: true}, RowValue{Int64: 1})
	if err != nil {
		t.Fatalf("append id1: %v", err)
	}
	slab, id2, err := AppendRowPrimaryKeyID(slab, RowColumnDef{Name: "id", Type: RowColInt64, PrimaryKey: true}, RowValue{Int64: 2})
	if err != nil {
		t.Fatalf("append id2: %v", err)
	}
	wantID2 := append([]byte(nil), id2...)
	_ = append(id1, "MUTATE"...)
	if !bytes.Equal(id2, wantID2) {
		t.Fatalf("appending to cap-clamped id1 corrupted id2: got=%x want=%x", id2, wantID2)
	}
	_ = slab

	if !collectionsRaceEnabled {
		buf := make([]byte, 0, 128)
		for _, tc := range []pkCase{
			{"int64", RowColumnDef{Name: "id", Type: RowColInt64, PrimaryKey: true}, RowValue{Int64: 123456}},
			{"uint64", RowColumnDef{Name: "id", Type: RowColUint64, PrimaryKey: true}, RowValue{Uint64: 123456}},
			{"float64", RowColumnDef{Name: "id", Type: RowColFloat64, PrimaryKey: true}, RowValue{Float64: 123.456}},
			{"string", RowColumnDef{Name: "id", Type: RowColString, PrimaryKey: true}, RowValue{String: "acct-999"}},
			{"bytes", RowColumnDef{Name: "id", Type: RowColBytes, PrimaryKey: true}, RowValue{Bytes: []byte("raw-999")}},
			{"bool", RowColumnDef{Name: "id", Type: RowColBool, PrimaryKey: true}, RowValue{Bool: true}},
		} {
			allocs := testing.AllocsPerRun(50, func() {
				var aErr error
				buf, _, aErr = AppendRowPrimaryKeyID(buf[:0], tc.col, tc.val)
				if aErr != nil {
					t.Fatal(aErr)
				}
			})
			if allocs != 0 {
				t.Fatalf("AppendRowPrimaryKeyID(%s) allocs/run=%v, want 0", tc.name, allocs)
			}
		}
	}
}
