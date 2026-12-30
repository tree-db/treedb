package query_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/query"
)

func TestLookupSpec_RawDocAsVirtualSlotSupportsDottedProjection(t *testing.T) {
	ctx := context.Background()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
	mgr := collections.NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	for _, name := range []string{"left_raw_proj", "right_raw_proj"} {
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    name,
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection(%s): %v", name, err)
		}
	}
	lCol, _ := mgr.OpenCollection("left_raw_proj")
	rCol, _ := mgr.OpenCollection("right_raw_proj")
	if _, err := lCol.Insert([]byte("l1"), []byte(`{"id":1,"raw":{"x":"from_primary"}}`)); err != nil {
		t.Fatalf("insert left: %v", err)
	}
	if _, err := rCol.Insert([]byte("store_r1"), []byte(`{"id":1,"x":"from_foreign_raw"}`)); err != nil {
		t.Fatalf("insert right: %v", err)
	}

	plan := query.QueryPlan{
		CollectionName: "left_raw_proj",
		Lookup: &query.LookupSpec{
			ForeignCollection: "right_raw_proj",
			LocalField:        "id",
			ForeignField:      "id",
			As:                "r",
			RawDocAs:          "raw",
			JoinKind:          query.JoinInner,
		},
		PostProject: []query.NamedExpr{
			{Name: "raw_x", Expr: query.Field("raw.x")},
			{Name: "raw_id", Expr: query.Field("raw._id")},
			{Name: "r_id", Expr: query.Field("r._id")},
		},
	}
	cp, err := query.Compile(lCol, mgr, plan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	res, err := cp.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if len(res.Rows) != 1 {
		t.Fatalf("rows=%d want 1", len(res.Rows))
	}
	gotRawX := res.Rows[0].Values[0]
	gotRawID := res.Rows[0].Values[1]
	gotRID := res.Rows[0].Values[2]
	if gotRawX.Kind != query.KindString || gotRawX.AsString() != "from_foreign_raw" {
		t.Fatalf("raw.x = %v, want from_foreign_raw", gotRawX)
	}
	if !gotRawID.IsNullOrMissing() {
		t.Fatalf("raw._id = %v, want NULL/missing (must not leak synthetic storage ID)", gotRawID)
	}
	if gotRID.Kind != query.KindString || gotRID.AsString() != "store_r1" {
		t.Fatalf("r._id = %v, want store_r1", gotRID)
	}
}

func TestLookupSpec_RawDocAsValidationAndIndexedForeignFields(t *testing.T) {
	ctx := context.Background()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
	mgr := collections.NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	for _, name := range []string{"left_ff", "right_ff"} {
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    name,
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection(%s): %v", name, err)
		}
	}
	lCol, _ := mgr.OpenCollection("left_ff")
	rCol, _ := mgr.OpenCollection("right_ff")
	if _, err := lCol.Insert([]byte("l1"), []byte(`{"k":7}`)); err != nil {
		t.Fatalf("insert left: %v", err)
	}
	if _, err := rCol.Insert([]byte("store_r7"), []byte(`{"k":7,"name":"alice","secret":"hidden"}`)); err != nil {
		t.Fatalf("insert right: %v", err)
	}

	// 1. Reject RawDocAs == As.
	sameAliasPlan := query.QueryPlan{
		CollectionName: "left_ff",
		Lookup: &query.LookupSpec{
			ForeignCollection: "right_ff",
			LocalField:        "k",
			ForeignField:      "k",
			As:                "r",
			RawDocAs:          "r",
			JoinKind:          query.JoinInner,
		},
	}
	if _, err := query.Compile(lCol, mgr, sameAliasPlan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL}); !errors.Is(err, query.ErrUnsupportedPlan) {
		t.Fatalf("Compile(RawDocAs==As) err=%v, want ErrUnsupportedPlan", err)
	}

	// 2. Reject RawDocAs with JoinLeftArray (default JoinKind).
	arrPlan := query.QueryPlan{
		CollectionName: "left_ff",
		Lookup: &query.LookupSpec{
			ForeignCollection: "right_ff",
			LocalField:        "k",
			ForeignField:      "k",
			As:                "r",
			RawDocAs:          "raw",
			JoinKind:          query.JoinLeftArray,
		},
	}
	if _, err := query.Compile(lCol, mgr, arrPlan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL}); !errors.Is(err, query.ErrUnsupportedPlan) {
		t.Fatalf("Compile(RawDocAs with JoinLeftArray) err=%v, want ErrUnsupportedPlan", err)
	}

	// 3. Preserve ForeignFields on As when RawDocAs is set, both without and with a foreign index.
	projPlan := query.QueryPlan{
		CollectionName: "left_ff",
		Lookup: &query.LookupSpec{
			ForeignCollection: "right_ff",
			LocalField:        "k",
			ForeignField:      "k",
			As:                "r",
			RawDocAs:          "raw",
			ForeignFields:     []string{"name"},
			JoinKind:          query.JoinInner,
		},
		PostProject: []query.NamedExpr{
			{Name: "r_name", Expr: query.Field("r.name")},
			{Name: "r_secret", Expr: query.Field("r.secret")},
			{Name: "raw_secret", Expr: query.Field("raw.secret")},
			{Name: "raw_id", Expr: query.Field("raw._id")},
		},
	}
	checkPlan := func(label string) {
		t.Helper()
		cp, err := query.Compile(lCol, mgr, projPlan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if err != nil {
			t.Fatalf("%s Compile: %v", label, err)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("%s Execute: %v", label, err)
		}
		if len(res.Rows) != 1 {
			t.Fatalf("%s rows=%d want 1", label, len(res.Rows))
		}
		v := res.Rows[0].Values
		if v[0].Kind != query.KindString || v[0].AsString() != "alice" {
			t.Fatalf("%s r.name = %v, want alice", label, v[0])
		}
		if !v[1].IsNullOrMissing() {
			t.Fatalf("%s r.secret = %v, want NULL/missing (unrequested ForeignField leaked into As!)", label, v[1])
		}
		if v[2].Kind != query.KindString || v[2].AsString() != "hidden" {
			t.Fatalf("%s raw.secret = %v, want hidden", label, v[2])
		}
		if !v[3].IsNullOrMissing() {
			t.Fatalf("%s raw._id = %v, want NULL/missing", label, v[3])
		}
		if res.Stats.FullDocsMaterialized != 1 {
			t.Fatalf("%s FullDocsMaterialized = %d, want 1", label, res.Stats.FullDocsMaterialized)
		}
	}
	checkPlan("unindexed")
	if _, err := rCol.CreateIndex(collections.IndexDefinition{Name: "idx_k", Field: "k"}); err != nil {
		t.Fatalf("CreateIndex: %v", err)
	}
	checkPlan("indexed")
}

func TestLookupSpec_RawDocFieldsLiteralKeysDecimal128AndEscapedForeignFields(t *testing.T) {
	ctx := context.Background()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
	mgr := collections.NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	// 1. JSON lookup with both literal dotted key "a.b" and nested "a": {"b": ...},
	// plus dollar-prefixed "$p" and whitespace-padded " w ":
	// - RawDocFields must treat each entry as a literal top-level key.
	// - ForeignFields with escaped `a\.b` alongside nested `a.b` must rebuild
	//   distinct literal vs nested keys in the projected foreign object.
	for _, name := range []string{"lit_left_json", "lit_right_json"} {
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    name,
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection(%s): %v", name, err)
		}
	}
	lj, _ := mgr.OpenCollection("lit_left_json")
	rj, _ := mgr.OpenCollection("lit_right_json")
	if _, err := lj.Insert([]byte("l1"), []byte(`{"k":1}`)); err != nil {
		t.Fatalf("insert left json: %v", err)
	}
	if _, err := rj.Insert([]byte("r1"), []byte(`{"k":1,"a.b":"lit_ab","a":{"b":"nested_ab"},"$p":"dollar_val"," w ":"space_val"}`)); err != nil {
		t.Fatalf("insert right json: %v", err)
	}

	jsonPlan := query.QueryPlan{
		CollectionName: "lit_left_json",
		Lookup: &query.LookupSpec{
			ForeignCollection: "lit_right_json",
			LocalField:        "k",
			ForeignField:      "k",
			As:                "r",
			RawDocAs:          "raw",
			ForeignFields:     []string{`a\.b`, `a.b`},
			RawDocFields:      []string{"a.b", "$p", " w "},
			JoinKind:          query.JoinInner,
		},
		PostProject: []query.NamedExpr{
			{Name: "raw_lit", Expr: query.Call("JSON_EXTRACT_KEYS", query.Field("raw"), query.Lit(query.StringValue("a.b")))},
			{Name: "raw_nested", Expr: query.Call("JSON_EXTRACT_KEYS", query.Field("raw"), query.Lit(query.StringValue("a")), query.Lit(query.StringValue("b")))},
			{Name: "raw_dollar", Expr: query.Call("JSON_EXTRACT_KEYS", query.Field("raw"), query.Lit(query.StringValue("$p")))},
			{Name: "raw_space", Expr: query.Call("JSON_EXTRACT_KEYS", query.Field("raw"), query.Lit(query.StringValue(" w ")))},
			{Name: "r_lit", Expr: query.Call("JSON_EXTRACT_KEYS", query.Field("r"), query.Lit(query.StringValue("a.b")))},
			{Name: "r_nested", Expr: query.Call("JSON_EXTRACT_KEYS", query.Field("r"), query.Lit(query.StringValue("a")), query.Lit(query.StringValue("b")))},
		},
	}
	cp, err := query.Compile(lj, mgr, jsonPlan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
	if err != nil {
		t.Fatalf("Compile jsonPlan: %v", err)
	}
	res, err := cp.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute jsonPlan: %v", err)
	}
	if len(res.Rows) != 1 {
		t.Fatalf("jsonPlan rows=%d want 1", len(res.Rows))
	}
	v := res.Rows[0].Values
	if v[0].AsString() != "lit_ab" {
		t.Fatalf("raw['a.b'] = %v, want lit_ab", v[0])
	}
	if !v[1].IsNullOrMissing() {
		t.Fatalf("raw['a']['b'] = %v, want NULL/missing (RawDocFields must not split dotted keys into nested objects)", v[1])
	}
	if v[2].AsString() != "dollar_val" {
		t.Fatalf("raw['$p'] = %v, want dollar_val", v[2])
	}
	if v[3].AsString() != "space_val" {
		t.Fatalf("raw[' w '] = %v, want space_val", v[3])
	}
	if v[4].AsString() != "lit_ab" {
		t.Fatalf("r['a.b'] = %v, want lit_ab", v[4])
	}
	if v[5].AsString() != "nested_ab" {
		t.Fatalf("r['a']['b'] = %v, want nested_ab", v[5])
	}

	// 2. BSON lookup with uint64-range Decimal128 (9223372036854775808):
	// RawDocFields restriction must decode identically to unrestricted RawDocAs.
	for _, name := range []string{"lit_left_bson", "lit_right_bson"} {
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    name,
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection(%s): %v", name, err)
		}
	}
	lb, _ := mgr.OpenCollection("lit_left_bson")
	rb, _ := mgr.OpenCollection("lit_right_bson")
	lbDoc, err := bson.Marshal(bson.D{{Key: "k", Value: int64(1)}})
	if err != nil {
		t.Fatalf("marshal left bson: %v", err)
	}
	decU64, err := bson.ParseDecimal128("9223372036854775808")
	if err != nil {
		t.Fatalf("ParseDecimal128: %v", err)
	}
	rbDoc, err := bson.Marshal(bson.D{
		{Key: "k", Value: int64(1)},
		{Key: "big", Value: decU64},
		{Key: "a.b", Value: "bson_lit_ab"},
		{Key: "a", Value: bson.D{{Key: "b", Value: "bson_nested_ab"}}},
	})
	if err != nil {
		t.Fatalf("marshal right bson: %v", err)
	}
	if _, err := lb.Insert([]byte("lb1"), lbDoc); err != nil {
		t.Fatalf("insert left bson: %v", err)
	}
	if _, err := rb.Insert([]byte("rb1"), rbDoc); err != nil {
		t.Fatalf("insert right bson: %v", err)
	}

	for _, tc := range []struct {
		name         string
		rawDocFields []string
	}{
		{name: "full_RawDocAs", rawDocFields: nil},
		{name: "restricted_RawDocFields", rawDocFields: []string{"big", "a.b"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bPlan := query.QueryPlan{
				CollectionName: "lit_left_bson",
				Lookup: &query.LookupSpec{
					ForeignCollection: "lit_right_bson",
					LocalField:        "k",
					ForeignField:      "k",
					As:                "r",
					RawDocAs:          "raw",
					RawDocFields:      tc.rawDocFields,
					JoinKind:          query.JoinInner,
				},
				PostProject: []query.NamedExpr{
					{Name: "big", Expr: query.Call("JSON_EXTRACT_KEYS", query.Field("raw"), query.Lit(query.StringValue("big")))},
					{Name: "lit", Expr: query.Call("JSON_EXTRACT_KEYS", query.Field("raw"), query.Lit(query.StringValue("a.b")))},
				},
			}
			bcp, err := query.Compile(lb, mgr, bPlan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
			if err != nil {
				t.Fatalf("Compile: %v", err)
			}
			bres, err := bcp.Execute(ctx)
			if err != nil {
				t.Fatalf("Execute: %v", err)
			}
			if len(bres.Rows) != 1 {
				t.Fatalf("rows=%d want 1", len(bres.Rows))
			}
			gotBig := bres.Rows[0].Values[0]
			gotLit := bres.Rows[0].Values[1]
			if gotBig.Kind != query.KindUint64 || gotBig.U64 != 9223372036854775808 {
				t.Fatalf("big = %v (kind=%v), want uint64(9223372036854775808)", gotBig, gotBig.Kind)
			}
			if gotLit.Kind != query.KindString || gotLit.AsString() != "bson_lit_ab" {
				t.Fatalf("a.b = %v, want bson_lit_ab", gotLit)
			}
		})
	}

	// 3. Reject RawDocAs when it collides with an existing tuple slot (e.g. a
	// PreProject output name).
	collidePlan := query.QueryPlan{
		CollectionName: "lit_left_json",
		PreProject: []query.NamedExpr{
			{Name: "k_alias", Expr: query.Field("k")},
		},
		Lookup: &query.LookupSpec{
			ForeignCollection: "lit_right_json",
			LocalField:        "k_alias",
			ForeignField:      "k",
			As:                "r",
			RawDocAs:          "k_alias",
			JoinKind:          query.JoinInner,
		},
	}
	if _, err := query.Compile(lj, mgr, collidePlan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL}); !errors.Is(err, query.ErrUnsupportedPlan) {
		t.Fatalf("Compile(RawDocAs collides with PreProject) err = %v, want ErrUnsupportedPlan", err)
	}

	// 4. Ordinary lookup without RawDocAs must not charge unused raw-doc Value
	// slots under a tight MaxMemoryBytes budget: run unbounded to measure
	// baseline memory, then verify tightPlan succeeds strictly below the budget
	// that including RawDocAs would require.
	tightPlan := query.QueryPlan{
		CollectionName: "lit_left_json",
		Lookup: &query.LookupSpec{
			ForeignCollection: "lit_right_json",
			LocalField:        "k",
			ForeignField:      "k",
			As:                "r",
			ForeignFields:     []string{"a.b"},
			JoinKind:          query.JoinInner,
		},
		PostProject: []query.NamedExpr{
			{Name: "val", Expr: query.Field("r.a.b")},
		},
	}
	baseCP, err := query.Compile(lj, mgr, tightPlan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
	if err != nil {
		t.Fatalf("Compile base tightPlan: %v", err)
	}
	baseRes, err := baseCP.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute base tightPlan: %v", err)
	}
	runBudget := func(plan query.QueryPlan, budget int64) error {
		c, err := query.Compile(lj, mgr, plan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: budget,
		})
		if err != nil {
			return err
		}
		_, err = c.Execute(ctx)
		return err
	}
	lo, hi := int64(1), max(baseRes.Stats.MemoryBytesUsed*2, int64(4096))
	for lo < hi {
		mid := lo + (hi-lo)/2
		err := runBudget(tightPlan, mid)
		if err == nil {
			hi = mid
		} else if errors.Is(err, query.ErrMemoryLimitExceeded) {
			lo = mid + 1
		} else {
			t.Fatalf("unexpected non-budget error on tightPlan(budget=%d): %v", mid, err)
		}
	}
	minNoRaw := lo
	if err := runBudget(tightPlan, minNoRaw); err != nil {
		t.Fatalf("tightPlan failed at computed min budget %d: %v", minNoRaw, err)
	}
	withRawPlan := tightPlan
	lCopy := *tightPlan.Lookup
	lCopy.RawDocAs = "raw"
	lCopy.RawDocFields = []string{"a.b"}
	withRawPlan.Lookup = &lCopy
	if err := runBudget(withRawPlan, minNoRaw); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("expected ErrMemoryLimitExceeded for RawDocAs at tight no-RawDocAs budget %d, got %v", minNoRaw, err)
	}
	if err := runBudget(withRawPlan, minNoRaw*4+4096); err != nil {
		t.Fatalf("expected withRawPlan to succeed with sufficient memory, got %v", err)
	}
}

func TestLookupSpec_BSONRawDocFieldsOrderAndSignedDecimal128(t *testing.T) {
	ctx := context.Background()
	db, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("OpenBackend: %v", err)
	}
	defer func() {
		_ = db.Close()
		cleanup()
	}()
	mgr := collections.NewCollectionManager(db)
	defer func() { _ = mgr.Close() }()

	for _, name := range []string{"ord_left_bson", "ord_right_bson"} {
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: name,
			Options: collections.CollectionOptions{
				DocumentFormat: collections.DocumentFormatBSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection(%s): %v", name, err)
		}
	}
	lb, _ := mgr.OpenCollection("ord_left_bson")
	rb, _ := mgr.OpenCollection("ord_right_bson")

	leftDoc, err := bson.Marshal(bson.D{{Key: "k", Value: int64(1)}})
	if err != nil {
		t.Fatalf("marshal left: %v", err)
	}
	dec42, err := bson.ParseDecimal128("42")
	if err != nil {
		t.Fatalf("ParseDecimal128(42): %v", err)
	}
	decNeg, err := bson.ParseDecimal128("-17")
	if err != nil {
		t.Fatalf("ParseDecimal128(-17): %v", err)
	}
	// Stored BSON key order is explicitly b -> a -> dpos -> dneg (differs from
	// requested RawDocFields order ["a", "b", "dpos", "dneg"]).
	rightDoc, err := bson.Marshal(bson.D{
		{Key: "k", Value: int64(1)},
		{Key: "b", Value: int64(2)},
		{Key: "a", Value: int64(1)},
		{Key: "dpos", Value: dec42},
		{Key: "dneg", Value: decNeg},
	})
	if err != nil {
		t.Fatalf("marshal right: %v", err)
	}
	if _, err := lb.Insert([]byte("l1"), leftDoc); err != nil {
		t.Fatalf("insert left: %v", err)
	}
	if _, err := rb.Insert([]byte("r1"), rightDoc); err != nil {
		t.Fatalf("insert right: %v", err)
	}

	// 1. Filtered RawDocFields must preserve stored BSON order (b before a) AND
	//    accept exact signed Decimal128 values inside int64 range.
	for _, tc := range []struct {
		name      string
		fields    []string
		wantOrder []string
	}{
		{name: "full", fields: nil, wantOrder: []string{"k", "b", "a", "dpos", "dneg"}},
		{name: "filtered_reversed_request", fields: []string{"a", "b", "dpos", "dneg"}, wantOrder: []string{"b", "a", "dpos", "dneg"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := query.QueryPlan{
				CollectionName: "ord_left_bson",
				Lookup: &query.LookupSpec{
					ForeignCollection: "ord_right_bson",
					LocalField:        "k",
					ForeignField:      "k",
					As:                "r",
					RawDocAs:          "raw",
					RawDocFields:      tc.fields,
					JoinKind:          query.JoinInner,
				},
				PostProject: []query.NamedExpr{
					{Name: "raw", Expr: query.Field("raw")},
					{Name: "dpos", Expr: query.Call("JSON_EXTRACT_KEYS", query.Field("raw"), query.Lit(query.StringValue("dpos")))},
					{Name: "dneg", Expr: query.Call("JSON_EXTRACT_KEYS", query.Field("raw"), query.Lit(query.StringValue("dneg")))},
				},
			}
			cp, err := query.Compile(lb, mgr, plan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
			if err != nil {
				t.Fatalf("Compile: %v", err)
			}
			res, err := cp.Execute(ctx)
			if err != nil {
				t.Fatalf("Execute: %v", err)
			}
			if len(res.Rows) != 1 {
				t.Fatalf("rows=%d, want 1", len(res.Rows))
			}
			rawObj := res.Rows[0].Values[0]
			if rawObj.Kind != query.KindObject {
				t.Fatalf("raw kind=%v, want KindObject", rawObj.Kind)
			}
			var gotKeys []string
			for i := 0; i+1 < len(rawObj.Elems); i += 2 {
				gotKeys = append(gotKeys, rawObj.Elems[i].AsString())
			}
			if len(gotKeys) != len(tc.wantOrder) {
				t.Fatalf("keys=%v, want %v", gotKeys, tc.wantOrder)
			}
			for i := range tc.wantOrder {
				if gotKeys[i] != tc.wantOrder[i] {
					t.Fatalf("keys[%d]=%q, want %q (full=%v)", i, gotKeys[i], tc.wantOrder[i], gotKeys)
				}
			}
			if v := res.Rows[0].Values[1]; v.Kind != query.KindInt64 || v.I64 != 42 {
				t.Fatalf("dpos=%v (kind=%v), want int64(42)", v, v.Kind)
			}
			if v := res.Rows[0].Values[2]; v.Kind != query.KindInt64 || v.I64 != -17 {
				t.Fatalf("dneg=%v (kind=%v), want int64(-17)", v, v.Kind)
			}
		})
	}

	// 2. Unrelated fractional Decimal128 member in the foreign BSON document
	//    must NOT abort full-RawDocAs JSON_EXTRACT on another field (e.g. items[0]).
	t.Run("unrelated_fractional_decimal128_does_not_abort_full_raw_doc_extract", func(t *testing.T) {
		fracDec, err := bson.ParseDecimal128("12.34")
		if err != nil {
			t.Fatalf("ParseDecimal128(12.34): %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ord_right_frac_bson",
			Options: collections.CollectionOptions{
				DocumentFormat: collections.DocumentFormatBSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection ord_right_frac_bson: %v", err)
		}
		rfb, _ := mgr.OpenCollection("ord_right_frac_bson")
		fracDoc, err := bson.Marshal(bson.D{
			{Key: "k", Value: int64(1)},
			{Key: "items", Value: bson.A{"alpha", "beta"}},
			{Key: "price", Value: fracDec},
		})
		if err != nil {
			t.Fatalf("marshal fracDoc: %v", err)
		}
		if _, err := rfb.Insert([]byte("rf1"), fracDoc); err != nil {
			t.Fatalf("insert fracDoc: %v", err)
		}
		plan := query.QueryPlan{
			CollectionName: "ord_left_bson",
			Lookup: &query.LookupSpec{
				ForeignCollection: "ord_right_frac_bson",
				LocalField:        "k",
				ForeignField:      "k",
				As:                "r",
				RawDocAs:          "raw",
				JoinKind:          query.JoinInner,
			},
			PostProject: []query.NamedExpr{
				{Name: "item0", Expr: query.Call("JSON_EXTRACT", query.Field("raw"), query.Lit(query.StringValue("$.items[0]")))},
			},
		}
		cp, err := query.Compile(lb, mgr, plan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("Execute full RawDocAs with unrelated fractional Decimal128: %v", err)
		}
		if len(res.Rows) != 1 || res.Rows[0].Values[0].Kind != query.KindString || res.Rows[0].Values[0].AsString() != "alpha" {
			t.Fatalf("got %+v, want [alpha]", res.Rows)
		}
	})

	// 3. Nested BSON container with native Binary + fractional Decimal128 must
	//    preserve native Binary subtype while falling back to Extended JSON
	//    only for the unsupported Decimal128 leaf across ALL lookup strategies
	//    (scan, secondary index, primary-key _id) for both full and ForeignFields
	//    projections; scaled uint64 Decimal128 (9223372036854775809.0), signed
	//    Decimal128 (-42), and non-finite Double (+Inf) must stay native on raw
	//    BSON JSON_EXTRACT while explicit $numberDecimal paths keep Extended JSON.
	t.Run("nested_leaf_fallback_projected_strategies_and_scaled_decimal128", func(t *testing.T) {
		fracDec, err := bson.ParseDecimal128("12.34")
		if err != nil {
			t.Fatalf("ParseDecimal128(12.34): %v", err)
		}
		scaledU64, err := bson.ParseDecimal128("9223372036854775809.0")
		if err != nil {
			t.Fatalf("ParseDecimal128(scaled u64): %v", err)
		}
		unscaledU64, err := bson.ParseDecimal128("9223372036854775809")
		if err != nil {
			t.Fatalf("ParseDecimal128(unscaled u64): %v", err)
		}
		signedDec, err := bson.ParseDecimal128("-42")
		if err != nil {
			t.Fatalf("ParseDecimal128(-42): %v", err)
		}

		for _, strat := range []string{"scan", "indexed", "pk"} {
			t.Run(strat, func(t *testing.T) {
				lName := "leaf_l_" + strat
				rName := "leaf_r_" + strat
				if _, err := mgr.CreateCollection(&collections.CollectionMeta{
					Name:    lName,
					Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
				}); err != nil {
					t.Fatalf("CreateCollection %s: %v", lName, err)
				}
				if _, err := mgr.CreateCollection(&collections.CollectionMeta{
					Name:    rName,
					Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
				}); err != nil {
					t.Fatalf("CreateCollection %s: %v", rName, err)
				}
				lc, _ := mgr.OpenCollection(lName)
				rc, _ := mgr.OpenCollection(rName)
				if strat == "indexed" {
					if _, err := rc.CreateIndex(collections.IndexDefinition{Name: "idx_k", Field: "k"}); err != nil {
						t.Fatalf("CreateIndex: %v", err)
					}
				}
				lDoc, err := bson.Marshal(bson.D{{Key: "k", Value: "r1"}})
				if err != nil {
					t.Fatalf("marshal lDoc: %v", err)
				}
				if _, err := lc.Insert([]byte("l1"), lDoc); err != nil {
					t.Fatalf("insert l1: %v", err)
				}
				rDoc, err := bson.Marshal(bson.D{
					{Key: "_id", Value: "r1"},
					{Key: "k", Value: "r1"},
					{Key: "meta", Value: bson.D{
						{Key: "bin", Value: bson.Binary{Subtype: 0x05, Data: []byte("abc")}},
						{Key: "dec", Value: fracDec},
					}},
					{Key: "u_scaled", Value: scaledU64},
					{Key: "u_plain", Value: unscaledU64},
					{Key: "neg", Value: signedDec},
					{Key: "inf", Value: math.Inf(1)},
				})
				if err != nil {
					t.Fatalf("marshal rDoc: %v", err)
				}
				if _, err := rc.Insert([]byte("r1"), rDoc); err != nil {
					t.Fatalf("insert r1: %v", err)
				}
				foreignKey := "k"
				if strat == "pk" {
					foreignKey = "_id"
				}
				for _, foreignFields := range [][]string{nil, {"meta"}} {
					plan := query.QueryPlan{
						CollectionName: lName,
						Lookup: &query.LookupSpec{
							ForeignCollection: rName,
							LocalField:        "k",
							ForeignField:      foreignKey,
							As:                "r",
							ForeignFields:     foreignFields,
							RawDocAs:          "raw",
							RawBSONDocAs:      "raw_bson",
							JoinKind:          query.JoinInner,
						},
						PostProject: []query.NamedExpr{
							{Name: "bin", Expr: query.Call("JSON_EXTRACT", query.Field("r"), query.Lit(query.StringValue("$.meta.bin")))},
							{Name: "dec", Expr: query.Call("JSON_EXTRACT", query.Field("r"), query.Lit(query.StringValue("$.meta.dec.$numberDecimal")))},
							{Name: "raw_bin", Expr: query.Call("JSON_EXTRACT", query.Field("raw"), query.Lit(query.StringValue("$.meta.bin")))},
							{Name: "u_scaled", Expr: query.Call("JSON_EXTRACT_RAW_BSON", query.Field("raw_bson"), query.Lit(query.StringValue("$.u_scaled")))},
							{Name: "u_plain", Expr: query.Call("JSON_EXTRACT_RAW_BSON", query.Field("raw_bson"), query.Lit(query.StringValue("$.u_plain")))},
							{Name: "u_wrap", Expr: query.Call("JSON_EXTRACT_RAW_BSON", query.Field("raw_bson"), query.Lit(query.StringValue("$.u_scaled.$numberDecimal")))},
							{Name: "neg", Expr: query.Call("JSON_EXTRACT_RAW_BSON", query.Field("raw_bson"), query.Lit(query.StringValue("$.neg")))},
							{Name: "inf", Expr: query.Call("JSON_EXTRACT_RAW_BSON", query.Field("raw_bson"), query.Lit(query.StringValue("$.inf")))},
							{Name: "meta_parent", Expr: query.Call("JSON_EXTRACT_RAW_BSON", query.Field("raw_bson"), query.Lit(query.StringValue("$.meta")))},
						},
					}
					cp, err := query.Compile(lc, mgr, plan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
					if err != nil {
						t.Fatalf("Compile (%s, ff=%v): %v", strat, foreignFields, err)
					}
					res, err := cp.Execute(ctx)
					if err != nil {
						t.Fatalf("Execute (%s, ff=%v): %v", strat, foreignFields, err)
					}
					if len(res.Rows) != 1 {
						t.Fatalf("rows (%s, ff=%v) = %d, want 1", strat, foreignFields, len(res.Rows))
					}
					vals := res.Rows[0].Values
					if vals[0].Kind != query.KindBytes || vals[0].I64 != 0x05 || string(vals[0].Bytes) != "abc" {
						t.Fatalf("r.meta.bin (%s, ff=%v) = %#v, want KindBytes subtype=5 'abc'", strat, foreignFields, vals[0])
					}
					if vals[1].Kind != query.KindString || vals[1].AsString() != "12.34" {
						t.Fatalf("r.meta.dec.$numberDecimal (%s, ff=%v) = %#v, want '12.34'", strat, foreignFields, vals[1])
					}
					if vals[2].Kind != query.KindBytes || vals[2].I64 != 0x05 || string(vals[2].Bytes) != "abc" {
						t.Fatalf("raw.meta.bin (%s, ff=%v) = %#v, want KindBytes subtype=5 'abc'", strat, foreignFields, vals[2])
					}
					if vals[3].Kind != query.KindUint64 || vals[3].U64 != 9223372036854775809 {
						t.Fatalf("u_scaled = %#v, want uint64(9223372036854775809)", vals[3])
					}
					if vals[4].Kind != query.KindUint64 || vals[4].U64 != 9223372036854775809 {
						t.Fatalf("u_plain = %#v, want uint64(9223372036854775809)", vals[4])
					}
					if vals[5].Kind != query.KindString || vals[5].AsString() != "9223372036854775809.0" {
						t.Fatalf("u_wrap = %#v, want '9223372036854775809.0'", vals[5])
					}
					if vals[6].Kind != query.KindInt64 || vals[6].I64 != -42 {
						t.Fatalf("neg = %#v, want int64(-42)", vals[6])
					}
					if vals[7].Kind != query.KindObject {
						t.Fatalf("inf = %#v, want relaxed ExtJSON $numberDouble object", vals[7])
					}
					// Parent extraction `$.meta` must preserve native Binary subtype
					// alongside Extended JSON `$numberDecimal` for fractional Decimal128.
					if vals[8].Kind != query.KindObject {
						t.Fatalf("meta_parent = %#v, want KindObject", vals[8])
					}
					var gotBin, gotDec query.Value
					for i := 0; i+1 < len(vals[8].Elems); i += 2 {
						switch vals[8].Elems[i].AsString() {
						case "bin":
							gotBin = vals[8].Elems[i+1]
						case "dec":
							gotDec = vals[8].Elems[i+1]
						}
					}
					if gotBin.Kind != query.KindBytes || gotBin.I64 != 0x05 || string(gotBin.Bytes) != "abc" {
						t.Fatalf("meta_parent.bin = %#v, want KindBytes subtype=5 'abc'", gotBin)
					}
					if gotDec.Kind != query.KindObject || len(gotDec.Elems) != 2 || gotDec.Elems[0].AsString() != "$numberDecimal" || gotDec.Elems[1].AsString() != "12.34" {
						t.Fatalf("meta_parent.dec = %#v, want {$numberDecimal: '12.34'}", gotDec)
					}
				}
			})
		}
	})

	// 4. Legacy BSON UnnestSpec.Path must preserve bsoncore.Document.LookupErr
	//    semantics: canonical "arr.0.items" matches index 0 while noncanonical
	//    "arr.01.items" must NOT match index 1.
	t.Run("legacy_bson_unnest_path_noncanonical_array_segment", func(t *testing.T) {
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "unnest_legacy_bson",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection unnest_legacy_bson: %v", err)
		}
		uc, _ := mgr.OpenCollection("unnest_legacy_bson")
		rawDoc, err := bson.Marshal(bson.D{
			{Key: "arr", Value: bson.A{
				bson.D{{Key: "items", Value: bson.A{int64(10)}}},
				bson.D{{Key: "items", Value: bson.A{int64(20)}}},
			}},
		})
		if err != nil {
			t.Fatalf("marshal unnest_legacy_bson: %v", err)
		}
		if _, err := uc.Insert([]byte("u1"), rawDoc); err != nil {
			t.Fatalf("insert u1: %v", err)
		}

		runUnnest := func(path string) []int64 {
			cp, err := query.Compile(uc, mgr, query.QueryPlan{
				CollectionName: "unnest_legacy_bson",
				Unnest:         &query.UnnestSpec{Path: path, Alias: "item"},
				PostProject:    []query.NamedExpr{{Name: "item", Expr: query.Field("item")}},
			}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
			if err != nil {
				t.Fatalf("Compile(%q): %v", path, err)
			}
			res, err := cp.Execute(ctx)
			if err != nil {
				t.Fatalf("Execute(%q): %v", path, err)
			}
			out := make([]int64, len(res.Rows))
			for i, r := range res.Rows {
				out[i] = r.Values[0].I64
			}
			return out
		}
		if got := runUnnest("arr.0.items"); len(got) != 1 || got[0] != 10 {
			t.Fatalf("canonical arr.0.items = %v, want [10]", got)
		}
		if got := runUnnest("arr.1.items"); len(got) != 1 || got[0] != 20 {
			t.Fatalf("canonical arr.1.items = %v, want [20]", got)
		}
		if got := runUnnest("arr.01.items"); len(got) != 0 {
			t.Fatalf("noncanonical arr.01.items = %v, want []", got)
		}
	})

	// 5. Indexed JSON lookup with RawBSONDocAs must NOT perform extra primary
	//    document fetches (the slot is guaranteed NULL for non-BSON collections).
	t.Run("indexed_json_lookup_skips_primary_reads_for_raw_bson_slot", func(t *testing.T) {
		for _, name := range []string{"json_l_skip", "json_r_skip"} {
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{
				Name:    name,
				Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("CreateCollection %s: %v", name, err)
			}
		}
		jl, _ := mgr.OpenCollection("json_l_skip")
		jr, _ := mgr.OpenCollection("json_r_skip")
		if _, err := jr.CreateIndex(collections.IndexDefinition{Name: "idx_k", Field: "k"}); err != nil {
			t.Fatalf("CreateIndex: %v", err)
		}
		if _, err := jl.Insert([]byte("l1"), []byte(`{"k":1}`)); err != nil {
			t.Fatalf("insert jl: %v", err)
		}
		if _, err := jr.Insert([]byte("r1"), []byte(`{"k":1,"tag":"ok"}`)); err != nil {
			t.Fatalf("insert jr: %v", err)
		}

		runLookup := func(rawBSONAs string) *query.QueryResult {
			proj := []query.NamedExpr{
				{Name: "k", Expr: query.Field("r.k")},
			}
			if rawBSONAs != "" {
				proj = append(proj, query.NamedExpr{Name: "rb", Expr: query.Field(rawBSONAs)})
			}
			cp, err := query.Compile(jl, mgr, query.QueryPlan{
				CollectionName: "json_l_skip",
				Lookup: &query.LookupSpec{
					ForeignCollection: "json_r_skip",
					LocalField:        "k",
					ForeignField:      "k",
					As:                "r",
					ForeignFields:     []string{"k"},
					RawBSONDocAs:      rawBSONAs,
					JoinKind:          query.JoinInner,
				},
				PostProject: proj,
			}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
			if err != nil {
				t.Fatalf("Compile(rawBSONAs=%q): %v", rawBSONAs, err)
			}
			res, err := cp.Execute(ctx)
			if err != nil {
				t.Fatalf("Execute(rawBSONAs=%q): %v", rawBSONAs, err)
			}
			return res
		}

		baseRes := runLookup("")
		bsonSlotRes := runLookup("raw_bson")
		if len(bsonSlotRes.Rows) != 1 || !bsonSlotRes.Rows[0].Values[1].IsNullOrMissing() {
			t.Fatalf("expected 1 row with NULL raw_bson slot, got %+v", bsonSlotRes.Rows)
		}
		if bsonSlotRes.Stats.PrimaryDocsRead != baseRes.Stats.PrimaryDocsRead {
			t.Fatalf("PrimaryDocsRead with RawBSONDocAs on JSON = %d, want %d (same as without RawBSONDocAs)",
				bsonSlotRes.Stats.PrimaryDocsRead, baseRes.Stats.PrimaryDocsRead)
		}
	})
}

func TestAutoreview6557440029_NestedBSONLeafAndMemoryScanBudgets(t *testing.T) {
	ctx := context.Background()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
	mgr := collections.NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	// 1. Nested BSON JSON_EXTRACT preserves leaf type (DateTime -> SQL epoch ms)
	//    and resolves ordinary nested paths directly without converting unrelated siblings.
	t.Run("nested_bson_leaf_type_and_sibling_skip", func(t *testing.T) {
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_nested_bson",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, _ := mgr.OpenCollection("ar_nested_bson")
		ts := bson.DateTime(1700000000000)
		rawDoc, err := bson.Marshal(bson.D{
			{Key: "a", Value: bson.D{
				{Key: "ts", Value: ts},
				{Key: "status", Value: "ready"},
				{Key: "nested_json", Value: `{"k":"from_json_str"}`},
				{Key: "huge_sibling", Value: strings.Repeat("S", 8192)},
			}},
		})
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		if _, err := col.Insert([]byte("d1"), rawDoc); err != nil {
			t.Fatalf("insert: %v", err)
		}

		innerA := query.Call("JSON_EXTRACT", query.Field("_doc"), query.Lit(query.StringValue("$.a")))
		cp, err := query.Compile(col, mgr, query.QueryPlan{
			CollectionName: "ar_nested_bson",
			PostProject: []query.NamedExpr{
				{Name: "direct_ts", Expr: query.Call("JSON_EXTRACT", query.Field("_doc"), query.Lit(query.StringValue("$.a.ts")))},
				{Name: "nested_ts", Expr: query.Call("JSON_EXTRACT", innerA, query.Lit(query.StringValue("$.ts")))},
				{Name: "nested_ts_ext", Expr: query.Call("JSON_EXTRACT", innerA, query.Lit(query.StringValue("$.ts.$date")))},
				{Name: "nested_status", Expr: query.Call("JSON_EXTRACT", innerA, query.Lit(query.StringValue("$.status")))},
				{Name: "nested_missing", Expr: query.Call("JSON_EXTRACT", innerA, query.Lit(query.StringValue("$.missing")))},
				{Name: "nested_str_json", Expr: query.Call("JSON_EXTRACT", innerA, query.Lit(query.StringValue("$.nested_json.k")))},
			},
		}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("Execute: %v", err)
		}
		if len(res.Rows) != 1 {
			t.Fatalf("rows=%d want 1", len(res.Rows))
		}
		vals := res.Rows[0].Values
		if vals[0].Kind != query.KindInt64 || vals[0].I64 != int64(ts) {
			t.Fatalf("direct_ts = %v (kind=%v), want int64(%d)", vals[0], vals[0].Kind, ts)
		}
		if vals[1].Kind != query.KindObject {
			t.Fatalf("nested_ts = %v (kind=%v), want Object({$date:...}) matching projected container semantics", vals[1], vals[1].Kind)
		}
		if vals[2].Kind != query.KindString || !strings.HasPrefix(vals[2].AsString(), "2023-11-14T") {
			t.Fatalf("nested_ts_ext = %v (kind=%v), want ISO date string", vals[2], vals[2].Kind)
		}
		if vals[3].Kind != query.KindString || vals[3].AsString() != "ready" {
			t.Fatalf("nested_status = %v, want ready", vals[3])
		}
		if !vals[4].IsNullOrMissing() {
			t.Fatalf("nested_missing = %v, want NULL", vals[4])
		}
		if vals[5].Kind != query.KindString || vals[5].AsString() != "from_json_str" {
			t.Fatalf("nested_str_json = %v, want from_json_str", vals[5])
		}

		// Verify PreProject + PostProject parity against the exact same BSON row
		// in both SQL and Mongo modes (nested JSON string reparsing and $date traversal).
		for _, sem := range []query.NullSemantics{query.NullSemanticsSQL, query.NullSemanticsMongo} {
			ppPlan := query.QueryPlan{
				CollectionName: "ar_nested_bson",
				PreProject: []query.NamedExpr{
					{Name: "a_obj", Expr: query.Call("JSON_EXTRACT", query.Field("_doc"), query.Lit(query.StringValue("$.a")))},
					{Name: "ts_val", Expr: query.Call("JSON_EXTRACT", query.Field("_doc"), query.Lit(query.StringValue("$.a.ts")))},
				},
				PostProject: []query.NamedExpr{
					{Name: "pp_str_json", Expr: query.Call("JSON_EXTRACT", query.Field("a_obj"), query.Lit(query.StringValue("$.nested_json.k")))},
					{Name: "pp_ts_ext", Expr: query.Call("JSON_EXTRACT", query.Field("a_obj"), query.Lit(query.StringValue("$.ts.$date")))},
					{Name: "pp_status", Expr: query.Call("JSON_EXTRACT", query.Field("a_obj"), query.Lit(query.StringValue("$.status")))},
					{Name: "pp_missing", Expr: query.Call("JSON_EXTRACT", query.Field("a_obj"), query.Lit(query.StringValue("$.missing")))},
					{Name: "pp_dt_date", Expr: query.Call("JSON_EXTRACT", query.Field("ts_val"), query.Lit(query.StringValue("$.$date")))},
				},
			}
			ppCP, err := query.Compile(col, mgr, ppPlan, query.QueryOptions{NullSemantics: sem})
			if err != nil {
				t.Fatalf("Compile PreProject (sem=%v): %v", sem, err)
			}
			ppRes, err := ppCP.Execute(ctx)
			if err != nil {
				t.Fatalf("Execute PreProject (sem=%v): %v", sem, err)
			}
			if len(ppRes.Rows) != 1 {
				t.Fatalf("PreProject rows=%d want 1", len(ppRes.Rows))
			}
			pv := ppRes.Rows[0].Values
			if pv[0].Kind != query.KindString || pv[0].AsString() != "from_json_str" {
				t.Fatalf("sem=%v PreProject nested_json.k = %v, want from_json_str", sem, pv[0])
			}
			if pv[1].Kind != query.KindString || !strings.HasPrefix(pv[1].AsString(), "2023-11-14T") {
				t.Fatalf("sem=%v PreProject a_obj.ts.$date = %v, want ISO date string", sem, pv[1])
			}
			if pv[2].Kind != query.KindString || pv[2].AsString() != "ready" {
				t.Fatalf("sem=%v PreProject a_obj.status = %v, want ready", sem, pv[2])
			}
			if !pv[3].IsNullOrMissing() {
				t.Fatalf("sem=%v PreProject a_obj.missing = %v, want NULL", sem, pv[3])
			}
			if sem == query.NullSemanticsMongo {
				if pv[4].Kind != query.KindString || !strings.HasPrefix(pv[4].AsString(), "2023-11-14T") {
					t.Fatalf("mongo PreProject ts_val.$date = %v, want ISO date string", pv[4])
				}
			}
		}
	})

	// 2. Raw-doc residual query with MaxScanDocs=1 and LIMIT 1 enforces MaxScanDocs
	//    incrementally instead of fetching all index candidates upfront.
	t.Run("raw_doc_residual_max_scan_docs_incremental", func(t *testing.T) {
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_max_scan_raw",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, _ := mgr.OpenCollection("ar_max_scan_raw")
		if _, err := col.CreateIndex(collections.IndexDefinition{Name: "idx_grp", Field: "grp"}); err != nil {
			t.Fatalf("CreateIndex: %v", err)
		}
		for i := 0; i < 6; i++ {
			rawDoc, err := bson.Marshal(bson.D{
				{Key: "grp", Value: "g"},
				{Key: "ts", Value: bson.DateTime(1700000000000 + int64(i)*1000)},
				{Key: "tag", Value: fmt.Sprintf("t%d", i)},
			})
			if err != nil {
				t.Fatalf("marshal %d: %v", i, err)
			}
			if _, err := col.Insert([]byte(fmt.Sprintf("k%02d", i)), rawDoc); err != nil {
				t.Fatalf("insert %d: %v", i, err)
			}
		}

		// First doc passes residual -> succeeds with PrimaryDocsRead <= 1.
		planMatchFirst := query.QueryPlan{
			CollectionName: "ar_max_scan_raw",
			Filter: query.And(
				query.Eq(query.Field("grp"), query.Lit(query.StringValue("g"))),
				query.IsNotNull(query.Call("JSON_EXTRACT", query.Field("_doc"), query.Lit(query.StringValue("$.ts.$date")))),
			),
			PostProject: []query.NamedExpr{
				{Name: "tag", Expr: query.Field("tag")},
			},
			Limit: 1,
		}
		cp1, err := query.Compile(col, mgr, planMatchFirst, query.QueryOptions{
			NullSemantics: query.NullSemanticsSQL,
			MaxScanDocs:   1,
			Workers:       1,
		})
		if err != nil {
			t.Fatalf("Compile planMatchFirst: %v", err)
		}
		res1, err := cp1.Execute(ctx)
		if err != nil {
			t.Fatalf("Execute planMatchFirst: %v", err)
		}
		if len(res1.Rows) != 1 || res1.Stats.PrimaryDocsRead > 1 {
			t.Fatalf("planMatchFirst got rows=%d PrimaryDocsRead=%d, want 1 row and <=1 primary doc read", len(res1.Rows), res1.Stats.PrimaryDocsRead)
		}

		// Residual never matches -> must fail with ErrScanLimitExceeded after 1 doc.
		planNoMatch := query.QueryPlan{
			CollectionName: "ar_max_scan_raw",
			Filter: query.And(
				query.Eq(query.Field("grp"), query.Lit(query.StringValue("g"))),
				query.Eq(query.Call("JSON_EXTRACT", query.Field("_doc"), query.Lit(query.StringValue("$.ts.$date"))), query.Lit(query.StringValue("1999-01-01T00:00:00Z"))),
			),
			PostProject: []query.NamedExpr{
				{Name: "tag", Expr: query.Field("tag")},
			},
			Limit: 1,
		}
		cp2, err := query.Compile(col, mgr, planNoMatch, query.QueryOptions{
			NullSemantics: query.NullSemanticsSQL,
			MaxScanDocs:   1,
			Workers:       1,
		})
		if err != nil {
			t.Fatalf("Compile planNoMatch: %v", err)
		}
		if _, err := cp2.Execute(ctx); !errors.Is(err, query.ErrScanLimitExceeded) {
			t.Fatalf("Execute planNoMatch err = %v, want ErrScanLimitExceeded", err)
		}
	})

	// 3. Staged indexed scan and GroupBy stream via VisitRowsWithIndexes with one
	//    shared atomic memory budget (executor residuals run before retention).
	t.Run("staged_indexed_scan_combined_raw_and_staged_budget", func(t *testing.T) {
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_staged_budget",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, _ := mgr.OpenCollection("ar_staged_budget")
		if _, err := col.CreateIndex(collections.IndexDefinition{Name: "idx_grp", Field: "grp"}); err != nil {
			t.Fatalf("CreateIndex: %v", err)
		}
		var singleDocBytes int64
		for i := 0; i < 4; i++ {
			keep := i < 2
			rawDoc, err := bson.Marshal(bson.D{
				{Key: "grp", Value: "g"},
				{Key: "ord", Value: int64(4 - i)},
				{Key: "keep", Value: keep},
				{Key: "ts", Value: bson.DateTime(1700000000000)},
				{Key: "pad", Value: strings.Repeat("P", 4096)},
			})
			if err != nil {
				t.Fatalf("marshal %d: %v", i, err)
			}
			singleDocBytes = int64(len(rawDoc))
			if _, err := col.Insert([]byte(fmt.Sprintf("s%02d", i)), rawDoc); err != nil {
				t.Fatalf("insert %d: %v", i, err)
			}
		}

		// Project pad twice via PreProject so staged rows 0..1 + live visitor doc exceed tightBudget.
		plan := query.QueryPlan{
			CollectionName: "ar_staged_budget",
			Filter: query.And(
				query.Eq(query.Field("grp"), query.Lit(query.StringValue("g"))),
				query.And(
					query.Eq(query.Field("keep"), query.Lit(query.BoolValue(true))),
					query.IsNotNull(query.Call("JSON_EXTRACT", query.Field("_doc"), query.Lit(query.StringValue("$.ts.$date")))),
				),
			),
			PreProject: []query.NamedExpr{
				{Name: "p1", Expr: query.Field("pad")},
				{Name: "p2", Expr: query.Field("pad")},
			},
			OrderBy: []query.OrderBySpec{{Field: "ord", Desc: false}},
			PostProject: []query.NamedExpr{
				{Name: "ord", Expr: query.Field("ord")},
				{Name: "p1", Expr: query.Field("p1")},
				{Name: "p2", Expr: query.Field("p2")},
			},
		}
		cpUnbounded, err := query.Compile(col, mgr, plan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if err != nil {
			t.Fatalf("Compile unbounded: %v", err)
		}
		if cpUnbounded.Explain().Route != query.RouteIndexedRowScan {
			t.Fatalf("expected RouteIndexedRowScan, got %s", cpUnbounded.Explain().Route)
		}
		resUnbounded, err := cpUnbounded.Execute(ctx)
		if err != nil {
			t.Fatalf("Execute unbounded: %v", err)
		}
		if len(resUnbounded.Rows) != 2 {
			t.Fatalf("unbounded rows = %d, want 2", len(resUnbounded.Rows))
		}
		// Budget strictly above 1 raw doc (~4.1KB), yet below 2 staged rows + live doc (~20KB).
		cpTight, err := query.Compile(col, mgr, plan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: singleDocBytes * 2,
		})
		if err != nil {
			t.Fatalf("Compile tight: %v", err)
		}
		if _, err := cpTight.Execute(ctx); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("Execute tight staged scan err = %v, want ErrMemoryLimitExceeded", err)
		}

		// Indexed GroupBy sharing one atomic budget with live visitor raw payloads:
		// grouping by unique pad+ord across 4 rows exceeds singleDocBytes*2.
		gbPlan := query.QueryPlan{
			CollectionName: "ar_staged_budget",
			Filter: query.And(
				query.Eq(query.Field("grp"), query.Lit(query.StringValue("g"))),
				query.IsNotNull(query.Call("JSON_EXTRACT", query.Field("_doc"), query.Lit(query.StringValue("$.ts.$date")))),
			),
			GroupBy: &query.GroupBySpec{
				Keys: []query.NamedExpr{
					{Name: "pad", Expr: query.Field("pad")},
					{Name: "ord", Expr: query.Field("ord")},
				},
				Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCount, Expr: query.Lit(query.Int64Value(1))}},
			},
		}
		cpGB, err := query.Compile(col, mgr, gbPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: singleDocBytes + 1024,
		})
		if err != nil {
			t.Fatalf("Compile tight GroupBy: %v", err)
		}
		if _, err := cpGB.Execute(ctx); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("Execute tight indexed GroupBy err = %v, want ErrMemoryLimitExceeded", err)
		}

		// Codex P2 & PRRT_kwDOWSOVKs7KY5sg: a small matching row 0 followed by an
		// oversized row 1 (> MaxMemoryBytes) under LIMIT 1 must deliver row 0 before
		// rejecting row 1.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_limit1_before_oversized",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_limit1_before_oversized: %v", err)
		}
		limCol, _ := mgr.OpenCollection("ar_limit1_before_oversized")
		if _, err := limCol.CreateIndex(collections.IndexDefinition{Name: "idx_grp", Field: "grp"}); err != nil {
			t.Fatalf("CreateIndex: %v", err)
		}
		smallRaw, _ := bson.Marshal(bson.D{
			{Key: "grp", Value: "g"},
			{Key: "id", Value: int64(1)},
			{Key: "ts", Value: bson.DateTime(1700000000000)},
			{Key: "pad", Value: "tiny"},
		})
		hugeRaw, _ := bson.Marshal(bson.D{
			{Key: "grp", Value: "g"},
			{Key: "id", Value: int64(2)},
			{Key: "ts", Value: bson.DateTime(1700000001000)},
			{Key: "pad", Value: strings.Repeat("H", 32<<10)},
		})
		if _, err := limCol.Insert([]byte("a01"), smallRaw); err != nil {
			t.Fatalf("insert smallRaw: %v", err)
		}
		if _, err := limCol.Insert([]byte("a02"), hugeRaw); err != nil {
			t.Fatalf("insert hugeRaw: %v", err)
		}
		limPlan := query.QueryPlan{
			CollectionName: "ar_limit1_before_oversized",
			Filter: query.And(
				query.Eq(query.Field("grp"), query.Lit(query.StringValue("g"))),
				query.IsNotNull(query.Call("JSON_EXTRACT", query.Field("_doc"), query.Lit(query.StringValue("$.ts.$date")))),
			),
			PostProject: []query.NamedExpr{{Name: "id", Expr: query.Field("id")}},
			Limit:       1,
		}
		cpLim, err := query.Compile(limCol, mgr, limPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: 8 << 10,
		})
		if err != nil {
			t.Fatalf("Compile limit1 before oversized: %v", err)
		}
		limRes, err := cpLim.Execute(ctx)
		if err != nil || len(limRes.Rows) != 1 || limRes.Rows[0].Values[0].I64 != 1 {
			t.Fatalf("LIMIT 1 before oversized doc got (rows=%+v, err=%v), want 1 row id=1", limRes, err)
		}

		// PRRT_kwDOWSOVKs7KY5sY: Offset=1, Limit=math.MaxInt on OrderBy must not overflow/panic.
		if rMax, mErr := limCol.QueryRowsWithIndexes(ctx, collections.IndexedRowQueryRequest{
			Predicates:    []collections.IndexedScalarPredicate{{IndexName: "idx_grp", Op: collections.IndexedPredicateEq, Value: "g"}},
			ProjectFields: []string{"id"},
			OrderBy:       []collections.SortSpec{{Field: "id", Desc: false}},
			Offset:        1,
			Limit:         math.MaxInt,
			IncludeRawDoc: true,
		}); mErr != nil || len(rMax.Rows) != 1 || rMax.Rows[0].Values[0].Int64 != 2 {
			t.Fatalf("QueryRowsWithIndexes(Offset=1, Limit=MaxInt) got (rows=%+v, err=%v), want 1 row id=2", rMax.Rows, mErr)
		}
	})

	// 4. Indexed lookup Strategy 2 streams foreign docs via VisitRowsWithIndexes:
	//    - Ordinary full-object lookup with lookup-side RLS does NOT buffer the whole raw batch
	//      (succeeds under a budget smaller than the full batch of rejected+kept raw docs).
	//    - Retaining decoded matches beyond MaxMemoryBytes still fails cleanly.
	t.Run("indexed_lookup_streams_without_buffering_raw_batch", func(t *testing.T) {
		for _, name := range []string{"ar_lk_left", "ar_lk_right"} {
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{
				Name:    name,
				Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
			}); err != nil {
				t.Fatalf("CreateCollection %s: %v", name, err)
			}
		}
		leftCol, _ := mgr.OpenCollection("ar_lk_left")
		rightCol, _ := mgr.OpenCollection("ar_lk_right")
		if _, err := rightCol.CreateIndex(collections.IndexDefinition{Name: "idx_fk", Field: "fk", ValueType: collections.IndexValueBSONOrderedV2}); err != nil {
			t.Fatalf("CreateIndex: %v", err)
		}
		lDoc, err := bson.Marshal(bson.D{{Key: "fk", Value: "k1"}})
		if err != nil {
			t.Fatalf("marshal left: %v", err)
		}
		if _, err := leftCol.Insert([]byte("l1"), lDoc); err != nil {
			t.Fatalf("insert left: %v", err)
		}
		var totalForeignRaw int64
		for i := 0; i < 6; i++ {
			tenant := "other"
			if i == 0 {
				tenant = "allow"
			}
			rDoc, err := bson.Marshal(bson.D{
				{Key: "fk", Value: "k1"},
				{Key: "tenant", Value: tenant},
				{Key: "pad", Value: strings.Repeat("R", 4096)},
			})
			if err != nil {
				t.Fatalf("marshal right %d: %v", i, err)
			}
			totalForeignRaw += int64(len(rDoc))
			if _, err := rightCol.Insert([]byte(fmt.Sprintf("r%02d", i)), rDoc); err != nil {
				t.Fatalf("insert right %d: %v", i, err)
			}
		}

		// Enable declarative RLS on rightCol so 5 of 6 foreign rows are rejected before retention.
		mgr.SetCollectionRLSPolicy("ar_lk_right", collections.RLSPolicy{
			Enabled:     true,
			TenantField: "tenant",
		})
		rlsCtx := collections.WithPrincipal(ctx, collections.Principal{TenantID: "allow"})

		// Ordinary full-object lookup (no ForeignFields, no RawDocAs, no RawBSONDocAs):
		// Budget is strictly SMALLER than totalForeignRaw (~24KB), yet large enough for
		// the 1 allowed match (~5KB) + 1 borrowed doc. Must SUCCEED without buffering the batch.
		ordinaryPlan := query.QueryPlan{
			CollectionName: "ar_lk_left",
			Lookup: &query.LookupSpec{
				ForeignCollection: "ar_lk_right",
				LocalField:        "fk",
				ForeignField:      "fk",
				As:                "r",
				JoinKind:          query.JoinInner,
			},
			PostProject: []query.NamedExpr{
				{Name: "fk", Expr: query.Field("fk")},
				{Name: "tenant", Expr: query.Field("r.tenant")},
			},
		}
		subBatchBudget := totalForeignRaw / 2
		cpOrd, err := query.Compile(leftCol, mgr, ordinaryPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: subBatchBudget,
		})
		if err != nil {
			t.Fatalf("Compile ordinary lookup: %v", err)
		}
		resOrd, err := cpOrd.Execute(rlsCtx)
		if err != nil {
			t.Fatalf("ordinary full-object lookup failed under sub-batch budget %d (totalForeignRaw=%d): %v", subBatchBudget, totalForeignRaw, err)
		}
		if len(resOrd.Rows) != 1 || resOrd.Rows[0].Values[1].AsString() != "allow" || resOrd.Stats.IndexCandidates == 0 {
			t.Fatalf("ordinary lookup rows = %+v (IndexCandidates=%d), want 1 row for tenant=allow via indexed lookup", resOrd.Rows, resOrd.Stats.IndexCandidates)
		}

		// Single-doc live visitor payload + RawBSONDocAs clone must share one budget:
		// a single ~4.1KB foreign doc passes alone under 6KB, yet visitor live (~4.1KB)
		// + cloned RawBSONDocAs (~4.1KB) exceeds 6KB and fails cleanly.
		singleDocClonePlan := query.QueryPlan{
			CollectionName: "ar_lk_left",
			Lookup: &query.LookupSpec{
				ForeignCollection: "ar_lk_right",
				LocalField:        "fk",
				ForeignField:      "fk",
				As:                "r",
				ForeignFields:     []string{"tenant"},
				RawBSONDocAs:      "raw_bson",
				JoinKind:          query.JoinInner,
			},
			PostProject: []query.NamedExpr{
				{Name: "fk", Expr: query.Field("fk")},
				{Name: "rb", Expr: query.Field("raw_bson")},
			},
		}
		cpSingleClone, err := query.Compile(leftCol, mgr, singleDocClonePlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: 6 << 10,
		})
		if err != nil {
			t.Fatalf("Compile single-doc clone lookup: %v", err)
		}
		if _, err := cpSingleClone.Execute(rlsCtx); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("single-doc live visitor + RawBSONDocAs clone under 6KiB err = %v, want ErrMemoryLimitExceeded", err)
		}

		// With bypass (all 6 rows retained with RawDocAs+RawBSONDocAs), tight budget must fail cleanly.
		bypassCtx := collections.WithPrincipal(ctx, collections.Principal{AllowBypass: true})
		fullRetainPlan := query.QueryPlan{
			CollectionName: "ar_lk_left",
			Lookup: &query.LookupSpec{
				ForeignCollection: "ar_lk_right",
				LocalField:        "fk",
				ForeignField:      "fk",
				As:                "r",
				RawDocAs:          "raw",
				RawBSONDocAs:      "raw_bson",
				JoinKind:          query.JoinInner,
			},
			PostProject: []query.NamedExpr{
				{Name: "fk", Expr: query.Field("fk")},
				{Name: "rb", Expr: query.Field("raw_bson")},
			},
		}
		cpTight, err := query.Compile(leftCol, mgr, fullRetainPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: totalForeignRaw / 2,
		})
		if err != nil {
			t.Fatalf("Compile tight lookup: %v", err)
		}
		if _, err := cpTight.Execute(bypassCtx); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("Execute tight lookup err = %v, want ErrMemoryLimitExceeded", err)
		}

		// Projection-only indexed lookup still decodes primary foreign documents
		// before field extraction, so a budget smaller than a single foreign
		// document (~4.1 KiB) fails cleanly with ErrMemoryLimitExceeded, while a
		// single-document budget (6 KiB < totalForeignRaw ~24 KiB) succeeds.
		projOnlyPlan := query.QueryPlan{
			CollectionName: "ar_lk_left",
			Lookup: &query.LookupSpec{
				ForeignCollection: "ar_lk_right",
				LocalField:        "fk",
				ForeignField:      "fk",
				As:                "r",
				ForeignFields:     []string{"tenant"},
				JoinKind:          query.JoinInner,
			},
			PostProject: []query.NamedExpr{
				{Name: "fk", Expr: query.Field("fk")},
				{Name: "tenant", Expr: query.Field("r.tenant")},
			},
		}
		cpProjTooTight, err := query.Compile(leftCol, mgr, projOnlyPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: 2 << 10,
		})
		if err != nil {
			t.Fatalf("Compile projection-only too-tight lookup: %v", err)
		}
		if _, err := cpProjTooTight.Execute(rlsCtx); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("projection-only indexed lookup under 2KiB (<4.1KiB doc) err = %v, want ErrMemoryLimitExceeded", err)
		}
		cpProjOnly, err := query.Compile(leftCol, mgr, projOnlyPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: 6 << 10,
		})
		if err != nil {
			t.Fatalf("Compile projection-only lookup: %v", err)
		}
		resProjOnly, err := cpProjOnly.Execute(rlsCtx)
		if err != nil {
			t.Fatalf("projection-only indexed lookup failed under 6KiB budget: %v", err)
		}
		if len(resProjOnly.Rows) != 1 || resProjOnly.Rows[0].Values[1].AsString() != "allow" || resProjOnly.Stats.IndexCandidates == 0 {
			t.Fatalf("projection-only lookup rows = %+v (IndexCandidates=%d), want 1 allow row via index", resProjOnly.Rows, resProjOnly.Stats.IndexCandidates)
		}
	})

	// 5. Autoreview c827ee40 regressions:
	//    - Pointer-backed 5KB doc passes MaxRawDocBytes=6000 (not rejected by rounded COWAllocationCharge).
	//    - ChargeLiveRawBytes runs outside CollectionReadView read locks (re-entrant GetIntoWithFormat does not deadlock).
	//    - Single-row live-budget streaming does not let prefetched rows consume the visitor's output budget.
	t.Run("pointer_exact_raw_cap_reentrant_hook_and_single_row_budget", func(t *testing.T) {
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_ptr_budget",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_ptr_budget: %v", err)
		}
		col, err := mgr.OpenCollection("ar_ptr_budget")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		if _, err := col.CreateIndex(collections.IndexDefinition{
			Name:      "idx_grp",
			Field:     "grp",
			ValueType: collections.IndexValueBSONOrderedV2,
		}); err != nil {
			t.Fatalf("CreateIndex: %v", err)
		}
		var docLen int64
		for i := 0; i < 4; i++ {
			raw, err := bson.Marshal(bson.D{
				{Key: "id", Value: int64(i + 1)},
				{Key: "grp", Value: "g"},
				{Key: "pad", Value: strings.Repeat("P", 4950)},
			})
			if err != nil {
				t.Fatalf("marshal %d: %v", i, err)
			}
			docLen = int64(len(raw))
			if _, err := col.Insert([]byte(fmt.Sprintf("p%02d", i)), raw); err != nil {
				t.Fatalf("insert %d: %v", i, err)
			}
		}
		if err := mgr.FlushAll(); err != nil {
			t.Fatalf("FlushAll: %v", err)
		}
		// Flush/checkpoint into value-log pointers so native pointer path is exercised.
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}

		// (a) ~5,000-byte pointer-backed docs must pass MaxRawDocBytes=6000 even though
		//     COWAllocationCharge(5000) rounds above 5000, and fail MaxRawDocBytes=docLen-1.
		var visited int
		if _, err := col.VisitRowsWithIndexes(ctx, collections.IndexedRowQueryRequest{
			Predicates:     []collections.IndexedScalarPredicate{{IndexName: "idx_grp", Op: collections.IndexedPredicateEq, Value: "g"}},
			ProjectFields:  []string{"id"},
			IncludeRawDoc:  true,
			MaxRawDocBytes: 6000,
		}, func(r collections.IndexedRowResult) (bool, error) {
			visited++
			return true, nil
		}); err != nil || visited != 4 {
			t.Fatalf("VisitRowsWithIndexes(MaxRawDocBytes=6000) on ~%d-byte pointer docs got (visited=%d, err=%v), want (4, nil)", docLen, visited, err)
		}
		if _, err := col.VisitRowsWithIndexes(ctx, collections.IndexedRowQueryRequest{
			Predicates:     []collections.IndexedScalarPredicate{{IndexName: "idx_grp", Op: collections.IndexedPredicateEq, Value: "g"}},
			ProjectFields:  []string{"id"},
			IncludeRawDoc:  true,
			MaxRawDocBytes: docLen - 1,
		}, func(r collections.IndexedRowResult) (bool, error) {
			return true, nil
		}); !errors.Is(err, collections.ErrIndexedRawDocBudgetExceeded) {
			t.Fatalf("VisitRowsWithIndexes(MaxRawDocBytes=%d) on %d-byte doc err = %v, want ErrIndexedRawDocBudgetExceeded", docLen-1, docLen, err)
		}

		// (b) Re-entering CollectionReadView.GetIntoWithFormat inside ChargeLiveRawBytes
		//     must not deadlock on NativeJSONRead.mu or engine physical read locks.
		view, err := col.OpenCollectionReadView()
		if err != nil {
			t.Fatalf("OpenCollectionReadView: %v", err)
		}
		defer func() { _ = view.Close() }()
		var reentered int
		if _, err := view.VisitRowsWithIndexes(ctx, collections.IndexedRowQueryRequest{
			Predicates:    []collections.IndexedScalarPredicate{{IndexName: "idx_grp", Op: collections.IndexedPredicateEq, Value: "g"}},
			ProjectFields: []string{"id"},
			IncludeRawDoc: true,
			ChargeLiveRawBytes: func(delta int64) error {
				if delta > 0 {
					buf, _, found, gErr := view.GetIntoWithFormat([]byte("p00"), nil)
					if gErr != nil || !found || len(buf) == 0 {
						return fmt.Errorf("re-entrant GetIntoWithFormat failed: found=%v len=%d err=%v", found, len(buf), gErr)
					}
					reentered++
				}
				return nil
			},
		}, func(r collections.IndexedRowResult) (bool, error) {
			return true, nil
		}); err != nil || reentered != 4 {
			t.Fatalf("re-entrant ChargeLiveRawBytes got (reentered=%d, err=%v), want (4, nil)", reentered, err)
		}

		// (c) Budget large enough for 1 live raw doc + all 4 tiny retained output rows,
		//     but strictly smaller than 2 live raw docs: must succeed without prefetched
		//     rows starving the visitor's retained output budget or leaking rejected charges.
		oneDocBudget := docLen + 2048
		if oneDocBudget >= 2*docLen {
			t.Fatalf("unexpected docLen=%d", docLen)
		}
		plan := query.QueryPlan{
			CollectionName: "ar_ptr_budget",
			Filter: query.And(
				query.Eq(query.Field("grp"), query.Lit(query.StringValue("g"))),
				query.Gt(query.Call("JSON_EXTRACT", query.Field(query.PrimaryRawDocField), query.Lit(query.StringValue("$.id"))), query.Lit(query.Int64Value(0))),
			),
			PostProject: []query.NamedExpr{
				{Name: "id", Expr: query.Field("id")},
			},
		}
		cpOne, err := query.Compile(col, mgr, plan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: oneDocBudget,
		})
		if err != nil {
			t.Fatalf("Compile one-doc budget plan: %v", err)
		}
		resOne, err := cpOne.Execute(ctx)
		if err != nil {
			t.Fatalf("indexed raw-doc query under single-doc budget %d (docLen=%d) err = %v", oneDocBudget, docLen, err)
		}
		if len(resOne.Rows) != 4 {
			t.Fatalf("indexed raw-doc query under single-doc budget %d (docLen=%d) got rows=%d, want 4", oneDocBudget, docLen, len(resOne.Rows))
		}

		// (d) PRRT_kwDOWSOVKs7KZvOK: VisitRowsWithIndexes applies MaxRawDocBytes
		//     AFTER ResidualFilter/RLS so oversized filtered-out rows do not abort
		//     qualifying smaller rows.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_postfilter_cap",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_postfilter_cap: %v", err)
		}
		pfCol, _ := mgr.OpenCollection("ar_postfilter_cap")
		if _, err := pfCol.CreateIndex(collections.IndexDefinition{
			Name:      "idx_grp",
			Field:     "grp",
			ValueType: collections.IndexValueBSONOrderedV2,
		}); err != nil {
			t.Fatalf("CreateIndex: %v", err)
		}
		bigFiltered, _ := bson.Marshal(bson.D{
			{Key: "id", Value: int64(1)},
			{Key: "grp", Value: "g"},
			{Key: "pad", Value: strings.Repeat("X", 10<<10)},
		})
		smallMatch, _ := bson.Marshal(bson.D{
			{Key: "id", Value: int64(2)},
			{Key: "grp", Value: "g"},
			{Key: "pad", Value: strings.Repeat("Y", 256)},
		})
		_, _ = pfCol.Insert([]byte("f0"), bigFiltered)
		_, _ = pfCol.Insert([]byte("f1"), smallMatch)
		var pfVisited []int64
		if _, err := pfCol.VisitRowsWithIndexes(ctx, collections.IndexedRowQueryRequest{
			Predicates:    []collections.IndexedScalarPredicate{{IndexName: "idx_grp", Op: collections.IndexedPredicateEq, Value: "g"}},
			ProjectFields: []string{"id"},
			ResidualFilter: &collections.IndexPartialFilter{
				Conditions: []collections.IndexPartialCondition{{Field: "id", Op: collections.IndexPartialOpEq, Value: int64(2)}},
			},
			IncludeRawDoc:  true,
			MaxRawDocBytes: 2048,
		}, func(r collections.IndexedRowResult) (bool, error) {
			pfVisited = append(pfVisited, r.Values[0].Int64)
			return true, nil
		}); err != nil || len(pfVisited) != 1 || pfVisited[0] != 2 {
			t.Fatalf("VisitRowsWithIndexes post-filter MaxRawDocBytes got (visited=%v, err=%v), want ([2], nil)", pfVisited, err)
		}

		// (e) PRRT_kwDOWSOVKs7KZvOX: indexed scan carries staged memory into finalization
		//     so staged tuples + cloned ORDER BY sort keys share one MaxMemoryBytes cap.
		//     4 docs × ~5KB = ~20KB staged, + ~20KB cloned sort keys = ~40KB total:
		//     fits separately under 28KB, must fail together with ErrMemoryLimitExceeded.
		sortBudget := 4*docLen + 8192
		if sortBudget >= 8*docLen {
			t.Fatalf("unexpected docLen=%d", docLen)
		}
		sortPlan := query.QueryPlan{
			CollectionName: "ar_ptr_budget",
			Filter: query.And(
				query.Eq(query.Field("grp"), query.Lit(query.StringValue("g"))),
				query.Gt(query.Call("JSON_EXTRACT", query.Field(query.PrimaryRawDocField), query.Lit(query.StringValue("$.id"))), query.Lit(query.Int64Value(0))),
			),
			OrderBy: []query.OrderBySpec{{Expr: query.Field("pad"), Desc: true}},
			PostProject: []query.NamedExpr{
				{Name: "id", Expr: query.Field("id")},
			},
		}
		cpSort, err := query.Compile(col, mgr, sortPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: sortBudget,
		})
		if err != nil {
			t.Fatalf("Compile staged+sort budget plan: %v", err)
		}
		if _, err := cpSort.Execute(ctx); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("staged+sort under combined budget %d (4*docLen=%d) err = %v, want ErrMemoryLimitExceeded", sortBudget, 4*docLen, err)
		}

		// (f) PRRT_kwDOWSOVKs7KaLa3: ChargeLiveRawBytes also runs AFTER ResidualFilter/RLS
		//     so oversized filtered-out rows never charge or abort qualifying smaller rows.
		var liveMem int64
		var pfChargedVisited []int64
		if _, err := pfCol.VisitRowsWithIndexes(ctx, collections.IndexedRowQueryRequest{
			Predicates:    []collections.IndexedScalarPredicate{{IndexName: "idx_grp", Op: collections.IndexedPredicateEq, Value: "g"}},
			ProjectFields: []string{"id"},
			ResidualFilter: &collections.IndexPartialFilter{
				Conditions: []collections.IndexPartialCondition{{Field: "id", Op: collections.IndexPartialOpEq, Value: int64(2)}},
			},
			IncludeRawDoc: true,
			ChargeLiveRawBytes: func(delta int64) error {
				if delta > 0 && liveMem+delta > 2048 {
					return query.ErrMemoryLimitExceeded
				}
				liveMem += delta
				return nil
			},
		}, func(r collections.IndexedRowResult) (bool, error) {
			pfChargedVisited = append(pfChargedVisited, r.Values[0].Int64)
			return true, nil
		}); err != nil || len(pfChargedVisited) != 1 || pfChargedVisited[0] != 2 || liveMem != 0 {
			t.Fatalf("post-filter ChargeLiveRawBytes got (visited=%v, liveMem=%d, err=%v), want ([2], 0, nil)", pfChargedVisited, liveMem, err)
		}

		// (g) PRRT_kwDOWSOVKs7KaLa9: BSON _doc Extended JSON marshaling in RowArena
		//     shares the indexed scan budget with the live BSON document.
		extJSONPlan := query.QueryPlan{
			CollectionName: "ar_ptr_budget",
			Filter: query.And(
				query.Eq(query.Field("grp"), query.Lit(query.StringValue("g"))),
				query.Gt(query.Call("LENGTH", query.Field(query.PrimaryRawDocField)), query.Lit(query.Int64Value(0))),
			),
			PostProject: []query.NamedExpr{
				{Name: "id", Expr: query.Field("id")},
			},
		}
		// docLen + 1024 fits the live ~5KB raw BSON doc alone, but NOT live BSON + >5KB ExtJSON in RowArena.
		cpExtJSON, err := query.Compile(col, mgr, extJSONPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: docLen + 1024,
		})
		if err != nil {
			t.Fatalf("Compile extJSONPlan: %v", err)
		}
		if _, err := cpExtJSON.Execute(ctx); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("BSON _doc ExtJSON scratch + live doc under %d err = %v, want ErrMemoryLimitExceeded", docLen+1024, err)
		}

		// (h) Cross-file borrowed payload DISTINCT: without PostProject, finalization
		//     borrows staged tuple payloads and does NOT double-charge them.
		distinctPlan := query.QueryPlan{
			CollectionName: "ar_ptr_budget",
			Filter: query.And(
				query.Eq(query.Field("grp"), query.Lit(query.StringValue("g"))),
				query.Gt(query.Call("JSON_EXTRACT", query.Field(query.PrimaryRawDocField), query.Lit(query.StringValue("$.id"))), query.Lit(query.Int64Value(0))),
			),
			PreProject: []query.NamedExpr{
				{Name: "id", Expr: query.Field("id")},
				{Name: "pad", Expr: query.Field("pad")},
			},
			Distinct: true,
		}
		// Fits 4 staged ~5KB rows + 1 live doc + output slice headers/distinct table,
		// but strictly smaller than double-charging the 4 ~5KB payloads (~40KB).
		distinctBudget := 5*docLen + 4096
		if distinctBudget >= 8*docLen {
			t.Fatalf("unexpected docLen=%d", docLen)
		}
		cpDistinct, err := query.Compile(col, mgr, distinctPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: distinctBudget,
		})
		if err != nil {
			t.Fatalf("Compile distinctPlan: %v", err)
		}
		resDistinct, err := cpDistinct.Execute(ctx)
		if err != nil || len(resDistinct.Rows) != 4 {
			t.Fatalf("borrowed-payload DISTINCT under %d (docLen=%d) got (rows=%d, err=%v), want (4, nil)", distinctBudget, docLen, len(resDistinct.Rows), err)
		}

		// (i) PRRT_kwDOWSOVKs7KaLa6: template-v1 expanded JSON is charged against
		//     the shared indexed scan budget alongside stored template bytes.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_tpl_expand_budget",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatTemplateV1},
		}); err != nil {
			t.Fatalf("CreateCollection ar_tpl_expand_budget: %v", err)
		}
		tplCol, _ := mgr.OpenCollection("ar_tpl_expand_budget")
		if _, err := tplCol.CreateIndex(collections.IndexDefinition{
			Name:  "idx_grp",
			Field: "grp",
		}); err != nil {
			t.Fatalf("CreateIndex tpl: %v", err)
		}
		// Build JSON with many long repeated keys so stored template-v1 is tiny while
		// expanded JSON is ~8 KiB.
		var sb strings.Builder
		sb.WriteString(`{"grp":"g","id":1`)
		for fi := 0; fi < 40; fi++ {
			fmt.Fprintf(&sb, `,"very_long_template_field_name_%02d_%s":%d`, fi, strings.Repeat("k", 160), fi)
		}
		sb.WriteByte('}')
		expandedJSON := []byte(sb.String())
		tplEnv, err := collections.EncodeTemplateV1DocumentJSON(expandedJSON)
		if err != nil {
			t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
		}
		if _, err := tplCol.Insert([]byte("t1"), tplEnv); err != nil {
			t.Fatalf("Insert tpl t1: %v", err)
		}
		if _, err := tplCol.Insert([]byte("t2"), tplEnv); err != nil {
			t.Fatalf("Insert tpl t2: %v", err)
		}
		storedTpl, _, _ := tplCol.GetInto([]byte("t2"), nil)
		// Budget larger than stored template bytes, strictly smaller than expanded JSON.
		tplTightBudget := int64(len(storedTpl)) + 1024
		if tplTightBudget >= int64(len(expandedJSON)) {
			t.Fatalf("expected template compression: stored=%d expanded=%d", len(storedTpl), len(expandedJSON))
		}
		tplPlan := query.QueryPlan{
			CollectionName: "ar_tpl_expand_budget",
			Filter: query.And(
				query.Eq(query.Field("grp"), query.Lit(query.StringValue("g"))),
				query.Gt(query.Call("LENGTH", query.Field(query.PrimaryRawDocField)), query.Lit(query.Int64Value(0))),
			),
			PostProject: []query.NamedExpr{
				{Name: "id", Expr: query.Field("id")},
			},
		}
		cpTpl, err := query.Compile(tplCol, mgr, tplPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: tplTightBudget,
		})
		if err != nil {
			t.Fatalf("Compile tplPlan: %v", err)
		}
		if _, err := cpTpl.Execute(ctx); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("template-v1 expanded JSON (%dB, stored=%dB) under budget %d err = %v, want ErrMemoryLimitExceeded", len(expandedJSON), len(storedTpl), tplTightBudget, err)
		}

		// (j) PRRT_kwDOWSOVKs7KafDx: MaxDecodeBytes bounds external pointer
		//     reads BEFORE decoding (including candidate 0), rejecting oversized
		//     pointers with PointerSortedReads == 0.
		diagUnder, err := col.VisitRowsWithIndexes(ctx, collections.IndexedRowQueryRequest{
			Predicates:     []collections.IndexedScalarPredicate{{IndexName: "idx_grp", Op: collections.IndexedPredicateEq, Value: "g"}},
			ProjectFields:  []string{"id"},
			IncludeRawDoc:  true,
			MaxDecodeBytes: docLen - 1,
		}, func(r collections.IndexedRowResult) (bool, error) {
			return true, nil
		})
		if !errors.Is(err, collections.ErrIndexedRawDocBudgetExceeded) || diagUnder.PointerSortedReads != 0 {
			t.Fatalf("VisitRowsWithIndexes(MaxDecodeBytes=%d) on %dB pointer docs got (PointerSortedReads=%d, err=%v), want (0, ErrIndexedRawDocBudgetExceeded)", docLen-1, docLen, diagUnder.PointerSortedReads, err)
		}
		var exactVisited int
		diagExact, err := col.VisitRowsWithIndexes(ctx, collections.IndexedRowQueryRequest{
			Predicates:     []collections.IndexedScalarPredicate{{IndexName: "idx_grp", Op: collections.IndexedPredicateEq, Value: "g"}},
			ProjectFields:  []string{"id"},
			IncludeRawDoc:  true,
			MaxDecodeBytes: docLen,
		}, func(r collections.IndexedRowResult) (bool, error) {
			exactVisited++
			return true, nil
		})
		if err != nil || exactVisited != 4 || diagExact.PointerSortedReads != 4 {
			t.Fatalf("VisitRowsWithIndexes(MaxDecodeBytes=%d) got (visited=%d, ptrReads=%d, err=%v), want (4, 4, nil)", docLen, exactVisited, diagExact.PointerSortedReads, err)
		}

		// (k) PRRT_kwDOWSOVKs7KafD2: exact zero-alloc TemplateV1 JSON sizing
		//     must NOT falsely reject small-integer documents whose stored 8-byte
		//     int64 representation + key names exceeds the actual JSON length,
		//     and must accurately reject escaped strings that expand past budget.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_tpl_exact_size",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatTemplateV1},
		}); err != nil {
			t.Fatalf("CreateCollection ar_tpl_exact_size: %v", err)
		}
		intTplCol, _ := mgr.OpenCollection("ar_tpl_exact_size")
		if _, err := intTplCol.CreateIndex(collections.IndexDefinition{
			Name:  "idx_grp",
			Field: "grp",
		}); err != nil {
			t.Fatalf("CreateIndex intTpl: %v", err)
		}
		var intSB strings.Builder
		intSB.WriteString(`{"grp":"g","id":1`)
		for fi := 0; fi < 24; fi++ {
			fmt.Fprintf(&intSB, `,"f%02d":0`, fi)
		}
		intSB.WriteByte('}')
		smallIntJSON := []byte(intSB.String())
		smallIntEnv, err := collections.EncodeTemplateV1DocumentJSON(smallIntJSON)
		if err != nil {
			t.Fatalf("EncodeTemplateV1DocumentJSON smallInt: %v", err)
		}
		if _, err := intTplCol.Insert([]byte("i1"), smallIntEnv); err != nil {
			t.Fatalf("Insert smallInt: %v", err)
		}
		storedSmallInt, _, _ := intTplCol.GetInto([]byte("i1"), nil)
		// Escaped string expansion: quotes double in JSON. Insert BEFORE
		// opening intMat so its MVCC snapshot includes both templates.
		escJSON := []byte(fmt.Sprintf(`{"grp":"e","id":2,"s":"%s"}`, strings.Repeat(`\"`, 300)))
		escEnv, err := collections.EncodeTemplateV1DocumentJSON(escJSON)
		if err != nil {
			t.Fatalf("EncodeTemplateV1DocumentJSON esc: %v", err)
		}
		if _, err := intTplCol.Insert([]byte("i2"), escEnv); err != nil {
			t.Fatalf("Insert esc: %v", err)
		}
		storedEsc, _, _ := intTplCol.GetInto([]byte("i2"), nil)
		// Sanity: even for compact single-digit ints, stored bytes + field-name
		// bytes exceeds exact JSON length, so heuristic sizing would over-estimate.
		intMat, err := intTplCol.NewStoredDocumentJSONMaterializer()
		if err != nil {
			t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
		}
		defer intMat.Close()
		wantSmallIntJSON, err := intMat.MaterializeJSONInto(nil, storedSmallInt)
		if err != nil {
			t.Fatalf("MaterializeJSONInto smallInt: %v", err)
		}
		gotExact, err := intMat.MaterializeJSONIntoWithMaxBytes(nil, storedSmallInt, int64(len(wantSmallIntJSON)))
		if err != nil || string(gotExact) != string(wantSmallIntJSON) || cap(gotExact) != len(wantSmallIntJSON) {
			t.Fatalf("MaterializeJSONIntoWithMaxBytes(exact=%d) got (len=%d cap=%d err=%v)", len(wantSmallIntJSON), len(gotExact), cap(gotExact), err)
		}
		if _, err := intMat.MaterializeJSONIntoWithMaxBytes(nil, storedSmallInt, int64(len(wantSmallIntJSON)-1)); !errors.Is(err, collections.ErrIndexedRawDocBudgetExceeded) {
			t.Fatalf("MaterializeJSONIntoWithMaxBytes(exact-1) err = %v, want ErrIndexedRawDocBudgetExceeded", err)
		}
		if _, err := intMat.MaterializeJSONIntoWithMaxBytes(nil, storedEsc, int64(len(escJSON)-1)); !errors.Is(err, collections.ErrIndexedRawDocBudgetExceeded) {
			t.Fatalf("MaterializeJSONIntoWithMaxBytes(escaped-1=%d) err = %v, want ErrIndexedRawDocBudgetExceeded", len(escJSON)-1, err)
		}
		if gotEsc, err := intMat.MaterializeJSONIntoWithMaxBytes(nil, storedEsc, int64(len(escJSON))); err != nil || len(gotEsc) != len(escJSON) {
			t.Fatalf("MaterializeJSONIntoWithMaxBytes(escaped=%d) got (len=%d, err=%v)", len(escJSON), len(gotEsc), err)
		}
		// End-to-end query with budget strictly below old heuristic
		// (stored + stored + jsonNameBytes) yet above stored + exact JSON + tiny output.
		exactQueryBudget := int64(len(storedSmallInt)) + int64(len(smallIntJSON)) + 192
		intPlan := query.QueryPlan{
			CollectionName: "ar_tpl_exact_size",
			Filter: query.And(
				query.Eq(query.Field("grp"), query.Lit(query.StringValue("g"))),
				query.Gt(query.Call("LENGTH", query.Field(query.PrimaryRawDocField)), query.Lit(query.Int64Value(0))),
			),
			PostProject: []query.NamedExpr{
				{Name: "id", Expr: query.Field("id")},
			},
		}
		cpIntExact, err := query.Compile(intTplCol, mgr, intPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: exactQueryBudget,
		})
		if err != nil {
			t.Fatalf("Compile intPlan: %v", err)
		}
		resIntExact, err := cpIntExact.Execute(ctx)
		if err != nil || len(resIntExact.Rows) != 1 || resIntExact.Rows[0].Values[0].I64 != 1 {
			t.Fatalf("small-int template-v1 query under exact budget %d got (rows=%+v, err=%v), want 1 row id=1", exactQueryBudget, resIntExact, err)
		}

		// (l) PRRT_kwDOWSOVKs7KafD7: indexed lookup Strategy 2 bounds TemplateV1
		//     expansion in decodeLookupRawDoc / decodeDocumentAsObjectOpts.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_tpl_lk_left",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_tpl_lk_left: %v", err)
		}
		tplLeftCol, _ := mgr.OpenCollection("ar_tpl_lk_left")
		if _, err := tplLeftCol.Insert([]byte("l1"), []byte(`{"grp":"g"}`)); err != nil {
			t.Fatalf("Insert tplLeftCol: %v", err)
		}
		tplLookupPlan := query.QueryPlan{
			CollectionName: "ar_tpl_lk_left",
			Lookup: &query.LookupSpec{
				ForeignCollection: "ar_tpl_expand_budget",
				LocalField:        "grp",
				ForeignField:      "grp",
				As:                "r",
				ForeignFields:     []string{"id"},
				RawDocAs:          "raw",
				RawDocFields:      []string{"id"},
				JoinKind:          query.JoinInner,
			},
			PostProject: []query.NamedExpr{
				{Name: "id", Expr: query.Field("r.id")},
			},
		}
		cpTplLkTight, err := query.Compile(tplLeftCol, mgr, tplLookupPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: tplTightBudget,
		})
		if err != nil {
			t.Fatalf("Compile tplLookupPlan tight: %v", err)
		}
		if _, err := cpTplLkTight.Execute(ctx); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("indexed lookup TemplateV1 expansion (%dB) under budget %d err = %v, want ErrMemoryLimitExceeded", len(expandedJSON), tplTightBudget, err)
		}
		cpTplLkOK, err := query.Compile(tplLeftCol, mgr, tplLookupPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: int64(len(expandedJSON))*2 + 8192,
		})
		if err != nil {
			t.Fatalf("Compile tplLookupPlan ok: %v", err)
		}
		resTplLkOK, err := cpTplLkOK.Execute(ctx)
		if err != nil || len(resTplLkOK.Rows) != 2 {
			t.Fatalf("indexed lookup TemplateV1 with sufficient budget got (rows=%d, err=%v), want (2, nil)", len(resTplLkOK.Rows), err)
		}

		// (m) Cross-file #1: direct slab-backed indexed scan charges allocated
		//     valSlab capacity before allocating and sizes slabs to remaining budget.
		wideProj := make([]query.NamedExpr, 64)
		for wi := 0; wi < 64; wi++ {
			wideProj[wi] = query.NamedExpr{Name: fmt.Sprintf("c%02d", wi), Expr: query.Field("id")}
		}
		widePlan := query.QueryPlan{
			CollectionName: "ar_tpl_exact_size",
			Filter:         query.Eq(query.Field("grp"), query.Lit(query.StringValue("g"))),
			PostProject:    wideProj,
		}
		// 1 row × 64 Value slots ≈ 2.5-3.5 KiB; 1024B cannot fit even a 1-row slab!
		cpWideFail, err := query.Compile(intTplCol, mgr, widePlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: 1024,
		})
		if err != nil {
			t.Fatalf("Compile widePlan fail: %v", err)
		}
		if _, err := cpWideFail.Execute(ctx); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("64-col wide indexed scan under 1024B err = %v, want ErrMemoryLimitExceeded", err)
		}
		// 8192B fits a 1-row (or 2-row) slab, whereas an unbudgeted 64-row slab (~196 KiB) would exceed it.
		cpWideOK, err := query.Compile(intTplCol, mgr, widePlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: 8192,
		})
		if err != nil {
			t.Fatalf("Compile widePlan ok: %v", err)
		}
		resWideOK, err := cpWideOK.Execute(ctx)
		if err != nil {
			t.Fatalf("64-col wide indexed scan under 8192B err = %v", err)
		}
		if len(resWideOK.Rows) != 1 || len(resWideOK.Rows[0].Values) != 64 {
			t.Fatalf("64-col wide indexed scan under 8192B got rows=%d, want 1 row × 64 cols", len(resWideOK.Rows))
		}

		// (n) Cross-file #2: indexed scan scratch (DocBuf / RowArena) is released
		//     before staged ORDER BY finalization runs.
		tplOrderPlan := query.QueryPlan{
			CollectionName: "ar_tpl_expand_budget",
			Filter: query.And(
				query.Eq(query.Field("grp"), query.Lit(query.StringValue("g"))),
				query.Gt(query.Call("LENGTH", query.Field(query.PrimaryRawDocField)), query.Lit(query.Int64Value(0))),
			),
			OrderBy: []query.OrderBySpec{{Expr: query.Field("id"), Desc: true}},
			PostProject: []query.NamedExpr{
				{Name: "id", Expr: query.Field("id")},
			},
		}
		// Fits 1 stored doc + 1 expanded JSON (~8 KiB) + tiny staged rows/sort keys,
		// verifying DocBuf is released cleanly before staged ORDER BY finalization.
		tplOrderBudget := int64(len(storedTpl)) + int64(len(expandedJSON)) + 2048
		cpTplOrder, err := query.Compile(tplCol, mgr, tplOrderPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: tplOrderBudget,
		})
		if err != nil {
			t.Fatalf("Compile tplOrderPlan: %v", err)
		}
		resTplOrder, err := cpTplOrder.Execute(ctx)
		if err != nil {
			t.Fatalf("staged ORDER BY on TemplateV1 under %d err = %v", tplOrderBudget, err)
		}
		if len(resTplOrder.Rows) != 2 {
			t.Fatalf("staged ORDER BY on TemplateV1 under %d got rows=%d, want 2", tplOrderBudget, len(resTplOrder.Rows))
		}

		// (o) PRRT_kwDOWSOVKs7Kaqo4 & PRRT_kwDOWSOVKs7Kaqo-: ordered QueryRowsWithIndexes
		//     with IncludeRawDoc uses single query-scoped RLS authorization and
		//     never returns a denied row with empty RawDoc, and labels DocFormat
		//     consistently with the unordered path.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_ordered_refetch_rls",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatTemplateV1},
		}); err != nil {
			t.Fatalf("CreateCollection ar_ordered_refetch_rls: %v", err)
		}
		ordCol, _ := mgr.OpenCollection("ar_ordered_refetch_rls")
		if _, err := ordCol.CreateIndex(collections.IndexDefinition{Name: "idx_grp", Field: "grp"}); err != nil {
			t.Fatalf("CreateIndex ordCol: %v", err)
		}
		for i, ten := range []string{"ta", "tb", "ta"} {
			rawJSON := []byte(fmt.Sprintf(`{"grp":"g","id":%d,"tenant":"%s"}`, i+1, ten))
			env, err := collections.EncodeTemplateV1DocumentJSON(rawJSON)
			if err != nil {
				t.Fatalf("EncodeTemplateV1DocumentJSON ord %d: %v", i, err)
			}
			if _, err := ordCol.Insert([]byte(fmt.Sprintf("o%d", i+1)), env); err != nil {
				t.Fatalf("Insert ord %d: %v", i, err)
			}
		}
		// Pass 1 authorizes every candidate on the pinned view; Pass 2 must NOT
		// re-run stateful RLS predicates after OFFSET/LIMIT, so both authorized
		// rows (id=1 and id=3) are returned with exactly 1 predicate call per
		// candidate (3 total for 3 rows, never 5).
		var checks int
		mgr.SetCollectionRLSPolicy("ar_ordered_refetch_rls", collections.RLSPolicy{
			Enabled:     true,
			TenantField: "tenant",
			ReadPredicate: func(_ context.Context, p collections.Principal, doc []byte) (bool, error) {
				checks++
				if !strings.Contains(string(doc), `"tenant":"`+p.TenantID+`"`) {
					return false, nil
				}
				return true, nil
			},
		})
		ordCtx := collections.WithPrincipal(ctx, collections.Principal{TenantID: "ta"})
		ordRes, err := ordCol.QueryRowsWithIndexes(ordCtx, collections.IndexedRowQueryRequest{
			Predicates:    []collections.IndexedScalarPredicate{{IndexName: "idx_grp", Op: collections.IndexedPredicateEq, Value: "g"}},
			ProjectFields: []string{"id"},
			OrderBy:       []collections.SortSpec{{Field: "id", Desc: false}},
			IncludeRawDoc: true,
		})
		if err != nil {
			t.Fatalf("ordered QueryRowsWithIndexes RLS: %v", err)
		}
		for _, r := range ordRes.Rows {
			if len(r.RawDoc) == 0 {
				t.Fatalf("ordered QueryRowsWithIndexes returned row %q with empty RawDoc", string(r.ID))
			}
			if r.DocFormat != collections.DocumentFormatTemplateV1 {
				t.Fatalf("ordered QueryRowsWithIndexes DocFormat = %q, want %q", r.DocFormat, collections.DocumentFormatTemplateV1)
			}
		}
		if len(ordRes.Rows) != 2 || ordRes.Rows[0].Values[0].Int64 != 1 || ordRes.Rows[1].Values[0].Int64 != 3 || checks != 3 {
			t.Fatalf("ordered QueryRowsWithIndexes single-pass RLS got (rows=%+v, checks=%d), want ([id=1, id=3], checks=3)", ordRes.Rows, checks)
		}

		// (p) Cross-file: Offset/OrderBy with MaxDecodeBytes > 0 routes through
		//     the budget-aware indexed path and rejects oversized pointers before decode.
		if lateRes, err := col.QueryRowsWithIndexes(ctx, collections.IndexedRowQueryRequest{
			Predicates:     []collections.IndexedScalarPredicate{{IndexName: "idx_grp", Op: collections.IndexedPredicateEq, Value: "g"}},
			ProjectFields:  []string{"id"},
			Offset:         1,
			MaxDecodeBytes: docLen - 1,
		}); !errors.Is(err, collections.ErrIndexedRawDocBudgetExceeded) || lateRes.Diagnostics.PointerSortedReads != 0 {
			t.Fatalf("Offset+MaxDecodeBytes got (ptrReads=%d, err=%v), want (0, ErrIndexedRawDocBudgetExceeded)", lateRes.Diagnostics.PointerSortedReads, err)
		}

		// (q) PRRT_kwDOWSOVKs7KbPeF & PRRT_kwDOWSOVKs7KbbEx: RemainingDecodeBytes
		//     tightens pre-decode bound dynamically after earlier rows retain memory.
		var dynCalls int
		dynDiag, err := col.VisitRowsWithIndexes(ctx, collections.IndexedRowQueryRequest{
			Predicates:    []collections.IndexedScalarPredicate{{IndexName: "idx_grp", Op: collections.IndexedPredicateEq, Value: "g"}},
			ProjectFields: []string{"id"},
			IncludeRawDoc: true,
			RemainingDecodeBytes: func() (int64, error) {
				dynCalls++
				if dynCalls == 1 {
					return docLen, nil
				}
				return docLen - 1, nil
			},
		}, func(r collections.IndexedRowResult) (bool, error) {
			return true, nil
		})
		if !errors.Is(err, collections.ErrIndexedRawDocBudgetExceeded) || dynDiag.PointerSortedReads != 1 {
			t.Fatalf("RemainingDecodeBytes tightening on row 2 got (ptrReads=%d, err=%v), want (1, ErrIndexedRawDocBudgetExceeded)", dynDiag.PointerSortedReads, err)
		}

		// (r) PRRT_kwDOWSOVKs7KbPeK: MaxScanDocs counts candidates BEFORE RLS filtering.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_maxscan_rls",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_maxscan_rls: %v", err)
		}
		msCol, _ := mgr.OpenCollection("ar_maxscan_rls")
		if _, err := msCol.CreateIndex(collections.IndexDefinition{Name: "idx_grp", Field: "grp"}); err != nil {
			t.Fatalf("CreateIndex msCol: %v", err)
		}
		for i := 0; i < 5; i++ {
			ten := "tb"
			if i == 4 {
				ten = "ta"
			}
			if _, err := msCol.Insert([]byte(fmt.Sprintf("m%d", i)), []byte(fmt.Sprintf(`{"grp":"g","id":%d,"tenant":"%s"}`, i+1, ten))); err != nil {
				t.Fatalf("Insert msCol %d: %v", i, err)
			}
		}
		mgr.SetCollectionRLSPolicy("ar_maxscan_rls", collections.RLSPolicy{Enabled: true, TenantField: "tenant"})
		msPlan := query.QueryPlan{
			CollectionName: "ar_maxscan_rls",
			Filter:         query.Eq(query.Field("grp"), query.Lit(query.StringValue("g"))),
			PostProject:    []query.NamedExpr{{Name: "id", Expr: query.Field("id")}},
		}
		cpMS, err := query.Compile(msCol, mgr, msPlan, query.QueryOptions{
			NullSemantics: query.NullSemanticsSQL,
			MaxScanDocs:   2,
		})
		if err != nil {
			t.Fatalf("Compile msPlan: %v", err)
		}
		if _, err := cpMS.Execute(collections.WithPrincipal(ctx, collections.Principal{TenantID: "ta"})); !errors.Is(err, query.ErrScanLimitExceeded) {
			t.Fatalf("MaxScanDocs=2 across 4 RLS-denied docs err = %v, want ErrScanLimitExceeded", err)
		}

		// (s) PRRT_kwDOWSOVKs7KbbEq: context cancellation during ordered IncludeRawDoc
		//     external-pointer refetch aborts with context.Canceled instead of returning success.
		cancelCtx, cancel := context.WithCancel(ctx)
		var cancelRemCalls int
		if _, err := col.QueryRowsWithIndexes(cancelCtx, collections.IndexedRowQueryRequest{
			Predicates:    []collections.IndexedScalarPredicate{{IndexName: "idx_grp", Op: collections.IndexedPredicateEq, Value: "g"}},
			ProjectFields: []string{"id"},
			OrderBy:       []collections.SortSpec{{Field: "id", Desc: false}},
			IncludeRawDoc: true,
			RemainingDecodeBytes: func() (int64, error) {
				cancelRemCalls++
				// Pass 1 reads 4 external-pointer candidates; cancel during pass 2 page refetch.
				if cancelRemCalls == 5 {
					cancel()
					return 1 << 20, nil
				}
				return 1 << 20, nil
			},
		}); !errors.Is(err, context.Canceled) {
			t.Fatalf("ordered IncludeRawDoc canceled during refetch err = %v (cancelRemCalls=%d), want context.Canceled", err, cancelRemCalls)
		}
		cancel()

		// (t) PRRT_kwDOWSOVKs7KbnjZ & PRRT_kwDOWSOVKs7KbqoE: indexed scan with
		//     LIMIT + positive OFFSET under default QueryOptions (visitor path)
		//     must succeed and return the exact paginated slice.
		pagePlan := query.QueryPlan{
			CollectionName: "ar_ptr_budget",
			Filter:         query.Eq(query.Field("grp"), query.Lit(query.StringValue("g"))),
			PostProject:    []query.NamedExpr{{Name: "id", Expr: query.Field("id")}},
			Offset:         1,
			Limit:          2,
		}
		cpPage, err := query.Compile(col, mgr, pagePlan, query.QueryOptions{
			NullSemantics: query.NullSemanticsSQL,
		})
		if err != nil {
			t.Fatalf("Compile pagePlan: %v", err)
		}
		resPage, err := cpPage.Execute(ctx)
		if err != nil {
			t.Fatalf("indexed LIMIT+OFFSET under default options err = %v", err)
		}
		if len(resPage.Rows) != 2 || resPage.Rows[0].Values[0].I64 != 2 || resPage.Rows[1].Values[0].I64 != 3 {
			t.Fatalf("indexed LIMIT 2 OFFSET 1 rows = %+v, want ids [2, 3]", resPage.Rows)
		}

		// (u) PRRT_kwDOWSOVKs7Kbnji & CodeRabbit 5097820001: empty indexed lookup
		//     when MaxScanDocs is already exhausted by the primary row must succeed
		//     with 0 foreign reads (using a subtest-local indexed foreign fixture).
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_empty_lk_left",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_empty_lk_left: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_empty_lk_right",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_empty_lk_right: %v", err)
		}
		emptyLkLeft, _ := mgr.OpenCollection("ar_empty_lk_left")
		emptyLkRight, _ := mgr.OpenCollection("ar_empty_lk_right")
		if _, err := emptyLkRight.CreateIndex(collections.IndexDefinition{
			Name:      "idx_fk",
			Field:     "fk",
			ValueType: collections.IndexValueBSONOrderedV2,
		}); err != nil {
			t.Fatalf("CreateIndex ar_empty_lk_right: %v", err)
		}
		if _, err := emptyLkLeft.Insert([]byte("el1"), []byte(`{"fk":"no_such_key"}`)); err != nil {
			t.Fatalf("Insert emptyLkLeft: %v", err)
		}
		emptyLkPlan := query.QueryPlan{
			CollectionName: "ar_empty_lk_left",
			Lookup: &query.LookupSpec{
				ForeignCollection: "ar_empty_lk_right",
				LocalField:        "fk",
				ForeignField:      "fk",
				As:                "r",
				JoinKind:          query.JoinLeft,
			},
			PostProject: []query.NamedExpr{
				{Name: "fk", Expr: query.Field("fk")},
				{Name: "r", Expr: query.Field("r")},
			},
		}
		cpEmptyLk, err := query.Compile(emptyLkLeft, mgr, emptyLkPlan, query.QueryOptions{
			NullSemantics: query.NullSemanticsSQL,
			MaxScanDocs:   1,
		})
		if err != nil {
			t.Fatalf("Compile emptyLkPlan: %v", err)
		}
		resEmptyLk, err := cpEmptyLk.Execute(collections.WithPrincipal(ctx, collections.Principal{AllowBypass: true}))
		if err != nil || len(resEmptyLk.Rows) != 1 || resEmptyLk.Rows[0].Values[1].Kind != query.KindNull {
			t.Fatalf("empty LEFT JOIN with MaxScanDocs=1 got (rows=%+v, err=%v), want 1 null-extended row", resEmptyLk, err)
		}

		// (v) PRRT_kwDOWSOVKs7KbqoK & Cross-file #1: structured field projection
		//     reuses pinned-snapshot RawDoc without live rereads or double MaxScanDocs.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_struct_proj",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_struct_proj: %v", err)
		}
		spCol, _ := mgr.OpenCollection("ar_struct_proj")
		if _, err := spCol.CreateIndex(collections.IndexDefinition{Name: "idx_grp", Field: "grp"}); err != nil {
			t.Fatalf("CreateIndex spCol: %v", err)
		}
		_, _ = spCol.Insert([]byte("s1"), []byte(`{"grp":"g","id":1,"tags":["a","b"]}`))
		_, _ = spCol.Insert([]byte("s2"), []byte(`{"grp":"g","id":2,"tags":["c"]}`))
		spPlan := query.QueryPlan{
			CollectionName: "ar_struct_proj",
			Filter:         query.Eq(query.Field("grp"), query.Lit(query.StringValue("g"))),
			PostProject: []query.NamedExpr{
				{Name: "id", Expr: query.Field("id")},
				{Name: "tags", Expr: query.Field("tags")},
			},
		}
		cpSP, err := query.Compile(spCol, mgr, spPlan, query.QueryOptions{
			NullSemantics: query.NullSemanticsSQL,
			MaxScanDocs:   2,
		})
		if err != nil {
			t.Fatalf("Compile spPlan: %v", err)
		}
		resSP, err := cpSP.Execute(ctx)
		if err != nil || len(resSP.Rows) != 2 || resSP.Stats.PrimaryDocsRead != 2 {
			t.Fatalf("structured indexed projection with MaxScanDocs=2 got (rows=%d, primaryReads=%d, err=%v), want (2, 2, nil)", len(resSP.Rows), resSP.Stats.PrimaryDocsRead, err)
		}

		// (w) PRRT_kwDOWSOVKs7KbqoU: projection-only indexed scan bounds primary
		//     document decode against MaxMemoryBytes even when !scanNeedsRawDoc.
		projOnlyBoundPlan := query.QueryPlan{
			CollectionName: "ar_ptr_budget",
			Filter:         query.Eq(query.Field("grp"), query.Lit(query.StringValue("g"))),
			PostProject:    []query.NamedExpr{{Name: "id", Expr: query.Field("id")}},
		}
		cpProjBound, err := query.Compile(col, mgr, projOnlyBoundPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: docLen - 1,
		})
		if err != nil {
			t.Fatalf("Compile projOnlyBoundPlan: %v", err)
		}
		if _, err := cpProjBound.Execute(ctx); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("projection-only indexed scan on %dB pointer doc under %dB err = %v, want ErrMemoryLimitExceeded", docLen, docLen-1, err)
		}

		// (x) PRRT_kwDOWSOVKs7KbqoO: ordered IncludeRawDoc page refetch enforces
		//     RemainingDecodeBytes before decoding winning documents.
		var ordRemCalls int
		if _, err := col.QueryRowsWithIndexes(ctx, collections.IndexedRowQueryRequest{
			Predicates:    []collections.IndexedScalarPredicate{{IndexName: "idx_grp", Op: collections.IndexedPredicateEq, Value: "g"}},
			ProjectFields: []string{"id"},
			OrderBy:       []collections.SortSpec{{Field: "id", Desc: false}},
			IncludeRawDoc: true,
			RemainingDecodeBytes: func() (int64, error) {
				ordRemCalls++
				// Pass 1 decodes 4 docs; shrink headroom before pass 2 page refetch.
				if ordRemCalls <= 4 {
					return docLen, nil
				}
				return docLen - 1, nil
			},
		}); !errors.Is(err, collections.ErrIndexedRawDocBudgetExceeded) {
			t.Fatalf("ordered IncludeRawDoc with shrunk RemainingDecodeBytes err = %v, want ErrIndexedRawDocBudgetExceeded", err)
		}

		// (y) PRRT_kwDOWSOVKs7Kb8F7: structured indexed projection charges live
		//     borrowed raw document bytes alongside materialized structured values.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_struct_live_charge",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_struct_live_charge: %v", err)
		}
		slcCol, _ := mgr.OpenCollection("ar_struct_live_charge")
		if _, err := slcCol.CreateIndex(collections.IndexDefinition{Name: "idx_grp", Field: "grp"}); err != nil {
			t.Fatalf("CreateIndex slcCol: %v", err)
		}
		slcRaw := []byte(fmt.Sprintf(`{"grp":"g","id":1,"meta":{"payload":"%s"}}`, strings.Repeat("M", 4096)))
		if _, err := slcCol.Insert([]byte("slc1"), slcRaw); err != nil {
			t.Fatalf("Insert slcCol: %v", err)
		}
		slcPlan := query.QueryPlan{
			CollectionName: "ar_struct_live_charge",
			Filter:         query.Eq(query.Field("grp"), query.Lit(query.StringValue("g"))),
			PostProject: []query.NamedExpr{
				{Name: "id", Expr: query.Field("id")},
				{Name: "meta", Expr: query.Field("meta")},
			},
		}
		// Budget exceeds one raw doc (~4.1 KiB) and one projected map (~4.2 KiB)
		// individually, yet cannot hold both simultaneously (~8.3 KiB).
		cpSLC, err := query.Compile(slcCol, mgr, slcPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: 6 << 10,
		})
		if err != nil {
			t.Fatalf("Compile slcPlan: %v", err)
		}
		if _, err := cpSLC.Execute(ctx); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("structured projection live raw + materialized value under 6KiB err = %v, want ErrMemoryLimitExceeded", err)
		}

		// (z) PRRT_kwDOWSOVKs7Kb8pQ: indexed Top-N accounts pre-RLS candidate
		//     reads so winner refetch cannot push total primary reads over MaxScanDocs.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_topn_rls_scan",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_topn_rls_scan: %v", err)
		}
		tnCol, _ := mgr.OpenCollection("ar_topn_rls_scan")
		if _, err := tnCol.CreateIndex(collections.IndexDefinition{Name: "idx_grp", Field: "grp"}); err != nil {
			t.Fatalf("CreateIndex tnCol: %v", err)
		}
		_, _ = tnCol.Insert([]byte("t1"), []byte(`{"grp":"g","id":1,"rank":1,"tenant":"tb","meta":{"x":1}}`))
		_, _ = tnCol.Insert([]byte("t2"), []byte(`{"grp":"g","id":2,"rank":2,"tenant":"ta","meta":{"x":2}}`))
		mgr.SetCollectionRLSPolicy("ar_topn_rls_scan", collections.RLSPolicy{Enabled: true, TenantField: "tenant"})
		tnPlan := query.QueryPlan{
			CollectionName: "ar_topn_rls_scan",
			Filter:         query.Eq(query.Field("grp"), query.Lit(query.StringValue("g"))),
			OrderBy:        []query.OrderBySpec{{Field: "rank", Desc: false}},
			Limit:          1,
			PostProject: []query.NamedExpr{
				{Name: "id", Expr: query.Field("id")},
				{Name: "meta", Expr: query.Field("meta")},
			},
		}
		cpTN, err := query.Compile(tnCol, mgr, tnPlan, query.QueryOptions{
			NullSemantics: query.NullSemanticsSQL,
			MaxScanDocs:   2,
		})
		if err != nil {
			t.Fatalf("Compile tnPlan: %v", err)
		}
		if _, err := cpTN.Execute(collections.WithPrincipal(ctx, collections.Principal{TenantID: "ta"})); !errors.Is(err, query.ErrScanLimitExceeded) {
			t.Fatalf("indexed Top-N with 1 RLS-denied + 1 allowed + winner refetch under MaxScanDocs=2 err = %v, want ErrScanLimitExceeded", err)
		}

		// (aa) PRRT_kwDOWSOVKs7Kb8F-: TemplateV1 structured lookup field extraction
		//      enforces MaxMemoryBytes on expanded JSON instead of unbounded materialization.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_tpl_struct_lk_left",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_tpl_struct_lk_left: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_tpl_struct_lk_right",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatTemplateV1},
		}); err != nil {
			t.Fatalf("CreateCollection ar_tpl_struct_lk_right: %v", err)
		}
		tlLeft, _ := mgr.OpenCollection("ar_tpl_struct_lk_left")
		tlRight, _ := mgr.OpenCollection("ar_tpl_struct_lk_right")
		if _, err := tlRight.CreateIndex(collections.IndexDefinition{Name: "idx_fk", Field: "fk", ValueType: collections.IndexValueString}); err != nil {
			t.Fatalf("CreateIndex tlRight: %v", err)
		}
		if _, err := tlLeft.Insert([]byte("l1"), []byte(`{"fk":"k2"}`)); err != nil {
			t.Fatalf("Insert tlLeft: %v", err)
		}
		// Insert two TemplateV1 docs with the same schema and long repeated keys
		// so the 2nd doc ("r2", fk="k2") compresses to a tiny stored TemplateV1
		// payload while expanding to ~8 KiB of JSON during structured lookup extraction.
		makeTplLookupDoc := func(fk string) []byte {
			var b strings.Builder
			fmt.Fprintf(&b, `{"fk":%q,"meta":{"k0":"v0"`, fk)
			for i := 0; i < 40; i++ {
				fmt.Fprintf(&b, `,"very_long_template_meta_field_%02d_%s":%d`, i, strings.Repeat("k", 160), i)
			}
			b.WriteString(`}}`)
			return []byte(b.String())
		}
		tplLkRaw1 := makeTplLookupDoc("k1")
		tplLkEnv1, err := collections.EncodeTemplateV1DocumentJSON(tplLkRaw1)
		if err != nil {
			t.Fatalf("EncodeTemplateV1DocumentJSON lookup right 1: %v", err)
		}
		if _, err := tlRight.Insert([]byte("r1"), tplLkEnv1); err != nil {
			t.Fatalf("Insert tlRight r1: %v", err)
		}
		tplLkRaw2 := makeTplLookupDoc("k2")
		tplLkEnv2, err := collections.EncodeTemplateV1DocumentJSON(tplLkRaw2)
		if err != nil {
			t.Fatalf("EncodeTemplateV1DocumentJSON lookup right 2: %v", err)
		}
		if _, err := tlRight.Insert([]byte("r2"), tplLkEnv2); err != nil {
			t.Fatalf("Insert tlRight r2: %v", err)
		}
		storedLkTpl, _, _ := tlRight.GetInto([]byte("r2"), nil)
		// Budget larger than stored compressed TemplateV1 doc (~300 B) yet strictly
		// smaller than the expanded JSON (~8 KiB), proving ensureBoundedTemplateJSON
		// enforces MaxMemoryBytes on TemplateV1 expansion during structured extraction.
		tplLkBudget := int64(len(storedLkTpl)) + 1024
		if tplLkBudget >= int64(len(tplLkRaw2)) {
			t.Fatalf("expected lookup template compression: stored=%d expanded=%d", len(storedLkTpl), len(tplLkRaw2))
		}
		tlPlan := query.QueryPlan{
			CollectionName: "ar_tpl_struct_lk_left",
			Lookup: &query.LookupSpec{
				ForeignCollection: "ar_tpl_struct_lk_right",
				LocalField:        "fk",
				ForeignField:      "fk",
				As:                "r",
				ForeignFields:     []string{"meta"},
				JoinKind:          query.JoinInner,
			},
			PostProject: []query.NamedExpr{
				{Name: "fk", Expr: query.Field("fk")},
				{Name: "meta", Expr: query.Field("r.meta")},
			},
		}
		cpTL, err := query.Compile(tlLeft, mgr, tlPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: tplLkBudget,
		})
		if err != nil {
			t.Fatalf("Compile tlPlan: %v", err)
		}
		resTL, err := cpTL.Execute(ctx)
		if !errors.Is(err, query.ErrMemoryLimitExceeded) {
			idxChk, idxErr := tlRight.QueryRowsWithIndexes(ctx, collections.IndexedRowQueryRequest{
				Predicates:    []collections.IndexedScalarPredicate{{IndexName: "idx_fk", Op: collections.IndexedPredicateIn, Values: []any{"k2"}}},
				ProjectFields: []string{"fk", "meta"},
			})
			t.Fatalf("TemplateV1 structured lookup extraction under %dB (stored=%dB expanded=%dB) rows=%d stats=%+v idxChk=(rows=%d diag=%+v err=%v) err = %v, want ErrMemoryLimitExceeded", tplLkBudget, len(storedLkTpl), len(tplLkRaw2), len(resTL.Rows), resTL.Stats, len(idxChk.Rows), idxChk.Diagnostics, idxErr, err)
		}

		// (ab) PRRT_kwDOWSOVKs7Kb8Fx: lookup accounts pre-RLS denied foreign reads
		//      into PrimaryDocsRead so MaxScanDocs holds across foreign lookup keys.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_rls_lk_left",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_rls_lk_left: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_rls_lk_right",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_rls_lk_right: %v", err)
		}
		rlLeft, _ := mgr.OpenCollection("ar_rls_lk_left")
		rlRight, _ := mgr.OpenCollection("ar_rls_lk_right")
		if _, err := rlRight.CreateIndex(collections.IndexDefinition{Name: "idx_fk", Field: "fk", ValueType: collections.IndexValueString}); err != nil {
			t.Fatalf("CreateIndex rlRight: %v", err)
		}
		_, _ = rlLeft.Insert([]byte("ll1"), []byte(`{"fk":"k1"}`))
		_, _ = rlLeft.Insert([]byte("ll2"), []byte(`{"fk":"k2"}`))
		_, _ = rlRight.Insert([]byte("rr1"), []byte(`{"fk":"k1","tenant":"tb"}`))
		_, _ = rlRight.Insert([]byte("rr2"), []byte(`{"fk":"k1","tenant":"tb"}`))
		_, _ = rlRight.Insert([]byte("rr3"), []byte(`{"fk":"k2","tenant":"ta"}`))
		mgr.SetCollectionRLSPolicy("ar_rls_lk_right", collections.RLSPolicy{Enabled: true, TenantField: "tenant"})
		rlPlan := query.QueryPlan{
			CollectionName: "ar_rls_lk_left",
			Lookup: &query.LookupSpec{
				ForeignCollection: "ar_rls_lk_right",
				LocalField:        "fk",
				ForeignField:      "fk",
				As:                "r",
				ForeignFields:     []string{"tenant"},
				JoinKind:          query.JoinInner,
			},
			PostProject: []query.NamedExpr{
				{Name: "fk", Expr: query.Field("fk")},
				{Name: "tenant", Expr: query.Field("r.tenant")},
			},
		}
		// 2 primary rows + 2 RLS-denied k1 foreign rows + 1 allowed k2 foreign row = 5 reads > MaxScanDocs=4.
		cpRL, err := query.Compile(rlLeft, mgr, rlPlan, query.QueryOptions{
			NullSemantics: query.NullSemanticsSQL,
			MaxScanDocs:   4,
		})
		if err != nil {
			t.Fatalf("Compile rlPlan: %v", err)
		}
		if _, err := cpRL.Execute(collections.WithPrincipal(ctx, collections.Principal{TenantID: "ta"})); !errors.Is(err, query.ErrScanLimitExceeded) {
			t.Fatalf("lookup with pre-RLS denied foreign reads under MaxScanDocs=4 err = %v, want ErrScanLimitExceeded", err)
		}

		// (ac) PRRT_kwDOWSOVKs7Kcio5: indexed Top-N charges live candidate raw
		//      payload against the same heap counter so candidate + heap winner
		//      combined cannot exceed MaxMemoryBytes.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_topn_live_charge",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_topn_live_charge: %v", err)
		}
		tnLiveCol, _ := mgr.OpenCollection("ar_topn_live_charge")
		if _, err := tnLiveCol.CreateIndex(collections.IndexDefinition{Name: "idx_grp", Field: "grp", ValueType: collections.IndexValueString}); err != nil {
			t.Fatalf("CreateIndex tnLiveCol: %v", err)
		}
		bigSortKey := strings.Repeat("A", 3200)
		if _, err := tnLiveCol.Insert([]byte("tl1"), []byte(fmt.Sprintf(`{"grp":"g","k":%q,"id":1}`, bigSortKey))); err != nil {
			t.Fatalf("Insert tl1: %v", err)
		}
		tnLivePlan := query.QueryPlan{
			CollectionName: "ar_topn_live_charge",
			Filter:         query.Eq(query.Field("grp"), query.Lit(query.StringValue("g"))),
			OrderBy:        []query.OrderBySpec{{Field: "k", Desc: false}},
			Limit:          1,
			PostProject:    []query.NamedExpr{{Name: "id", Expr: query.Field("id")}},
		}
		// Budget fits the raw doc (~3.25 KiB) alone and the cloned sort key (~3.2 KiB)
		// alone, yet cannot hold both live simultaneously (~6.5 KiB).
		cpTNLive, err := query.Compile(tnLiveCol, mgr, tnLivePlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: 5 << 10,
		})
		if err != nil {
			t.Fatalf("Compile tnLivePlan: %v", err)
		}
		if _, err := cpTNLive.Execute(ctx); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("indexed Top-N live candidate + heap key under 5KiB err = %v, want ErrMemoryLimitExceeded", err)
		}

		// (ad) Cross-file 6560104217: TemplateV1 structured indexed projection
		//      (!scanNeedsRawDoc) and indexed Top-N bound TemplateV1 JSON expansion
		//      before residual filtering.
		tplStructScanPlan := query.QueryPlan{
			CollectionName: "ar_tpl_struct_lk_right",
			Filter:         query.Eq(query.Field("fk"), query.Lit(query.StringValue("k2"))),
			PostProject: []query.NamedExpr{
				{Name: "fk", Expr: query.Field("fk")},
				{Name: "meta", Expr: query.Field("meta")},
			},
		}
		cpTplStructScan, err := query.Compile(tlRight, mgr, tplStructScanPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: tplLkBudget,
		})
		if err != nil {
			t.Fatalf("Compile tplStructScanPlan: %v", err)
		}
		if _, err := cpTplStructScan.Execute(ctx); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("TemplateV1 structured indexed scan under %dB err = %v, want ErrMemoryLimitExceeded", tplLkBudget, err)
		}
		tplTopNPlan := query.QueryPlan{
			CollectionName: "ar_tpl_struct_lk_right",
			Filter: query.And(
				query.Eq(query.Field("fk"), query.Lit(query.StringValue("k2"))),
				query.IsNotNull(query.Field("meta")),
			),
			OrderBy:     []query.OrderBySpec{{Field: "fk", Desc: false}},
			Limit:       1,
			PostProject: []query.NamedExpr{{Name: "fk", Expr: query.Field("fk")}},
		}
		cpTplTopN, err := query.Compile(tlRight, mgr, tplTopNPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: tplLkBudget,
		})
		if err != nil {
			t.Fatalf("Compile tplTopNPlan: %v", err)
		}
		if _, err := cpTplTopN.Execute(ctx); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("TemplateV1 indexed Top-N structured expansion under %dB err = %v, want ErrMemoryLimitExceeded", tplLkBudget, err)
		}

		// (ae) PRRT_kwDOWSOVKs7KcipA: public VisitRowsWithIndexes preserves
		//      pre-RLS DocsScanned on ErrIndexedScanLimitExceeded.
		msCtx := collections.WithPrincipal(ctx, collections.Principal{TenantID: "ta"})
		msView, err := msCol.OpenCollectionReadViewContext(msCtx)
		if err != nil {
			t.Fatalf("OpenCollectionReadViewContext msCol: %v", err)
		}
		defer func() { _ = msView.Close() }()
		errDiag, errScan := msView.VisitRowsWithIndexes(
			msCtx,
			collections.IndexedRowQueryRequest{
				Predicates:         []collections.IndexedScalarPredicate{{IndexName: "idx_grp", Op: collections.IndexedPredicateEq, Value: "g"}},
				ProjectFields:      []string{"id"},
				MaxScanDocs:        2,
				EnforceMaxScanDocs: true,
			},
			func(r collections.IndexedRowResult) (bool, error) {
				return true, nil
			},
		)
		if !errors.Is(errScan, collections.ErrIndexedScanLimitExceeded) || errDiag.DocsScanned != 2 {
			t.Fatalf("VisitRowsWithIndexes on RLS-denied ErrIndexedScanLimitExceeded got (DocsScanned=%d, err=%v), want (2, ErrIndexedScanLimitExceeded)", errDiag.DocsScanned, errScan)
		}

		// (af) CodeRabbit 5097819990: MaterializeJSONIntoWithMaxBytes on BSON
		//      with repeated 0x01 control bytes rejects before allocating megabytes.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_bson_ctrl_cap",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_bson_ctrl_cap: %v", err)
		}
		bcCol, _ := mgr.OpenCollection("ar_bson_ctrl_cap")
		bcMat, err := bcCol.NewStoredDocumentJSONMaterializer()
		if err != nil {
			t.Fatalf("NewStoredDocumentJSONMaterializer bcCol: %v", err)
		}
		defer func() { _ = bcMat.Close() }()
		ctrlBSON, err := bson.Marshal(bson.D{{Key: "s", Value: strings.Repeat("\x01", 64<<10)}})
		if err != nil {
			t.Fatalf("marshal ctrlBSON: %v", err)
		}
		if _, mErr := bcMat.MaterializeJSONIntoWithMaxBytes(nil, ctrlBSON, 64); !errors.Is(mErr, collections.ErrIndexedRawDocBudgetExceeded) {
			t.Fatalf("MaterializeJSONIntoWithMaxBytes(64) on ctrlBSON err = %v, want ErrIndexedRawDocBudgetExceeded", mErr)
		}

		// (ag) CodeRabbit 5097819997: shared foreign lookup payload across 100
		//      same-key local rows is charged once (not 100x).
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_shared_lk_left",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_shared_lk_left: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_shared_lk_right",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_shared_lk_right: %v", err)
		}
		shLeft, _ := mgr.OpenCollection("ar_shared_lk_left")
		shRight, _ := mgr.OpenCollection("ar_shared_lk_right")
		if _, err := shRight.CreateIndex(collections.IndexDefinition{Name: "idx_fk", Field: "fk", ValueType: collections.IndexValueString}); err != nil {
			t.Fatalf("CreateIndex shRight: %v", err)
		}
		for i := 0; i < 100; i++ {
			if _, err := shLeft.Insert([]byte(fmt.Sprintf("l%03d", i)), []byte(fmt.Sprintf(`{"id":%d,"fk":"same"}`, i))); err != nil {
				t.Fatalf("Insert shLeft %d: %v", i, err)
			}
		}
		if _, err := shRight.Insert([]byte("r0"), []byte(fmt.Sprintf(`{"fk":"same","big":"%s"}`, strings.Repeat("B", 1<<20)))); err != nil {
			t.Fatalf("Insert shRight: %v", err)
		}
		shPlan := query.QueryPlan{
			CollectionName: "ar_shared_lk_left",
			Lookup: &query.LookupSpec{
				ForeignCollection: "ar_shared_lk_right",
				LocalField:        "fk",
				ForeignField:      "fk",
				As:                "r",
				JoinKind:          query.JoinInner,
			},
			PostProject: []query.NamedExpr{{Name: "id", Expr: query.Field("id")}},
		}
		// 100 rows sharing one 1 MiB foreign doc must pass easily under 8 MiB
		// (would have demanded >100 MiB if charged per joined row).
		cpSh, err := query.Compile(shLeft, mgr, shPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: 8 << 20,
		})
		if err != nil {
			t.Fatalf("Compile shPlan: %v", err)
		}
		resSh, err := cpSh.Execute(ctx)
		if err != nil || len(resSh.Rows) != 100 {
			t.Fatalf("shared foreign payload lookup (100 rows x 1MiB) under 8MiB got (rows=%d, err=%v), want (100, nil)", len(resSh.Rows), err)
		}

		// (ah) PRRT_kwDOWSOVKs7KcipF: reverse physical pointer order with two
		//      >1.2 MiB docs rewinds the suffix so oversized-first-row stays singleton.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_rev_ptr_chunk",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_rev_ptr_chunk: %v", err)
		}
		rpCol, _ := mgr.OpenCollection("ar_rev_ptr_chunk")
		if _, err := rpCol.CreateIndex(collections.IndexDefinition{Name: "idx_grp", Field: "grp", ValueType: collections.IndexValueString}); err != nil {
			t.Fatalf("CreateIndex rpCol: %v", err)
		}
		bigPayload := strings.Repeat("Q", 1300<<10)
		// Insert id_b first, checkpoint, then id_a so physical offset(id_b) < offset(id_a).
		if _, err := rpCol.Insert([]byte("id_b"), []byte(fmt.Sprintf(`{"grp":"g","id":2,"pad":%q}`, bigPayload))); err != nil {
			t.Fatalf("Insert id_b: %v", err)
		}
		if err := mgr.FlushAll(); err != nil {
			t.Fatalf("FlushAll 1: %v", err)
		}
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint 1: %v", err)
		}
		if _, err := rpCol.Insert([]byte("id_a"), []byte(fmt.Sprintf(`{"grp":"g","id":1,"pad":%q}`, bigPayload))); err != nil {
			t.Fatalf("Insert id_a: %v", err)
		}
		if err := mgr.FlushAll(); err != nil {
			t.Fatalf("FlushAll 2: %v", err)
		}
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint 2: %v", err)
		}
		var rpIDs []string
		if _, err := rpCol.VisitRowsWithIndexes(ctx, collections.IndexedRowQueryRequest{
			Predicates:    []collections.IndexedScalarPredicate{{IndexName: "idx_grp", Op: collections.IndexedPredicateEq, Value: "g"}},
			ProjectFields: []string{"id"},
			IncludeRawDoc: true,
		}, func(r collections.IndexedRowResult) (bool, error) {
			rpIDs = append(rpIDs, string(r.ID))
			return true, nil
		}); err != nil || len(rpIDs) != 2 || rpIDs[0] != "id_a" || rpIDs[1] != "id_b" {
			t.Fatalf("reverse-pointer singleton chunk VisitRowsWithIndexes got (ids=%v, err=%v), want ([id_a id_b], nil)", rpIDs, err)
		}

		// (ai) PRRT_kwDOWSOVKs7Kc23i: ordered IncludeRawDoc subtracts already-retained
		//      pageRawBytes from RemainingDecodeBytes headroom so two winners that fit
		//      individually cannot together exceed reported live headroom.
		if _, err := col.QueryRowsWithIndexes(ctx, collections.IndexedRowQueryRequest{
			Predicates:    []collections.IndexedScalarPredicate{{IndexName: "idx_grp", Op: collections.IndexedPredicateEq, Value: "g"}},
			ProjectFields: []string{"id"},
			OrderBy:       []collections.SortSpec{{Field: "id", Desc: false}},
			Limit:         2,
			IncludeRawDoc: true,
			RemainingDecodeBytes: func() (int64, error) {
				return docLen + 64, nil
			},
		}); !errors.Is(err, collections.ErrIndexedRawDocBudgetExceeded) {
			t.Fatalf("ordered IncludeRawDoc 2x %dB winners under %dB RemainingDecodeBytes err = %v, want ErrIndexedRawDocBudgetExceeded", docLen, docLen+64, err)
		}

		// (aj) PRRT_kwDOWSOVKs7Kc23W: canonical ExtJSON of many BSON int32 fields
		//      ($numberInt wrappers) is rejected before growing output past maxBytes.
		intDoc := make(bson.D, 0, 200)
		for i := 0; i < 200; i++ {
			intDoc = append(intDoc, bson.E{Key: fmt.Sprintf("k%d", i), Value: int32(i)})
		}
		manyIntsBSON, err := bson.Marshal(intDoc)
		if err != nil {
			t.Fatalf("marshal manyIntsBSON: %v", err)
		}
		if _, mErr := bcMat.MaterializeJSONIntoWithMaxBytes(nil, manyIntsBSON, 1024); !errors.Is(mErr, collections.ErrIndexedRawDocBudgetExceeded) {
			t.Fatalf("MaterializeJSONIntoWithMaxBytes(1024) on 200-int32 BSON err = %v, want ErrIndexedRawDocBudgetExceeded", mErr)
		}

		// (ak) PRRT_kwDOWSOVKs7Kc230: lookup BSON decode enforces remaining query
		//      memory budget during recursive nested-array conversion for both
		//      whole-document and selected-field lookups.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_bson_arr_lk_left",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_bson_arr_lk_left: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_bson_arr_lk_right",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_bson_arr_lk_right: %v", err)
		}
		baLeft, _ := mgr.OpenCollection("ar_bson_arr_lk_left")
		baRight, _ := mgr.OpenCollection("ar_bson_arr_lk_right")
		if _, err := baRight.CreateIndex(collections.IndexDefinition{Name: "idx_fk", Field: "fk", ValueType: collections.IndexValueBSONOrderedV2}); err != nil {
			t.Fatalf("CreateIndex baRight: %v", err)
		}
		baLDoc, _ := bson.Marshal(bson.D{{Key: "fk", Value: "k1"}})
		_, _ = baLeft.Insert([]byte("l1"), baLDoc)
		// Compact BSON array (~2.2 KiB raw) expands to >300 Value slots (>19 KiB).
		arr := make(bson.A, 300)
		for i := range arr {
			arr[i] = int32(i)
		}
		baRDoc, _ := bson.Marshal(bson.D{{Key: "fk", Value: "k1"}, {Key: "arr", Value: arr}})
		_, _ = baRight.Insert([]byte("r1"), baRDoc)
		for _, selected := range []bool{false, true} {
			lkSpec := &query.LookupSpec{
				ForeignCollection: "ar_bson_arr_lk_right",
				LocalField:        "fk",
				ForeignField:      "fk",
				As:                "r",
				RawDocAs:          "raw",
				JoinKind:          query.JoinInner,
			}
			if selected {
				lkSpec.ForeignFields = []string{"fk"}
				lkSpec.RawDocFields = []string{"arr"}
			}
			baPlan := query.QueryPlan{
				CollectionName: "ar_bson_arr_lk_left",
				Lookup:         lkSpec,
				PostProject:    []query.NamedExpr{{Name: "fk", Expr: query.Field("fk")}},
			}
			cpBA, err := query.Compile(baLeft, mgr, baPlan, query.QueryOptions{
				NullSemantics:  query.NullSemanticsSQL,
				MaxMemoryBytes: 8 << 10,
			})
			if err != nil {
				t.Fatalf("Compile baPlan(selected=%v): %v", selected, err)
			}
			if _, err := cpBA.Execute(ctx); !errors.Is(err, query.ErrMemoryLimitExceeded) {
				t.Fatalf("BSON nested-array lookup(selected=%v) under 8KiB err = %v, want ErrMemoryLimitExceeded", selected, err)
			}
		}

		// (al) Codex PRRT_kwDOWSOVKs7Kc46T: JoinLeftArray against missing foreign
		//      collection returns retained input memory so subsequent GROUP BY
		//      cannot double-spend MaxMemoryBytes.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_missing_lk_gb",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_missing_lk_gb: %v", err)
		}
		mgCol, _ := mgr.OpenCollection("ar_missing_lk_gb")
		if _, err := mgCol.Insert([]byte("m1"), []byte(fmt.Sprintf(`{"fk":"x","gk":%q}`, strings.Repeat("G", 3500)))); err != nil {
			t.Fatalf("Insert mgCol: %v", err)
		}
		mgPlan := query.QueryPlan{
			CollectionName: "ar_missing_lk_gb",
			Lookup: &query.LookupSpec{
				ForeignCollection: "does_not_exist_foreign_col",
				LocalField:        "fk",
				ForeignField:      "fk",
				As:                "arr",
				JoinKind:          query.JoinLeftArray,
			},
			GroupBy: &query.GroupBySpec{
				Keys: []query.NamedExpr{{Name: "gk", Expr: query.Field("gk")}},
				Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
			},
		}
		// Budget fits the 3.5 KiB staged row alone (~3.8 KiB) and the GROUP BY key
		// alone (~3.6 KiB), yet cannot hold both live together (~7.4 KiB > 5 KiB).
		cpMG, err := query.Compile(mgCol, mgr, mgPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: 5 << 10,
		})
		if err != nil {
			t.Fatalf("Compile mgPlan: %v", err)
		}
		if _, err := cpMG.Execute(ctx); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("JoinLeftArray missing foreign + GROUP BY under 5KiB err = %v, want ErrMemoryLimitExceeded", err)
		}

		// (am) PRRT_kwDOWSOVKs7KdUTd: SQL chained JSON_EXTRACT(JSON_EXTRACT(_doc, '$.ts'), '$.$date')
		//      returns NULL (matching projected-slot scalar evaluation), while single-call
		//      JSON_EXTRACT(_doc, '$.ts.$date') still returns the ISO timestamp string.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_bson_chained_ts",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_bson_chained_ts: %v", err)
		}
		tsCol, _ := mgr.OpenCollection("ar_bson_chained_ts")
		tsVal := bson.DateTime(1781526600000) // 2026-06-15T12:30:00Z
		tsDoc, _ := bson.Marshal(bson.D{{Key: "id", Value: int64(1)}, {Key: "ts", Value: tsVal}})
		if _, err := tsCol.Insert([]byte("t1"), tsDoc); err != nil {
			t.Fatalf("Insert ar_bson_chained_ts: %v", err)
		}
		tsPlan := query.QueryPlan{
			CollectionName: "ar_bson_chained_ts",
			PostProject: []query.NamedExpr{
				{
					Name: "chained",
					Expr: query.Call("JSON_EXTRACT",
						query.Call("JSON_EXTRACT", query.Field(query.PrimaryRawDocField), query.Lit(query.StringValue("$.ts"))),
						query.Lit(query.StringValue("$.$date")),
					),
				},
				{
					Name: "direct",
					Expr: query.Call("JSON_EXTRACT", query.Field(query.PrimaryRawDocField), query.Lit(query.StringValue("$.ts.$date"))),
				},
			},
		}
		cpTS, err := query.Compile(tsCol, mgr, tsPlan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if err != nil {
			t.Fatalf("Compile tsPlan: %v", err)
		}
		resTS, err := cpTS.Execute(ctx)
		if err != nil || len(resTS.Rows) != 1 {
			t.Fatalf("Execute tsPlan got (rows=%d, err=%v), want (1, nil)", len(resTS.Rows), err)
		}
		if resTS.Rows[0].Values[0].Kind != query.KindNull {
			t.Fatalf("SQL chained JSON_EXTRACT(JSON_EXTRACT(_doc,'$.ts'),'$.$date') = %+v, want NULL", resTS.Rows[0].Values[0])
		}
		if resTS.Rows[0].Values[1].Kind != query.KindString || !strings.HasPrefix(resTS.Rows[0].Values[1].AsString(), "2026-06-15T12:30:00") {
			t.Fatalf("SQL direct JSON_EXTRACT(_doc,'$.ts.$date') = %+v, want ISO timestamp", resTS.Rows[0].Values[1])
		}

		// (an) PRRT_kwDOWSOVKs7KdUTm & PRRT_kwDOWSOVKs7KdUT-: MaxDecodeBytes and
		//      RemainingDecodeBytes apply ONLY to external value-log pointer reads,
		//      never to inline documents whose size exceeds MaxDecodeBytes while
		//      staying within MaxRawDocBytes (both unordered and ordered).
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_inline_decode_cap",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_inline_decode_cap: %v", err)
		}
		inlCol, _ := mgr.OpenCollection("ar_inline_decode_cap")
		if _, err := inlCol.CreateIndex(collections.IndexDefinition{Name: "idx_grp", Field: "grp", ValueType: collections.IndexValueString}); err != nil {
			t.Fatalf("CreateIndex inlCol: %v", err)
		}
		inlPayload := fmt.Sprintf(`{"id":1,"grp":"g","pad":%q}`, strings.Repeat("a", 300))
		if _, err := inlCol.Insert([]byte("i1"), []byte(inlPayload)); err != nil {
			t.Fatalf("Insert inlCol: %v", err)
		}
		for _, ordered := range []bool{false, true} {
			var remCalled int
			req := collections.IndexedRowQueryRequest{
				Predicates:     []collections.IndexedScalarPredicate{{IndexName: "idx_grp", Op: collections.IndexedPredicateEq, Value: "g"}},
				ProjectFields:  []string{"id"},
				IncludeRawDoc:  true,
				MaxDecodeBytes: 64,
				MaxRawDocBytes: 4096,
				RemainingDecodeBytes: func() (int64, error) {
					remCalled++
					return 32, nil
				},
			}
			if ordered {
				req.OrderBy = []collections.SortSpec{{Field: "id", Desc: false}}
				req.Limit = 1
			}
			resInl, err := inlCol.QueryRowsWithIndexes(ctx, req)
			if err != nil || len(resInl.Rows) != 1 || len(resInl.Rows[0].RawDoc) != len(inlPayload) {
				t.Fatalf("inline QueryRowsWithIndexes(ordered=%v) got (rows=%d, err=%v), want 1 full row", ordered, len(resInl.Rows), err)
			}
			if remCalled != 0 {
				t.Fatalf("inline QueryRowsWithIndexes(ordered=%v) invoked RemainingDecodeBytes %d times, want 0", ordered, remCalled)
			}
		}

		// (ao) PRRT_kwDOWSOVKs7KdUT2: Filtered BSON lookup with repeated null
		//      occurrences of a requested key charges memory for every occurrence
		//      and fails with ErrMemoryLimitExceeded before over-allocating.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_bson_dup_null_left",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_bson_dup_null_left: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_bson_dup_null_right",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_bson_dup_null_right: %v", err)
		}
		dnLeft, _ := mgr.OpenCollection("ar_bson_dup_null_left")
		dnRight, _ := mgr.OpenCollection("ar_bson_dup_null_right")
		if _, err := dnRight.CreateIndex(collections.IndexDefinition{Name: "idx_fk", Field: "fk", ValueType: collections.IndexValueBSONOrderedV2}); err != nil {
			t.Fatalf("CreateIndex dnRight: %v", err)
		}
		dnLDoc, _ := bson.Marshal(bson.D{{Key: "fk", Value: "k1"}})
		_, _ = dnLeft.Insert([]byte("l1"), dnLDoc)
		dupElems := make(bson.D, 0, 260)
		dupElems = append(dupElems, bson.E{Key: "fk", Value: "k1"})
		for i := 0; i < 250; i++ {
			dupElems = append(dupElems, bson.E{Key: "x", Value: nil})
		}
		dnRDoc, _ := bson.Marshal(dupElems)
		_, _ = dnRight.Insert([]byte("r1"), dnRDoc)
		dnPlan := query.QueryPlan{
			CollectionName: "ar_bson_dup_null_left",
			Lookup: &query.LookupSpec{
				ForeignCollection: "ar_bson_dup_null_right",
				LocalField:        "fk",
				ForeignField:      "fk",
				ForeignFields:     []string{"fk"},
				RawDocFields:      []string{"x"},
				As:                "r",
				RawDocAs:          "raw",
				JoinKind:          query.JoinInner,
			},
			PostProject: []query.NamedExpr{{Name: "fk", Expr: query.Field("fk")}},
		}
		cpDN, err := query.Compile(dnLeft, mgr, dnPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: 6 << 10,
		})
		if err != nil {
			t.Fatalf("Compile dnPlan: %v", err)
		}
		if _, err := cpDN.Execute(ctx); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("filtered BSON lookup with repeated null keys under 6KiB err = %v, want ErrMemoryLimitExceeded", err)
		}

		// (ap) Cross-file 6560532375: Scan-based full-object BSON lookup (unindexed
		//      foreign collection with ForeignFields empty) enforces MaxMemoryBytes
		//      before materializing large nested arrays.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_bson_scan_lk_left",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_bson_scan_lk_left: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_bson_scan_lk_right",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_bson_scan_lk_right: %v", err)
		}
		scLeft, _ := mgr.OpenCollection("ar_bson_scan_lk_left")
		scRight, _ := mgr.OpenCollection("ar_bson_scan_lk_right")
		scLDoc, _ := bson.Marshal(bson.D{{Key: "fk", Value: "k1"}})
		_, _ = scLeft.Insert([]byte("l1"), scLDoc)
		_, _ = scRight.Insert([]byte("r1"), baRDoc)
		scPlan := query.QueryPlan{
			CollectionName: "ar_bson_scan_lk_left",
			Lookup: &query.LookupSpec{
				ForeignCollection: "ar_bson_scan_lk_right",
				LocalField:        "fk",
				ForeignField:      "fk",
				As:                "r",
				JoinKind:          query.JoinInner,
			},
			PostProject: []query.NamedExpr{{Name: "fk", Expr: query.Field("fk")}},
		}
		cpSC, err := query.Compile(scLeft, mgr, scPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: 8 << 10,
		})
		if err != nil {
			t.Fatalf("Compile scPlan: %v", err)
		}
		if _, err := cpSC.Execute(ctx); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("scan-based full-object BSON lookup under 8KiB err = %v, want ErrMemoryLimitExceeded", err)
		}

		// (aq) PRRT_kwDOWSOVKs7Kd6oy: Compact JSON array expanding to a large
		//      Value tree fails during JSON lookup decode under MaxMemoryBytes.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_json_arr_lk_left",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_json_arr_lk_left: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_json_arr_lk_right",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_json_arr_lk_right: %v", err)
		}
		jaLeft, _ := mgr.OpenCollection("ar_json_arr_lk_left")
		jaRight, _ := mgr.OpenCollection("ar_json_arr_lk_right")
		_, _ = jaLeft.Insert([]byte("l1"), []byte(`{"fk":"k1"}`))
		var arrBuf strings.Builder
		arrBuf.WriteString(`{"fk":"k1","arr":[`)
		for i := 0; i < 300; i++ {
			if i > 0 {
				arrBuf.WriteByte(',')
			}
			arrBuf.WriteString("0")
		}
		arrBuf.WriteString(`]}`)
		_, _ = jaRight.Insert([]byte("r1"), []byte(arrBuf.String()))
		jaPlan := query.QueryPlan{
			CollectionName: "ar_json_arr_lk_left",
			Lookup: &query.LookupSpec{
				ForeignCollection: "ar_json_arr_lk_right",
				LocalField:        "fk",
				ForeignField:      "fk",
				As:                "r",
				JoinKind:          query.JoinInner,
			},
			PostProject: []query.NamedExpr{{Name: "fk", Expr: query.Field("fk")}},
		}
		cpJA, err := query.Compile(jaLeft, mgr, jaPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: 8 << 10,
		})
		if err != nil {
			t.Fatalf("Compile jaPlan: %v", err)
		}
		if _, err := cpJA.Execute(ctx); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("compact JSON array lookup under 8KiB err = %v, want ErrMemoryLimitExceeded", err)
		}

		// (ar) PRRT_kwDOWSOVKs7Kd6o2: Indexed lookup holding full object + RawDoc +
		//      RawBSONDoc shares ONE combined per-row decode budget across all three.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_shared_row_lk_left",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_shared_row_lk_left: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_shared_row_lk_right",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_shared_row_lk_right: %v", err)
		}
		srLeft, _ := mgr.OpenCollection("ar_shared_row_lk_left")
		srRight, _ := mgr.OpenCollection("ar_shared_row_lk_right")
		if _, err := srRight.CreateIndex(collections.IndexDefinition{Name: "idx_fk", Field: "fk", ValueType: collections.IndexValueBSONOrderedV2}); err != nil {
			t.Fatalf("CreateIndex srRight: %v", err)
		}
		srLDoc, _ := bson.Marshal(bson.D{{Key: "fk", Value: "k1"}})
		srRDoc, _ := bson.Marshal(bson.D{{Key: "fk", Value: "k1"}, {Key: "pad", Value: strings.Repeat("Z", 3200)}})
		_, _ = srLeft.Insert([]byte("l1"), srLDoc)
		_, _ = srRight.Insert([]byte("r1"), srRDoc)
		// ~3.2 KiB per representation; 6.5 KiB fits any one representation alone,
		// but NOT obj + rawObj + rawBSONVal simultaneously (~9.6 KiB).
		srPlan := query.QueryPlan{
			CollectionName: "ar_shared_row_lk_left",
			Lookup: &query.LookupSpec{
				ForeignCollection: "ar_shared_row_lk_right",
				LocalField:        "fk",
				ForeignField:      "fk",
				As:                "r",
				RawDocAs:          "raw",
				RawBSONDocAs:      "raw_bson",
				JoinKind:          query.JoinInner,
			},
			PostProject: []query.NamedExpr{{Name: "fk", Expr: query.Field("fk")}},
		}
		cpSR, err := query.Compile(srLeft, mgr, srPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: 6500,
		})
		if err != nil {
			t.Fatalf("Compile srPlan: %v", err)
		}
		if _, err := cpSR.Execute(ctx); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("combined obj+rawDoc+rawBSONDoc indexed lookup under 6500B err = %v, want ErrMemoryLimitExceeded", err)
		}

		// (as) PRRT_kwDOWSOVKs7Kd6pC: Indexed query on TemplateV1 collection with RLS
		//      enforces MaxDecodeBytes / RemainingDecodeBytes BEFORE unbounded RLS JSON
		//      materialization even when the RLS policy would reject the candidate row.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_tpl_rls_budget",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatTemplateV1},
		}); err != nil {
			t.Fatalf("CreateCollection ar_tpl_rls_budget: %v", err)
		}
		rlsTplCol, _ := mgr.OpenCollection("ar_tpl_rls_budget")
		if _, err := rlsTplCol.CreateIndex(collections.IndexDefinition{Name: "idx_grp", Field: "grp", ValueType: collections.IndexValueString}); err != nil {
			t.Fatalf("CreateIndex rlsTplCol: %v", err)
		}
		makeTplRLSDoc := func(seq int) []byte {
			var b strings.Builder
			fmt.Fprintf(&b, `{"grp":"g","tenant":"other","seq":%d`, seq)
			for i := 0; i < 40; i++ {
				fmt.Fprintf(&b, `,"very_long_rls_template_field_%02d_%s":%d`, i, strings.Repeat("k", 160), i+seq)
			}
			b.WriteString(`}`)
			return []byte(b.String())
		}
		tplRLSEnv1, err := collections.EncodeTemplateV1DocumentJSON(makeTplRLSDoc(1))
		if err != nil {
			t.Fatalf("EncodeTemplateV1DocumentJSON 1: %v", err)
		}
		tplRLSEnv2, err := collections.EncodeTemplateV1DocumentJSON(makeTplRLSDoc(2))
		if err != nil {
			t.Fatalf("EncodeTemplateV1DocumentJSON 2: %v", err)
		}
		if _, err := rlsTplCol.InsertBatch([][]byte{[]byte("t1"), []byte("t2")}, [][]byte{tplRLSEnv1, tplRLSEnv2}); err != nil {
			t.Fatalf("InsertBatch rlsTplCol: %v", err)
		}
		var rlsPredCalls int
		mgr.SetCollectionRLSPolicy("ar_tpl_rls_budget", collections.RLSPolicy{
			Enabled:     true,
			TenantField: "tenant",
			ReadPredicate: func(_ context.Context, _ collections.Principal, _ []byte) (bool, error) {
				rlsPredCalls++
				return false, nil
			},
		})
		var liveRLSCharged int64
		if _, err := rlsTplCol.QueryRowsWithIndexes(collections.WithPrincipal(ctx, collections.Principal{TenantID: "mine"}), collections.IndexedRowQueryRequest{
			Predicates:     []collections.IndexedScalarPredicate{{IndexName: "idx_grp", Op: collections.IndexedPredicateEq, Value: "g"}},
			ProjectFields:  []string{"grp"},
			MaxDecodeBytes: 2048,
			ChargeLiveRawBytes: func(delta int64) error {
				liveRLSCharged += delta
				if liveRLSCharged > 2048 {
					return query.ErrMemoryLimitExceeded
				}
				return nil
			},
			RemainingDecodeBytes: func() (int64, error) {
				return 2048 - liveRLSCharged, nil
			},
		}); !errors.Is(err, collections.ErrIndexedRawDocBudgetExceeded) && !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("TemplateV1 RLS QueryRowsWithIndexes under 2KiB err = %v (rlsPredCalls=%d, live=%d), want budget error", err, rlsPredCalls, liveRLSCharged)
		}
		if rlsPredCalls != 0 || liveRLSCharged != 0 {
			t.Fatalf("TemplateV1 RLS QueryRowsWithIndexes leaked charge or ran predicate: rlsPredCalls=%d live=%d", rlsPredCalls, liveRLSCharged)
		}

		// (at) Codex PRRT_kwDOWSOVKs7KehNf: SQL chained JSON_EXTRACT on exact
		//      integral Decimal128("42") returns NULL (matching projected native int),
		//      while fractional Decimal128("42.5") keeps $numberDecimal wrapper traversal.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_bson_dec128_chain",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_bson_dec128_chain: %v", err)
		}
		dcCol, _ := mgr.OpenCollection("ar_bson_dec128_chain")
		decInt, err := bson.ParseDecimal128("42")
		if err != nil {
			t.Fatalf("ParseDecimal128(42): %v", err)
		}
		decFrac, err := bson.ParseDecimal128("42.5")
		if err != nil {
			t.Fatalf("ParseDecimal128(42.5): %v", err)
		}
		dcRaw, _ := bson.Marshal(bson.D{
			{Key: "id", Value: int64(1)},
			{Key: "di", Value: decInt},
			{Key: "df", Value: decFrac},
		})
		if _, err := dcCol.Insert([]byte("d1"), dcRaw); err != nil {
			t.Fatalf("Insert ar_bson_dec128_chain: %v", err)
		}
		dcPlan := query.QueryPlan{
			CollectionName: "ar_bson_dec128_chain",
			PostProject: []query.NamedExpr{
				{
					Name: "int_chained",
					Expr: query.Call("JSON_EXTRACT",
						query.Call("JSON_EXTRACT", query.Field(query.PrimaryRawDocField), query.Lit(query.StringValue("$.di"))),
						query.Lit(query.StringValue("$.$numberDecimal")),
					),
				},
				{
					Name: "frac_chained",
					Expr: query.Call("JSON_EXTRACT",
						query.Call("JSON_EXTRACT", query.Field(query.PrimaryRawDocField), query.Lit(query.StringValue("$.df"))),
						query.Lit(query.StringValue("$.$numberDecimal")),
					),
				},
			},
		}
		cpDC, err := query.Compile(dcCol, mgr, dcPlan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if err != nil {
			t.Fatalf("Compile dcPlan: %v", err)
		}
		resDC, err := cpDC.Execute(ctx)
		if err != nil || len(resDC.Rows) != 1 {
			t.Fatalf("Execute dcPlan got (rows=%d, err=%v), want (1, nil)", len(resDC.Rows), err)
		}
		if resDC.Rows[0].Values[0].Kind != query.KindNull {
			t.Fatalf("SQL chained Decimal128(\"42\") -> $numberDecimal = %+v, want NULL", resDC.Rows[0].Values[0])
		}
		if resDC.Rows[0].Values[1].Kind != query.KindString || resDC.Rows[0].Values[1].AsString() != "42.5" {
			t.Fatalf("SQL chained Decimal128(\"42.5\") -> $numberDecimal = %+v, want \"42.5\"", resDC.Rows[0].Values[1])
		}

		// (au) PRRT_kwDOWSOVKs7Ke3Un: Capped vs uncapped SQL lookup on BSON CodeWithScope
		//      with int32 in $scope must produce identical relaxed Extended JSON numbers
		//      (not canonical $numberInt wrapper under MaxMemoryBytes).
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_cws_lk_left",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_cws_lk_left: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_cws_lk_right",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_cws_lk_right: %v", err)
		}
		cwsL, _ := mgr.OpenCollection("ar_cws_lk_left")
		cwsR, _ := mgr.OpenCollection("ar_cws_lk_right")
		cwsLDoc, _ := bson.Marshal(bson.D{{Key: "fk", Value: "k1"}})
		cwsRDoc, _ := bson.Marshal(bson.D{
			{Key: "fk", Value: "k1"},
			{Key: "fn", Value: bson.CodeWithScope{Code: "function(){return x;}", Scope: bson.D{{Key: "x", Value: int32(7)}}}},
		})
		_, _ = cwsL.Insert([]byte("l1"), cwsLDoc)
		_, _ = cwsR.Insert([]byte("r1"), cwsRDoc)
		cwsPlan := query.QueryPlan{
			CollectionName: "ar_cws_lk_left",
			Lookup: &query.LookupSpec{
				ForeignCollection: "ar_cws_lk_right",
				LocalField:        "fk",
				ForeignField:      "fk",
				As:                "r",
				JoinKind:          query.JoinInner,
			},
			PostProject: []query.NamedExpr{{Name: "x", Expr: query.Field("r.fn.$scope.x")}},
		}
		cpCWSUncapped, err := query.Compile(cwsL, mgr, cwsPlan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if err != nil {
			t.Fatalf("Compile cws uncapped: %v", err)
		}
		resCWSUncapped, err := cpCWSUncapped.Execute(ctx)
		if err != nil || len(resCWSUncapped.Rows) != 1 || resCWSUncapped.Rows[0].Values[0].Kind != query.KindInt64 || resCWSUncapped.Rows[0].Values[0].I64 != 7 {
			t.Fatalf("uncapped CodeWithScope $scope.x = (%+v, %v), want Int64(7)", resCWSUncapped, err)
		}
		cpCWSCapped, err := query.Compile(cwsL, mgr, cwsPlan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL, MaxMemoryBytes: 16 << 10})
		if err != nil {
			t.Fatalf("Compile cws capped: %v", err)
		}
		resCWSCapped, err := cpCWSCapped.Execute(ctx)
		if err != nil || len(resCWSCapped.Rows) != 1 || resCWSCapped.Rows[0].Values[0].Kind != query.KindInt64 || resCWSCapped.Rows[0].Values[0].I64 != 7 {
			t.Fatalf("capped CodeWithScope $scope.x = (%+v, %v), want Int64(7) matching uncapped", resCWSCapped, err)
		}

		// (av) Codex PRRT_kwDOWSOVKs7Ke3LE: SQL JSON_EXTRACT(JSON_EXTRACT(_doc,'$.a'),'$.ts')
		//      on BSON a:{ts:DateTime} returns {"$date":...} matching projected container semantics.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_bson_cont_dt",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_bson_cont_dt: %v", err)
		}
		cdCol, _ := mgr.OpenCollection("ar_bson_cont_dt")
		cdRaw, _ := bson.Marshal(bson.D{
			{Key: "id", Value: int64(1)},
			{Key: "a", Value: bson.D{{Key: "ts", Value: bson.DateTime(1700000000000)}}},
		})
		_, _ = cdCol.Insert([]byte("c1"), cdRaw)
		cdPlan := query.QueryPlan{
			CollectionName: "ar_bson_cont_dt",
			PostProject: []query.NamedExpr{
				{
					Name: "chained_obj",
					Expr: query.Call("JSON_EXTRACT",
						query.Call("JSON_EXTRACT", query.Field(query.PrimaryRawDocField), query.Lit(query.StringValue("$.a"))),
						query.Lit(query.StringValue("$.ts")),
					),
				},
			},
		}
		cpCD, err := query.Compile(cdCol, mgr, cdPlan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if err != nil {
			t.Fatalf("Compile cdPlan: %v", err)
		}
		resCD, err := cpCD.Execute(ctx)
		if err != nil || len(resCD.Rows) != 1 || resCD.Rows[0].Values[0].Kind != query.KindObject {
			t.Fatalf("SQL JSON_EXTRACT(JSON_EXTRACT(_doc,'$.a'),'$.ts') = (%+v, %v), want Object({$date:...})", resCD, err)
		}

		// (aw) Codex PRRT_kwDOWSOVKs7KfR_X: Structured lookup projection on a
		//      foreign literal key containing backslash+escape (e.g. `a\b`) must
		//      not unescape jsonparser.ObjectEach callback keys twice.
		for _, tc := range []struct {
			name   string
			format collections.DocumentFormat
		}{
			{name: "json", format: collections.DocumentFormatJSON},
			{name: "template_v1", format: collections.DocumentFormatTemplateV1},
		} {
			lName := "ar_bs_lk_l_" + tc.name
			rName := "ar_bs_lk_r_" + tc.name
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{
				Name:    lName,
				Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("CreateCollection(%s): %v", lName, err)
			}
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{
				Name:    rName,
				Options: collections.CollectionOptions{DocumentFormat: tc.format},
				Indexes: []collections.IndexDefinition{
					{Name: "idx_id", Field: "id", ValueType: collections.IndexValueString},
				},
			}); err != nil {
				t.Fatalf("CreateCollection(%s): %v", rName, err)
			}
			bsL, _ := mgr.OpenCollection(lName)
			bsR, _ := mgr.OpenCollection(rName)
			if _, err := bsL.Insert([]byte("l1"), []byte(`{"fk":"k1"}`)); err != nil {
				t.Fatalf("insert %s: %v", lName, err)
			}
			rawRight := []byte(`{"id":"k1","a\\b":{"nested":42}}`)
			if tc.format == collections.DocumentFormatTemplateV1 {
				rawRight, err = collections.EncodeTemplateV1DocumentJSON(rawRight)
				if err != nil {
					t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
				}
			}
			if _, err := bsR.Insert([]byte("r1"), rawRight); err != nil {
				t.Fatalf("insert %s: %v", rName, err)
			}
			escBS := `a\\b`
			bsPlan := query.QueryPlan{
				CollectionName: lName,
				Lookup: &query.LookupSpec{
					ForeignCollection: rName,
					LocalField:        "fk",
					ForeignField:      "id",
					As:                "r",
					ForeignFields:     []string{escBS},
					JoinKind:          query.JoinInner,
				},
				PostProject: []query.NamedExpr{
					{Name: "obj", Expr: query.Field(`r.a\b`)},
				},
			}
			cpBS, err := query.Compile(bsL, mgr, bsPlan, query.QueryOptions{
				NullSemantics:  query.NullSemanticsSQL,
				MaxMemoryBytes: 64 << 10,
			})
			if err != nil {
				t.Fatalf("Compile bsPlan(%s): %v", tc.name, err)
			}
			resBS, err := cpBS.Execute(ctx)
			if err != nil {
				t.Fatalf("Execute bsPlan(%s) err = %v", tc.name, err)
			}
			if len(resBS.Rows) != 1 {
				t.Fatalf("Execute bsPlan(%s) rows = %d, want 1", tc.name, len(resBS.Rows))
			}
			gotObj := resBS.Rows[0].Values[0]
			if gotObj.Kind != query.KindObject {
				t.Fatalf("bsPlan(%s) r.a\\b = %+v (kind=%v), want KindObject", tc.name, gotObj, gotObj.Kind)
			}
			if len(gotObj.Elems) != 2 || gotObj.Elems[0].AsString() != "nested" || gotObj.Elems[1].Kind != query.KindInt64 || gotObj.Elems[1].I64 != 42 {
				t.Fatalf("bsPlan(%s) r.a\\b.Elems = %+v, want [nested: 42]", tc.name, gotObj.Elems)
			}
		}
	})
}

func TestAutoreview6563010547_LateMaterializedTopNBoundsWinnerReadsAndTemplateV1(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name   string
		format collections.DocumentFormat
	}{
		{name: "json", format: collections.DocumentFormatJSON},
		{name: "template_v1", format: collections.DocumentFormatTemplateV1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
			if err != nil {
				t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
			}
			defer func() {
				_ = d.Close()
				cleanup()
			}()
			mgr := collections.NewCollectionManager(d)
			defer func() { _ = mgr.Close() }()

			colName := "late_topn_" + tc.name
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{
				Name: colName,
				Options: collections.CollectionOptions{
					DocumentFormat: tc.format,
				},
				Indexes: []collections.IndexDefinition{
					{Name: "idx_grp", Field: "grp", ValueType: collections.IndexValueString},
					{Name: "idx_rank", Field: "rank", ValueType: collections.IndexValueInt64},
				},
			}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection(colName)
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}

			bigPayload := strings.Repeat("Z", 8192)
			for i := 1; i <= 3; i++ {
				id := []byte(fmt.Sprintf("doc-%d", i))
				raw := []byte(fmt.Sprintf(`{"grp":"g1","rank":%d,"nested":{"big":"%s"}}`, i, bigPayload))
				if tc.format == collections.DocumentFormatTemplateV1 {
					raw, err = collections.EncodeTemplateV1DocumentJSON(raw)
					if err != nil {
						t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
					}
				}
				if _, err := col.Insert(id, raw); err != nil {
					t.Fatalf("Insert(%s): %v", id, err)
				}
			}

			plan := query.QueryPlan{
				CollectionName: colName,
				Filter:         query.Eq(query.Field("grp"), query.Lit(query.StringValue("g1"))),
				OrderBy:        []query.OrderBySpec{{Field: "rank", Desc: false}},
				Limit:          2,
				PostProject: []query.NamedExpr{
					{Name: "rank", Expr: query.Field("rank")},
					{Name: "nested", Expr: query.Field("nested")},
				},
			}

			// Tight MaxMemoryBytes: enough for winnerIDs, too small for an 8 KiB
			// late-materialized winner doc or its TemplateV1 JSON expansion.
			cpTight, err := query.Compile(col, mgr, plan, query.QueryOptions{
				NullSemantics:  query.NullSemanticsSQL,
				MaxMemoryBytes: 2048,
			})
			if err != nil {
				t.Fatalf("Compile(tight): %v", err)
			}
			if _, err := cpTight.Execute(ctx); !errors.Is(err, query.ErrMemoryLimitExceeded) {
				t.Fatalf("Execute(tight MaxMemoryBytes=2048) err = %v, want ErrMemoryLimitExceeded", err)
			}

			// Sufficient MaxMemoryBytes: succeeds and returns both winners in rank order.
			cpOK, err := query.Compile(col, mgr, plan, query.QueryOptions{
				NullSemantics:  query.NullSemanticsSQL,
				MaxMemoryBytes: 256 << 10,
			})
			if err != nil {
				t.Fatalf("Compile(ok): %v", err)
			}
			res, err := cpOK.Execute(ctx)
			if err != nil {
				t.Fatalf("Execute(ok) err = %v", err)
			}
			if len(res.Rows) != 2 || res.Rows[0].Values[0].Kind != query.KindInt64 || res.Rows[0].Values[0].I64 != 1 || res.Rows[1].Values[0].I64 != 2 {
				t.Fatalf("Execute(ok) rows = %+v, want 2 rows ranked 1, 2", res.Rows)
			}
		})
	}
}

func TestAutoreview6563644160_IndexedScanTopNStructuredBudgetAndBSONDecimal128(t *testing.T) {
	ctx := context.Background()

	t.Run("regular_indexed_scan_and_topn_candidate_bound_compact_wide_array", func(t *testing.T) {
		// PRRT_kwDOWSOVKs7Ki-MZ & PRRT_kwDOWSOVKs7Ki-MR & Cross-file:
		// A compact JSON array [0,0,...] fits inside MaxMemoryBytes as raw JSON
		// (~630B) while its decoded []Value (~14.4 KiB) exceeds MaxMemoryBytes.
		d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
		}
		defer func() {
			_ = d.Close()
			cleanup()
		}()
		mgr := collections.NewCollectionManager(d)
		defer func() { _ = mgr.Close() }()

		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar65636_wide_arr",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
			Indexes: []collections.IndexDefinition{
				{Name: "idx_grp", Field: "grp", ValueType: collections.IndexValueString},
			},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, _ := mgr.OpenCollection("ar65636_wide_arr")

		var arrBuilder strings.Builder
		arrBuilder.WriteByte('[')
		for i := 0; i < 300; i++ {
			if i > 0 {
				arrBuilder.WriteByte(',')
			}
			arrBuilder.WriteByte('0')
		}
		arrBuilder.WriteByte(']')
		// Row is rejected by residual filter keep == true, yet decoding arr
		// expands 601 JSON bytes to 300*48 = 14,400 bytes in Go Values.
		rawDoc := []byte(`{"grp":"g1","keep":false,"rank":1,"arr":` + arrBuilder.String() + `}`)
		if _, err := col.Insert([]byte("w1"), rawDoc); err != nil {
			t.Fatalf("Insert w1: %v", err)
		}
		keepDoc := []byte(`{"grp":"g2","keep":true,"rank":1,"arr":` + arrBuilder.String() + `}`)
		if _, err := col.Insert([]byte("w2"), keepDoc); err != nil {
			t.Fatalf("Insert w2: %v", err)
		}

		// 1. Regular indexed scan (PRRT_kwDOWSOVKs7Ki-MZ): residual rejects row,
		//    must still fail with ErrMemoryLimitExceeded under 4 KiB budget.
		regPlan := query.QueryPlan{
			CollectionName: "ar65636_wide_arr",
			Filter: query.And(
				query.Eq(query.Field("grp"), query.Lit(query.StringValue("g1"))),
				query.Eq(query.Field("keep"), query.Lit(query.BoolValue(true))),
			),
			PostProject: []query.NamedExpr{
				{Name: "arr", Expr: query.Field("arr")},
			},
		}
		cpRegTight, err := query.Compile(col, mgr, regPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: 4096,
		})
		if err != nil {
			t.Fatalf("Compile regTight: %v", err)
		}
		if _, err := cpRegTight.Execute(ctx); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("regular indexed scan wide-array rejected row err = %v, want ErrMemoryLimitExceeded", err)
		}
		cpRegOK, err := query.Compile(col, mgr, regPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: 64 << 10,
		})
		if err != nil {
			t.Fatalf("Compile regOK: %v", err)
		}
		if res, err := cpRegOK.Execute(ctx); err != nil || len(res.Rows) != 0 {
			t.Fatalf("regular indexed scan sufficient budget = (rows=%d, err=%v), want (0, nil)", len(res.Rows), err)
		}

		// 2. Top-N candidate scan (PRRT_kwDOWSOVKs7Ki-MR): arr referenced in
		//    residual filter on discarded candidate must fail under 4 KiB budget.
		topNCandPlan := query.QueryPlan{
			CollectionName: "ar65636_wide_arr",
			Filter: query.And(
				query.Eq(query.Field("grp"), query.Lit(query.StringValue("g1"))),
				query.And(
					query.Eq(query.Field("keep"), query.Lit(query.BoolValue(true))),
					query.IsNotNull(query.Field("arr")),
				),
			),
			OrderBy: []query.OrderBySpec{{Field: "rank", Desc: false}},
			Limit:   1,
			PostProject: []query.NamedExpr{
				{Name: "rank", Expr: query.Field("rank")},
			},
		}
		cpTopNCandTight, err := query.Compile(col, mgr, topNCandPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: 4096,
		})
		if err != nil {
			t.Fatalf("Compile topNCandTight: %v", err)
		}
		if _, err := cpTopNCandTight.Execute(ctx); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("Top-N candidate scan wide-array rejected row err = %v, want ErrMemoryLimitExceeded", err)
		}

		// 3. Top-N winner output cloning (Cross-file): decoded arr (~14.4 KiB)
		//    + cloned output arr (~14.4 KiB) = ~29.5 KiB > 20 KiB, while raw +
		//    decoded alone (~15 KiB) < 20 KiB. Must reject BEFORE cloning.
		topNWinnerPlan := query.QueryPlan{
			CollectionName: "ar65636_wide_arr",
			Filter:         query.Eq(query.Field("grp"), query.Lit(query.StringValue("g2"))),
			OrderBy:        []query.OrderBySpec{{Field: "rank", Desc: false}},
			Limit:          1,
			PostProject: []query.NamedExpr{
				{Name: "arr", Expr: query.Field("arr")},
			},
		}
		cpWinTight, err := query.Compile(col, mgr, topNWinnerPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: 20 << 10,
		})
		if err != nil {
			t.Fatalf("Compile winTight: %v", err)
		}
		if _, err := cpWinTight.Execute(ctx); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("Top-N winner clone exceeding 20 KiB err = %v, want ErrMemoryLimitExceeded", err)
		}
		cpWinOK, err := query.Compile(col, mgr, topNWinnerPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: 64 << 10,
		})
		if err != nil {
			t.Fatalf("Compile winOK: %v", err)
		}
		if res, err := cpWinOK.Execute(ctx); err != nil || len(res.Rows) != 1 || len(res.Rows[0].Values[0].Elems) != 300 {
			t.Fatalf("Top-N winner 64 KiB = (rows=%d, err=%v), want 1 row with 300 elems", len(res.Rows), err)
		}
	})

	t.Run("bson_fractional_decimal128_projection_parity_between_regular_and_topn", func(t *testing.T) {
		// PRRT_kwDOWSOVKs7Ki-Mg: Under SQL null semantics, projecting a
		// fractional BSON Decimal128 must return ErrUnsupportedPlan on BOTH the
		// regular indexed scan and the late-materialized Top-N winner path.
		d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
		}
		defer func() {
			_ = d.Close()
			cleanup()
		}()
		mgr := collections.NewCollectionManager(d)
		defer func() { _ = mgr.Close() }()

		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar65636_bson_dec",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
			Indexes: []collections.IndexDefinition{
				{Name: "idx_grp", Field: "grp", ValueType: collections.IndexValueString},
			},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, _ := mgr.OpenCollection("ar65636_bson_dec")
		fracDec, err := bson.ParseDecimal128("12.34")
		if err != nil {
			t.Fatalf("ParseDecimal128: %v", err)
		}
		rawBSON, err := bson.Marshal(bson.D{
			{Key: "grp", Value: "g1"},
			{Key: "rank", Value: int64(1)},
			{Key: "dec", Value: fracDec},
		})
		if err != nil {
			t.Fatalf("bson.Marshal: %v", err)
		}
		if _, err := col.Insert([]byte("b1"), rawBSON); err != nil {
			t.Fatalf("Insert b1: %v", err)
		}

		for _, tc := range []struct {
			name string
			plan query.QueryPlan
		}{
			{
				name: "regular_indexed_scan",
				plan: query.QueryPlan{
					CollectionName: "ar65636_bson_dec",
					Filter:         query.Eq(query.Field("grp"), query.Lit(query.StringValue("g1"))),
					PostProject:    []query.NamedExpr{{Name: "dec", Expr: query.Field("dec")}},
				},
			},
			{
				name: "topn_winner_materialization",
				plan: query.QueryPlan{
					CollectionName: "ar65636_bson_dec",
					Filter:         query.Eq(query.Field("grp"), query.Lit(query.StringValue("g1"))),
					OrderBy:        []query.OrderBySpec{{Field: "rank", Desc: false}},
					Limit:          1,
					PostProject:    []query.NamedExpr{{Name: "dec", Expr: query.Field("dec")}},
				},
			},
		} {
			cp, err := query.Compile(col, mgr, tc.plan, query.QueryOptions{
				NullSemantics:  query.NullSemanticsSQL,
				MaxMemoryBytes: 64 << 10,
			})
			if err != nil {
				t.Fatalf("Compile(%s): %v", tc.name, err)
			}
			if _, err := cp.Execute(ctx); !errors.Is(err, query.ErrUnsupportedPlan) {
				t.Fatalf("%s fractional Decimal128 projection err = %v, want ErrUnsupportedPlan", tc.name, err)
			}
		}
	})
}

func TestAutoreview6563834218_BSONBinaryDollarKeyMongoDateTimeTopNTemplateAndExactSliceCap(t *testing.T) {
	ctx := context.Background()

	t.Run("bson_binary_literal_dollar_key_and_mongo_mode_datetime_parity", func(t *testing.T) {
		// PRRT_kwDOWSOVKs7KjVCG & PRRT_kwDOWSOVKs7KjVCL
		d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
		}
		defer func() {
			_ = d.Close()
			cleanup()
		}()
		mgr := collections.NewCollectionManager(d)
		defer func() { _ = mgr.Close() }()

		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar65638_bson_expr",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, _ := mgr.OpenCollection("ar65638_bson_expr")
		binPayload := []byte(`{"$tag":"ok"}`)
		ts := bson.DateTime(1750000000000)
		rawDoc, err := bson.Marshal(bson.D{
			{Key: "bin", Value: bson.Binary{Subtype: 0, Data: binPayload}},
			{Key: "wrap", Value: bson.D{
				{Key: "bin", Value: bson.Binary{Subtype: 0, Data: binPayload}},
			}},
			{Key: "a", Value: bson.D{
				{Key: "ts", Value: ts},
			}},
		})
		if err != nil {
			t.Fatalf("bson.Marshal: %v", err)
		}
		if _, err := col.Insert([]byte("d1"), rawDoc); err != nil {
			t.Fatalf("Insert: %v", err)
		}

		// 1. Literal $tag inside BSON Binary JSON + fallback $binary.base64.
		binPlan := query.QueryPlan{
			CollectionName: "ar65638_bson_expr",
			PostProject: []query.NamedExpr{
				{Name: "fused_tag", Expr: query.Call("JSON_EXTRACT", query.Call("JSON_EXTRACT", query.Field("_doc"), query.Lit(query.StringValue("$.bin"))), query.Lit(query.StringValue("$.$tag")))},
				{Name: "proj_tag", Expr: query.Call("JSON_EXTRACT", query.Field("bin"), query.Lit(query.StringValue("$.$tag")))},
				{Name: "nested_tag", Expr: query.Call("JSON_EXTRACT", query.Call("JSON_EXTRACT", query.Field("_doc"), query.Lit(query.StringValue("$.wrap"))), query.Lit(query.StringValue("$.bin.$tag")))},
				{Name: "wrapper_b64", Expr: query.Call("JSON_EXTRACT", query.Call("JSON_EXTRACT", query.Field("_doc"), query.Lit(query.StringValue("$.bin"))), query.Lit(query.StringValue("$.$binary.base64")))},
				{Name: "nested_b64", Expr: query.Call("JSON_EXTRACT", query.Call("JSON_EXTRACT", query.Field("_doc"), query.Lit(query.StringValue("$.wrap"))), query.Lit(query.StringValue("$.bin.$binary.base64")))},
			},
		}
		cpBin, err := query.Compile(col, mgr, binPlan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if err != nil {
			t.Fatalf("Compile binPlan: %v", err)
		}
		resBin, err := cpBin.Execute(ctx)
		if err != nil || len(resBin.Rows) != 1 {
			t.Fatalf("Execute binPlan = (rows=%d, err=%v), want (1, nil)", len(resBin.Rows), err)
		}
		vals := resBin.Rows[0].Values
		if vals[0].Kind != query.KindString || vals[0].AsString() != "ok" {
			t.Fatalf("fused $tag = %+v, want 'ok'", vals[0])
		}
		if vals[1].Kind != query.KindString || vals[1].AsString() != "ok" {
			t.Fatalf("projected $tag = %+v, want 'ok'", vals[1])
		}
		if vals[2].Kind != query.KindString || vals[2].AsString() != "ok" {
			t.Fatalf("nested $tag = %+v, want 'ok'", vals[2])
		}
		if vals[3].Kind != query.KindString || len(vals[3].AsString()) == 0 {
			t.Fatalf("wrapper $binary.base64 = %+v, want non-empty base64 string", vals[3])
		}
		if vals[4].Kind != query.KindString || vals[4].AsString() != vals[3].AsString() {
			t.Fatalf("nested $binary.base64 = %+v, want %q", vals[4], vals[3].AsString())
		}

		// 2. Mongo-mode BSON DateTime type parity between fused
		//    JSON_EXTRACT(JSON_EXTRACT(_doc, '$.a'), '$.ts') and unfused
		//    materialized PreProject slot a_slot = JSON_EXTRACT(_doc, '$.a')
		//    followed by PostProject JSON_EXTRACT(a_slot, '$.ts').
		mongoPlan := query.QueryPlan{
			CollectionName: "ar65638_bson_expr",
			PreProject: []query.NamedExpr{
				{Name: "a_slot", Expr: query.Call("JSON_EXTRACT", query.Field("_doc"), query.Lit(query.StringValue("$.a")))},
			},
			PostProject: []query.NamedExpr{
				{Name: "fused_ts", Expr: query.Call("JSON_EXTRACT", query.Call("JSON_EXTRACT", query.Field("_doc"), query.Lit(query.StringValue("$.a"))), query.Lit(query.StringValue("$.ts")))},
				{Name: "unfused_ts", Expr: query.Call("JSON_EXTRACT", query.Field("a_slot"), query.Lit(query.StringValue("$.ts")))},
			},
		}
		cpMongo, err := query.Compile(col, mgr, mongoPlan, query.QueryOptions{NullSemantics: query.NullSemanticsMongo})
		if err != nil {
			t.Fatalf("Compile mongoPlan: %v", err)
		}
		resMongo, err := cpMongo.Execute(ctx)
		if err != nil || len(resMongo.Rows) != 1 {
			t.Fatalf("Execute mongoPlan = (rows=%d, err=%v), want (1, nil)", len(resMongo.Rows), err)
		}
		fusedTS := resMongo.Rows[0].Values[0]
		unfusedTS := resMongo.Rows[0].Values[1]
		if fusedTS.Kind != unfusedTS.Kind || fusedTS.Kind != query.KindObject {
			t.Fatalf("Mongo-mode DateTime parity mismatch: fused=%+v (kind=%v) vs unfused=%+v (kind=%v)", fusedTS, fusedTS.Kind, unfusedTS, unfusedTS.Kind)
		}
	})

	t.Run("topn_winner_template_v1_doc_extract_bounded_and_exact_slice_cap", func(t *testing.T) {
		// Cross-file (query/exec.go) & PRRT_kwDOWSOVKs7KjLM0 (Codex exact cap)
		// & PRRT_kwDOWSOVKs7KjVCP (ordered inline page cap without RemainingDecodeBytes).
		d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
		}
		defer func() {
			_ = d.Close()
			cleanup()
		}()
		mgr := collections.NewCollectionManager(d)
		defer func() { _ = mgr.Close() }()

		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar65638_tpl_topn",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatTemplateV1},
			Indexes: []collections.IndexDefinition{
				{Name: "idx_grp", Field: "grp", ValueType: collections.IndexValueString},
			},
		}); err != nil {
			t.Fatalf("CreateCollection tpl: %v", err)
		}
		tplCol, _ := mgr.OpenCollection("ar65638_tpl_topn")
		// Insert two rows with identical large template prefix so TemplateV1
		// compresses the stored bytes tightly (~200B) while JSON expansion is ~16 KiB.
		bigPrefix := strings.Repeat("template_prefix_segment_", 650)
		for i := 1; i <= 2; i++ {
			rawJSON := []byte(fmt.Sprintf(`{"grp":"g1","rank":%d,"small":"ok_%d","prefix":"%s"}`, i, i, bigPrefix))
			enc, encErr := collections.EncodeTemplateV1DocumentJSON(rawJSON)
			if encErr != nil {
				t.Fatalf("EncodeTemplateV1DocumentJSON: %v", encErr)
			}
			if _, insErr := tplCol.Insert([]byte(fmt.Sprintf("t%d", i)), enc); insErr != nil {
				t.Fatalf("Insert t%d: %v", i, insErr)
			}
		}

		tplPlan := query.QueryPlan{
			CollectionName: "ar65638_tpl_topn",
			Filter:         query.Eq(query.Field("grp"), query.Lit(query.StringValue("g1"))),
			OrderBy:        []query.OrderBySpec{{Field: "rank", Desc: false}},
			Limit:          1,
			PostProject: []query.NamedExpr{
				{Name: "small", Expr: query.Call("JSON_EXTRACT", query.Field("_doc"), query.Lit(query.StringValue("$.small")))},
			},
		}
		cpTplTight, err := query.Compile(tplCol, mgr, tplPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: 4096,
		})
		if err != nil {
			t.Fatalf("Compile tplTight: %v", err)
		}
		if _, err := cpTplTight.Execute(ctx); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("Top-N TemplateV1 JSON_EXTRACT(_doc, '$.small') tight 4 KiB err = %v, want ErrMemoryLimitExceeded", err)
		}
		cpTplOK, err := query.Compile(tplCol, mgr, tplPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: 128 << 10,
		})
		if err != nil {
			t.Fatalf("Compile tplOK: %v", err)
		}
		resTpl, err := cpTplOK.Execute(ctx)
		if err != nil || len(resTpl.Rows) != 1 || resTpl.Rows[0].Values[0].AsString() != "ok_1" {
			t.Fatalf("Top-N TemplateV1 128 KiB = (rows=%+v, err=%v), want [ok_1]", resTpl.Rows, err)
		}

		// Exact backing-slice cap (PRRT_kwDOWSOVKs7KjLM0): 65-element BSON array
		// must have cap(elems) == 65 (not doubled 128).
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar65638_bson_exact_cap",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
			Indexes: []collections.IndexDefinition{
				{Name: "idx_grp", Field: "grp", ValueType: collections.IndexValueString},
			},
		}); err != nil {
			t.Fatalf("CreateCollection exact cap: %v", err)
		}
		capCol, _ := mgr.OpenCollection("ar65638_bson_exact_cap")
		arr65 := make(bson.A, 65)
		for i := range arr65 {
			arr65[i] = int32(i)
		}
		capDoc, err := bson.Marshal(bson.D{{Key: "grp", Value: "g1"}, {Key: "arr", Value: arr65}})
		if err != nil {
			t.Fatalf("bson.Marshal arr65: %v", err)
		}
		if _, err := capCol.Insert([]byte("c1"), capDoc); err != nil {
			t.Fatalf("Insert c1: %v", err)
		}
		capPlan := query.QueryPlan{
			CollectionName: "ar65638_bson_exact_cap",
			Filter:         query.Eq(query.Field("grp"), query.Lit(query.StringValue("g1"))),
			PostProject:    []query.NamedExpr{{Name: "arr", Expr: query.Field("arr")}},
		}
		cpCap, err := query.Compile(capCol, mgr, capPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: 64 << 10,
		})
		if err != nil {
			t.Fatalf("Compile capPlan: %v", err)
		}
		resCap, err := cpCap.Execute(ctx)
		if err != nil || len(resCap.Rows) != 1 {
			t.Fatalf("Execute capPlan = (rows=%d, err=%v), want (1, nil)", len(resCap.Rows), err)
		}
		if gotLen, gotCap := len(resCap.Rows[0].Values[0].Elems), cap(resCap.Rows[0].Values[0].Elems); gotLen != 65 || gotCap != 65 {
			t.Fatalf("decoded BSON array (len=%d, cap=%d), want exact (65, 65)", gotLen, gotCap)
		}
	})

	t.Run("bson_binary_literal_null_vs_wrapper_and_direct_foreign_id_lookup_budget", func(t *testing.T) {
		// Codex PRRT_kwDOWSOVKs7Kjgy5 + Autoreview 6563987368 cross-file:
		// 1. BSON Binary {"\$binary":null} returns SQL NULL (not $binary wrapper).
		// 2. Direct foreign _id lookup with small ForeignFields projection rejects
		//    an oversized foreign doc under tight MaxMemoryBytes.
		d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
		}
		defer func() {
			_ = d.Close()
			cleanup()
		}()
		mgr := collections.NewCollectionManager(d)
		defer func() { _ = mgr.Close() }()

		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar65639_bin_null",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection bin_null: %v", err)
		}
		bnCol, _ := mgr.OpenCollection("ar65639_bin_null")
		nullBin := []byte(`{"$binary":null}`)
		arrBin := []byte(`{"$tag":[{"x":7}]}`)
		litBracketBin := []byte(`{"$tag":{"[0]":{"x":9}}}`)
		exactDec, err := bson.ParseDecimal128("42")
		if err != nil {
			t.Fatalf("ParseDecimal128(42): %v", err)
		}
		fracDec, err := bson.ParseDecimal128("1.25")
		if err != nil {
			t.Fatalf("ParseDecimal128(1.25): %v", err)
		}
		bnDoc, err := bson.Marshal(bson.D{
			{Key: "bin", Value: bson.Binary{Subtype: 0, Data: nullBin}},
			{Key: "wrap", Value: bson.D{
				{Key: "bin", Value: bson.Binary{Subtype: 0, Data: nullBin}},
				{Key: "arr", Value: bson.Binary{Subtype: 0, Data: arrBin}},
				{Key: "exact_dec", Value: exactDec},
				{Key: "frac_dec", Value: fracDec},
				{Key: "i64", Value: int64(7)},
			}},
			{Key: "arr", Value: bson.Binary{Subtype: 0, Data: arrBin}},
			{Key: "lit", Value: bson.Binary{Subtype: 0, Data: litBracketBin}},
		})
		if err != nil {
			t.Fatalf("bson.Marshal bnDoc: %v", err)
		}
		if _, err := bnCol.Insert([]byte("d1"), bnDoc); err != nil {
			t.Fatalf("Insert bnDoc: %v", err)
		}
		bnPlan := query.QueryPlan{
			CollectionName: "ar65639_bin_null",
			PostProject: []query.NamedExpr{
				{Name: "top_null", Expr: query.Call("JSON_EXTRACT", query.Call("JSON_EXTRACT", query.Field("_doc"), query.Lit(query.StringValue("$.bin"))), query.Lit(query.StringValue("$.$binary")))},
				{Name: "nested_null", Expr: query.Call("JSON_EXTRACT", query.Call("JSON_EXTRACT", query.Field("_doc"), query.Lit(query.StringValue("$.wrap"))), query.Lit(query.StringValue("$.bin.$binary")))},
				{Name: "top_arr", Expr: query.Call("JSON_EXTRACT", query.Call("JSON_EXTRACT", query.Field("_doc"), query.Lit(query.StringValue("$.arr"))), query.Lit(query.StringValue("$.$tag[0].x")))},
				{Name: "nested_arr", Expr: query.Call("JSON_EXTRACT", query.Call("JSON_EXTRACT", query.Field("_doc"), query.Lit(query.StringValue("$.wrap"))), query.Lit(query.StringValue("$.arr.$tag[0].x")))},
				{Name: "lit_bracket", Expr: query.Call("JSON_EXTRACT", query.Call("JSON_EXTRACT", query.Field("_doc"), query.Lit(query.StringValue("$.lit"))), query.Lit(query.StringValue("$.$tag[0].x")))},
				{Name: "nested_exact_dec", Expr: query.Call("JSON_EXTRACT", query.Call("JSON_EXTRACT", query.Field("_doc"), query.Lit(query.StringValue("$.wrap"))), query.Lit(query.StringValue("$.exact_dec.$numberDecimal")))},
				{Name: "nested_frac_dec", Expr: query.Call("JSON_EXTRACT", query.Call("JSON_EXTRACT", query.Field("_doc"), query.Lit(query.StringValue("$.wrap"))), query.Lit(query.StringValue("$.frac_dec.$numberDecimal")))},
				{Name: "nested_i64", Expr: query.Call("JSON_EXTRACT", query.Call("JSON_EXTRACT", query.Field("_doc"), query.Lit(query.StringValue("$.wrap"))), query.Lit(query.StringValue("$.i64.$numberLong")))},
			},
		}
		cpBN, err := query.Compile(bnCol, mgr, bnPlan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if err != nil {
			t.Fatalf("Compile bnPlan: %v", err)
		}
		resBN, err := cpBN.Execute(ctx)
		if err != nil || len(resBN.Rows) != 1 {
			t.Fatalf("Execute bnPlan = (rows=%d, err=%v)", len(resBN.Rows), err)
		}
		if resBN.Rows[0].Values[0].Kind != query.KindNull || resBN.Rows[0].Values[1].Kind != query.KindNull {
			t.Fatalf("literal {$binary:null} got (%+v, %+v), want (NULL, NULL)", resBN.Rows[0].Values[0], resBN.Rows[0].Values[1])
		}
		if resBN.Rows[0].Values[2].Kind != query.KindInt64 || resBN.Rows[0].Values[2].I64 != 7 ||
			resBN.Rows[0].Values[3].Kind != query.KindInt64 || resBN.Rows[0].Values[3].I64 != 7 {
			t.Fatalf("binary JSON array traversal got (%+v, %+v), want (7, 7)", resBN.Rows[0].Values[2], resBN.Rows[0].Values[3])
		}
		if resBN.Rows[0].Values[4].Kind != query.KindInt64 || resBN.Rows[0].Values[4].I64 != 9 {
			t.Fatalf("binary JSON literal [0] object key got %+v, want 9", resBN.Rows[0].Values[4])
		}
		if resBN.Rows[0].Values[5].Kind != query.KindNull {
			t.Fatalf("nested exact Decimal128.$numberDecimal in SQL mode got %+v, want NULL", resBN.Rows[0].Values[5])
		}
		if resBN.Rows[0].Values[6].Kind != query.KindString || resBN.Rows[0].Values[6].AsString() != "1.25" {
			t.Fatalf("nested fractional Decimal128.$numberDecimal in SQL mode got %+v, want '1.25'", resBN.Rows[0].Values[6])
		}
		if resBN.Rows[0].Values[7].Kind != query.KindNull {
			t.Fatalf("nested Int64.$numberLong in SQL mode got %+v, want NULL", resBN.Rows[0].Values[7])
		}

		// Direct foreign _id lookup with small projection on oversized foreign doc.
		for _, name := range []string{"ar65639_fk_l", "ar65639_fk_r"} {
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{
				Name:    name,
				Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("CreateCollection(%s): %v", name, err)
			}
		}
		fkL, _ := mgr.OpenCollection("ar65639_fk_l")
		fkR, _ := mgr.OpenCollection("ar65639_fk_r")
		if _, err := fkL.Insert([]byte("l1"), []byte(`{"fk":"r1"}`)); err != nil {
			t.Fatalf("Insert fkL: %v", err)
		}
		bigForeign := []byte(`{"small":"ok","pad":"` + strings.Repeat("F", 12288) + `"}`)
		if _, err := fkR.Insert([]byte("r1"), bigForeign); err != nil {
			t.Fatalf("Insert fkR: %v", err)
		}
		fkPlan := query.QueryPlan{
			CollectionName: "ar65639_fk_l",
			Lookup: &query.LookupSpec{
				ForeignCollection: "ar65639_fk_r",
				LocalField:        "fk",
				ForeignField:      "_id",
				As:                "r",
				ForeignFields:     []string{"small"},
				JoinKind:          query.JoinInner,
			},
			PostProject: []query.NamedExpr{
				{Name: "small", Expr: query.Field("r.small")},
			},
		}
		cpFKTight, err := query.Compile(fkL, mgr, fkPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: 4096,
		})
		if err != nil {
			t.Fatalf("Compile fkTight: %v", err)
		}
		if _, err := cpFKTight.Execute(ctx); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("direct foreign _id lookup oversized doc tight 4 KiB err = %v, want ErrMemoryLimitExceeded", err)
		}
		cpFKOK, err := query.Compile(fkL, mgr, fkPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: 64 << 10,
		})
		if err != nil {
			t.Fatalf("Compile fkOK: %v", err)
		}
		resFK, err := cpFKOK.Execute(ctx)
		if err != nil || len(resFK.Rows) != 1 || resFK.Rows[0].Values[0].AsString() != "ok" {
			t.Fatalf("direct foreign _id lookup 64 KiB = (rows=%+v, err=%v), want [ok]", resFK.Rows, err)
		}
	})

	t.Run("autoreview_6564456008_objectid_and_raw_bson_container_arena_budget", func(t *testing.T) {
		d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
		}
		defer func() {
			_ = d.Close()
			cleanup()
		}()
		mgr := collections.NewCollectionManager(d)
		defer func() { _ = mgr.Close() }()

		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar65644_bson",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar65644_bson: %v", err)
		}
		col, _ := mgr.OpenCollection("ar65644_bson")
		wantOID := bson.NewObjectID()
		bigArr := make(bson.A, 256)
		bigObj := make(bson.D, 256)
		for i := 0; i < 256; i++ {
			bigArr[i] = nil
			bigObj[i] = bson.E{Key: fmt.Sprintf("k%03d", i), Value: int32(i)}
		}
		rawDoc, err := bson.Marshal(bson.D{
			{Key: "oid", Value: wantOID},
			{Key: "wrap", Value: bson.D{{Key: "oid", Value: wantOID}}},
			{Key: "lit_oid", Value: bson.D{{Key: "$oid", Value: wantOID.Hex()}}},
			{Key: "big_arr", Value: bigArr},
			{Key: "big_obj", Value: bigObj},
		})
		if err != nil {
			t.Fatalf("bson.Marshal: %v", err)
		}
		if _, err := col.Insert([]byte("d1"), rawDoc); err != nil {
			t.Fatalf("Insert: %v", err)
		}

		// 1. PRRT_kwDOWSOVKs7Kkf28 + Codex PRRT_kwDOWSOVKs7Kk9uG & PRRT_kwDOWSOVKs7Kk9uP:
		//    - direct JSON_EXTRACT(_doc, '$.oid') returns native KindObjectID
		//    - JSON_TEXT(JSON_EXTRACT(_doc, '$.oid')) returns 24-char hex string
		//    - fused JSON_EXTRACT(JSON_EXTRACT(_doc, '$.wrap'), '$.oid') preserves
		//      container {"$oid":...} semantics matching materialized extraction
		//    - literal {"$oid":...} returns KindObject
		//    - nested $.$oid wrapper traversal still returns the 24-char hex string.
		oidPlan := query.QueryPlan{
			CollectionName: "ar65644_bson",
			PostProject: []query.NamedExpr{
				{Name: "oid", Expr: query.Call("JSON_EXTRACT", query.Field("_doc"), query.Lit(query.StringValue("$.oid")))},
				{Name: "lit_oid", Expr: query.Call("JSON_EXTRACT", query.Field("_doc"), query.Lit(query.StringValue("$.lit_oid")))},
				{Name: "oid_hex", Expr: query.Call("JSON_EXTRACT", query.Call("JSON_EXTRACT", query.Field("_doc"), query.Lit(query.StringValue("$.oid"))), query.Lit(query.StringValue("$.$oid")))},
				{Name: "oid_text", Expr: query.Call("JSON_TEXT", query.Call("JSON_EXTRACT", query.Field("_doc"), query.Lit(query.StringValue("$.oid"))))},
				{Name: "wrap_oid", Expr: query.Call("JSON_EXTRACT", query.Call("JSON_EXTRACT", query.Field("_doc"), query.Lit(query.StringValue("$.wrap"))), query.Lit(query.StringValue("$.oid")))},
			},
		}
		cpOID, err := query.Compile(col, mgr, oidPlan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if err != nil {
			t.Fatalf("Compile oidPlan: %v", err)
		}
		resOID, err := cpOID.Execute(ctx)
		if err != nil || len(resOID.Rows) != 1 {
			t.Fatalf("Execute oidPlan = (rows=%d, err=%v)", len(resOID.Rows), err)
		}
		vOID := resOID.Rows[0].Values[0]
		if vOID.Kind != query.KindObjectID || string(vOID.Bytes) != string(wantOID[:]) {
			t.Fatalf("JSON_EXTRACT(_doc, '$.oid') = %+v, want KindObjectID(%x)", vOID, wantOID[:])
		}
		vLit := resOID.Rows[0].Values[1]
		if vLit.Kind != query.KindObject {
			t.Fatalf("JSON_EXTRACT(_doc, '$.lit_oid') kind = %v, want KindObject", vLit.Kind)
		}
		vHex := resOID.Rows[0].Values[2]
		if vHex.Kind != query.KindString || vHex.AsString() != wantOID.Hex() {
			t.Fatalf("JSON_EXTRACT(JSON_EXTRACT(_doc, '$.oid'), '$.$oid') = %+v, want %q", vHex, wantOID.Hex())
		}
		vText := resOID.Rows[0].Values[3]
		if vText.Kind != query.KindString || vText.AsString() != wantOID.Hex() {
			t.Fatalf("JSON_TEXT(JSON_EXTRACT(_doc, '$.oid')) = %+v, want %q", vText, wantOID.Hex())
		}
		vWrapOID := resOID.Rows[0].Values[4]
		if vWrapOID.Kind != query.KindObject {
			t.Fatalf("fused JSON_EXTRACT(JSON_EXTRACT(_doc, '$.wrap'), '$.oid') = %+v, want KindObject({$oid:...})", vWrapOID)
		}

		// 2. PRRT_kwDOWSOVKs7Kkf3B: raw BSON array and embedded document of
		//    nulls/ints both charge the ByteArena budget before allocating.
		for _, tc := range []struct {
			name string
			path string
		}{
			{name: "raw_bson_array_nulls", path: "$.big_arr"},
			{name: "raw_bson_object_ints", path: "$.big_obj"},
		} {
			plan := query.QueryPlan{
				CollectionName: "ar65644_bson",
				PostProject: []query.NamedExpr{
					{Name: "v", Expr: query.Call("JSON_EXTRACT", query.Field("_doc"), query.Lit(query.StringValue(tc.path)))},
				},
			}
			cpTight, err := query.Compile(col, mgr, plan, query.QueryOptions{
				NullSemantics:  query.NullSemanticsSQL,
				MaxMemoryBytes: 8192,
			})
			if err != nil {
				t.Fatalf("Compile %s tight: %v", tc.name, err)
			}
			if _, err := cpTight.Execute(ctx); !errors.Is(err, query.ErrMemoryLimitExceeded) {
				t.Fatalf("%s under tight 8 KiB budget err = %v, want ErrMemoryLimitExceeded", tc.name, err)
			}
		}

		// 3. PRRT_kwDOWSOVKs7KlKsw: raw BSON Extended JSON fallback bounds
		//    wrapper + Extended JSON allocations under tight arena budget and
		//    detaches extracted strings from the encoder buffer.
		bigBinData := []byte(strings.Repeat("\xab", 16<<10))
		bigBinDoc, err := bson.Marshal(bson.D{
			{Key: "big_bin", Value: bson.Binary{Subtype: 0x80, Data: bigBinData}},
		})
		if err != nil {
			t.Fatalf("bson.Marshal bigBinDoc: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar65647_bigbin",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar65647_bigbin: %v", err)
		}
		bbCol, _ := mgr.OpenCollection("ar65647_bigbin")
		if _, err := bbCol.Insert([]byte("b1"), bigBinDoc); err != nil {
			t.Fatalf("Insert bigBinDoc: %v", err)
		}
		bbPlan := query.QueryPlan{
			CollectionName: "ar65647_bigbin",
			PostProject: []query.NamedExpr{
				{Name: "sub", Expr: query.Call("JSON_EXTRACT", query.Call("JSON_EXTRACT", query.Field("_doc"), query.Lit(query.StringValue("$.big_bin"))), query.Lit(query.StringValue("$.$binary.subType")))},
			},
		}
		cpBBTight, err := query.Compile(bbCol, mgr, bbPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: 4096,
		})
		if err != nil {
			t.Fatalf("Compile bbTight: %v", err)
		}
		if _, err := cpBBTight.Execute(ctx); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("raw BSON ExtJSON fallback under tight 4 KiB budget err = %v, want ErrMemoryLimitExceeded", err)
		}
		cpBBOK, err := query.Compile(bbCol, mgr, bbPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: 128 << 10,
		})
		if err != nil {
			t.Fatalf("Compile bbOK: %v", err)
		}
		resBB, err := cpBBOK.Execute(ctx)
		if err != nil || len(resBB.Rows) != 1 || resBB.Rows[0].Values[0].AsString() != "80" {
			t.Fatalf("raw BSON ExtJSON fallback 128 KiB = (rows=%+v, err=%v), want [80]", resBB.Rows, err)
		}

		// 4. Autoreview 6564799302 cross-file: indexed lookup trusts the visitor's
		//    raw-document RLS decision and agrees with scan lookup on duplicate
		//    nested BSON keys.
		for _, spec := range []struct {
			name    string
			indexed bool
		}{
			{name: "ar65647_rls_idx", indexed: true},
			{name: "ar65647_rls_scan", indexed: false},
		} {
			meta := &collections.CollectionMeta{
				Name:    spec.name,
				Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
			}
			if spec.indexed {
				meta.Indexes = []collections.IndexDefinition{{Name: "idx_fk", Field: "fk"}}
			}
			if _, err := mgr.CreateCollection(meta); err != nil {
				t.Fatalf("CreateCollection %s: %v", spec.name, err)
			}
			mgr.SetCollectionRLSPolicy(spec.name, collections.RLSPolicy{Enabled: true, TenantField: "tenant.id"})
			fCol, err := mgr.OpenCollection(spec.name)
			if err != nil {
				t.Fatalf("OpenCollection %s: %v", spec.name, err)
			}
			dupDoc, err := bson.Marshal(bson.D{
				{Key: "fk", Value: "k1"},
				{Key: "val", Value: "visible_row"},
				{Key: "tenant", Value: bson.D{{Key: "id", Value: "t1"}}},
				{Key: "tenant", Value: bson.D{{Key: "id", Value: "t2"}}},
			})
			if err != nil {
				t.Fatalf("bson.Marshal dupDoc: %v", err)
			}
			bypassCtx := collections.WithPrincipal(ctx, collections.Principal{AllowBypass: true})
			if _, err := fCol.InsertContext(bypassCtx, []byte("r1"), dupDoc); err != nil {
				t.Fatalf("Insert dupDoc into %s: %v", spec.name, err)
			}
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar65647_rls_lhs",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection lhs: %v", err)
		}
		lhsCol, _ := mgr.OpenCollection("ar65647_rls_lhs")
		if _, err := lhsCol.Insert([]byte("l1"), []byte(`{"fk":"k1"}`)); err != nil {
			t.Fatalf("Insert lhs: %v", err)
		}
		t1Ctx := collections.WithPrincipal(ctx, collections.Principal{TenantID: "t1"})
		runLookup := func(foreignName string) int {
			plan := query.QueryPlan{
				CollectionName: "ar65647_rls_lhs",
				Lookup: &query.LookupSpec{
					ForeignCollection: foreignName,
					LocalField:        "fk",
					ForeignField:      "fk",
					As:                "r",
					ForeignFields:     []string{"val"},
					JoinKind:          query.JoinInner,
				},
				PostProject: []query.NamedExpr{
					{Name: "v", Expr: query.Field("r.val")},
				},
			}
			cp, err := query.Compile(lhsCol, mgr, plan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
			if err != nil {
				t.Fatalf("Compile lookup %s: %v", foreignName, err)
			}
			res, err := cp.Execute(t1Ctx)
			if err != nil {
				t.Fatalf("Execute lookup %s: %v", foreignName, err)
			}
			return len(res.Rows)
		}
		gotIdx := runLookup("ar65647_rls_idx")
		gotScan := runLookup("ar65647_rls_scan")
		if gotIdx != gotScan || gotIdx != 1 {
			t.Fatalf("duplicate nested BSON RLS lookup mismatch: indexed=%d, scan=%d, want both 1", gotIdx, gotScan)
		}

		// 5. Autoreview 6564946478:
		//    (a) AppendBSONRelaxedExtJSONWithMaxBytes caps buffer capacity to <= maxBytes.
		smallBSON, err := bson.Marshal(bson.D{{Key: "k", Value: strings.Repeat("x", 120)}})
		if err != nil {
			t.Fatalf("bson.Marshal smallBSON: %v", err)
		}
		outExt, err := collections.AppendBSONRelaxedExtJSONWithMaxBytes(nil, bson.Raw(smallBSON), 200)
		if err != nil {
			t.Fatalf("AppendBSONRelaxedExtJSONWithMaxBytes(200): %v", err)
		}
		if int64(cap(outExt)) > 200 {
			t.Fatalf("AppendBSONRelaxedExtJSONWithMaxBytes cap=%d exceeds maxBytes=200", cap(outExt))
		}

		//    (b) Parallel row lookup counts candidate documents toward MaxScanDocs
		//        BEFORE an opaque RLS predicate rejects all rows.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar65649_rls_scan_limit",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection rls_scan_limit: %v", err)
		}
		mgr.SetCollectionRLSPolicy("ar65649_rls_scan_limit", collections.RLSPolicy{
			Enabled: true,
			ReadPredicate: func(_ context.Context, _ collections.Principal, _ []byte) (bool, error) {
				return false, nil
			},
		})
		rlsLimCol, err := mgr.OpenCollection("ar65649_rls_scan_limit")
		if err != nil {
			t.Fatalf("OpenCollection rls_scan_limit: %v", err)
		}
		bypassCtx := collections.WithPrincipal(ctx, collections.Principal{AllowBypass: true})
		for i := 0; i < 6; i++ {
			if _, err := rlsLimCol.InsertContext(bypassCtx, []byte(fmt.Sprintf("r%02d", i)), []byte(`{"fk":"k1","v":1}`)); err != nil {
				t.Fatalf("Insert r%02d: %v", i, err)
			}
		}
		rlsLimPlan := query.QueryPlan{
			CollectionName: "ar65647_rls_lhs",
			Lookup: &query.LookupSpec{
				ForeignCollection: "ar65649_rls_scan_limit",
				LocalField:        "fk",
				ForeignField:      "fk",
				As:                "r",
				ForeignFields:     []string{"v"},
				JoinKind:          query.JoinInner,
			},
			PostProject: []query.NamedExpr{
				{Name: "v", Expr: query.Field("r.v")},
			},
		}
		cpRLSLim, err := query.Compile(lhsCol, mgr, rlsLimPlan, query.QueryOptions{
			NullSemantics: query.NullSemanticsSQL,
			MaxScanDocs:   3,
		})
		if err != nil {
			t.Fatalf("Compile rlsLimPlan: %v", err)
		}
		if _, err := cpRLSLim.Execute(t1Ctx); !errors.Is(err, query.ErrScanLimitExceeded) {
			t.Fatalf("parallel opaque RLS lookup with MaxScanDocs=3 err = %v, want ErrScanLimitExceeded", err)
		}

		// 3. Codex P2 PRRT_kwDOWSOVKs7KmcqM: Binary JSON container under a
		//    $-prefixed key charges decoded []Value backing storage against
		//    MaxMemoryBytes BEFORE allocating the container.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar656547_bin_json_container",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection bin_json_container: %v", err)
		}
		binCol, err := mgr.OpenCollection("ar656547_bin_json_container")
		if err != nil {
			t.Fatalf("OpenCollection bin_json_container: %v", err)
		}
		// 200-element JSON array (~400 bytes encoded, ~12800+ bytes as []Value).
		bigJSON := `{"$tag":[` + strings.Repeat("0,", 199) + `0]}`
		binDoc, err := bson.Marshal(bson.D{
			{Key: "_id", Value: "b1"},
			{Key: "bin", Value: bson.Binary{Subtype: 0, Data: []byte(bigJSON)}},
		})
		if err != nil {
			t.Fatalf("bson.Marshal binDoc: %v", err)
		}
		if _, err := binCol.Insert([]byte("b1"), binDoc); err != nil {
			t.Fatalf("Insert binDoc: %v", err)
		}
		binPlan := query.QueryPlan{
			CollectionName: "ar656547_bin_json_container",
			PostProject: []query.NamedExpr{
				{
					Name: "n",
					Expr: query.Call("ARRAY_LENGTH",
						query.Call("JSON_EXTRACT",
							query.Call("JSON_EXTRACT", query.Field("_doc"), query.Lit(query.StringValue("$.bin"))),
							query.Lit(query.StringValue("$.$tag")),
						),
					),
				},
			},
		}
		// Tight MaxMemoryBytes fits the ~430B BSON doc + scalar output,
		// but MUST reject the ~200-element []Value container allocation.
		cpBinTight, err := query.Compile(binCol, mgr, binPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: 4096,
		})
		if err != nil {
			t.Fatalf("Compile binPlan tight: %v", err)
		}
		if _, err := cpBinTight.Execute(ctx); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("Binary JSON $-key container with MaxMemoryBytes=4096 err = %v, want ErrMemoryLimitExceeded", err)
		}
		// Sufficient MaxMemoryBytes succeeds and returns 200.
		cpBinOK, err := query.Compile(binCol, mgr, binPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: 1 << 20,
		})
		if err != nil {
			t.Fatalf("Compile binPlan ok: %v", err)
		}
		resBin, err := cpBinOK.Execute(ctx)
		if err != nil {
			t.Fatalf("Execute binPlan ok: %v", err)
		}
		if len(resBin.Rows) != 1 || resBin.Rows[0].Values[0].I64 != 200 {
			t.Fatalf("Execute binPlan ok rows = %+v, want 1 row with n=200", resBin.Rows)
		}

		// Codex P2 PRRT_kwDOWSOVKs7Kn4Wy: Binary payload containing literal
		// `{"$binary":{}}` must return NULL (not fallback ExtJSON base64) when
		// extracting missing descendant `$.$binary.base64`.
		litBinDoc, err := bson.Marshal(bson.D{
			{Key: "_id", Value: "b_lit"},
			{Key: "bin", Value: bson.Binary{Subtype: 0, Data: []byte(`{"$binary":{}}`)}},
		})
		if err != nil {
			t.Fatalf("bson.Marshal litBinDoc: %v", err)
		}
		if _, err := binCol.Insert([]byte("b_lit"), litBinDoc); err != nil {
			t.Fatalf("Insert litBinDoc: %v", err)
		}
		litBinPlan := query.QueryPlan{
			CollectionName: "ar656547_bin_json_container",
			Filter:         query.Eq(query.Field("_id"), query.Lit(query.StringValue("b_lit"))),
			PostProject: []query.NamedExpr{
				{
					Name: "b64",
					Expr: query.Call("JSON_EXTRACT",
						query.Call("JSON_EXTRACT", query.Field("_doc"), query.Lit(query.StringValue("$.bin"))),
						query.Lit(query.StringValue("$.$binary.base64")),
					),
				},
			},
		}
		cpLitBin, err := query.Compile(binCol, mgr, litBinPlan, query.QueryOptions{
			NullSemantics: query.NullSemanticsSQL,
		})
		if err != nil {
			t.Fatalf("Compile litBinPlan: %v", err)
		}
		resLitBin, err := cpLitBin.Execute(ctx)
		if err != nil {
			t.Fatalf("Execute litBinPlan: %v", err)
		}
		if len(resLitBin.Rows) != 1 || !resLitBin.Rows[0].Values[0].IsNullOrMissing() {
			t.Fatalf("literal Binary {\"$binary\":{}} $.$binary.base64 = %+v, want NULL", resLitBin.Rows)
		}

		// PRRT_kwDOWSOVKs7KoTiy + PRRT_kwDOWSOVKs7KoPkO / PRRT_kwDOWSOVKs7KoTi2:
		// 1) Repeated matching key occurrences in selected RawDocFields must be
		//    admitted upfront by exact count (no uncharged geometric slice growth).
		// 2) tailBudget releases dead temporary TemplateV1 JSON buffers so later
		//    allocations (e.g. RawBSONDocAs / foreign match retention) succeed
		//    under tight MaxMemoryBytes.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar656655_lk_left",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar656655_lk_left: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar656655_lk_right_bson",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar656655_lk_right_bson: %v", err)
		}
		lkLeft, _ := mgr.OpenCollection("ar656655_lk_left")
		lkRightBSON, _ := mgr.OpenCollection("ar656655_lk_right_bson")
		if _, err := lkLeft.Insert([]byte("l1"), []byte(`{"fk":"k1"}`)); err != nil {
			t.Fatalf("insert lkLeft: %v", err)
		}
		// Build a BSON doc with 64 repeated "dup" keys (exact count = 64 -> 128 Value slots).
		var dupElems bson.D
		dupElems = append(dupElems, bson.E{Key: "fk", Value: "k1"})
		for i := 0; i < 64; i++ {
			dupElems = append(dupElems, bson.E{Key: "dup", Value: nil})
		}
		dupRaw, err := bson.Marshal(dupElems)
		if err != nil {
			t.Fatalf("marshal dupElems: %v", err)
		}
		if _, err := lkRightBSON.Insert([]byte("r1"), dupRaw); err != nil {
			t.Fatalf("insert lkRightBSON: %v", err)
		}
		dupPlan := query.QueryPlan{
			CollectionName: "ar656655_lk_left",
			Lookup: &query.LookupSpec{
				ForeignCollection: "ar656655_lk_right_bson",
				LocalField:        "fk",
				ForeignField:      "fk",
				As:                "r",
				ForeignFields:     []string{"fk"},
				RawDocAs:          "raw_doc",
				RawDocFields:      []string{"dup"},
				JoinKind:          query.JoinInner,
			},
			PostProject: []query.NamedExpr{
				{Name: "fk", Expr: query.Field("fk")},
			},
		}
		// Exact kv slice for 64 repeated keys is 128 * sizeof(Value) (~6 KiB),
		// so a 2048B budget must reject cleanly before allocating.
		cpDupTight, err := query.Compile(lkLeft, mgr, dupPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: 2048,
		})
		if err != nil {
			t.Fatalf("Compile dupPlan tight: %v", err)
		}
		if _, err := cpDupTight.Execute(ctx); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("dupPlan tight budget err = %v, want ErrMemoryLimitExceeded", err)
		}
		cpDupOK, err := query.Compile(lkLeft, mgr, dupPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: 64 << 10,
		})
		if err != nil {
			t.Fatalf("Compile dupPlan ok: %v", err)
		}
		if resDup, err := cpDupOK.Execute(ctx); err != nil || len(resDup.Rows) != 1 {
			t.Fatalf("dupPlan ok = (%+v, %v), want 1 row", resDup.Rows, err)
		}

		// PRRT_kwDOWSOVKs7KoTiy: TemplateV1 foreign lookup with RawDocFields +
		// tight budget that requires tailBudget.release to reclaim the temporary
		// materialized JSON buffer (~4.2KB) before later allocations / match retention.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar656655_lk_right_tpl",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatTemplateV1},
		}); err != nil {
			t.Fatalf("CreateCollection ar656655_lk_right_tpl: %v", err)
		}
		lkRightTpl, _ := mgr.OpenCollection("ar656655_lk_right_tpl")
		tplDoc := []byte(fmt.Sprintf(`{"fk":"k1","keep":"ok","pad":%q}`, strings.Repeat("T", 4096)))
		encTplDoc, encErr := collections.EncodeTemplateV1DocumentJSON(tplDoc)
		if encErr != nil {
			t.Fatalf("EncodeTemplateV1DocumentJSON: %v", encErr)
		}
		if _, err := lkRightTpl.Insert([]byte("t1"), encTplDoc); err != nil {
			t.Fatalf("insert lkRightTpl: %v", err)
		}
		tplPlan := query.QueryPlan{
			CollectionName: "ar656655_lk_left",
			Lookup: &query.LookupSpec{
				ForeignCollection: "ar656655_lk_right_tpl",
				LocalField:        "fk",
				ForeignField:      "fk",
				As:                "r",
				ForeignFields:     []string{"fk"},
				RawDocAs:          "raw_doc",
				RawDocFields:      []string{"keep"},
				JoinKind:          query.JoinInner,
			},
			PostProject: []query.NamedExpr{
				{Name: "keep", Expr: query.Call("JSON_EXTRACT_KEYS", query.Field("raw_doc"), query.Lit(query.StringValue("keep")))},
			},
		}
		// Budget 6600B: fits stored TemplateV1 doc + temporary 4.2KB JSON buffer
		// (released once decoded), leaving enough headroom for retained match;
		// without tailBudget.release, the dead 4.2KB JSON buffer stays charged.
		cpTplTight, err := query.Compile(lkLeft, mgr, tplPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: 6600,
		})
		if err != nil {
			t.Fatalf("Compile tplPlan tight: %v", err)
		}
		resTpl, err := cpTplTight.Execute(ctx)
		if err != nil {
			t.Fatalf("tplPlan tight budget failed (tailBudget release missing?): %v", err)
		}
		if len(resTpl.Rows) != 1 || resTpl.Rows[0].Values[0].AsString() != "ok" {
			t.Fatalf("tplPlan tight rows = %+v, want keep=ok", resTpl.Rows)
		}

		// PRRT_kwDOWSOVKs7KotfH + cross-file _doc BSON expansion budget check:
		// 1. After a prior row allocates a 64 KiB arena chunk and Reset() retains
		//    it empty, a small BSON scalar extraction under MaxMemoryBytes=64KiB
		//    must reclaim the empty chunk rather than failing prematurely.
		// 2. Projecting _doc on a BSON document whose relaxed ExtJSON expands
		//    past MaxMemoryBytes must fail closed with ErrMemoryLimitExceeded.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar656676_bson_arena",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar656676_bson_arena: %v", err)
		}
		bsonArenaCol, _ := mgr.OpenCollection("ar656676_bson_arena")
		row1Raw, _ := bson.Marshal(bson.D{
			{Key: "id", Value: int32(1)},
			{Key: "s", Value: strings.Repeat("x", 100)},
			{Key: "re", Value: bson.Regex{Pattern: "^foo$", Options: "i"}},
		})
		row2Raw, _ := bson.Marshal(bson.D{
			{Key: "id", Value: int32(2)},
			{Key: "s", Value: strings.Repeat("y", 100)},
			{Key: "re", Value: bson.Regex{Pattern: "^bar$", Options: "im"}},
		})
		if _, err := bsonArenaCol.Insert([]byte("a1"), row1Raw); err != nil {
			t.Fatalf("insert a1: %v", err)
		}
		if _, err := bsonArenaCol.Insert([]byte("a2"), row2Raw); err != nil {
			t.Fatalf("insert a2: %v", err)
		}
		arenaResetPlan := query.QueryPlan{
			CollectionName: "ar656676_bson_arena",
			PostProject: []query.NamedExpr{
				{Name: "id", Expr: query.Field("id")},
				{Name: "pat", Expr: query.Call("JSON_EXTRACT_KEYS", query.Field("_doc"), query.Lit(query.StringValue("re")), query.Lit(query.StringValue("$regularExpression")), query.Lit(query.StringValue("pattern")))},
			},
		}
		cpReset, err := query.Compile(bsonArenaCol, mgr, arenaResetPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: 64 << 10,
		})
		if err != nil {
			t.Fatalf("Compile arenaResetPlan: %v", err)
		}
		if resReset, err := cpReset.Execute(ctx); err != nil || len(resReset.Rows) != 2 {
			t.Fatalf("arenaResetPlan = (%+v, %v), want 2 rows", resReset.Rows, err)
		}

		// _doc expansion budget check: 2048B binary BSON (~2070B raw) expands to
		// ~2775B relaxed ExtJSON; a 2400B MaxMemoryBytes budget must reject it
		// with ErrMemoryLimitExceeded before allocating the expanded JSON.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar656676_bson_expand",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar656676_bson_expand: %v", err)
		}
		bsonExpandCol, _ := mgr.OpenCollection("ar656676_bson_expand")
		expandRaw, _ := bson.Marshal(bson.D{
			{Key: "b", Value: bson.Binary{Subtype: 0x00, Data: []byte(strings.Repeat("\xab", 2048))}},
		})
		if _, err := bsonExpandCol.Insert([]byte("e1"), expandRaw); err != nil {
			t.Fatalf("insert e1: %v", err)
		}
		docExpandPlan := query.QueryPlan{
			CollectionName: "ar656676_bson_expand",
			PostProject: []query.NamedExpr{
				{Name: "d", Expr: query.Field("_doc")},
			},
		}
		cpExpandTight, err := query.Compile(bsonExpandCol, mgr, docExpandPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: 2400,
		})
		if err != nil {
			t.Fatalf("Compile docExpandPlan: %v", err)
		}
		if _, err := cpExpandTight.Execute(ctx); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("docExpandPlan tight budget err = %v, want ErrMemoryLimitExceeded", err)
		}

		// Review 6567028094 cross-file findings:
		// 1. Non-indexed top-N scan on TemplateV1 with structured filter/sort field
		//    must enforce MaxMemoryBytes before expanding oversized TemplateV1 docs.
		// 2. Parallel lookup fallback with structured TemplateV1 foreign key (array)
		//    must enforce MaxMemoryBytes before matching even when no local key matches.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar656702_tpl_big",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatTemplateV1},
		}); err != nil {
			t.Fatalf("CreateCollection ar656702_tpl_big: %v", err)
		}
		tplBigCol, _ := mgr.OpenCollection("ar656702_tpl_big")
		bigTplJSON := []byte(fmt.Sprintf(`{"tags":["no_match"],"rank":1,"pad":%q}`, strings.Repeat("P", 12000)))
		encBigTpl, err := collections.EncodeTemplateV1DocumentJSON(bigTplJSON)
		if err != nil {
			t.Fatalf("EncodeTemplateV1DocumentJSON(big): %v", err)
		}
		if _, err := tplBigCol.Insert([]byte("b1"), encBigTpl); err != nil {
			t.Fatalf("insert tplBigCol: %v", err)
		}
		topNBigPlan := query.QueryPlan{
			CollectionName: "ar656702_tpl_big",
			Filter:         query.Eq(query.Field("tags"), query.Lit(query.StringValue("match_none"))),
			OrderBy:        []query.OrderBySpec{{Field: "rank", Desc: false}},
			Limit:          1,
		}
		cpTopNTight, err := query.Compile(tplBigCol, mgr, topNBigPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsMongo,
			MaxMemoryBytes: 2048,
		})
		if err != nil {
			t.Fatalf("Compile topNBigPlan: %v", err)
		}
		if _, err := cpTopNTight.Execute(ctx); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("topNBigPlan tight budget err = %v, want ErrMemoryLimitExceeded", err)
		}

		lkBigPlan := query.QueryPlan{
			CollectionName: "ar656655_lk_left",
			Lookup: &query.LookupSpec{
				ForeignCollection: "ar656702_tpl_big",
				LocalField:        "fk",
				ForeignField:      "tags",
				As:                "m",
				JoinKind:          query.JoinInner,
			},
		}
		cpLkBigTight, err := query.Compile(lkLeft, mgr, lkBigPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsMongo,
			MaxMemoryBytes: 2048,
		})
		if err != nil {
			t.Fatalf("Compile lkBigPlan: %v", err)
		}
		if _, err := cpLkBigTight.Execute(ctx); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("lkBigPlan tight budget err = %v, want ErrMemoryLimitExceeded", err)
		}
	})
}
