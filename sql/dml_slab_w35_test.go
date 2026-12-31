package sql

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"treedb.dev/collections"
	"treedb.dev/query"
)

func TestW35_PooledUpdateOpsSlabUsedLenAndFallback(t *testing.T) {
	colDef := &collections.RowColumnDef{Name: "balance", Type: collections.RowColInt64}

	// Acquire n < classCap across two size classes, populate [:n], release, re-acquire full classCap.
	for _, tc := range []struct {
		n        int
		classCap int
	}{
		{n: 17, classCap: 32},
		{n: 257, classCap: 512},
	} {
		// Isolate class pool with a dedicated handle check + full classCap re-acquire.
		s, h := getPooledUpdateOpsSlab(tc.n)
		if h == nil || len(s) != tc.n || cap(s) != tc.n || cap(h.buf) != tc.classCap || h.usedLen != tc.n {
			t.Fatalf("getPooledUpdateOpsSlab(%d): len=%d cap=%d h=%+v want classCap=%d usedLen=%d",
				tc.n, len(s), cap(s), h, tc.classCap, tc.n)
		}
		for i := range s {
			s[i] = compiledUpdateOp{
				Path:     fmt.Sprintf("col_%d", i),
				Kind:     updateOpInc,
				DeltaI64: int64(i + 1),
				Val:      query.StringValue("payload"),
				RowCol:   colDef,
			}
		}
		putPooledUpdateOpsSlab(h)
		if h.usedLen != 0 {
			t.Fatalf("putPooledUpdateOpsSlab(%d) did not reset usedLen: %d", tc.n, h.usedLen)
		}
		for i, op := range h.buf[:tc.classCap] {
			if op.Path != "" || op.Kind != 0 || op.DeltaI64 != 0 || op.RowCol != nil || op.Val.Bytes != nil {
				t.Fatalf("n=%d slot %d not cleared after putPooledUpdateOpsSlab: %+v", tc.n, i, op)
			}
		}

		// Re-acquire full classCap and verify zero stale leakage.
		full, hf := getPooledUpdateOpsSlab(tc.classCap)
		if hf == nil || len(full) != tc.classCap || cap(full) != tc.classCap || hf.usedLen != tc.classCap {
			t.Fatalf("re-acquire full(%d): len=%d cap=%d h=%+v", tc.classCap, len(full), cap(full), hf)
		}
		for i, op := range full {
			if op.Path != "" || op.Kind != 0 || op.DeltaI64 != 0 || op.RowCol != nil || op.Val.Bytes != nil {
				t.Fatalf("re-acquire full(%d) slot %d leaked stale value: %+v", tc.classCap, i, op)
			}
		}
		putPooledUpdateOpsSlab(hf)
	}

	// Verify fallback clearing when usedLen is 0, -1, or > classCap.
	for _, badUsed := range []int{0, -1, 33} {
		_, h := getPooledUpdateOpsSlab(17)
		if h == nil || cap(h.buf) != 32 {
			t.Fatalf("badUsed=%d: unexpected handle %+v", badUsed, h)
		}
		for i := range h.buf[:cap(h.buf)] {
			h.buf[i] = compiledUpdateOp{
				Path:     fmt.Sprintf("dirty_%d", i),
				Kind:     updateOpSet,
				DeltaI64: int64(i + 100),
				Val:      query.StringValue("dirty"),
				RowCol:   colDef,
			}
		}
		h.usedLen = badUsed
		putPooledUpdateOpsSlab(h)
		if h.usedLen != 0 {
			t.Fatalf("badUsed=%d: usedLen not reset to 0: %d", badUsed, h.usedLen)
		}
		for i, op := range h.buf[:cap(h.buf)] {
			if op.Path != "" || op.Kind != 0 || op.DeltaI64 != 0 || op.RowCol != nil || op.Val.Bytes != nil {
				t.Fatalf("badUsed=%d: fallback failed to clear slot %d: %+v", badUsed, i, op)
			}
		}
	}

	// Concurrent -race check across mixed sizes.
	reqs := []int{16, 17, 256, 257, 1024}
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 64 {
				n := reqs[(id+i)%len(reqs)]
				s, h := getPooledUpdateOpsSlab(n)
				if h == nil || len(s) != n || cap(s) != n || h.usedLen != n {
					t.Errorf("worker %d iter %d: invalid slab len=%d cap=%d h=%+v", id, i, len(s), cap(s), h)
					return
				}
				for j, op := range s {
					if op.Path != "" || op.Kind != 0 || op.DeltaI64 != 0 || op.RowCol != nil || op.Val.Bytes != nil {
						t.Errorf("worker %d iter %d: stale slot %d: %+v", id, i, j, op)
						putPooledUpdateOpsSlab(h)
						return
					}
				}
				s[0] = compiledUpdateOp{Path: "a", Kind: updateOpSet, DeltaI64: int64(id), RowCol: colDef}
				s[n-1] = compiledUpdateOp{Path: "z", Kind: updateOpInc, DeltaI64: int64(i), Val: query.StringValue("v")}
				putPooledUpdateOpsSlab(h)
			}
		}(g)
	}
	wg.Wait()
}

func TestW35_PooledValuesSlabUsedLenAndFallback(t *testing.T) {
	resetValuesSlabStrongForTest(t)

	for _, tc := range []struct {
		n        int
		classCap int
	}{
		{n: 17, classCap: 32},
		{n: 257, classCap: 512},
	} {
		s, h := getPooledValuesSlab(tc.n)
		if h == nil || len(s) != tc.n || cap(s) != tc.n || cap(h.buf) != tc.classCap || h.usedLen != tc.n {
			t.Fatalf("getPooledValuesSlab(%d): len=%d cap=%d h=%+v want classCap=%d usedLen=%d",
				tc.n, len(s), cap(s), h, tc.classCap, tc.n)
		}
		for i := range s {
			s[i] = query.StringValue(fmt.Sprintf("val_%d", i))
		}
		putPooledValuesSlab(h)
		if h.usedLen != 0 {
			t.Fatalf("putPooledValuesSlab(%d) did not reset usedLen: %d", tc.n, h.usedLen)
		}
		assertValuesSlabZeroed(t, h, tc.classCap)

		// Re-acquire full classCap (hits strong freelist) and verify zero stale leakage.
		full, hf := getPooledValuesSlab(tc.classCap)
		if hf != h || len(full) != tc.classCap || cap(full) != tc.classCap || hf.usedLen != tc.classCap {
			t.Fatalf("re-acquire full(%d): len=%d cap=%d got=%p want=%p usedLen=%d",
				tc.classCap, len(full), cap(full), hf, h, hf.usedLen)
		}
		for i, v := range full {
			if v.Kind != 0 || v.Bytes != nil || v.Elems != nil || v.I64 != 0 {
				t.Fatalf("re-acquire full(%d) slot %d leaked stale value: %+v", tc.classCap, i, v)
			}
		}
		putPooledValuesSlab(hf)
	}

	// Verify sync.Pool spill hit path also sets usedLen and enforces 3-index cap.
	resetValuesSlabStrongForTest(t)
	overflow := make([]*pooledValuesSlab, valuesSlabStrongMaxPerClass+1)
	for i := range overflow {
		_, h := getPooledValuesSlab(17)
		overflow[i] = h
	}
	for _, h := range overflow {
		putPooledValuesSlab(h)
	}
	// Drain strong bin so the next acquire falls through to valuesSlabPools[classIdx].Get().
	drained := make([]*pooledValuesSlab, valuesSlabStrongMaxPerClass)
	for i := range drained {
		_, drained[i] = getPooledValuesSlab(17)
	}
	spilled, hs := getPooledValuesSlab(19)
	if hs == nil || len(spilled) != 19 || cap(spilled) != 19 || hs.usedLen != 19 || cap(hs.buf) != 32 {
		t.Fatalf("sync.Pool spill acquire invalid: len=%d cap=%d h=%+v", len(spilled), cap(spilled), hs)
	}
	spilled[18] = query.StringValue("spill")
	putPooledValuesSlab(hs)
	assertValuesSlabZeroed(t, hs, 32)
	for _, h := range drained {
		putPooledValuesSlab(h)
	}

	// Verify fallback clearing when usedLen is 0, -1, or > classCap.
	resetValuesSlabStrongForTest(t)
	for _, badUsed := range []int{0, -1, 33} {
		_, h := getPooledValuesSlab(17)
		if h == nil || cap(h.buf) != 32 {
			t.Fatalf("badUsed=%d: unexpected handle %+v", badUsed, h)
		}
		for i := range h.buf[:cap(h.buf)] {
			h.buf[i] = query.StringValue(fmt.Sprintf("dirty_%d", i))
		}
		h.usedLen = badUsed
		putPooledValuesSlab(h)
		if h.usedLen != 0 {
			t.Fatalf("badUsed=%d: usedLen not reset to 0: %d", badUsed, h.usedLen)
		}
		assertValuesSlabZeroed(t, h, 32)
	}

	// Concurrent -race check across mixed sizes.
	reqs := []int{16, 17, 256, 257, 1024}
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 64 {
				n := reqs[(id+i)%len(reqs)]
				s, h := getPooledValuesSlab(n)
				if h == nil || len(s) != n || cap(s) != n || h.usedLen != n {
					t.Errorf("worker %d iter %d: invalid slab len=%d cap=%d h=%+v", id, i, len(s), cap(s), h)
					return
				}
				for j, v := range s {
					if v.Kind != 0 || v.Bytes != nil || v.Elems != nil || v.I64 != 0 {
						t.Errorf("worker %d iter %d: stale slot %d: %+v", id, i, j, v)
						putPooledValuesSlab(h)
						return
					}
				}
				s[0] = query.Int64Value(int64(id*1000 + i))
				s[n-1] = query.StringValue("race")
				putPooledValuesSlab(h)
			}
		}(g)
	}
	wg.Wait()
}

func TestW35_InsertMultiRowDocSlabBoundariesAndIsolation(t *testing.T) {
	ctx := context.Background()

	for _, format := range []collections.DocumentFormat{
		collections.DocumentFormatJSON,
		collections.DocumentFormatBSON,
	} {
		t.Run(string(format), func(t *testing.T) {
			mgr, cleanup := openDocEncodeTestManager(t)
			defer cleanup()
			dc := &collections.DocumentConstraints{
				Columns: []collections.DocumentColumnConstraint{
					{Name: "id", Type: collections.RowColInt64, DeclaredType: "BIGINT", PrimaryKey: true, NotNull: true},
					{Name: "body", Type: collections.RowColString, DeclaredType: "TEXT", NotNull: true},
				},
			}
			tableName := "w35_docslab_" + strings.ToLower(string(format))
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{
				Name: tableName,
				Options: collections.CollectionOptions{
					Engine:              "document",
					DocumentFormat:      format,
					DocumentConstraints: dc,
				},
			}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection(tableName)
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}

			// Single-row path must remain exact and 3-index equivalent (cap == len).
			singleStmt := &InsertStmt{
				Table:         tableName,
				Columns:       []string{"id", "body"},
				ColumnsQuoted: []bool{true, true},
				Rows: [][]Expr{{
					&LiteralExpr{Val: query.Int64Value(1)},
					&LiteralExpr{Val: query.StringValue("solo")},
				}},
			}
			_, singleDocs, err := prepareInsertDocsWithConstraints(ctx, mgr, col, dc, singleStmt, nil, format, -1)
			if err != nil {
				t.Fatalf("single-row prepare: %v", err)
			}
			if len(singleDocs) != 1 || cap(singleDocs[0]) != len(singleDocs[0]) {
				t.Fatalf("single-row doc cap mismatch: len=%d cap=%d", len(singleDocs[0]), cap(singleDocs[0]))
			}

			// Multi-row batch with varying lengths:
			// - tiny row 0 (small initial chunkCap)
			// - medium rows triggering docSlab refill (3000 bytes)
			// - oversized row > 4096 bytes (5000 bytes, must fall back to individual alloc)
			// - trailing small rows continuing on the slab
			bodies := []string{
				"a",
				"second",
				strings.Repeat("m", 3000),
				strings.Repeat("L", 5000),
				"tail_1",
				strings.Repeat("k", 2500),
				"tail_2",
			}
			rows := make([][]Expr, len(bodies))
			for i, b := range bodies {
				rows[i] = []Expr{
					&LiteralExpr{Val: query.Int64Value(int64(i + 10))},
					&LiteralExpr{Val: query.StringValue(b)},
				}
			}
			stmt := &InsertStmt{
				Table:         tableName,
				Columns:       []string{"id", "body"},
				ColumnsQuoted: []bool{true, true},
				Rows:          rows,
			}
			ids, docs, err := prepareInsertDocsWithConstraints(ctx, mgr, col, dc, stmt, nil, format, -1)
			if err != nil {
				t.Fatalf("multi-row prepare: %v", err)
			}
			if len(docs) != len(bodies) || len(ids) != len(bodies) {
				t.Fatalf("got %d docs / %d ids, want %d", len(docs), len(ids), len(bodies))
			}

			// Verify every doc has exact 3-index cap == len and expected decoded fields.
			savedCopies := make([][]byte, len(docs))
			for i, doc := range docs {
				if cap(doc) != len(doc) {
					t.Fatalf("docs[%d] cap=%d != len=%d (missing 3-index slice clamp)", i, cap(doc), len(doc))
				}
				savedCopies[i] = append([]byte(nil), doc...)
				if format == collections.DocumentFormatBSON {
					var m bson.M
					if err := bson.Unmarshal(doc, &m); err != nil {
						t.Fatalf("docs[%d] bson.Unmarshal: %v", i, err)
					}
					if m["id"] != int64(i+10) || m["body"] != bodies[i] {
						t.Fatalf("docs[%d] mismatch: id=%v bodyLen=%d", i, m["id"], len(fmt.Sprint(m["body"])))
					}
				} else {
					var m struct {
						ID   int64  `json:"id"`
						Body string `json:"body"`
					}
					if err := json.Unmarshal(doc, &m); err != nil {
						t.Fatalf("docs[%d] json.Unmarshal: %v", i, err)
					}
					if m.ID != int64(i+10) || m.Body != bodies[i] {
						t.Fatalf("docs[%d] mismatch: id=%d bodyLen=%d", i, m.ID, len(m.Body))
					}
				}
			}

			// Appending to docs[0] must reallocate and never clobber docs[1] or later entries.
			docs[0] = append(docs[0], "CORRUPT_TAIL"...)
			for i := 1; i < len(docs); i++ {
				if !bytes.Equal(docs[i], savedCopies[i]) {
					t.Fatalf("append to docs[0] corrupted docs[%d]", i)
				}
			}

			// Overflow-safe chunkCap branch: > 257 rows near 4096B boundary (maxDocSlabChunk / perRow).
			const manyRows = 270
			bigBody := strings.Repeat("x", 4040)
			bigRows := make([][]Expr, manyRows)
			for i := range manyRows {
				bigRows[i] = []Expr{
					&LiteralExpr{Val: query.Int64Value(int64(1000 + i))},
					&LiteralExpr{Val: query.StringValue(bigBody)},
				}
			}
			bigStmt := &InsertStmt{
				Table:         tableName,
				Columns:       []string{"id", "body"},
				ColumnsQuoted: []bool{true, true},
				Rows:          bigRows,
			}
			_, bigDocs, err := prepareInsertDocsWithConstraints(ctx, mgr, col, dc, bigStmt, nil, format, -1)
			if err != nil {
				t.Fatalf("260-row 4KB prepare: %v", err)
			}
			if len(bigDocs) != manyRows {
				t.Fatalf("got %d bigDocs, want %d", len(bigDocs), manyRows)
			}
			for i, doc := range bigDocs {
				if cap(doc) != len(doc) {
					t.Fatalf("bigDocs[%d] cap=%d != len=%d", i, cap(doc), len(doc))
				}
			}
		})
	}
}
