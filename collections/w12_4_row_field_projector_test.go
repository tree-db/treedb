package collections

import (
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"testing"
	"unsafe"

	"go.mongodb.org/mongo-driver/v2/bson"
	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
)

func w12_4_openCollectionFixture(t testing.TB, name string, opts CollectionOptions) (*backenddb.DB, *CollectionManager, *Collection) {
	t.Helper()
	dir := t.TempDir()
	pubDB, err := treedb.Open(treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, dir))
	if err != nil {
		t.Fatalf("open semantic db: %v", err)
	}
	closeDB := collectionMaintenanceCloseOnce(pubDB.Close)
	t.Cleanup(func() {
		if err := closeDB(); err != nil && !errors.Is(err, backenddb.ErrRecoveryRequired) {
			t.Errorf("close db: %v", err)
		}
	})
	d, err := pubDB.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(d)
	t.Cleanup(func() {
		if err := mgr.Close(); err != nil {
			t.Errorf("close mgr: %v", err)
		}
	})
	meta := &CollectionMeta{
		Name:    name,
		Options: opts,
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	return d, mgr, col
}

func w12_4_rowSchemaOptions() CollectionOptions {
	return CollectionOptions{
		Engine:         EngineRow,
		DocumentFormat: DocumentFormatTemplateV1,
		RowSchema: &RowSchema{
			Columns: []RowColumnDef{
				{Name: "id", Type: RowColInt64, PrimaryKey: true},
				{Name: "balance", Type: RowColInt64},
				{Name: "tag", Type: RowColString},
				{Name: "active", Type: RowColBool},
				{Name: "meta", Type: RowColJSON, Nullable: true},
			},
		},
	}
}

func w12_4_encodeRowKey(id int64) []byte {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], uint64(id)^uint64(1<<63))
	return buf[:]
}

func w12_4_encodeTemplateJSON(t testing.TB, raw []byte) []byte {
	t.Helper()
	enc, err := EncodeTemplateV1DocumentJSON(raw)
	if err != nil {
		t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
	}
	return enc
}

func TestW12_4_RowFieldProjectorWarmSizeAndParity(t *testing.T) {
	if sz := unsafe.Sizeof(RowFieldProjector{}); sz > 96 {
		t.Fatalf("unsafe.Sizeof(RowFieldProjector{}) = %d B, want <= 96 B", sz)
	}

	// 1. Warm RowSchema fast path + TemplateV1 slow-path fallback + concurrent Clone -race.
	t.Run("WarmRowSchemaAndTemplateV1Fallback", func(t *testing.T) {
		_, _, col := w12_4_openCollectionFixture(t, "rows_w12_4", w12_4_rowSchemaOptions())
		id1 := w12_4_encodeRowKey(1)
		canonical := w12_4_encodeTemplateJSON(t, []byte(`{"id":1,"balance":500,"tag":"alpha","active":true,"meta":null}`))
		if _, err := col.Insert(id1, canonical); err != nil {
			t.Fatalf("Insert id1: %v", err)
		}
		stored1, err := col.Get(id1)
		if err != nil {
			t.Fatalf("Get id1: %v", err)
		}

		// Prime rowTemplateID.
		warm, err := col.NewRowFieldProjector([]string{"balance", "tag", "active"}, RowFieldProjectorOptions{})
		if err != nil {
			t.Fatalf("warm NewRowFieldProjector: %v", err)
		}
		var out [3]ProjectedScalar
		if ok, err := warm.Extract(stored1, out[:]); err != nil || !ok {
			t.Fatalf("warm Extract: ok=%v err=%v", ok, err)
		}
		_ = warm.Close()

		// Warm projector must use fast plan with cold == nil.
		proj, err := col.NewRowFieldProjector([]string{"balance", "tag", "active"}, RowFieldProjectorOptions{})
		if err != nil {
			t.Fatalf("NewRowFieldProjector: %v", err)
		}
		defer func() {
			if err := proj.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		}()
		if proj.rowSchemaFastID == 0 || proj.rowSchemaFastPlan == nil {
			t.Fatalf("expected active rowSchemaFastPlan")
		}
		if proj.cold != nil {
			t.Fatalf("warm RowSchema projector must keep cold == nil, got %+v", proj.cold)
		}

		ok, err := proj.Extract(stored1, out[:])
		if err != nil || !ok {
			t.Fatalf("Extract: ok=%v err=%v", ok, err)
		}
		if out[0].Int64 != 500 || string(out[1].Bytes) != "alpha" || !out[2].Bool {
			t.Fatalf("unexpected fast-path output: %+v", out)
		}
		if proj.cold != nil {
			t.Fatalf("warm RowSchema Extract must keep cold == nil")
		}

		// Concurrent clones on warm projector under -race.
		var wg sync.WaitGroup
		errCh := make(chan error, 4)
		for g := 0; g < 4; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				cl, cerr := proj.Clone()
				if cerr != nil {
					errCh <- cerr
					return
				}
				defer func() { _ = cl.Close() }()
				if cl.cold != nil {
					errCh <- fmt.Errorf("clone cold != nil on warm fast path")
					return
				}
				var localOut [3]ProjectedScalar
				for i := 0; i < 16; i++ {
					matched, eerr := cl.Extract(stored1, localOut[:])
					if eerr != nil || !matched || localOut[0].Int64 != 500 || string(localOut[1].Bytes) != "alpha" || !localOut[2].Bool {
						errCh <- fmt.Errorf("clone Extract mismatch: ok=%v err=%v out=%+v", matched, eerr, localOut)
						return
					}
				}
			}()
		}
		wg.Wait()
		close(errCh)
		for e := range errCh {
			t.Fatal(e)
		}

		// Non-canonical TemplateV1 doc (omits meta -> distinct template ID -> slow-path fallback).
		id2 := w12_4_encodeRowKey(2)
		alt := w12_4_encodeTemplateJSON(t, []byte(`{"id":2,"balance":999,"tag":"beta","active":false}`))
		if _, err := col.Insert(id2, alt); err != nil {
			t.Fatalf("Insert id2: %v", err)
		}
		stored2, err := col.Get(id2)
		if err != nil {
			t.Fatalf("Get id2: %v", err)
		}

		projSlow, err := col.NewRowFieldProjector([]string{"balance", "tag", "active"}, RowFieldProjectorOptions{})
		if err != nil {
			t.Fatalf("NewRowFieldProjector slow: %v", err)
		}
		defer func() { _ = projSlow.Close() }()
		ok, err = projSlow.Extract(stored2, out[:])
		if err != nil || !ok {
			t.Fatalf("slow Extract: ok=%v err=%v", ok, err)
		}
		if out[0].Int64 != 999 || string(out[1].Bytes) != "beta" || out[2].Bool {
			t.Fatalf("unexpected slow-path output: %+v", out)
		}
		if projSlow.cold == nil || len(projSlow.cold.templateByID) == 0 || len(projSlow.cold.templatePlans) == 0 {
			t.Fatalf("expected cold slow-path caches populated, got %+v", projSlow.cold)
		}

		// Clone after slow-path population must get independent cold maps and extract cleanly.
		clSlow, err := projSlow.Clone()
		if err != nil {
			t.Fatalf("Clone slow: %v", err)
		}
		var clOut [3]ProjectedScalar
		if ok, err := clSlow.Extract(stored2, clOut[:]); err != nil || !ok || clOut[0].Int64 != 999 || string(clOut[1].Bytes) != "beta" {
			t.Fatalf("slow clone Extract mismatch: ok=%v err=%v out=%+v", ok, err, clOut)
		}
		if err := clSlow.Close(); err != nil {
			t.Fatalf("clSlow.Close: %v", err)
		}
		// Post-Close Extract must return ErrClosed.
		if _, err := clSlow.Extract(stored2, clOut[:]); !errors.Is(err, backenddb.ErrClosed) {
			t.Fatalf("post-Close Extract err=%v, want ErrClosed", err)
		}
		// Idempotent second Close.
		if err := clSlow.Close(); err != nil {
			t.Fatalf("second Close: %v", err)
		}
	})

	// 2. JSON format: RequiredRawJSONSubstrings, RequiredAnyRawJSONSubstrings, escaped keys/values, Extended JSON numbers, Clone.
	t.Run("JSONNeedlesEscapesAndClone", func(t *testing.T) {
		_, _, col := w12_4_openCollectionFixture(t, "json_w12_4", CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
		})

		proj, err := col.NewRowFieldProjector([]string{"kind", "msg", "num"}, RowFieldProjectorOptions{
			RequiredRawJSONSubstrings:    [][]byte{[]byte(`"kind"`)},
			RequiredAnyRawJSONSubstrings: [][]byte{[]byte(`"commit"`), []byte(`"event"`)},
			NormalizeExtendedJSONNumbers: true,
			FullJSONObjectScan:           true,
		})
		if err != nil {
			t.Fatalf("NewRowFieldProjector JSON: %v", err)
		}
		defer func() { _ = proj.Close() }()
		if proj.cold == nil || len(proj.cold.requiredNeedles) != 1 || len(proj.cold.requiredAnyNeedles) != 2 {
			t.Fatalf("expected cold needles initialized, got %+v", proj.cold)
		}

		cl, err := proj.Clone()
		if err != nil {
			t.Fatalf("Clone JSON: %v", err)
		}
		defer func() { _ = cl.Close() }()

		docMiss := []byte(`{"kind":"other","msg":"skip","num":1}`)
		docHit := []byte(`{"ki\u006ed":"commit","msg":"line1\n\"quoted\"\u0021","num":{"$numberLong":"42"}}`)

		for name, p := range map[string]*RowFieldProjector{"parent": proj, "clone": cl} {
			var out [3]ProjectedScalar
			matched, err := p.Extract(docMiss, out[:])
			if err != nil || matched {
				t.Fatalf("%s miss doc: matched=%v err=%v, want false,nil", name, matched, err)
			}
			matched, err = p.Extract(docHit, out[:])
			if err != nil || !matched {
				t.Fatalf("%s hit doc: matched=%v err=%v, want true,nil", name, matched, err)
			}
			if string(out[0].Bytes) != "commit" {
				t.Fatalf("%s kind=%q want commit", name, string(out[0].Bytes))
			}
			if string(out[1].Bytes) != "line1\n\"quoted\"!" {
				t.Fatalf("%s msg=%q want unescaped", name, string(out[1].Bytes))
			}
			if out[2].Kind != ProjectedScalarInt64 || out[2].Int64 != 42 {
				t.Fatalf("%s num=%+v want int64(42)", name, out[2])
			}
		}
	})

	// 3. BSON format parity (keeps cold == nil).
	t.Run("BSONParity", func(t *testing.T) {
		_, _, col := w12_4_openCollectionFixture(t, "bson_w12_4", CollectionOptions{
			DocumentFormat: DocumentFormatBSON,
		})
		raw, err := bson.Marshal(bson.D{
			{Key: "name", Value: "alice"},
			{Key: "score", Value: int64(77)},
		})
		if err != nil {
			t.Fatalf("bson.Marshal: %v", err)
		}
		proj, err := col.NewRowFieldProjector([]string{"name", "score"}, RowFieldProjectorOptions{})
		if err != nil {
			t.Fatalf("NewRowFieldProjector BSON: %v", err)
		}
		defer func() { _ = proj.Close() }()
		if proj.cold != nil {
			t.Fatalf("BSON projector should keep cold == nil")
		}
		var out [2]ProjectedScalar
		if ok, err := proj.Extract(raw, out[:]); err != nil || !ok {
			t.Fatalf("BSON Extract: ok=%v err=%v", ok, err)
		}
		if string(out[0].Bytes) != "alice" || out[1].Int64 != 77 {
			t.Fatalf("BSON output=%+v", out)
		}
	})
}

func TestW12_4_RowFieldProjectorFallbackCoallocAndCloseClear(t *testing.T) {
	// 1. JSON without prefilters: cold state must be co-allocated at construction
	// so the first escaped key / string value does not allocate a separate cold
	// object, and Close must clear co-allocated buffer references.
	t.Run("JSONWithoutPrefilterCoallocAndCloseClear", func(t *testing.T) {
		_, _, col := w12_4_openCollectionFixture(t, "json_coalloc_w12_4", CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
		})
		paths := []string{"kind", "msg"}
		docEscaped := []byte(`{"ki\u006ed":"commit","msg":"hello\n\"world\""}`)

		proj, err := col.NewRowFieldProjector(paths, RowFieldProjectorOptions{})
		if err != nil {
			t.Fatalf("NewRowFieldProjector JSON: %v", err)
		}
		if proj.cold == nil {
			t.Fatalf("expected JSON projector without prefilters to co-allocate cold state at construction")
		}
		coldPtr := proj.cold
		var out [2]ProjectedScalar
		ok, err := proj.Extract(docEscaped, out[:])
		if err != nil || !ok {
			t.Fatalf("Extract escaped JSON: ok=%v err=%v", ok, err)
		}
		if string(out[0].Bytes) != "commit" || string(out[1].Bytes) != "hello\n\"world\"" {
			t.Fatalf("unexpected JSON output: %+v", out)
		}
		if proj.cold != coldPtr {
			t.Fatalf("expected Extract to reuse co-allocated cold state pointer, got %p != %p", proj.cold, coldPtr)
		}
		if len(coldPtr.keyBuf) == 0 || len(coldPtr.unescapeBuf) == 0 {
			t.Fatalf("expected escaped key/value buffers populated, keyBuf=%d unescapeBuf=%d", len(coldPtr.keyBuf), len(coldPtr.unescapeBuf))
		}

		// Clone must also co-allocate its own independent cold state and clear on Close.
		cl, err := proj.Clone()
		if err != nil {
			t.Fatalf("Clone JSON: %v", err)
		}
		if cl.cold == nil || cl.cold == coldPtr {
			t.Fatalf("expected Clone to co-allocate independent cold state, got %p (parent %p)", cl.cold, coldPtr)
		}
		clColdPtr := cl.cold
		if ok, err := cl.Extract(docEscaped, out[:]); err != nil || !ok {
			t.Fatalf("clone Extract escaped JSON: ok=%v err=%v", ok, err)
		}
		if err := cl.Close(); err != nil {
			t.Fatalf("cl.Close: %v", err)
		}
		if cl.cold != nil || clColdPtr.keyBuf != nil || clColdPtr.unescapeBuf != nil {
			t.Fatalf("cl.Close must clear co-allocated cold buffers: cold=%v keyBuf=%v unescapeBuf=%v", cl.cold, clColdPtr.keyBuf, clColdPtr.unescapeBuf)
		}

		if err := proj.Close(); err != nil {
			t.Fatalf("proj.Close: %v", err)
		}
		if proj.cold != nil || coldPtr.keyBuf != nil || coldPtr.unescapeBuf != nil || coldPtr.requiredNeedles != nil || coldPtr.requiredAnyNeedles != nil {
			t.Fatalf("proj.Close must clear co-allocated cold fields: cold=%v buf=%+v", proj.cold, *coldPtr)
		}

		// Allocation check: constructing a JSON projector without prefilters (with warm trie cache)
		// must take 1 allocation total (co-allocated projector + cold state, not 2).
		allocs := testing.AllocsPerRun(50, func() {
			p, perr := col.NewRowFieldProjector(paths, RowFieldProjectorOptions{})
			if perr != nil {
				t.Fatalf("NewRowFieldProjector: %v", perr)
			}
			if cerr := p.Close(); cerr != nil {
				t.Fatalf("Close: %v", cerr)
			}
		})
		if allocs > 1 {
			t.Fatalf("JSON NewRowFieldProjector+Close allocs/run = %.2f, want <= 1 (co-allocated cold state)", allocs)
		}
	})

	// 2. TemplateV1 without RowSchema fast plan: cold state must be co-allocated at
	// construction so first projection does not allocate a separate cold struct,
	// and Close must clear template/plan caches inside the co-allocated cold block.
	t.Run("TemplateV1NonFastCoallocAndCloseClear", func(t *testing.T) {
		_, _, col := w12_4_openCollectionFixture(t, "tpl_coalloc_w12_4", w12_4_rowSchemaOptions())
		id1 := w12_4_encodeRowKey(1)
		if _, err := col.Insert(id1, w12_4_encodeTemplateJSON(t, []byte(`{"id":1,"balance":420,"tag":"t1","active":true,"meta":{"k":"v"}}`))); err != nil {
			t.Fatalf("Insert: %v", err)
		}
		stored, err := col.Get(id1)
		if err != nil {
			t.Fatalf("Get: %v", err)
		}

		// Including RowColJSON ("meta") disables rowSchemaFastPlan, exercising the
		// non-fast TemplateV1 fallback path.
		paths := []string{"balance", "tag", "meta"}
		proj, err := col.NewRowFieldProjector(paths, RowFieldProjectorOptions{})
		if err != nil {
			t.Fatalf("NewRowFieldProjector non-fast TemplateV1: %v", err)
		}
		if proj.rowSchemaFastPlan != nil {
			t.Fatalf("expected non-fast TemplateV1 path when projecting RowColJSON column")
		}
		if proj.cold == nil {
			t.Fatalf("expected non-fast TemplateV1 projector to co-allocate cold state at construction")
		}
		coldPtr := proj.cold
		var out [3]ProjectedScalar
		ok, err := proj.Extract(stored, out[:])
		if err != nil || !ok {
			t.Fatalf("Extract non-fast TemplateV1: ok=%v err=%v", ok, err)
		}
		if out[0].Int64 != 420 || string(out[1].Bytes) != "t1" || out[2].Kind != ProjectedScalarOther {
			t.Fatalf("unexpected non-fast TemplateV1 output: %+v", out)
		}
		if proj.cold != coldPtr {
			t.Fatalf("expected Extract to reuse co-allocated cold state pointer, got %p != %p", proj.cold, coldPtr)
		}
		if len(coldPtr.templateByID) == 0 || len(coldPtr.templatePlans) == 0 || coldPtr.lastRootPlan == nil {
			t.Fatalf("expected template/plan caches populated in co-allocated cold block: %+v", *coldPtr)
		}

		cl, err := proj.Clone()
		if err != nil {
			t.Fatalf("Clone non-fast TemplateV1: %v", err)
		}
		if cl.cold == nil || cl.cold == coldPtr {
			t.Fatalf("expected Clone to co-allocate independent cold state, got %p (parent %p)", cl.cold, coldPtr)
		}
		clColdPtr := cl.cold
		if ok, err := cl.Extract(stored, out[:]); err != nil || !ok || out[0].Int64 != 420 {
			t.Fatalf("clone Extract non-fast TemplateV1: ok=%v err=%v out=%+v", ok, err, out)
		}
		if err := cl.Close(); err != nil {
			t.Fatalf("cl.Close: %v", err)
		}
		if cl.cold != nil || clColdPtr.templateByID != nil || clColdPtr.templatePlans != nil || clColdPtr.lastRootPlan != nil || clColdPtr.lastRootID != 0 {
			t.Fatalf("cl.Close must clear co-allocated cold caches: cold=%v caches=%+v", cl.cold, *clColdPtr)
		}

		if err := proj.Close(); err != nil {
			t.Fatalf("proj.Close: %v", err)
		}
		if proj.cold != nil || coldPtr.templateByID != nil || coldPtr.templatePlans != nil || coldPtr.lastRootPlan != nil || coldPtr.lastRootID != 0 {
			t.Fatalf("proj.Close must clear co-allocated cold caches: cold=%v caches=%+v", proj.cold, *coldPtr)
		}
	})
}

func BenchmarkW12_4_NewRowFieldProjectorWarmRowSchema(b *testing.B) {
	_, _, col := w12_4_openCollectionFixture(b, "bench_proj_w12_4", w12_4_rowSchemaOptions())
	id1 := w12_4_encodeRowKey(1)
	if _, err := col.Insert(id1, w12_4_encodeTemplateJSON(b, []byte(`{"id":1,"balance":500,"tag":"bench","active":true,"meta":null}`))); err != nil {
		b.Fatalf("Insert: %v", err)
	}
	stored, err := col.Get(id1)
	if err != nil {
		b.Fatalf("Get: %v", err)
	}

	paths := []string{"balance", "tag"}
	warm, err := col.NewRowFieldProjector(paths, RowFieldProjectorOptions{})
	if err != nil {
		b.Fatalf("warm NewRowFieldProjector: %v", err)
	}
	var out [2]ProjectedScalar
	if ok, err := warm.Extract(stored, out[:]); err != nil || !ok {
		b.Fatalf("warm Extract: ok=%v err=%v", ok, err)
	}
	_ = warm.Close()

	b.Run("Standalone", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			proj, err := col.NewRowFieldProjector(paths, RowFieldProjectorOptions{})
			if err != nil {
				b.Fatalf("NewRowFieldProjector: %v", err)
			}
			ok, err := proj.Extract(stored, out[:])
			if err != nil || !ok {
				b.Fatalf("Extract: ok=%v err=%v", ok, err)
			}
			if err := proj.Close(); err != nil {
				b.Fatalf("Close: %v", err)
			}
		}
	})

	read, err := col.nativeJSON.Capture(col.name)
	if err != nil {
		b.Fatalf("Capture: %v", err)
	}
	defer func() { _ = read.Close() }()

	b.Run("WithNativeRead", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			proj, err := col.newRowFieldProjectorWithNativeRead(paths, RowFieldProjectorOptions{}, read)
			if err != nil {
				b.Fatalf("newRowFieldProjectorWithNativeRead: %v", err)
			}
			ok, err := proj.Extract(stored, out[:])
			if err != nil || !ok {
				b.Fatalf("Extract: ok=%v err=%v", ok, err)
			}
			if err := proj.Close(); err != nil {
				b.Fatalf("Close: %v", err)
			}
		}
	})
}
