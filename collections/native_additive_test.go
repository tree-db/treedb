package collections

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
)

func TestAdditiveBackfill(t *testing.T) {
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, t.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.MaxWALBytes = -1
	must := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	db, e := treedb.Open(opts)
	must(e)
	defer db.Close()
	h, e := db.NativeSemanticBackend()
	must(e)
	m := NewCollectionManager(h)
	defer m.Close()
	_, e = m.CreateCollection(&CollectionMeta{Name: "users", Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1}})
	must(e)
	c, e := m.OpenCollection("users")
	must(e)
	def := func(name, field string) IndexDefinition {
		return IndexDefinition{Name: name, Field: field, Unique: true, ValueType: IndexValueInt64}
	}
	add := func(name string) { t.Helper(); _, err := c.CreateIndex(def(name, "x")); must(err) }
	add("u2")
	add("u3")
	for i := 0; i < 128; i++ {
		doc, err := EncodeTemplateV1Document([]string{"x", "z"}, []any{int64(i), int64(0)})
		must(err)
		_, e = c.Insert([]byte(fmt.Sprintf("%03d", i)), doc)
		must(e)
	}
	check := func(names ...string) {
		t.Helper()
		for _, name := range names {
			ids, err := c.FindByIndexValue(name, int64(10))
			must(err)
			if len(ids) != 1 || string(ids[0]) != "010" {
				t.Fatal(name, ids)
			}
		}
	}
	check("u2", "u3")
	capture := func() *NativeJSONRead { r, err := m.nativeJSON.Capture("users"); must(err); return r }
	r := capture()
	defer r.Close()
	pending, ok := r.collection.pending.Get("index/u2")
	if !ok {
		t.Fatal("no pending u2")
	}
	add("u10")
	after := capture()
	old, _ := after.collection.domains.Get("index/u2")
	next, _ := after.collection.pending.Get("index/u2")
	if old != pending || next != pending || len(r.meta.Indexes) != 2 {
		t.Fatal("old domain or capture replaced")
	}
	must(after.Close())
	doc, e := r.Get([]byte("010"))
	must(e)
	if len(doc) == 0 {
		t.Fatal("lost old row")
	}
	check("u2", "u3", "u10")
	_, e = c.CreateIndex(def("bad", "z"))
	if !errors.Is(e, ErrUniqueIndexConflict) {
		t.Fatal(e)
	}
	t.Log("duplicate", e)
	if len(c.Meta().Indexes) != 3 {
		t.Fatal("partial duplicate publication")
	}
	must(r.Close())
	must(db.Checkpoint())
	sealed := capture()
	defer sealed.Close()
	b := sealed.capture.NativeAllocator().(nativeHNSWAdmissionBudget)
	// Exercise the cold post-checkpoint read path before comparing receipts.
	for i := 0; i < 2; i++ {
		before := b.Stats()
		_, e = c.CreateIndex(def("bad", "z"))
		if !errors.Is(e, ErrUniqueIndexConflict) {
			t.Fatal(e)
		}
		end := b.Stats()
		t.Log("duplicate read", before.ReservedBytes, end.ReservedBytes, before.ExternalLeases, end.ExternalLeases)
		if i > 0 && (before.ReservedBytes != end.ReservedBytes || before.ExternalLeases != end.ExternalLeases) {
			t.Fatal("duplicate leaked")
		}
	}
	lease, e := sealed.capture.NativeAllocator().AdmitNativeBytes(0)
	must(e)
	defer func() {
		if lease != nil {
			lease.Close()
		}
	}()
	must(lease.Resize(b.Limits().MaxInFlightBytes - b.Stats().ReservedBytes - 128*1024))
	for j := 0; j < 2; j++ {
		before := b.Stats()
		_, e = c.CreateIndex(def("u1", "x"))
		if !errors.Is(e, memtable.ErrCOWCapacity) || errors.Is(e, ErrCommitAmbiguous) {
			t.Fatal(e)
		}
		end := b.Stats()
		t.Log("held", before.ReservedBytes, end.ReservedBytes, before.ExternalLeases, end.ExternalLeases)
		if before.ReservedBytes != end.ReservedBytes || before.ExternalLeases != end.ExternalLeases {
			t.Fatal("leak")
		}
	}
	lease.Close()
	lease = nil
	if len(c.Meta().Indexes) != 3 {
		t.Fatal("partial budget publication")
	}
	check("u2", "u3", "u10")
	add("u1")
	check("u1", "u2", "u3", "u10")
	now := capture()
	defer now.Close()
	a, _ := sealed.collection.domains.Get("index/u2")
	z, _ := now.collection.domains.Get("index/u2")
	if a == nil || a != z {
		t.Fatal("lost sealed domain")
	}
}

func TestAdditiveBackfillGuardsAndReopen(t *testing.T) {
	openDB := func(dir string) (*treedb.DB, *CollectionManager) {
		t.Helper()
		opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
		opts.MemtableMode = "cow_btree"
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		opts.MaxWALBytes = -1
		db, err := treedb.Open(opts)
		if err != nil {
			t.Fatal(err)
		}
		h, err := db.NativeSemanticBackend()
		if err != nil {
			db.Close()
			t.Fatal(err)
		}
		return db, NewCollectionManager(h)
	}
	def := func(name, field string) IndexDefinition {
		return IndexDefinition{Name: name, Field: field, Unique: true, ValueType: IndexValueInt64}
	}

	t.Run("duplicate_details_and_reopen", func(t *testing.T) {
		dir := t.TempDir()
		db, m := openDB(dir)
		_, err := m.CreateCollection(&CollectionMeta{Name: "users", Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1}})
		if err != nil {
			t.Fatal(err)
		}
		c, err := m.OpenCollection("users")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.CreateIndex(def("u2", "x")); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 4; i++ {
			doc, err := EncodeTemplateV1Document([]string{"x", "z"}, []any{int64(i), int64(7)})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := c.Insert([]byte(fmt.Sprintf("%03d", i)), doc); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := c.CreateIndex(def("u10", "x")); err != nil {
			t.Fatal(err)
		}
		_, err = c.CreateIndex(def("bad", "z"))
		if !errors.Is(err, ErrUniqueIndexConflict) {
			t.Fatalf("expected ErrUniqueIndexConflict, got %v", err)
		}
		msg := err.Error()
		for _, want := range []string{`"bad"`, "batch indexes 0 and 1", `document ids "000" and "001"`} {
			if !strings.Contains(msg, want) {
				t.Fatalf("duplicate error %q missing %q", msg, want)
			}
		}
		if err := m.Close(); err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}

		db, m = openDB(dir)
		defer db.Close()
		defer m.Close()
		c, err = m.OpenCollection("users")
		if err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{"u2", "u10"} {
			ids, err := c.FindByIndexValue(name, int64(2))
			if err != nil {
				t.Fatal(err)
			}
			if len(ids) != 1 || string(ids[0]) != "002" {
				t.Fatalf("after reopen %s got %v", name, ids)
			}
		}
		if _, err := c.CreateIndex(def("bad2", "z")); !errors.Is(err, ErrUniqueIndexConflict) {
			t.Fatalf("after reopen expected ErrUniqueIndexConflict, got %v", err)
		}
	})

	t.Run("catalog_effects_add_only_vs_replay", func(t *testing.T) {
		before, err := nativeJSONMeta(CollectionMeta{
			Name:    "users",
			Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
			Indexes: []IndexDefinition{def("u2", "x")},
		})
		if err != nil {
			t.Fatal(err)
		}
		after, _, err := addIndexToCollectionMeta(before, def("u10", "y"))
		if err != nil {
			t.Fatal(err)
		}
		encoded, err := encodeNormalizedCollectionMeta(after)
		if err != nil {
			t.Fatal(err)
		}
		u2Key := systemCollectionRootKey(collectionSecondaryRootName(before.Name, "u2"))
		stateKey := systemCollectionRootKey(collectionIndexStateRootName(before.Name))

		admit := func(uint64) error { return nil }
		addOnlyEffects, err := nativeIndexCatalogEffects(before, after, encoded, 1, 2, admit, true)
		if err != nil {
			t.Fatal(err)
		}
		for _, eff := range addOnlyEffects {
			k := string(eff.Key)
			if k == u2Key || k == stateKey {
				t.Fatalf("addOnly unexpectedly emitted tombstone/effect for %q", k)
			}
		}

		replayEffects, err := nativeIndexCatalogEffects(before, after, encoded, 1, 2, admit, false)
		if err != nil {
			t.Fatal(err)
		}
		var sawU2, sawState bool
		for _, eff := range replayEffects {
			k := string(eff.Key)
			if k == u2Key {
				sawU2 = true
			}
			if k == stateKey {
				sawState = true
			}
		}
		if !sawU2 || !sawState {
			t.Fatalf("replay (addOnly=false) missing tombstones: sawU2=%v sawState=%v", sawU2, sawState)
		}
	})

	t.Run("ineligible_shapes_do_not_retain_prior_domain", func(t *testing.T) {
		cases := []struct {
			name   string
			opts   CollectionOptions
			second IndexDefinition
			doc    func() ([]byte, error)
		}{
			{
				name:   "json_persisted_index_state",
				opts:   CollectionOptions{},
				second: def("u10", "y"),
				doc:    func() ([]byte, error) { return []byte(`{"x":1,"y":2}`), nil },
			},
			{
				name:   "allow_array_values",
				opts:   CollectionOptions{DocumentFormat: DocumentFormatTemplateV1, AllowArrayValuesInIndex: true},
				second: def("u10", "y"),
				doc:    func() ([]byte, error) { return EncodeTemplateV1Document([]string{"x", "y"}, []any{int64(1), int64(2)}) },
			},
			{
				name:   "new_multikey",
				opts:   CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
				second: IndexDefinition{Name: "u10", Field: "y", ValueType: IndexValueString, MultiKey: true},
				doc:    func() ([]byte, error) { return EncodeTemplateV1Document([]string{"x", "y"}, []any{int64(1), "a"}) },
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				db, m := openDB(t.TempDir())
				defer db.Close()
				defer m.Close()
				if _, err := m.CreateCollection(&CollectionMeta{Name: "users", Options: tc.opts}); err != nil {
					t.Fatal(err)
				}
				c, err := m.OpenCollection("users")
				if err != nil {
					t.Fatal(err)
				}
				if _, err := c.CreateIndex(def("u2", "x")); err != nil {
					t.Fatal(err)
				}
				doc, err := tc.doc()
				if err != nil {
					t.Fatal(err)
				}
				if _, err := c.Insert([]byte("001"), doc); err != nil {
					t.Fatal(err)
				}
				r0, err := m.nativeJSON.Capture("users")
				if err != nil {
					t.Fatal(err)
				}
				prior, _ := r0.collection.domains.Get("index/u2")
				_ = r0.Close()
				if prior == nil {
					t.Fatal("missing initial index/u2")
				}
				if _, err := c.CreateIndex(tc.second); err != nil {
					t.Fatal(err)
				}
				r1, err := m.nativeJSON.Capture("users")
				if err != nil {
					t.Fatal(err)
				}
				next, _ := r1.collection.domains.Get("index/u2")
				_ = r1.Close()
				if next == prior {
					t.Fatalf("%s unexpectedly used addOnly fast path", tc.name)
				}
			})
		}
	})

	t.Run("prepare_publication_rejects_metadata_drift", func(t *testing.T) {
		db, m := openDB(t.TempDir())
		defer db.Close()
		defer m.Close()
		if _, err := m.CreateCollection(&CollectionMeta{Name: "users", Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1}}); err != nil {
			t.Fatal(err)
		}
		c, err := m.OpenCollection("users")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.CreateIndex(def("u2", "x")); err != nil {
			t.Fatal(err)
		}
		r, err := m.nativeJSON.Capture("users")
		if err != nil {
			t.Fatal(err)
		}
		defer r.Close()
		drifted, _, err := addIndexToCollectionMeta(r.meta, def("u3", "y"))
		if err != nil {
			t.Fatal(err)
		}
		mut := &nativeIndexMutation{
			name:        "users",
			incarnation: r.collection.incarnation,
			bootstrap:   r.engine,
			before:      drifted,
			meta:        r.meta,
			addOnly:     true,
		}
		if _, err := mut.PrepareNativePublication(r.engine, &backenddb.Snapshot{}); !errors.Is(err, backenddb.ErrConcurrentModification) {
			t.Fatalf("expected ErrConcurrentModification on addOnly metadata drift, got %v", err)
		}
	})
}
