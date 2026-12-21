package kv

import (
	"bytes"
	"fmt"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"

	"treedb.dev/collections"
)

func TestCheckpointPrefixReclaim09(t *testing.T) {
	ok := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum not supported on windows")
	}
	if testing.Short() {
		t.Skip("writes 68k wide indexed rows")
	}
	dir := t.TempDir()
	t.Setenv("TREEDB_DISABLE_CHECKPOINT_AUTO_VACUUM", "0")
	o := indexedSliceOptions(ProfileCommandWALDurable, dir)
	o.ValueLog.Generational.LeafSegmentTargetBytes = 8 << 20
	o.BackgroundIndexVacuumInterval = -1
	o.IndexOuterLeavesInValueLog = true
	o.ValueLog.ForcePointers = true
	o.ValueLog.PointerThreshold = 1
	o.IndexShortestSeparators = false
	d, e := Open(o)
	ok(e)
	defer d.Close()
	b, e := d.NativeSemanticBackend()
	ok(e)
	m := collections.NewCollectionManager(b)
	defer m.Close()
	open := func(name string, create bool) *collections.Collection {
		if create {
			_, e = m.CreateCollection(&collections.CollectionMeta{Name: name, Indexes: []collections.IndexDefinition{{Name: "u", Field: "u", ValueType: collections.IndexValueString, Unique: true}}})
			ok(e)
		}
		c, e := m.OpenCollection(name)
		ok(e)
		return c
	}
	row := func(j int) ([]byte, []byte) {
		v := fmt.Sprintf("%08d%s%08d", j/16, strings.Repeat("p", 840), j)
		return []byte(v), []byte(fmt.Sprintf(`{"u":"%s"}`, v))
	}
	put := func(c *collections.Collection, i, n int) {
		var keys, docs [][]byte
		for j := i; j < i+n; j++ {
			k, v := row(j)
			keys = append(keys, k)
			docs = append(docs, v)
		}
		_, e := c.InsertBatch(keys, docs)
		ok(e)
	}
	cp := func(c *collections.Collection, label string) {
		start := time.Now()
		ok(c.Flush())
		ok(m.CheckpointStorage())
		t.Log(label, time.Since(start))
	}
	c := open("users", true)
	for i := 0; i < 2000; i += 200 {
		put(c, i, 200)
	}
	cp(c, "seed")
	bulk := open("bulk", true)
	for i := 0; i < 68000; i += 200 {
		put(bulk, i, 200)
		if i%2000 == 1800 {
			cp(bulk, "grow")
		}
	}
	size := func() int64 { f, e := os.Stat(b.Dir() + "/index.db"); ok(e); return f.Size() }
	before := size()
	if before < 64<<20 || before >= 512<<20 {
		t.Fatal(before)
	}
	r, e := b.FragmentationReport()
	ok(e)
	if r["treedb.collection_roots.pages"] == "" || r["treedb.collection_roots.error"] != "" {
		t.Fatal(r)
	}
	for i := 0; i < 8; i++ {
		cp(c, "dense")
	}
	held, e := bulk.OpenCollectionReadView()
	ok(e)
	defer held.Close()
	dropped, e := m.DropCollection("bulk")
	ok(e)
	if !dropped {
		t.Fatal("drop")
	}
	for i := 1; i <= 8; i++ {
		cp(c, "sparse")
		if size() < before {
			t.Log("reclaimed", i, before, size())
			break
		}
	}
	if size() >= before {
		t.Fatal("no reclaim", size())
	}
	k, v := row(67999)
	res, e := held.FetchDocumentsByID([][]byte{k}, collections.DocumentFetchOptions{})
	ok(e)
	if len(res.Results) != 1 || !bytes.Equal(res.Results[0].Document, v) {
		t.Fatal("lost old row")
	}
	put(c, 2000, 1)
	cp(c, "post")
	for j := 0; j <= 2000; j++ {
		k, v := row(j)
		got, e := c.Get(k)
		ok(e)
		if !bytes.Equal(got, v) {
			t.Fatal(j)
		}
		ids, e := c.FindByIndexValue("u", string(k))
		ok(e)
		if len(ids) != 1 || !bytes.Equal(ids[0], k) {
			t.Fatal("unique", j)
		}
	}
}
