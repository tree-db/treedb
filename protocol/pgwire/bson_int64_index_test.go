package pgwire

import (
	"bytes"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
)

func bsonInt64Server(tb testing.TB) string {
	tb.Helper()
	// Match cmd/treedb-pgwire -durability durable -bench-tuning.
	// ProfileDurable would enable command WAL and reject CREATE INDEX.
	opts := treedb.Options{Dir: tb.TempDir(), Durability: treedb.DurabilityDurable}
	opts.ValueLog.ReadIntegrity = treedb.IntegrityVerify
	opts.ValueLog.CurrentWritableMmap = false
	opts.ValueLog.PointerThreshold = 1536
	opts.ValueLog.Compression = treedb.ValueLogCompressionOff
	opts.MemtableMode = "cow_btree"
	opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
	opts.IndexOuterLeavesInValueLog = false
	opts.LeafPageReadCacheEntries = -1
	opts.MemtableShards = 1
	backend, err := backenddb.Open(opts)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = backend.Close() })
	mgr := collections.NewCollectionManager(backend)
	tb.Cleanup(func() { _ = mgr.Close() })
	srv := New(mgr, Config{DefaultEngine: "document"})
	ln, err := srv.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = srv.Close()
		tb.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ln) }()
	tb.Cleanup(func() { _ = srv.Close(); <-done })
	return ln.Addr().String()
}

// Bind like the document client: cast all three parameters, including
// hex-encoded BYTEA. A literal backslash can be consumed by the parser.
func seedBSONInt64(tb testing.TB, addr, name string, n int, indexed bool) {
	tb.Helper()
	c := dialPG(tb, "tcp", addr, false)
	defer c.close()
	exec := func(q string) {
		if res := c.simpleQuery(q); res.err != nil {
			tb.Fatal(res.err)
		}
	}
	exec("CREATE TABLE " + name + " (id BIGINT, bucket BIGINT, payload BYTEA) ENGINE = document WITH (document_format = 'bson')")
	if indexed {
		exec("CREATE UNIQUE INDEX " + name + "_id ON " + name + " (id ASC) WITH (value_type='int64')")
	}
	batch := min(n, 500)
	if n%batch != 0 {
		tb.Fatal("partial fixture batch")
	}
	var q strings.Builder
	q.WriteString("INSERT INTO " + name + " (id,bucket,payload) VALUES ")
	for i := range batch {
		if i > 0 {
			q.WriteByte(',')
		}
		fmt.Fprintf(&q, "($%d::bigint,$%d::bigint,$%d::bytea)", 3*i+1, 3*i+2, 3*i+3)
	}
	c.writeParse("seed", q.String(), nil)
	c.writeSync()
	expectMsg(tb, c, respParseComplete)
	expectReady(tb, c, 'I')
	payload := []byte("\\x" + strings.Repeat("ab", 128))
	args := make([][]byte, 3*batch)
	for start := 0; start < n; start += batch {
		for i := range batch {
			args[3*i] = []byte(strconv.Itoa(start + i))
			args[3*i+1] = []byte(strconv.Itoa((start + i) % 128))
			args[3*i+2] = payload
		}
		c.writeBind("", "seed", nil, args, nil)
		c.writeExecute("", 0)
		c.writeSync()
		expectMsg(tb, c, respBindComplete)
		expectCommandComplete(tb, c, fmt.Sprintf("INSERT 0 %d", batch))
		expectReady(tb, c, 'I')
	}
}

func bsonInt64SQL(name string, rows int) string {
	q := "SELECT id,bucket,payload FROM " + name + " WHERE id"
	if rows == 1 {
		return q + "=$1::bigint"
	}
	return q + " >= $1::bigint AND id <= $2::bigint ORDER BY id"
}

func bsonInt64Bound(t *testing.T, c *pgClient, q string, params [][]byte) [][][]byte {
	t.Helper()
	oids := make([]uint32, len(params))
	for i := range oids {
		oids[i] = OIDInt8
	}
	c.writeParse("", q, oids)
	c.writeBind("", "", []int16{FormatBinary}, params, nil)
	c.writeExecute("", 0)
	c.writeSync()
	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respBindComplete)
	var rows [][][]byte
	for {
		typ, data, err := c.readMsg()
		if err != nil {
			t.Fatal(err)
		}
		switch typ {
		case respDataRow:
			rows = append(rows, parseDataRow(data))
		case respCommandComplete:
			expectReady(t, c, 'I')
			return rows
		case respError:
			t.Fatal(parseErrorPayload(data))
		default:
			t.Fatalf("unexpected message %q", typ)
		}
	}
}

func TestPGWireBSONInt64Twins(t *testing.T) {
	addr := bsonInt64Server(t)
	c := dialPG(t, "tcp", addr, false)
	defer c.close()
	simple := func(q string) [][][]byte {
		r := c.simpleQuery(q)
		if r.err != nil {
			t.Fatal(r.err)
		}
		return r.rows
	}
	for _, name := range []string{"plain", "indexed_docs"} {
		seedBSONInt64(t, addr, name, 256, name != "plain")
		for _, n := range []int{1, 128} {
			q := bsonInt64SQL(name, n)
			params := [][]byte{packInt64(42)}
			if n > 1 {
				params = append(params, packInt64(169))
			}
			literal := strings.NewReplacer("$1::bigint", "42", "$2::bigint", "169").Replace(q)
			for kind, plan := range map[string][][][]byte{"literal": simple("EXPLAIN " + literal), "bound": bsonInt64Bound(t, c, "EXPLAIN "+q, params)} {
				if len(plan) != 1 || len(plan[0]) < 3 {
					t.Fatalf("missing plan: %q", plan)
				}
				t.Logf("%s rows=%d %s engine=%s route=%s selected_indexes=%q", name, n, kind, plan[0][0], plan[0][1], plan[0][2])
			}
			got := bsonInt64Bound(t, c, q, params)
			if len(got) != n || !reflect.DeepEqual(got, simple(literal)) {
				t.Fatalf("%s literal/bound mismatch, %d rows", name, len(got))
			}
			// The document result can expose raw bytes instead of BYTEA hex.
			for i, row := range got {
				id := 42 + i
				if len(row) != 3 || string(row[0]) != strconv.Itoa(id) || string(row[1]) != strconv.Itoa(id%128) || !bytes.Equal(row[2], bytes.Repeat([]byte{0xab}, 128)) && !bytes.Equal(row[2], []byte("\\x"+strings.Repeat("ab", 128))) {
					t.Fatalf("%s row %d: %q", name, i, row)
				}
			}
		}
	}
}

func BenchmarkPGWire_BSONInt64Point(b *testing.B)    { benchBSONInt64(b, 1) }
func BenchmarkPGWire_BSONInt64Range128(b *testing.B) { benchBSONInt64(b, 128) }

func benchBSONInt64(b *testing.B, n int) {
	addr := bsonInt64Server(b)
	for _, name := range []string{"plain", "indexed_docs"} {
		seedBSONInt64(b, addr, name, secondaryBenchRows, name != "plain")
	}
	arity := 1
	if n > 1 {
		arity = 2
	}
	for _, clients := range []int{1, 4} {
		for visit := range 3 {
			names := []string{"plain", "indexed_docs"}
			if visit%2 == 1 {
				names[0], names[1] = names[1], names[0]
			}
			for _, name := range names {
				b.Run(fmt.Sprintf("Clients%d/Visit%d/%s", clients, visit+1, name), func(b *testing.B) {
					queries := make([]func(secondaryBenchRequest) error, clients)
					for i := range queries {
						queries[i] = prepareSecondaryWireBench(b, addr, bsonInt64SQL(name, n), arity, n)
					}
					// SQL uses inclusive upper bounds. The helper adds the
					// supplied offset to the lower bound of each range.
					runSecondaryBench(b, arity, n-1, queries)
				})
			}
		}
	}
}

// BenchmarkPGWire_BSONInt64RowGuard exercises the ordinary row secondary
// path under command-wal-durable with the same binary client and row count.
func BenchmarkPGWire_BSONInt64RowGuard(b *testing.B) {
	env := startNativeTestServer(b, Config{DefaultEngine: "row"})
	c := dialPG(b, "tcp", env.addr, false)
	b.Cleanup(c.close)
	if res := c.simpleQuery("CREATE TABLE bench (id bigint NOT NULL PRIMARY KEY, bucket bigint NOT NULL, payload bytea NOT NULL)"); res.err != nil {
		b.Fatal(res.err)
	}
	for start := int64(0); start < secondaryBenchRows; start += 2000 {
		seedCopyBinary(b, c, "bench", start, 2000, 128, 128)
		// The native test server disables background checkpoints. Bound
		// pending data during setup without changing timed reads.
		if (start+2000)%8000 == 0 {
			if err := env.mgr.FlushAll(); err != nil {
				b.Fatal(err)
			}
			if err := env.mgr.CheckpointStorage(); err != nil {
				b.Fatal(err)
			}
		}
	}
	if res := c.simpleQuery("CREATE INDEX bench_bucket_id ON bench (bucket, id)"); res.err != nil {
		b.Fatal(res.err)
	}
	const sql = "SELECT id, bucket, payload FROM bench WHERE bucket = $1 AND id >= $2 AND id < $3 ORDER BY id"
	for _, clients := range []int{1, 4} {
		b.Run(fmt.Sprintf("Clients%d", clients), func(b *testing.B) {
			queries := make([]func(secondaryBenchRequest) error, clients)
			for i := range queries {
				queries[i] = prepareSecondaryWireBench(b, env.addr, sql, 3, 2)
			}
			runSecondaryBench(b, 3, 2, queries)
		})
	}
}
