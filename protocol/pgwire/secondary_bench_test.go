package pgwire

import (
	"context"
	stdsql "database/sql"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	tdbsql "treedb.dev/sql"
)

const secondaryBenchRows = 64000

func BenchmarkPGWire_Secondary(b *testing.B) {
	env, setup := setupBenchTable(b, 0)
	for start := int64(0); start < secondaryBenchRows; start += 2000 {
		seedCopyBinary(b, setup, "bench", start, 2000, 128, 128)
	}
	if res := setup.simpleQuery("CREATE INDEX bench_bucket_id ON bench (bucket, id)"); res.err != nil {
		b.Fatal(res.err)
	}
	db := tdbsql.OpenDB(env.mgr)
	b.Cleanup(func() { _ = db.Close() })

	for _, transport := range []string{"Binary", "EmbeddedSQL"} {
		for _, workload := range []struct {
			name       string
			sql        string
			arity      int
			rows       int
			hasPayload bool
		}{
			{"Covered", "SELECT id, bucket FROM bench WHERE bucket = $1 AND id >= $2 AND id < $3 ORDER BY id", 3, 2, false},
			{"Payload", "SELECT id, bucket, payload FROM bench WHERE bucket = $1 AND id >= $2 AND id < $3 ORDER BY id", 3, 2, true},
			{"PointGuard", "SELECT id, bucket, payload FROM bench WHERE id = $1", 1, 1, true},
			{"RangeGuard", "SELECT id, bucket, payload FROM bench WHERE id >= $1 AND id < $2 ORDER BY id", 2, 8, true},
			{"Range128", "SELECT id, bucket, payload FROM bench WHERE id >= $1 AND id < $2 ORDER BY id", 2, 128, true},
		} {
			for _, clients := range []int{1, 4} {
				name := fmt.Sprintf("%s/%s/Clients%d", transport, workload.name, clients)
				b.Run(name, func(b *testing.B) {
					queries := make([]func(secondaryBenchRequest) error, clients)
					for i := range queries {
						if transport == "Binary" {
							queries[i] = prepareSecondaryWireBench(b, env.addr, workload.sql, workload.arity, workload.rows)
						} else {
							queries[i] = prepareEmbeddedSecondaryBench(b, db, workload.sql, workload.rows, workload.hasPayload)
						}
					}
					runSecondaryBench(b, workload.arity, workload.rows, queries)
				})
			}
		}
	}
}

func prepareEmbeddedSecondaryBench(b *testing.B, db *stdsql.DB, sql string, wantRows int, hasPayload bool) func(secondaryBenchRequest) error {
	b.Helper()
	conn, err := db.Conn(context.Background())
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = conn.Close() })
	stmt, err := conn.PrepareContext(context.Background(), sql)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = stmt.Close() })
	return func(req secondaryBenchRequest) error {
		rows, err := stmt.Query(req.args...)
		if err != nil {
			return err
		}
		defer rows.Close()
		count := 0
		for rows.Next() {
			var id, bucket int64
			if hasPayload {
				var payload []byte
				err = rows.Scan(&id, &bucket, &payload)
			} else {
				err = rows.Scan(&id, &bucket)
			}
			if err != nil {
				return err
			}
			count++
		}
		if err := rows.Err(); err != nil {
			return err
		}
		if count != wantRows {
			return fmt.Errorf("got %d rows, want %d", count, wantRows)
		}
		return nil
	}
}

type secondaryBenchRequest struct {
	args []any
	wire [][]byte
}

func runSecondaryBench(b *testing.B, arity, width int, queries []func(secondaryBenchRequest) error) {
	b.Helper()
	requests := make([][]secondaryBenchRequest, len(queries))
	for client, query := range queries {
		requests[client] = make([]secondaryBenchRequest, 4096)
		state := uint64(23 + 17*client)
		for i := range requests[client] {
			state = state*6364136223846793005 + 1
			k := int64((state >> 32) % (secondaryBenchRows - 257))
			args := []int64{k}
			switch arity {
			case 2:
				args = []int64{k, k + int64(width)}
			case 3:
				args = []int64{k % 128, k, k + 256}
			}
			req := secondaryBenchRequest{args: make([]any, arity), wire: make([][]byte, arity)}
			for j, arg := range args {
				req.args[j] = arg
				req.wire[j] = packInt64(arg)
			}
			requests[client][i] = req
			if i < 12 {
				if err := query(req); err != nil {
					b.Fatal(err)
				}
			}
		}
	}

	samples := make([]time.Duration, b.N)
	failures := make([]error, len(queries))
	var wg sync.WaitGroup
	b.ReportAllocs()
	b.ResetTimer()
	for client, query := range queries {
		wg.Go(func() {
			for i := client; i < b.N; i += len(queries) {
				req := requests[client][(i/len(queries)+12)%len(requests[client])]
				start := time.Now()
				err := query(req)
				samples[i] = time.Since(start)
				if err != nil {
					failures[client] = err
					return
				}
			}
		})
	}
	wg.Wait()
	b.StopTimer()
	for _, err := range failures {
		if err != nil {
			b.Fatal(err)
		}
	}
	slices.Sort(samples)
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/s")
	for _, percentile := range []int{50, 95, 99} {
		rank := (len(samples)*percentile + 99) / 100
		b.ReportMetric(float64(samples[rank-1].Nanoseconds()), fmt.Sprintf("p%d-ns", percentile))
	}
	b.ReportMetric(0, "retries")
}

func prepareSecondaryWireBench(b *testing.B, addr, sql string, arity, wantRows int) func(secondaryBenchRequest) error {
	b.Helper()
	c := dialPG(b, "tcp", addr, false)
	b.Cleanup(c.close)
	oids := make([]uint32, arity)
	for i := range oids {
		oids[i] = OIDInt8
	}
	c.writeParse("bench", sql, oids)
	c.writeSync()
	expectMsg(b, c, respParseComplete)
	expectReady(b, c, 'I')

	// Use the same bounded frame reader in both arms. readMsg allocates
	// a header and a payload per row, dominating profiles for long ranges.
	reader := wireConn{r: c.r, maxFrameBytes: DefaultMaxFrameBytes}
	formats := []int16{FormatBinary}
	return func(req secondaryBenchRequest) error {
		c.writeBind("", "bench", formats, req.wire, formats)
		c.writeExecute("", 0)
		c.writeSync()
		for i := -1; i < wantRows+2; i++ {
			want := byte(respDataRow)
			switch i {
			case -1:
				want = respBindComplete
			case wantRows:
				want = respCommandComplete
			case wantRows + 1:
				want = respReadyForQuery
			}
			typ, payload, err := reader.readMessage()
			if err != nil {
				return err
			}
			if typ == respError {
				return parseErrorPayload(payload)
			}
			if typ != want {
				return fmt.Errorf("response %d: got %q, want %q", i, typ, want)
			}
		}
		return nil
	}
}
