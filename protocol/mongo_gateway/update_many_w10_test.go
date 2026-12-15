package mongogateway

import (
	"context"
	"fmt"
	"math"
	"sync"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/protocol/mongo_gateway/wire"
)

func TestMongoFilterUpdateMany_W10_SetIncFastPathAndEdgeCases(t *testing.T) {
	modes := []struct {
		name          string
		standaloneCOW bool
	}{
		{name: "standalone_cow", standaloneCOW: true},
		{name: "legacy", standaloneCOW: false},
	}

	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			server := openUpdateManyIndexedTestServer(t, mode.standaloneCOW, treedb.ProfileCommandWALRelaxed)

			assertOK(t, serveCommand(t, server, 1, bson.D{
				{Key: "createIndexes", Value: "items"},
				{Key: "indexes", Value: bson.A{
					bson.D{{Key: "key", Value: bson.D{{Key: "code", Value: int32(1)}}}, {Key: "name", Value: "code_1"}, {Key: "unique", Value: true}},
					bson.D{{Key: "key", Value: bson.D{{Key: "city", Value: int32(1)}}}, {Key: "name", Value: "city_1"}},
					bson.D{{Key: "key", Value: bson.D{{Key: "age", Value: int32(1)}}}, {Key: "name", Value: "age_1"}},
				}},
				{Key: "$db", Value: "app"},
			}))

			assertOK(t, serveCommand(t, server, 2, bson.D{
				{Key: "insert", Value: "items"},
				{Key: "documents", Value: bson.A{
					bson.D{{Key: "_id", Value: "a"}, {Key: "age", Value: int32(25)}, {Key: "city", Value: "nyc"}, {Key: "code", Value: int64(1)}, {Key: "cnt32", Value: int32(10)}, {Key: "cnt64", Value: int64(100)}},
					bson.D{{Key: "_id", Value: "b"}, {Key: "age", Value: int32(25)}, {Key: "city", Value: "nyc"}, {Key: "code", Value: int64(2)}, {Key: "cnt32", Value: int32(math.MaxInt32)}, {Key: "cnt64", Value: int64(200)}},
					bson.D{{Key: "_id", Value: "c"}, {Key: "age", Value: int32(25)}, {Key: "city", Value: "sfo"}, {Key: "code", Value: int64(3)}, {Key: "cnt64", Value: int64(300)}},
					bson.D{{Key: "_id", Value: "d_drift"}, {Key: "age", Value: int32(25)}, {Key: "city", Value: "nyc"}, {Key: "code", Value: int64(4)}, {Key: "cnt64", Value: int64(400)}},
					bson.D{{Key: "_id", Value: "e_other"}, {Key: "age", Value: int32(30)}, {Key: "city", Value: "nyc"}, {Key: "code", Value: int64(5)}, {Key: "cnt64", Value: int64(500)}},
					bson.D{{Key: "_id", Value: "f_bad"}, {Key: "age", Value: int32(40)}, {Key: "city", Value: "bos"}, {Key: "code", Value: int64(6)}, {Key: "cnt64", Value: "not-numeric"}},
				}},
				{Key: "$db", Value: "app"},
			}))

			findDoc := func(id string) bson.Raw {
				t.Helper()
				res := serveCommand(t, server, 100, bson.D{
					{Key: "find", Value: "items"},
					{Key: "filter", Value: bson.D{{Key: "_id", Value: id}}},
					{Key: "$db", Value: "app"},
				})
				assertOK(t, res)
				batch := cursorFirstBatch(t, res)
				if len(batch) != 1 {
					t.Fatalf("find %s len=%d want 1", id, len(batch))
				}
				return batch[0]
			}

			sawBSONSetBatch := false
			prevHook := mongoFilterUpdateManyChunkHook
			mongoFilterUpdateManyChunkHook = func(_ int, bsonSetBatch bool) error {
				sawBSONSetBatch = bsonSetBatch
				return nil
			}
			defer func() { mongoFilterUpdateManyChunkHook = prevHook }()

			// 1. Pure $inc with concurrent predicate drift (d_drift changes age 25->99)
			// plus int32->int64 overflow promotion on b.cnt32 and missing-field append on c.cnt32.
			drifted := false
			server.filterWriteSelectedHook = func() {
				if drifted {
					return
				}
				drifted = true
				assertOK(t, serveCommand(t, server, 10, bson.D{
					{Key: "update", Value: "items"},
					{Key: "updates", Value: bson.A{bson.D{
						{Key: "q", Value: bson.D{{Key: "_id", Value: "d_drift"}}},
						{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "age", Value: int32(99)}}}}},
					}}},
					{Key: "$db", Value: "app"},
				}))
			}
			res := serveCommand(t, server, 11, bson.D{
				{Key: "update", Value: "items"},
				{Key: "updates", Value: bson.A{bson.D{
					{Key: "q", Value: bson.D{{Key: "age", Value: int32(25)}}},
					{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "cnt32", Value: int32(1)}, {Key: "cnt64", Value: int64(5)}}}}},
					{Key: "multi", Value: true},
				}}},
				{Key: "$db", Value: "app"},
			})
			server.filterWriteSelectedHook = nil
			assertOK(t, res)
			if !sawBSONSetBatch {
				t.Fatal("expected pure $inc UpdateMany to use BSONSetBatch fast path")
			}
			assertInt32(t, res, "n", 3)
			assertInt32(t, res, "nModified", 3)

			docA := findDoc("a")
			if v, ok := docA.Lookup("cnt32").Int32OK(); !ok || v != 11 {
				t.Fatalf("a.cnt32=%v ok=%v want int32(11)", v, ok)
			}
			if v, ok := docA.Lookup("cnt64").Int64OK(); !ok || v != 105 {
				t.Fatalf("a.cnt64=%v ok=%v want int64(105)", v, ok)
			}
			docB := findDoc("b")
			if v, ok := docB.Lookup("cnt32").Int64OK(); !ok || v != int64(math.MaxInt32)+1 {
				t.Fatalf("b.cnt32=%v ok=%v want promoted int64(%d)", v, ok, int64(math.MaxInt32)+1)
			}
			docC := findDoc("c")
			if v, ok := docC.Lookup("cnt32").Int32OK(); !ok || v != 1 {
				t.Fatalf("c.cnt32=%v ok=%v want appended int32(1)", v, ok)
			}
			docDrift := findDoc("d_drift")
			if v, ok := docDrift.Lookup("cnt64").Int64OK(); !ok || v != 400 {
				t.Fatalf("d_drift unexpectedly mutated: cnt64=%v", v)
			}

			// 2. Combined $set + $inc with multi-predicate equality {age: 25, city: "nyc"}.
			sawBSONSetBatch = false
			res = serveCommand(t, server, 12, bson.D{
				{Key: "update", Value: "items"},
				{Key: "updates", Value: bson.A{bson.D{
					{Key: "q", Value: bson.D{{Key: "age", Value: int32(25)}, {Key: "city", Value: "nyc"}}},
					{Key: "u", Value: bson.D{
						{Key: "$set", Value: bson.D{{Key: "tag", Value: "updated"}}},
						{Key: "$inc", Value: bson.D{{Key: "cnt64", Value: int64(10)}}},
					}},
					{Key: "multi", Value: true},
				}}},
				{Key: "$db", Value: "app"},
			})
			assertOK(t, res)
			if !sawBSONSetBatch {
				t.Fatal("expected combined $set+$inc UpdateMany to use BSONSetBatch fast path")
			}
			assertInt32(t, res, "n", 2)
			assertInt32(t, res, "nModified", 2)
			if v, ok := findDoc("a").Lookup("cnt64").Int64OK(); !ok || v != 115 {
				t.Fatalf("a.cnt64=%v want 115", v)
			}
			if v, ok := findDoc("c").Lookup("cnt64").Int64OK(); !ok || v != 305 {
				t.Fatalf("c.cnt64=%v want 305 (unchanged by city=nyc filter)", v)
			}

			// 3. $in filter with $inc: 0 no-op reports matched > 0, modified == 0.
			res = serveCommand(t, server, 13, bson.D{
				{Key: "update", Value: "items"},
				{Key: "updates", Value: bson.A{bson.D{
					{Key: "q", Value: bson.D{{Key: "age", Value: bson.D{{Key: "$in", Value: bson.A{int32(25), int32(30)}}}}}},
					{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "cnt64", Value: int64(0)}}}}},
					{Key: "multi", Value: true},
				}}},
				{Key: "$db", Value: "app"},
			})
			assertOK(t, res)
			assertInt32(t, res, "n", 4)
			assertInt32(t, res, "nModified", 0)

			// 4. Non-numeric $inc target (single matching doc f_bad) returns writeError cleanly.
			res = serveCommand(t, server, 14, bson.D{
				{Key: "update", Value: "items"},
				{Key: "updates", Value: bson.A{bson.D{
					{Key: "q", Value: bson.D{{Key: "age", Value: int32(40)}}},
					{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "cnt64", Value: int64(1)}}}}},
					{Key: "multi", Value: true},
				}}},
				{Key: "$db", Value: "app"},
			})
			assertOK(t, res)
			assertIndexedWriteError(t, res, 0)
			assertInt32(t, res, "n", 0)
			assertInt32(t, res, "nModified", 0)

			// 5. Unique-indexed $inc conflict ({code: 1} -> 2 collides with b.code == 2)
			// must fall back sequentially and return writeError.
			res = serveCommand(t, server, 15, bson.D{
				{Key: "update", Value: "items"},
				{Key: "updates", Value: bson.A{bson.D{
					{Key: "q", Value: bson.D{{Key: "age", Value: int32(25)}}},
					{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "code", Value: int64(1)}}}}},
					{Key: "multi", Value: true},
				}}},
				{Key: "$db", Value: "app"},
			})
			assertOK(t, res)
			assertIndexedWriteError(t, res, 0)
			assertInt32(t, res, "n", 0)
			assertInt32(t, res, "nModified", 0)
		})
	}
}

func TestMongoFilterUpdateMany_W10_ConcurrentRace(t *testing.T) {
	server := openUpdateManyIndexedTestServer(t, true, treedb.ProfileNoWALFast)
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "createIndexes", Value: "race_col"},
		{Key: "indexes", Value: bson.A{
			bson.D{{Key: "key", Value: bson.D{{Key: "age", Value: int32(1)}}}, {Key: "name", Value: "age_1"}},
		}},
		{Key: "$db", Value: "app"},
	}))
	docs := make(bson.A, 256)
	for i := range docs {
		docs[i] = bson.D{
			{Key: "_id", Value: int32(i)},
			{Key: "age", Value: int32(20 + (i % 8))},
			{Key: "counter", Value: int64(0)},
			{Key: "tag", Value: int32(0)},
		}
	}
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "insert", Value: "race_col"},
		{Key: "documents", Value: docs},
		{Key: "$db", Value: "app"},
	}))

	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < 10; i++ {
				age := int32(20 + ((worker + i) % 8))
				var u bson.D
				if (worker+i)%2 == 0 {
					u = bson.D{{Key: "$inc", Value: bson.D{{Key: "counter", Value: int64(1)}}}}
				} else {
					u = bson.D{
						{Key: "$set", Value: bson.D{{Key: "tag", Value: int32(i + 1)}}},
						{Key: "$inc", Value: bson.D{{Key: "counter", Value: int64(1)}}},
					}
				}
				rawCmd, err := bson.Marshal(bson.D{
					{Key: "update", Value: "race_col"},
					{Key: "updates", Value: bson.A{bson.D{
						{Key: "q", Value: bson.D{{Key: "age", Value: age}}},
						{Key: "u", Value: u},
						{Key: "multi", Value: true},
					}}},
					{Key: "$db", Value: "app"},
				})
				if err != nil {
					errCh <- err
					return
				}
				msgBytes, err := wire.AppendMsgMessage(nil, int32(worker*100+i+10), 0, 0, wire.Document(rawCmd))
				if err != nil {
					errCh <- err
					return
				}
				hdr, err := wire.ParseHeader(msgBytes[:wire.HeaderLen])
				if err != nil {
					errCh <- err
					return
				}
				if _, _, err := server.handleMessageInto(context.Background(), nil, hdr, msgBytes[wire.HeaderLen:], 0); err != nil {
					errCh <- err
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func BenchmarkMongoFilterUpdateMany_W10_StandaloneCOW(b *testing.B) {
	const (
		totalDocs   = 20_000
		ageBuckets  = 10 // 2,000 matching docs per UpdateMany op
		insertBatch = 2000
	)
	server := openUpdateManyIndexedTestServer(b, true, treedb.ProfileNoWALFast)
	assertOK(b, serveCommand(b, server, 1, bson.D{
		{Key: "createIndexes", Value: "users"},
		{Key: "indexes", Value: bson.A{
			bson.D{{Key: "key", Value: bson.D{{Key: "email", Value: int32(1)}}}, {Key: "name", Value: "email_1"}, {Key: "unique", Value: true}, {Key: "treedbValueType", Value: string(collections.IndexValueString)}},
			bson.D{{Key: "key", Value: bson.D{{Key: "city", Value: int32(1)}}}, {Key: "name", Value: "city_1"}, {Key: "treedbValueType", Value: string(collections.IndexValueString)}},
			bson.D{{Key: "key", Value: bson.D{{Key: "age", Value: int32(1)}}}, {Key: "name", Value: "age_1"}, {Key: "treedbValueType", Value: string(collections.IndexValueInt64)}},
		}},
		{Key: "$db", Value: "app"},
	}))
	cities := [...]string{"nyc", "sfo", "bos", "lax"}
	reqID := int32(2)
	for start := 0; start < totalDocs; start += insertBatch {
		end := min(start+insertBatch, totalDocs)
		docs := make(bson.A, 0, end-start)
		for i := start; i < end; i++ {
			docs = append(docs, bson.D{
				{Key: "_id", Value: int32(i)},
				{Key: "email", Value: fmt.Sprintf("u%06d@ex.com", i)},
				{Key: "city", Value: cities[i%len(cities)]},
				{Key: "age", Value: int32(18 + (i % ageBuckets))},
				{Key: "counter", Value: int64(0)},
				{Key: "tier1_batch_tag", Value: int32(0)},
			})
		}
		assertOK(b, serveCommand(b, server, reqID, bson.D{
			{Key: "insert", Value: "users"},
			{Key: "documents", Value: docs},
			{Key: "$db", Value: "app"},
		}))
		reqID++
	}

	type encodedMsg struct {
		hdr  wire.Header
		body []byte
	}
	makeMsgs := func(makeUpdate func(i int) bson.D) []encodedMsg {
		msgs := make([]encodedMsg, ageBuckets*2)
		for i := range msgs {
			age := int32(18 + (i % ageBuckets))
			hdr, body := makeFilterWriteWireMsg(b, bson.D{
				{Key: "update", Value: "users"},
				{Key: "updates", Value: bson.A{bson.D{
					{Key: "q", Value: bson.D{{Key: "age", Value: age}}},
					{Key: "u", Value: makeUpdate(i)},
					{Key: "multi", Value: true},
				}}},
				{Key: "$db", Value: "app"},
			})
			msgs[i] = encodedMsg{hdr: hdr, body: body}
		}
		return msgs
	}

	cases := []struct {
		name string
		msgs []encodedMsg
	}{
		{
			name: "indexed_set_same_shape",
			msgs: makeMsgs(func(i int) bson.D {
				return bson.D{{Key: "$set", Value: bson.D{{Key: "tier1_batch_tag", Value: int32(i + 1)}}}}
			}),
		},
		{
			name: "indexed_inc_int64",
			msgs: makeMsgs(func(_ int) bson.D {
				return bson.D{{Key: "$inc", Value: bson.D{{Key: "counter", Value: int64(1)}}}}
			}),
		},
		{
			name: "indexed_set_and_inc",
			msgs: makeMsgs(func(i int) bson.D {
				return bson.D{
					{Key: "$set", Value: bson.D{{Key: "tier1_batch_tag", Value: int32(i + 100)}}},
					{Key: "$inc", Value: bson.D{{Key: "counter", Value: int64(1)}}},
				}
			}),
		},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			dst := make([]byte, 0, 4096)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				m := tc.msgs[i%len(tc.msgs)]
				resp, _, err := server.handleMessageInto(context.Background(), dst[:0], m.hdr, m.body, 0)
				if err != nil {
					b.Fatal(err)
				}
				benchmarkUpdateManyReplySink = resp
			}
			b.StopTimer()
			if b.Elapsed() > 0 {
				b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/s")
			}
		})
	}
}
