package mongogateway

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"net"
	"runtime"
	"strings"
	"sync"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/protocol/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func insertBufferFrame(tb testing.TB, query bool, requestID int32, command bson.D) []byte {
	tb.Helper()
	doc := mustDocument(tb, command)
	var frame []byte
	var err error
	if query {
		frame, err = wire.AppendQueryMessage(nil, requestID, 0, 0, "app.$cmd", 0, -1, doc, nil)
	} else {
		frame, err = wire.AppendMsgMessage(nil, requestID, 0, 0, doc)
	}
	if err != nil {
		tb.Fatal(err)
	}
	return frame
}

func insertBufferExchange(tb testing.TB, s *Server, frame, readBuf []byte) ([]byte, wire.Document) {
	tb.Helper()
	rw := &readWriter{r: bytes.NewReader(frame)}
	next, _, err := s.serveOneWithOwner(context.Background(), rw, 1, readBuf, nil)
	if err != nil {
		tb.Fatal(err)
	}
	h, body, err := wire.ReadMessage(bytes.NewReader(rw.w.Bytes()), wire.DefaultMaxMessageLength)
	if err != nil {
		tb.Fatal(err)
	}
	if h.OpCode == wire.OpReply {
		reply, err := wire.ParseReply(body)
		if err != nil || len(reply.Documents) != 1 {
			tb.Fatalf("reply: %+v %v", reply, err)
		}
		return next, reply.Documents[0]
	}
	msg, err := wire.ParseMsg(body)
	if err != nil {
		tb.Fatal(err)
	}
	return next, msg.Body
}

func insertBufferCommand(id string, payload string) bson.D {
	return bson.D{{Key: "insert", Value: "rows"}, {Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: id}, {Key: "payload", Value: payload}, {Key: "n", Value: int32(7)}}}}, {Key: "$db", Value: "app"}}
}

// Poison the server's actual ReadMessageInto destination, not the serialized
// client frame. Baseline drops its returned buffer but the retained alias lets
// this ownership characterization run unchanged before the reuse optimization.
func TestStandaloneInsertRequestBodyOwnership(t *testing.T) {
	for _, format := range []collections.DocumentFormat{collections.DocumentFormatBSON, collections.DocumentFormatJSON} {
		for _, query := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/query=%v", format, query), func(t *testing.T) {
				dir := t.TempDir()
				opts := StandaloneOptions{Dir: dir, Profile: treedb.ProfileCommandWALRelaxed, DefaultCollectionOptions: collections.CollectionOptions{DocumentFormat: format}}
				s, err := OpenStandaloneServer(opts)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					if err := s.Close(); err != nil {
						t.Error(err)
					}
				})
				if !s.Backend.HasNativeSemanticBridge() {
					t.Fatal("native owner inactive")
				}
				expected := make([]wire.Document, 4)
				var alias []byte
				for i := range expected {
					id := fmt.Sprintf("id-%02d", i)
					payload := strings.Repeat(string(rune('a'+i)), 1024)
					expected[i] = mustDocument(t, bson.D{{Key: "_id", Value: id}, {Key: "payload", Value: payload}, {Key: "n", Value: int32(7)}})
					frame := insertBufferFrame(t, query, int32(i+1), insertBufferCommand(id, payload))
					if alias == nil {
						alias = make([]byte, len(frame)-wire.HeaderLen)
					}
					if len(alias) != len(frame)-wire.HeaderLen {
						t.Fatal("fixture must reuse same-size body")
					}
					_, response := insertBufferExchange(t, s.Server, frame, alias[:0])
					assertOK(t, response)
					if n, ok := bson.Raw(response).Lookup("n").Int32OK(); !ok || n != 1 {
						t.Fatalf("insert count: %s", bson.Raw(response))
					}
					if !bytes.Equal(alias, frame[wire.HeaderLen:]) {
						t.Fatal("poison target did not receive actual server body")
					}
					for j := range alias {
						alias[j] = 0xa5
					}
				}
				check := func() {
					t.Helper()
					for i, want := range expected {
						frame := insertBufferFrame(t, false, 100+int32(i), bson.D{{Key: "find", Value: "rows"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: fmt.Sprintf("id-%02d", i)}}}, {Key: "$db", Value: "app"}})
						_, response := insertBufferExchange(t, s.Server, frame, nil)
						assertOK(t, response)
						got := cursorFirstBatch(t, response)
						if len(got) != 1 || !bytes.Equal(got[0], want) {
							t.Fatalf("row%d got=%v want=%s", i, got, bson.Raw(want))
						}
					}
				}
				check()
				if err := s.Collections.CheckpointStorage(); err != nil {
					t.Fatal(err)
				}
				check()
				if err := s.Close(); err != nil {
					t.Fatal(err)
				}
				s, err = OpenStandaloneServer(opts)
				if err != nil {
					t.Fatal(err)
				}
				check()
			})
		}
	}
}

func TestStandaloneInsertReadBufferReuse(t *testing.T) {
	for _, query := range []bool{false, true} {
		t.Run(fmt.Sprintf("query=%v", query), func(t *testing.T) {
			s, err := OpenStandaloneServer(StandaloneOptions{Dir: t.TempDir(), Profile: treedb.ProfileCommandWALRelaxed})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := s.Close(); err != nil {
					t.Error(err)
				}
			})
			frame := insertBufferFrame(t, query, 1, insertBufferCommand("one", strings.Repeat("x", 1024)))
			backing := make([]byte, len(frame)-wire.HeaderLen)
			next, response := insertBufferExchange(t, s.Server, frame, backing[:0])
			assertOK(t, response)
			if len(next) == 0 {
				t.Fatal("native standalone insert did not retain read buffer")
			}
			if &next[0] != &backing[0] {
				t.Fatal("insert replaced preallocated body")
			}
			frame = insertBufferFrame(t, query, 2, insertBufferCommand("two", strings.Repeat("y", 1024)))
			again, response := insertBufferExchange(t, s.Server, frame, next)
			assertOK(t, response)
			if len(again) == 0 || &again[0] != &backing[0] {
				t.Fatal("second insert did not reuse same body")
			}
			// A duplicate is an acknowledged indexed write error, never another success.
			_, response = insertBufferExchange(t, s.Server, frame, again)
			assertOK(t, response)
			var result struct {
				N      int32 `bson:"n"`
				Errors []struct {
					Index int32 `bson:"index"`
					Code  int32 `bson:"code"`
				} `bson:"writeErrors"`
			}
			if err := bson.Unmarshal(response, &result); err != nil {
				t.Fatal(err)
			}
			if result.N != 0 || len(result.Errors) != 1 || result.Errors[0].Index != 0 || result.Errors[0].Code != 11000 {
				t.Fatalf("duplicate disposition: %s", bson.Raw(response))
			}
		})
	}
}

func TestStandaloneInsertReadBufferFence(t *testing.T) {
	for _, query := range []bool{false, true} {
		for _, mode := range []string{"unmarked", "replacement", "cluster", "over-cap"} {
			t.Run(fmt.Sprintf("query=%v/%s", query, mode), func(t *testing.T) {
				s, err := OpenStandaloneServer(StandaloneOptions{Dir: t.TempDir(), Profile: treedb.ProfileCommandWALRelaxed})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					if err := s.Close(); err != nil {
						t.Error(err)
					}
				})
				server := s.Server
				payload := strings.Repeat("x", 1024)
				switch mode {
				case "unmarked":
					server = NewServer()
					server.Collections = s.Collections
					t.Cleanup(func() {
						if err := server.Close(); err != nil {
							t.Error(err)
						}
					})
				case "replacement":
					other, err := OpenStandaloneServer(StandaloneOptions{Dir: t.TempDir(), Profile: treedb.ProfileCommandWALRelaxed})
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() {
						if err := other.Close(); err != nil {
							t.Error(err)
						}
					})
					server.Collections = other.Collections
				case "cluster":
					server.ClusterSubmitter = &mongoClusterFakeSubmitter{}
				case "over-cap":
					payload = strings.Repeat("x", maxRetainedWireReadBuffer+1)
				}
				frame := insertBufferFrame(t, query, 1, insertBufferCommand("one", payload))
				next, response := insertBufferExchange(t, server, frame, make([]byte, 0, len(frame)-wire.HeaderLen))
				if mode != "cluster" {
					assertOK(t, response)
				}
				if next != nil {
					t.Fatal("excluded insert retained body")
				}
			})
		}
	}
}

func TestMarshalInsertOKResponseMatchesBSONMarshal(t *testing.T) {
	for _, n := range []int32{0, 1, 42, 2500, 10000, 100000, math.MaxInt32} {
		got := marshalInsertOKResponse(n)
		want, err := bson.Marshal(bson.D{{Key: "ok", Value: 1.0}, {Key: "n", Value: n}})
		if err != nil {
			t.Fatalf("bson.Marshal(%d): %v", n, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("n=%d got=%x want=%x", n, []byte(got), want)
		}
	}
}

func TestStandaloneBulkInsertConcurrentReadBack(t *testing.T) {
	for _, workers := range []int{8, 16} {
		t.Run(fmt.Sprintf("w=%d", workers), func(t *testing.T) {
			const (
				batchesPerWorker = 2
				docsPerBatch     = 300 // >= 256 so zero-copy consumedBody ownership activates
			)
			if testing.Short() && workers == 16 {
				t.Skip("skipping w=16 in -short mode")
			}

			dir := t.TempDir()
			opts := StandaloneOptions{
				Dir:                      dir,
				Profile:                  treedb.ProfileCommandWALRelaxed,
				DefaultCollectionOptions: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
			}
			s, err := OpenStandaloneServer(opts)
			if err != nil {
				t.Fatalf("OpenStandaloneServer: %v", err)
			}
			defer func() {
				if s != nil {
					if closeErr := s.Close(); closeErr != nil {
						t.Errorf("Close: %v", closeErr)
					}
				}
			}()
			if _, err := s.Collections.CreateCollection(&collections.CollectionMeta{
				Name:    "app.bulk_rows",
				Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
			}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}

			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("net.Listen: %v", err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			serveErrCh := make(chan error, 1)
			go func() {
				serveErrCh <- s.Server.Serve(ctx, ln)
			}()

			totalDocs := workers * batchesPerWorker * docsPerBatch
			expectedIDs := make([]string, totalDocs)
			expectedDocs := make([]wire.Document, totalDocs)

			// Pre-build frames per worker: mix OP_MSG document sequences and inline
			// documents arrays, plus variable-length _ids to exercise keyArena growth.
			workerFrames := make([][][]byte, workers)
			for w := 0; w < workers; w++ {
				workerFrames[w] = make([][]byte, batchesPerWorker)
				for bIdx := 0; bIdx < batchesPerWorker; bIdx++ {
					docs := make([]wire.Document, docsPerBatch)
					for j := 0; j < docsPerBatch; j++ {
						globalIdx := (w*batchesPerWorker+bIdx)*docsPerBatch + j
						var id string
						if j == docsPerBatch-1 {
							// Longer _id near end of batch exercises keyArena growth.
							id = fmt.Sprintf("w%02d-b%02d-long-identifier-%s-%06d", w, bIdx, strings.Repeat("k", 48), globalIdx)
						} else {
							id = fmt.Sprintf("w%02d-b%02d-%06d", w, bIdx, globalIdx)
						}
						payload := fmt.Sprintf("payload-worker-%02d-batch-%02d-row-%06d-%s", w, bIdx, globalIdx, strings.Repeat("v", 128))
						doc := mustDocument(t, bson.D{
							{Key: "_id", Value: id},
							{Key: "worker", Value: int32(w)},
							{Key: "seq", Value: int32(globalIdx)},
							{Key: "payload", Value: payload},
						})
						expectedIDs[globalIdx] = id
						expectedDocs[globalIdx] = doc
						docs[j] = doc
					}
					reqID := int32(w*1000 + bIdx + 1)
					if (w+bIdx)%2 == 0 {
						cmd := mustDocument(t, bson.D{
							{Key: "insert", Value: "bulk_rows"},
							{Key: "$db", Value: "app"},
							{Key: "ordered", Value: false},
						})
						frame, err := wire.AppendMsgMessageWithSequences(nil, reqID, 0, 0, cmd, []wire.DocumentSequence{
							{Identifier: "documents", Documents: docs},
						})
						if err != nil {
							t.Fatalf("AppendMsgMessageWithSequences: %v", err)
						}
						workerFrames[w][bIdx] = frame
					} else {
						arr := make(bson.A, len(docs))
						for j, d := range docs {
							arr[j] = bson.Raw(d)
						}
						cmd := mustDocument(t, bson.D{
							{Key: "insert", Value: "bulk_rows"},
							{Key: "documents", Value: arr},
							{Key: "$db", Value: "app"},
							{Key: "ordered", Value: false},
						})
						frame, err := wire.AppendMsgMessage(nil, reqID, 0, 0, cmd)
						if err != nil {
							t.Fatalf("AppendMsgMessage: %v", err)
						}
						workerFrames[w][bIdx] = frame
					}
				}
			}

			var wg sync.WaitGroup
			errCh := make(chan error, workers)
			for w := 0; w < workers; w++ {
				wg.Add(1)
				go func(wid int) {
					defer wg.Done()
					conn, err := net.Dial("tcp", ln.Addr().String())
					if err != nil {
						errCh <- err
						return
					}
					defer conn.Close()
					for bIdx, frame := range workerFrames[wid] {
						if err := writeFull(conn, frame); err != nil {
							errCh <- fmt.Errorf("w=%d b=%d write: %w", wid, bIdx, err)
							return
						}
						h, body, err := wire.ReadMessage(conn, wire.DefaultMaxMessageLength)
						if err != nil {
							errCh <- fmt.Errorf("w=%d b=%d read: %w", wid, bIdx, err)
							return
						}
						if h.OpCode != wire.OpMsg {
							errCh <- fmt.Errorf("w=%d b=%d opcode=%d", wid, bIdx, h.OpCode)
							return
						}
						msg, err := wire.ParseMsg(body)
						if err != nil {
							errCh <- fmt.Errorf("w=%d b=%d parse: %w", wid, bIdx, err)
							return
						}
						if !mongoCommandResponseOK(msg.Body) {
							errCh <- fmt.Errorf("w=%d b=%d not ok: %s", wid, bIdx, bson.Raw(msg.Body))
							return
						}
						if n, ok := bson.Raw(msg.Body).Lookup("n").Int32OK(); !ok || n != docsPerBatch {
							errCh <- fmt.Errorf("w=%d b=%d n=%d want %d", wid, bIdx, n, docsPerBatch)
							return
						}
					}
				}(w)
			}
			wg.Wait()
			close(errCh)
			for err := range errCh {
				if err != nil {
					t.Fatal(err)
				}
			}

			cancel()
			_ = ln.Close()
			<-serveErrCh

			// Exercise GC while COW memtable still owns detached wire bodies, then
			// verify every inserted document before and after checkpoint + reopen.
			runtime.GC()

			verifyAll := func(phase string, srv *StandaloneServer) {
				t.Helper()
				col, err := srv.Collections.OpenCollection("app.bulk_rows")
				if err != nil {
					t.Fatalf("%s OpenCollection: %v", phase, err)
				}
				for i, id := range expectedIDs {
					key, err := encodePrimaryKey(bson.Raw(expectedDocs[i]).Lookup("_id"))
					if err != nil {
						t.Fatalf("%s encode key %q: %v", phase, id, err)
					}
					got, err := col.Get(key)
					if err != nil {
						t.Fatalf("%s Get(%q): %v", phase, id, err)
					}
					if !bytes.Equal(got, expectedDocs[i]) {
						t.Fatalf("%s row %d (%q) byte mismatch: got len=%d want len=%d", phase, i, id, len(got), len(expectedDocs[i]))
					}
				}
			}

			verifyAll("pre-checkpoint", s)
			if err := s.Collections.CheckpointStorage(); err != nil {
				t.Fatalf("CheckpointStorage: %v", err)
			}
			verifyAll("post-checkpoint", s)
			if err := s.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			s = nil
			reopened, err := OpenStandaloneServer(opts)
			if err != nil {
				t.Fatalf("reopen OpenStandaloneServer: %v", err)
			}
			s = reopened
			verifyAll("post-reopen", s)
		})
	}
}
