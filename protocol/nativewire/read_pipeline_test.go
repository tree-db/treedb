package nativewire

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"treedb.dev"
	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
	iwire "treedb.dev/internal/nativewire"
)

func cbPipeOpenTCPServer(t testing.TB, opts ...ServerOptions) (*Server, *collections.CollectionManager, *backenddb.DB, string, func()) {
	t.Helper()
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open backend db: %v", err)
	}
	mgr := collections.NewCollectionManager(db)
	var cfg ServerOptions
	if len(opts) > 0 {
		cfg = opts[0]
	}
	cfg.Collections = mgr
	cfg.Backend = db
	srv := NewServer(cfg)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = srv.Close()
		_ = db.Close()
		t.Fatalf("listen tcp: %v", err)
	}
	serveCtx, serveCancel := context.WithCancel(context.Background())
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = srv.Serve(serveCtx, ln)
	}()
	cleanup := func() {
		serveCancel()
		_ = ln.Close()
		_ = srv.Close()
		<-serveDone
		_ = db.Close()
	}
	return srv, mgr, db, ln.Addr().String(), cleanup
}

func cbPipeCreateAndSeed(t testing.TB, mgr *collections.CollectionManager, name string, count int, format collections.DocumentFormat) *collections.Collection {
	t.Helper()
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: name,
		Options: collections.CollectionOptions{
			DocumentFormat: format,
		},
	}); err != nil {
		t.Fatalf("CreateCollection(%s): %v", name, err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		t.Fatalf("OpenCollection(%s): %v", name, err)
	}
	if count == 0 {
		return col
	}
	ids := make([][]byte, count)
	docs := make([][]byte, count)
	for i := 0; i < count; i++ {
		ids[i] = []byte(fmt.Sprintf("k-%04d", i))
		docs[i] = []byte(fmt.Sprintf(`{"id":"k-%04d","ver":0}`, i))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch(%s): %v", name, err)
	}
	return col
}

type cbPipeRawConn struct {
	conn   net.Conn
	reader *bufio.Reader
	limits iwire.Limits
	nextID uint64
}

func cbPipeDialAndHello(t testing.TB, addr string, limits iwire.Limits, codec CompressionCodec) *cbPipeRawConn {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	rc := &cbPipeRawConn{
		conn:   conn,
		reader: bufio.NewReaderSize(conn, 64<<10),
		limits: limits,
	}
	var helloBody []byte
	if codec != CompressionNone {
		helloBody, err = iwire.AppendSection(nil, iwire.Section{
			ID:    iwire.SectionCompression,
			Bytes: []byte{byte(codec)},
		})
		if err != nil {
			_ = conn.Close()
			t.Fatalf("encode hello compression: %v", err)
		}
	}
	if err := writeFrame(conn, iwire.Header{
		Type:      iwire.FrameHello,
		StreamID:  1,
		RequestID: rc.nextReqID(),
	}, helloBody); err != nil {
		_ = conn.Close()
		t.Fatalf("write hello: %v", err)
	}
	hdr, _, err := readFrame(rc.reader, limits)
	if err != nil {
		_ = conn.Close()
		t.Fatalf("read hello_ok: %v", err)
	}
	if hdr.Type != iwire.FrameHelloOK {
		_ = conn.Close()
		t.Fatalf("hello response type=%d, want FrameHelloOK", hdr.Type)
	}
	return rc
}

func (c *cbPipeRawConn) nextReqID() uint64 {
	c.nextID++
	return c.nextID
}

func (c *cbPipeRawConn) close() {
	if c != nil && c.conn != nil {
		_ = c.conn.Close()
	}
}

func cbPipeOpenCollectionBody(name string) ([]byte, error) {
	body, err := iwire.AppendSection(nil, iwire.Section{
		ID:    iwire.SectionCommandHeader,
		Bytes: iwire.AppendCommandHeader(nil, iwire.CommandHeader{ID: iwire.CommandOpenCollection, Version: 1}),
	})
	if err != nil {
		return nil, err
	}
	return iwire.AppendSection(body, collectionNameRef(name))
}

func (c *cbPipeRawConn) openCollectionHandle(t testing.TB, name string) CollectionHandle {
	t.Helper()
	body, err := cbPipeOpenCollectionBody(name)
	if err != nil {
		t.Fatalf("encode open_collection: %v", err)
	}
	reqID := c.nextReqID()
	if err := writeFrame(c.conn, iwire.Header{
		Type:      iwire.FrameRequest,
		StreamID:  1,
		RequestID: reqID,
	}, body); err != nil {
		t.Fatalf("write open_collection: %v", err)
	}
	hdr, respBody, err := readFrame(c.reader, c.limits)
	if err != nil {
		t.Fatalf("read open_collection resp: %v", err)
	}
	if hdr.Type != iwire.FrameResponse || hdr.RequestID != reqID {
		t.Fatalf("open_collection resp header=%+v, want FrameResponse req=%d", hdr, reqID)
	}
	sections, err := iwire.DecodeSections(respBody, c.limits)
	if err != nil {
		t.Fatalf("decode open_collection sections: %v", err)
	}
	h, err := firstHandleFromResponse(sections)
	if err != nil {
		t.Fatalf("firstHandleFromResponse: %v", err)
	}
	return h
}

func cbPipeAppendFrame(dst []byte, hdr iwire.Header, body []byte) ([]byte, error) {
	if hdr.Version.Major == 0 {
		hdr.Version = iwire.Version{Major: iwire.ProtocolMajorV1, Minor: iwire.ProtocolMinorV1}
	}
	hdr.BodyLen = uint64(len(body))
	var err error
	dst, err = iwire.AppendHeader(dst, hdr)
	if err != nil {
		return nil, err
	}
	dst = append(dst, body...)
	return dst, nil
}

func cbPipeDecodeGetManyResp(limits iwire.Limits, body []byte, ids [][]byte) ([][]byte, []bool, error) {
	sections, err := iwire.DecodeSections(body, limits)
	if err != nil {
		return nil, nil, err
	}
	res, err := decodeGetManyResult(sections, limits, ids)
	if err != nil {
		return nil, nil, err
	}
	return res.Docs, res.Present, nil
}

func cbPipeDecodeErrorCode(limits iwire.Limits, body []byte) (iwire.ErrorCode, error) {
	sections, err := iwire.DecodeSections(body, limits)
	if err != nil {
		return 0, err
	}
	raw, err := metadataSection(sections, iwire.SectionError)
	if err != nil {
		return 0, err
	}
	code, _, _, err := decodeErrorPayload(raw)
	if err != nil {
		return 0, err
	}
	return code, nil
}

type cbPipeTestCoordinator struct {
	calls atomic.Int64
}

func (c *cbPipeTestCoordinator) CoordinateRead(_ context.Context, req ClusterReadRequest) (ClusterReadResult, error) {
	c.calls.Add(1)
	return ClusterReadResult{
		ActualConsistency: req.Policy,
		ServingNode:       "node-a",
		LeaderNode:        "node-a",
		AppliedIndex:      42,
		HasAppliedIndex:   true,
	}, nil
}

func cbPipeWaitStat(t *testing.T, srv *Server, key string, want uint64) uint64 {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		val, _ := strconv.ParseUint(srv.Stats()[key], 10, 64)
		if val >= want {
			return val
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for stat %s >= %d (got %d)", key, want, val)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestNativewireReadPipeline(t *testing.T) {
	t.Run("pipelined_1_to_64_single_and_multi_id_missing_empty_dups_buffered_zero_flush", func(t *testing.T) {
		srv, mgr, _, addr, cleanup := cbPipeOpenTCPServer(t)
		defer cleanup()

		col := cbPipeCreateAndSeed(t, mgr, "pipe_col", 96, collections.DocumentFormatJSON)
		// Add an empty JSON-style raw document (length 0) and leave buffered writes active.
		if _, err := col.Insert([]byte("empty-doc"), []byte{}); err != nil {
			t.Fatalf("Insert empty-doc: %v", err)
		}
		if _, err := col.Insert([]byte("buf-live"), []byte(`{"id":"buf-live","ver":7}`)); err != nil {
			t.Fatalf("Insert buf-live: %v", err)
		}

		rc := cbPipeDialAndHello(t, addr, srv.limits, CompressionNone)
		defer rc.close()
		handle := rc.openCollectionHandle(t, "pipe_col")

		// Synchronize baseline stats after Hello + OpenCollection (2 outbound frames)
		// so socket-write completion races cannot skew baseline counts.
		beforeStats := mgr.StatsSnapshot()
		beforeFramesOut := cbPipeWaitStat(t, srv, nativeStatsPrefix+"frames.out_total", 2)
		beforeFramesIn, _ := strconv.ParseUint(srv.Stats()[nativeStatsPrefix+"frames.in_total"], 10, 64)
		beforeReqsCompleted, _ := strconv.ParseUint(srv.Stats()[nativeStatsPrefix+"requests.completed_total"], 10, 64)

		const totalFrames = 64
		type expectedFrame struct {
			streamID uint64
			reqID    uint64
			ids      [][]byte
		}
		expected := make([]expectedFrame, totalFrames)
		var wireBatch []byte
		for i := 0; i < totalFrames; i++ {
			reqID := rc.nextReqID()
			streamID := uint64((i % 7) + 1)
			var ids [][]byte
			switch i % 5 {
			case 0:
				ids = [][]byte{[]byte(fmt.Sprintf("k-%04d", i%96))}
			case 1:
				ids = [][]byte{[]byte("missing-key"), []byte(fmt.Sprintf("k-%04d", (i+1)%96))}
			case 2:
				ids = [][]byte{[]byte("empty-doc"), []byte("buf-live")}
			case 3:
				k := []byte(fmt.Sprintf("k-%04d", (i+3)%96))
				ids = [][]byte{k, k, []byte("missing-2"), k}
			default:
				ids = [][]byte{[]byte("buf-live")}
			}
			expected[i] = expectedFrame{streamID: streamID, reqID: reqID, ids: ids}
			body, err := appendGetManyRequestBodyRef(nil, "", handle, true, ids)
			if err != nil {
				t.Fatalf("encode frame %d: %v", i, err)
			}
			wireBatch, err = cbPipeAppendFrame(wireBatch, iwire.Header{
				Type:      iwire.FrameRequest,
				StreamID:  streamID,
				RequestID: reqID,
			}, body)
			if err != nil {
				t.Fatalf("append frame %d: %v", i, err)
			}
		}

		if err := writeAll(rc.conn, wireBatch); err != nil {
			t.Fatalf("writeAll pipeline: %v", err)
		}

		for i, exp := range expected {
			hdr, body, err := readFrame(rc.reader, srv.limits)
			if err != nil {
				t.Fatalf("read response %d: %v", i, err)
			}
			if hdr.Type != iwire.FrameResponse || hdr.RequestID != exp.reqID || hdr.StreamID != exp.streamID {
				t.Fatalf("resp %d header=%+v, want FrameResponse stream=%d req=%d", i, hdr, exp.streamID, exp.reqID)
			}
			docs, pres, err := cbPipeDecodeGetManyResp(srv.limits, body, exp.ids)
			if err != nil {
				t.Fatalf("decode resp %d: %v", i, err)
			}
			if len(docs) != len(exp.ids) || len(pres) != len(exp.ids) {
				t.Fatalf("resp %d len=(%d,%d), want %d", i, len(docs), len(pres), len(exp.ids))
			}
			for j, id := range exp.ids {
				key := string(id)
				switch {
				case strings.HasPrefix(key, "missing"):
					if pres[j] || len(docs[j]) != 0 {
						t.Fatalf("resp %d[%d] (%s): got present=%v doc=%q, want missing", i, j, key, pres[j], docs[j])
					}
				case key == "empty-doc":
					if !pres[j] || len(docs[j]) != 0 {
						t.Fatalf("resp %d[%d] (empty-doc): got present=%v doc=%q, want present empty", i, j, pres[j], docs[j])
					}
				case key == "buf-live":
					if !pres[j] || string(docs[j]) != `{"id":"buf-live","ver":7}` {
						t.Fatalf("resp %d[%d] (buf-live): got present=%v doc=%q", i, j, pres[j], docs[j])
					}
				default:
					want := fmt.Sprintf(`{"id":"%s","ver":0}`, key)
					if !pres[j] || string(docs[j]) != want {
						t.Fatalf("resp %d[%d] (%s): got present=%v doc=%q, want %q", i, j, key, pres[j], docs[j], want)
					}
				}
			}
		}

		afterStats := mgr.StatsSnapshot()
		if afterStats.IndexedFlushForcedDrains != beforeStats.IndexedFlushForcedDrains ||
			afterStats.IndexedFlushCalls != beforeStats.IndexedFlushCalls {
			t.Fatalf("unexpected forced flush during pipelined reads: forced=%d->%d calls=%d->%d",
				beforeStats.IndexedFlushForcedDrains, afterStats.IndexedFlushForcedDrains,
				beforeStats.IndexedFlushCalls, afterStats.IndexedFlushCalls)
		}
		afterFramesOut := cbPipeWaitStat(t, srv, nativeStatsPrefix+"frames.out_total", beforeFramesOut+totalFrames)
		afterFramesIn, _ := strconv.ParseUint(srv.Stats()[nativeStatsPrefix+"frames.in_total"], 10, 64)
		afterReqsCompleted, _ := strconv.ParseUint(srv.Stats()[nativeStatsPrefix+"requests.completed_total"], 10, 64)
		if afterFramesIn-beforeFramesIn != totalFrames ||
			afterFramesOut-beforeFramesOut != totalFrames ||
			afterReqsCompleted-beforeReqsCompleted != totalFrames {
			t.Fatalf("counter mismatch: in=+%d out=+%d completed=+%d, want +%d each",
				afterFramesIn-beforeFramesIn, afterFramesOut-beforeFramesOut, afterReqsCompleted-beforeReqsCompleted, totalFrames)
		}
	})

	t.Run("interleaved_write_fifo_ryw_barrier", func(t *testing.T) {
		srv, mgr, _, addr, cleanup := cbPipeOpenTCPServer(t)
		defer cleanup()

		_ = cbPipeCreateAndSeed(t, mgr, "ryw_pipe", 16, collections.DocumentFormatJSON)
		rc := cbPipeDialAndHello(t, addr, srv.limits, CompressionNone)
		defer rc.close()
		handle := rc.openCollectionHandle(t, "ryw_pipe")

		// Pipeline: GetMany(k-0001) -> GetMany(new-1) -> InsertBatch(new-1) -> GetMany(new-1) -> GetMany(k-0001,new-1)
		// The first two GetMany frames may coalesce; the InsertBatch MUST act as a
		// strict FIFO/RYW barrier so the post-write GetMany frames observe new-1!
		var wireBatch []byte
		reqIDs := make([]uint64, 5)

		appendGet := func(idx int, ids [][]byte) {
			reqIDs[idx] = rc.nextReqID()
			body, err := appendGetManyRequestBodyRef(nil, "", handle, true, ids)
			if err != nil {
				t.Fatalf("encode get %d: %v", idx, err)
			}
			wireBatch, err = cbPipeAppendFrame(wireBatch, iwire.Header{
				Type:      iwire.FrameRequest,
				StreamID:  1,
				RequestID: reqIDs[idx],
			}, body)
			if err != nil {
				t.Fatalf("append get %d: %v", idx, err)
			}
		}

		appendGet(0, [][]byte{[]byte("k-0001")})
		appendGet(1, [][]byte{[]byte("new-1")})

		reqIDs[2] = rc.nextReqID()
		catVer, err := srv.currentCatalogVersion()
		if err != nil {
			t.Fatalf("currentCatalogVersion: %v", err)
		}
		insBody, err := appendInsertBatchRequestBodyRefFlags(nil, "", handle, true, collections.DocumentFormatJSON,
			[][]byte{[]byte("new-1")}, [][]byte{[]byte(`{"id":"new-1","ver":99}`)}, AckVisible, 0,
			[]iwire.Section{
				{ID: iwire.SectionIdempotencyKey, Bytes: []byte("pipe-ryw-ins-1")},
				{ID: iwire.SectionExpectedCatalogVersion, Bytes: binary.AppendUvarint(nil, catVer)},
			})
		if err != nil {
			t.Fatalf("encode insert: %v", err)
		}
		wireBatch, err = cbPipeAppendFrame(wireBatch, iwire.Header{
			Type:      iwire.FrameRequest,
			StreamID:  1,
			RequestID: reqIDs[2],
		}, insBody)
		if err != nil {
			t.Fatalf("append insert: %v", err)
		}

		appendGet(3, [][]byte{[]byte("new-1")})
		appendGet(4, [][]byte{[]byte("k-0001"), []byte("new-1")})

		if err := writeAll(rc.conn, wireBatch); err != nil {
			t.Fatalf("writeAll RYW pipeline: %v", err)
		}

		for i := 0; i < 5; i++ {
			hdr, body, err := readFrame(rc.reader, srv.limits)
			if err != nil {
				t.Fatalf("read resp %d: %v", i, err)
			}
			if hdr.Type != iwire.FrameResponse || hdr.RequestID != reqIDs[i] {
				if hdr.Type == iwire.FrameError {
					if secs, derr := iwire.DecodeSections(body, srv.limits); derr == nil {
						if rawErr, merr := metadataSection(secs, iwire.SectionError); merr == nil {
							code, retryable, msg, _ := decodeErrorPayload(rawErr)
							t.Fatalf("resp %d FrameError code=%d retryable=%v msg=%q (hdr=%+v)", i, code, retryable, msg, hdr)
						}
					}
				}
				t.Fatalf("resp %d header=%+v, want FrameResponse req=%d", i, hdr, reqIDs[i])
			}
			switch i {
			case 0:
				docs, pres, err := cbPipeDecodeGetManyResp(srv.limits, body, [][]byte{[]byte("k-0001")})
				if err != nil || !pres[0] || string(docs[0]) != `{"id":"k-0001","ver":0}` {
					t.Fatalf("resp 0: pres=%v docs=%q err=%v", pres, docs, err)
				}
			case 1:
				docs, pres, err := cbPipeDecodeGetManyResp(srv.limits, body, [][]byte{[]byte("new-1")})
				if err != nil || pres[0] {
					t.Fatalf("resp 1 (pre-insert): pres=%v docs=%q err=%v, want missing", pres, docs, err)
				}
			case 2:
				// InsertBatch response succeeded.
			case 3:
				docs, pres, err := cbPipeDecodeGetManyResp(srv.limits, body, [][]byte{[]byte("new-1")})
				if err != nil || !pres[0] || string(docs[0]) != `{"id":"new-1","ver":99}` {
					t.Fatalf("resp 3 (post-insert): pres=%v docs=%q err=%v, want new-1", pres, docs, err)
				}
			case 4:
				docs, pres, err := cbPipeDecodeGetManyResp(srv.limits, body, [][]byte{[]byte("k-0001"), []byte("new-1")})
				if err != nil || !pres[0] || !pres[1] || string(docs[1]) != `{"id":"new-1","ver":99}` {
					t.Fatalf("resp 4 (post-insert): pres=%v docs=%q err=%v", pres, docs, err)
				}
			}
		}
	})

	t.Run("mixed_collection_consistency_v2_compressed_and_malformed_stop_cleanly", func(t *testing.T) {
		coord := &cbPipeTestCoordinator{}
		srv, mgr, _, addr, cleanup := cbPipeOpenTCPServer(t, ServerOptions{
			ClusterReadCoordinator: coord,
		})
		defer cleanup()

		_ = cbPipeCreateAndSeed(t, mgr, "col_a", 8, collections.DocumentFormatJSON)
		_ = cbPipeCreateAndSeed(t, mgr, "col_b", 8, collections.DocumentFormatJSON)

		rc := cbPipeDialAndHello(t, addr, srv.limits, CompressionZstd)
		defer rc.close()
		hA := rc.openCollectionHandle(t, "col_a")
		hB := rc.openCollectionHandle(t, "col_b")

		var wireBatch []byte
		reqIDs := make([]uint64, 6)

		// 0: col_a LocalStale
		reqIDs[0] = rc.nextReqID()
		b0, _ := appendGetManyRequestBodyRef(nil, "", hA, true, [][]byte{[]byte("k-0001")})
		wireBatch, _ = cbPipeAppendFrame(wireBatch, iwire.Header{Type: iwire.FrameRequest, StreamID: 1, RequestID: reqIDs[0]}, b0)

		// 1: col_a LocalStale (coalesces with 0)
		reqIDs[1] = rc.nextReqID()
		b1, _ := appendGetManyRequestBodyRef(nil, "", hA, true, [][]byte{[]byte("k-0002")})
		wireBatch, _ = cbPipeAppendFrame(wireBatch, iwire.Header{Type: iwire.FrameRequest, StreamID: 1, RequestID: reqIDs[1]}, b1)

		// 2: Compressed v1 GetMany frame immediately following compatible reads 0..1
		// (must set FrameFlagCompressed so the drain stops cleanly without Discard).
		reqIDs[2] = rc.nextReqID()
		compIDs := make([][]byte, 48)
		for idx := range compIDs {
			compIDs[idx] = []byte("k-0005")
		}
		b2Plain, _ := appendGetManyRequestBodyRef(nil, "", hA, true, compIDs)
		b2Comp, compOK, compErr := compressFrameBody(CompressionZstd, b2Plain, nil)
		if compErr != nil {
			t.Fatalf("compress frame 2: %v", compErr)
		}
		if !compOK {
			t.Fatalf("expected compressFrameBody to compress %d-byte fixture", len(b2Plain))
		}
		wireBatch, _ = cbPipeAppendFrame(wireBatch, iwire.Header{
			Type:      iwire.FrameRequest,
			Flags:     iwire.FrameFlagCompressed,
			StreamID:  1,
			RequestID: reqIDs[2],
		}, b2Comp)

		// 3: col_b LocalStale (different collection)
		reqIDs[3] = rc.nextReqID()
		b3, _ := appendGetManyRequestBodyRef(nil, "", hB, true, [][]byte{[]byte("k-0003")})
		wireBatch, _ = cbPipeAppendFrame(wireBatch, iwire.Header{Type: iwire.FrameRequest, StreamID: 1, RequestID: reqIDs[3]}, b3)

		// 4: col_b LeaderRead (different consistency -> must invoke coordinator!)
		reqIDs[4] = rc.nextReqID()
		b4, err := appendGetManyRequestBodyRefOptions(nil, "", hB, true, [][]byte{[]byte("k-0004")}, ReadOptions{
			ConsistencyPolicy: ConsistencyLeaderRead,
		})
		if err != nil {
			t.Fatalf("encode leader read: %v", err)
		}
		wireBatch, _ = cbPipeAppendFrame(wireBatch, iwire.Header{Type: iwire.FrameRequest, StreamID: 1, RequestID: reqIDs[4]}, b4)

		// 5: CommandGetMany v2 (typed document service unconfigured -> must return FrameError, not coalesce)
		reqIDs[5] = rc.nextReqID()
		var v2Body []byte
		v2Body, err = iwire.AppendSection(v2Body, iwire.Section{
			ID:    iwire.SectionCommandHeader,
			Bytes: iwire.AppendCommandHeader(nil, iwire.CommandHeader{ID: iwire.CommandGetMany, Version: 2}),
		})
		if err != nil {
			t.Fatalf("encode v2 cmd header: %v", err)
		}
		v2Body, _ = iwire.AppendSection(v2Body, collectionNameRef("col_a"))
		v2Body, _ = iwire.AppendSection(v2Body, iwire.Section{ID: iwire.SectionDocumentIDs, Bytes: mustEncodeByteVector(t, [][]byte{[]byte("k-0001")})})
		v2Body, _ = iwire.AppendSection(v2Body, iwire.Section{ID: iwire.SectionExpectedGeneration, Bytes: binary.AppendUvarint(nil, 1)})
		v2Body, _ = iwire.AppendSection(v2Body, iwire.Section{ID: iwire.SectionDeadline, Bytes: binary.AppendUvarint(nil, uint64(time.Now().Add(time.Minute).UnixNano()))})
		wireBatch, _ = cbPipeAppendFrame(wireBatch, iwire.Header{Type: iwire.FrameRequest, StreamID: 1, RequestID: reqIDs[5]}, v2Body)

		if err := writeAll(rc.conn, wireBatch); err != nil {
			t.Fatalf("writeAll mixed batch: %v", err)
		}

		readDecompressed := func(idx int) (iwire.Header, []byte) {
			hdr, body, err := readFrame(rc.reader, srv.limits)
			if err != nil {
				t.Fatalf("read resp %d: %v", idx, err)
			}
			if hdr.Flags&iwire.FrameFlagCompressed != 0 {
				body, err = decompressFrameBody(body, srv.limits, nil)
				if err != nil {
					t.Fatalf("decompress resp %d: %v", idx, err)
				}
			}
			return hdr, body
		}

		for i := 0; i < 6; i++ {
			hdr, body := readDecompressed(i)
			if hdr.RequestID != reqIDs[i] {
				t.Fatalf("resp %d reqID=%d, want %d", i, hdr.RequestID, reqIDs[i])
			}
			if i == 5 {
				if hdr.Type != iwire.FrameError {
					t.Fatalf("resp 5 (v2): got type=%d, want FrameError", hdr.Type)
				}
				continue
			}
			if hdr.Type != iwire.FrameResponse {
				t.Fatalf("resp %d: got type=%d, want FrameResponse", i, hdr.Type)
			}
			if i == 2 {
				docs, pres, err := cbPipeDecodeGetManyResp(srv.limits, body, compIDs)
				if err != nil || len(docs) != len(compIDs) || !pres[0] || !bytes.Contains(docs[0], []byte("k-0005")) {
					t.Fatalf("resp 2 (compressed) decode: len=%d pres0=%v err=%v", len(docs), len(pres) > 0 && pres[0], err)
				}
				continue
			}
			var wantID string
			switch i {
			case 0:
				wantID = "k-0001"
			case 1:
				wantID = "k-0002"
			case 3:
				wantID = "k-0003"
			case 4:
				wantID = "k-0004"
			}
			docs, pres, err := cbPipeDecodeGetManyResp(srv.limits, body, [][]byte{[]byte(wantID)})
			if err != nil || !pres[0] {
				t.Fatalf("resp %d decode: pres=%v err=%v", i, pres, err)
			}
			if !bytes.Contains(docs[0], []byte(wantID)) {
				t.Fatalf("resp %d doc=%q, want %s", i, docs[0], wantID)
			}
		}
		if coord.calls.Load() != 1 {
			t.Fatalf("coordinator calls=%d, want 1", coord.calls.Load())
		}

		// Now pipeline a valid GetMany followed immediately by an invalid-version
		// frame -> valid GetMany MUST succeed, then invalid-version frame MUST
		// return FrameError(ErrUnsupportedVersion) and trigger server goaway close!
		var badBatch []byte
		reqOK := rc.nextReqID()
		bOK, _ := appendGetManyRequestBodyRef(nil, "", hA, true, [][]byte{[]byte("k-0006")})
		badBatch, _ = cbPipeAppendFrame(badBatch, iwire.Header{Type: iwire.FrameRequest, StreamID: 1, RequestID: reqOK}, bOK)

		reqBad := rc.nextReqID()
		badBatch, _ = cbPipeAppendFrame(badBatch, iwire.Header{
			Version:   iwire.Version{Major: 9, Minor: 0},
			Type:      iwire.FrameRequest,
			StreamID:  1,
			RequestID: reqBad,
		}, bOK)
		if err := writeAll(rc.conn, badBatch); err != nil {
			t.Fatalf("writeAll valid+malformed: %v", err)
		}
		hdrOK, bodyOK := readDecompressed(100)
		if hdrOK.Type != iwire.FrameResponse || hdrOK.RequestID != reqOK {
			t.Fatalf("valid frame before malformed got hdr=%+v", hdrOK)
		}
		docsOK, presOK, err := cbPipeDecodeGetManyResp(srv.limits, bodyOK, [][]byte{[]byte("k-0006")})
		if err != nil || !presOK[0] || !bytes.Contains(docsOK[0], []byte("k-0006")) {
			t.Fatalf("valid frame before malformed decoded (%q, %v, %v)", docsOK, presOK, err)
		}
		hdrBad, bodyBad, err := readFrame(rc.reader, srv.limits)
		if err != nil {
			t.Fatalf("read malformed error frame: %v", err)
		}
		if hdrBad.Type != iwire.FrameError || hdrBad.RequestID != reqBad {
			t.Fatalf("malformed frame resp=%+v, want FrameError req=%d", hdrBad, reqBad)
		}
		code, err := cbPipeDecodeErrorCode(srv.limits, bodyBad)
		if err != nil || code != iwire.ErrUnsupportedVersion {
			t.Fatalf("malformed error code=(%v, %v), want ErrUnsupportedVersion", code, err)
		}
		// Server must close connection after errGoaway.
		_ = rc.conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		if _, _, err := readFrame(rc.reader, srv.limits); !errors.Is(err, io.EOF) {
			t.Fatalf("expected EOF after goaway on invalid version, got %v", err)
		}
	})

	t.Run("per_frame_byte_vector_limit_isolation", func(t *testing.T) {
		limits := iwire.DefaultLimits()
		limits.MaxByteVectorBytes = 256
		srv, mgr, _, addr, cleanup := cbPipeOpenTCPServer(t, ServerOptions{Limits: limits})
		defer cleanup()

		col := cbPipeCreateAndSeed(t, mgr, "lim_col", 4, collections.DocumentFormatJSON)
		if _, err := col.Insert([]byte("big"), []byte(fmt.Sprintf(`{"id":"big","p":"%s"}`, strings.Repeat("Z", 300)))); err != nil {
			t.Fatalf("insert big: %v", err)
		}

		rc := cbPipeDialAndHello(t, addr, srv.limits, CompressionNone)
		defer rc.close()
		h := rc.openCollectionHandle(t, "lim_col")

		var wireBatch []byte
		r0 := rc.nextReqID()
		b0, _ := appendGetManyRequestBodyRef(nil, "", h, true, [][]byte{[]byte("k-0001")})
		wireBatch, _ = cbPipeAppendFrame(wireBatch, iwire.Header{Type: iwire.FrameRequest, StreamID: 1, RequestID: r0}, b0)

		r1 := rc.nextReqID()
		b1, _ := appendGetManyRequestBodyRef(nil, "", h, true, [][]byte{[]byte("big")})
		wireBatch, _ = cbPipeAppendFrame(wireBatch, iwire.Header{Type: iwire.FrameRequest, StreamID: 1, RequestID: r1}, b1)

		r2 := rc.nextReqID()
		b2, _ := appendGetManyRequestBodyRef(nil, "", h, true, [][]byte{[]byte("k-0002")})
		wireBatch, _ = cbPipeAppendFrame(wireBatch, iwire.Header{Type: iwire.FrameRequest, StreamID: 1, RequestID: r2}, b2)

		if err := writeAll(rc.conn, wireBatch); err != nil {
			t.Fatalf("writeAll limit batch: %v", err)
		}

		h0, p0, err := readFrame(rc.reader, srv.limits)
		if err != nil || h0.Type != iwire.FrameResponse || h0.RequestID != r0 {
			t.Fatalf("frame 0: hdr=%+v err=%v", h0, err)
		}
		if docs, pres, err := cbPipeDecodeGetManyResp(srv.limits, p0, [][]byte{[]byte("k-0001")}); err != nil || !pres[0] || !bytes.Contains(docs[0], []byte("k-0001")) {
			t.Fatalf("frame 0 decoded=(%q,%v,%v)", docs, pres, err)
		}

		h1, p1, err := readFrame(rc.reader, srv.limits)
		if err != nil || h1.Type != iwire.FrameError || h1.RequestID != r1 {
			t.Fatalf("frame 1 (over-limit): hdr=%+v err=%v, want FrameError", h1, err)
		}
		if code, err := cbPipeDecodeErrorCode(srv.limits, p1); err != nil || code != iwire.ErrResourceExhausted {
			t.Fatalf("frame 1 error code=(%v,%v), want ErrResourceExhausted", code, err)
		}

		h2, p2, err := readFrame(rc.reader, srv.limits)
		if err != nil || h2.Type != iwire.FrameResponse || h2.RequestID != r2 {
			t.Fatalf("frame 2: hdr=%+v err=%v", h2, err)
		}
		if docs, pres, err := cbPipeDecodeGetManyResp(srv.limits, p2, [][]byte{[]byte("k-0002")}); err != nil || !pres[0] || !bytes.Contains(docs[0], []byte("k-0002")) {
			t.Fatalf("frame 2 decoded=(%q,%v,%v)", docs, pres, err)
		}
	})

	t.Run("concurrent_drop_recreate_and_close_race", func(t *testing.T) {
		srv, mgr, _, addr, cleanup := cbPipeOpenTCPServer(t)
		defer cleanup()

		_ = cbPipeCreateAndSeed(t, mgr, "ephemeral_pipe", 32, collections.DocumentFormatJSON)

		var stop atomic.Bool
		var wg sync.WaitGroup
		errCh := make(chan error, 8)

		for w := 0; w < 4; w++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
				if err != nil {
					return
				}
				defer conn.Close()
				r := bufio.NewReaderSize(conn, 64<<10)
				if err := writeFrame(conn, iwire.Header{Type: iwire.FrameHello, StreamID: 1, RequestID: 1}, nil); err != nil {
					return
				}
				if hdr, _, err := readFrame(r, srv.limits); err != nil || hdr.Type != iwire.FrameHelloOK {
					return
				}
				reqSeq := uint64(1)
				for iter := 0; iter < 40 && !stop.Load(); iter++ {
					var batch []byte
					const depth = 8
					idsOut := make([]uint64, depth)
					for d := 0; d < depth; d++ {
						reqSeq++
						idsOut[d] = reqSeq
						key := []byte(fmt.Sprintf("k-%04d", (iter+d+id)%32))
						body, err := appendGetManyRequestBody(nil, "ephemeral_pipe", [][]byte{key})
						if err != nil {
							errCh <- err
							return
						}
						batch, err = cbPipeAppendFrame(batch, iwire.Header{Type: iwire.FrameRequest, StreamID: 1, RequestID: reqSeq}, body)
						if err != nil {
							errCh <- err
							return
						}
					}
					if err := writeAll(conn, batch); err != nil {
						return
					}
					for d := 0; d < depth; d++ {
						hdr, _, err := readFrame(r, srv.limits)
						if err != nil {
							return
						}
						if hdr.RequestID != idsOut[d] {
							errCh <- fmt.Errorf("worker %d resp %d reqID=%d, want %d", id, d, hdr.RequestID, idsOut[d])
							return
						}
					}
				}
			}(w)
		}

		// Concurrently drop & recreate collection while pipelined readers run.
		for r := 0; r < 3; r++ {
			time.Sleep(5 * time.Millisecond)
			_, _ = mgr.DropCollection("ephemeral_pipe")
			srv.invalidateDroppedCollections(nil, "ephemeral_pipe")
			_, _ = mgr.CreateCollection(&collections.CollectionMeta{
				Name:    "ephemeral_pipe",
				Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
			})
			if col, err := mgr.OpenCollection("ephemeral_pipe"); err == nil {
				for i := 0; i < 32; i++ {
					_, _ = col.Insert([]byte(fmt.Sprintf("k-%04d", i)), []byte(fmt.Sprintf(`{"id":"k-%04d","ver":%d}`, i, r+1)))
				}
			}
		}
		stop.Store(true)
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatal(err)
		}
	})

	t.Run("wave_byte_budget_fallback_preserves_fifo_without_rejecting", func(t *testing.T) {
		srv, mgr, _, addr, cleanup := cbPipeOpenTCPServer(t)
		defer cleanup()

		col := cbPipeCreateAndSeed(t, mgr, "jumbo_pipe", 0, collections.DocumentFormatJSON)
		// Insert 4 valid ~320 KiB documents so a 4-frame pipelined wave exceeds the
		// 1 MiB readPipelineMaxWavePayloadBytes cap (~1.28 MiB) and triggers exact
		// FIFO one-at-a-time fallback without rejecting any valid read.
		const numDocs = 4
		const padLen = 320 << 10
		wantDocs := make([][]byte, numDocs)
		for i := 0; i < numDocs; i++ {
			ch := byte('A' + i)
			doc := []byte(fmt.Sprintf(`{"id":"big-%d","pad":"%s"}`, i, strings.Repeat(string(ch), padLen)))
			wantDocs[i] = doc
			if _, err := col.Insert([]byte(fmt.Sprintf("big-%d", i)), doc); err != nil {
				t.Fatalf("insert big-%d: %v", i, err)
			}
		}

		rc := cbPipeDialAndHello(t, addr, srv.limits, CompressionNone)
		defer rc.close()
		h := rc.openCollectionHandle(t, "jumbo_pipe")

		beforeFramesOut := cbPipeWaitStat(t, srv, nativeStatsPrefix+"frames.out_total", 2)
		beforeReqsCompleted, _ := strconv.ParseUint(srv.Stats()[nativeStatsPrefix+"requests.completed_total"], 10, 64)

		var wireBatch []byte
		reqIDs := make([]uint64, numDocs)
		for i := 0; i < numDocs; i++ {
			reqIDs[i] = rc.nextReqID()
			body, err := appendGetManyRequestBodyRef(nil, "", h, true, [][]byte{[]byte(fmt.Sprintf("big-%d", i))})
			if err != nil {
				t.Fatalf("encode big-%d: %v", i, err)
			}
			wireBatch, err = cbPipeAppendFrame(wireBatch, iwire.Header{
				Type:      iwire.FrameRequest,
				StreamID:  uint64(i + 1),
				RequestID: reqIDs[i],
			}, body)
			if err != nil {
				t.Fatalf("append big-%d: %v", i, err)
			}
		}
		if err := writeAll(rc.conn, wireBatch); err != nil {
			t.Fatalf("writeAll jumbo pipeline: %v", err)
		}

		for i := 0; i < numDocs; i++ {
			hdr, body, err := readFrame(rc.reader, srv.limits)
			if err != nil {
				t.Fatalf("read jumbo resp %d: %v", i, err)
			}
			if hdr.Type != iwire.FrameResponse || hdr.RequestID != reqIDs[i] || hdr.StreamID != uint64(i+1) {
				t.Fatalf("jumbo resp %d hdr=%+v, want FrameResponse stream=%d req=%d", i, hdr, i+1, reqIDs[i])
			}
			docs, pres, err := cbPipeDecodeGetManyResp(srv.limits, body, [][]byte{[]byte(fmt.Sprintf("big-%d", i))})
			if err != nil || !pres[0] || !bytes.Equal(docs[0], wantDocs[i]) {
				t.Fatalf("jumbo resp %d mismatch: pres=%v len=%d wantLen=%d err=%v", i, pres, len(docs[0]), len(wantDocs[i]), err)
			}
		}

		afterFramesOut := cbPipeWaitStat(t, srv, nativeStatsPrefix+"frames.out_total", beforeFramesOut+numDocs)
		afterReqsCompleted, _ := strconv.ParseUint(srv.Stats()[nativeStatsPrefix+"requests.completed_total"], 10, 64)
		if afterFramesOut-beforeFramesOut != numDocs || afterReqsCompleted-beforeReqsCompleted != numDocs {
			t.Fatalf("jumbo counter mismatch: out=+%d completed=+%d, want +%d",
				afterFramesOut-beforeFramesOut, afterReqsCompleted-beforeReqsCompleted, numDocs)
		}
	})

	t.Run("oversized_peek_id_vector_leaves_frame_unread_without_retaining", func(t *testing.T) {
		srv, mgr, _, addr, cleanup := cbPipeOpenTCPServer(t)
		defer cleanup()

		_ = cbPipeCreateAndSeed(t, mgr, "many_ids_pipe", 16, collections.DocumentFormatJSON)
		rc := cbPipeDialAndHello(t, addr, srv.limits, CompressionNone)
		defer rc.close()
		h := rc.openCollectionHandle(t, "many_ids_pipe")

		// Direct unit check on decodeEligiblePipelinedGetMany: a 300-ID request
		// must be rejected BEFORE allocating/growing peekIDs.
		bigIDs := make([][]byte, 300)
		for i := range bigIDs {
			bigIDs[i] = []byte(fmt.Sprintf("k-%04d", i%16))
		}
		bigBody, err := appendGetManyRequestBody(nil, "many_ids_pipe", bigIDs)
		if err != nil {
			t.Fatalf("encode 300-id body: %v", err)
		}
		st := &connState{id: 99, hello: true}
		var peekBuf [][]byte
		_, _, outBuf, ok := srv.decodeEligiblePipelinedGetMany(st, bigBody, peekBuf, readPipelineMaxIDs)
		if ok {
			t.Fatal("decodeEligiblePipelinedGetMany accepted 300 IDs > readPipelineMaxIDs")
		}
		if cap(outBuf) != 0 {
			t.Fatalf("decodeEligiblePipelinedGetMany allocated peekBuf cap=%d on rejected oversized vector, want 0", cap(outBuf))
		}

		// End-to-end TCP pipeline: 1-ID frame followed by 300-ID frame must both
		// succeed in exact FIFO order (300-ID left unread for normal handleFrame).
		var wireBatch []byte
		r0 := rc.nextReqID()
		b0, _ := appendGetManyRequestBodyRef(nil, "", h, true, [][]byte{[]byte("k-0001")})
		wireBatch, _ = cbPipeAppendFrame(wireBatch, iwire.Header{Type: iwire.FrameRequest, StreamID: 1, RequestID: r0}, b0)

		r1 := rc.nextReqID()
		b1, _ := appendGetManyRequestBodyRef(nil, "", h, true, bigIDs)
		wireBatch, _ = cbPipeAppendFrame(wireBatch, iwire.Header{Type: iwire.FrameRequest, StreamID: 1, RequestID: r1}, b1)

		if err := writeAll(rc.conn, wireBatch); err != nil {
			t.Fatalf("writeAll oversized peek batch: %v", err)
		}

		h0, p0, err := readFrame(rc.reader, srv.limits)
		if err != nil || h0.Type != iwire.FrameResponse || h0.RequestID != r0 {
			t.Fatalf("frame 0: hdr=%+v err=%v", h0, err)
		}
		if docs, pres, err := cbPipeDecodeGetManyResp(srv.limits, p0, [][]byte{[]byte("k-0001")}); err != nil || !pres[0] || !bytes.Contains(docs[0], []byte("k-0001")) {
			t.Fatalf("frame 0 decoded=(%q,%v,%v)", docs, pres, err)
		}

		h1, p1, err := readFrame(rc.reader, srv.limits)
		if err != nil || h1.Type != iwire.FrameResponse || h1.RequestID != r1 {
			t.Fatalf("frame 1 (300 IDs): hdr=%+v err=%v", h1, err)
		}
		docs1, pres1, err := cbPipeDecodeGetManyResp(srv.limits, p1, bigIDs)
		if err != nil || len(docs1) != len(bigIDs) || !pres1[0] || !pres1[len(bigIDs)-1] {
			t.Fatalf("frame 1 decoded len=%d err=%v", len(docs1), err)
		}
	})

	t.Run("dropped_and_recreated_incarnation_fails_closed", func(t *testing.T) {
		// Sub-case A: Legacy CollectionManager (writeDomain.dropped check).
		t.Run("legacy", func(t *testing.T) {
			_, mgr, _, _, cleanup := cbPipeOpenTCPServer(t)
			defer cleanup()

			oldCol := cbPipeCreateAndSeed(t, mgr, "reincarnate_col", 4, collections.DocumentFormatJSON)
			if _, err := mgr.DropCollection("reincarnate_col"); err != nil {
				t.Fatalf("DropCollection: %v", err)
			}
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{
				Name:    "reincarnate_col",
				Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("recreate collection: %v", err)
			}
			newCol, err := mgr.OpenCollection("reincarnate_col")
			if err != nil {
				t.Fatalf("OpenCollection new: %v", err)
			}
			if _, err := newCol.Insert([]byte("k-0001"), []byte(`{"id":"k-0001","secret":"replacement"}`)); err != nil {
				t.Fatalf("insert replacement: %v", err)
			}

			called := false
			err = oldCol.GetManyView(context.Background(), [][]byte{[]byte("k-0001")}, func(_ int, _, _ []byte, _ bool) error {
				called = true
				return nil
			})
			if !errors.Is(err, collections.ErrCollectionNotFound) {
				t.Fatalf("legacy oldCol.GetManyView after drop+recreate err=%v, want ErrCollectionNotFound", err)
			}
			if called {
				t.Fatal("stale legacy handle invoked callback with recreated collection data")
			}
		})

		// Sub-case B: NativeJSON backend (nativeIncarnation check on both
		// nativeGetManyViewBorrowedCut and nativeGetManyViewCapture).
		t.Run("native_json", func(t *testing.T) {
			opts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
			opts.MemtableMode = "cow_btree"
			opts.BackgroundCheckpointInterval = -1
			opts.BackgroundCheckpointIdleDuration = -1
			owner, err := treedb.Open(opts)
			if err != nil {
				t.Fatalf("treedb.Open: %v", err)
			}
			defer func() { _ = owner.Close() }()
			backend, err := owner.NativeSemanticBackend()
			if err != nil {
				t.Fatalf("NativeSemanticBackend: %v", err)
			}
			mgr := collections.NewCollectionManager(backend)
			defer func() { _ = mgr.Close() }()

			oldCol := cbPipeCreateAndSeed(t, mgr, "reincarnate_native", 4, collections.DocumentFormatJSON)
			if _, err := mgr.DropCollection("reincarnate_native"); err != nil {
				t.Fatalf("DropCollection: %v", err)
			}

			// First verify drop-without-recreate also fails closed with
			// ErrCollectionNotFound instead of reporting absent rows.
			called := false
			err = oldCol.GetManyView(context.Background(), [][]byte{[]byte("k-0001")}, func(_ int, _, _ []byte, _ bool) error {
				called = true
				return nil
			})
			if !errors.Is(err, collections.ErrCollectionNotFound) {
				t.Fatalf("native oldCol.GetManyView after drop (before recreate) err=%v, want ErrCollectionNotFound", err)
			}
			if called {
				t.Fatal("stale native handle invoked callback after drop")
			}

			if _, err := mgr.CreateCollection(&collections.CollectionMeta{
				Name:    "reincarnate_native",
				Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("recreate collection: %v", err)
			}
			newCol, err := mgr.OpenCollection("reincarnate_native")
			if err != nil {
				t.Fatalf("OpenCollection new: %v", err)
			}
			if _, err := newCol.Insert([]byte("k-0001"), []byte(`{"id":"k-0001","secret":"replacement"}`)); err != nil {
				t.Fatalf("insert replacement: %v", err)
			}

			called = false
			err = oldCol.GetManyView(context.Background(), [][]byte{[]byte("k-0001")}, func(_ int, _, _ []byte, _ bool) error {
				called = true
				return nil
			})
			if !errors.Is(err, collections.ErrCollectionNotFound) {
				t.Fatalf("native oldCol.GetManyView after drop+recreate err=%v, want ErrCollectionNotFound", err)
			}
			if called {
				t.Fatal("stale native handle invoked callback with recreated collection data")
			}
		})
	})

	t.Run("named_read_recovers_after_manager_drop_recreate", func(t *testing.T) {
		srv, mgr, _, addr, cleanup := cbPipeOpenTCPServer(t)
		defer cleanup()

		_ = cbPipeCreateAndSeed(t, mgr, "mgr_drop_col", 4, collections.DocumentFormatJSON)
		rc := cbPipeDialAndHello(t, addr, srv.limits, CompressionNone)
		defer rc.close()

		// Populate connState.collections["mgr_drop_col"] via a named multi-ID GetMany.
		ids := [][]byte{[]byte("k-0001"), []byte("k-0002")}
		sendNamed := func() (iwire.Header, []byte) {
			reqID := rc.nextReqID()
			body, err := appendGetManyRequestBody(nil, "mgr_drop_col", ids)
			if err != nil {
				t.Fatalf("encode named get_many: %v", err)
			}
			if err := writeFrame(rc.conn, iwire.Header{
				Type:      iwire.FrameRequest,
				StreamID:  1,
				RequestID: reqID,
			}, body); err != nil {
				t.Fatalf("write named get_many: %v", err)
			}
			hdr, respBody, err := readFrame(rc.reader, srv.limits)
			if err != nil {
				t.Fatalf("read named get_many: %v", err)
			}
			if hdr.RequestID != reqID {
				t.Fatalf("named resp reqID=%d, want %d", hdr.RequestID, reqID)
			}
			return hdr, respBody
		}

		hdr0, body0 := sendNamed()
		if hdr0.Type != iwire.FrameResponse {
			t.Fatalf("initial named read type=%d, want FrameResponse", hdr0.Type)
		}
		if docs, pres, err := cbPipeDecodeGetManyResp(srv.limits, body0, ids); err != nil || !pres[0] || !bytes.Contains(docs[0], []byte(`"ver":0`)) {
			t.Fatalf("initial named read decoded=(%q,%v,%v)", docs, pres, err)
		}

		// Drop and recreate directly through CollectionManager (bypassing server
		// drop RPC so server dropEpoch does not change).
		if _, err := mgr.DropCollection("mgr_drop_col"); err != nil {
			t.Fatalf("DropCollection: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "mgr_drop_col",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("recreate collection: %v", err)
		}
		newCol, err := mgr.OpenCollection("mgr_drop_col")
		if err != nil {
			t.Fatalf("OpenCollection new: %v", err)
		}
		if _, err := newCol.Insert([]byte("k-0001"), []byte(`{"id":"k-0001","ver":42}`)); err != nil {
			t.Fatalf("insert replacement: %v", err)
		}

		// First named read hits the stale cached collection, fails closed with
		// ErrCollectionNotFound, and evicts the stale name cache entry.
		hdr1, body1 := sendNamed()
		if hdr1.Type != iwire.FrameError {
			t.Fatalf("stale named read type=%d, want FrameError", hdr1.Type)
		}
		if code, err := cbPipeDecodeErrorCode(srv.limits, body1); err != nil || code != iwire.ErrCollectionNotFound {
			t.Fatalf("stale named read error code=(%v,%v), want ErrCollectionNotFound", code, err)
		}

		// Next named read on the same connection re-opens the replacement collection
		// and returns the new document.
		hdr2, body2 := sendNamed()
		if hdr2.Type != iwire.FrameResponse {
			t.Fatalf("recovered named read type=%d, want FrameResponse", hdr2.Type)
		}
		docs2, pres2, err := cbPipeDecodeGetManyResp(srv.limits, body2, ids)
		if err != nil || !pres2[0] || pres2[1] || !bytes.Contains(docs2[0], []byte(`"ver":42`)) {
			t.Fatalf("recovered named read decoded=(%q,%v,%v), want k-0001 ver=42 and k-0002 missing", docs2, pres2, err)
		}
	})
}

func mustEncodeByteVector(t testing.TB, items [][]byte) []byte {
	t.Helper()
	return iwire.AppendByteVector(nil, items...)
}
