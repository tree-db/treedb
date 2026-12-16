package pgwire

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"strings"
	"testing"

	"treedb.dev/collections"
	"treedb.dev/query"
	tdbsql "treedb.dev/sql"
)

func TestPGWireRangeFrameParity(t *testing.T) {
	for _, format := range []int16{FormatText, FormatBinary} {
		for _, tc := range []struct {
			oid uint32
			v   query.Value
		}{
			{OIDInt8, query.Int64Value(math.MinInt64)},
			{OIDInt8, query.Int64Value(math.MaxInt64)},
			{OIDInt4, query.Int64Value(math.MinInt32)},
			{OIDInt2, query.Int64Value(-32768)},
			{OIDInt4, query.Int64Value(1 << 35)},
			{OIDText, query.StringValue("日本語")},
			{OIDVarchar, query.StringValue("")},
			{OIDText, query.Int64Value(9007199254740993)},
			{OIDFloat8, query.Float64Value(1.2345678901234567)},
			{OIDInt8, query.NullValue()},
		} {
			row, err := appendQueryValueDataRowFramed([]byte{1, 2}, []query.Value{tc.v}, []colDesc{{OID: tc.oid, Format: format}})
			if err != nil {
				t.Fatal(err)
			}
			want := []byte{1, 2, respDataRow, 0, 0, 0, 0, 0, 1}
			if tc.v.IsNullOrMissing() {
				want = binary.BigEndian.AppendUint32(want, math.MaxUint32)
			} else {
				encode := appendEncodedQueryValueText
				if format == FormatBinary {
					encode = appendEncodedQueryValueBinary
				}
				data, err := encode(nil, tc.v, tc.oid)
				if err != nil {
					t.Fatal(err)
				}
				want = binary.BigEndian.AppendUint32(want, uint32(len(data)))
				want = append(want, data...)
			}
			binary.BigEndian.PutUint32(want[3:7], uint32(len(want)-3))
			if !bytes.Equal(row, want) {
				t.Fatalf("oid=%d format=%d got %x want %x", tc.oid, format, row, want)
			}
		}
	}
	// An unsupported second column must not corrupt an already framed row.
	prefix := []byte("previous frame")
	got, err := appendQueryValueDataRowFramed(append([]byte{}, prefix...), []query.Value{query.Int64Value(9), query.Int64Value(7)}, []colDesc{{OID: OIDInt8, Format: FormatBinary}, {OID: OIDInt8Array, Format: FormatBinary}})
	if err == nil || !bytes.Equal(got, prefix) {
		t.Fatalf("partial row %x, err=%v", got, err)
	}
}

type rangeBrokenWriter struct {
	bytes.Buffer
	remaining int
	failures  int
}

func (w *rangeBrokenWriter) Write(b []byte) (int, error) {
	if len(b) <= w.remaining {
		w.remaining -= len(b)
		return w.Buffer.Write(b)
	}
	n, _ := w.Buffer.Write(b[:w.remaining])
	w.remaining = 0
	w.failures++
	return n, io.ErrClosedPipe
}

func TestPGWireRangeStreamWriteFailures(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()
	mustExecOK(t, c, "CREATE TABLE r (id bigint PRIMARY KEY, label text)", 'I')
	const size = 13000
	for _, id := range []string{"1", "2", "3", "4", "5"} {
		mustExecOK(t, c, "INSERT INTO r VALUES ("+id+",'"+strings.Repeat(id, size)+"')", 'I')
	}
	connector := tdbsql.NewConnector(env.mgr)
	defer connector.Close()
	t.Run("fallbackAndCancellation", func(t *testing.T) {
		stmt, err := tdbsql.Parse("SELECT label FROM r WHERE id >= 1 AND id < 6 ORDER BY id")
		if err != nil {
			t.Fatal(err)
		}
		sel := stmt.(*tdbsql.SelectStmt)
		reject := func([]string, *collections.RowSchema) bool { return false }
		calls := 0
		emit := func([]query.Value) error { calls++; return nil }
		_, handled, err := connector.StreamSelectParams(context.Background(), sel, nil, reject, emit)
		if err != nil || handled || calls != 0 {
			t.Fatalf("validation rejection: handled=%v calls=%d err=%v", handled, calls, err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, handled, err = connector.StreamSelectParams(ctx, sel, nil, nil, emit)
		if !errors.Is(err, context.Canceled) || !handled || calls != 0 {
			t.Fatalf("canceled stream: handled=%v calls=%d err=%v", handled, calls, err)
		}
		_, handled, err = connector.StreamSelectParams(context.Background(), sel, nil, nil, func([]query.Value) error { calls++; return context.Canceled })
		if !errors.Is(err, context.Canceled) || !handled || calls != 1 {
			t.Fatalf("canceled emit: handled=%v calls=%d err=%v", handled, calls, err)
		}
		calls = 0
		_, handled, err = connector.StreamSelectParams(context.Background(), sel, nil, nil, emit)
		if err != nil || !handled || calls != 5 {
			t.Fatalf("retry: handled=%v calls=%d err=%v", handled, calls, err)
		}
	})
	const frame = size + 11
	for _, tc := range []struct {
		name, end string
		accepted  int
		sent      int64
	}{
		{"initial", "6", 0, 1},
		{"midBatch", "6", 2*frame + 13, 3},
		{"flush", "2", 7, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := tdbsql.Parse("SELECT label FROM r WHERE id >= 1 AND id < " + tc.end + " ORDER BY id")
			if err != nil {
				t.Fatal(err)
			}
			cols := []colDesc{{Name: "label", OID: OIDText, Format: FormatBinary}}
			ps := &preparedStmt{kind: stmtKindQuery, ast: stmt, cols: cols, returnsRows: true, tag: "SELECT ", tagHasCount: true}
			initStreamSelectMeta(ps)
			if ps.streamSel == nil {
				t.Fatal("expected stream candidate")
			}
			dst := &rangeBrokenWriter{remaining: tc.accepted}
			h := &connHandler{srv: &Server{connector: connector}, wc: &wireConn{w: bufio.NewWriterSize(dst, 16)}, txState: 'I'}
			p := &h.unnamedPortal
			p.ps = ps
			p.cols = cols
			err = h.handleExecute(make([]byte, 5))
			if !errors.Is(err, io.ErrClosedPipe) || dst.failures != 1 || dst.Len() != tc.accepted {
				t.Fatalf("wire failure %v, attempts %d, bytes %d", err, dst.failures, dst.Len())
			}
			if !p.completed || p.rowsSent != tc.sent || p.rows != nil || h.streamPortal != nil || h.activeCancel != nil || len(h.wc.writeBuf) != 0 {
				t.Fatalf("completed=%v rows=%d stream retained=%v", p.completed, p.rowsSent, h.streamPortal != nil)
			}
			if tc.name == "midBatch" {
				for i := 0; i < 2; i++ {
					row := dst.Bytes()[i*frame : (i+1)*frame]
					if row[0] != respDataRow || int(binary.BigEndian.Uint32(row[1:])) != frame-1 || !bytes.Equal(row[11:], bytes.Repeat([]byte{byte('1' + i)}, size)) {
						t.Fatalf("row %d missing or duplicated", i)
					}
				}
			}
			h.closeAllPortals()
			if h.getPortalBytes(nil) != nil {
				t.Fatal("unnamed portal retained")
			}
		})
	}
	wc := wireConn{w: bufio.NewWriterSize(io.Discard, 16)}
	if err := wc.appendBatchedQueryValueDataRow([]query.Value{query.StringValue(strings.Repeat("a", maxRetainedBufCap+1))}, nil); err != nil {
		t.Fatal(err)
	}
	if cap(wc.writeBuf) > maxRetainedBufCap {
		t.Fatalf("retained %d bytes", cap(wc.writeBuf))
	}
}
