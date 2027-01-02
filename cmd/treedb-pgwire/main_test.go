package main

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"sync"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/protocol/pgwire"
	tdbsql "treedb.dev/sql"
)

// minimalPGClient is a zero-dependency PGWire v3 TCP client for end-to-end
// cmd/treedb-pgwire tests and benchmarks.
type minimalPGClient struct {
	conn net.Conn
	r    *bufio.Reader
	w    *bufio.Writer
}

func dialMinimalPG(tb testing.TB, addr string) *minimalPGClient {
	tb.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		tb.Fatalf("dial %s: %v", addr, err)
	}
	c := &minimalPGClient{
		conn: conn,
		r:    bufio.NewReaderSize(conn, 64<<10),
		w:    bufio.NewWriterSize(conn, 64<<10),
	}
	// StartupMessage v3.0
	var payload []byte
	payload = binary.BigEndian.AppendUint32(payload, 196608) // protocol 3.0
	payload = append(payload, "user\x00treedb\x00database\x00treedb\x00\x00"...)
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(payload)+4))
	if _, err := c.w.Write(hdr[:]); err != nil {
		_ = conn.Close()
		tb.Fatalf("startup write len: %v", err)
	}
	if _, err := c.w.Write(payload); err != nil {
		_ = conn.Close()
		tb.Fatalf("startup write payload: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		_ = conn.Close()
		tb.Fatalf("startup flush: %v", err)
	}
	// Drain until ReadyForQuery ('Z')
	for {
		msgType, body, err := c.readMsg()
		if err != nil {
			_ = conn.Close()
			tb.Fatalf("startup read: %v", err)
		}
		if msgType == 'E' {
			_ = conn.Close()
			tb.Fatalf("startup error: %s", parsePGError(body))
		}
		if msgType == 'Z' {
			break
		}
	}
	return c
}

func (c *minimalPGClient) close() {
	if c == nil || c.conn == nil {
		return
	}
	_, _ = c.w.Write([]byte{'X', 0, 0, 0, 4})
	_ = c.w.Flush()
	_ = c.conn.Close()
}

func (c *minimalPGClient) readMsg() (byte, []byte, error) {
	var hdr [5]byte
	if _, err := io.ReadFull(c.r, hdr[:]); err != nil {
		return 0, nil, err
	}
	msgType := hdr[0]
	length := int(binary.BigEndian.Uint32(hdr[1:5])) - 4
	if length < 0 {
		return 0, nil, fmt.Errorf("invalid pgwire msg length %d", length)
	}
	body := make([]byte, length)
	if length > 0 {
		if _, err := io.ReadFull(c.r, body); err != nil {
			return 0, nil, err
		}
	}
	return msgType, body, nil
}

func parsePGError(body []byte) string {
	var parts []string
	for len(body) > 0 && body[0] != 0 {
		fieldType := body[0]
		body = body[1:]
		nul := 0
		for nul < len(body) && body[nul] != 0 {
			nul++
		}
		val := string(body[:nul])
		if nul < len(body) {
			body = body[nul+1:]
		} else {
			body = nil
		}
		if fieldType == 'C' || fieldType == 'M' {
			parts = append(parts, fmt.Sprintf("%c=%s", fieldType, val))
		}
	}
	return strings.Join(parts, " ")
}

func (c *minimalPGClient) query(sqlStr string) ([][]string, error) {
	msgLen := uint32(4 + len(sqlStr) + 1)
	if err := c.w.WriteByte('Q'); err != nil {
		return nil, err
	}
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], msgLen)
	if _, err := c.w.Write(lenBuf[:]); err != nil {
		return nil, err
	}
	if _, err := c.w.WriteString(sqlStr); err != nil {
		return nil, err
	}
	if err := c.w.WriteByte(0); err != nil {
		return nil, err
	}
	if err := c.w.Flush(); err != nil {
		return nil, err
	}
	var rows [][]string
	var qErr error
	for {
		msgType, body, err := c.readMsg()
		if err != nil {
			return nil, err
		}
		switch msgType {
		case 'D':
			if len(body) < 2 {
				continue
			}
			nCols := int(binary.BigEndian.Uint16(body[0:2]))
			off := 2
			row := make([]string, nCols)
			for i := 0; i < nCols; i++ {
				if off+4 > len(body) {
					break
				}
				colLen := int(int32(binary.BigEndian.Uint32(body[off : off+4])))
				off += 4
				if colLen < 0 {
					row[i] = ""
					continue
				}
				if off+colLen > len(body) {
					break
				}
				row[i] = string(body[off : off+colLen])
				off += colLen
			}
			rows = append(rows, row)
		case 'E':
			qErr = errors.New(parsePGError(body))
		case 'Z':
			return rows, qErr
		}
	}
}

func startTestPGWireServer(tb testing.TB, opts treedb.Options, defaultEngine string, docFormat collections.DocumentFormat) (string, func() error) {
	tb.Helper()
	return startTestPGWireServerWithConfig(tb, opts, pgwire.Config{
		DefaultEngine: defaultEngine,
		DefaultFormat: docFormat,
	})
}

func startTestPGWireServerWithConfig(tb testing.TB, opts treedb.Options, srvCfg pgwire.Config) (string, func() error) {
	tb.Helper()
	return startTestPGWireServerWithBackend(tb, "auto", opts, srvCfg)
}

func startTestPGWireServerWithBackend(tb testing.TB, storageBackend string, opts treedb.Options, srvCfg pgwire.Config) (string, func() error) {
	tb.Helper()
	mgr, owner, err := openPGWireStoreForMode(srvCfg.DefaultEngine, storageBackend, opts)
	if err != nil {
		tb.Fatalf("openPGWireStoreForMode(%q, %q): %v", srvCfg.DefaultEngine, storageBackend, err)
	}
	srv := pgwire.New(mgr, srvCfg)
	ln, err := srv.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = closePGWireStack(srv, mgr, owner)
		tb.Fatalf("srv.Listen: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		done <- srv.Serve(ln)
	}()
	var once sync.Once
	var closeErr error
	stop := func() error {
		once.Do(func() {
			srvErr := srv.Close()
			serveErr := <-done
			if errors.Is(serveErr, net.ErrClosed) {
				serveErr = nil
			}
			closeErr = errors.Join(serveErr, srvErr, closePGWireStack(nil, mgr, owner))
		})
		return closeErr
	}
	tb.Cleanup(func() {
		if err := stop(); err != nil {
			tb.Errorf("server shutdown error: %v", err)
		}
	})
	return ln.Addr().String(), stop
}

func copyDirTreeForCrashTest(t *testing.T, src, dst string) {
	t.Helper()
	err := filepath.Walk(src, func(path string, info os.FileInfo, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		// Process ownership is lost on crash. These files can have locked
		// byte ranges on Windows. Preserve every data and journal file.
		if strings.EqualFold(rel, "LOCK") || strings.EqualFold(rel, "INIT.LOCK") ||
			strings.EqualFold(rel, filepath.Join("wal", "command-wal-journal-owner.lock")) {
			return nil
		}
		target := filepath.Join(dst, rel)
		if info.IsDir() {
			return os.MkdirAll(target, info.Mode())
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		in, err := os.Open(path)
		if err != nil {
			return err
		}
		defer func() { _ = in.Close() }()
		out, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, info.Mode())
		if err != nil {
			return err
		}
		_, copyErr := io.Copy(out, in)
		closeErr := out.Close()
		if copyErr != nil {
			return copyErr
		}
		return closeErr
	})
	if err != nil {
		t.Fatalf("copyDirTreeForCrashTest(%s -> %s): %v", src, dst, err)
	}
}

func TestDurabilityOptionsAndColumnEngineValidation(t *testing.T) {
	t.Setenv("TREEDB_LEAF_PAGE_CACHE_ENTRIES", "")
	dir := t.TempDir()

	// Both durable and command-wal-durable (and underscore alias) resolve to ProfileCommandWALDurable
	// and accept column engine.
	for _, mode := range []string{"durable", "command-wal-durable", "command_wal_durable", " DURABLE "} {
		opts, err := durabilityOptions(mode, dir, false)
		if err != nil {
			t.Fatalf("durabilityOptions(%q): %v", mode, err)
		}
		if !opts.CommandWAL || opts.Durability != treedb.DurabilityDurable {
			t.Fatalf("mode %q: expected CommandWAL=true and DurabilityDurable, got CommandWAL=%v Durability=%v", mode, opts.CommandWAL, opts.Durability)
		}
		if opts.FreshSystemPagerLeaves {
			t.Fatalf("mode %q: expected FreshSystemPagerLeaves=false", mode)
		}
		if opts.FreshRelaxedStandaloneWALStream {
			t.Fatalf("mode %q: expected FreshRelaxedStandaloneWALStream=false", mode)
		}
		if opts.LeafPageReadCacheEntries != 65536 {
			t.Fatalf("mode %q: expected OptionsForSemantic LeafPageReadCacheEntries=65536, got %d", mode, opts.LeafPageReadCacheEntries)
		}
		if err := validateEngineDurability("column", opts); err != nil {
			t.Fatalf("mode %q: expected column engine valid: %v", mode, err)
		}
	}

	// Relaxed and fast modes reject column engine, accept row and document.
	for _, mode := range []string{"relaxed", "command-wal-relaxed", "command_wal_relaxed", "fast", "no-wal-fast", "no_wal_fast"} {
		opts, err := durabilityOptions(mode, dir, false)
		if err != nil {
			t.Fatalf("durabilityOptions(%q): %v", mode, err)
		}
		if !opts.FreshSystemPagerLeaves {
			t.Fatalf("mode %q: expected FreshSystemPagerLeaves=true", mode)
		}
		wantRelaxedStream := strings.Contains(strings.ToLower(mode), "relaxed")
		if opts.FreshRelaxedStandaloneWALStream != wantRelaxedStream {
			t.Fatalf("mode %q: FreshRelaxedStandaloneWALStream=%v want %v", mode, opts.FreshRelaxedStandaloneWALStream, wantRelaxedStream)
		}
		if err := validateEngineDurability("column", opts); err == nil {
			t.Fatalf("expected column engine rejected with -durability %s", mode)
		}
		if err := validateEngineDurability("row", opts); err != nil {
			t.Fatalf("expected row engine valid with -durability %s: %v", mode, err)
		}
		if err := validateEngineDurability("document", opts); err != nil {
			t.Fatalf("expected document engine valid with -durability %s: %v", mode, err)
		}
	}

	// Verify -bench-tuning overrides including CompressionGoalOff.
	tuned, err := durabilityOptions("durable", dir, true)
	if err != nil {
		t.Fatalf("durabilityOptions(durable, benchTuning=true): %v", err)
	}
	if tuned.ValueLog.PointerThreshold != 1536 {
		t.Fatalf("benchTuning PointerThreshold=%d want 1536", tuned.ValueLog.PointerThreshold)
	}
	if tuned.ValueLog.Compression != treedb.ValueLogCompressionOff {
		t.Fatalf("benchTuning Compression=%v want ValueLogCompressionOff", tuned.ValueLog.Compression)
	}
	if tuned.ValueLog.CompressionGoal != treedb.CompressionGoalOff {
		t.Fatalf("benchTuning CompressionGoal=%v want CompressionGoalOff", tuned.ValueLog.CompressionGoal)
	}
	if tuned.LeafPageReadCacheEntries != -1 || tuned.MemtableShards != 1 || tuned.IndexOuterLeavesInValueLog {
		t.Fatalf("benchTuning unexpected storage overrides: cache=%d shards=%d outerLeaves=%v",
			tuned.LeafPageReadCacheEntries, tuned.MemtableShards, tuned.IndexOuterLeavesInValueLog)
	}

	// Invalid durability mode must fail closed without creating -dir on disk.
	nonExistentDir := filepath.Join(t.TempDir(), "must-not-be-created")
	if err := run([]string{"-dir", nonExistentDir, "-durability", "bogus"}); err == nil {
		t.Fatalf("expected error for invalid -durability")
	}
	if _, statErr := os.Stat(nonExistentDir); !os.IsNotExist(statErr) {
		t.Fatalf("expected invalid -durability not to touch disk, statErr=%v", statErr)
	}
}

func TestPGWireLegacyUnprofiledDirReturnsMigrationGuidance(t *testing.T) {
	for _, mode := range []string{"durable", "relaxed"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			// Create a DB then strip durability_profile from format.json to reproduce
			// a pre-unification database created by the legacy unprofiled path.
			legacyDB, err := treedb.Open(treedb.Options{Dir: dir, Durability: treedb.DurabilityDurable})
			if err != nil {
				t.Fatalf("legacy treedb.Open: %v", err)
			}
			if err := legacyDB.Close(); err != nil {
				t.Fatalf("legacy Close: %v", err)
			}
			stripped := false
			if err := filepath.Walk(dir, func(path string, info os.FileInfo, walkErr error) error {
				if walkErr != nil || info.IsDir() || info.Name() != "format.json" {
					return walkErr
				}
				raw, err := os.ReadFile(path)
				if err != nil {
					return err
				}
				// Remove "durability_profile" and "integrity_sha256" to emulate a legacy unprofiled format.json.
				lines := strings.Split(string(raw), "\n")
				kept := make([]string, 0, len(lines))
				for _, line := range lines {
					if strings.Contains(line, `"durability_profile"`) || strings.Contains(line, `"integrity_sha256"`) {
						continue
					}
					kept = append(kept, line)
				}
				cleaned := strings.Join(kept, "\n")
				cleaned = strings.ReplaceAll(cleaned, ",\n}", "\n}")
				if err := os.WriteFile(path, []byte(cleaned), info.Mode()); err != nil {
					return err
				}
				stripped = true
				return nil
			}); err != nil {
				t.Fatalf("strip durability_profile: %v", err)
			}
			if !stripped {
				t.Fatalf("did not find format.json under %s", dir)
			}

			opts, err := durabilityOptions(mode, dir, false)
			if err != nil {
				t.Fatalf("durabilityOptions: %v", err)
			}
			_, _, err = openPGWireStore(opts)
			if err == nil {
				t.Fatalf("expected migration error reopening legacy unprofiled %s dir", mode)
			}
			if !strings.Contains(err.Error(), "has no persisted durability_profile") || !strings.Contains(err.Error(), "fresh -dir") {
				t.Fatalf("expected actionable migration guidance, got: %v", err)
			}
		})
	}
}

type failingCloser struct {
	err    error
	closed bool
}

func (f *failingCloser) Close() error {
	f.closed = true
	return f.err
}

func TestPGWireRunPropagatesCloseErrors(t *testing.T) {
	srvErr := errors.New("injected srv close failure")
	mgrErr := errors.New("injected mgr close failure")
	storeErr := errors.New("injected store close failure")

	srv := &failingCloser{err: srvErr}
	mgr := &failingCloser{err: mgrErr}
	store := &failingCloser{err: storeErr}

	got := closePGWireStack(srv, mgr, store)
	if !srv.closed || !mgr.closed || !store.closed {
		t.Fatalf("expected all resources closed even on earlier errors: srv=%v mgr=%v store=%v", srv.closed, mgr.closed, store.closed)
	}
	if !errors.Is(got, srvErr) || !errors.Is(got, mgrErr) || !errors.Is(got, storeErr) {
		t.Fatalf("expected all close errors joined, got: %v", got)
	}

	// Verify single failing closer (store only) still propagates while srv & mgr succeed.
	srvOK := &failingCloser{}
	mgrOK := &failingCloser{}
	storeFail := &failingCloser{err: storeErr}
	got2 := closePGWireStack(srvOK, mgrOK, storeFail)
	if !errors.Is(got2, storeErr) {
		t.Fatalf("expected store close error propagated, got: %v", got2)
	}
}

func TestCommandWALDurableNativeOwnerCreateIndexAndReopen(t *testing.T) {
	dir := t.TempDir()
	opts, err := durabilityOptions("command-wal-durable", dir, true)
	if err != nil {
		t.Fatalf("durabilityOptions: %v", err)
	}

	mgr, owner, err := openPGWireStore(opts)
	if err != nil {
		t.Fatalf("openPGWireStore: %v", err)
	}
	db := tdbsql.OpenDB(mgr)

	if _, err := db.Exec(`CREATE TABLE items (id BIGINT NOT NULL PRIMARY KEY, bucket BIGINT NOT NULL, payload BYTEA NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.Exec(`CREATE INDEX idx_bucket ON items (bucket, id)`); err != nil {
		t.Fatalf("CREATE INDEX under ProfileCommandWALDurable: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO items (id, bucket, payload) VALUES (1, 1, $1), (2, 2, $2)`, []byte("aaa"), []byte("bbb")); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	if _, err := db.Exec(`UPDATE items SET payload = $2 WHERE id = $1`, int64(1), []byte("zzz")); err != nil {
		t.Fatalf("UPDATE: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}
	if err := closePGWireStack(nil, mgr, owner); err != nil {
		t.Fatalf("closePGWireStack: %v", err)
	}

	// Reopen and verify both index and durable UPDATE survived.
	mgr2, owner2, err := openPGWireStore(opts)
	if err != nil {
		t.Fatalf("reopen openPGWireStore: %v", err)
	}
	defer func() {
		if err := closePGWireStack(nil, mgr2, owner2); err != nil {
			t.Errorf("reopen closePGWireStack: %v", err)
		}
	}()
	db2 := tdbsql.OpenDB(mgr2)
	defer func() { _ = db2.Close() }()

	var gotPayload []byte
	if err := db2.QueryRow(`SELECT payload FROM items WHERE bucket = 1 AND id >= 0 AND id < 10 ORDER BY id`).Scan(&gotPayload); err != nil {
		t.Fatalf("reopen secondary SELECT: %v", err)
	}
	if string(gotPayload) != "zzz" {
		t.Fatalf("reopen payload=%q want zzz", string(gotPayload))
	}
}

func TestPGWireDurabilityMatrix_LargeValuesRowTxnsAndFastDDL(t *testing.T) {
	modes := []string{
		"durable",
		"command-wal-durable",
		"relaxed",
		"command-wal-relaxed",
		"fast",
		"no-wal-fast",
	}
	payload14K := "alpha_beacon " + strings.Repeat("a", 14*1024)
	payload64K := "beta_beacon " + strings.Repeat("b", 64*1024)
	payload256K := "gamma_beacon " + strings.Repeat("c", 256*1024)

	for _, mode := range modes {
		mode := mode
		t.Run(mode, func(t *testing.T) {
			engines := []string{"document", "row"}
			for _, eng := range engines {
				eng := eng
				t.Run(eng, func(t *testing.T) {
					dir := t.TempDir()
					opts, err := durabilityOptions(mode, dir, false)
					if err != nil {
						t.Fatalf("durabilityOptions: %v", err)
					}
					addr, stop := startTestPGWireServer(t, opts, eng, collections.DocumentFormatTemplateV1)
					cli := dialMinimalPG(t, addr)

					ddl := `CREATE TABLE docs (id TEXT PRIMARY KEY, body TEXT)`
					if eng == "column" {
						ddl = `CREATE TABLE docs (id TEXT, body TEXT)`
					}
					if _, err := cli.query(ddl); err != nil {
						cli.close()
						t.Fatalf("CREATE TABLE (%s/%s): %v", mode, eng, err)
					}
					// CREATE TEXT INDEX before inserting 256 KB payload (pre-W2-B native_text_ddl
					// backfill COW cap; incremental inserts of 14 KB / 64 KB / 256 KB test full
					// text-v2 maintenance + MATCH across all durability modes).
					if eng != "column" {
						if _, err := cli.query(`CREATE TEXT INDEX docs_fts ON docs (body)`); err != nil {
							cli.close()
							t.Fatalf("CREATE TEXT INDEX (%s/%s): %v", mode, eng, err)
						}
					}
					// Autocommit 14 KB (#430)
					if _, err := cli.query(fmt.Sprintf(`INSERT INTO docs (id, body) VALUES ('k14', '%s')`, payload14K)); err != nil {
						cli.close()
						t.Fatalf("autocommit INSERT 14KB (%s/%s): %v", mode, eng, err)
					}
					// Explicit BEGIN..COMMIT with 64 KB + 256 KB (#433 + #430)
					if _, err := cli.query(`BEGIN`); err != nil {
						cli.close()
						t.Fatalf("BEGIN: %v", err)
					}
					if _, err := cli.query(fmt.Sprintf(`INSERT INTO docs (id, body) VALUES ('k64', '%s')`, payload64K)); err != nil {
						cli.close()
						t.Fatalf("txn INSERT 64KB (%s/%s): %v", mode, eng, err)
					}
					if _, err := cli.query(fmt.Sprintf(`INSERT INTO docs (id, body) VALUES ('k256', '%s')`, payload256K)); err != nil {
						cli.close()
						t.Fatalf("txn INSERT 256KB (%s/%s): %v", mode, eng, err)
					}
					if _, err := cli.query(`COMMIT`); err != nil {
						cli.close()
						t.Fatalf("COMMIT (%s/%s): %v", mode, eng, err)
					}
					// Explicit BEGIN..ROLLBACK must not persist
					if _, err := cli.query(`BEGIN`); err != nil {
						cli.close()
						t.Fatalf("BEGIN rollback: %v", err)
					}
					if _, err := cli.query(`INSERT INTO docs (id, body) VALUES ('rolled_back', 'should not exist')`); err != nil {
						cli.close()
						t.Fatalf("INSERT rollback: %v", err)
					}
					if _, err := cli.query(`ROLLBACK`); err != nil {
						cli.close()
						t.Fatalf("ROLLBACK: %v", err)
					}

					// MATCH (document & row engines)
					if eng != "column" {
						mRows, err := cli.query(`SELECT id FROM docs WHERE MATCH(body, 'beta_beacon')`)
						if err != nil {
							cli.close()
							t.Fatalf("MATCH (%s/%s): %v", mode, eng, err)
						}
						if len(mRows) != 1 || mRows[0][0] != "k64" {
							cli.close()
							t.Fatalf("MATCH got=%v want [[k64]]", mRows)
						}
					}

					// Verify point reads before restart.
					rows, err := cli.query(`SELECT id, length(body) FROM docs ORDER BY id`)
					if err != nil {
						cli.close()
						t.Fatalf("SELECT: %v", err)
					}
					if len(rows) != 3 {
						cli.close()
						t.Fatalf("expected 3 committed rows, got %d (%v)", len(rows), rows)
					}
					cli.close()

					// Clean shutdown and reopen verification.
					if err := stop(); err != nil {
						t.Fatalf("clean stop (%s/%s): %v", mode, eng, err)
					}
					addr2, _ := startTestPGWireServer(t, opts, eng, collections.DocumentFormatTemplateV1)
					cli2 := dialMinimalPG(t, addr2)
					defer cli2.close()

					rows2, err := cli2.query(`SELECT id, body FROM docs WHERE id = 'k256'`)
					if err != nil {
						t.Fatalf("reopen SELECT k256 (%s/%s): %v", mode, eng, err)
					}
					if len(rows2) != 1 || rows2[0][1] != payload256K {
						t.Fatalf("reopen k256 mismatch: len=%d", len(rows2))
					}
					if eng != "column" {
						mRows2, err := cli2.query(`SELECT id FROM docs WHERE MATCH(body, 'alpha_beacon')`)
						if err != nil {
							t.Fatalf("reopen MATCH (%s/%s): %v", mode, eng, err)
						}
						if len(mRows2) != 1 || mRows2[0][0] != "k14" {
							t.Fatalf("reopen MATCH got=%v want [[k14]]", mRows2)
						}
					}
				})
			}
		})
	}
}

func TestPGWireDurableUncheckpointedCrashReopen(t *testing.T) {
	liveDir := t.TempDir()
	opts, err := durabilityOptions("durable", liveDir, false)
	if err != nil {
		t.Fatalf("durabilityOptions: %v", err)
	}
	// Disable background checkpoint so the committed state sits strictly in the
	// uncheckpointed Command WAL before we snapshot the directory.
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1

	addr, _ := startTestPGWireServer(t, opts, "row", collections.DocumentFormatTemplateV1)
	cli := dialMinimalPG(t, addr)
	defer cli.close()

	payload14K := "crash_alpha " + strings.Repeat("x", 14*1024)
	payload64K := "crash_beta " + strings.Repeat("y", 64*1024)

	if _, err := cli.query(`CREATE TABLE crash_docs (id TEXT PRIMARY KEY, body TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := cli.query(`CREATE TEXT INDEX crash_fts ON crash_docs (body)`); err != nil {
		t.Fatalf("CREATE TEXT INDEX: %v", err)
	}
	if _, err := cli.query(`BEGIN`); err != nil {
		t.Fatalf("BEGIN: %v", err)
	}
	if _, err := cli.query(fmt.Sprintf(`INSERT INTO crash_docs (id, body) VALUES ('c14', '%s')`, payload14K)); err != nil {
		t.Fatalf("INSERT 14KB: %v", err)
	}
	if _, err := cli.query(fmt.Sprintf(`INSERT INTO crash_docs (id, body) VALUES ('c64', '%s')`, payload64K)); err != nil {
		t.Fatalf("INSERT 64KB: %v", err)
	}
	if _, err := cli.query(`COMMIT`); err != nil {
		t.Fatalf("COMMIT: %v", err)
	}

	// Snapshot the live DB directory IMMEDIATELY after TCP COMMIT ACK, BEFORE
	// Close() or Checkpoint(), simulating abrupt SIGKILL power loss.
	crashCopyDir := t.TempDir()
	copyDirTreeForCrashTest(t, liveDir, crashCopyDir)

	// Open a fresh server on the abrupt-crash copy and verify 100% durability.
	crashOpts, err := durabilityOptions("durable", crashCopyDir, false)
	if err != nil {
		t.Fatalf("durabilityOptions(crashCopy): %v", err)
	}
	crashAddr, _ := startTestPGWireServer(t, crashOpts, "row", collections.DocumentFormatTemplateV1)
	crashCli := dialMinimalPG(t, crashAddr)
	defer crashCli.close()

	rows14, err := crashCli.query(`SELECT body FROM crash_docs WHERE id = 'c14'`)
	if err != nil || len(rows14) != 1 || rows14[0][0] != payload14K {
		t.Fatalf("crash-reopen c14 failed: err=%v len=%d", err, len(rows14))
	}
	rows64, err := crashCli.query(`SELECT body FROM crash_docs WHERE id = 'c64'`)
	if err != nil || len(rows64) != 1 || rows64[0][0] != payload64K {
		t.Fatalf("crash-reopen c64 failed: err=%v len=%d", err, len(rows64))
	}
	matchRows, err := crashCli.query(`SELECT id FROM crash_docs WHERE MATCH(body, 'crash_beta')`)
	if err != nil || len(matchRows) != 1 || matchRows[0][0] != "c64" {
		t.Fatalf("crash-reopen MATCH failed: err=%v rows=%v", err, matchRows)
	}
}

func isOptimisticPGConflict(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "concurrent modification") ||
		strings.Contains(msg, "40001") ||
		strings.Contains(msg, "write conflict")
}

func TestPGWireConcurrentSessionStateFuzz(t *testing.T) {
	dir := t.TempDir()
	opts, err := durabilityOptions("durable", dir, false)
	if err != nil {
		t.Fatalf("durabilityOptions: %v", err)
	}
	addr, _ := startTestPGWireServer(t, opts, "row", collections.DocumentFormatTemplateV1)

	setupCli := dialMinimalPG(t, addr)
	if _, err := setupCli.query(`CREATE TABLE kv (id TEXT PRIMARY KEY, body TEXT)`); err != nil {
		setupCli.close()
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := setupCli.query(`CREATE TEXT INDEX kv_fts ON kv (body)`); err != nil {
		setupCli.close()
		t.Fatalf("CREATE TEXT INDEX: %v", err)
	}
	setupCli.close()

	const numClients = 4
	const opsPerClient = 18
	expected := make([]map[string]string, numClients)
	errCh := make(chan error, numClients)
	var wg sync.WaitGroup

	for cid := 0; cid < numClients; cid++ {
		expected[cid] = make(map[string]string)
		wg.Add(1)
		go func(clientID int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(20260450 + clientID)))
			cli := dialMinimalPG(t, addr)
			defer cli.close()

			sizes := []int{100, 1024, 16 * 1024, 64 * 1024}
			for op := 0; op < opsPerClient; op++ {
				key := fmt.Sprintf("c%d_k%d", clientID, rng.Intn(6))
				sz := sizes[rng.Intn(len(sizes))]
				token := fmt.Sprintf("tok_c%d_%d", clientID, op)
				val := token + " " + strings.Repeat("z", sz)

				switch rng.Intn(4) {
				case 0: // autocommit upsert
					var qErr error
					if _, exists := expected[clientID][key]; exists {
						_, qErr = cli.query(fmt.Sprintf(`UPDATE kv SET body = '%s' WHERE id = '%s'`, val, key))
					} else {
						_, qErr = cli.query(fmt.Sprintf(`INSERT INTO kv (id, body) VALUES ('%s', '%s')`, key, val))
					}
					if qErr != nil {
						if isOptimisticPGConflict(qErr) {
							continue
						}
						errCh <- fmt.Errorf("client %d op %d autocommit upsert: %w", clientID, op, qErr)
						return
					}
					expected[clientID][key] = val
				case 1: // explicit txn COMMIT
					if _, err := cli.query(`BEGIN`); err != nil {
						errCh <- fmt.Errorf("client %d op %d BEGIN: %w", clientID, op, err)
						return
					}
					var qErr error
					if _, exists := expected[clientID][key]; exists {
						_, qErr = cli.query(fmt.Sprintf(`UPDATE kv SET body = '%s' WHERE id = '%s'`, val, key))
					} else {
						_, qErr = cli.query(fmt.Sprintf(`INSERT INTO kv (id, body) VALUES ('%s', '%s')`, key, val))
					}
					if qErr != nil {
						_, _ = cli.query(`ROLLBACK`)
						if isOptimisticPGConflict(qErr) {
							continue
						}
						errCh <- fmt.Errorf("client %d op %d txn upsert: %w", clientID, op, qErr)
						return
					}
					if _, err := cli.query(`COMMIT`); err != nil {
						_, _ = cli.query(`ROLLBACK`)
						if isOptimisticPGConflict(err) {
							continue
						}
						errCh <- fmt.Errorf("client %d op %d COMMIT: %w", clientID, op, err)
						return
					}
					expected[clientID][key] = val
				case 2: // explicit txn ROLLBACK
					if _, err := cli.query(`BEGIN`); err != nil {
						errCh <- fmt.Errorf("client %d op %d BEGIN rb: %w", clientID, op, err)
						return
					}
					rbKey := fmt.Sprintf("rb_c%d_%d", clientID, op)
					_, _ = cli.query(fmt.Sprintf(`INSERT INTO kv (id, body) VALUES ('%s', 'rolledback')`, rbKey))
					if _, err := cli.query(`ROLLBACK`); err != nil {
						errCh <- fmt.Errorf("client %d op %d ROLLBACK: %w", clientID, op, err)
						return
					}
				case 3: // delete if present, else SELECT/MATCH
					if _, exists := expected[clientID][key]; exists {
						if _, err := cli.query(fmt.Sprintf(`DELETE FROM kv WHERE id = '%s'`, key)); err != nil {
							if isOptimisticPGConflict(err) {
								continue
							}
							errCh <- fmt.Errorf("client %d op %d DELETE: %w", clientID, op, err)
							return
						}
						delete(expected[clientID], key)
					} else {
						if _, err := cli.query(`SELECT id FROM kv WHERE MATCH(body, 'tok_c0_0')`); err != nil {
							errCh <- fmt.Errorf("client %d op %d MATCH: %w", clientID, op, err)
							return
						}
					}
				}
			}
		}(cid)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// Verify final committed state matches model across all 4 clients.
	checkCli := dialMinimalPG(t, addr)
	defer checkCli.close()
	rows, err := checkCli.query(`SELECT id, body FROM kv`)
	if err != nil {
		t.Fatalf("final SELECT: %v", err)
	}
	gotModel := make(map[string]string, len(rows))
	for _, r := range rows {
		gotModel[r[0]] = r[1]
	}
	wantTotal := 0
	for cid := 0; cid < numClients; cid++ {
		for k, wantV := range expected[cid] {
			wantTotal++
			gotV, ok := gotModel[k]
			if !ok {
				t.Fatalf("missing committed key %q", k)
			}
			if gotV != wantV {
				t.Fatalf("key %q value mismatch: got len=%d want len=%d", k, len(gotV), len(wantV))
			}
		}
	}
	if len(gotModel) != wantTotal {
		t.Fatalf("total committed rows got=%d want=%d", len(gotModel), wantTotal)
	}
}

func BenchmarkPGWireDurabilityProfiles(b *testing.B) {
	profiles := []struct {
		name        string
		mode        string
		benchTuning bool
	}{
		{"durable_default", "durable", false},
		{"durable_bench_tuning", "durable", true},
		{"relaxed_default", "relaxed", false},
		{"fast_default", "fast", false},
		{"fast_bench_tuning", "fast", true},
	}
	payload1K := strings.Repeat("a", 1024)
	payload16K := strings.Repeat("b", 16*1024)

	for _, pf := range profiles {
		b.Run(pf.name, func(b *testing.B) {
			dir := b.TempDir()
			opts, err := durabilityOptions(pf.mode, dir, pf.benchTuning)
			if err != nil {
				b.Fatalf("durabilityOptions: %v", err)
			}
			addr, _ := startTestPGWireServer(b, opts, "row", collections.DocumentFormatTemplateV1)
			cli := dialMinimalPG(b, addr)
			defer cli.close()

			if _, err := cli.query(`CREATE TABLE bench_kv (id TEXT PRIMARY KEY, body TEXT)`); err != nil {
				b.Fatalf("CREATE TABLE: %v", err)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				payload := payload1K
				if i%4 == 0 {
					payload = payload16K
				}
				key := fmt.Sprintf("bk-%07d", i)
				if _, err := cli.query(fmt.Sprintf(`INSERT INTO bench_kv (id, body) VALUES ('%s', '%s')`, key, payload)); err != nil {
					b.Fatalf("INSERT: %v", err)
				}
				rows, err := cli.query(fmt.Sprintf(`SELECT id FROM bench_kv WHERE id = '%s'`, key))
				if err != nil || len(rows) != 1 {
					b.Fatalf("SELECT: err=%v len=%d", err, len(rows))
				}
			}
		})
	}
}

func TestPGWireMaxWALBytesFlagAndDefault(t *testing.T) {
	for _, mode := range []string{"durable", "relaxed", "fast"} {
		opts, err := durabilityOptions(mode, t.TempDir(), false)
		if err != nil {
			t.Fatalf("durabilityOptions(%s): %v", mode, err)
		}
		if opts.MaxWALBytes != defaultPGWireMaxWALBytes {
			t.Fatalf("durabilityOptions(%s).MaxWALBytes=%d want %d", mode, opts.MaxWALBytes, defaultPGWireMaxWALBytes)
		}
	}

	cases := []struct {
		name string
		args []string
		want int64
	}{
		{name: "default_128MiB", args: []string{"-dir", t.TempDir()}, want: 128 << 20},
		{name: "custom_64MiB", args: []string{"-dir", t.TempDir(), "-max-wal-bytes", "67108864"}, want: 64 << 20},
		{name: "engine_default_zero", args: []string{"-dir", t.TempDir(), "-max-wal-bytes", "0"}, want: 0},
		{name: "disabled_negative", args: []string{"-dir", t.TempDir(), "-max-wal-bytes", "-1"}, want: -1},
		{name: "fast_passthrough", args: []string{"-dir", t.TempDir(), "-durability", "fast", "-max-wal-bytes", "33554432"}, want: 32 << 20},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := parsePGWireArgs(tc.args)
			if err != nil {
				t.Fatalf("parsePGWireArgs(%v): %v", tc.args, err)
			}
			if cfg.storeOpts.MaxWALBytes != tc.want {
				t.Fatalf("MaxWALBytes=%d want %d", cfg.storeOpts.MaxWALBytes, tc.want)
			}
		})
	}
}

func TestPGWireMaxCOWGenBytesFlagAndDefault(t *testing.T) {
	standaloneGen := treedb.StandaloneCOWMemtableLimits().MaxGenerationBytes
	for _, mode := range []string{"durable", "relaxed", "fast"} {
		for _, bench := range []bool{false, true} {
			opts, err := durabilityOptions(mode, t.TempDir(), bench)
			if err != nil {
				t.Fatalf("durabilityOptions(%s, bench=%v): %v", mode, bench, err)
			}
			if opts.COWMemtableLimits.MaxGenerationBytes != defaultPGWireMaxCOWGenBytes {
				t.Fatalf("durabilityOptions(%s, bench=%v).MaxGenerationBytes=%d want %d",
					mode, bench, opts.COWMemtableLimits.MaxGenerationBytes, defaultPGWireMaxCOWGenBytes)
			}
		}
	}

	cases := []struct {
		name    string
		args    []string
		want    uint64
		wantErr bool
	}{
		{name: "default_128MiB", args: []string{"-dir", t.TempDir()}, want: 128 << 20},
		{name: "custom_64MiB", args: []string{"-dir", t.TempDir(), "-max-cow-gen-bytes", "67108864"}, want: 64 << 20},
		{name: "standalone_default_zero", args: []string{"-dir", t.TempDir(), "-max-cow-gen-bytes", "0"}, want: standaloneGen},
		{name: "fast_passthrough", args: []string{"-dir", t.TempDir(), "-durability", "fast", "-max-cow-gen-bytes", "134217728"}, want: 128 << 20},
		{name: "invalid_exceeds_max_total", args: []string{"-dir", t.TempDir(), "-max-cow-gen-bytes", "1099511627776"}, wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := parsePGWireArgs(tc.args)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error for args=%v, got nil", tc.args)
				}
				return
			}
			if err != nil {
				t.Fatalf("parsePGWireArgs(%v): %v", tc.args, err)
			}
			if cfg.storeOpts.COWMemtableLimits.MaxGenerationBytes != tc.want {
				t.Fatalf("MaxGenerationBytes=%d want %d", cfg.storeOpts.COWMemtableLimits.MaxGenerationBytes, tc.want)
			}
		})
	}
}

func TestPGWireCopyFromAndMaxMemoryFlags(t *testing.T) {
	// 1. Default flags fail closed: AllowCopyFromFile=false, empty roots, MaxMemoryBytes=0.
	defCfg, err := parsePGWireArgs([]string{"-dir", t.TempDir()})
	if err != nil {
		t.Fatalf("parsePGWireArgs(default): %v", err)
	}
	if defCfg.allowCopyFromFile {
		t.Fatalf("expected default allowCopyFromFile=false")
	}
	if len(defCfg.copyFromRoots) != 0 {
		t.Fatalf("expected default copyFromRoots empty, got %v", defCfg.copyFromRoots)
	}
	if defCfg.maxMemoryBytes != 0 {
		t.Fatalf("expected default maxMemoryBytes=0, got %d", defCfg.maxMemoryBytes)
	}
	defSrv := defCfg.serverConfig()
	if defSrv.AllowCopyFromFile || len(defSrv.CopyFromRoots) != 0 || defSrv.MaxMemoryBytes != 0 {
		t.Fatalf("unexpected default serverConfig: %+v", defSrv)
	}

	// 2. Valid flag values parse and propagate into pgwire.Config.
	cfg, err := parsePGWireArgs([]string{
		"-dir", t.TempDir(),
		"-allow-copy-from-file",
		"-copy-from-roots", " /data/a , /data/b ",
		"-max-memory-bytes", "268435456",
	})
	if err != nil {
		t.Fatalf("parsePGWireArgs(valid): %v", err)
	}
	if !cfg.allowCopyFromFile {
		t.Fatalf("expected allowCopyFromFile=true")
	}
	if len(cfg.copyFromRoots) != 2 || cfg.copyFromRoots[0] != "/data/a" || cfg.copyFromRoots[1] != "/data/b" {
		t.Fatalf("copyFromRoots=%v want [/data/a /data/b]", cfg.copyFromRoots)
	}
	if cfg.maxMemoryBytes != 268435456 {
		t.Fatalf("maxMemoryBytes=%d want 268435456", cfg.maxMemoryBytes)
	}
	srvCfg := cfg.serverConfig()
	if !srvCfg.AllowCopyFromFile || len(srvCfg.CopyFromRoots) != 2 || srvCfg.MaxMemoryBytes != 268435456 {
		t.Fatalf("unexpected serverConfig: %+v", srvCfg)
	}

	// 3. Malformed non-empty -copy-from-roots that parses to 0 entries MUST fail closed.
	for _, badRoots := range []string{" , ", ",", "   ", ",,, "} {
		t.Run("bad_roots_"+fmt.Sprintf("%q", badRoots), func(t *testing.T) {
			if _, err := parsePGWireArgs([]string{
				"-dir", t.TempDir(),
				"-allow-copy-from-file",
				"-copy-from-roots", badRoots,
			}); err == nil {
				t.Fatalf("expected error for malformed -copy-from-roots %q, got nil", badRoots)
			}
		})
	}

	// 4. Negative -max-memory-bytes MUST fail closed.
	for _, badMem := range []string{"-1", "-4096"} {
		t.Run("bad_max_mem_"+badMem, func(t *testing.T) {
			if _, err := parsePGWireArgs([]string{
				"-dir", t.TempDir(),
				"-max-memory-bytes", badMem,
			}); err == nil {
				t.Fatalf("expected error for negative -max-memory-bytes %s, got nil", badMem)
			}
		})
	}
}

func TestPGWireLiveCopyFromFileAndMaxMemoryBytes(t *testing.T) {
	baseDir := t.TempDir()
	allowedDir := filepath.Join(baseDir, "allowed")
	outsideDir := filepath.Join(baseDir, "outside")
	if err := os.MkdirAll(allowedDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(outsideDir, 0o755); err != nil {
		t.Fatal(err)
	}
	allowedFile := filepath.Join(allowedDir, "ok.ndjson")
	outsideFile := filepath.Join(outsideDir, "secret.ndjson")
	if err := os.WriteFile(allowedFile, []byte(`{"id":1,"name":"alice"}`+"\n"+`{"id":2,"name":"bob"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(outsideFile, []byte(`{"id":99,"name":"secret"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// 1. Default CLI flags keep COPY FROM file fail-closed (SQLSTATE 42501).
	closedCfg, err := parsePGWireArgs([]string{"-dir", t.TempDir(), "-default-engine", "row"})
	if err != nil {
		t.Fatalf("parsePGWireArgs(closed): %v", err)
	}
	closedAddr, _ := startTestPGWireServerWithConfig(t, closedCfg.storeOpts, closedCfg.serverConfig())
	closedCli := dialMinimalPG(t, closedAddr)
	defer closedCli.close()
	if _, err := closedCli.query(`CREATE TABLE items (id INT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE (closed): %v", err)
	}
	if _, err := closedCli.query(fmt.Sprintf(`COPY items FROM '%s' (FORMAT ndjson)`, allowedFile)); err == nil || !strings.Contains(err.Error(), "C=42501") {
		t.Fatalf("expected SQLSTATE 42501 when -allow-copy-from-file is false, got: %v", err)
	}

	// 2. Enabled CLI flags enforce -copy-from-roots and propagate -max-memory-bytes.
	const wantMem int64 = 128 << 20
	openCfg, err := parsePGWireArgs([]string{
		"-dir", t.TempDir(),
		"-default-engine", "row",
		"-allow-copy-from-file",
		"-copy-from-roots", allowedDir,
		"-max-memory-bytes", fmt.Sprintf("%d", wantMem),
	})
	if err != nil {
		t.Fatalf("parsePGWireArgs(open): %v", err)
	}
	openAddr, _ := startTestPGWireServerWithConfig(t, openCfg.storeOpts, openCfg.serverConfig())
	openCli := dialMinimalPG(t, openAddr)
	defer openCli.close()

	memRows, err := openCli.query(`SELECT current_setting('max_memory_bytes')`)
	if err != nil {
		t.Fatalf("SELECT current_setting('max_memory_bytes'): %v", err)
	}
	if len(memRows) != 1 || len(memRows[0]) != 1 || memRows[0][0] != fmt.Sprintf("%d", wantMem) {
		t.Fatalf("current_setting('max_memory_bytes')=%v want [[%d]]", memRows, wantMem)
	}

	if _, err := openCli.query(`CREATE TABLE items (id INT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE (open): %v", err)
	}
	if _, err := openCli.query(fmt.Sprintf(`COPY items FROM '%s' (FORMAT ndjson)`, allowedFile)); err != nil {
		t.Fatalf("allowed COPY FROM failed: %v", err)
	}
	cntRows, err := openCli.query(`SELECT COUNT(*) FROM items`)
	if err != nil || len(cntRows) != 1 || cntRows[0][0] != "2" {
		t.Fatalf("COUNT(*) after allowed COPY: rows=%v err=%v", cntRows, err)
	}

	// Outside root and ../ traversal must fail with SQLSTATE 42501.
	if _, err := openCli.query(fmt.Sprintf(`COPY items FROM '%s' (FORMAT ndjson)`, outsideFile)); err == nil || !strings.Contains(err.Error(), "C=42501") {
		t.Fatalf("expected SQLSTATE 42501 for outside file, got: %v", err)
	}
	traversal := allowedDir + string(filepath.Separator) + ".." + string(filepath.Separator) + "outside" + string(filepath.Separator) + "secret.ndjson"
	if _, err := openCli.query(fmt.Sprintf(`COPY items FROM '%s' (FORMAT ndjson)`, traversal)); err == nil || !strings.Contains(err.Error(), "C=42501") {
		t.Fatalf("expected SQLSTATE 42501 for ../ traversal, got: %v", err)
	}

	// 3. -default-engine column with default -storage-backend=auto and -allow-copy-from-file supports CREATE TABLE + COPY ... (COMPACT true).
	colCfg, err := parsePGWireArgs([]string{
		"-dir", t.TempDir(),
		"-durability", "durable",
		"-default-engine", "column",
		"-allow-copy-from-file",
		"-copy-from-roots", allowedDir,
	})
	if err != nil {
		t.Fatalf("parsePGWireArgs(column): %v", err)
	}
	colAddr, _ := startTestPGWireServerWithBackend(t, colCfg.storageBackend, colCfg.storeOpts, colCfg.serverConfig())
	colCli := dialMinimalPG(t, colAddr)
	defer colCli.close()
	if _, err := colCli.query(`CREATE TABLE col_items (id BIGINT NOT NULL, name TEXT NOT NULL) ORDER BY (id)`); err != nil {
		t.Fatalf("CREATE TABLE (column): %v", err)
	}
	if _, err := colCli.query(fmt.Sprintf(`COPY col_items FROM '%s' (FORMAT ndjson, COMPACT true)`, allowedFile)); err != nil {
		t.Fatalf("COPY col_items COMPACT true failed: %v", err)
	}
	colRows, err := colCli.query(`SELECT COUNT(*) FROM col_items`)
	if err != nil || len(colRows) != 1 || colRows[0][0] != "2" {
		t.Fatalf("COUNT(*) after column COPY: rows=%v err=%v", colRows, err)
	}
}

func TestPGWireVerifyColumnAssetsOnOpenFlagAndDefault(t *testing.T) {
	cases := []struct {
		name      string
		args      []string
		wantDefer bool
	}{
		{
			name:      "default_defers_open_checksum_verify",
			args:      []string{"-dir", t.TempDir()},
			wantDefer: true,
		},
		{
			name:      "verify_on_open_flag_true",
			args:      []string{"-dir", t.TempDir(), "-verify-column-assets-on-open=true"},
			wantDefer: false,
		},
		{
			name:      "verify_on_open_flag_bare",
			args:      []string{"-dir", t.TempDir(), "-verify-column-assets-on-open"},
			wantDefer: false,
		},
		{
			name:      "verify_on_open_flag_false",
			args:      []string{"-dir", t.TempDir(), "-verify-column-assets-on-open=false"},
			wantDefer: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := parsePGWireArgs(tc.args)
			if err != nil {
				t.Fatalf("parsePGWireArgs(%v): %v", tc.args, err)
			}
			if cfg.storeOpts.DeferColumnAssetOpenChecksumVerify != tc.wantDefer {
				t.Fatalf("DeferColumnAssetOpenChecksumVerify=%v want %v", cfg.storeOpts.DeferColumnAssetOpenChecksumVerify, tc.wantDefer)
			}
		})
	}
}

func TestPGWireDefaultEngineColumnAndHybridPreserveColumnSchemas(t *testing.T) {
	for _, eng := range []string{"column", "hybrid"} {
		eng := eng
		t.Run(eng, func(t *testing.T) {
			cfg, err := parsePGWireArgs([]string{
				"-dir", t.TempDir(),
				"-durability", "durable",
				"-default-engine", eng,
			})
			if err != nil {
				t.Fatalf("parsePGWireArgs(%s): %v", eng, err)
			}
			if cfg.storageBackend != "auto" {
				t.Fatalf("expected default storageBackend=auto for -default-engine=%s, got %q", eng, cfg.storageBackend)
			}
			addr, _ := startTestPGWireServerWithBackend(t, cfg.storageBackend, cfg.storeOpts, cfg.serverConfig())
			cli := dialMinimalPG(t, addr)
			defer cli.close()

			// Existing column/hybrid schemas with DOUBLE PRECISION must continue to work without extra flags.
			if _, err := cli.query(`CREATE TABLE metrics (id BIGINT NOT NULL, score DOUBLE PRECISION) ORDER BY (id)`); err != nil {
				t.Fatalf("CREATE TABLE metrics (%s): %v", eng, err)
			}
			if _, err := cli.query(`INSERT INTO metrics (id, score) VALUES (1, 3.5)`); err != nil {
				t.Fatalf("INSERT metrics (%s): %v", eng, err)
			}
			rows, err := cli.query(`SELECT id, score FROM metrics`)
			if err != nil {
				t.Fatalf("SELECT metrics (%s): %v", eng, err)
			}
			if len(rows) != 1 || len(rows[0]) != 2 || rows[0][0] != "1" {
				t.Fatalf("SELECT metrics (%s) = %v, want [[1 3.5]]", eng, rows)
			}
		})
	}

	// Verify restarting against a populated TemplateV1 hybrid data directory succeeds cleanly.
	t.Run("hybrid_template_v1_restart", func(t *testing.T) {
		dir := t.TempDir()
		args := []string{
			"-dir", dir,
			"-durability", "durable",
			"-format", "template-v1",
			"-default-engine", "hybrid",
		}
		cfg1, err := parsePGWireArgs(args)
		if err != nil {
			t.Fatalf("parsePGWireArgs(first): %v", err)
		}
		addr1, stop1 := startTestPGWireServerWithBackend(t, cfg1.storageBackend, cfg1.storeOpts, cfg1.serverConfig())
		cli1 := dialMinimalPG(t, addr1)
		if _, err := cli1.query(`CREATE TABLE events (id BIGINT NOT NULL, score DOUBLE PRECISION, note TEXT) ORDER BY (id)`); err != nil {
			cli1.close()
			t.Fatalf("CREATE TABLE events: %v", err)
		}
		if _, err := cli1.query(`INSERT INTO events (id, score, note) VALUES (7, 9.25, 'hello')`); err != nil {
			cli1.close()
			t.Fatalf("INSERT events: %v", err)
		}
		cli1.close()
		if err := stop1(); err != nil {
			t.Fatalf("stop first server: %v", err)
		}

		cfg2, err := parsePGWireArgs(args)
		if err != nil {
			t.Fatalf("parsePGWireArgs(restart): %v", err)
		}
		addr2, _ := startTestPGWireServerWithBackend(t, cfg2.storageBackend, cfg2.storeOpts, cfg2.serverConfig())
		cli2 := dialMinimalPG(t, addr2)
		defer cli2.close()
		rows, err := cli2.query(`SELECT id, score, note FROM events`)
		if err != nil {
			t.Fatalf("SELECT events after restart: %v", err)
		}
		if len(rows) != 1 || len(rows[0]) != 3 || rows[0][0] != "7" || rows[0][2] != "hello" {
			t.Fatalf("SELECT events after restart = %v, want [[7 9.25 hello]]", rows)
		}
	})

	// Switching a populated legacy column/hybrid directory to -storage-backend=native
	// must surface an actionable startup hint pointing back to auto/backend-only.
	t.Run("native_preflight_rejection_hints_previous_backend", func(t *testing.T) {
		dir := t.TempDir()
		autoCfg, err := parsePGWireArgs([]string{
			"-dir", dir,
			"-durability", "durable",
			"-default-engine", "column",
		})
		if err != nil {
			t.Fatalf("parsePGWireArgs(auto): %v", err)
		}
		addr, stop := startTestPGWireServerWithBackend(t, autoCfg.storageBackend, autoCfg.storeOpts, autoCfg.serverConfig())
		cli := dialMinimalPG(t, addr)
		if _, err := cli.query(`CREATE TABLE metrics_dbl (id BIGINT NOT NULL, score DOUBLE PRECISION) ORDER BY (id)`); err != nil {
			cli.close()
			t.Fatalf("CREATE TABLE metrics_dbl: %v", err)
		}
		cli.close()
		if err := stop(); err != nil {
			t.Fatalf("stop auto server: %v", err)
		}

		nativeCfg, err := parsePGWireArgs([]string{
			"-dir", dir,
			"-durability", "durable",
			"-default-engine", "column",
			"-storage-backend", "native",
		})
		if err != nil {
			t.Fatalf("parsePGWireArgs(native): %v", err)
		}
		mgr, owner, err := openPGWireStoreForMode(nativeCfg.defaultEngine, nativeCfg.storageBackend, nativeCfg.storeOpts)
		if err == nil {
			_ = closePGWireStack(nil, mgr, owner)
			t.Fatalf("expected native catalog preflight to reject DOUBLE PRECISION column table")
		}
		if !strings.Contains(err.Error(), "-storage-backend=auto") || !strings.Contains(err.Error(), "-storage-backend=backend-only") {
			t.Fatalf("expected startup hint for -storage-backend=auto / backend-only, got: %v", err)
		}
	})
}

func TestPGWireStorageBackendNativeSupportsCreateTextIndexWithColumnAndHybridDefault(t *testing.T) {
	for _, eng := range []string{"column", "hybrid"} {
		eng := eng
		t.Run(eng, func(t *testing.T) {
			cfg, err := parsePGWireArgs([]string{
				"-dir", t.TempDir(),
				"-durability", "durable",
				"-default-engine", eng,
				"-storage-backend", "native",
			})
			if err != nil {
				t.Fatalf("parsePGWireArgs(%s, native): %v", eng, err)
			}
			if cfg.storageBackend != "native" {
				t.Fatalf("expected storageBackend=native for -default-engine=%s, got %q", eng, cfg.storageBackend)
			}
			addr, _ := startTestPGWireServerWithBackend(t, cfg.storageBackend, cfg.storeOpts, cfg.serverConfig())
			cli := dialMinimalPG(t, addr)
			defer cli.close()

			if _, err := cli.query(`CREATE TABLE docs (id TEXT, body TEXT) ENGINE = document`); err != nil {
				t.Fatalf("CREATE TABLE docs (%s): %v", eng, err)
			}
			if _, err := cli.query(`CREATE TEXT INDEX docs_fts ON docs (body)`); err != nil {
				t.Fatalf("CREATE TEXT INDEX on explicit ENGINE = document table with -default-engine=%s -storage-backend=native failed: %v", eng, err)
			}
			if _, err := cli.query(`INSERT INTO docs (id, body) VALUES ('d1', 'searchable needle token')`); err != nil {
				t.Fatalf("INSERT docs (%s): %v", eng, err)
			}
			rows, err := cli.query(`SELECT id FROM docs WHERE MATCH(body, 'needle')`)
			if err != nil {
				t.Fatalf("MATCH query (%s): %v", eng, err)
			}
			if len(rows) != 1 || len(rows[0]) != 1 || rows[0][0] != "d1" {
				t.Fatalf("MATCH rows (%s) = %v, want [[d1]]", eng, rows)
			}
		})
	}
}

func TestPGWireStorageBackendSelection(t *testing.T) {
	if _, err := parsePGWireArgs([]string{"-storage-backend", "bogus"}); err == nil {
		t.Fatalf("expected invalid -storage-backend to fail")
	}

	// 0. Omitted -default-engine defaults to "auto" and explicit "auto" is accepted.
	autoDefaultCfg, err := parsePGWireArgs([]string{"-dir", t.TempDir()})
	if err != nil {
		t.Fatalf("parsePGWireArgs(default): %v", err)
	}
	if autoDefaultCfg.defaultEngine != "auto" {
		t.Fatalf("expected default -default-engine=auto, got %q", autoDefaultCfg.defaultEngine)
	}
	autoExplicitCfg, err := parsePGWireArgs([]string{"-dir", t.TempDir(), "-default-engine", "auto"})
	if err != nil {
		t.Fatalf("parsePGWireArgs(auto): %v", err)
	}
	if autoExplicitCfg.defaultEngine != "auto" {
		t.Fatalf("expected explicit -default-engine=auto, got %q", autoExplicitCfg.defaultEngine)
	}

	// 1. Default -storage-backend=auto selects native for document/row and backend-only for column/hybrid.
	docCfg, err := parsePGWireArgs([]string{"-dir", t.TempDir(), "-durability", "durable", "-default-engine", "document"})
	if err != nil {
		t.Fatalf("parsePGWireArgs(document): %v", err)
	}
	docMgr, docOwner, err := openPGWireStoreForMode(docCfg.defaultEngine, docCfg.storageBackend, docCfg.storeOpts)
	if err != nil {
		t.Fatalf("openPGWireStoreForMode(document, auto): %v", err)
	}
	if !docMgr.UsesNativeCommandWALApply() {
		_ = closePGWireStack(nil, docMgr, docOwner)
		t.Fatalf("expected native semantic backend for document/auto")
	}
	if err := closePGWireStack(nil, docMgr, docOwner); err != nil {
		t.Fatalf("close document stack: %v", err)
	}

	colAutoCfg, err := parsePGWireArgs([]string{"-dir", t.TempDir(), "-durability", "durable", "-default-engine", "column"})
	if err != nil {
		t.Fatalf("parsePGWireArgs(column, auto): %v", err)
	}
	colAutoMgr, colAutoOwner, err := openPGWireStoreForMode(colAutoCfg.defaultEngine, colAutoCfg.storageBackend, colAutoCfg.storeOpts)
	if err != nil {
		t.Fatalf("openPGWireStoreForMode(column, auto): %v", err)
	}
	if colAutoMgr.UsesNativeCommandWALApply() {
		_ = closePGWireStack(nil, colAutoMgr, colAutoOwner)
		t.Fatalf("expected backend-only mode for column/auto")
	}
	if err := closePGWireStack(nil, colAutoMgr, colAutoOwner); err != nil {
		t.Fatalf("close column/auto stack: %v", err)
	}

	// 2. Explicit -storage-backend=native forces native owner even for -default-engine=column.
	nativeCfg, err := parsePGWireArgs([]string{"-dir", t.TempDir(), "-durability", "durable", "-default-engine", "column", "-storage-backend", "native"})
	if err != nil {
		t.Fatalf("parsePGWireArgs(column, native): %v", err)
	}
	nativeMgr, nativeOwner, err := openPGWireStoreForMode(nativeCfg.defaultEngine, nativeCfg.storageBackend, nativeCfg.storeOpts)
	if err != nil {
		t.Fatalf("openPGWireStoreForMode(column, native): %v", err)
	}
	if !nativeMgr.UsesNativeCommandWALApply() {
		_ = closePGWireStack(nil, nativeMgr, nativeOwner)
		t.Fatalf("expected native semantic backend for column/native")
	}
	if err := closePGWireStack(nil, nativeMgr, nativeOwner); err != nil {
		t.Fatalf("close native stack: %v", err)
	}

	// 3. Explicit -storage-backend=backend-only allows full column schemas even with -default-engine=document,
	// while rejecting WAL-mode CREATE TEXT INDEX as documented.
	boCfg, err := parsePGWireArgs([]string{
		"-dir", t.TempDir(),
		"-durability", "durable",
		"-default-engine", "document",
		"-storage-backend", "backend-only",
	})
	if err != nil {
		t.Fatalf("parsePGWireArgs(document, backend-only): %v", err)
	}
	addr, _ := startTestPGWireServerWithBackend(t, boCfg.storageBackend, boCfg.storeOpts, boCfg.serverConfig())
	cli := dialMinimalPG(t, addr)
	defer cli.close()

	if _, err := cli.query(`CREATE TABLE col_bo (id BIGINT NOT NULL, score DOUBLE PRECISION) ENGINE = column ORDER BY (id)`); err != nil {
		t.Fatalf("CREATE TABLE col_bo (-storage-backend=backend-only): %v", err)
	}
	if _, err := cli.query(`CREATE TABLE docs_bo (id TEXT PRIMARY KEY, body TEXT) ENGINE = document`); err != nil {
		t.Fatalf("CREATE TABLE docs_bo (-storage-backend=backend-only): %v", err)
	}
	if _, err := cli.query(`CREATE TEXT INDEX docs_bo_fts ON docs_bo (body)`); err == nil || !strings.Contains(err.Error(), "command_wal_v2") {
		t.Fatalf("expected command_wal_v2 rejection for CREATE TEXT INDEX under -storage-backend=backend-only durable mode, got: %v", err)
	}
}

func TestResolveAutoMaxConcurrentQueries(t *testing.T) {
	const (
		MiB = int64(1 << 20)
		GiB = int64(1 << 30)
	)
	cases := []struct {
		name           string
		hostRAM        int64
		goMemLimit     int64
		maxMemoryBytes int64
		gomaxprocs     int
		want           int
	}{
		{
			name:           "no_max_memory_bytes_unlimited",
			goMemLimit:     9600 * MiB,
			maxMemoryBytes: 0,
			gomaxprocs:     8,
			want:           0,
		},
		{
			name:           "no_go_mem_limit_unlimited",
			goMemLimit:     0,
			maxMemoryBytes: 2 * GiB,
			gomaxprocs:     8,
			want:           0,
		},
		{
			name:           "2GiB_vm_auto_limit_1GiB_query",
			hostRAM:        2 * GiB,
			maxMemoryBytes: 1 * GiB,
			gomaxprocs:     2,
			want:           1,
		},
		{
			name:           "2GiB_vm_query_larger_than_limit_clamps_to_1",
			hostRAM:        2 * GiB,
			maxMemoryBytes: 2 * GiB,
			gomaxprocs:     2,
			want:           1,
		},
		{
			name:           "4GiB_vm_2GiB_query",
			hostRAM:        4 * GiB,
			maxMemoryBytes: 2 * GiB,
			gomaxprocs:     2,
			want:           1,
		},
		{
			name:           "8GiB_vm_1_6GiB_query_with_50pct_memlimit_and_35pct_headroom",
			hostRAM:        8 * GiB,
			maxMemoryBytes: (16 * GiB) / 10,
			gomaxprocs:     4,
			want:           1,
		},
		{
			name:           "8GiB_vm_1_3GiB_query_with_50pct_memlimit_and_35pct_headroom",
			hostRAM:        8 * GiB,
			maxMemoryBytes: (13 * GiB) / 10,
			gomaxprocs:     4,
			want:           2,
		},
		{
			name:           "8GiB_vm_1_9GiB_query_reserves_headroom",
			hostRAM:        8 * GiB,
			maxMemoryBytes: (19 * GiB) / 10,
			gomaxprocs:     4,
			want:           1,
		},
		{
			name:           "8GiB_vm_2_4GiB_query_reserves_headroom",
			hostRAM:        8 * GiB,
			maxMemoryBytes: (24 * GiB) / 10,
			gomaxprocs:     4,
			want:           1,
		},
		{
			name:           "10GiB_vm_2GiB_query_with_50pct_memlimit",
			hostRAM:        10 * GiB,
			maxMemoryBytes: 2 * GiB,
			gomaxprocs:     4,
			want:           1,
		},
		{
			name:           "16GiB_vm_3_2GiB_query_reserves_headroom",
			hostRAM:        16 * GiB,
			maxMemoryBytes: (32 * GiB) / 10,
			gomaxprocs:     8,
			want:           1,
		},
		{
			name:           "16GiB_vm_2_5GiB_query",
			hostRAM:        16 * GiB,
			maxMemoryBytes: (25 * GiB) / 10,
			gomaxprocs:     8,
			want:           2,
		},
		{
			name:           "32GiB_vm_5_33GiB_clickbench_query_admits_2",
			hostRAM:        32 * GiB,
			maxMemoryBytes: (32 * GiB) / 6,
			gomaxprocs:     16,
			want:           2,
		},
		{
			name:           "32GiB_vm_5GiB_query_admits_2",
			hostRAM:        32 * GiB,
			maxMemoryBytes: 5 * GiB,
			gomaxprocs:     16,
			want:           2,
		},
		{
			name:           "32GiB_vm_4GiB_query_reserves_headroom",
			hostRAM:        32 * GiB,
			maxMemoryBytes: 4 * GiB,
			gomaxprocs:     8,
			want:           3,
		},
		{
			name:           "384GiB_host_24GiB_query_reserves_headroom",
			hostRAM:        384 * GiB,
			maxMemoryBytes: 24 * GiB,
			gomaxprocs:     64,
			want:           6,
		},
		{
			name:           "exact_division_headroom_10GiB_over_5GiB",
			goMemLimit:     10 * GiB,
			maxMemoryBytes: 5 * GiB,
			gomaxprocs:     8,
			want:           1,
		},
		{
			name:           "exact_division_headroom_10GiB_over_4GiB",
			goMemLimit:     10 * GiB,
			maxMemoryBytes: 4 * GiB,
			gomaxprocs:     8,
			want:           1,
		},
		{
			name:           "clamped_to_min_ceiling_16_on_small_cpu_host",
			goMemLimit:     20 * GiB,
			maxMemoryBytes: 64 * MiB,
			gomaxprocs:     4,
			want:           16,
		},
		{
			name:           "clamped_to_gomaxprocs_when_above_16",
			goMemLimit:     230 * GiB,
			maxMemoryBytes: 64 * MiB,
			gomaxprocs:     64,
			want:           64,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			goMem := tc.goMemLimit
			if tc.hostRAM > 0 {
				goMem = resolveAutoGoMemLimitBytes(tc.hostRAM)
			}
			got := resolveAutoMaxConcurrentQueries(goMem, tc.maxMemoryBytes, tc.gomaxprocs)
			if got != tc.want {
				t.Fatalf("resolveAutoMaxConcurrentQueries(goMem=%d, maxMem=%d, procs=%d) = %d, want %d",
					goMem, tc.maxMemoryBytes, tc.gomaxprocs, got, tc.want)
			}
			if got > 1 && goMem > 0 && tc.maxMemoryBytes > 0 {
				budget := (goMem/100)*pgwireAutoMaxConcurrentQueryBudgetPct +
					((goMem%100)*pgwireAutoMaxConcurrentQueryBudgetPct)/100
				if int64(got)*tc.maxMemoryBytes > budget {
					t.Fatalf("admitted %d * %d = %d exceeds %d%% of goMem %d (%d)",
						got, tc.maxMemoryBytes, int64(got)*tc.maxMemoryBytes,
						pgwireAutoMaxConcurrentQueryBudgetPct, goMem, budget)
				}
			}
		})
	}
}

func TestPGWireMaxConcurrentQueriesFlagAndConfig(t *testing.T) {
	const GiB = int64(1 << 30)

	// 1. Default without -max-memory-bytes remains unlimited (0).
	defCfg, err := parsePGWireArgs([]string{"-dir", t.TempDir()})
	if err != nil {
		t.Fatalf("parsePGWireArgs(default): %v", err)
	}
	if defCfg.maxConcurrentQueries != 0 {
		t.Fatalf("default maxConcurrentQueries = %d, want 0", defCfg.maxConcurrentQueries)
	}
	if got := defCfg.serverConfigWithLimits(resolveAutoGoMemLimitBytes(16*GiB), 8).MaxConcurrentQueries; got != 0 {
		t.Fatalf("default without -max-memory-bytes got MaxConcurrentQueries=%d, want 0", got)
	}

	// 2. Auto-derived when -max-memory-bytes > 0 and -max-concurrent-queries == 0.
	// 32 GiB RAM -> 19.2 GiB GOMEMLIMIT -> 13.056 GiB shared pool (68% of GOMEMLIMIT, <= 55% of RAM).
	// Shared pool division raises auto concurrency from static 2 to 4 so 4 parallel ClickBench workers run concurrently.
	autoCfg, err := parsePGWireArgs([]string{
		"-dir", t.TempDir(),
		"-max-memory-bytes", fmt.Sprintf("%d", (32*GiB)/6),
	})
	if err != nil {
		t.Fatalf("parsePGWireArgs(auto): %v", err)
	}
	autoGoMem := resolveAutoGoMemLimitBytes(32 * GiB)
	autoSrvCfg := autoCfg.serverConfigWithHostAndLimits(32*GiB, autoGoMem, 16)
	if autoSrvCfg.MaxConcurrentQueries != 4 {
		t.Fatalf("auto 32GiB/5.33GiB got MaxConcurrentQueries=%d, want 4", autoSrvCfg.MaxConcurrentQueries)
	}
	wantPool := resolveSharedQueryMemoryPoolBytes(autoGoMem, 32*GiB)
	if autoSrvCfg.SharedQueryMemoryPoolBytes != wantPool || wantPool > (32*GiB*55)/100 {
		t.Fatalf("auto 32GiB SharedQueryMemoryPoolBytes=%d want %d (<= 55%% RAM)", autoSrvCfg.SharedQueryMemoryPoolBytes, wantPool)
	}

	// 3. Explicit positive -max-concurrent-queries overrides auto derivation even without -max-memory-bytes.
	explicitCfg, err := parsePGWireArgs([]string{
		"-dir", t.TempDir(),
		"-max-concurrent-queries", "5",
	})
	if err != nil {
		t.Fatalf("parsePGWireArgs(explicit): %v", err)
	}
	if explicitCfg.maxConcurrentQueries != 5 {
		t.Fatalf("explicit maxConcurrentQueries = %d, want 5", explicitCfg.maxConcurrentQueries)
	}
	if got := explicitCfg.serverConfigWithLimits(resolveAutoGoMemLimitBytes(16*GiB), 8).MaxConcurrentQueries; got != 5 {
		t.Fatalf("explicit serverConfig got MaxConcurrentQueries=%d, want 5", got)
	}

	// 4. Negative -max-concurrent-queries (-1) explicitly disables admission cap even with -max-memory-bytes > 0.
	disabledCfg, err := parsePGWireArgs([]string{
		"-dir", t.TempDir(),
		"-max-memory-bytes", fmt.Sprintf("%d", 2*GiB),
		"-max-concurrent-queries", "-1",
	})
	if err != nil {
		t.Fatalf("parsePGWireArgs(disabled): %v", err)
	}
	if disabledCfg.maxConcurrentQueries != -1 {
		t.Fatalf("disabled maxConcurrentQueries = %d, want -1", disabledCfg.maxConcurrentQueries)
	}
	if got := disabledCfg.serverConfigWithLimits(resolveAutoGoMemLimitBytes(8*GiB), 4).MaxConcurrentQueries; got != 0 {
		t.Fatalf("disabled serverConfig got MaxConcurrentQueries=%d, want 0", got)
	}

	// 5. Integration with applyPGWireGoMemLimitWithDetector + serverConfig().
	// 8 GiB RAM -> 4.0 GiB GOMEMLIMIT (50% small-host cap) -> 2.6 GiB query budget (65%) / 1.3 GiB = 2.
	prevLimit := debug.SetMemoryLimit(-1)
	t.Cleanup(func() {
		debug.SetMemoryLimit(prevLimit)
		collections.RefreshMemoryLimitDefaults()
	})
	t.Setenv("GOMEMLIMIT", "")
	debug.SetMemoryLimit(math.MaxInt64)

	applied, ok := applyPGWireGoMemLimitWithDetector(0, func() int64 { return 8 * GiB })
	if !ok || applied != resolveAutoGoMemLimitBytes(8*GiB) {
		t.Fatalf("applyPGWireGoMemLimitWithDetector(8GiB) = (%d, %v)", applied, ok)
	}
	liveCfg, err := parsePGWireArgs([]string{
		"-dir", t.TempDir(),
		"-max-memory-bytes", fmt.Sprintf("%d", (13*GiB)/10),
	})
	if err != nil {
		t.Fatalf("parsePGWireArgs(live): %v", err)
	}
	if got := liveCfg.serverConfig().MaxConcurrentQueries; got != 2 {
		t.Fatalf("liveCfg.serverConfig().MaxConcurrentQueries = %d, want 2", got)
	}
	tightCfg, err := parsePGWireArgs([]string{
		"-dir", t.TempDir(),
		"-max-memory-bytes", fmt.Sprintf("%d", (19*GiB)/10),
	})
	if err != nil {
		t.Fatalf("parsePGWireArgs(tight): %v", err)
	}
	if got := tightCfg.serverConfig().MaxConcurrentQueries; got != 1 {
		t.Fatalf("tightCfg.serverConfig().MaxConcurrentQueries = %d, want 1", got)
	}
}

func TestPGWirePprofAddrFlag(t *testing.T) {
	// 1. Default -pprof-addr is empty (disabled).
	defCfg, err := parsePGWireArgs([]string{"-dir", t.TempDir()})
	if err != nil {
		t.Fatalf("parsePGWireArgs(default): %v", err)
	}
	if defCfg.pprofAddr != "" {
		t.Fatalf("default pprofAddr = %q, want empty", defCfg.pprofAddr)
	}
	pprofSrv, err := startPGWirePprofServer("")
	if err != nil || pprofSrv != nil {
		t.Fatalf("startPGWirePprofServer(\"\") = (%v, %v), want (nil, nil)", pprofSrv, err)
	}

	// 2. Rejects malformed and non-loopback addresses.
	for _, bad := range []string{
		"not-a-hostport",
		"127.0.0.1",
		"127.0.0.1:",
		":6060",
		"   ",
		"0.0.0.0:6060",
		"[::]:6060",
		"192.168.1.5:6060",
		"example.com:6060",
		"localhost.example.com:6060",
	} {
		t.Run("reject_"+bad, func(t *testing.T) {
			if _, err := parsePGWireArgs([]string{"-dir", t.TempDir(), "-pprof-addr", bad}); err == nil {
				t.Fatalf("expected error for invalid -pprof-addr %q, got nil", bad)
			}
			if srv, err := startPGWirePprofServer(bad); err == nil {
				_ = srv.Close()
				t.Fatalf("expected startPGWirePprofServer(%q) to fail, got nil", bad)
			}
		})
	}

	// Fail closed in run() without touching -dir on disk.
	nonExistentDir := filepath.Join(t.TempDir(), "must-not-be-created")
	if err := run([]string{"-dir", nonExistentDir, "-pprof-addr", "0.0.0.0:6060"}); err == nil {
		t.Fatalf("expected run() error for non-loopback -pprof-addr")
	}
	if _, statErr := os.Stat(nonExistentDir); !os.IsNotExist(statErr) {
		t.Fatalf("expected invalid -pprof-addr not to touch disk, statErr=%v", statErr)
	}

	// 3. Accepts loopback addresses.
	for _, good := range []string{
		"127.0.0.1:0",
		"[::1]:0",
		"localhost:0",
		"127.0.0.1:6060",
	} {
		t.Run("accept_"+good, func(t *testing.T) {
			cfg, err := parsePGWireArgs([]string{"-dir", t.TempDir(), "-pprof-addr", good})
			if err != nil {
				t.Fatalf("parsePGWireArgs(-pprof-addr %q): %v", good, err)
			}
			if cfg.pprofAddr != good {
				t.Fatalf("pprofAddr = %q, want %q", cfg.pprofAddr, good)
			}
		})
	}
}

func TestPGWirePprofServerLiveAndShutdown(t *testing.T) {
	pprofSrv, err := startPGWirePprofServer("127.0.0.1:0")
	if err != nil {
		t.Fatalf("startPGWirePprofServer: %v", err)
	}
	if pprofSrv == nil || pprofSrv.Addr() == "" {
		t.Fatalf("expected live pprof server with bound address")
	}
	t.Cleanup(func() {
		_ = pprofSrv.Close()
	})

	addr := pprofSrv.Addr()
	tr := &http.Transport{DisableKeepAlives: true}
	defer tr.CloseIdleConnections()
	client := &http.Client{Timeout: 5 * time.Second, Transport: tr}

	// GET /debug/pprof/ -> HTTP 200 containing "Types of profiles".
	resp, err := client.Get("http://" + addr + "/debug/pprof/")
	if err != nil {
		t.Fatalf("GET /debug/pprof/: %v", err)
	}
	body, readErr := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if readErr != nil {
		t.Fatalf("read /debug/pprof/ body: %v", readErr)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /debug/pprof/ status=%d want %d", resp.StatusCode, http.StatusOK)
	}
	if !strings.Contains(string(body), "Types of profiles") {
		t.Fatalf("GET /debug/pprof/ body missing \"Types of profiles\": %q", string(body))
	}

	// GET /debug/pprof/cmdline -> HTTP 200.
	cmdResp, err := client.Get("http://" + addr + "/debug/pprof/cmdline")
	if err != nil {
		t.Fatalf("GET /debug/pprof/cmdline: %v", err)
	}
	_, _ = io.Copy(io.Discard, cmdResp.Body)
	_ = cmdResp.Body.Close()
	if cmdResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /debug/pprof/cmdline status=%d want %d", cmdResp.StatusCode, http.StatusOK)
	}

	// Unregistered routes return 404 on the dedicated ServeMux.
	nfResp, err := client.Get("http://" + addr + "/not-a-pprof-route")
	if err != nil {
		t.Fatalf("GET /not-a-pprof-route: %v", err)
	}
	_, _ = io.Copy(io.Discard, nfResp.Body)
	_ = nfResp.Body.Close()
	if nfResp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET /not-a-pprof-route status=%d want %d", nfResp.StatusCode, http.StatusNotFound)
	}

	// Clean shutdown closes the listener and is idempotent.
	if err := pprofSrv.Close(); err != nil {
		t.Fatalf("pprofSrv.Close(): %v", err)
	}
	if err := pprofSrv.Close(); err != nil {
		t.Fatalf("second pprofSrv.Close(): %v", err)
	}
	conn, dialErr := net.DialTimeout("tcp", addr, time.Second)
	if dialErr == nil {
		_ = conn.Close()
		t.Fatalf("expected pprof listener %s to be closed after Close()", addr)
	}

	// Startup returns listen errors cleanly when port is already bound.
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen occupied: %v", err)
	}
	defer func() { _ = occupied.Close() }()

	nonExistentDir := filepath.Join(t.TempDir(), "must-not-be-created-on-bind-err")
	err = run([]string{"-dir", nonExistentDir, "-pprof-addr", occupied.Addr().String()})
	if err == nil || !strings.Contains(err.Error(), "listen pprof") {
		t.Fatalf("expected listen pprof error for occupied port, got: %v", err)
	}
	if _, statErr := os.Stat(nonExistentDir); !os.IsNotExist(statErr) {
		t.Fatalf("expected pprof listen failure not to touch disk, statErr=%v", statErr)
	}
}

func TestPGWireProfileFlags(t *testing.T) {
	// Defaults are disabled (0).
	defCfg, err := parsePGWireArgs([]string{"-dir", t.TempDir()})
	if err != nil {
		t.Fatalf("parsePGWireArgs defaults: %v", err)
	}
	if defCfg.blockProfileRate != 0 || defCfg.mutexProfileFraction != 0 {
		t.Fatalf("expected zero profile defaults, got block=%d mutex=%d", defCfg.blockProfileRate, defCfg.mutexProfileFraction)
	}

	// Positive values are accepted.
	cfg, err := parsePGWireArgs([]string{
		"-dir", t.TempDir(),
		"-block-profile-rate", "10000",
		"-mutex-profile-fraction", "5",
	})
	if err != nil {
		t.Fatalf("parsePGWireArgs positive profile flags: %v", err)
	}
	if cfg.blockProfileRate != 10000 || cfg.mutexProfileFraction != 5 {
		t.Fatalf("got block=%d mutex=%d, want 10000/5", cfg.blockProfileRate, cfg.mutexProfileFraction)
	}

	// Negative values fail closed.
	for _, args := range [][]string{
		{"-dir", t.TempDir(), "-block-profile-rate", "-1"},
		{"-dir", t.TempDir(), "-mutex-profile-fraction", "-2"},
	} {
		if _, err := parsePGWireArgs(args); err == nil {
			t.Fatalf("expected error for %v, got nil", args)
		}
	}

	// run() fails closed on negative values without creating -dir.
	nonExistentDir := filepath.Join(t.TempDir(), "must-not-be-created-on-neg-prof")
	if err := run([]string{"-dir", nonExistentDir, "-block-profile-rate", "-1"}); err == nil {
		t.Fatalf("expected run() error for negative -block-profile-rate")
	}
	if _, statErr := os.Stat(nonExistentDir); !os.IsNotExist(statErr) {
		t.Fatalf("expected negative profile flag not to touch disk, statErr=%v", statErr)
	}
}
