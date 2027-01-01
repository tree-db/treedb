package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"treedb.dev/collections"
	"treedb.dev/protocol/pgwire"
)

func TestPGWireWarmupCatalogFlagAndDefault(t *testing.T) {
	cases := []struct {
		name       string
		args       []string
		wantWarmup bool
	}{
		{
			name:       "default_enabled",
			args:       []string{"-dir", t.TempDir()},
			wantWarmup: true,
		},
		{
			name:       "explicit_true",
			args:       []string{"-dir", t.TempDir(), "-warmup-catalog=true"},
			wantWarmup: true,
		},
		{
			name:       "explicit_false",
			args:       []string{"-dir", t.TempDir(), "-warmup-catalog=false"},
			wantWarmup: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := parsePGWireArgs(tc.args)
			if err != nil {
				t.Fatalf("parsePGWireArgs(%v): %v", tc.args, err)
			}
			if cfg.warmupCatalog != tc.wantWarmup {
				t.Fatalf("warmupCatalog=%v want %v", cfg.warmupCatalog, tc.wantWarmup)
			}
		})
	}
}

// buildCompactedPGWireHitsDB creates a durable columnar `hits` table via PGWire,
// loads rows with COMPACT true (which persists gen_summary_v1.tcs), and cleanly
// closes the server.
func buildCompactedPGWireHitsDB(tb testing.TB, dir string, totalRows int) (wantCount, wantNZ, wantSum int64) {
	tb.Helper()
	inputDir := tb.TempDir()
	ndjsonPath := filepath.Join(inputDir, "hits.ndjson")

	var sb strings.Builder
	for i := 0; i < totalRows; i++ {
		adv := 0
		if i%4 != 0 {
			adv = (i % 17) + 1
			wantNZ++
		}
		x := int64(i*3 - 10)
		wantCount++
		wantSum += x
		line, err := json.Marshal(map[string]any{
			"user_id":       int64(i + 1),
			"adv_engine_id": adv,
			"x":             x,
			"tenant":        fmt.Sprintf("t%d", i%3),
		})
		if err != nil {
			tb.Fatalf("json.Marshal: %v", err)
		}
		sb.Write(line)
		sb.WriteByte('\n')
	}
	if err := os.WriteFile(ndjsonPath, []byte(sb.String()), 0o600); err != nil {
		tb.Fatalf("WriteFile ndjson: %v", err)
	}

	cfg, err := parsePGWireArgs([]string{
		"-dir", dir,
		"-durability", "durable",
		"-default-engine", "column",
		"-allow-copy-from-file",
		"-copy-from-roots", inputDir,
	})
	if err != nil {
		tb.Fatalf("parsePGWireArgs(build): %v", err)
	}
	addr, stop := startTestPGWireServerWithBackend(tb, cfg.storageBackend, cfg.storeOpts, cfg.serverConfig())
	cli := dialMinimalPG(tb, addr)

	if _, err := cli.query(`CREATE TABLE hits (user_id BIGINT NOT NULL, adv_engine_id SMALLINT NOT NULL, x BIGINT NOT NULL, tenant TEXT NOT NULL) ORDER BY (user_id)`); err != nil {
		cli.close()
		tb.Fatalf("CREATE TABLE hits: %v", err)
	}
	if _, err := cli.query(fmt.Sprintf(`COPY hits FROM '%s' (FORMAT ndjson, COMPACT true)`, ndjsonPath)); err != nil {
		cli.close()
		tb.Fatalf("COPY hits COMPACT true: %v", err)
	}
	rows, err := cli.query(`SELECT COUNT(*) FROM hits`)
	if err != nil || len(rows) != 1 || rows[0][0] != strconv.FormatInt(wantCount, 10) {
		cli.close()
		tb.Fatalf("COUNT(*) during build: rows=%v err=%v want=%d", rows, err, wantCount)
	}
	cli.close()
	if err := stop(); err != nil {
		tb.Fatalf("stop build server: %v", err)
	}
	return wantCount, wantNZ, wantSum
}

func findFilesBySuffix(tb testing.TB, root, suffix string) []string {
	tb.Helper()
	var out []string
	err := filepath.Walk(root, func(path string, info os.FileInfo, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if !info.IsDir() && strings.HasSuffix(info.Name(), suffix) {
			out = append(out, path)
		}
		return nil
	})
	if err != nil {
		tb.Fatalf("Walk(%s): %v", root, err)
	}
	return out
}

func hideFilesUnderRoot(tb testing.TB, root, suffix string) (int, func()) {
	tb.Helper()
	paths := findFilesBySuffix(tb, root, suffix)
	hiddenDir := filepath.Join(tb.TempDir(), "hidden")
	if err := os.MkdirAll(hiddenDir, 0o700); err != nil {
		tb.Fatalf("MkdirAll hidden: %v", err)
	}
	type movedFile struct{ orig, hidden string }
	moved := make([]movedFile, 0, len(paths))
	for i, p := range paths {
		dst := filepath.Join(hiddenDir, fmt.Sprintf("%04d_%s", i, filepath.Base(p)))
		if err := os.Rename(p, dst); err != nil {
			tb.Fatalf("hide %s: %v", p, err)
		}
		moved = append(moved, movedFile{orig: p, hidden: dst})
	}
	var once sync.Once
	return len(moved), func() {
		once.Do(func() {
			for _, m := range moved {
				_ = os.Rename(m.hidden, m.orig)
			}
		})
	}
}

func startTestPGWireServerWithWarmup(
	tb testing.TB,
	cfg pgwireCLIOptions,
) (string, *collections.CollectionManager, func() error) {
	tb.Helper()
	mgr, owner, err := openPGWireStoreForMode(cfg.defaultEngine, cfg.storageBackend, cfg.storeOpts)
	if err != nil {
		tb.Fatalf("openPGWireStoreForMode: %v", err)
	}
	if cfg.warmupCatalog {
		if err := warmPGWireCatalogMetadata(mgr, defaultPGWireCatalogWarmupTimeout, defaultPGWireCatalogWarmupMaxCollections); err != nil {
			_ = closePGWireStack(nil, mgr, owner)
			tb.Fatalf("warmPGWireCatalogMetadata: %v", err)
		}
	}
	srv := pgwire.New(mgr, cfg.serverConfig())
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
	return ln.Addr().String(), mgr, stop
}

func TestPGWireStartupWarmup_ColumnarTableHitsAndZeroTCAOpens(t *testing.T) {
	dir := t.TempDir()
	wantCount, wantNZ, wantSum := buildCompactedPGWireHitsDB(t, dir, 600)

	// Confirm gen_summary_v1.tcs was persisted by COPY ... (COMPACT true).
	if summaries := findFilesBySuffix(t, dir, "gen_summary_v1.tcs"); len(summaries) == 0 {
		t.Fatalf("expected gen_summary_v1.tcs to be persisted under %s", dir)
	}

	// 1. Control: invalidate summary cache, restart with -warmup-catalog=false
	// -> ColumnGenerationSummary remains uncached BEFORE any query.
	collections.InvalidateColumnGenerationSummaryCache("")
	noWarmCfg, err := parsePGWireArgs([]string{
		"-dir", dir,
		"-durability", "durable",
		"-default-engine", "column",
		"-warmup-catalog=false",
	})
	if err != nil {
		t.Fatalf("parsePGWireArgs(no-warmup): %v", err)
	}
	_, noWarmMgr, stopNoWarm := startTestPGWireServerWithWarmup(t, noWarmCfg)
	noWarmCol, err := noWarmMgr.OpenCollectionShared("hits")
	if err != nil {
		t.Fatalf("OpenCollectionShared(noWarm): %v", err)
	}
	if noWarmCol.ColumnGenerationSummaryCached() {
		t.Fatalf("expected ColumnGenerationSummaryCached() == false when -warmup-catalog=false")
	}
	if err := stopNoWarm(); err != nil {
		t.Fatalf("stopNoWarm: %v", err)
	}

	// 2. Treatment: invalidate summary cache, restart with default -warmup-catalog=true
	// -> ColumnGenerationSummary is ALREADY cached BEFORE any client connects!
	collections.InvalidateColumnGenerationSummaryCache("")
	warmCfg, err := parsePGWireArgs([]string{
		"-dir", dir,
		"-durability", "durable",
		"-default-engine", "column",
		"-warmup-catalog=true",
	})
	if err != nil {
		t.Fatalf("parsePGWireArgs(warmup): %v", err)
	}
	warmAddr, warmMgr, stopWarm := startTestPGWireServerWithWarmup(t, warmCfg)

	warmCol, err := warmMgr.OpenCollectionShared("hits")
	if err != nil {
		t.Fatalf("OpenCollectionShared(warm): %v", err)
	}
	if got, want := warmCol.ColumnGenerationSummaryCached(), collections.ColumnGenerationSummaryCacheSupported(); got != want {
		t.Fatalf("ColumnGenerationSummaryCached() immediately after startup with -warmup-catalog=true = %v, want %v", got, want)
	}

	// Hide ALL .tca segment files to prove first queries use the pre-warmed
	// ColumnGenerationSummary with ZERO .tca opens!
	hiddenCount, restoreTCA := hideFilesUnderRoot(t, dir, ".tca")
	defer restoreTCA()
	if hiddenCount == 0 {
		t.Fatalf("expected at least one .tca file under %s", dir)
	}

	cli := dialMinimalPG(t, warmAddr)
	defer cli.close()

	if rows, err := cli.query(`SELECT 1`); err != nil || len(rows) != 1 || rows[0][0] != "1" {
		t.Fatalf("SELECT 1: rows=%v err=%v", rows, err)
	}
	if rows, err := cli.query(`SELECT COUNT(*) FROM hits`); err != nil || len(rows) != 1 || rows[0][0] != strconv.FormatInt(wantCount, 10) {
		t.Fatalf("SELECT COUNT(*) FROM hits: rows=%v err=%v want=%d", rows, err, wantCount)
	}
	if rows, err := cli.query(`SELECT COUNT(*) FROM hits WHERE adv_engine_id <> 0`); err != nil || len(rows) != 1 || rows[0][0] != strconv.FormatInt(wantNZ, 10) {
		t.Fatalf("SELECT COUNT(*) WHERE adv_engine_id <> 0: rows=%v err=%v want=%d", rows, err, wantNZ)
	}
	if rows, err := cli.query(`SELECT SUM(x) FROM hits`); err != nil || len(rows) != 1 || rows[0][0] != strconv.FormatInt(wantSum, 10) {
		t.Fatalf("SELECT SUM(x) FROM hits: rows=%v err=%v want=%d", rows, err, wantSum)
	}

	restoreTCA()
	if err := stopWarm(); err != nil {
		t.Fatalf("stopWarm: %v", err)
	}
}

func TestPGWireStartupWarmup_EmptyReadOnlyMultiCollectionAndCorruptSidecar(t *testing.T) {
	t.Run("empty_db", func(t *testing.T) {
		cfg, err := parsePGWireArgs([]string{
			"-dir", t.TempDir(),
			"-durability", "durable",
			"-default-engine", "column",
		})
		if err != nil {
			t.Fatalf("parsePGWireArgs: %v", err)
		}
		addr, _, _ := startTestPGWireServerWithWarmup(t, cfg)
		cli := dialMinimalPG(t, addr)
		defer cli.close()
		if rows, err := cli.query(`SELECT 1`); err != nil || len(rows) != 1 || rows[0][0] != "1" {
			t.Fatalf("SELECT 1 on empty DB: rows=%v err=%v", rows, err)
		}
	})

	t.Run("read_only_and_corrupt_sidecar_fail_closed", func(t *testing.T) {
		dir := t.TempDir()
		buildCompactedPGWireHitsDB(t, dir, 200)

		// 1. Read-only startup warmup succeeds and caches summary without disk writes.
		collections.InvalidateColumnGenerationSummaryCache("")
		roCfg, err := parsePGWireArgs([]string{
			"-dir", dir,
			"-durability", "durable",
			"-default-engine", "column",
		})
		if err != nil {
			t.Fatalf("parsePGWireArgs(ro): %v", err)
		}
		roCfg.storeOpts.ReadOnly = true
		mgr, owner, err := openPGWireStoreForMode(roCfg.defaultEngine, roCfg.storageBackend, roCfg.storeOpts)
		if err != nil {
			t.Fatalf("openPGWireStoreForMode(ro): %v", err)
		}
		if err := warmPGWireCatalogMetadata(mgr, defaultPGWireCatalogWarmupTimeout, defaultPGWireCatalogWarmupMaxCollections); err != nil {
			_ = closePGWireStack(nil, mgr, owner)
			t.Fatalf("warmPGWireCatalogMetadata(ro): %v", err)
		}
		col, err := mgr.OpenCollectionShared("hits")
		if err != nil {
			_ = closePGWireStack(nil, mgr, owner)
			t.Fatalf("OpenCollectionShared(ro): %v", err)
		}
		if got, want := col.ColumnGenerationSummaryCached(), collections.ColumnGenerationSummaryCacheSupported(); got != want {
			_ = closePGWireStack(nil, mgr, owner)
			t.Fatalf("read-only startup warmup ColumnGenerationSummaryCached() = %v, want %v", got, want)
		}
		if err := closePGWireStack(nil, mgr, owner); err != nil {
			t.Fatalf("close ro stack: %v", err)
		}

		// 2. Corrupting gen_summary_v1.tcs must fail closed on startup warmup.
		summaries := findFilesBySuffix(t, dir, "gen_summary_v1.tcs")
		if len(summaries) != 1 {
			t.Fatalf("expected 1 gen_summary_v1.tcs in %s, got %d", dir, len(summaries))
		}
		raw, err := os.ReadFile(summaries[0])
		if err != nil {
			t.Fatalf("ReadFile summary: %v", err)
		}
		raw[len(raw)-1] ^= 0xff
		if err := os.WriteFile(summaries[0], raw, 0o600); err != nil {
			t.Fatalf("WriteFile tampered summary: %v", err)
		}

		collections.InvalidateColumnGenerationSummaryCache("")
		corruptCfg, err := parsePGWireArgs([]string{
			"-dir", dir,
			"-durability", "durable",
			"-default-engine", "column",
		})
		if err != nil {
			t.Fatalf("parsePGWireArgs(corrupt): %v", err)
		}
		cMgr, cOwner, err := openPGWireStoreForMode(corruptCfg.defaultEngine, corruptCfg.storageBackend, corruptCfg.storeOpts)
		if err != nil {
			t.Fatalf("openPGWireStoreForMode(corrupt): %v", err)
		}
		defer func() { _ = closePGWireStack(nil, cMgr, cOwner) }()
		if err := warmPGWireCatalogMetadata(cMgr, defaultPGWireCatalogWarmupTimeout, defaultPGWireCatalogWarmupMaxCollections); err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("expected fail-closed checksum error on corrupt summary sidecar, got: %v", err)
		}
	})

	t.Run("multi_collection_and_unavailable_rls", func(t *testing.T) {
		dir := t.TempDir()
		buildCompactedPGWireHitsDB(t, dir, 150)

		// Add a plain document collection and an RLS-required collection.
		opts, err := durabilityOptions("durable", dir, false)
		if err != nil {
			t.Fatalf("durabilityOptions: %v", err)
		}
		mgr, owner, err := openPGWireStoreForMode("column", "auto", opts)
		if err != nil {
			t.Fatalf("openPGWireStoreForMode: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "notes"}); err != nil {
			_ = closePGWireStack(nil, mgr, owner)
			t.Fatalf("CreateCollection(notes): %v", err)
		}
		mgr.SetCollectionRLSPolicy("tenant_secret", collections.RLSPolicy{Enabled: true, TenantField: "tenant"})
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "tenant_secret", RequiresRLS: true}); err != nil {
			_ = closePGWireStack(nil, mgr, owner)
			t.Fatalf("CreateCollection(tenant_secret): %v", err)
		}
		if err := closePGWireStack(nil, mgr, owner); err != nil {
			t.Fatalf("close setup stack: %v", err)
		}

		// Invalidate summary cache and restart in-place without registering tenant_secret RLS policy.
		collections.InvalidateColumnGenerationSummaryCache("")
		cfg, err := parsePGWireArgs([]string{
			"-dir", dir,
			"-durability", "durable",
			"-default-engine", "column",
		})
		if err != nil {
			t.Fatalf("parsePGWireArgs(multi): %v", err)
		}
		addr, rMgr, _ := startTestPGWireServerWithWarmup(t, cfg)
		hitsCol, err := rMgr.OpenCollectionShared("hits")
		if err != nil {
			t.Fatalf("OpenCollectionShared(hits): %v", err)
		}
		if got, want := hitsCol.ColumnGenerationSummaryCached(), collections.ColumnGenerationSummaryCacheSupported(); got != want {
			t.Fatalf("multi-collection DB ColumnGenerationSummaryCached() = %v, want %v", got, want)
		}
		if _, err := rMgr.OpenCollectionShared("tenant_secret"); !errors.Is(err, collections.ErrCollectionNotFound) {
			t.Fatalf("expected unavailable-RLS collection to remain closed, got %v", err)
		}
		cli := dialMinimalPG(t, addr)
		defer cli.close()
		if rows, err := cli.query(`SELECT COUNT(*) FROM hits`); err != nil || len(rows) != 1 || rows[0][0] != "150" {
			t.Fatalf("COUNT(*) from hits: rows=%v err=%v", rows, err)
		}
	})

	t.Run("warmup_timeout_best_effort_fallback", func(t *testing.T) {
		if err := warmPGWireCatalogMetadata(nil, time.Second, 64); err != nil {
			t.Fatalf("warmPGWireCatalogMetadata(nil): %v", err)
		}
		cfg, err := parsePGWireArgs([]string{
			"-dir", t.TempDir(),
			"-durability", "durable",
			"-default-engine", "column",
		})
		if err != nil {
			t.Fatalf("parsePGWireArgs: %v", err)
		}
		mgr, owner, err := openPGWireStoreForMode(cfg.defaultEngine, cfg.storageBackend, cfg.storeOpts)
		if err != nil {
			t.Fatalf("openPGWireStoreForMode: %v", err)
		}
		defer func() { _ = closePGWireStack(nil, mgr, owner) }()
		expiredCtx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		defer cancel()
		if err := mgr.WarmColumnMetadata(expiredCtx, 64); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expired WarmColumnMetadata err=%v want context.DeadlineExceeded", err)
		}
	})
}

func BenchmarkPGWireColdFirstQuery_WarmupOffVsOn(b *testing.B) {
	dir := b.TempDir()
	buildCompactedPGWireHitsDB(b, dir, 2000)

	runCase := func(b *testing.B, warmup bool) {
		b.Helper()
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			collections.InvalidateColumnGenerationSummaryCache("")
			cfg, err := parsePGWireArgs([]string{
				"-dir", dir,
				"-durability", "durable",
				"-default-engine", "column",
				fmt.Sprintf("-warmup-catalog=%v", warmup),
			})
			if err != nil {
				b.Fatalf("parsePGWireArgs: %v", err)
			}
			mgr, owner, err := openPGWireStoreForMode(cfg.defaultEngine, cfg.storageBackend, cfg.storeOpts)
			if err != nil {
				b.Fatalf("openPGWireStoreForMode: %v", err)
			}
			mgr.PurgeReadCaches()
			if cfg.warmupCatalog {
				if err := warmPGWireCatalogMetadata(mgr, defaultPGWireCatalogWarmupTimeout, defaultPGWireCatalogWarmupMaxCollections); err != nil {
					_ = closePGWireStack(nil, mgr, owner)
					b.Fatalf("warmPGWireCatalogMetadata: %v", err)
				}
			}
			srv := pgwire.New(mgr, cfg.serverConfig())
			ln, err := srv.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				_ = closePGWireStack(srv, mgr, owner)
				b.Fatalf("srv.Listen: %v", err)
			}
			done := make(chan error, 1)
			go func() { done <- srv.Serve(ln) }()
			cli := dialMinimalPG(b, ln.Addr().String())
			if _, err := cli.query(`SELECT 1`); err != nil {
				cli.close()
				_ = srv.Close()
				<-done
				_ = closePGWireStack(nil, mgr, owner)
				b.Fatalf("SELECT 1: %v", err)
			}
			b.StartTimer()

			if _, err := cli.query(`SELECT COUNT(*) FROM hits`); err != nil {
				b.Fatalf("Q1: %v", err)
			}
			if _, err := cli.query(`SELECT COUNT(*) FROM hits WHERE adv_engine_id <> 0`); err != nil {
				b.Fatalf("Q2: %v", err)
			}
			if _, err := cli.query(`SELECT SUM(x) FROM hits`); err != nil {
				b.Fatalf("Q3: %v", err)
			}

			b.StopTimer()
			cli.close()
			_ = srv.Close()
			<-done
			if err := closePGWireStack(nil, mgr, owner); err != nil {
				b.Fatalf("closePGWireStack: %v", err)
			}
		}
	}

	b.Run("warmup_catalog=false", func(b *testing.B) { runCase(b, false) })
	b.Run("warmup_catalog=true", func(b *testing.B) { runCase(b, true) })
}
