package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"

	treedb "treedb.dev"
	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/protocol/pgwire"
)

const (
	defaultPGWireMaxWALBytes                 int64  = 128 << 20
	defaultPGWireMaxCOWGenBytes              uint64 = 128 << 20
	defaultPGWireCatalogWarmupMaxCollections        = collections.DefaultWarmColumnMetadataMaxCollections
	defaultPGWireCatalogWarmupTimeout               = 5 * time.Second
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "treedb-pgwire: %v\n", err)
		os.Exit(1)
	}
}

type pgwireCLIOptions struct {
	network                   string
	addr                      string
	pprofAddr                 string
	blockProfileRate          int
	mutexProfileFraction      int
	storeOpts                 treedb.Options
	docFormat                 collections.DocumentFormat
	defaultEngine             string
	storageBackend            string
	defaultCompressionProfile treedb.CompressionBalanceProfile
	maxFrameBytes             int
	maxMemoryBytes            int64
	maxConcurrentQueries      int
	goMemLimit                int64
	allowCopyFromFile         bool
	copyFromRoots             []string
	warmupCatalog             bool
}

func (o pgwireCLIOptions) serverConfig() pgwire.Config {
	return o.serverConfigWithHostAndLimits(detectEffectiveMemoryBytes(), effectivePGWireGoMemLimitBytes(), runtime.GOMAXPROCS(0))
}

func (o pgwireCLIOptions) serverConfigWithLimits(effectiveGoMemLimitBytes int64, gomaxprocs int) pgwire.Config {
	return o.serverConfigWithHostAndLimits(0, effectiveGoMemLimitBytes, gomaxprocs)
}

func (o pgwireCLIOptions) serverConfigWithHostAndLimits(hostRAM, effectiveGoMemLimitBytes int64, gomaxprocs int) pgwire.Config {
	var sharedPoolBytes int64
	if o.maxMemoryBytes > 0 && effectiveGoMemLimitBytes > 0 {
		sharedPoolBytes = resolveSharedQueryMemoryPoolBytes(effectiveGoMemLimitBytes, hostRAM)
	}
	return pgwire.Config{
		DefaultEngine:              o.defaultEngine,
		DefaultFormat:              o.docFormat,
		DefaultCompressionProfile:  o.defaultCompressionProfile,
		MaxFrameBytes:              o.maxFrameBytes,
		MaxMemoryBytes:             o.maxMemoryBytes,
		MaxConcurrentQueries:       resolvePGWireMaxConcurrentQueriesWithPool(o.maxConcurrentQueries, effectiveGoMemLimitBytes, o.maxMemoryBytes, sharedPoolBytes, gomaxprocs),
		SharedQueryMemoryPoolBytes: sharedPoolBytes,
		AllowCopyFromFile:          o.allowCopyFromFile,
		CopyFromRoots:              o.copyFromRoots,
	}
}

func parseCopyFromRootsFlag(raw string) ([]string, error) {
	if raw == "" {
		return nil, nil
	}
	parts := strings.Split(raw, ",")
	roots := make([]string, 0, len(parts))
	for _, p := range parts {
		trimmed := strings.TrimSpace(p)
		if trimmed == "" {
			continue
		}
		roots = append(roots, trimmed)
	}
	if len(roots) == 0 {
		return nil, fmt.Errorf("invalid -copy-from-roots %q: must contain at least one non-empty directory path", raw)
	}
	return roots, nil
}

func parsePGWireArgs(args []string) (pgwireCLIOptions, error) {
	fs := flag.NewFlagSet("treedb-pgwire", flag.ContinueOnError)
	dir := fs.String("dir", "./treedb-pgwire-data", "TreeDB data directory")
	network := fs.String("network", "tcp", "listen network: tcp or unix")
	addr := fs.String("addr", "127.0.0.1:5432", "listen address (host:port for tcp, socket path for unix)")
	pprofAddr := fs.String("pprof-addr", "", "optional loopback HTTP address for net/http/pprof diagnostics (e.g. 127.0.0.1:6060); empty disables")
	blockProfileRate := fs.Int("block-profile-rate", 0, "runtime.SetBlockProfileRate value for pprof diagnostics (0=disabled)")
	mutexProfileFraction := fs.Int("mutex-profile-fraction", 0, "runtime.SetMutexProfileFraction value for pprof diagnostics (0=disabled)")
	durability := fs.String("durability", "durable", "durability profile: durable (command-wal-durable), relaxed (command-wal-relaxed), or fast (no-wal-fast)")
	format := fs.String("format", "template-v1", "default document format: template-v1, json, or bson")
	defaultEngine := fs.String("default-engine", "auto", "default CREATE TABLE engine: auto (row for typed tables, document for schemaless tables), document, row, column, hybrid, or vector")
	storageBackend := fs.String("storage-backend", "auto", "storage backend mode: auto (native for document/row/vector; backend-only cached-leaf-log for column/hybrid to preserve full column schemas, which does not support CREATE TEXT INDEX in WAL mode), native (always use native semantic owner, supporting CREATE TEXT INDEX in WAL mode; NOT an in-place migration for existing column/hybrid directories), or backend-only (always use cached-leaf-log backend)")
	maxFrameBytes := fs.Int("max-frame-bytes", pgwire.DefaultMaxFrameBytes, "maximum incoming PG wire frame size in bytes")
	maxWALBytes := fs.Int64("max-wal-bytes", defaultPGWireMaxWALBytes, "background checkpoint WAL size trigger in bytes for WAL-backed profiles (durable/relaxed); 0 uses engine default (2 GiB), <0 disables size trigger; no-op under fast")
	maxCOWGenBytes := fs.Uint64("max-cow-gen-bytes", defaultPGWireMaxCOWGenBytes, "per-generation uncompressed COW memtable byte limit in bytes; 0 uses standalone default (512 MiB)")
	benchTuning := fs.Bool("bench-tuning", false, "apply postgres_fdw REPORT.md storage tuning (PointerThreshold=1536, ValueLogCompressionOff, cow_btree, 1 shard)")
	compressionProfile := fs.String("compression-profile", "", "semantic compression balance profile: auto, fastest_prefer_speed, read_latency, balanced_prefer_fast, balanced, read_heavy_full_section, best_compression_bounded_slow, or off")
	compressionGoal := fs.String("compression-goal", "", "alias for -compression-profile")
	allowCopyFromFile := fs.Bool("allow-copy-from-file", false, "enable server-side COPY <table> FROM '<path_or_glob>' (disabled by default)")
	copyFromRootsRaw := fs.String("copy-from-roots", "", "comma-separated allowed root directories for COPY FROM file (when empty and -allow-copy-from-file is set, any readable path is permitted)")
	maxMemoryBytes := fs.Int64("max-memory-bytes", 0, "per-query memory budget in bytes; 0 uses engine default (64 MiB)")
	maxConcurrentQueries := fs.Int("max-concurrent-queries", 0, "maximum concurrently executing non-lightweight queries; 0 auto-derives from effective GOMEMLIMIT / -max-memory-bytes with process-wide shared pool scaling on >10 GiB hosts when -max-memory-bytes > 0 (unlimited otherwise), <0 disables admission cap; explicit positive values still share the host-safe query memory pool when -max-memory-bytes and GOMEMLIMIT are active")
	verifyColumnAssetsOnOpen := fs.Bool("verify-column-assets-on-open", false, "verify full byte checksums of all column-store .tca assets during startup Open (slow O(DB size); when false, metadata/bounds/file-size are verified at Open and CRC32 checksums are verified on read)")
	goMemLimit := fs.Int64("go-mem-limit", 0, "soft Go memory limit (GOMEMLIMIT) in bytes; 0 auto-sizes from host/cgroup RAM when GOMEMLIMIT is unset, <0 disables auto SetMemoryLimit")
	warmupCatalog := fs.Bool("warmup-catalog", true, "preload collection catalog metadata, active column manifests, and compact ColumnGenerationSummary sidecars on startup (metadata-only; zero .tca part opens)")

	if err := fs.Parse(args); err != nil {
		return pgwireCLIOptions{}, err
	}

	if err := validatePGWirePprofAddr(*pprofAddr); err != nil {
		return pgwireCLIOptions{}, err
	}
	if *blockProfileRate < 0 {
		return pgwireCLIOptions{}, fmt.Errorf("invalid -block-profile-rate %d: must be >= 0", *blockProfileRate)
	}
	if *mutexProfileFraction < 0 {
		return pgwireCLIOptions{}, fmt.Errorf("invalid -mutex-profile-fraction %d: must be >= 0", *mutexProfileFraction)
	}
	if *maxMemoryBytes < 0 {
		return pgwireCLIOptions{}, fmt.Errorf("invalid -max-memory-bytes %d: must be >= 0", *maxMemoryBytes)
	}
	copyFromRoots, err := parseCopyFromRootsFlag(*copyFromRootsRaw)
	if err != nil {
		return pgwireCLIOptions{}, err
	}

	compProfile, compSet, err := parseCompressionProfileFlags(*compressionProfile, *compressionGoal)
	if err != nil {
		return pgwireCLIOptions{}, err
	}
	opts, err := durabilityOptions(*durability, *dir, *benchTuning)
	if err != nil {
		return pgwireCLIOptions{}, err
	}
	if compSet {
		opts.ValueLog.BalanceProfile = compProfile
		if *benchTuning {
			opts.ValueLog.CompressionGoal = treedb.CompressionGoalAuto
			opts.ValueLog.Compression = treedb.ValueLogCompressionAuto
		}
	}
	opts.DeferColumnAssetOpenChecksumVerify = !*verifyColumnAssetsOnOpen
	opts.MaxWALBytes = *maxWALBytes
	if *maxCOWGenBytes > 0 {
		opts.COWMemtableLimits.MaxGenerationBytes = *maxCOWGenBytes
	} else {
		opts.COWMemtableLimits.MaxGenerationBytes = treedb.StandaloneCOWMemtableLimits().MaxGenerationBytes
	}
	if err := opts.COWMemtableLimits.Validate(); err != nil {
		return pgwireCLIOptions{}, fmt.Errorf("invalid -max-cow-gen-bytes: %w", err)
	}
	docFormat, err := parseFormat(*format)
	if err != nil {
		return pgwireCLIOptions{}, err
	}
	eng, err := parseDefaultEngine(*defaultEngine)
	if err != nil {
		return pgwireCLIOptions{}, err
	}
	backendMode, err := parseStorageBackend(*storageBackend)
	if err != nil {
		return pgwireCLIOptions{}, err
	}
	if err := validateEngineDurability(eng, opts); err != nil {
		return pgwireCLIOptions{}, err
	}
	return pgwireCLIOptions{
		network:                   *network,
		addr:                      *addr,
		pprofAddr:                 *pprofAddr,
		blockProfileRate:          *blockProfileRate,
		mutexProfileFraction:      *mutexProfileFraction,
		storeOpts:                 opts,
		docFormat:                 docFormat,
		defaultEngine:             eng,
		storageBackend:            backendMode,
		defaultCompressionProfile: compProfile,
		maxFrameBytes:             *maxFrameBytes,
		maxMemoryBytes:            *maxMemoryBytes,
		maxConcurrentQueries:      *maxConcurrentQueries,
		goMemLimit:                *goMemLimit,
		allowCopyFromFile:         *allowCopyFromFile,
		copyFromRoots:             copyFromRoots,
		warmupCatalog:             *warmupCatalog,
	}, nil
}

func parseCompressionProfileFlags(profileRaw, goalRaw string) (treedb.CompressionBalanceProfile, bool, error) {
	pTrim := strings.TrimSpace(profileRaw)
	gTrim := strings.TrimSpace(goalRaw)
	if pTrim == "" && gTrim == "" {
		return treedb.CompressionBalanceAuto, false, nil
	}
	var (
		profile treedb.CompressionBalanceProfile
		has     bool
	)
	if pTrim != "" {
		p, err := treedb.ParseCompressionBalanceProfile(pTrim)
		if err != nil {
			return treedb.CompressionBalanceAuto, false, fmt.Errorf("invalid -compression-profile %q: %w", profileRaw, err)
		}
		profile = p
		has = true
	}
	if gTrim != "" {
		g, err := treedb.ParseCompressionBalanceProfile(gTrim)
		if err != nil {
			return treedb.CompressionBalanceAuto, false, fmt.Errorf("invalid -compression-goal %q: %w", goalRaw, err)
		}
		if has && g != profile {
			return treedb.CompressionBalanceAuto, false, fmt.Errorf("conflicting -compression-profile (%s) and -compression-goal (%s)", profile, g)
		}
		profile = g
	}
	return profile, true, nil
}

func validatePGWirePprofAddr(addr string) error {
	if addr == "" {
		return nil
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("invalid -pprof-addr %q: %w", addr, err)
	}
	if port == "" {
		return fmt.Errorf("invalid -pprof-addr %q: missing port", addr)
	}
	if !strings.EqualFold(host, "localhost") {
		ip := net.ParseIP(host)
		if ip == nil || !ip.IsLoopback() {
			return fmt.Errorf("invalid -pprof-addr %q: must be loopback", addr)
		}
	}
	return nil
}

func newPGWirePprofMux() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	return mux
}

type pgwirePprofServer struct {
	ln     net.Listener
	srv    *http.Server
	done   chan error
	closed sync.Once
	err    error
}

func startPGWirePprofServer(addr string) (*pgwirePprofServer, error) {
	if addr == "" {
		return nil, nil
	}
	if err := validatePGWirePprofAddr(addr); err != nil {
		return nil, err
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("listen pprof %s: %w", addr, err)
	}
	srv := &http.Server{
		Addr:              ln.Addr().String(),
		Handler:           newPGWirePprofMux(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	done := make(chan error, 1)
	go func() {
		err := srv.Serve(ln)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		done <- err
	}()
	return &pgwirePprofServer{
		ln:   ln,
		srv:  srv,
		done: done,
	}, nil
}

func (p *pgwirePprofServer) Addr() string {
	if p == nil || p.ln == nil {
		return ""
	}
	return p.ln.Addr().String()
}

func (p *pgwirePprofServer) Close() error {
	if p == nil {
		return nil
	}
	p.closed.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		shutdownErr := p.srv.Shutdown(ctx)
		if errors.Is(shutdownErr, http.ErrServerClosed) {
			shutdownErr = nil
		}
		if shutdownErr != nil {
			shutdownErr = errors.Join(shutdownErr, p.srv.Close())
		}
		serveErr := <-p.done
		p.err = errors.Join(shutdownErr, serveErr)
	})
	return p.err
}

func run(args []string) (retErr error) {
	cfg, err := parsePGWireArgs(args)
	if err != nil {
		return err
	}
	applyPGWireGoMemLimit(cfg.goMemLimit)

	if cfg.blockProfileRate > 0 {
		runtime.SetBlockProfileRate(cfg.blockProfileRate)
	}
	if cfg.mutexProfileFraction > 0 {
		runtime.SetMutexProfileFraction(cfg.mutexProfileFraction)
	}
	if cfg.pprofAddr != "" {
		pprofSrv, err := startPGWirePprofServer(cfg.pprofAddr)
		if err != nil {
			return err
		}
		defer func() {
			if closeErr := pprofSrv.Close(); closeErr != nil {
				retErr = errors.Join(retErr, fmt.Errorf("close pprof server: %w", closeErr))
			}
		}()
		fmt.Fprintf(os.Stderr, "treedb-pgwire: pprof listening on http://%s/debug/pprof/\n", pprofSrv.Addr())
	}

	mgr, owner, err := openPGWireStoreForMode(cfg.defaultEngine, cfg.storageBackend, cfg.storeOpts)
	if err != nil {
		return err
	}
	if cfg.warmupCatalog {
		if err := warmPGWireCatalogMetadata(mgr, defaultPGWireCatalogWarmupTimeout, defaultPGWireCatalogWarmupMaxCollections); err != nil {
			return errors.Join(err, closePGWireStack(nil, mgr, owner))
		}
	}

	srv := pgwire.New(mgr, cfg.serverConfig())

	ln, err := srv.Listen(cfg.network, cfg.addr)
	if err != nil {
		return errors.Join(
			fmt.Errorf("listen %s %s: %w", cfg.network, cfg.addr, err),
			closePGWireStack(srv, mgr, owner),
		)
	}

	// Print bound address on stdout for harnesses (e.g., when -addr 127.0.0.1:0).
	fmt.Fprintln(os.Stdout, ln.Addr().String())

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- srv.Serve(ln)
	}()

	select {
	case <-ctx.Done():
		srvCloseErr := srv.Close()
		sErr := <-serveErr
		if errors.Is(sErr, net.ErrClosed) {
			sErr = nil
		}
		return errors.Join(sErr, srvCloseErr, closePGWireStack(nil, mgr, owner))
	case sErr := <-serveErr:
		return errors.Join(sErr, closePGWireStack(srv, mgr, owner))
	}
}

func resolvePGWireDurabilityProfile(mode string) (treedb.Profile, error) {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "durable", "command-wal-durable", "command_wal_durable":
		return treedb.ProfileCommandWALDurable, nil
	case "relaxed", "command-wal-relaxed", "command_wal_relaxed":
		return treedb.ProfileCommandWALRelaxed, nil
	case "fast", "no-wal-fast", "no_wal_fast":
		return treedb.ProfileNoWALFast, nil
	default:
		return "", fmt.Errorf("unsupported -durability %q (expected durable, command-wal-durable, relaxed, command-wal-relaxed, fast, or no-wal-fast)", mode)
	}
}

func durabilityOptions(mode, dir string, benchTuning bool) (treedb.Options, error) {
	profile, err := resolvePGWireDurabilityProfile(mode)
	if err != nil {
		return treedb.Options{}, err
	}
	opts := treedb.OptionsForSemantic(profile, dir)
	limits := treedb.StandaloneCOWMemtableLimits()
	limits.MaxGenerationBytes = defaultPGWireMaxCOWGenBytes
	opts.COWMemtableLimits = limits
	opts.MaxWALBytes = defaultPGWireMaxWALBytes
	opts.FreshSystemPagerLeaves = profile != treedb.ProfileCommandWALDurable
	opts.FreshRelaxedStandaloneWALStream = profile == treedb.ProfileCommandWALRelaxed
	if benchTuning {
		opts.ValueLog.PointerThreshold = 1536
		opts.ValueLog.Compression = treedb.ValueLogCompressionOff
		opts.ValueLog.CompressionGoal = treedb.CompressionGoalOff
		opts.MemtableMode = "cow_btree"
		opts.IndexOuterLeavesInValueLog = false
		opts.LeafPageReadCacheEntries = -1
		opts.MemtableShards = 1
	}
	return opts, nil
}

type closerFunc func() error

func (f closerFunc) Close() error {
	if f == nil {
		return nil
	}
	return f()
}

func resolvePGWireBackendOnly(defaultEngine, storageBackend string) (bool, error) {
	mode, err := parseStorageBackend(storageBackend)
	if err != nil {
		return false, err
	}
	switch mode {
	case "native":
		return false, nil
	case "backend-only":
		return true, nil
	case "auto":
		return defaultEngine == "column" || defaultEngine == "hybrid", nil
	default:
		return false, fmt.Errorf("unsupported -storage-backend %q (expected auto, native, or backend-only)", storageBackend)
	}
}

func openPGWireStoreForEngine(defaultEngine string, opts treedb.Options) (*collections.CollectionManager, io.Closer, error) {
	return openPGWireStoreForMode(defaultEngine, "auto", opts)
}

func openPGWireStoreForMode(defaultEngine, storageBackend string, opts treedb.Options) (*collections.CollectionManager, io.Closer, error) {
	backendOnly, err := resolvePGWireBackendOnly(defaultEngine, storageBackend)
	if err != nil {
		return nil, nil, err
	}
	if backendOnly {
		backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
		if err != nil {
			if strings.Contains(err.Error(), "has no persisted durability_profile") {
				return nil, nil, fmt.Errorf("open treedb backend: %w (pre-alpha data directory created before durability-profile unification; export existing data and rebuild into a fresh -dir — see docs/guides/pgwire-quickstart.md)", err)
			}
			return nil, nil, fmt.Errorf("open treedb backend: %w", err)
		}
		mgr := collections.NewCollectionManager(backend)
		if _, _, err := mgr.ListCollectionsBounded(1); err != nil {
			return nil, nil, errors.Join(fmt.Errorf("preflight collections catalog: %w", err), mgr.Close(), cleanup())
		}
		return mgr, closerFunc(cleanup), nil
	}
	return openPGWireStore(opts)
}

func openPGWireStore(opts treedb.Options) (*collections.CollectionManager, *treedb.DB, error) {
	owner, err := treedb.Open(opts)
	if err != nil {
		if strings.Contains(err.Error(), "has no persisted durability_profile") {
			return nil, nil, fmt.Errorf("open treedb native owner: %w (pre-alpha data directory created before durability-profile unification; export existing data and rebuild into a fresh -dir — see docs/guides/pgwire-quickstart.md)", err)
		}
		return nil, nil, fmt.Errorf("open treedb native owner: %w", err)
	}
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		return nil, nil, errors.Join(fmt.Errorf("activate native semantic backend: %w", err), owner.Close())
	}
	mgr := collections.NewCollectionManager(backend)
	if _, _, err := mgr.ListCollectionsBounded(1); err != nil {
		if errors.Is(err, backenddb.ErrNativeSemanticUnsupported) && !strings.Contains(err.Error(), "retired or ambiguous") {
			return nil, nil, errors.Join(
				fmt.Errorf("preflight collections catalog: %w (if this directory contains column/hybrid schemas created under -storage-backend=auto or -storage-backend=backend-only, retry with that mode; native mode is not an in-place migration)", err),
				mgr.Close(),
				owner.Close(),
			)
		}
		return nil, nil, errors.Join(fmt.Errorf("preflight collections catalog: %w", err), mgr.Close(), owner.Close())
	}
	return mgr, owner, nil
}

// warmPGWireCatalogMetadata preloads bounded collection catalog metadata,
// active column manifests, and compact ColumnGenerationSummary sidecars before
// the server accepts client connections. It is strictly metadata-only (zero
// .tca part opens) and fails closed on corrupt manifests or summary sidecars;
// a bounded startup timeout logs a warning and continues with lazy loading.
func warmPGWireCatalogMetadata(mgr *collections.CollectionManager, timeout time.Duration, maxCollections int) error {
	if mgr == nil {
		return nil
	}
	if timeout <= 0 {
		timeout = defaultPGWireCatalogWarmupTimeout
	}
	if maxCollections <= 0 {
		maxCollections = defaultPGWireCatalogWarmupMaxCollections
	}
	warmCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	err := mgr.WarmColumnMetadata(warmCtx, maxCollections)
	if errors.Is(err, context.DeadlineExceeded) || (err == nil && errors.Is(warmCtx.Err(), context.DeadlineExceeded)) {
		fmt.Fprintf(os.Stderr, "treedb-pgwire: startup catalog warmup timed out after %v; continuing with lazy metadata load\n", timeout)
		return nil
	}
	if err != nil {
		return fmt.Errorf("warmup catalog metadata: %w", err)
	}
	return nil
}

// closePGWireStack closes srv, mgr, and store in deterministic order, always
// attempting every non-nil closer and joining all non-nil errors.
func closePGWireStack(srv io.Closer, mgr io.Closer, store io.Closer) error {
	var errs []error
	if srv != nil {
		if err := srv.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close pgwire server: %w", err))
		}
	}
	if mgr != nil {
		if err := mgr.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close collection manager: %w", err))
		}
	}
	if store != nil {
		if err := store.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close treedb owner: %w", err))
		}
	}
	return errors.Join(errs...)
}

func parseFormat(raw string) (collections.DocumentFormat, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "template-v1", "template_v1":
		return collections.DocumentFormatTemplateV1, nil
	case "json":
		return collections.DocumentFormatJSON, nil
	case "bson":
		return collections.DocumentFormatBSON, nil
	default:
		return "", fmt.Errorf("unsupported -format %q (expected template-v1, json, or bson)", raw)
	}
}

func parseDefaultEngine(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "auto", "document", "row", "column", "hybrid", "vector":
		return strings.ToLower(strings.TrimSpace(raw)), nil
	default:
		return "", fmt.Errorf("unsupported -default-engine %q (expected auto, document, row, column, hybrid, or vector)", raw)
	}
}

func parseStorageBackend(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "auto":
		return "auto", nil
	case "native":
		return "native", nil
	case "backend-only", "backend_only":
		return "backend-only", nil
	default:
		return "", fmt.Errorf("unsupported -storage-backend %q (expected auto, native, or backend-only)", raw)
	}
}

func validateEngineDurability(engine string, opts treedb.Options) error {
	if engine == "column" && (!opts.CommandWAL || opts.Durability != treedb.DurabilityDurable) {
		return fmt.Errorf("-default-engine column requires -durability durable or command-wal-durable (typed column-store writes require durable mode with Command WAL enabled)")
	}
	return nil
}
