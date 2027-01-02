package pgwire

import (
	"context"
	"crypto/rand"
	stdsql "database/sql"
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"

	"treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/query"
	tdbsql "treedb.dev/sql"
)

// Config configures a PostgreSQL Wire Protocol v3 Server.
type Config struct {
	// DefaultEngine, when non-empty and not "auto" (e.g. "row", "column", "hybrid", "vector", "document"),
	// is automatically injected into CREATE TABLE statements that omit an explicit ENGINE clause.
	DefaultEngine string

	// DefaultFormat sets the default DocumentFormat for auto-created document collections.
	DefaultFormat collections.DocumentFormat

	// DefaultCompressionProfile sets the default CompressionBalanceProfile for
	// CREATE TABLE statements that omit an explicit compression_profile or
	// compression_goal option.
	DefaultCompressionProfile treedb.CompressionBalanceProfile

	// MaxFrameBytes bounds incoming PG wire message lengths (defaults to 64 MiB).
	MaxFrameBytes int

	// MaxMemoryBytes sets the per-query memory budget in bytes for SQL sessions
	// opened by the server. Values <= 0 use the engine default (64 MiB).
	MaxMemoryBytes int64

	// MaxConcurrentQueries limits the number of concurrently executing heavy
	// queries via a FIFO admission semaphore. Values <= 0 disable the cap
	// (unlimited concurrency). Lightweight healthcheck, session, and
	// transaction-control statements always bypass the gate.
	MaxConcurrentQueries int

	// SharedQueryMemoryPoolBytes sets an optional process-wide query memory pool
	// ceiling in bytes shared across concurrently admitted heavy queries. When
	// > 0 and active admitted queries >= 2, each admitted query without an
	// explicit session SET max_memory_bytes override is capped to
	// min(MaxMemoryBytes, SharedQueryMemoryPoolBytes / activeAdmitted). A solo
	// admitted query (or unadmitted lightweight statement) keeps MaxMemoryBytes.
	SharedQueryMemoryPoolBytes int64

	// SQLOptions are forwarded to tdbsql.OpenDB when DB is nil.
	SQLOptions []tdbsql.Option

	// AllowCopyFromFile enables server-side `COPY <table> FROM '<path_or_glob>'`.
	// Disabled (fail-closed) by default for untrusted remote connections.
	AllowCopyFromFile bool

	// CopyFromRoots restricts `COPY <table> FROM '<path_or_glob>'` to files whose
	// symlink-resolved canonical paths reside within one of these directories.
	CopyFromRoots []string

	// DB optionally overrides the *sql.DB used by the server (e.g., for testing
	// custom drivers or mock transaction semantics). When set, Server.Close does
	// not close DB.
	DB *stdsql.DB
}

type backendKey struct {
	pid    int32
	secret int32
}

// Server implements a pure-Go PostgreSQL Wire Protocol v3 server backed by TreeDB/sql.
type Server struct {
	mgr       *collections.CollectionManager
	connector *tdbsql.Connector
	db        *stdsql.DB
	ownsDB    bool
	cfg       Config
	admission *queryAdmissionGate
	nextPID   atomic.Int32
	baseCtx   context.Context
	cancelFn  context.CancelFunc

	mu       sync.Mutex
	ln       net.Listener
	closed   bool
	conns    map[net.Conn]struct{}
	backends map[backendKey]*connHandler

	wg        sync.WaitGroup
	closeOnce sync.Once
}

// New creates a new PG wire v3 Server backed by mgr.
func New(mgr *collections.CollectionManager, cfg Config) *Server {
	if cfg.MaxFrameBytes <= 0 {
		cfg.MaxFrameBytes = DefaultMaxFrameBytes
	}
	cfg.DefaultEngine = strings.ToLower(strings.TrimSpace(cfg.DefaultEngine))

	var (
		db        *stdsql.DB
		connector *tdbsql.Connector
		ownsDB    bool
	)
	if cfg.DB != nil {
		db = cfg.DB
	} else if mgr != nil {
		opts := make([]tdbsql.Option, 0, len(cfg.SQLOptions)+5)
		if cfg.DefaultFormat != "" {
			opts = append(opts, tdbsql.WithDefaultFormat(cfg.DefaultFormat))
		}
		if cfg.DefaultCompressionProfile != treedb.CompressionBalanceAuto {
			opts = append(opts, tdbsql.WithDefaultCompressionProfile(cfg.DefaultCompressionProfile))
		}
		opts = append(opts, cfg.SQLOptions...)
		if cfg.MaxMemoryBytes > 0 {
			opts = append(opts, tdbsql.WithMaxMemoryBytes(cfg.MaxMemoryBytes))
		}
		// Apply server-level COPY FROM security guardrails last so cfg.SQLOptions
		// cannot relax AllowCopyFromFile or CopyFromRoots.
		opts = append(opts, tdbsql.WithAllowCopyFromFile(cfg.AllowCopyFromFile))
		opts = append(opts, tdbsql.WithCopyFromRoots(cfg.CopyFromRoots))
		connector = tdbsql.NewConnector(mgr, opts...)
		db = stdsql.OpenDB(connector)
		ownsDB = true
	}

	ctx, cancel := context.WithCancel(context.Background())
	s := &Server{
		mgr:       mgr,
		connector: connector,
		db:        db,
		ownsDB:    ownsDB,
		cfg:       cfg,
		admission: newQueryAdmissionGateWithPool(cfg.MaxConcurrentQueries, cfg.SharedQueryMemoryPoolBytes),
		baseCtx:   ctx,
		cancelFn:  cancel,
		conns:     make(map[net.Conn]struct{}),
		backends:  make(map[backendKey]*connHandler),
	}
	s.nextPID.Store(1000)
	return s
}

// Listen creates a TCP or Unix domain socket listener. For Unix sockets, any
// stale socket file at addr is safely removed only if it is actually a socket.
// A Server supports at most one active listener.
func (s *Server) Listen(network, addr string) (net.Listener, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, net.ErrClosed
	}
	if s.ln != nil {
		s.mu.Unlock()
		return nil, errors.New("pgwire: server is already listening")
	}
	s.mu.Unlock()

	switch network {
	case "tcp", "tcp4", "tcp6":
	case "unix":
		if addr == "" {
			return nil, errors.New("pgwire: unix socket address cannot be empty")
		}
		if fi, err := os.Lstat(addr); err == nil {
			if fi.Mode()&os.ModeSocket == 0 {
				return nil, fmt.Errorf("pgwire: refusing to remove non-socket path %q", addr)
			}
			probeConn, dialErr := net.DialTimeout("unix", addr, 200*time.Millisecond)
			if dialErr == nil {
				_ = probeConn.Close()
				return nil, fmt.Errorf("pgwire: unix socket %q is already in use", addr)
			}
			if isUnixSocketConnRefused(dialErr) {
				if err := os.Remove(addr); err != nil && !os.IsNotExist(err) {
					return nil, fmt.Errorf("pgwire: remove stale unix socket %q: %w", addr, err)
				}
			} else if !errors.Is(dialErr, os.ErrNotExist) {
				return nil, fmt.Errorf("pgwire: probe existing unix socket %q: %w", addr, dialErr)
			}
		} else if !os.IsNotExist(err) {
			return nil, fmt.Errorf("pgwire: stat unix socket %q: %w", addr, err)
		}
	default:
		return nil, fmt.Errorf("pgwire: unsupported network %q (expected tcp or unix)", network)
	}

	ln, err := net.Listen(network, addr)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = ln.Close()
		return nil, net.ErrClosed
	}
	if s.ln != nil {
		s.mu.Unlock()
		_ = ln.Close()
		return nil, errors.New("pgwire: server is already listening")
	}
	s.ln = ln
	s.mu.Unlock()
	return ln, nil
}

// isUnixSocketConnRefused reports whether dialing an existing unix socket path
// failed with connection refused, including Windows WSAECONNREFUSED (10061),
// which does not match syscall.ECONNREFUSED in Go's stdlib syscall package.
func isUnixSocketConnRefused(err error) bool {
	if errors.Is(err, syscall.ECONNREFUSED) {
		return true
	}
	const wsaeconnrefused = syscall.Errno(10061)
	return runtime.GOOS == "windows" && errors.Is(err, wsaeconnrefused)
}

// Addr returns the bound listener address, or nil if not listening.
func (s *Server) Addr() net.Addr {
	s.mu.Lock()
	ln := s.ln
	s.mu.Unlock()
	if ln == nil {
		return nil
	}
	return ln.Addr()
}

// ListenAndServe listens on network/addr and serves PG wire connections until Close.
func (s *Server) ListenAndServe(network, addr string) error {
	ln, err := s.Listen(network, addr)
	if err != nil {
		return err
	}
	return s.Serve(ln)
}

// Serve accepts connections on ln until Close is called or ln returns a fatal error.
func (s *Server) Serve(ln net.Listener) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	if s.ln == nil {
		s.ln = ln
	} else if s.ln != ln {
		s.mu.Unlock()
		return errors.New("pgwire: server is already serving a different listener")
	}
	s.mu.Unlock()

	for {
		conn, err := ln.Accept()
		if err != nil {
			s.mu.Lock()
			closed := s.closed
			s.mu.Unlock()
			if closed || errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		if tc, ok := conn.(*net.TCPConn); ok {
			_ = tc.SetNoDelay(true)
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			_ = conn.Close()
			return nil
		}
		s.conns[conn] = struct{}{}
		s.wg.Add(1)
		s.mu.Unlock()

		go s.serveConn(conn)
	}
}

// Close stops accepting new connections, cancels active queries, closes all
// active client connections, and waits for handler goroutines to drain.
func (s *Server) Close() error {
	var firstErr error
	s.closeOnce.Do(func() {
		s.cancelFn()

		s.mu.Lock()
		s.closed = true
		ln := s.ln
		conns := make([]net.Conn, 0, len(s.conns))
		for c := range s.conns {
			conns = append(conns, c)
		}
		backends := make([]*connHandler, 0, len(s.backends))
		for _, h := range s.backends {
			backends = append(backends, h)
		}
		s.mu.Unlock()

		if ln != nil {
			if err := ln.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
				firstErr = err
			}
		}
		for _, h := range backends {
			h.cancelActiveQuery()
		}
		for _, c := range conns {
			_ = c.Close()
		}
		s.wg.Wait()

		if s.ownsDB && s.db != nil {
			if err := s.db.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	})
	return firstErr
}

func (s *Server) cancelBackend(pid, secret int32) {
	s.mu.Lock()
	h := s.backends[backendKey{pid: pid, secret: secret}]
	s.mu.Unlock()
	if h != nil {
		h.cancelActiveQuery()
	}
}

func (s *Server) serveConn(nc net.Conn) {
	defer s.wg.Done()
	defer func() {
		s.mu.Lock()
		delete(s.conns, nc)
		s.mu.Unlock()
		_ = nc.Close()
	}()

	wc := newWireConn(nc, s.cfg.MaxFrameBytes)

	// Startup handshake (handles SSLRequest, GSSENCRequest, CancelRequest, StartupMessage).
	var startup startupPacket
	for {
		pkt, err := wc.readStartupPacket()
		if err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
				pgErr := MapError(err)
				_ = wc.writeErrorResponse(pgErr.Code, pgErr.Message)
				_ = wc.flush()
			}
			return
		}
		switch pkt.code {
		case SSLRequestCode, GSSENCRequestCode:
			if err := wc.writeRawByte('N'); err != nil {
				return
			}
			if err := wc.flush(); err != nil {
				return
			}
			continue
		case CancelRequestCode:
			s.cancelBackend(pkt.pid, pkt.secret)
			return
		case ProtocolVersion30:
			startup = pkt
		default:
			_ = wc.writeErrorResponse(SQLStateProtocolViolation, "unsupported protocol version")
			_ = wc.flush()
			return
		}
		break
	}

	pid := s.nextPID.Add(1)
	secret := randomSecret()
	key := backendKey{pid: pid, secret: secret}

	var (
		sqlConn    *stdsql.Conn
		directSess *tdbsql.DirectSession
	)
	if s.connector != nil {
		var err error
		directSess, err = s.connector.OpenDirectSession()
		if err != nil {
			pgErr := MapError(err)
			_ = wc.writeErrorResponse(pgErr.Code, pgErr.Message)
			_ = wc.flush()
			return
		}
	} else if s.db != nil {
		var err error
		sqlConn, err = s.db.Conn(s.baseCtx)
		if err != nil {
			pgErr := MapError(err)
			_ = wc.writeErrorResponse(pgErr.Code, pgErr.Message)
			_ = wc.flush()
			return
		}
	}

	h := &connHandler{
		srv:        s,
		nc:         nc,
		wc:         wc,
		sqlConn:    sqlConn,
		directSess: directSess,
		pid:        pid,
		secret:     secret,
		txState:    'I',
		params:     startup.params,
		session: map[string]string{
			"server_version":              "17.0 (TreeDB)",
			"client_encoding":             "UTF8",
			"server_encoding":             "UTF8",
			"standard_conforming_strings": "on",
			"integer_datetimes":           "on",
			"datestyle":                   "ISO, MDY",
			"timezone":                    "UTC",
			"bytea_output":                "hex",
			"fsync":                       "on",
			"synchronous_commit":          "on",
			"full_page_writes":            "on",
		},
		stmts:   make(map[string]*preparedStmt),
		portals: make(map[string]*portal),
	}
	if app, ok := startup.params["application_name"]; ok && app != "" {
		h.session["application_name"] = app
	}
	h.dbName = h.databaseName()
	h.rawBaseCtx = tdbsql.WithAdvisoryDisconnectCheck(
		s.baseCtx,
		func() bool { return connDisconnected(h.nc) },
	)
	_ = h.baseDatabaseCtx()

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		h.cleanup()
		return
	}
	s.backends[key] = h
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		delete(s.backends, key)
		s.mu.Unlock()
		h.cleanup()
	}()

	// Send startup confirmation messages.
	if err := h.sendStartupResponse(); err != nil {
		return
	}

	h.runLoop()
}

func randomSecret() int32 {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		return 0x54444231
	}
	v := int32(binary.BigEndian.Uint32(b[:]))
	if v == 0 {
		v = 1
	}
	return v
}

type stmtKind uint8

const (
	stmtKindEmpty stmtKind = iota
	stmtKindQuery
	stmtKindExec
	stmtKindSession
	stmtKindTxn
	stmtKindCopy
)

type preparedStmt struct {
	// Owned by the connection goroutine. One reference per statement map
	// entry and one per successful Bind, including suspended portals.
	refs             int
	name             string
	rawSQL           string
	rewrittenSQL     string
	ast              tdbsql.Stmt
	stmt             *stdsql.Stmt
	paramOIDs        []uint32
	anyArrayParams   []bool
	cols             []colDesc
	returnsRows      bool
	kind             stmtKind
	tag              string // fixed tag like "CREATE TABLE" or prefix like "SELECT "
	tagHasCount      bool
	checkColumnNames bool

	// Precomputed StreamSelect eligibility and column projection metadata
	// populated once at Parse time; live RowSchema OIDs are still validated on
	// every Execute via validateStreamSelectCols.
	streamSel            *tdbsql.SelectStmt
	isSimpleStreamSelect bool
	isSimpleStreamStar   bool
	simpleStreamColNames []string
}

func initStreamSelectMeta(ps *preparedStmt) {
	if ps == nil || !ps.returnsRows || len(ps.cols) == 0 {
		return
	}
	sel, ok := ps.ast.(*tdbsql.SelectStmt)
	if !ok || sel == nil {
		return
	}
	if sel.Explain || sel.HasExtended || sel.Distinct || len(sel.With) > 0 ||
		sel.From.Name == "" || sel.From.Subquery != nil ||
		sel.Join != nil || len(sel.ExtraJoins) > 0 || sel.Unnest != nil {
		return
	}
	ps.streamSel = sel
	if len(sel.Select) == 1 && sel.Select[0].Star {
		ps.isSimpleStreamStar = true
		return
	}
	if len(sel.Select) != len(ps.cols) {
		return
	}
	colNames := make([]string, len(sel.Select))
	for i, item := range sel.Select {
		if item.Star {
			return
		}
		id, ok := item.Expr.(*tdbsql.IdentExpr)
		if !ok || len(id.Parts) == 0 {
			return
		}
		if len(id.Parts) == 1 {
			colNames[i] = id.Parts[0]
		} else if len(id.Parts) == 2 && (id.Parts[0] == sel.From.Name || (sel.From.Alias != "" && id.Parts[0] == sel.From.Alias)) {
			colNames[i] = id.Parts[1]
		} else {
			return
		}
	}
	ps.simpleStreamColNames = colNames
	ps.isSimpleStreamSelect = true
}

func (ps *preparedStmt) release() {
	ps.refs--
	if ps.refs == 0 && ps.stmt != nil {
		_ = ps.stmt.Close()
		ps.stmt = nil
	}
}

type portal struct {
	name             string
	ps               *preparedStmt
	args             []any
	streamParams     []tdbsql.ParamValue
	paramArena       []byte
	hasStreamParams  bool
	argsMaterialized bool
	cols             []colDesc
	rows             *stdsql.Rows
	directRows       *tdbsql.DirectRows
	rowsSent         int64
	completed        bool
	owner            *connHandler
	rowCancel        context.CancelFunc
	rowCancelID      uint64
	savepointDepth   int
	budgetRelease    func()
	budgetGrant      int64
}

func (p *portal) materializeArgs() {
	if !p.hasStreamParams || p.argsMaterialized {
		return
	}
	n := len(p.streamParams)
	if cap(p.args) < n {
		p.args = make([]any, n)
	} else {
		if n < len(p.args) {
			clear(p.args[n:])
		}
		p.args = p.args[:n]
	}
	for i, pv := range p.streamParams {
		v := pv.Val
		switch v.Kind {
		case query.KindMissing, query.KindNull:
			p.args[i] = nil
		case query.KindBool:
			p.args[i] = v.Bool
		case query.KindInt64:
			p.args[i] = v.I64
		case query.KindUint64:
			p.args[i] = int64(v.U64)
		case query.KindFloat64:
			p.args[i] = v.F64
		case query.KindString:
			if len(v.Bytes) == 0 {
				p.args[i] = ""
			} else {
				p.args[i] = string(v.Bytes)
			}
		case query.KindBytes:
			cp := make([]byte, len(v.Bytes))
			copy(cp, v.Bytes)
			p.args[i] = cp
		default:
			p.args[i] = nil
		}
	}
	p.argsMaterialized = true
}

// Row exhaustion leaves the portal available for Describe and Execute.
func (p *portal) drop() {
	p.closeRows()
	if p.ps != nil {
		p.ps.release()
		p.ps = nil
	}
}

func (p *portal) closeRows() {
	if p.directRows != nil {
		_ = p.directRows.Close()
		p.directRows = nil
	}
	if p.rows != nil {
		_ = p.rows.Close()
		p.rows = nil
	}
	if p.rowCancel != nil {
		rowCancel := p.rowCancel
		rowCancelID := p.rowCancelID
		p.rowCancel = nil
		p.rowCancelID = 0
		if c := p.owner; c != nil {
			c.clearActiveCancelID(rowCancelID)
		}
		rowCancel()
	}
	p.releaseBudget()
}

func (p *portal) releaseBudget() {
	if p == nil || p.budgetRelease == nil {
		return
	}
	rel := p.budgetRelease
	p.budgetRelease = nil
	p.budgetGrant = 0
	rel()
}

const (
	SQLStateInvalidCursorName    = "34000"
	SQLStateActiveSQLTransaction = "25001"
)

type localSessionUndoEntry struct {
	savepointDepth int
	key            string
	prevVal        string
	hadPrev        bool
	local          bool
}

func cloneTxOptions(opts *stdsql.TxOptions) *stdsql.TxOptions {
	if opts == nil {
		return &stdsql.TxOptions{}
	}
	cp := *opts
	return &cp
}

func (c *connHandler) setTxOpts(opts stdsql.TxOptions) {
	c.txOptsStorage = opts
	c.txOpts = &c.txOptsStorage
}

type reusableCancelSlot struct {
	parent   context.Context
	ctx      context.Context
	cancel   context.CancelFunc
	canceled bool
}

func noopActiveCancel() {}

type connHandler struct {
	srv               *Server
	nc                net.Conn
	wc                *wireConn
	sqlConn           *stdsql.Conn
	directSess        *tdbsql.DirectSession
	directTx          bool
	directImplicit    bool
	tx                *stdsql.Tx
	txOpts            *stdsql.TxOptions
	txOptsStorage     stdsql.TxOptions
	implicitTx        *stdsql.Tx
	implicitIsolation stdsql.IsolationLevel
	implicitAdvExit   func()
	isolation         isolationSettings
	pid               int32
	secret            int32

	txState             byte // 'I' idle, 'T' in txn, 'E' failed txn
	txHasExecutedQuery  bool
	txAbortedByDeadlock bool
	skipUntilSync       bool
	discardTrailingCopy bool

	params              map[string]string
	session             map[string]string
	hasCustomSearchPath bool
	searchPathTouched   bool
	inImplicitBatch     bool
	oomNotified         bool
	admittedQueryMaxMem atomic.Int64
	localSessionUndo    []localSessionUndoEntry
	dbName              string
	rawBaseCtx          context.Context
	dbCtx               context.Context
	dbBatchCtx          context.Context
	dbCtxName           string

	// Cached bound method-value session callbacks and composed query context to
	// avoid per-statement closure and context.WithValue allocations on hot paths.
	lookupSessionParamFn     func(string) (string, bool)
	setSessionParamFn        func(name, value string, isLocal, reset bool) (string, error)
	flushBufferedRepliesFn   func() error
	activeCtx                context.Context
	activeCtxDB              string
	activeCtxImplicit        bool
	cachedQueryParent        context.Context
	cachedQueryDB            string
	cachedQueryImplicitBatch bool
	cachedQueryCtx           context.Context

	stmts          map[string]*preparedStmt
	portals        map[string]*portal
	unnamedPortal  portal
	savepointNames []string

	// Reusable per-connection row scanning buffers to avoid per-row allocs.
	scanVals []any
	scanPtrs []any

	// Reusable DirectSession scratch buffers and QueryDirect callback state.
	namedArgsBuf          []driver.NamedValue
	directRowBuf          []query.Value
	simpleColsBuf         []colDesc
	simpleAutoParams      []tdbsql.ParamValue
	simpleAutoTplBuf      []byte
	directQueryAST        tdbsql.Stmt
	directQueryCols       []colDesc
	directQueryHeaderSent bool
	directQueryWireErr    error
	directOnColsFn        func(cols []string) error
	directOnRowFn         func(vals []query.Value) error

	// Reusable StreamSelect callback state to avoid per-Execute closure allocs.
	streamPortal     *portal
	streamRows       int64
	streamWireErr    error
	streamValidateFn func(cols []string, schema *collections.RowSchema) bool
	streamEmitFn     func(vals []query.Value) error

	activeMu       sync.Mutex
	activeCancel   context.CancelFunc
	activeCancelID uint64
	nextCancelID   uint64
	activeIsBatch  bool
	connCancelSlot reusableCancelSlot
	connBatchSlot  reusableCancelSlot

	disconnectMu           sync.Mutex
	disconnectTimer        *time.Timer
	disconnectGen          uint64
	disconnectCompletedGen uint64
	disconnectActive       bool
	disconnectArmed        bool
	disconnectInterval     time.Duration
	disconnectStopCh       chan struct{}
	disconnectDoneCh       chan struct{}
}

var (
	// disconnectPollGrace is the delay before starting peer-disconnect polling
	// for an active query so fast queries incur zero goroutine/syscall overhead.
	disconnectPollGrace = 250 * time.Millisecond
	// disconnectPollInterval is the cadence for checking connDisconnected once
	// an active query runs past disconnectPollGrace.
	disconnectPollInterval = 250 * time.Millisecond
)

func (c *connHandler) databaseName() string {
	if c != nil {
		if c.dbName != "" {
			return c.dbName
		}
		if dbName := c.params["database"]; dbName != "" {
			return dbName
		}
	}
	return "treedb"
}

func (c *connHandler) ensureSessionParamFns() {
	if c.lookupSessionParamFn == nil {
		c.lookupSessionParamFn = c.lookupSessionParam
	}
	if c.setSessionParamFn == nil {
		c.setSessionParamFn = c.setSessionParam
	}
	if c.flushBufferedRepliesFn == nil {
		c.flushBufferedRepliesFn = c.flushBufferedReplies
	}
}

func (c *connHandler) flushBufferedReplies() error {
	if c == nil || c.wc == nil || c.wc.w == nil || c.wc.w.Buffered() == 0 {
		return nil
	}
	return c.wc.flush()
}

func (c *connHandler) baseDatabaseCtx() context.Context {
	if c == nil {
		return tdbsql.WithDatabaseName(context.Background(), "treedb")
	}
	dbName := c.databaseName()
	if c.dbCtx != nil && c.dbCtxName == dbName {
		return c.dbCtx
	}
	c.ensureSessionParamFns()
	base := c.rawBaseCtx
	if base == nil {
		if c.srv != nil && c.srv.baseCtx != nil {
			base = c.srv.baseCtx
		} else {
			base = context.Background()
		}
	}
	ctx := tdbsql.WithDatabaseName(base, dbName)
	ctx = tdbsql.WithSessionParamLookup(ctx, c.lookupSessionParamFn)
	ctx = tdbsql.WithSessionParamSetter(ctx, c.setSessionParamFn)
	ctx = collections.WithBeforeLockWait(ctx, c.flushBufferedRepliesFn)
	c.dbCtx = ctx
	c.dbCtxName = dbName
	c.dbBatchCtx = tdbsql.WithImplicitBatch(ctx)
	c.resetReusableCancelSlots()
	if c.cachedQueryParent != nil {
		c.cachedQueryParent = nil
		c.cachedQueryCtx = nil
		c.cachedQueryDB = ""
		c.cachedQueryImplicitBatch = false
	}
	return ctx
}

func (c *connHandler) resetReusableCancelSlots() {
	c.activeMu.Lock()
	c1 := c.connCancelSlot.cancel
	c2 := c.connBatchSlot.cancel
	c.connCancelSlot = reusableCancelSlot{}
	c.connBatchSlot = reusableCancelSlot{}
	c.activeCancel = nil
	c.activeCancelID = 0
	c.activeMu.Unlock()
	if c1 != nil {
		c1()
	}
	if c2 != nil {
		c2()
	}
}

func (c *connHandler) beginActiveCtx() (context.Context, context.CancelFunc) {
	return c.beginActiveCtxForBatch(false)
}

func (c *connHandler) beginActiveCtxForBatch(implicitBatch bool) (context.Context, context.CancelFunc) {
	base := c.baseDatabaseCtx()
	if implicitBatch {
		base = c.dbBatchCtx
	}
	var staleCancel context.CancelFunc
	c.activeMu.Lock()
	slot := &c.connCancelSlot
	if implicitBatch {
		slot = &c.connBatchSlot
	}
	if slot.ctx == nil || slot.parent != base || slot.canceled || slot.ctx.Err() != nil {
		staleCancel = slot.cancel
		ctx, cancel := context.WithCancel(base)
		*slot = reusableCancelSlot{
			parent: base,
			ctx:    ctx,
			cancel: cancel,
		}
	}
	ctx := slot.ctx
	c.activeCancel = slot.cancel
	c.activeCancelID = 0
	c.activeIsBatch = implicitBatch
	c.activeMu.Unlock()
	if staleCancel != nil {
		staleCancel()
	}
	c.activeCtx = ctx
	c.activeCtxDB = c.dbCtxName
	c.activeCtxImplicit = implicitBatch
	c.startDisconnectWatchdog()
	return ctx, noopActiveCancel
}

func (c *connHandler) startDisconnectWatchdog() {
	if c == nil || c.nc == nil {
		return
	}
	if _, ok := c.nc.(syscall.Conn); !ok {
		return
	}
	if c.disconnectArmed {
		c.stopDisconnectWatchdog()
	}
	grace := disconnectPollGrace
	if grace <= 0 {
		grace = time.Millisecond
	}
	interval := disconnectPollInterval
	if interval <= 0 {
		interval = time.Millisecond
	}
	c.disconnectMu.Lock()
	c.disconnectGen++
	c.disconnectActive = true
	c.disconnectInterval = interval
	c.disconnectStopCh = nil
	c.disconnectDoneCh = nil
	c.disconnectMu.Unlock()

	c.disconnectArmed = true
	if c.disconnectTimer == nil {
		c.disconnectTimer = time.AfterFunc(grace, c.onDisconnectTimer)
	} else {
		c.disconnectTimer.Reset(grace)
	}
}

func (c *connHandler) stopDisconnectWatchdog() {
	if c == nil || !c.disconnectArmed {
		return
	}
	c.disconnectArmed = false
	if c.disconnectTimer != nil && c.disconnectTimer.Stop() {
		c.disconnectMu.Lock()
		c.disconnectActive = false
		c.disconnectMu.Unlock()
		return
	}

	c.disconnectMu.Lock()
	c.disconnectActive = false
	if c.disconnectStopCh != nil {
		close(c.disconnectStopCh)
		c.disconnectStopCh = nil
	}
	if c.disconnectCompletedGen == c.disconnectGen {
		c.disconnectMu.Unlock()
		return
	}
	if c.disconnectDoneCh == nil {
		c.disconnectDoneCh = make(chan struct{})
	}
	doneCh := c.disconnectDoneCh
	c.disconnectMu.Unlock()
	<-doneCh
}

func (c *connHandler) onDisconnectTimer() {
	c.disconnectMu.Lock()
	gen := c.disconnectGen
	if !c.disconnectActive {
		c.disconnectCompletedGen = gen
		if c.disconnectDoneCh != nil {
			close(c.disconnectDoneCh)
			c.disconnectDoneCh = nil
		}
		c.disconnectMu.Unlock()
		return
	}
	interval := c.disconnectInterval
	stopCh := make(chan struct{})
	c.disconnectStopCh = stopCh
	c.disconnectMu.Unlock()

	c.pollDisconnectUntilStopped(stopCh, interval)

	c.disconnectMu.Lock()
	c.disconnectCompletedGen = gen
	c.disconnectStopCh = nil
	if c.disconnectDoneCh != nil {
		close(c.disconnectDoneCh)
		c.disconnectDoneCh = nil
	}
	c.disconnectMu.Unlock()
}

func (c *connHandler) pollDisconnectUntilStopped(stopCh <-chan struct{}, interval time.Duration) {
	if connDisconnected(c.nc) {
		c.cancelActiveQuery()
		return
	}
	var baseDone <-chan struct{}
	if c.srv != nil && c.srv.baseCtx != nil {
		baseDone = c.srv.baseCtx.Done()
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-stopCh:
			return
		case <-baseDone:
			return
		case <-ticker.C:
			if connDisconnected(c.nc) {
				c.cancelActiveQuery()
				return
			}
		}
	}
}

func (c *connHandler) endActiveCtx(cancel context.CancelFunc) {
	var canceledCancel context.CancelFunc
	var wasCanceled bool
	c.activeMu.Lock()
	c.activeCancel = nil
	c.activeCancelID = 0
	slot := &c.connCancelSlot
	if c.activeIsBatch {
		slot = &c.connBatchSlot
	}
	if slot.canceled || (slot.ctx != nil && slot.ctx.Err() != nil) {
		wasCanceled = true
		canceledCancel = slot.cancel
		*slot = reusableCancelSlot{}
	}
	c.activeMu.Unlock()
	c.stopDisconnectWatchdog()
	if canceledCancel != nil {
		canceledCancel()
	}
	if cancel != nil {
		cancel()
	}
	if wasCanceled && c.activeCtx != nil && c.cachedQueryParent == c.activeCtx {
		c.cachedQueryParent = nil
		c.cachedQueryCtx = nil
		c.cachedQueryDB = ""
		c.cachedQueryImplicitBatch = false
	}
	c.activeCtx = nil
	c.activeCtxDB = ""
	c.activeCtxImplicit = false
}

func (c *connHandler) ensureStreamCallbacks() {
	if c.streamValidateFn != nil {
		return
	}
	c.streamValidateFn = func(cols []string, schema *collections.RowSchema) bool {
		p := c.streamPortal
		return c.validateStreamSelectCols(p.ps, cols, schema, p.cols)
	}
	c.streamEmitFn = func(vals []query.Value) error {
		if werr := c.wc.appendBatchedQueryValueDataRow(vals, c.streamPortal.cols); werr != nil {
			var encErr valueEncodeError
			if !errors.As(werr, &encErr) {
				c.streamWireErr = werr
			}
			return werr
		}
		c.streamRows++
		return nil
	}
}

func (c *connHandler) cancelActiveQuery() {
	c.activeMu.Lock()
	cancel := c.activeCancel
	cancelID := c.activeCancelID
	if cancel != nil {
		c.activeCancel = nil
		c.activeCancelID = 0
		if cancelID == 0 {
			if c.activeIsBatch {
				c.connBatchSlot.canceled = true
			} else {
				c.connCancelSlot.canceled = true
			}
		}
	}
	c.activeMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (c *connHandler) clearActiveCancelID(cancelID uint64) {
	if cancelID == 0 {
		return
	}
	c.activeMu.Lock()
	if c.activeCancelID == cancelID {
		c.activeCancel = nil
		c.activeCancelID = 0
	}
	c.activeMu.Unlock()
}

func (c *connHandler) hasOtherOpenPortal(cur *portal) bool {
	if &c.unnamedPortal != cur && (c.unnamedPortal.directRows != nil || c.unnamedPortal.rows != nil) {
		return true
	}
	for _, p := range c.portals {
		if p != cur && (p.directRows != nil || p.rows != nil) {
			return true
		}
	}
	return false
}

func (c *connHandler) acquirePortalRowCtx(execCtx context.Context, maxRows int, p *portal) (context.Context, context.CancelFunc, uint64) {
	if maxRows == 0 && !c.hasOtherOpenPortal(p) &&
		execCtx != nil && c.activeCtx == execCtx &&
		c.activeCtxDB == c.databaseName() && c.activeCtxImplicit == c.inImplicitBatch {
		return execCtx, nil, 0
	}
	// Use a portal-scoped context (not the per-Execute ctx) so rows remain
	// open across PortalSuspended -> Execute resume cycles and stay isolated
	// when another portal is already open.
	rowBase := c.baseDatabaseCtx()
	rowImplicit := c.inImplicitBatch
	if rowImplicit {
		rowBase = c.dbBatchCtx
	}
	rowCtx, rowCancel := context.WithCancel(rowBase)
	c.activeMu.Lock()
	c.nextCancelID++
	if c.nextCancelID == 0 {
		c.nextCancelID = 1
	}
	rowCancelID := c.nextCancelID
	c.activeCancel = rowCancel
	c.activeCancelID = rowCancelID
	c.activeMu.Unlock()
	c.activeCtx = rowCtx
	c.activeCtxDB = c.dbCtxName
	c.activeCtxImplicit = rowImplicit
	return rowCtx, rowCancel, rowCancelID
}

func (c *connHandler) closeAllPortals() {
	for name, p := range c.portals {
		p.drop()
		delete(c.portals, name)
	}
	c.unnamedPortal.drop()
	c.unnamedPortal.rowsSent = 0
	c.unnamedPortal.completed = false
	c.unnamedPortal.savepointDepth = 0
	c.unnamedPortal.hasStreamParams = false
	c.unnamedPortal.argsMaterialized = false
	if len(c.unnamedPortal.args) > 0 {
		clear(c.unnamedPortal.args)
		c.unnamedPortal.args = c.unnamedPortal.args[:0]
	}
	if len(c.unnamedPortal.streamParams) > 0 {
		clear(c.unnamedPortal.streamParams)
		c.unnamedPortal.streamParams = c.unnamedPortal.streamParams[:0]
	}
	if cap(c.unnamedPortal.paramArena) > maxRetainedBufCap {
		c.unnamedPortal.paramArena = nil
	} else {
		c.unnamedPortal.paramArena = c.unnamedPortal.paramArena[:0]
	}
}

func (c *connHandler) closePortalsAfterSavepoint(targetDepth int) {
	for name, p := range c.portals {
		if p.savepointDepth > targetDepth {
			p.drop()
			delete(c.portals, name)
		}
	}
	if c.unnamedPortal.ps != nil && c.unnamedPortal.savepointDepth > targetDepth {
		c.unnamedPortal.drop()
		c.unnamedPortal.rowsSent = 0
		c.unnamedPortal.completed = false
		c.unnamedPortal.savepointDepth = 0
		c.unnamedPortal.hasStreamParams = false
		c.unnamedPortal.argsMaterialized = false
		if len(c.unnamedPortal.args) > 0 {
			clear(c.unnamedPortal.args)
			c.unnamedPortal.args = c.unnamedPortal.args[:0]
		}
		if len(c.unnamedPortal.streamParams) > 0 {
			clear(c.unnamedPortal.streamParams)
			c.unnamedPortal.streamParams = c.unnamedPortal.streamParams[:0]
		}
	}
}

func (c *connHandler) promotePortalsForRelease(targetDepth int) {
	for _, p := range c.portals {
		if p.savepointDepth > targetDepth {
			p.savepointDepth = targetDepth
		}
	}
	if c.unnamedPortal.ps != nil && c.unnamedPortal.savepointDepth > targetDepth {
		c.unnamedPortal.savepointDepth = targetDepth
	}
}

type sessionAdvisoryLockReleaser interface {
	ReleaseSessionAdvisoryLocks()
}

type sessionAdvisoryLockInspector interface {
	HasSessionAdvisoryLocks() bool
}

type xactAdvisoryLockReleaser interface {
	ReleaseXactAdvisoryLocks()
	RollbackXactAdvisoryLocksToTopSavepoint()
	HasXactAdvisoryLocks() bool
}

func (c *connHandler) hasXactAdvisoryLocks() bool {
	if c.directSess != nil {
		return c.directSess.HasXactAdvisoryLocks()
	}
	if c.sqlConn == nil {
		return false
	}
	has := false
	_ = c.sqlConn.Raw(func(driverConn any) error {
		if r, ok := driverConn.(xactAdvisoryLockReleaser); ok {
			has = r.HasXactAdvisoryLocks()
		}
		return nil
	})
	return has
}

func (c *connHandler) hasAnyAdvisoryLocks() bool {
	if c.directSess != nil {
		return c.directSess.HasXactAdvisoryLocks() || c.directSess.HasSessionAdvisoryLocks()
	}
	if c.sqlConn == nil {
		return false
	}
	has := false
	_ = c.sqlConn.Raw(func(driverConn any) error {
		if r, ok := driverConn.(xactAdvisoryLockReleaser); ok && r.HasXactAdvisoryLocks() {
			has = true
			return nil
		}
		if r, ok := driverConn.(sessionAdvisoryLockInspector); ok && r.HasSessionAdvisoryLocks() {
			has = true
		}
		return nil
	})
	return has
}

func (c *connHandler) releaseXactLocksOnError(isDeadlock bool) {
	hasSavepoint := len(c.savepointNames) > 0 && !isDeadlock
	if c.directSess != nil {
		if hasSavepoint {
			c.directSess.RollbackXactAdvisoryLocksToTopSavepoint()
		} else {
			c.directSess.ReleaseXactAdvisoryLocks()
		}
		return
	}
	if c.sqlConn == nil {
		return
	}
	_ = c.sqlConn.Raw(func(driverConn any) error {
		if r, ok := driverConn.(xactAdvisoryLockReleaser); ok {
			if hasSavepoint {
				r.RollbackXactAdvisoryLocksToTopSavepoint()
			} else {
				r.ReleaseXactAdvisoryLocks()
			}
		}
		return nil
	})
}

type implicitXactScoper interface {
	EnterImplicitXact() func()
}

func (c *connHandler) ensureImplicitAdvScope() {
	if c.hasExplicitTx() || c.implicitAdvExit != nil || !c.hasSQLConn() {
		return
	}
	if c.directSess != nil {
		c.implicitAdvExit = c.directSess.EnterImplicitXact()
		return
	}
	var exit func()
	_ = c.sqlConn.Raw(func(driverConn any) error {
		if s, ok := driverConn.(implicitXactScoper); ok {
			exit = s.EnterImplicitXact()
		}
		return nil
	})
	c.implicitAdvExit = exit
}

func (c *connHandler) releaseImplicitAdvScope() {
	if c.implicitAdvExit == nil {
		return
	}
	exit := c.implicitAdvExit
	c.implicitAdvExit = nil
	exit()
}

func (c *connHandler) releaseSessionAdvisoryLocks() {
	if c.directSess != nil {
		c.directSess.ReleaseSessionAdvisoryLocks()
		return
	}
	if c.sqlConn == nil {
		return
	}
	_ = c.sqlConn.Raw(func(driverConn any) error {
		if r, ok := driverConn.(sessionAdvisoryLockReleaser); ok {
			r.ReleaseSessionAdvisoryLocks()
		}
		return nil
	})
}

func (c *connHandler) cleanup() {
	c.cancelActiveQuery()
	c.stopDisconnectWatchdog()
	c.disconnectTimer = nil
	c.resetReusableCancelSlots()
	c.closeAllPortals()
	for _, ps := range c.stmts {
		ps.release()
	}
	_ = c.rollbackActiveExplicitTx()
	c.txOpts = nil
	c.txHasExecutedQuery = false
	c.txAbortedByDeadlock = false
	c.localSessionUndo = nil
	c.rollbackImplicitTx()
	c.releaseImplicitAdvScope()
	if c.directSess != nil {
		c.releaseSessionAdvisoryLocks()
		_ = c.directSess.Close()
		c.directSess = nil
	}
	if c.sqlConn != nil {
		c.releaseSessionAdvisoryLocks()
		_ = c.sqlConn.Close()
		c.sqlConn = nil
	}
}

func (c *connHandler) sendStartupResponse() error {
	if err := c.wc.writeAuthOK(); err != nil {
		return err
	}
	startupParams := [][2]string{
		{"server_version", "17.0 (TreeDB)"},
		{"client_encoding", "UTF8"},
		{"server_encoding", "UTF8"},
		{"standard_conforming_strings", "on"},
		{"integer_datetimes", "on"},
		{"DateStyle", "ISO, MDY"},
		{"TimeZone", "UTC"},
		{"bytea_output", "hex"},
	}
	for _, kv := range startupParams {
		if err := c.wc.writeParamStatus(kv[0], kv[1]); err != nil {
			return err
		}
	}
	if err := c.wc.writeBackendKeyData(c.pid, c.secret); err != nil {
		return err
	}
	if err := c.wc.writeReadyForQuery(c.txState); err != nil {
		return err
	}
	return c.wc.flush()
}

func (c *connHandler) runLoop() {
	for {
		msgType, payload, err := c.wc.readMessage()
		if err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
				pgErr := MapError(err)
				_ = c.wc.writeErrorResponse(pgErr.Code, pgErr.Message)
				_ = c.wc.flush()
			}
			return
		}

		if msgType == msgTerminate {
			if c.wc.w.Buffered() > 0 {
				_ = c.wc.flush()
			}
			return
		}

		if c.skipUntilSync {
			switch msgType {
			case msgFlush:
				if err := c.wc.flush(); err != nil {
					return
				}
			case msgSync:
				c.skipUntilSync = false
				if !c.hasExplicitTx() {
					c.closeAllPortals()
				}
				if err := c.wc.writeReadyForQuery(c.txState); err != nil {
					return
				}
				if err := c.wc.flush(); err != nil {
					return
				}
			default:
				// Ignore all messages (including Query and COPY frames) until Sync.
			}
			continue
		}

		if c.discardTrailingCopy {
			switch msgType {
			case msgCopyData:
				continue
			case msgCopyDone, msgCopyFail:
				c.discardTrailingCopy = false
				continue
			default:
				c.discardTrailingCopy = false
			}
		}

		switch msgType {
		case msgQuery:
			if err := c.handleSimpleQuery(payload); err != nil {
				return
			}
		case msgParse:
			if err := c.handleParse(payload); err != nil {
				return
			}
		case msgBind:
			if err := c.handleBind(payload); err != nil {
				return
			}
		case msgDescribe:
			if err := c.handleDescribe(payload); err != nil {
				return
			}
		case msgExecute:
			if err := c.handleExecute(payload); err != nil {
				return
			}
		case msgClose:
			if err := c.handleClose(payload); err != nil {
				return
			}
		case msgFlush:
			if err := c.wc.flush(); err != nil {
				return
			}
		case msgSync:
			if !c.hasExplicitTx() {
				c.closeAllPortals()
			}
			if err := c.commitImplicitTx(); err != nil {
				pgErr := MapError(err)
				if werr := c.wc.writeErrorResponse(pgErr.Code, pgErr.Message); werr != nil {
					return
				}
			}
			c.inImplicitBatch = false
			if err := c.wc.writeReadyForQuery(c.txState); err != nil {
				return
			}
			if err := c.flushIfPipelineDrained(); err != nil {
				return
			}
		default:
			err := &PGError{Code: SQLStateProtocolViolation, Message: fmt.Sprintf("unsupported message type %q", msgType)}
			if c.hasImplicitTx() {
				if werr := c.failExtended(err); werr != nil {
					return
				}
				continue
			}
			if werr := c.failSimple(err); werr != nil {
				return
			}
		}
	}
}

func (c *connHandler) noteMemoryLimitError() {
	collections.TrimGlobalColumnBlockCacheForPressure()
	if c.srv.admission != nil {
		c.srv.admission.markOOMPressure()
		c.srv.admission.reclaimPendingOrPressure()
	}
}

func (c *connHandler) failExtended(err error) error {
	notified := c.oomNotified
	c.oomNotified = false
	if errors.Is(err, query.ErrMemoryLimitExceeded) && !notified {
		c.noteMemoryLimitError()
	}
	if !c.hasExplicitTx() {
		c.closeAllPortals()
	}
	c.rollbackImplicitTx()
	c.inImplicitBatch = false
	pgErr := MapError(err)
	if c.txState == 'T' {
		c.txState = 'E'
		if pgErr.Code == "40P01" {
			c.txAbortedByDeadlock = true
		}
		c.releaseXactLocksOnError(pgErr.Code == "40P01")
	}
	c.skipUntilSync = true
	if werr := c.wc.writeErrorResponse(pgErr.Code, pgErr.Message); werr != nil {
		return werr
	}
	return c.wc.flush()
}

func (c *connHandler) failSimple(err error) error {
	notified := c.oomNotified
	c.oomNotified = false
	if errors.Is(err, query.ErrMemoryLimitExceeded) && !notified {
		c.noteMemoryLimitError()
	}
	if !c.hasExplicitTx() && (c.hasImplicitTx() || c.implicitAdvExit != nil || len(c.isolation.changes) != 0 || len(c.localSessionUndo) != 0) {
		c.closeAllPortals()
		c.rollbackImplicitTx()
	}
	pgErr := MapError(err)
	if c.txState == 'T' {
		c.txState = 'E'
		if pgErr.Code == "40P01" {
			c.txAbortedByDeadlock = true
		}
		c.releaseXactLocksOnError(pgErr.Code == "40P01")
	}
	if werr := c.wc.writeErrorResponse(pgErr.Code, pgErr.Message); werr != nil {
		return werr
	}
	if werr := c.wc.writeReadyForQuery(c.txState); werr != nil {
		return werr
	}
	return c.wc.flush()
}

const pipelineFlushThreshold = 16 << 10

func (c *connHandler) flushIfPipelineDrained() error {
	if c.wc == nil || c.wc.w == nil {
		return nil
	}
	if c.wc.r == nil || c.wc.r.Buffered() == 0 || c.wc.w.Buffered() >= pipelineFlushThreshold {
		return c.wc.flush()
	}
	return nil
}

func (c *connHandler) handleSimpleQuery(payload []byte) error {
	queryBytes, _, err := readCStringBytes(payload, 0)
	if err != nil {
		return c.failSimple(err)
	}
	var queryStr string
	if len(queryBytes) > 0 {
		if c.directSess != nil {
			// Ephemeral zero-copy view valid strictly within handleSimpleQuery;
			// every retention path (ParseEphemeral miss, SET, SAVEPOINT, COPY)
			// clones before retaining.
			queryStr = unsafe.String(unsafe.SliceData(queryBytes), len(queryBytes))
		} else {
			queryStr = string(queryBytes)
		}
	}
	first, rest, err := splitSQLStatements(queryStr)
	if err != nil {
		return c.failSimple(err)
	}
	// Multi-statement Simple Queries can include COPY ... FROM STDIN, which
	// calls wc.readMessage and overwrites the wire read buffer before later
	// statements execute. Clone trailing statements whenever len(rest) > 0
	// (zero overhead on the single-statement fast path).
	if c.directSess != nil && len(rest) > 0 {
		for i := range rest {
			rest[i] = strings.Clone(rest[i])
		}
	}
	// A simple Query can finish a pending extended cycle. Keep its
	// settings and implicit writes provisional until this message succeeds.
	if !c.hasExplicitTx() && (c.hasImplicitTx() || len(c.isolation.changes) != 0) {
		c.closeAllPortals()
	}
	if first == "" {
		if err := c.commitImplicitTx(); err != nil {
			return c.failSimple(err)
		}
		if err := c.wc.writeEmptyQueryResponse(); err != nil {
			return err
		}
		if err := c.wc.writeReadyForQuery(c.txState); err != nil {
			return err
		}
		return c.flushIfPipelineDrained()
	}
	prevBatch := c.inImplicitBatch
	if !c.hasExplicitTx() {
		c.inImplicitBatch = true
	}
	defer func() { c.inImplicitBatch = prevBatch }()
	ctx, cancel := c.beginActiveCtxForBatch(len(rest) == 0 && c.inImplicitBatch)
	defer c.endActiveCtx(cancel)

	if sqlErr, wireErr := c.execSimpleStatement(ctx, first); wireErr != nil {
		return wireErr
	} else if sqlErr != nil {
		return c.failSimple(sqlErr)
	}
	for _, stmt := range rest {
		c.inImplicitBatch = !c.hasExplicitTx()
		if sqlErr, wireErr := c.execSimpleStatement(ctx, stmt); wireErr != nil {
			return wireErr
		} else if sqlErr != nil {
			return c.failSimple(sqlErr)
		}
	}

	if err := c.commitImplicitTx(); err != nil {
		return c.failSimple(err)
	}
	if err := c.wc.writeReadyForQuery(c.txState); err != nil {
		return err
	}
	return c.flushIfPipelineDrained()
}

func (c *connHandler) acquireQueryAdmission(ctx context.Context, sql string) (release func(), sqlErr error, wireErr error) {
	return c.acquireQueryAdmissionForPortal(ctx, sql, nil)
}

func (c *connHandler) acquireQueryAdmissionForPortal(ctx context.Context, sql string, p *portal) (release func(), sqlErr error, wireErr error) {
	// Active explicit or implicit transactions (and sessions holding
	// transaction- or session-scoped advisory locks) may already hold locks
	// that another admitted query is waiting on; bypass the admission queue to
	// avoid lock-vs-permit deadlocks.
	if c.srv.admission == nil || c.hasAnyTx() || c.hasAnyAdvisoryLocks() || c.txState == 'T' {
		return nil, nil, nil
	}
	if isLightweightAdmissionBypassSQL(sql) {
		return nil, nil, nil
	}
	// Only a portal that already owns a reservation reuses it when resuming;
	// new portals and simple queries must reserve from the pool normally.
	skipPoolReserve := p != nil && (p.rows != nil || p.directRows != nil || p.budgetRelease != nil)
	var (
		rel           func()
		err           error
		ok            bool
		grantedMaxMem int64
		chargedMaxMem int64
		flushed       bool
	)
	requestedMaxMem := c.srv.cfg.MaxMemoryBytes
	if requestedMaxMem <= 0 && c.srv.admission.sharedPoolBytes > 0 {
		requestedMaxMem = query.DefaultMaxMemoryBytes
	}
	if raw, ok := c.session["max_memory_bytes"]; ok && !strings.EqualFold(strings.TrimSpace(raw), "default") {
		if parsed, pErr := parseSessionMemoryBytes(raw); pErr == nil && parsed > 0 {
			requestedMaxMem = parsed
		}
	}
	for {
		if rel, err, ok = c.srv.admission.tryAcquire(ctx); !ok && err == nil {
			if !flushed {
				if wErr := c.flushBufferedReplies(); wErr != nil {
					return nil, nil, wErr
				}
				flushed = true
			}
			rel, err = c.srv.admission.acquireBlocking(ctx)
		}
		if err != nil || rel == nil {
			return rel, err, nil
		}
		if skipPoolReserve {
			if p != nil && p.budgetGrant > 0 {
				grantedMaxMem = p.budgetGrant
			}
			break
		}
		waitCh := c.srv.admission.poolWaitCh()
		grantedMaxMem, chargedMaxMem, ok = c.srv.admission.tryReserveQueryBudget(requestedMaxMem)
		if ok {
			break
		}
		// Shared query memory pool is currently exhausted; release the permit.
		rel()
		// Never wait on memory held by another open portal on this same
		// single-threaded connection, which could not process Close/Sync.
		if c.hasOtherOpenPortal(p) {
			return nil, fmt.Errorf("%w: shared query memory pool exhausted while another portal is open on this connection", query.ErrMemoryLimitExceeded), nil
		}
		// Wait on poolWaitCh (never woken by our own permit release) until
		// another query releases its reservation or ctx cancels.
		if !flushed {
			if wErr := c.flushBufferedReplies(); wErr != nil {
				return nil, nil, wErr
			}
			flushed = true
		}
		var done <-chan struct{}
		if ctx != nil {
			done = ctx.Done()
		}
		select {
		case <-waitCh:
		case <-done:
			return nil, ctx.Err(), nil
		}
	}
	// Proactively shed cold block-cache entries across all host sizes and
	// admission capacities whenever runtime memory exceeds 65% of GOMEMLIMIT,
	// so stale dictionaries do not stack with concurrent heavy queries.
	// Heavier synchronous GC + debug.FreeOSMemory only runs when runtime memory
	// crosses high-water (>65% on <=5 GiB hosts, >=75% on >5 GiB hosts) or
	// while an unhandled ErrMemoryLimitExceeded notification is pending.
	collections.TrimGlobalColumnBlockCacheForPressure()
	if c.srv.admission.hasPendingOOM() {
		c.srv.admission.reclaimPendingOrPressure()
	}
	origRel := rel
	var budgetRel func()
	if !skipPoolReserve && (grantedMaxMem > 0 || chargedMaxMem > 0) {
		var budgetReleased atomic.Bool
		budgetRel = func() {
			if budgetReleased.CompareAndSwap(false, true) {
				c.srv.admission.releaseQueryBudget(chargedMaxMem)
			}
		}
		if p != nil {
			p.budgetRelease = budgetRel
			p.budgetGrant = grantedMaxMem
		}
	}
	var released atomic.Bool
	c.admittedQueryMaxMem.Store(grantedMaxMem)
	rel = func() {
		if released.CompareAndSwap(false, true) {
			c.admittedQueryMaxMem.Store(0)
			if p == nil && budgetRel != nil {
				budgetRel()
			}
			defer origRel()
			collections.TrimGlobalColumnBlockCacheForPressure()
			c.srv.admission.reclaimPendingOrPressure()
		}
	}
	return rel, nil, nil
}

func (c *connHandler) execSimpleStatement(ctx context.Context, stmt string) (sqlErr error, wireErr error) {
	c.oomNotified = false
	// Transaction control statements are handled first (including in 'E' state).
	if handled, err := c.tryHandleTxnControl(ctx, stmt); handled {
		return err, nil
	}

	// Reject all non-ROLLBACK/COMMIT commands while in failed transaction ('E').
	if c.txState == 'E' {
		return ErrInFailedTxn, nil
	}

	if c.srv.admission != nil {
		release, aErr, wErr := c.acquireQueryAdmission(ctx, stmt)
		if wErr != nil {
			return nil, wErr
		}
		if aErr != nil {
			return aErr, nil
		}
		if release != nil {
			defer release()
			defer func() {
				if errors.Is(sqlErr, query.ErrMemoryLimitExceeded) {
					c.srv.admission.markOOMPressure()
					c.oomNotified = true
				}
			}()
		}
	}

	c.ensureImplicitAdvScope()

	// COPY ... FROM STDIN / COPY ... FROM '<path_or_glob>'
	if isCopyStatement(stmt) {
		if c.hasExplicitTx() {
			c.txHasExecutedQuery = true
		}
		stmtOwned := strings.Clone(stmt)
		var (
			n   int64
			err error
		)
		if isCopyFromFileQuery(stmtOwned) {
			n, err = c.handleCopyFromFileActive(ctx, stmtOwned)
		} else {
			n, err = c.handleCopyActive(ctx, stmtOwned, false)
		}
		if err != nil {
			return err, nil
		}
		if err := c.wc.writeCommandCompleteCount("COPY ", n); err != nil {
			return nil, err
		}
		return nil, nil
	}

	// Session compatibility commands (SET, SHOW <guc>, RESET, DISCARD, DEALLOCATE, SELECT pg_backend_pid(), etc.).
	if handled, err := c.tryHandleSession(stmt, true, FormatText); handled {
		return err, nil
	}

	// Regular SQL via TreeDB/sql.
	execSQL := c.rewriteCreateTableDefaultEngine(stmt)
	var (
		parsed      tdbsql.Stmt
		autoParams  []tdbsql.ParamValue
		classifyAST tdbsql.Stmt
		isQuery     bool
		tag         string
		hasCount    bool
	)
	if c.srv.mgr != nil && c.hasSQLConn() {
		if fastTag, ok := classifyNonReturningDML(execSQL); ok {
			tag = fastTag
			hasCount = true
		}
	}
	if tag == "" {
		var parseErr error
		if c.directSess != nil {
			if cap(c.simpleAutoParams) < 16 {
				c.simpleAutoParams = make([]tdbsql.ParamValue, 0, 16)
			}
			var tplBuf []byte
			if len(execSQL)+32 > 512 && len(execSQL) <= 4096 {
				if cap(c.simpleAutoTplBuf) < len(execSQL)+32 {
					c.simpleAutoTplBuf = make([]byte, 0, len(execSQL)+32)
				}
				tplBuf = c.simpleAutoTplBuf[:0]
			}
			var parseLease tdbsql.EphemeralParseLease
			parsed, autoParams, parseLease, parseErr = c.srv.connector.ParseEphemeralAutoParamWithArena(execSQL, tplBuf, c.simpleAutoParams[:0])
			if parseLease.Active() {
				lease := parseLease
				defer lease.Release()
			}
		} else {
			parsed, parseErr = tdbsql.Parse(execSQL)
		}
		if parseErr != nil {
			if len(autoParams) > 0 {
				clear(autoParams)
			}
			// If a custom DB is wired (mock driver in tests), fall through on unknown SQL only if mgr == nil.
			if c.srv.mgr != nil {
				return parseErr, nil
			}
		}

		classifyAST = c.sqlPreparedTarget(parsed)
		isQuery, tag, hasCount = classifyStmt(classifyAST, execSQL)
	}
	if isQuery {
		if c.directSess != nil {
			n, qErr, wErr := c.execSimpleDirectQuery(ctx, execSQL, parsed, autoParams, classifyAST)
			if len(autoParams) > 0 {
				clear(autoParams)
			}
			if wErr != nil {
				return nil, wErr
			}
			if qErr != nil {
				return qErr, nil
			}
			if hasCount {
				if err := c.wc.writeCommandCompleteCount(tag, n); err != nil {
					return nil, err
				}
			} else {
				if err := c.wc.writeCommandComplete(tag); err != nil {
					return nil, err
				}
			}
			return nil, nil
		}

		rows, err := c.queryDB(ctx, execSQL)
		if err != nil {
			return err, nil
		}
		defer rows.Close()

		cols, err := c.resolveRowsCols(rows, classifyAST, nil, nil, false)
		if err != nil {
			return err, nil
		}
		n, err := c.streamRowsSimple(rows, cols)
		if err != nil {
			return err, nil
		}
		if hasCount {
			if err := c.wc.writeCommandCompleteCount(tag, n); err != nil {
				return nil, err
			}
		} else {
			if err := c.wc.writeCommandComplete(tag); err != nil {
				return nil, err
			}
		}
		return nil, nil
	}

	if c.directSess != nil {
		n, err := c.execSimpleDirectExec(ctx, execSQL, parsed, autoParams)
		if len(autoParams) > 0 {
			clear(autoParams)
		}
		if err != nil {
			return err, nil
		}
		if hasCount {
			if err := c.wc.writeCommandCompleteCount(tag, n); err != nil {
				return nil, err
			}
		} else {
			if err := c.wc.writeCommandComplete(tag); err != nil {
				return nil, err
			}
		}
		return nil, nil
	}

	res, err := c.execDB(ctx, execSQL)
	if err != nil {
		return err, nil
	}
	if hasCount {
		n, _ := res.RowsAffected()
		if err := c.wc.writeCommandCompleteCount(tag, n); err != nil {
			return nil, err
		}
	} else {
		if err := c.wc.writeCommandComplete(tag); err != nil {
			return nil, err
		}
	}
	return nil, nil
}

func (c *connHandler) handleParse(payload []byte) error {
	stmtName, off, err := readCString(payload, 0)
	if err != nil {
		return c.failExtended(err)
	}
	queryStr, off, err := readCString(payload, off)
	if err != nil {
		return c.failExtended(err)
	}
	if off+2 > len(payload) {
		return c.failExtended(&PGError{Code: SQLStateProtocolViolation, Message: "truncated Parse parameter count"})
	}
	numParamOIDs := int(binary.BigEndian.Uint16(payload[off : off+2]))
	off += 2
	if off+numParamOIDs*4 > len(payload) {
		return c.failExtended(&PGError{Code: SQLStateProtocolViolation, Message: "truncated Parse parameter OIDs"})
	}
	clientOIDs := make([]uint32, numParamOIDs)
	for i := 0; i < numParamOIDs; i++ {
		clientOIDs[i] = binary.BigEndian.Uint32(payload[off : off+4])
		off += 4
	}

	trimmed, multi, err := splitSingleSQLStatement(queryStr)
	if err != nil {
		return c.failExtended(err)
	}
	if multi {
		return c.failExtended(errMultiStatement)
	}
	if c.txState == 'E' && !isTxnEndStatement(trimmed) {
		return c.failExtended(ErrInFailedTxn)
	}

	ps := &preparedStmt{
		name:   stmtName,
		rawSQL: trimmed,
	}

	switch {
	case trimmed == "":
		ps.kind = stmtKindEmpty
	case isTxnControlStatement(trimmed):
		ps.kind = stmtKindTxn
	case isCopyStatement(trimmed):
		ps.kind = stmtKindCopy
	case isSessionStatement(trimmed):
		ps.kind = stmtKindSession
		ps.cols, ps.returnsRows = describeSessionStatement(trimmed)
	default:
		execSQL := c.rewriteCreateTableDefaultEngine(trimmed)
		ps.rewrittenSQL = execSQL
		parsed, parseErr := tdbsql.Parse(execSQL)
		if parseErr != nil && c.srv.mgr != nil {
			return c.failExtended(parseErr)
		}
		ps.ast = parsed
		classifyAST := c.sqlPreparedTarget(parsed)
		isQuery, tag, hasCount := classifyStmt(classifyAST, execSQL)
		if isQuery {
			ps.kind = stmtKindQuery
			ps.returnsRows = true
		} else {
			ps.kind = stmtKindExec
		}
		ps.tag = tag
		ps.tagHasCount = hasCount

		// Infer parameter count & OIDs from AST + RowSchema, merged with client-supplied OIDs.
		nParams := astNumParams(parsed)
		if nParams < 0 || nParams > math.MaxUint16 {
			return c.failExtended(&PGError{
				Code:    SQLStateProgramLimitExceeded,
				Message: fmt.Sprintf("number of parameters (%d) exceeds wire protocol maximum (%d)", nParams, math.MaxUint16),
			})
		}
		inferredOIDs, err := c.inferParamOIDsWithClient(parsed, clientOIDs)
		if err != nil {
			return c.failExtended(err)
		}
		if nParams > 0 {
			ps.anyArrayParams = collectQuantifiedArrayParams(parsed, nParams)
		}
		maxParams := len(clientOIDs)
		if len(inferredOIDs) > maxParams {
			maxParams = len(inferredOIDs)
		}
		if nParams > maxParams {
			maxParams = nParams
		}
		if maxParams > math.MaxUint16 {
			return c.failExtended(&PGError{
				Code:    SQLStateProgramLimitExceeded,
				Message: fmt.Sprintf("number of parameters (%d) exceeds wire protocol maximum (%d)", maxParams, math.MaxUint16),
			})
		}
		if maxParams > 0 {
			ps.paramOIDs = make([]uint32, maxParams)
			for i := 0; i < maxParams; i++ {
				if i < len(clientOIDs) && clientOIDs[i] != 0 {
					ps.paramOIDs[i] = clientOIDs[i]
				} else if i < len(inferredOIDs) {
					ps.paramOIDs[i] = inferredOIDs[i]
				}
			}
		}
		var explicitQuantTypes map[int]string
		for i, isQuant := range ps.anyArrayParams {
			if !isQuant {
				continue
			}
			var targetOID uint32
			if i < len(clientOIDs) && clientOIDs[i] != 0 {
				targetOID = clientOIDs[i]
			} else if i < len(ps.paramOIDs) && ps.paramOIDs[i] != 0 {
				targetOID = ps.paramOIDs[i]
			}
			if targetOID == 0 {
				continue
			}
			if sqlType := pgArrayOIDToSQLType(targetOID); sqlType != "" {
				if explicitQuantTypes == nil {
					explicitQuantTypes = make(map[int]string)
				}
				explicitQuantTypes[i] = sqlType
			}
		}
		var explicitArrayTypes map[int]string
		for i, targetOID := range ps.paramOIDs {
			if targetOID == 0 {
				continue
			}
			if sqlType := pgArrayOIDToExactSQLType(targetOID); sqlType != "" {
				if explicitArrayTypes == nil {
					explicitArrayTypes = make(map[int]string)
				}
				explicitArrayTypes[i] = sqlType
			}
		}
		disableStreamSelect := false
		if len(explicitQuantTypes) > 0 || len(explicitArrayTypes) > 0 {
			execSQL = annotateExplicitArrayParams(execSQL, explicitQuantTypes, explicitArrayTypes)
			ps.rewrittenSQL = execSQL
			if reparsed, err := tdbsql.Parse(execSQL); err == nil {
				ps.ast = reparsed
			} else if c.directSess != nil {
				return c.failExtended(err)
			} else {
				disableStreamSelect = true
			}
		}

		if ps.returnsRows {
			var views populateViewDescription
			ps.cols = c.describeSelectASTWithContext(classifyAST, ps.paramOIDs, false, nil, nil, &views)
			ps.checkColumnNames = views.hasPopulate || tdbsql.UsesPGPopulateRecord(classifyAST)
			if !disableStreamSelect {
				initStreamSelectMeta(ps)
			}
		}

		// Pre-prepare against sqlConn for fast repeated Bind+Execute.
		if c.directSess == nil && c.sqlConn != nil {
			ctx, cancel := c.beginActiveCtx()
			st, err := c.sqlConn.PrepareContext(ctx, execSQL)
			c.endActiveCtx(cancel)
			if err != nil {
				return c.failExtended(err)
			}
			ps.stmt = st
		}
	}

	if old, exists := c.stmts[stmtName]; exists {
		old.release()
	}
	ps.refs = 1
	c.stmts[stmtName] = ps
	return c.wc.writeParseComplete()
}

func (c *connHandler) handleBind(payload []byte) error {
	portalNameBytes, off, err := readCStringBytes(payload, 0)
	if err != nil {
		return c.failExtended(err)
	}
	stmtNameBytes, off, err := readCStringBytes(payload, off)
	if err != nil {
		return c.failExtended(err)
	}
	ps, ok := c.stmts[string(stmtNameBytes)]
	if !ok {
		return c.failExtended(&PGError{Code: SQLStateUndefinedObject, Message: fmt.Sprintf("prepared statement %q does not exist", string(stmtNameBytes))})
	}
	if c.txState == 'E' && !isTxnEndStatement(ps.rawSQL) {
		return c.failExtended(ErrInFailedTxn)
	}

	// Parameter format codes.
	if off+2 > len(payload) {
		return c.failExtended(&PGError{Code: SQLStateProtocolViolation, Message: "truncated Bind param format count"})
	}
	numParamFmts := int(binary.BigEndian.Uint16(payload[off : off+2]))
	off += 2
	if off+numParamFmts*2 > len(payload) {
		return c.failExtended(&PGError{Code: SQLStateProtocolViolation, Message: "truncated Bind param formats"})
	}
	paramFmtOff := off
	off += numParamFmts * 2

	// Parameter values.
	if off+2 > len(payload) {
		return c.failExtended(&PGError{Code: SQLStateProtocolViolation, Message: "truncated Bind param count"})
	}
	numParams := int(binary.BigEndian.Uint16(payload[off : off+2]))
	off += 2

	// Reuse unnamedPortal struct & slices for the common unnamed portal case.
	var p *portal
	if len(portalNameBytes) == 0 {
		c.unnamedPortal.drop()
		p = &c.unnamedPortal
		p.name = ""
		p.rowsSent = 0
		p.completed = false
		p.savepointDepth = len(c.savepointNames)
	} else {
		portalName := string(portalNameBytes)
		p = &portal{name: portalName, savepointDepth: len(c.savepointNames)}
	}

	useStreamParams := ps.streamSel != nil
	if useStreamParams {
		p.hasStreamParams = true
		p.argsMaterialized = false
		if len(p.args) > 0 {
			clear(p.args)
			p.args = p.args[:0]
		}
		if cap(p.paramArena) > maxRetainedBufCap {
			p.paramArena = nil
		} else {
			p.paramArena = p.paramArena[:0]
		}
		if cap(p.streamParams) < numParams {
			p.streamParams = make([]tdbsql.ParamValue, numParams)
		} else {
			if numParams < len(p.streamParams) {
				clear(p.streamParams[numParams:])
			}
			p.streamParams = p.streamParams[:numParams]
		}
	} else {
		p.hasStreamParams = false
		p.argsMaterialized = true
		if len(p.streamParams) > 0 {
			clear(p.streamParams)
			p.streamParams = p.streamParams[:0]
		}
		if cap(p.args) < numParams {
			p.args = make([]any, numParams)
		} else {
			if numParams < len(p.args) {
				clear(p.args[numParams:])
			}
			p.args = p.args[:numParams]
		}
	}

	for i := 0; i < numParams; i++ {
		if off+4 > len(payload) {
			return c.failExtended(&PGError{Code: SQLStateProtocolViolation, Message: "truncated Bind param length"})
		}
		pLen := int(int32(binary.BigEndian.Uint32(payload[off : off+4])))
		off += 4
		var fmtCode int16 = FormatText
		if numParamFmts == 1 {
			fmtCode = int16(binary.BigEndian.Uint16(payload[paramFmtOff : paramFmtOff+2]))
		} else if i < numParamFmts {
			fmtCode = int16(binary.BigEndian.Uint16(payload[paramFmtOff+i*2 : paramFmtOff+i*2+2]))
		}
		var oid uint32
		if i < len(ps.paramOIDs) {
			oid = ps.paramOIDs[i]
		}
		if pLen == -1 {
			if useStreamParams {
				p.streamParams[i] = tdbsql.ParamValue{Val: query.NullValue()}
			} else {
				p.args[i] = nil
			}
			continue
		}
		if pLen < 0 || off+pLen > len(payload) {
			return c.failExtended(&PGError{Code: SQLStateProtocolViolation, Message: "truncated Bind param value"})
		}
		if useStreamParams {
			var (
				pv    tdbsql.ParamValue
				arena []byte
				err   error
			)
			if fmtCode == FormatBinary && isPGArrayOID(oid) {
				var txt []byte
				txt, err = decodePGArrayBinaryToText(payload[off:off+pLen], oid)
				if err == nil {
					var cp []byte
					arena, cp = appendArenaCopy(p.paramArena, txt)
					pv = tdbsql.ParamValue{Val: query.StringBytesValue(cp)}
				}
			} else {
				pv, arena, err = decodeParamValue(payload[off:off+pLen], false, oid, fmtCode, p.paramArena)
			}
			if err != nil {
				return c.failExtended(err)
			}
			p.paramArena = arena
			p.streamParams[i] = pv
		} else {
			var (
				val any
				err error
			)
			if fmtCode == FormatBinary && isPGArrayOID(oid) {
				var txt []byte
				txt, err = decodePGArrayBinaryToText(payload[off:off+pLen], oid)
				if err == nil {
					val = string(txt)
				}
			} else {
				val, err = decodeParam(payload[off:off+pLen], false, oid, fmtCode)
			}
			if err != nil {
				return c.failExtended(err)
			}
			p.args[i] = val
		}
		off += pLen
	}

	// Result format codes.
	if off+2 > len(payload) {
		return c.failExtended(&PGError{Code: SQLStateProtocolViolation, Message: "truncated Bind result format count"})
	}
	numResFmts := int(binary.BigEndian.Uint16(payload[off : off+2]))
	off += 2
	if off+numResFmts*2 > len(payload) {
		return c.failExtended(&PGError{Code: SQLStateProtocolViolation, Message: "truncated Bind result formats"})
	}
	resFmtOff := off

	if len(ps.cols) > 0 {
		if cap(p.cols) < len(ps.cols) {
			p.cols = make([]colDesc, len(ps.cols))
		} else {
			p.cols = p.cols[:len(ps.cols)]
		}
		copy(p.cols, ps.cols)
		for i := range p.cols {
			var f int16 = FormatText
			if numResFmts == 1 {
				f = int16(binary.BigEndian.Uint16(payload[resFmtOff : resFmtOff+2]))
			} else if i < numResFmts {
				f = int16(binary.BigEndian.Uint16(payload[resFmtOff+i*2 : resFmtOff+i*2+2]))
			}
			p.cols[i].Format = f
		}
	} else {
		p.cols = p.cols[:0]
	}

	// Publish only after decoding succeeds. A failed Bind owns no handle.
	ps.refs++
	p.ps = ps
	if p.name != "" {
		if old := c.portals[p.name]; old != nil {
			old.drop()
		}
		c.portals[p.name] = p
	}
	return c.wc.writeBindComplete()
}

func (c *connHandler) handleDescribe(payload []byte) error {
	if len(payload) < 2 {
		return c.failExtended(&PGError{Code: SQLStateProtocolViolation, Message: "truncated Describe message"})
	}
	targetType := payload[0]
	nameBytes, _, err := readCStringBytes(payload, 1)
	if err != nil {
		return c.failExtended(err)
	}

	switch targetType {
	case 'S':
		ps, ok := c.stmts[string(nameBytes)]
		if !ok {
			return c.failExtended(&PGError{Code: SQLStateUndefinedObject, Message: fmt.Sprintf("prepared statement %q does not exist", string(nameBytes))})
		}
		if err := c.wc.writeParameterDescription(ps.paramOIDs); err != nil {
			return err
		}
		if ps.returnsRows && len(ps.cols) > 0 {
			return c.wc.writeRowDescription(ps.cols)
		}
		return c.wc.writeNoData()

	case 'P':
		p := c.getPortalBytes(nameBytes)
		if p == nil {
			return c.failExtended(&PGError{Code: SQLStateInvalidCursorName, Message: fmt.Sprintf("portal %q does not exist", string(nameBytes))})
		}
		if p.ps.returnsRows && len(p.cols) > 0 {
			return c.wc.writeRowDescription(p.cols)
		}
		return c.wc.writeNoData()

	default:
		return c.failExtended(&PGError{Code: SQLStateProtocolViolation, Message: fmt.Sprintf("invalid Describe target %q", targetType)})
	}
}

func (c *connHandler) handleExecute(payload []byte) error {
	portalNameBytes, off, err := readCStringBytes(payload, 0)
	if err != nil {
		return c.failExtended(err)
	}
	if off+4 > len(payload) {
		return c.failExtended(&PGError{Code: SQLStateProtocolViolation, Message: "truncated Execute maxRows"})
	}
	maxRows := int(int32(binary.BigEndian.Uint32(payload[off : off+4])))

	p := c.getPortalBytes(portalNameBytes)
	if p == nil {
		return c.failExtended(&PGError{Code: SQLStateInvalidCursorName, Message: fmt.Sprintf("portal %q does not exist", string(portalNameBytes))})
	}
	ps := p.ps
	if !c.hasExplicitTx() {
		c.inImplicitBatch = true
	}

	ctx, cancel := c.beginActiveCtxForBatch(c.inImplicitBatch)
	defer c.endActiveCtx(cancel)

	switch ps.kind {
	case stmtKindEmpty:
		return c.wc.writeEmptyQueryResponse()

	case stmtKindTxn:
		_, err := c.tryHandleTxnControl(ctx, ps.rawSQL)
		if err != nil {
			return c.failExtended(err)
		}
		return nil

	case stmtKindCopy:
		if c.txState == 'E' {
			return c.failExtended(ErrInFailedTxn)
		}
		if p.completed {
			if err := c.wc.writeCommandCompleteCount("COPY ", 0); err != nil {
				return err
			}
			return c.wc.flush()
		}
		if c.srv.admission != nil {
			release, aErr, wErr := c.acquireQueryAdmission(ctx, ps.rawSQL)
			if wErr != nil {
				return wErr
			}
			if aErr != nil {
				return c.failExtended(aErr)
			}
			if release != nil {
				defer release()
			}
		}
		if c.hasExplicitTx() {
			c.txHasExecutedQuery = true
		}
		var (
			n   int64
			err error
		)
		if isCopyFromFileQuery(ps.rawSQL) {
			n, err = c.handleCopyFromFileActive(ctx, ps.rawSQL)
		} else {
			n, err = c.handleCopyActive(ctx, ps.rawSQL, true)
		}
		if err != nil {
			return c.failExtended(err)
		}
		p.completed = true
		if err := c.wc.writeCommandCompleteCount("COPY ", n); err != nil {
			return err
		}
		return c.wc.flush()

	case stmtKindSession:
		if c.txState == 'E' {
			return c.failExtended(ErrInFailedTxn)
		}
		var fmtCode int16 = FormatText
		if len(p.cols) > 0 {
			fmtCode = p.cols[0].Format
		}
		_, err := c.tryHandleSession(ps.rawSQL, false, fmtCode)
		if err != nil {
			return c.failExtended(err)
		}
		return nil

	case stmtKindQuery:
		if c.txState == 'E' {
			return c.failExtended(ErrInFailedTxn)
		}
		if p.completed {
			if ps.tagHasCount {
				return c.wc.writeCommandCompleteCount(ps.tag, 0)
			}
			return c.wc.writeCommandComplete(ps.tag)
		}
		if c.srv.admission != nil {
			release, aErr, wErr := c.acquireQueryAdmissionForPortal(ctx, ps.rawSQL, p)
			if wErr != nil {
				return wErr
			}
			if aErr != nil {
				return c.failExtended(aErr)
			}
			if release != nil {
				defer release()
			}
			defer func() {
				if p.rows == nil && p.directRows == nil {
					p.releaseBudget()
				}
			}()
		}
		c.ensureImplicitAdvScope()
		// Direct streaming fast path for autocommit, non-suspended simple SELECTs:
		// bypasses database/sql.Stmt/Rows wrapper mutexes, context.WithCancel
		// goroutine registration, and driver.Value/Rows.Scan boxing.
		if p.rows == nil && p.directRows == nil && !c.hasAnyTx() && !c.hasCustomSearchPath && maxRows == 0 && c.srv.connector != nil && ps.streamSel != nil && len(p.cols) > 0 {
			c.ensureStreamCallbacks()
			c.streamPortal = p
			c.streamRows = 0
			c.streamWireErr = nil
			c.wc.beginDataRowBatch()
			_, handled, err := c.srv.connector.StreamSelectParams(ctx, ps.streamSel, p.streamParams, c.streamValidateFn, c.streamEmitFn)
			flushErr := c.wc.flushDataRowBatch()
			wireErr := c.streamWireErr
			if wireErr == nil && flushErr != nil {
				wireErr = flushErr
			}
			streamRows := c.streamRows
			c.streamPortal = nil
			c.streamWireErr = nil
			if handled {
				p.rowsSent += streamRows
				p.completed = true
				if wireErr != nil {
					return wireErr
				}
				if err != nil {
					return c.failExtended(err)
				}
				if ps.tagHasCount {
					return c.wc.writeCommandCompleteCount(ps.tag, p.rowsSent)
				}
				return c.wc.writeCommandComplete(ps.tag)
			}
		}
		if c.directSess != nil {
			if p.directRows == nil {
				var startedImplicit bool
				if ast := c.sqlPreparedTarget(ps.ast); tdbsql.HasInsertCurrentTimestamp(ast) || c.hasStatementClockDefault(ast) {
					var err error
					startedImplicit, err = c.ensureImplicitDMLTx(ast)
					if err != nil {
						return c.failExtended(err)
					}
				}
				p.materializeArgs()
				rowCtx, rowCancel, rowCancelID := c.acquirePortalRowCtx(ctx, maxRows, p)
				drows, err := c.openDirectPortalRows(rowCtx, ps, p.args)
				if startedImplicit && implicitStorageUnsupported(err) {
					c.rollbackStorageAttempt()
					drows, err = c.openDirectPortalRows(rowCtx, ps, p.args)
				}
				if err != nil {
					if rowCancel != nil {
						c.clearActiveCancelID(rowCancelID)
						rowCancel()
					}
					return c.failExtended(err)
				}
				p.directRows = drows
				p.owner = c
				p.rowCancel = rowCancel
				p.rowCancelID = rowCancelID
				liveCols := c.resolveColsFromNames(drows.Columns(), c.sqlPreparedTarget(ps.ast), nil, ps.paramOIDs, ps.checkColumnNames)
				if len(p.cols) == 0 {
					p.cols = liveCols
				} else if !colsMatchSignature(p.cols, liveCols) || (ps.checkColumnNames && !colsMatchNames(p.cols, liveCols)) {
					p.closeRows()
					return c.failExtended(&PGError{
						Code:    SQLStateFeatureNotSupported,
						Message: "cached plan must not change result type",
					})
				}
			} else if p.rowCancel != nil {
				c.activeMu.Lock()
				c.activeCancel = p.rowCancel
				c.activeCancelID = p.rowCancelID
				c.activeMu.Unlock()
			}
			fetched, suspended, sqlErr, wireErr := c.streamDirectPortalRows(p, maxRows)
			if wireErr != nil {
				p.closeRows()
				return wireErr
			}
			if sqlErr != nil {
				p.closeRows()
				return c.failExtended(sqlErr)
			}
			if suspended {
				return c.wc.writePortalSuspended()
			}
			closeErr := p.directRows.Close()
			p.directRows = nil
			p.closeRows()
			p.completed = true
			if closeErr != nil {
				return c.failExtended(closeErr)
			}
			if ps.tagHasCount {
				return c.wc.writeCommandCompleteCount(ps.tag, int64(fetched))
			}
			return c.wc.writeCommandComplete(ps.tag)
		}
		if p.rows == nil {
			// Timestamp-producing INSERT RETURNING participates in the same
			// implicit transaction as a prepared INSERT without RETURNING.
			var startedImplicit bool
			if ast := c.sqlPreparedTarget(ps.ast); tdbsql.HasInsertCurrentTimestamp(ast) || c.hasStatementClockDefault(ast) {
				var err error
				startedImplicit, err = c.ensureImplicitDMLTx(ast)
				if err != nil {
					return c.failExtended(err)
				}
			}
			p.materializeArgs()
			rowCtx, rowCancel, rowCancelID := c.acquirePortalRowCtx(ctx, maxRows, p)
			rows, err := c.queryPrepared(rowCtx, ps, p.args)
			if startedImplicit && implicitStorageUnsupported(err) {
				c.rollbackStorageAttempt()
				rows, err = c.queryPrepared(rowCtx, ps, p.args)
			}
			if err != nil {
				if rowCancel != nil {
					c.clearActiveCancelID(rowCancelID)
					rowCancel()
				}
				return c.failExtended(err)
			}
			p.rows = rows
			p.owner = c
			p.rowCancel = rowCancel
			p.rowCancelID = rowCancelID
			liveCols, err := c.resolveRowsCols(rows, c.sqlPreparedTarget(ps.ast), nil, ps.paramOIDs, ps.checkColumnNames)
			if err != nil {
				p.closeRows()
				return c.failExtended(err)
			}
			if len(p.cols) == 0 {
				p.cols = liveCols
			} else if !colsMatchSignature(p.cols, liveCols) || (ps.checkColumnNames && !colsMatchNames(p.cols, liveCols)) {
				p.closeRows()
				return c.failExtended(&PGError{
					Code:    SQLStateFeatureNotSupported,
					Message: "cached plan must not change result type",
				})
			}
		} else if p.rowCancel != nil {
			c.activeMu.Lock()
			c.activeCancel = p.rowCancel
			c.activeCancelID = p.rowCancelID
			c.activeMu.Unlock()
		}

		c.prepareScanBuffers(len(p.cols))
		fetched := 0
		for p.rows.Next() {
			if err := p.rows.Scan(c.scanPtrs...); err != nil {
				p.closeRows()
				return c.failExtended(err)
			}
			if err := c.wc.writeDataRow(c.scanVals, p.cols); err != nil {
				p.closeRows()
				var pgErr *PGError
				if errors.As(err, &pgErr) {
					return c.failExtended(pgErr)
				}
				return err
			}
			fetched++
			p.rowsSent++
			if maxRows > 0 && fetched >= maxRows {
				return c.wc.writePortalSuspended()
			}
		}
		rowErr := p.rows.Err()
		p.closeRows()
		p.completed = true
		if rowErr != nil {
			return c.failExtended(rowErr)
		}
		if ps.tagHasCount {
			return c.wc.writeCommandCompleteCount(ps.tag, int64(fetched))
		}
		return c.wc.writeCommandComplete(ps.tag)

	case stmtKindExec:
		if c.txState == 'E' {
			return c.failExtended(ErrInFailedTxn)
		}
		if p.completed {
			if ps.tagHasCount {
				return c.wc.writeCommandCompleteCount(ps.tag, 0)
			}
			return c.wc.writeCommandComplete(ps.tag)
		}
		if c.srv.admission != nil {
			release, aErr, wErr := c.acquireQueryAdmissionForPortal(ctx, ps.rawSQL, p)
			if wErr != nil {
				return wErr
			}
			if aErr != nil {
				return c.failExtended(aErr)
			}
			if release != nil {
				defer release()
			}
			defer func() {
				if p.rows == nil && p.directRows == nil {
					p.releaseBudget()
				}
			}()
		}
		c.ensureImplicitAdvScope()
		startedImplicit, err := c.ensureImplicitDMLTx(c.sqlPreparedTarget(ps.ast))
		if err != nil {
			return c.failExtended(err)
		}
		var rowsAffected int64
		if c.directSess != nil {
			rowsAffected, err = c.execDirectPrepared(ctx, ps, p.args)
			if startedImplicit && implicitStorageUnsupported(err) {
				c.rollbackStorageAttempt()
				rowsAffected, err = c.execDirectPrepared(ctx, ps, p.args)
			}
		} else {
			var res stdsql.Result
			res, err = c.execPrepared(ctx, ps, p.args)
			if startedImplicit && implicitStorageUnsupported(err) {
				// Only the storage attempt failed. The same protocol cycle
				// continues through the fallback and retains its SET changes.
				c.rollbackStorageAttempt()
				res, err = c.execPrepared(ctx, ps, p.args)
			}
			if err == nil && res != nil {
				rowsAffected, _ = res.RowsAffected()
			}
		}
		if err != nil {
			return c.failExtended(err)
		}
		if key, val, isLocal, ok := parseSetSessionCmd(ps.rawSQL); ok && key == "search_path" {
			c.recordSearchPathSetting(ps.rawSQL, val, isLocal)
		}
		p.completed = true
		if ps.tagHasCount {
			return c.wc.writeCommandCompleteCount(ps.tag, rowsAffected)
		}
		return c.wc.writeCommandComplete(ps.tag)

	default:
		return c.failExtended(&PGError{Code: SQLStateInternalError, Message: "unknown prepared statement kind"})
	}
}

func (c *connHandler) handleClose(payload []byte) error {
	if len(payload) < 2 {
		return c.failExtended(&PGError{Code: SQLStateProtocolViolation, Message: "truncated Close message"})
	}
	targetType := payload[0]
	nameBytes, _, err := readCStringBytes(payload, 1)
	if err != nil {
		return c.failExtended(err)
	}
	switch targetType {
	case 'S':
		if ps, ok := c.stmts[string(nameBytes)]; ok {
			ps.release()
			delete(c.stmts, string(nameBytes))
		}
		return c.wc.writeCloseComplete()
	case 'P':
		if len(nameBytes) == 0 {
			c.unnamedPortal.drop()
		} else if p, ok := c.portals[string(nameBytes)]; ok {
			p.drop()
			delete(c.portals, string(nameBytes))
		}
		return c.wc.writeCloseComplete()
	default:
		return c.failExtended(&PGError{Code: SQLStateProtocolViolation, Message: fmt.Sprintf("invalid Close target %q", targetType)})
	}
}

func (c *connHandler) getPortal(name string) *portal {
	if name == "" {
		if c.unnamedPortal.ps == nil {
			return nil
		}
		return &c.unnamedPortal
	}
	return c.portals[name]
}

func (c *connHandler) getPortalBytes(name []byte) *portal {
	if len(name) == 0 {
		if c.unnamedPortal.ps == nil {
			return nil
		}
		return &c.unnamedPortal
	}
	return c.portals[string(name)]
}

func (c *connHandler) prepareScanBuffers(n int) {
	if cap(c.scanVals) < n {
		c.scanVals = make([]any, n)
		c.scanPtrs = make([]any, n)
		for i := range c.scanVals {
			c.scanPtrs[i] = &c.scanVals[i]
		}
	} else {
		c.scanVals = c.scanVals[:n]
		c.scanPtrs = c.scanPtrs[:n]
		for i := range c.scanVals {
			c.scanVals[i] = nil
			c.scanPtrs[i] = &c.scanVals[i]
		}
	}
}

func (c *connHandler) streamRowsSimple(rows *stdsql.Rows, cols []colDesc) (int64, error) {
	c.prepareScanBuffers(len(cols))
	var count int64
	headerSent := false

	// If any column OID is still 0 (unknown from AST/RowSchema), peek the first row
	// to infer accurate PG OIDs before emitting RowDescription.
	needInfer := false
	for _, col := range cols {
		if col.OID == 0 {
			needInfer = true
			break
		}
	}

	if !needInfer {
		if err := c.wc.writeRowDescription(cols); err != nil {
			return 0, err
		}
		headerSent = true
	}

	for rows.Next() {
		if err := rows.Scan(c.scanPtrs...); err != nil {
			return count, err
		}
		if !headerSent {
			for i := range cols {
				if cols[i].OID == 0 {
					if c.scanVals[i] != nil {
						cols[i].OID = valueToOID(c.scanVals[i])
					} else {
						cols[i].OID = OIDText
					}
				}
			}
			if err := c.wc.writeRowDescription(cols); err != nil {
				return count, err
			}
			headerSent = true
		}
		if err := c.wc.writeDataRow(c.scanVals, cols); err != nil {
			return count, err
		}
		count++
	}
	if err := rows.Err(); err != nil {
		return count, err
	}
	if !headerSent {
		for i := range cols {
			if cols[i].OID == 0 {
				cols[i].OID = OIDText
			}
		}
		if err := c.wc.writeRowDescription(cols); err != nil {
			return count, err
		}
	}
	return count, nil
}

func (c *connHandler) activeTx() *stdsql.Tx {
	if c.tx != nil {
		return c.tx
	}
	return c.implicitTx
}

func (c *connHandler) hasStatementClockDefault(ast tdbsql.Stmt) bool {
	switch s := ast.(type) {
	case *tdbsql.InsertStmt:
		return tdbsql.HasInsertTemporalDefault(s, c.lookupRowSchema(s.Table))
	case *tdbsql.UpdateStmt:
		return tdbsql.HasUpdateTemporalDefault(s, c.lookupRowSchema(s.Table))
	default:
		return false
	}
}

func (c *connHandler) ensureImplicitDMLTx(ast tdbsql.Stmt) (bool, error) {
	if c.hasAnyTx() || !isDMLAST(ast) || (c.wc.nextMsgIsSync() && c.isSingleRowAtomicDML(ast)) {
		return false, nil
	}
	if err := c.ensureImplicitTx(); err != nil {
		if errors.Is(err, tdbsql.ErrTransactionsUnsupported) {
			return false, nil
		}
		return false, err
	}
	return c.hasImplicitTx(), nil
}

func implicitStorageUnsupported(err error) bool {
	return errors.Is(err, tdbsql.ErrTransactionsUnsupported) || errors.Is(err, collections.ErrTxnUnsupportedSchema)
}

func (c *connHandler) ensureImplicitTx() error {
	if c.hasAnyTx() || !c.hasSQLConn() {
		return nil
	}
	level := c.defaultIsolation()
	if c.directSess != nil {
		if err := c.beginDirectTx(&stdsql.TxOptions{Isolation: level}); err != nil {
			return err
		}
		c.directImplicit = true
		c.implicitIsolation = level
		return nil
	}
	tx, err := c.beginPGTx(&stdsql.TxOptions{Isolation: level})
	if err != nil {
		return err
	}
	c.implicitTx = tx
	c.implicitIsolation = level
	return nil
}

func (c *connHandler) commitImplicitTx() error {
	defer c.releaseImplicitAdvScope()
	if !c.hasImplicitTx() {
		if !c.hasExplicitTx() {
			if len(c.isolation.changes) > 0 {
				c.finishIsolation(true)
			}
			if len(c.localSessionUndo) > 0 {
				c.restoreLocalSessionOnCommit()
			}
		}
		return nil
	}
	var err error
	if c.directImplicit {
		c.directImplicit = false
		err = c.directSess.CommitContext(c.baseDatabaseCtx())
	} else {
		tx := c.implicitTx
		c.implicitTx = nil
		if err = c.flushBufferedReplies(); err != nil {
			_ = tx.Rollback()
		} else {
			err = tx.Commit()
		}
	}
	c.finishIsolation(err == nil)
	if err != nil {
		c.restoreLocalSessionAll()
	} else {
		c.restoreLocalSessionOnCommit()
	}
	return err
}

func (c *connHandler) rollbackImplicitTx() {
	defer c.releaseImplicitAdvScope()
	c.rollbackStorageAttempt()
	if !c.hasExplicitTx() {
		c.finishIsolation(false)
		c.restoreLocalSessionAll()
	}
}

func (c *connHandler) rollbackStorageAttempt() {
	if c.directImplicit {
		c.directImplicit = false
		_ = c.directSess.Rollback()
		return
	}
	if tx := c.implicitTx; tx != nil {
		c.implicitTx = nil
		_ = tx.Rollback()
	}
}

func isDMLAST(ast tdbsql.Stmt) bool {
	switch ast.(type) {
	case *tdbsql.InsertStmt, *tdbsql.UpdateStmt, *tdbsql.DeleteStmt:
		return true
	default:
		return false
	}
}

// isSingleRowAtomicDML reports whether ast is guaranteed to mutate at most one
// document/row, so executing it directly outside an implicit MVCC transaction
// preserves full statement-level atomicity even without multi-chunk rollback.
// Multi-row or full-table UPDATE/DELETE (which execute in 512-row chunks in
// TreeDB/sql) and multi-row INSERT/INSERT..SELECT return false and keep
// implicit MVCC transaction wrapping.
func (c *connHandler) isSingleRowAtomicDML(ast tdbsql.Stmt) bool {
	switch s := ast.(type) {
	case *tdbsql.InsertStmt:
		return s.Select == nil && len(s.Rows) == 1
	case *tdbsql.UpdateStmt:
		pkCol := c.uniquePKCol(s.Table)
		if pkCol == "" {
			return false
		}
		for _, a := range s.Assignments {
			if a.Column == "_id" || a.Column == pkCol {
				return false
			}
			// Require blind scalar assignments (literal or bound parameter) so
			// read-dependent expressions (e.g. x = x + 1) retain MVCC transaction
			// protection against concurrent lost updates.
			switch a.Value.(type) {
			case *tdbsql.LiteralExpr, *tdbsql.ParamExpr:
			default:
				return false
			}
		}
		return c.whereMatchesBarePK(s.Table, pkCol, s.Where)
	case *tdbsql.DeleteStmt:
		pkCol := c.uniquePKCol(s.Table)
		if pkCol == "" {
			return false
		}
		return c.whereMatchesBarePK(s.Table, pkCol, s.Where)
	default:
		return false
	}
}

func (c *connHandler) uniquePKCol(table string) string {
	// Fail closed once search_path has been modified so shadowed relations
	// (including explicit public.t names flattened by the parser) retain
	// implicit MVCC transaction protection.
	if c.searchPathTouched {
		return ""
	}
	meta, ok := c.lookupCollectionMeta(table)
	if !ok || meta == nil {
		return ""
	}
	pkCol := "_id"
	if schema := meta.Options.RowSchema; schema != nil && schema.OrderedPrimaryKeyIDs {
		for _, col := range schema.Columns {
			if col.PrimaryKey {
				return col.Name
			}
		}
	}
	if dc := meta.Options.DocumentConstraints; dc != nil && dc.OrderedPrimaryKeyIDs {
		for _, col := range dc.Columns {
			if col.PrimaryKey {
				return col.Name
			}
		}
	}
	return pkCol
}

// whereMatchesBarePK reports whether where is a bare primary-key equality
// predicate (pk = literal/param) with no conjunctive AND/OR clauses, matching
// TreeDB/sql's atomic single-row point-update/delete fast path.
func (c *connHandler) whereMatchesBarePK(table, pkCol string, where tdbsql.Expr) bool {
	if where == nil || table == "" {
		return false
	}
	bin, ok := where.(*tdbsql.BinaryExpr)
	if !ok || bin.Op != query.OpEq {
		return false
	}
	isPKCol := func(e tdbsql.Expr) bool {
		id, ok := e.(*tdbsql.IdentExpr)
		if !ok {
			return false
		}
		if len(id.Parts) == 1 {
			return id.Parts[0] == pkCol || id.Parts[0] == "_id"
		}
		if len(id.Parts) == 2 && id.Parts[0] == table {
			return id.Parts[1] == pkCol || id.Parts[1] == "_id"
		}
		return false
	}
	isScalarConst := func(e tdbsql.Expr) bool {
		switch e.(type) {
		case *tdbsql.LiteralExpr, *tdbsql.ParamExpr:
			return true
		default:
			return false
		}
	}
	return (isPKCol(bin.Left) && isScalarConst(bin.Right)) || (isPKCol(bin.Right) && isScalarConst(bin.Left))
}

func (c *connHandler) queryDB(ctx context.Context, query string, args ...any) (*stdsql.Rows, error) {
	ctx = c.queryContext(ctx)
	if c.tx != nil {
		c.txHasExecutedQuery = true
	}
	if tx := c.activeTx(); tx != nil {
		return tx.QueryContext(ctx, query, args...)
	}
	if c.sqlConn == nil {
		return nil, &PGError{Code: SQLStateInternalError, Message: "no SQL connection"}
	}
	return c.sqlConn.QueryContext(ctx, query, args...)
}

func (c *connHandler) execDB(ctx context.Context, query string, args ...any) (stdsql.Result, error) {
	ctx = c.queryContext(ctx)
	if c.tx != nil {
		c.txHasExecutedQuery = true
	}
	if tx := c.activeTx(); tx != nil {
		return tx.ExecContext(ctx, query, args...)
	}
	if c.sqlConn == nil {
		return nil, &PGError{Code: SQLStateInternalError, Message: "no SQL connection"}
	}
	return c.sqlConn.ExecContext(ctx, query, args...)
}

func (c *connHandler) queryPrepared(ctx context.Context, ps *preparedStmt, args []any) (*stdsql.Rows, error) {
	ctx = c.queryContext(ctx)
	if c.tx != nil {
		c.txHasExecutedQuery = true
	}
	if tx := c.activeTx(); tx != nil {
		// ps.stmt is prepared on the same pinned c.sqlConn that owns tx, so with
		// TreeDB's driver it executes against activeTx using the pre-parsed AST
		// instead of re-parsing ps.rewrittenSQL through tx.QueryContext.
		if ps.stmt != nil && c.srv.mgr != nil {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return ps.stmt.QueryContext(ctx, args...)
		}
		return tx.QueryContext(ctx, ps.rewrittenSQL, args...)
	}
	if ps.stmt != nil {
		return ps.stmt.QueryContext(ctx, args...)
	}
	return c.queryDB(ctx, ps.rewrittenSQL, args...)
}

func (c *connHandler) execPrepared(ctx context.Context, ps *preparedStmt, args []any) (stdsql.Result, error) {
	ctx = c.queryContext(ctx)
	if c.tx != nil {
		c.txHasExecutedQuery = true
	}
	if tx := c.activeTx(); tx != nil {
		// See queryPrepared: bypass tx.ExecContext's lexer scans and parseCache
		// lookup by executing the pre-parsed ps.stmt on the pinned connection.
		if ps.stmt != nil && c.srv.mgr != nil {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return ps.stmt.ExecContext(ctx, args...)
		}
		return tx.ExecContext(ctx, ps.rewrittenSQL, args...)
	}
	if ps.stmt != nil {
		return ps.stmt.ExecContext(ctx, args...)
	}
	return c.execDB(ctx, ps.rewrittenSQL, args...)
}

// --- Transaction Control ---

func isTxnControlKeyword(kw, rest string) bool {
	switch kw {
	case "BEGIN", "START", "COMMIT", "END", "ROLLBACK", "ABORT", "SAVEPOINT", "RELEASE":
		return true
	case "SET":
		return isSetTransactionStatement(rest)
	default:
		return false
	}
}

func isTxnControlStatement(s string) bool {
	kw, rest := firstKeywordUpperAndRest(s)
	return isTxnControlKeyword(kw, rest)
}

func isSetTransactionStatement(s string) bool {
	lex := tdbsql.NewLexer(s)
	t1 := lex.Next()
	if t1.Kind == tdbsql.TokEOF || t1.Kind == tdbsql.TokError || !strings.EqualFold(t1.Raw, "SET") {
		return false
	}
	t2 := lex.Next()
	if t2.Kind == tdbsql.TokEOF || t2.Kind == tdbsql.TokError || t2.Kind == tdbsql.TokQuotedIdent {
		return false
	}
	return strings.EqualFold(t2.Raw, "TRANSACTION")
}

func isTxnEndStatement(s string) bool {
	kw := firstKeywordUpper(s)
	return kw == "ROLLBACK" || kw == "ABORT" || kw == "COMMIT" || kw == "END"
}

func tokenizeSQL(s string) ([]tdbsql.Token, error) {
	lex := tdbsql.NewLexer(s)
	var toks []tdbsql.Token
	for {
		tok := lex.Next()
		if tok.Kind == tdbsql.TokError {
			return nil, &PGError{Code: SQLStateSyntaxError, Message: fmt.Sprintf("syntax error near %q", tok.Raw)}
		}
		if tok.Kind == tdbsql.TokEOF || tok.Kind == tdbsql.TokSemicolon {
			break
		}
		toks = append(toks, tok)
	}
	return toks, nil
}

func parseBeginTxOptions(toks []tdbsql.Token) (*stdsql.TxOptions, error) {
	return parseTxOptionsInto(nil, toks)
}

func parseBeginTxOptionsValue(toks []tdbsql.Token) (stdsql.TxOptions, error) {
	return parseTxOptionsValue(nil, toks)
}

func parseTxOptionsInto(base *stdsql.TxOptions, toks []tdbsql.Token) (*stdsql.TxOptions, error) {
	opts, err := parseTxOptionsValue(base, toks)
	if err != nil {
		return nil, err
	}
	return &opts, nil
}

func parseTxOptionsValue(base *stdsql.TxOptions, toks []tdbsql.Token) (stdsql.TxOptions, error) {
	var opts stdsql.TxOptions
	if base != nil {
		opts = *base
	}
	i := 0
	for i < len(toks) {
		if i > 0 && toks[i].Kind == tdbsql.TokComma {
			i++
			if i >= len(toks) || toks[i].Kind == tdbsql.TokComma {
				return stdsql.TxOptions{}, &PGError{Code: SQLStateSyntaxError, Message: "syntax error in transaction options"}
			}
		} else if i == 0 && toks[i].Kind == tdbsql.TokComma {
			return stdsql.TxOptions{}, &PGError{Code: SQLStateSyntaxError, Message: "syntax error in transaction options"}
		}

		kw := strings.ToUpper(toks[i].Raw)
		switch kw {
		case "READ":
			if i+1 >= len(toks) {
				return stdsql.TxOptions{}, &PGError{Code: SQLStateSyntaxError, Message: "incomplete READ transaction mode"}
			}
			next := strings.ToUpper(toks[i+1].Raw)
			switch next {
			case "ONLY":
				opts.ReadOnly = true
			case "WRITE":
				opts.ReadOnly = false
			default:
				return stdsql.TxOptions{}, &PGError{Code: SQLStateSyntaxError, Message: fmt.Sprintf("invalid READ transaction mode %q", toks[i+1].Raw)}
			}
			i += 2

		case "ISOLATION":
			if i+2 >= len(toks) || !strings.EqualFold(toks[i+1].Raw, "LEVEL") {
				return stdsql.TxOptions{}, &PGError{Code: SQLStateSyntaxError, Message: "expected ISOLATION LEVEL <level>"}
			}
			lvl1 := strings.ToUpper(toks[i+2].Raw)
			switch lvl1 {
			case "SERIALIZABLE":
				opts.Isolation = stdsql.LevelSerializable
				i += 3
			case "REPEATABLE":
				if i+3 >= len(toks) || !strings.EqualFold(toks[i+3].Raw, "READ") {
					return stdsql.TxOptions{}, &PGError{Code: SQLStateSyntaxError, Message: "expected REPEATABLE READ"}
				}
				opts.Isolation = stdsql.LevelSnapshot
				i += 4
			case "READ":
				if i+3 >= len(toks) {
					return stdsql.TxOptions{}, &PGError{Code: SQLStateSyntaxError, Message: "incomplete READ isolation level"}
				}
				lvl2 := strings.ToUpper(toks[i+3].Raw)
				switch lvl2 {
				case "COMMITTED":
					opts.Isolation = stdsql.LevelReadCommitted
				case "UNCOMMITTED":
					opts.Isolation = stdsql.LevelReadUncommitted
				default:
					return stdsql.TxOptions{}, &PGError{Code: SQLStateSyntaxError, Message: fmt.Sprintf("invalid isolation level READ %q", toks[i+3].Raw)}
				}
				i += 4
			default:
				return stdsql.TxOptions{}, fmt.Errorf("%w: unsupported isolation level %q", tdbsql.ErrTransactionsUnsupported, toks[i+2].Raw)
			}

		case "DEFERRABLE":
			return stdsql.TxOptions{}, fmt.Errorf("%w: DEFERRABLE transaction mode is not supported", tdbsql.ErrTransactionsUnsupported)

		case "NOT":
			if i+1 < len(toks) && strings.EqualFold(toks[i+1].Raw, "DEFERRABLE") {
				return stdsql.TxOptions{}, fmt.Errorf("%w: NOT DEFERRABLE transaction mode is not supported", tdbsql.ErrTransactionsUnsupported)
			}
			return stdsql.TxOptions{}, fmt.Errorf("%w: unsupported transaction mode %q", tdbsql.ErrTransactionsUnsupported, toks[i].Raw)

		default:
			return stdsql.TxOptions{}, fmt.Errorf("%w: unsupported transaction mode %q", tdbsql.ErrTransactionsUnsupported, toks[i].Raw)
		}
	}
	return opts, nil
}

func parseEndTxOptions(toks []tdbsql.Token) (chain bool, err error) {
	i := 0
	if i < len(toks) && toks[i].Kind != tdbsql.TokQuotedIdent && (strings.EqualFold(toks[i].Raw, "TRANSACTION") || strings.EqualFold(toks[i].Raw, "WORK")) {
		i++
	}
	if i == len(toks) {
		return false, nil
	}
	if toks[i].Kind != tdbsql.TokQuotedIdent && strings.EqualFold(toks[i].Raw, "AND") {
		if i+2 < len(toks) &&
			toks[i+1].Kind != tdbsql.TokQuotedIdent &&
			toks[i+2].Kind != tdbsql.TokQuotedIdent &&
			strings.EqualFold(toks[i+1].Raw, "NO") &&
			strings.EqualFold(toks[i+2].Raw, "CHAIN") &&
			i+3 == len(toks) {
			return false, nil
		}
		if i+1 < len(toks) &&
			toks[i+1].Kind != tdbsql.TokQuotedIdent &&
			strings.EqualFold(toks[i+1].Raw, "CHAIN") &&
			i+2 == len(toks) {
			return true, nil
		}
	}
	if toks[i].Kind != tdbsql.TokQuotedIdent && strings.EqualFold(toks[i].Raw, "TO") {
		return false, fmt.Errorf("%w: savepoints are not supported", tdbsql.ErrTransactionsUnsupported)
	}
	return false, fmt.Errorf("%w: unsupported transaction termination option %q", tdbsql.ErrTransactionsUnsupported, toks[i].Raw)
}

func parseRollbackToSavepoint(toks []tdbsql.Token) (name string, isRollbackTo bool, err error) {
	i := 0
	if i < len(toks) && toks[i].Kind != tdbsql.TokQuotedIdent && (strings.EqualFold(toks[i].Raw, "TRANSACTION") || strings.EqualFold(toks[i].Raw, "WORK")) {
		i++
	}
	if i >= len(toks) || toks[i].Kind == tdbsql.TokQuotedIdent || !strings.EqualFold(toks[i].Raw, "TO") {
		return "", false, nil
	}
	i++
	if i < len(toks) && toks[i].Kind != tdbsql.TokQuotedIdent && strings.EqualFold(toks[i].Raw, "SAVEPOINT") {
		i++
	}
	if i >= len(toks) || i+1 != len(toks) {
		return "", true, &PGError{Code: SQLStateSyntaxError, Message: "syntax error in ROLLBACK TO SAVEPOINT"}
	}
	name, err = tdbsql.ParseSavepointName(toks[i])
	if err != nil {
		return "", true, err
	}
	return name, true, nil
}

// matchPlainTxnControlKeyword reports whether rest (the slice starting at the
// first SQL keyword from firstKeywordUpperAndRest) is a plain single-keyword
// ASCII transaction control statement (BEGIN, COMMIT, END, ROLLBACK, or ABORT)
// followed only by optional SQL lexer whitespace and at most one trailing
// semicolon. Any extra token, option clause, comment (-- or /*), second
// semicolon, or non-lexer whitespace returns ("", false) so the caller falls
// through to tokenizeSQL.
func matchPlainTxnControlKeyword(rest string) (string, bool) {
	n := len(rest)
	i := 0
	for i < n && isSQLIdentContinue(rest[i]) {
		i++
	}
	var cmd string
	switch i {
	case 3:
		if equalFoldASCII(rest[:3], "END") {
			cmd = "END"
		}
	case 5:
		if equalFoldASCII(rest[:5], "BEGIN") {
			cmd = "BEGIN"
		} else if equalFoldASCII(rest[:5], "ABORT") {
			cmd = "ABORT"
		}
	case 6:
		if equalFoldASCII(rest[:6], "COMMIT") {
			cmd = "COMMIT"
		}
	case 8:
		if equalFoldASCII(rest[:8], "ROLLBACK") {
			cmd = "ROLLBACK"
		}
	}
	if cmd == "" {
		return "", false
	}
	seenSemi := false
	for ; i < n; i++ {
		c := rest[i]
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' {
			continue
		}
		if c == ';' && !seenSemi {
			seenSemi = true
			continue
		}
		return "", false
	}
	return cmd, true
}

func (c *connHandler) handleBeginTxn(txOpts stdsql.TxOptions) (bool, error) {
	if c.txState == 'E' {
		return true, ErrInFailedTxn
	}
	if c.txState == 'T' {
		// PG allows nested BEGIN as a no-op warning.
		return true, c.wc.writeCommandComplete("BEGIN")
	}
	if c.hasImplicitTx() {
		// Per PG extended-query pipeline semantics, BEGIN after a pipelined
		// statement before Sync promotes the existing implicit transaction into
		// an explicit transaction rather than committing it early.
		if txOpts.ReadOnly || (txOpts.Isolation != stdsql.LevelDefault && txOpts.Isolation != c.implicitIsolation) {
			return true, &PGError{
				Code:    SQLStateFeatureNotSupported,
				Message: "cannot promote active pipelined transaction with incompatible BEGIN options",
			}
		}
		txOpts.Isolation = c.implicitIsolation
		if c.directImplicit {
			c.directTx = true
			c.directImplicit = false
		} else {
			c.tx = c.implicitTx
			c.implicitTx = nil
		}
		c.releaseImplicitAdvScope()
		c.setTxOpts(txOpts)
		c.txHasExecutedQuery = true
		c.txState = 'T'
		return true, c.wc.writeCommandComplete("BEGIN")
	}
	if !c.hasSQLConn() {
		return true, &PGError{Code: SQLStateInternalError, Message: "no SQL connection"}
	}
	// Pass the server/connection-lifetime context to BeginTx (not the per-query ctx,
	// because database/sql cancels the entire transaction if BeginTx's ctx is canceled).
	if txOpts.Isolation == stdsql.LevelDefault {
		txOpts.Isolation = c.defaultIsolation()
	}
	if err := c.beginActiveExplicitTx(&txOpts); err != nil {
		return true, err
	}
	hadXactAdv := c.hasXactAdvisoryLocks()
	c.releaseImplicitAdvScope()
	c.setTxOpts(txOpts)
	c.txHasExecutedQuery = hadXactAdv
	c.txState = 'T'
	return true, c.wc.writeCommandComplete("BEGIN")
}

func (c *connHandler) handleCommitTxn(chain bool) (bool, error) {
	if chain && c.txState == 'I' {
		return true, &PGError{
			Code:    SQLStateNoActiveSQLTransaction,
			Message: "COMMIT AND CHAIN can only be used in transaction blocks",
		}
	}
	var chainOpts stdsql.TxOptions
	if chain {
		chainOpts = c.chainOptionsActiveValue()
	}
	c.closeAllPortals()
	c.savepointNames = nil
	c.txOpts = nil
	c.txHasExecutedQuery = false
	if c.txState == 'E' {
		c.txAbortedByDeadlock = false
		// Per PG spec, COMMIT in a failed transaction rolls back and returns ROLLBACK tag.
		_ = c.rollbackActiveExplicitTx()
		c.rollbackImplicitTx()
		c.finishIsolation(false)
		if chain {
			if !c.hasSQLConn() {
				c.txState = 'I'
				return true, &PGError{Code: SQLStateInternalError, Message: "no SQL connection"}
			}
			if beginErr := c.beginActiveExplicitTx(&chainOpts); beginErr != nil {
				c.txState = 'I'
				return true, beginErr
			}
			c.setTxOpts(chainOpts)
			c.txState = 'T'
			return true, c.wc.writeCommandComplete("ROLLBACK")
		}
		c.txState = 'I'
		return true, c.wc.writeCommandComplete("ROLLBACK")
	}
	if c.txState == 'I' || !c.hasExplicitTx() {
		if err := c.commitImplicitTx(); err != nil {
			return true, err
		}
		return true, c.wc.writeCommandComplete("COMMIT")
	}
	commitErr := c.commitActiveExplicitTx()
	c.finishIsolation(commitErr == nil)
	if commitErr != nil {
		c.restoreLocalSessionAll()
		c.txState = 'I'
		return true, commitErr
	}
	c.restoreLocalSessionOnCommit()
	if chain {
		if !c.hasSQLConn() {
			c.txState = 'I'
			return true, &PGError{Code: SQLStateInternalError, Message: "no SQL connection"}
		}
		if beginErr := c.beginActiveExplicitTx(&chainOpts); beginErr != nil {
			c.txState = 'I'
			return true, beginErr
		}
		c.setTxOpts(chainOpts)
		c.txState = 'T'
		return true, c.wc.writeCommandComplete("COMMIT")
	}
	c.txState = 'I'
	return true, c.wc.writeCommandComplete("COMMIT")
}

func (c *connHandler) handleRollbackTxn(chain bool) (bool, error) {
	if chain && c.txState == 'I' {
		return true, &PGError{
			Code:    SQLStateNoActiveSQLTransaction,
			Message: "ROLLBACK AND CHAIN can only be used in transaction blocks",
		}
	}
	var chainOpts stdsql.TxOptions
	if chain {
		chainOpts = c.chainOptionsActiveValue()
	}
	c.closeAllPortals()
	c.savepointNames = nil
	c.txOpts = nil
	c.txHasExecutedQuery = false
	c.txAbortedByDeadlock = false
	_ = c.rollbackActiveExplicitTx()
	c.rollbackImplicitTx()
	c.finishIsolation(false)
	if chain {
		if !c.hasSQLConn() {
			c.txState = 'I'
			return true, &PGError{Code: SQLStateInternalError, Message: "no SQL connection"}
		}
		if beginErr := c.beginActiveExplicitTx(&chainOpts); beginErr != nil {
			c.txState = 'I'
			return true, beginErr
		}
		c.setTxOpts(chainOpts)
		c.txState = 'T'
		return true, c.wc.writeCommandComplete("ROLLBACK")
	}
	c.txState = 'I'
	return true, c.wc.writeCommandComplete("ROLLBACK")
}

func (c *connHandler) tryHandleTxnControl(ctx context.Context, s string) (bool, error) {
	if hasMultipleStatements(s) {
		return true, errMultiStatement
	}
	kw, rest := firstKeywordUpperAndRest(s)
	if !isTxnControlKeyword(kw, rest) {
		return false, nil
	}
	if cmd, ok := matchPlainTxnControlKeyword(rest); ok {
		switch cmd {
		case "BEGIN":
			return c.handleBeginTxn(stdsql.TxOptions{})
		case "COMMIT", "END":
			return c.handleCommitTxn(false)
		case "ROLLBACK", "ABORT":
			return c.handleRollbackTxn(false)
		}
	}
	toks, err := tokenizeSQL(rest)
	if err != nil {
		return false, nil
	}
	if len(toks) == 0 {
		return false, nil
	}
	cmd := strings.ToUpper(toks[0].Raw)
	switch cmd {
	case "BEGIN", "START":
		optStart := 1
		if cmd == "START" {
			if len(toks) < 2 || !strings.EqualFold(toks[1].Raw, "TRANSACTION") {
				return false, nil
			}
			optStart = 2
		} else if len(toks) >= 2 && (strings.EqualFold(toks[1].Raw, "TRANSACTION") || strings.EqualFold(toks[1].Raw, "WORK")) {
			optStart = 2
		}
		if c.txState == 'E' {
			return true, ErrInFailedTxn
		}
		txOpts, err := parseBeginTxOptionsValue(toks[optStart:])
		if err != nil {
			return true, err
		}
		return c.handleBeginTxn(txOpts)

	case "COMMIT", "END":
		chain, err := parseEndTxOptions(toks[1:])
		if err != nil {
			return true, err
		}
		return c.handleCommitTxn(chain)

	case "ROLLBACK", "ABORT":
		if cmd == "ROLLBACK" {
			if spName, isRollbackTo, spErr := parseRollbackToSavepoint(toks[1:]); isRollbackTo {
				if spErr != nil {
					return true, spErr
				}
				if !c.hasExplicitTx() {
					return true, &PGError{
						Code:    SQLStateNoActiveSQLTransaction,
						Message: "ROLLBACK TO SAVEPOINT can only be used in transaction blocks",
					}
				}
				if c.txAbortedByDeadlock {
					return true, &PGError{
						Code:    "25P02",
						Message: "current transaction is aborted due to deadlock, commands ignored until end of transaction block",
					}
				}
				if err := c.execSavepointControlActive(ctx, s); err != nil {
					return true, err
				}
				// Close only portals created after the target savepoint; preserve
				// portals created before it, and restore SET LOCAL values after it.
				for i := len(c.savepointNames) - 1; i >= 0; i-- {
					if c.savepointNames[i] == spName {
						c.closePortalsAfterSavepoint(i)
						c.rollbackLocalSessionAfterSavepoint(i)
						c.isolation.rollback(i)
						c.savepointNames = c.savepointNames[:i+1]
						break
					}
				}
				// Per PostgreSQL semantics, a successful ROLLBACK TO SAVEPOINT
				// recovers the transaction from the failed ('E') state back to 'T'.
				c.txState = 'T'
				return true, c.wc.writeCommandComplete("ROLLBACK")
			}
		}
		chain, err := parseEndTxOptions(toks[1:])
		if err != nil {
			return true, err
		}
		return c.handleRollbackTxn(chain)

	case "SET":
		if len(toks) < 2 || toks[1].Kind == tdbsql.TokQuotedIdent || !strings.EqualFold(toks[1].Raw, "TRANSACTION") {
			return false, nil
		}
		if c.txState == 'E' {
			return true, ErrInFailedTxn
		}
		if len(toks) == 2 {
			return true, &PGError{Code: SQLStateSyntaxError, Message: "syntax error at end of SET TRANSACTION"}
		}
		mergedOpts, err := parseTxOptionsValue(c.txOpts, toks[2:])
		if err != nil {
			return true, err
		}
		return true, c.setCurrentOptionsActive(&mergedOpts, "SET")

	case "SAVEPOINT":
		if c.txState == 'E' {
			return true, ErrInFailedTxn
		}
		if len(toks) != 2 {
			return true, &PGError{Code: SQLStateSyntaxError, Message: "syntax error in SAVEPOINT"}
		}
		spName, err := tdbsql.ParseSavepointName(toks[1])
		if err != nil {
			return true, err
		}
		if !c.hasExplicitTx() {
			return true, &PGError{
				Code:    SQLStateNoActiveSQLTransaction,
				Message: "SAVEPOINT can only be used in transaction blocks",
			}
		}
		if err := c.execSavepointControlActive(ctx, s); err != nil {
			return true, err
		}
		c.txHasExecutedQuery = true
		c.savepointNames = append(c.savepointNames, strings.Clone(spName))
		return true, c.wc.writeCommandComplete("SAVEPOINT")

	case "RELEASE":
		if c.txState == 'E' {
			return true, ErrInFailedTxn
		}
		idx := 1
		if idx < len(toks) && toks[idx].Kind != tdbsql.TokQuotedIdent && strings.EqualFold(toks[idx].Raw, "SAVEPOINT") {
			idx++
		}
		if idx >= len(toks) || idx+1 != len(toks) {
			return true, &PGError{Code: SQLStateSyntaxError, Message: "syntax error in RELEASE SAVEPOINT"}
		}
		spName, err := tdbsql.ParseSavepointName(toks[idx])
		if err != nil {
			return true, err
		}
		if !c.hasExplicitTx() {
			return true, &PGError{
				Code:    SQLStateNoActiveSQLTransaction,
				Message: "RELEASE SAVEPOINT can only be used in transaction blocks",
			}
		}
		if err := c.execSavepointControlActive(ctx, s); err != nil {
			return true, err
		}
		for i := len(c.savepointNames) - 1; i >= 0; i-- {
			if c.savepointNames[i] == spName {
				c.promotePortalsForRelease(i)
				c.promoteLocalSessionForRelease(i)
				c.isolation.release(i)
				c.savepointNames = c.savepointNames[:i]
				break
			}
		}
		return true, c.wc.writeCommandComplete("RELEASE")

	default:
		return false, nil
	}
}

// --- Session Compatibility ---

func hasKeywordBoundary(rest string, kwLen int) bool {
	return len(rest) == kwLen || isLeadingSpaceByte(rest[kwLen])
}

func isSessionStatement(s string) bool {
	kw, rest := firstKeywordUpperAndRest(s)
	switch kw {
	case "SET":
		if !hasKeywordBoundary(rest, len(kw)) {
			return false
		}
		fields := strings.Fields(rest)
		if len(fields) >= 2 && strings.EqualFold(fields[1], "CONSTRAINTS") {
			return false
		}
		if key, _, _, ok := parseSetSessionCmd(rest); ok && key == "search_path" {
			return false
		}
		return true
	case "RESET", "DISCARD", "DEALLOCATE":
		return hasKeywordBoundary(rest, len(kw))
	case "SHOW":
		if !hasKeywordBoundary(rest, len(kw)) {
			return false
		}
		fields := strings.Fields(rest)
		if len(fields) >= 2 && (strings.EqualFold(fields[1], "TABLES") || strings.EqualFold(normalizeShowParam(fields), "search_path")) {
			return false
		}
		return true
	case "SELECT":
		return matchSessionSelect(rest) != ""
	}
	return false
}

func normalizeShowParam(fields []string) string {
	if len(fields) == 4 && strings.EqualFold(fields[1], "TRANSACTION") && strings.EqualFold(fields[2], "ISOLATION") && strings.EqualFold(fields[3], "LEVEL") {
		return "transaction_isolation"
	}
	if len(fields) == 3 && strings.EqualFold(fields[1], "TIME") && strings.EqualFold(fields[2], "ZONE") {
		return "timezone"
	}
	return strings.ToLower(unquoteToken(fields[1]))
}

func describeSessionStatement(s string) ([]colDesc, bool) {
	kw, rest := firstKeywordUpperAndRest(s)
	switch kw {
	case "SHOW":
		if !hasKeywordBoundary(rest, len(kw)) {
			return nil, false
		}
		fields := strings.Fields(rest)
		if len(fields) >= 2 && !strings.EqualFold(fields[1], "TABLES") {
			return []colDesc{{Name: normalizeShowParam(fields), OID: OIDText}}, true
		}
	case "SELECT":
		switch matchSessionSelect(rest) {
		case "selectpg_backend_pid()":
			return []colDesc{{Name: "pg_backend_pid", OID: OIDInt4}}, true
		case "selectversion()":
			return []colDesc{{Name: "version", OID: OIDText}}, true
		case "selectcurrent_database()":
			return []colDesc{{Name: "current_database", OID: OIDText}}, true
		case "select1":
			return []colDesc{{Name: "?column?", OID: OIDInt4}}, true
		}
	}
	return nil, false
}

func isUnsupportedSetTxnMode(s string) (string, bool) {
	if firstKeywordUpper(s) != "SET" {
		return "", false
	}
	var parts []string
	if toks, err := tokenizeSQL(s); err == nil && len(toks) > 0 {
		parts = make([]string, 0, len(toks))
		for _, tok := range toks {
			parts = append(parts, strings.ToLower(unquoteToken(tok.Raw)))
		}
	} else {
		for _, f := range strings.Fields(s) {
			if eq := strings.IndexByte(f, '='); eq > 0 {
				parts = append(parts, strings.ToLower(unquoteToken(f[:eq])))
				if eq+1 < len(f) {
					parts = append(parts, strings.ToLower(unquoteToken(f[eq+1:])))
				}
			} else {
				parts = append(parts, strings.ToLower(unquoteToken(f)))
			}
		}
	}
	if len(parts) < 2 || parts[0] != "set" {
		return "", false
	}
	idx := 1
	if parts[idx] == "session" && len(parts) >= 3 && parts[2] == "characteristics" {
		return "SET SESSION CHARACTERISTICS AS TRANSACTION", true
	}
	if parts[idx] == "session" || parts[idx] == "local" {
		idx++
	}
	if idx >= len(parts) {
		return "", false
	}
	switch parts[idx] {
	case "default_transaction_isolation",
		"default_transaction_read_only",
		"default_transaction_deferrable",
		"transaction_isolation",
		"transaction_read_only",
		"transaction_deferrable":
		return "SET " + parts[idx], true
	}
	return "", false
}

func (c *connHandler) tryHandleSession(s string, simpleQuery bool, format int16) (bool, error) {
	kw, rest := firstKeywordUpperAndRest(s)
	switch kw {
	case "SET":
		if !hasKeywordBoundary(rest, len(kw)) {
			return false, nil
		}
		fields := strings.Fields(rest)
		if len(fields) >= 2 && strings.EqualFold(fields[1], "CONSTRAINTS") {
			return false, nil // Forward SET CONSTRAINTS to TreeDB/sql.
		}
		if handled, err := c.handleIsolationActive(rest); handled {
			return true, err
		}
		if mode, unsupported := isUnsupportedSetTxnMode(rest); unsupported {
			return true, fmt.Errorf("%w: %s is not supported", tdbsql.ErrTransactionsUnsupported, mode)
		}
		// Record simple SET [SESSION|LOCAL] key = val / SET key TO val.
		if key, val, isLocal, ok := parseSetSessionCmd(rest); ok {
			if key == "search_path" && c.srv.mgr != nil && c.hasSQLConn() {
				c.recordSearchPathSetting(rest, val, isLocal)
				return false, nil // Forward SET search_path to TreeDB/sql.
			}
			key = strings.Clone(canonicalPGSessionParamKey(key))
			val = strings.Clone(val)
			inTx := c.hasAnyTx() || c.inImplicitBatch
			if isLocal {
				if inTx {
					c.recordSessionParam(key, val, true)
				}
				// Outside an active transaction, SET LOCAL is a no-op per PG semantics.
			} else if inTx {
				c.recordSessionParam(key, val, false)
			} else {
				actualKey, _, _ := c.findSessionKey(key)
				c.session[actualKey] = val
			}
		}
		return true, c.wc.writeCommandComplete("SET")

	case "SHOW":
		if !hasKeywordBoundary(rest, len(kw)) {
			return false, nil
		}
		fields := strings.Fields(rest)
		if len(fields) >= 2 && strings.EqualFold(fields[1], "TABLES") {
			return false, nil // Forward SHOW TABLES to TreeDB/sql.
		}
		if len(fields) >= 2 && strings.EqualFold(normalizeShowParam(fields), "search_path") && c.srv.mgr != nil && c.hasSQLConn() {
			return false, nil // Forward SHOW search_path to TreeDB/sql.
		}
		if len(fields) < 2 {
			return true, &PGError{Code: SQLStateSyntaxError, Message: "SHOW requires a parameter name"}
		}
		param := normalizeShowParam(fields)
		val, ok := c.lookupSessionParam(param)
		if !ok {
			return true, &PGError{Code: SQLStateUndefinedObject, Message: fmt.Sprintf("unrecognized configuration parameter %q", param)}
		}
		cols := []colDesc{{Name: param, OID: OIDText, Format: format}}
		if simpleQuery {
			if err := c.wc.writeRowDescription(cols); err != nil {
				return true, err
			}
		}
		if err := c.wc.writeDataRow([]any{val}, cols); err != nil {
			return true, err
		}
		return true, c.wc.writeCommandComplete("SHOW")

	case "RESET":
		if !hasKeywordBoundary(rest, len(kw)) {
			return false, nil
		}
		if handled, err := c.handleIsolationActive(rest); handled {
			return true, err
		}
		return true, c.wc.writeCommandComplete("RESET")

	case "DISCARD":
		if !hasKeywordBoundary(rest, len(kw)) {
			return false, nil
		}
		fields := strings.Fields(rest)
		all := len(fields) > 1 && strings.EqualFold(fields[1], "ALL")
		if all && c.hasAnyTx() {
			return true, &PGError{Code: SQLStateActiveSQLTransaction, Message: "DISCARD ALL cannot run inside a transaction block"}
		}
		for name, ps := range c.stmts {
			ps.release()
			delete(c.stmts, name)
		}
		c.closeAllPortals()
		if c.srv.mgr != nil && c.hasSQLConn() {
			if err := c.execSessionSQL("DEALLOCATE ALL"); err != nil {
				return true, err
			}
		}
		if all {
			c.releaseSessionAdvisoryLocks()
			c.stageIsolationDefault(stdsql.LevelReadCommitted, false)
		}
		return true, c.wc.writeCommandComplete("DISCARD ALL")

	case "DEALLOCATE":
		if !hasKeywordBoundary(rest, len(kw)) {
			return false, nil
		}
		fields := strings.Fields(rest)
		if len(fields) >= 2 && strings.EqualFold(fields[len(fields)-1], "ALL") {
			for name, ps := range c.stmts {
				ps.release()
				delete(c.stmts, name)
			}
			if c.srv.mgr != nil && c.hasSQLConn() {
				if err := c.execSessionSQL("DEALLOCATE ALL"); err != nil {
					return true, err
				}
			}
			return true, c.wc.writeCommandComplete("DEALLOCATE ALL")
		}
		if len(fields) >= 2 {
			target := unquoteToken(fields[len(fields)-1])
			if ps, ok := c.stmts[target]; ok {
				ps.release()
				delete(c.stmts, target)
			} else if c.srv.mgr != nil && c.hasSQLConn() {
				// Not a protocol statement: target the SQL-level PREPARE registry.
				if err := c.execSessionSQL(rest); err != nil {
					return true, err
				}
			}
		}
		return true, c.wc.writeCommandComplete("DEALLOCATE")

	case "SELECT":
		switch matchSessionSelect(rest) {
		case "selectpg_backend_pid()":
			if c.hasExplicitTx() {
				c.txHasExecutedQuery = true
			}
			cols := []colDesc{{Name: "pg_backend_pid", OID: OIDInt4, Format: format}}
			if simpleQuery {
				if err := c.wc.writeRowDescription(cols); err != nil {
					return true, err
				}
			}
			if err := c.wc.writeDataRow([]any{int64(c.pid)}, cols); err != nil {
				return true, err
			}
			return true, c.wc.writeCommandComplete("SELECT 1")

		case "selectversion()":
			if c.hasExplicitTx() {
				c.txHasExecutedQuery = true
			}
			cols := []colDesc{{Name: "version", OID: OIDText, Format: format}}
			if simpleQuery {
				if err := c.wc.writeRowDescription(cols); err != nil {
					return true, err
				}
			}
			if err := c.wc.writeDataRow([]any{"PostgreSQL 17.0 (TreeDB)"}, cols); err != nil {
				return true, err
			}
			return true, c.wc.writeCommandComplete("SELECT 1")

		case "selectcurrent_database()":
			if c.hasExplicitTx() {
				c.txHasExecutedQuery = true
			}
			dbName := c.params["database"]
			if dbName == "" {
				dbName = "treedb"
			}
			cols := []colDesc{{Name: "current_database", OID: OIDText, Format: format}}
			if simpleQuery {
				if err := c.wc.writeRowDescription(cols); err != nil {
					return true, err
				}
			}
			if err := c.wc.writeDataRow([]any{dbName}, cols); err != nil {
				return true, err
			}
			return true, c.wc.writeCommandComplete("SELECT 1")

		case "select1":
			if c.hasExplicitTx() {
				c.txHasExecutedQuery = true
			}
			cols := []colDesc{{Name: "?column?", OID: OIDInt4, Format: format}}
			if simpleQuery {
				if err := c.wc.writeRowDescription(cols); err != nil {
					return true, err
				}
			}
			if err := c.wc.writeDataRow([]any{int64(1)}, cols); err != nil {
				return true, err
			}
			return true, c.wc.writeCommandComplete("SELECT 1")
		}
	}
	return false, nil
}

// execSessionSQL forwards a session command (SQL-level DEALLOCATE) to TreeDB/sql.
func (c *connHandler) execSessionSQL(s string) error {
	if c.directSess != nil {
		_, err := c.execSimpleDirectExec(c.baseDatabaseCtx(), s, nil, nil)
		return err
	}
	_, err := c.execDB(c.baseDatabaseCtx(), s)
	return err
}

func isComparableContext(ctx context.Context) bool {
	if ctx == nil || ctx == context.Background() || ctx == context.TODO() {
		return true
	}
	t := reflect.TypeOf(ctx)
	return t != nil && t.Kind() == reflect.Pointer
}

func (c *connHandler) queryContext(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	dbName := c.databaseName()
	if c.activeCtx != nil && ctx == c.activeCtx && c.activeCtxDB == dbName && c.activeCtxImplicit == c.inImplicitBatch {
		return ctx
	}
	if c.dbCtx != nil && c.dbCtxName == dbName {
		if ctx == c.dbCtx {
			if c.inImplicitBatch {
				return c.dbBatchCtx
			}
			return c.dbCtx
		}
		if ctx == c.dbBatchCtx && c.inImplicitBatch {
			return c.dbBatchCtx
		}
	}
	if c.cachedQueryCtx != nil &&
		c.cachedQueryDB == dbName &&
		c.cachedQueryImplicitBatch == c.inImplicitBatch &&
		ctx == c.cachedQueryParent {
		return c.cachedQueryCtx
	}

	c.ensureSessionParamFns()
	origCtx := ctx
	var out context.Context
	if c.activeCtx != nil && ctx == c.activeCtx && c.activeCtxDB == dbName && !c.activeCtxImplicit && c.inImplicitBatch {
		out = tdbsql.WithImplicitBatch(ctx)
	} else {
		out = tdbsql.WithDatabaseName(ctx, dbName)
		out = tdbsql.WithSessionParamLookup(out, c.lookupSessionParamFn)
		out = tdbsql.WithSessionParamSetter(out, c.setSessionParamFn)
		if c.inImplicitBatch {
			out = tdbsql.WithImplicitBatch(out)
		}
	}
	if isComparableContext(origCtx) {
		c.cachedQueryParent = origCtx
		c.cachedQueryDB = dbName
		c.cachedQueryImplicitBatch = c.inImplicitBatch
		c.cachedQueryCtx = out
	}
	return out
}

func canonicalPGSessionParamKey(key string) string {
	if key == "" {
		return ""
	}
	if key[0] > ' ' && key[len(key)-1] > ' ' {
		canon := true
		for i := 0; i < len(key); i++ {
			b := key[i]
			if (b >= 'A' && b <= 'Z') || b >= 0x80 {
				canon = false
				break
			}
		}
		if canon {
			if key == "treedb.max_memory_bytes" {
				return "max_memory_bytes"
			}
			return key
		}
	}
	lower := strings.ToLower(strings.TrimSpace(key))
	if lower == "treedb.max_memory_bytes" {
		return "max_memory_bytes"
	}
	return lower
}

func (c *connHandler) setSessionParam(name, value string, isLocal, reset bool) (string, error) {
	lower := canonicalPGSessionParamKey(name)
	if lower == "default_transaction_isolation" {
		level := stdsql.LevelReadCommitted
		if !reset {
			var err error
			level, err = parseIsolationLevelValue(value)
			if err != nil {
				return "", err
			}
		}
		c.stageIsolationDefault(level, isLocal)
		return isolationName(level), nil
	}
	if lower == "transaction_isolation" {
		return "", &PGError{Code: SQLStateFeatureNotSupported, Message: `set_config("transaction_isolation", ...) is not supported`}
	}
	if mode, unsupported := isUnsupportedSetTxnMode("SET " + lower); unsupported {
		return "", fmt.Errorf("%w: %s is not supported", tdbsql.ErrTransactionsUnsupported, mode)
	}
	if lower == "search_path" {
		c.searchPathTouched = true
		c.hasCustomSearchPath = !reset && !strings.EqualFold(strings.TrimSpace(value), "default") && !strings.EqualFold(strings.TrimSpace(value), "public")
	}
	actualKey, prevVal, hadPrev := c.findSessionKey(lower)
	inTx := c.hasAnyTx() || c.inImplicitBatch
	if isLocal && !inTx {
		return value, nil
	}
	if reset {
		if inTx {
			c.localSessionUndo = append(c.localSessionUndo, localSessionUndoEntry{
				savepointDepth: len(c.savepointNames),
				key:            actualKey,
				prevVal:        prevVal,
				hadPrev:        hadPrev,
				local:          isLocal,
			})
		}
		if lower != "search_path" && (value != "" || lower == "application_name" || lower == "default_tablespace") {
			c.session[actualKey] = value
		} else {
			delete(c.session, actualKey)
		}
		return value, nil
	}
	if inTx {
		c.recordSessionParam(actualKey, value, isLocal)
		return value, nil
	}
	c.session[actualKey] = value
	return value, nil
}

func (c *connHandler) lookupSessionParam(param string) (string, bool) {
	param = canonicalPGSessionParamKey(param)
	switch param {
	case "default_transaction_isolation":
		return isolationName(c.defaultIsolation()), true
	case "transaction_isolation":
		return isolationName(c.chainOptionsActiveValue().Isolation), true
	case "transaction_read_only":
		if c.hasExplicitTx() && c.txOpts != nil && c.txOpts.ReadOnly {
			return "on", true
		}
		return "off", true
	case "max_memory_bytes":
		if granted := c.admittedQueryMaxMem.Load(); granted > 0 {
			if v, ok := c.session[param]; ok && !strings.EqualFold(strings.TrimSpace(v), "default") {
				if parsed, pErr := parseSessionMemoryBytes(v); pErr == nil && parsed > 0 && parsed <= granted {
					return strconv.FormatInt(parsed, 10), true
				}
			}
			return strconv.FormatInt(granted, 10), true
		}
		if v, ok := c.session[param]; ok && !strings.EqualFold(strings.TrimSpace(v), "default") {
			return v, true
		}
		return "", false
	}
	v, ok := c.session[param]
	return v, ok
}

func parseSessionMemoryBytes(raw string) (int64, error) {
	s := strings.TrimSpace(raw)
	if len(s) >= 2 && ((s[0] == '\'' && s[len(s)-1] == '\'') || (s[0] == '"' && s[len(s)-1] == '"')) {
		s = strings.TrimSpace(s[1 : len(s)-1])
	}
	if s == "" {
		return 0, strconv.ErrSyntax
	}
	// Match sql.parseMemoryBytesValue exactly (binary multipliers for KB/MB/GB).
	upper := strings.ToUpper(s)
	mult := int64(1)
	numStr := upper
	switch {
	case strings.HasSuffix(upper, "GIB"):
		numStr, mult = strings.TrimSpace(upper[:len(upper)-3]), 1<<30
	case strings.HasSuffix(upper, "GB"):
		numStr, mult = strings.TrimSpace(upper[:len(upper)-2]), 1<<30
	case strings.HasSuffix(upper, "MIB"):
		numStr, mult = strings.TrimSpace(upper[:len(upper)-3]), 1<<20
	case strings.HasSuffix(upper, "MB"):
		numStr, mult = strings.TrimSpace(upper[:len(upper)-2]), 1<<20
	case strings.HasSuffix(upper, "KIB"):
		numStr, mult = strings.TrimSpace(upper[:len(upper)-3]), 1<<10
	case strings.HasSuffix(upper, "KB"):
		numStr, mult = strings.TrimSpace(upper[:len(upper)-2]), 1<<10
	case strings.HasSuffix(upper, "B") && len(upper) > 1:
		numStr, mult = strings.TrimSpace(upper[:len(upper)-1]), 1
	}
	n, err := strconv.ParseInt(numStr, 10, 64)
	if err != nil || n <= 0 {
		return 0, strconv.ErrSyntax
	}
	if mult > 1 && n > math.MaxInt64/mult {
		return 0, strconv.ErrRange
	}
	return n * mult, nil
}

func (c *connHandler) findSessionKey(key string) (actualKey, val string, found bool) {
	canon := canonicalPGSessionParamKey(key)
	v, ok := c.session[canon]
	return canon, v, ok
}

func (c *connHandler) recordSearchPathSetting(rawSQL, val string, isLocal bool) {
	c.searchPathTouched = true
	spVal := val
	if rawRHS, ok := rawSetSearchPathRHS(rawSQL); ok {
		spVal = rawRHS
	}
	spVal = strings.Clone(spVal)
	trimmed := strings.TrimSpace(spVal)
	isDefault := strings.EqualFold(trimmed, "default")
	inTx := c.hasAnyTx() || c.inImplicitBatch
	if isLocal {
		if inTx {
			c.recordSessionParam("search_path", spVal, true)
		}
	} else if inTx {
		c.recordSessionParam("search_path", spVal, false)
	} else if isDefault {
		if actualKey, _, found := c.findSessionKey("search_path"); found {
			delete(c.session, actualKey)
		}
	} else {
		actualKey, _, _ := c.findSessionKey("search_path")
		c.session[actualKey] = spVal
	}
	c.hasCustomSearchPath = !isDefault && !strings.EqualFold(trimmed, "public")
}

func rawSetSearchPathRHS(s string) (string, bool) {
	upper := strings.ToUpper(s)
	idx := strings.Index(upper, "SEARCH_PATH")
	if idx < 0 {
		return "", false
	}
	rest := strings.TrimSpace(s[idx+len("SEARCH_PATH"):])
	if len(rest) >= 2 && strings.EqualFold(rest[:2], "TO") && (len(rest) == 2 || rest[2] == ' ' || rest[2] == '\t' || rest[2] == '\n' || rest[2] == '\r') {
		return strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(rest[2:]), ";")), true
	}
	if strings.HasPrefix(rest, "=") {
		return strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(rest[1:]), ";")), true
	}
	return "", false
}

func (c *connHandler) setLocalSessionParam(key, val string) {
	c.recordSessionParam(key, val, true)
}

func (c *connHandler) recordSessionParam(key, val string, isLocal bool) {
	actualKey, prevVal, hadPrev := c.findSessionKey(key)
	c.localSessionUndo = append(c.localSessionUndo, localSessionUndoEntry{
		savepointDepth: len(c.savepointNames),
		key:            actualKey,
		prevVal:        prevVal,
		hadPrev:        hadPrev,
		local:          isLocal,
	})
	c.session[actualKey] = val
}

func (c *connHandler) syncHasCustomSearchPath() {
	val, ok := c.lookupSessionParam("search_path")
	if !ok {
		c.hasCustomSearchPath = false
		return
	}
	trimmed := strings.TrimSpace(val)
	c.hasCustomSearchPath = !strings.EqualFold(trimmed, "default") && !strings.EqualFold(trimmed, "public")
}

func (c *connHandler) restoreLocalSessionOnCommit() {
	var nonLocalSeen map[string]struct{}
	var restoreSearchPath bool
	var restoreSearchPathVal string
	var restoreSearchPathHadPrev bool
	for i := len(c.localSessionUndo) - 1; i >= 0; i-- {
		e := c.localSessionUndo[i]
		if !e.local {
			if nonLocalSeen == nil {
				nonLocalSeen = make(map[string]struct{})
			}
			nonLocalSeen[e.key] = struct{}{}
			continue
		}
		if _, skip := nonLocalSeen[e.key]; skip {
			continue
		}
		if e.key == "search_path" {
			restoreSearchPath = true
			restoreSearchPathVal = e.prevVal
			restoreSearchPathHadPrev = e.hadPrev
		}
		if e.hadPrev {
			c.session[e.key] = e.prevVal
		} else {
			delete(c.session, e.key)
		}
	}
	c.localSessionUndo = nil
	c.syncHasCustomSearchPath()
	if restoreSearchPath && !c.hasExplicitTx() && c.hasSQLConn() && c.srv.mgr != nil {
		target := "DEFAULT"
		if restoreSearchPathHadPrev {
			if strings.TrimSpace(restoreSearchPathVal) == "" {
				target = "''"
			} else {
				target = restoreSearchPathVal
			}
		}
		_ = c.execSessionSQL("SET search_path TO " + target)
	}
}

func (c *connHandler) restoreLocalSessionAll() {
	var restoreSearchPath bool
	var restoreSearchPathVal string
	var restoreSearchPathHadPrev bool
	for i := len(c.localSessionUndo) - 1; i >= 0; i-- {
		e := c.localSessionUndo[i]
		if e.key == "search_path" {
			restoreSearchPath = true
			restoreSearchPathVal = e.prevVal
			restoreSearchPathHadPrev = e.hadPrev
		}
		if e.hadPrev {
			c.session[e.key] = e.prevVal
		} else {
			delete(c.session, e.key)
		}
	}
	c.localSessionUndo = nil
	c.syncHasCustomSearchPath()
	if restoreSearchPath && !c.hasExplicitTx() && c.hasSQLConn() && c.srv.mgr != nil {
		target := "DEFAULT"
		if restoreSearchPathHadPrev {
			if strings.TrimSpace(restoreSearchPathVal) == "" {
				target = "''"
			} else {
				target = restoreSearchPathVal
			}
		}
		_ = c.execSessionSQL("SET search_path TO " + target)
	}
}

func (c *connHandler) rollbackLocalSessionAfterSavepoint(targetDepth int) {
	i := len(c.localSessionUndo)
	for i > 0 && c.localSessionUndo[i-1].savepointDepth > targetDepth {
		i--
		e := c.localSessionUndo[i]
		if e.hadPrev {
			c.session[e.key] = e.prevVal
		} else {
			delete(c.session, e.key)
		}
	}
	c.localSessionUndo = c.localSessionUndo[:i]
	c.syncHasCustomSearchPath()
}

func (c *connHandler) promoteLocalSessionForRelease(targetDepth int) {
	for i := range c.localSessionUndo {
		if c.localSessionUndo[i].savepointDepth > targetDepth {
			c.localSessionUndo[i].savepointDepth = targetDepth
		}
	}
}

// --- CREATE TABLE -default-engine auto-injection ---

func (c *connHandler) rewriteCreateTableDefaultEngine(sqlStr string) string {
	eng := c.srv.cfg.DefaultEngine
	if eng == "" || eng == "auto" {
		return sqlStr
	}
	lex := tdbsql.NewLexer(sqlStr)
	t1 := lex.Next()
	if t1.Kind == tdbsql.TokError || !strings.EqualFold(t1.Raw, "CREATE") {
		return sqlStr
	}
	t2 := lex.Next()
	for t2.Kind != tdbsql.TokError &&
		(strings.EqualFold(t2.Raw, "UNLOGGED") || strings.EqualFold(t2.Raw, "LOCAL") ||
			strings.EqualFold(t2.Raw, "TEMP") || strings.EqualFold(t2.Raw, "TEMPORARY")) {
		t2 = lex.Next()
	}
	if t2.Kind == tdbsql.TokError || !strings.EqualFold(t2.Raw, "TABLE") {
		return sqlStr
	}

	parsed, err := tdbsql.ParseUncached(sqlStr)
	if err != nil {
		return sqlStr
	}
	ct, ok := parsed.(*tdbsql.CreateTableStmt)
	if !ok {
		return sqlStr
	}
	// Preserve explicit ENGINE clauses and partition parent/child engine selection.
	if ct.HasEngine || ct.PartitionBy != nil || ct.PartitionOf != nil {
		return sqlStr
	}
	hasDocFormat := false
	effDocFmt := strings.ToLower(strings.TrimSpace(string(c.srv.cfg.DefaultFormat)))
	for _, opt := range ct.Options {
		if opt.Key == "document_format" {
			hasDocFormat = true
			effDocFmt = strings.ToLower(strings.TrimSpace(opt.Value))
			break
		}
	}
	if eng == "document" && !shouldInjectDocumentDefaultEngine(ct, effDocFmt) {
		return sqlStr
	}

	// Do not pin document_format on CTAS: execCreateTableAsSelect applies
	// WithDefaultFormat and auto-selects bson for BYTEA or native BSON values.
	var docFmt string
	if eng == "document" && ct.AsSelect == nil && !hasDocFormat {
		switch effDocFmt {
		case "template-v1", "template_v1", "json", "bson":
			docFmt = effDocFmt
		}
	}

	insertPos, withLParenPos := findCreateTableEngineInsertPos(sqlStr, &lex)
	// Prepend a newline before ENGINE so any trailing "-- ..." line comment
	// preceding insertPos is terminated instead of swallowing the injected clause.
	if docFmt != "" {
		if withLParenPos >= insertPos {
			docFmtAssign := "document_format = '" + docFmt + "'"
			if len(ct.Options) > 0 {
				docFmtAssign += ", "
			}
			return sqlStr[:insertPos] + "\n ENGINE = " + eng + " " + sqlStr[insertPos:withLParenPos+1] + docFmtAssign + sqlStr[withLParenPos+1:]
		}
		if withLParenPos < 0 {
			return sqlStr[:insertPos] + "\n ENGINE = " + eng + " WITH (document_format = '" + docFmt + "') " + sqlStr[insertPos:]
		}
	}
	return sqlStr[:insertPos] + "\n ENGINE = " + eng + " " + sqlStr[insertPos:]
}

func shouldInjectDocumentDefaultEngine(ct *tdbsql.CreateTableStmt, effDocFmt string) bool {
	if len(ct.Likes) > 0 || len(ct.Checks) > 0 || len(ct.ForeignKeys) > 0 || len(ct.OrderBy) > 0 {
		return false
	}
	if len(ct.Columns) == 0 {
		return true
	}
	hasDocConstraint := ct.TablePrimaryKey != ""
	for _, col := range ct.Columns {
		if len(col.Checks) > 0 || len(col.ForeignKeys) > 0 {
			return false
		}
		if col.GeneratedExpr != "" {
			return false
		}
		if col.Name == "_id" || col.Name == "_doc" || col.Name == "_score" {
			return false
		}
		if !isKnownDocDefaultColType(col) {
			return false
		}
		if len(col.UniqueConstraints) > 0 && isDocUnsupportedUniqueCol(col, effDocFmt) {
			return false
		}
		if col.PrimaryKey || !col.Nullable || col.AutoIncrement || col.DefaultExpr != "" {
			hasDocConstraint = true
		}
	}
	if len(ct.UniqueConstraints) > 0 {
		colByName := make(map[string]tdbsql.ColumnDef, len(ct.Columns))
		colByFold := make(map[string]tdbsql.ColumnDef, len(ct.Columns))
		foldAmbiguous := make(map[string]bool, len(ct.Columns))
		for _, col := range ct.Columns {
			colByName[col.Name] = col
			fold := strings.ToLower(col.Name)
			if _, exists := colByFold[fold]; exists {
				foldAmbiguous[fold] = true
			} else {
				colByFold[fold] = col
			}
		}
		for _, uq := range ct.UniqueConstraints {
			for i, colName := range uq.Columns {
				var (
					col tdbsql.ColumnDef
					ok  bool
				)
				if i < len(uq.QuotedCols) && !uq.QuotedCols[i] {
					fold := strings.ToLower(colName)
					if foldAmbiguous[fold] {
						return false
					}
					col, ok = colByFold[fold]
				} else {
					col, ok = colByName[colName]
				}
				if !ok || isDocUnsupportedUniqueCol(col, effDocFmt) {
					return false
				}
			}
		}
	}
	return hasDocConstraint
}

func isDocDefaultScalarTypeName(tn string) bool {
	switch tn {
	case "BIGINT", "INT8", "INT64", "INT", "INTEGER", "INT4", "SMALLINT", "INT2",
		"SERIAL", "SMALLSERIAL", "BIGSERIAL", "SERIAL2", "SERIAL4", "SERIAL8", "OID",
		"UBIGINT", "UINT64", "UINT", "UINT32",
		"DOUBLE", "DOUBLE PRECISION", "FLOAT8", "FLOAT64", "FLOAT", "REAL", "FLOAT4",
		"NUMERIC", "DECIMAL",
		"BOOL", "BOOLEAN",
		"TEXT", "STRING", "VARCHAR", "CHAR", "NAME", "DATE", "TIMESTAMP", "TIMESTAMPTZ",
		"INTERVAL", "INET", "CIDR", "MACADDR", "MACADDR8", "BIT", "VARBIT", "BIT VARYING", "TIMETZ", "MONEY",
		"REGCLASS", "REGTYPE", "REGPROC", "JSONPATH", "TSVECTOR", "TSQUERY", "REGCONFIG":
		return true
	default:
		return false
	}
}

func isKnownDocDefaultColType(col tdbsql.ColumnDef) bool {
	tn := strings.ToUpper(strings.TrimSpace(col.TypeName))
	if isDocDefaultScalarTypeName(tn) {
		return true
	}
	switch tn {
	case "BYTEA", "BYTES", "BLOB", "BINARY", "VARBINARY", "JSON", "JSONB", "VECTOR":
		return true
	default:
		// Conservatively keep ENGINE = row for UUID, arrays, and any DOMAIN or
		// user-defined type whose underlying storage type is unknown.
		return false
	}
}

func isDocUnsupportedUniqueCol(col tdbsql.ColumnDef, effDocFmt string) bool {
	if col.VectorDims > 0 {
		return true
	}
	tn := strings.ToUpper(strings.TrimSpace(col.TypeName))
	if isDocDefaultScalarTypeName(tn) {
		return false
	}
	switch tn {
	case "BYTEA", "BYTES", "BLOB", "BINARY", "VARBINARY":
		return effDocFmt == "bson"
	default:
		// Conservatively keep ENGINE = row for JSON/JSONB, VECTOR, arrays, and
		// any DOMAIN or user-defined type whose underlying storage type is unknown.
		return true
	}
}

func findCreateTableEngineInsertPos(sqlStr string, lex *tdbsql.Lexer) (insertPos, withLParenPos int) {
	depth := 0
	insertPos = len(sqlStr)
	withLParenPos = -1
	expectWithLParen := false
	for {
		tok := lex.Next()
		if tok.Kind == tdbsql.TokError || tok.Kind == tdbsql.TokEOF {
			break
		}
		if expectWithLParen {
			expectWithLParen = false
			if depth == 0 && tok.Kind == tdbsql.TokLParen {
				withLParenPos = tok.Pos
				depth++
				continue
			}
		}
		switch tok.Kind {
		case tdbsql.TokLParen:
			depth++
		case tdbsql.TokRParen:
			if depth > 0 {
				depth--
			}
		case tdbsql.TokSemicolon:
			if depth == 0 && tok.Pos < insertPos {
				insertPos = tok.Pos
			}
			if depth == 0 {
				return insertPos, withLParenPos
			}
		case tdbsql.TokWith:
			if depth == 0 && tok.Pos < insertPos {
				insertPos = tok.Pos
			}
			if depth == 0 {
				expectWithLParen = true
			}
		case tdbsql.TokAs:
			if depth == 0 && tok.Pos < insertPos {
				insertPos = tok.Pos
			}
			if depth == 0 {
				return insertPos, withLParenPos
			}
		}
	}
	return insertPos, withLParenPos
}

// --- AST & Schema Metadata Resolution ---

// classifyNonReturningDML fast-classifies simple INSERT/UPDATE/DELETE statements
// that do not contain RETURNING anywhere in the SQL text, avoiding a redundant
// tdbsql.Parse call (and global parseCache mutex acquisition) in pgwire before
// sql/driver.go parses and executes the statement.
func classifyNonReturningDML(sqlStr string) (tag string, ok bool) {
	i := 0
	n := len(sqlStr)
	for i < n {
		c := sqlStr[i]
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v' {
			i++
			continue
		}
		if c == '-' && i+1 < n && sqlStr[i+1] == '-' {
			i += 2
			for i < n && sqlStr[i] != '\n' {
				i++
			}
			continue
		}
		if c == '/' && i+1 < n && sqlStr[i+1] == '*' {
			i += 2
			closed := false
			for i+1 < n {
				if sqlStr[i] == '*' && sqlStr[i+1] == '/' {
					i += 2
					closed = true
					break
				}
				i++
			}
			if !closed {
				return "", false
			}
			continue
		}
		break
	}
	start := i
	for i < n {
		c := sqlStr[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' {
			i++
			continue
		}
		break
	}
	word := sqlStr[start:i]
	switch {
	case len(word) == 6 && strings.EqualFold(word, "INSERT"):
		tag = "INSERT 0 "
	case len(word) == 6 && strings.EqualFold(word, "UPDATE"):
		tag = "UPDATE "
	case len(word) == 6 && strings.EqualFold(word, "DELETE"):
		tag = "DELETE "
	default:
		return "", false
	}
	if containsFoldASCII(sqlStr[i:], "returning") {
		return "", false
	}
	return tag, true
}

// containsFoldASCII reports whether s contains the lowercase ASCII substring needle,
// matched case-insensitively with zero allocations.
func containsFoldASCII(s, needle string) bool {
	if len(needle) == 0 {
		return true
	}
	if len(s) < len(needle) {
		return false
	}
	limit := len(s) - len(needle)
	first := needle[0]
	if first >= 'A' && first <= 'Z' {
		// Preserves the lowercase-needle contract: s[i] is lowered before
		// comparing against needle[0], so an uppercase first byte never matches.
		return false
	}
	if first >= 'a' && first <= 'z' {
		upper := first - ('a' - 'A')
		pos := 0
		posL, posU := -1, -1 // -1 = unsearched, -2 = absent in remaining suffix
		for pos <= limit {
			if posL != -2 && posL < pos {
				if idx := strings.IndexByte(s[pos:limit+1], first); idx < 0 {
					posL = -2
				} else {
					posL = pos + idx
				}
			}
			if posU != -2 && posU < pos {
				if idx := strings.IndexByte(s[pos:limit+1], upper); idx < 0 {
					posU = -2
				} else {
					posU = pos + idx
				}
			}
			var i int
			if posL >= 0 && (posU < 0 || posL <= posU) {
				i = posL
			} else if posU >= 0 {
				i = posU
			} else {
				return false
			}
			matched := true
			for j := 1; j < len(needle); j++ {
				b := s[i+j]
				if b >= 'A' && b <= 'Z' {
					b += 'a' - 'A'
				}
				if b != needle[j] {
					matched = false
					break
				}
			}
			if matched {
				return true
			}
			pos = i + 1
		}
		return false
	}
	pos := 0
	for pos <= limit {
		idx := strings.IndexByte(s[pos:limit+1], first)
		if idx < 0 {
			return false
		}
		i := pos + idx
		matched := true
		for j := 1; j < len(needle); j++ {
			b := s[i+j]
			if b >= 'A' && b <= 'Z' {
				b += 'a' - 'A'
			}
			if b != needle[j] {
				matched = false
				break
			}
		}
		if matched {
			return true
		}
		pos = i + 1
	}
	return false
}

func classifyStmt(ast tdbsql.Stmt, rawSQL string) (isQuery bool, tag string, hasCount bool) {
	switch s := ast.(type) {
	case *tdbsql.ExplainDMLStmt:
		return true, "EXPLAIN", false
	case *tdbsql.SelectStmt:
		if s.Explain {
			return true, "EXPLAIN", false
		}
		return true, "SELECT ", true
	case *tdbsql.ShowTablesStmt:
		return true, "SHOW", false
	case *tdbsql.InsertStmt:
		return len(s.Returning) > 0, "INSERT 0 ", true
	case *tdbsql.UpdateStmt:
		return len(s.Returning) > 0, "UPDATE ", true
	case *tdbsql.DeleteStmt:
		return len(s.Returning) > 0, "DELETE ", true
	case *tdbsql.CreateTableStmt:
		return false, "CREATE TABLE", false
	case *tdbsql.DropTableStmt:
		return false, "DROP TABLE", false
	case *tdbsql.AlterTableStmt, *tdbsql.AlterTableAddColumnStmt:
		return false, "ALTER TABLE", false
	case *tdbsql.CreateIndexStmt:
		return false, "CREATE INDEX", false
	case *tdbsql.RoleStmt:
		return false, s.CommandTag(), false
	case *tdbsql.PrepareStmt:
		return false, "PREPARE", false
	case *tdbsql.DeallocateStmt:
		if s.All {
			return false, "DEALLOCATE ALL", false
		}
		return false, "DEALLOCATE", false
	case *tdbsql.MaintenanceStmt:
		return false, s.Kind.CommandTag(), false
	case *tdbsql.CommentStmt:
		return false, "COMMENT", false
	case *tdbsql.CreateTypeStmt:
		return false, "CREATE TYPE", false
	case *tdbsql.DropTypeStmt:
		return false, "DROP TYPE", false
	case *tdbsql.CreateDomainStmt:
		return false, "CREATE DOMAIN", false
	case *tdbsql.DropDomainStmt:
		return false, "DROP DOMAIN", false
	case *tdbsql.AlterTypeAddValueStmt:
		return false, "ALTER TYPE", false
	case *tdbsql.CreateFunctionStmt:
		return false, "CREATE FUNCTION", false
	case *tdbsql.DropFunctionStmt:
		return false, "DROP FUNCTION", false
	case *tdbsql.CreateSchemaStmt:
		return false, "CREATE SCHEMA", false
	case *tdbsql.DropSchemaStmt:
		return false, "DROP SCHEMA", false
	case *tdbsql.SetSearchPathStmt:
		return false, "SET", false
	case *tdbsql.ShowSearchPathStmt:
		return true, "SHOW", false
	case *tdbsql.CreateTriggerStmt:
		return false, "CREATE TRIGGER", false
	case *tdbsql.DropTriggerStmt:
		return false, "DROP TRIGGER", false
	case *tdbsql.CreateMaterializedViewStmt:
		return false, "SELECT ", true
	case *tdbsql.RefreshMaterializedViewStmt:
		return false, "REFRESH MATERIALIZED VIEW", false
	case *tdbsql.DropMaterializedViewStmt:
		return false, "DROP MATERIALIZED VIEW", false
	}
	switch firstKeywordUpper(rawSQL) {
	case "SELECT", "TABLE":
		return true, "SELECT ", true
	case "EXPLAIN":
		return true, "EXPLAIN", false
	case "SHOW":
		return true, "SHOW", false
	case "INSERT":
		return false, "INSERT 0 ", true
	case "UPDATE":
		return false, "UPDATE ", true
	case "DELETE":
		return false, "DELETE ", true
	case "CREATE":
		return false, "CREATE TABLE", false
	case "DROP":
		return false, "DROP TABLE", false
	case "GRANT", "REVOKE":
		return false, firstKeywordUpper(rawSQL), false
	case "REFRESH":
		return false, "REFRESH MATERIALIZED VIEW", false
	case "COMPACT":
		return false, "COMPACT", false
	default:
		return false, "OK", false
	}
}

// sqlPreparedTarget resolves SQL-level EXECUTE to the session's prepared inner
// statement so it is classified (rows vs. command tag) like that statement.
// Any other statement (or an unknown name) is returned unchanged.
func (c *connHandler) sqlPreparedTarget(ast tdbsql.Stmt) tdbsql.Stmt {
	ex, ok := ast.(*tdbsql.ExecuteStmt)
	if !ok {
		return ast
	}
	if c.directSess != nil {
		if inner, found := c.directSess.PreparedStatementQuery(ex.Name); found {
			return inner
		}
		return ast
	}
	if c.sqlConn == nil {
		return ast
	}
	if inner, found := tdbsql.PreparedStatementQuery(c.sqlConn, ex.Name); found {
		return inner
	}
	return ast
}

func astNumParams(ast tdbsql.Stmt) int {
	switch s := ast.(type) {
	case *tdbsql.ExplainDMLStmt:
		return astNumParams(s.Target)
	case *tdbsql.SelectStmt:
		return s.NumParam
	case *tdbsql.InsertStmt:
		return s.NumParam
	case *tdbsql.UpdateStmt:
		return s.NumParam
	case *tdbsql.DeleteStmt:
		return s.NumParam
	case *tdbsql.CreateTableStmt:
		return s.NumParam
	default:
		return 0
	}
}

func (c *connHandler) lookupCollectionMeta(table string) (*collections.CollectionMeta, bool) {
	if c.srv.mgr == nil || table == "" {
		return nil, false
	}
	meta, ok := c.srv.mgr.CachedMeta(table)
	if !ok || meta == nil {
		return nil, false
	}
	return meta, true
}

func (c *connHandler) lookupRowSchema(table string) *collections.RowSchema {
	meta, ok := c.lookupCollectionMeta(table)
	if !ok || meta == nil {
		return nil
	}
	return meta.Options.RowSchema
}

func schemaOIDMap(schema *collections.RowSchema) map[string]uint32 {
	return schemaOIDMapWith(schema, rowColDefToOID)
}

func schemaParamOIDMap(schema *collections.RowSchema) map[string]uint32 {
	return schemaOIDMapWith(schema, rowColDefToParamOID)
}

func schemaOIDMapWith(schema *collections.RowSchema, mapCol func(collections.RowColumnDef) uint32) map[string]uint32 {
	if schema == nil || len(schema.Columns) == 0 {
		return nil
	}
	m := make(map[string]uint32, len(schema.Columns))
	for _, sc := range schema.Columns {
		m[sc.Name] = mapCol(sc)
	}
	return m
}

type joinScopeEntry struct {
	table    string
	alias    string
	schema   *collections.RowSchema
	param    bool
	oids     map[string]uint32
	populate map[string]bool
}

type selectSchemaScope struct {
	primaryTable    string
	primaryAlias    string
	primarySchema   *collections.RowSchema
	primaryParam    bool
	primaryOIDs     map[string]uint32
	primaryPopulate map[string]bool

	joinTable    string
	joinAlias    string
	joinSchema   *collections.RowSchema
	joinParam    bool
	joinOIDs     map[string]uint32
	joinPopulate map[string]bool

	extraJoins []joinScopeEntry

	unnestAlias string
	paramOIDs   []uint32
}

func colDescOIDMap(cols []colDesc) (map[string]uint32, map[string]bool) {
	if len(cols) == 0 {
		return nil, nil
	}
	m := make(map[string]uint32, len(cols))
	var populated map[string]bool
	for _, col := range cols {
		m[col.Name] = col.OID
		if col.populate {
			if populated == nil {
				populated = make(map[string]bool)
			}
			populated[col.Name] = true
		}
	}
	return m, populated
}

func (c *connHandler) describeTableFuncCols(tf *tdbsql.TableFunc, alias string, colAliases []string) []colDesc {
	if tf == nil {
		return nil
	}
	var defs []tdbsql.VirtualCatalogColumn
	if c.directSess != nil {
		defs = c.directSess.DescribePGPopulateRecord(tf, colAliases)
	} else {
		defs = tdbsql.DescribePGPopulateRecord(c.srv.mgr, c.sqlConn, tf, colAliases)
	}
	if defs != nil {
		cols := make([]colDesc, len(defs))
		for i, def := range defs {
			cols[i] = colDesc{Name: def.Name, OID: def.OID, populate: true}
		}
		return cols
	}
	if strings.EqualFold(tf.Name, "PG_INPUT_ERROR_INFO") {
		names := []string{"message", "detail", "hint", "sql_error_code"}
		cols := make([]colDesc, len(names))
		for i, n := range names {
			if i < len(colAliases) && colAliases[i] != "" {
				n = colAliases[i]
			}
			cols[i] = colDesc{Name: n, OID: uint32(OIDText)}
		}
		return cols
	}
	colName := ""
	if len(colAliases) > 0 && colAliases[0] != "" {
		colName = colAliases[0]
	} else if alias != "" {
		colName = alias
	} else if tf.Name != "" {
		colName = strings.ToLower(tf.Name)
	} else {
		colName = "generate_series"
	}
	oid := uint32(OIDText)
	if strings.EqualFold(tf.Name, "GENERATE_SERIES") {
		oid = OIDInt8
	}
	cols := []colDesc{{Name: colName, OID: oid}}
	if tf.WithOrdinality {
		ordName := "ordinality"
		if len(colAliases) > 1 && colAliases[1] != "" {
			ordName = colAliases[1]
		}
		cols = append(cols, colDesc{Name: ordName, OID: OIDInt8})
	}
	return cols
}

func applyColumnAliases(cols []colDesc, colAliases []string) []colDesc {
	if len(colAliases) == 0 || len(cols) == 0 {
		return cols
	}
	renamed := make([]colDesc, len(cols))
	copy(renamed, cols)
	for i := 0; i < len(colAliases) && i < len(renamed); i++ {
		renamed[i].Name = colAliases[i]
	}
	return renamed
}

func (c *connHandler) buildSelectSchemaScope(s *tdbsql.SelectStmt) *selectSchemaScope {
	var scope selectSchemaScope
	c.populateSelectSchemaScope(&scope, s, false, nil, nil, nil, nil, false)
	return &scope
}

func (c *connHandler) buildSelectParamSchemaScope(s *tdbsql.SelectStmt, inheritedCTEs map[string][]colDesc, clientOIDs []uint32) (*selectSchemaScope, map[string][]colDesc) {
	ctes := inheritedCTEs
	if s != nil && len(s.With) > 0 {
		merged := make(map[string][]colDesc, len(inheritedCTEs)+len(s.With))
		for k, v := range inheritedCTEs {
			merged[k] = v
		}
		for _, cte := range s.With {
			if cte == nil || cte.Query == nil {
				continue
			}
			cols := c.describeSelectASTWithContext(cte.Query, clientOIDs, false, merged, nil, nil)
			if len(cte.Columns) > 0 && len(cols) > 0 {
				aliased := make([]colDesc, len(cols))
				copy(aliased, cols)
				for i := 0; i < len(cte.Columns) && i < len(aliased); i++ {
					aliased[i].Name = cte.Columns[i]
				}
				cols = aliased
			}
			merged[cte.Name] = cols
		}
		ctes = merged
	}
	var scope selectSchemaScope
	c.populateSelectSchemaScope(&scope, s, true, clientOIDs, ctes, nil, nil, false)
	return &scope, ctes
}

func (c *connHandler) lookupScopeSource(name string, explicitSchema bool, param bool, ctes map[string][]colDesc, seenViews map[string]bool, views *populateViewDescription, describeViewFields bool) (*collections.RowSchema, map[string]uint32, map[string]bool) {
	if len(ctes) > 0 {
		if cols, ok := ctes[name]; ok {
			oids, pop := colDescOIDMap(cols)
			return nil, oids, pop
		}
	}
	name = c.resolveDescriptionRelation(name, explicitSchema, seenViews)
	if schema := c.lookupRowSchema(name); schema != nil && len(schema.Columns) > 0 {
		return schema, nil, nil
	}
	if meta, ok := c.lookupCollectionMeta(name); ok {
		mapOID := sqlTypeToWireOID
		if param {
			mapOID = sqlTypeToParamOID
		}
		if dcCols := docConstraintsColsWithMapper(meta, mapOID); len(dcCols) > 0 {
			oids, pop := colDescOIDMap(dcCols)
			return nil, oids, pop
		}
	}
	if describeViewFields {
		if cols, hasPopulate, ok := c.describeViewCols(name, seenViews, views); ok &&
			(hasPopulate || (views != nil && views.recheck)) {
			oids, pop := colDescOIDMap(cols)
			return nil, oids, pop
		}
	}
	if vcols, ok := tdbsql.VirtualCatalogColumns(context.Background(), c.srv.mgr, name); ok {
		m := make(map[string]uint32, len(vcols))
		for _, vc := range vcols {
			m[vc.Name] = vc.OID
		}
		return nil, m, nil
	}
	return nil, nil, nil
}

func (c *connHandler) populateSelectSchemaScope(scope *selectSchemaScope, s *tdbsql.SelectStmt, param bool, paramOIDs []uint32, ctes map[string][]colDesc, seenViews map[string]bool, views *populateViewDescription, describeViewFields bool) {
	scope.primaryTable = s.From.Name
	scope.primaryAlias = s.From.Alias
	scope.primaryParam = param
	scope.paramOIDs = paramOIDs
	if s.From.TableFunc != nil {
		if scope.primaryTable == "" && scope.primaryAlias == "" {
			scope.primaryTable = strings.ToLower(s.From.TableFunc.Name)
		}
		scope.primaryOIDs, scope.primaryPopulate = colDescOIDMap(c.describeTableFuncCols(s.From.TableFunc, s.From.Alias, s.From.ColumnAliases))
	} else if s.From.Subquery != nil {
		subCols := applyColumnAliases(c.describeSelectASTWithContext(s.From.Subquery, paramOIDs, true, ctes, seenViews, views), s.From.ColumnAliases)
		scope.primaryOIDs, scope.primaryPopulate = colDescOIDMap(subCols)
	} else {
		scope.primarySchema, scope.primaryOIDs, scope.primaryPopulate = c.lookupScopeSource(s.From.Name, s.From.HasExplicitSchema(), param, ctes, seenViews, views, describeViewFields)
	}
	if s.Unnest != nil {
		scope.unnestAlias = s.Unnest.Alias
	}
	if s.Join != nil {
		scope.joinTable = s.Join.Table
		scope.joinAlias = s.Join.Alias
		scope.joinParam = param
		if s.Join.TableFunc != nil {
			if scope.joinTable == "" && scope.joinAlias == "" {
				scope.joinTable = strings.ToLower(s.Join.TableFunc.Name)
			}
			scope.joinOIDs, scope.joinPopulate = colDescOIDMap(c.describeTableFuncCols(s.Join.TableFunc, s.Join.Alias, s.Join.ColumnAliases))
		} else if s.Join.Subquery != nil {
			subCols := applyColumnAliases(c.describeSelectASTWithContext(s.Join.Subquery, paramOIDs, true, ctes, seenViews, views), s.Join.ColumnAliases)
			scope.joinOIDs, scope.joinPopulate = colDescOIDMap(subCols)
		} else {
			scope.joinSchema, scope.joinOIDs, scope.joinPopulate = c.lookupScopeSource(s.Join.Table, false, param, ctes, seenViews, views, describeViewFields)
		}
	}
	for _, ej := range s.ExtraJoins {
		if ej == nil {
			continue
		}
		entry := joinScopeEntry{
			table: ej.Table,
			alias: ej.Alias,
			param: param,
		}
		if ej.TableFunc != nil {
			if entry.table == "" && entry.alias == "" {
				entry.table = strings.ToLower(ej.TableFunc.Name)
			}
			entry.oids, entry.populate = colDescOIDMap(c.describeTableFuncCols(ej.TableFunc, ej.Alias, ej.ColumnAliases))
		} else if ej.Subquery != nil {
			subCols := applyColumnAliases(c.describeSelectASTWithContext(ej.Subquery, paramOIDs, true, ctes, seenViews, views), ej.ColumnAliases)
			entry.oids, entry.populate = colDescOIDMap(subCols)
		} else {
			entry.schema, entry.oids, entry.populate = c.lookupScopeSource(ej.Table, false, param, ctes, seenViews, views, describeViewFields)
		}
		if entry.schema != nil || len(entry.oids) > 0 {
			scope.extraJoins = append(scope.extraJoins, entry)
		}
	}
}

func (s *selectSchemaScope) isForeignPrefix(name string) bool {
	if s == nil || name == "" {
		return false
	}
	if s.joinAlias != "" && name == s.joinAlias {
		return true
	}
	if s.primaryAlias != "" && name == s.primaryAlias {
		return false
	}
	return s.joinTable != "" && name == s.joinTable
}

func (s *selectSchemaScope) lookupIdentOID(id *tdbsql.IdentExpr) uint32 {
	oid, _ := s.lookupIdent(id)
	return oid
}

func lookupIdentInSource(id *tdbsql.IdentExpr, schema *collections.RowSchema, param bool, oids map[string]uint32, first int, populated map[string]bool) (uint32, string) {
	var raw string
	if len(id.Parts) == first+1 {
		raw = id.Parts[first]
	} else {
		raw = strings.Join(id.Parts[first:], ".")
	}
	if schema != nil {
		if oid, ok := lookupSchemaOID(schema, raw, param); ok {
			return oid, ""
		}
		return 0, ""
	}
	if len(populated) == 0 || (oids[raw] != 0 && !populated[raw]) {
		return oids[raw], ""
	}
	if len(id.Parts) == first+1 {
		name := id.PostgresPart(first)
		if populated[name] {
			return oids[name], name
		}
	}
	return 0, ""
}

// lookupIdent returns the declared output name for populate-record fields.
func (s *selectSchemaScope) lookupIdent(id *tdbsql.IdentExpr) (uint32, string) {
	if s == nil || id == nil || len(id.Parts) == 0 {
		return 0, ""
	}
	// Match memTable.resolveIdent. An ordinary field keeps its exact spelling
	// even when another output column came from a populated record.
	if len(id.Parts) == 1 {
		col := id.Parts[0]
		if s.unnestAlias != "" && col == s.unnestAlias {
			return 0, ""
		}
		if s.joinAlias != "" && (col == s.joinAlias || (s.joinPopulate[id.PostgresPart(0)] && id.PostgresPart(0) == s.joinAlias)) {
			if oid, name := lookupIdentInSource(id, s.joinSchema, s.joinParam, s.joinOIDs, 0, s.joinPopulate); oid != 0 {
				return oid, name
			}
		}
		if oid, name := lookupIdentInSource(id, s.primarySchema, s.primaryParam, s.primaryOIDs, 0, s.primaryPopulate); oid != 0 {
			return oid, name
		}
		if s.joinSchema != nil || len(s.joinOIDs) > 0 {
			if oid, name := lookupIdentInSource(id, s.joinSchema, s.joinParam, s.joinOIDs, 0, s.joinPopulate); oid != 0 {
				return oid, name
			}
		}
		for i := range s.extraJoins {
			ej := &s.extraJoins[i]
			if oid, name := lookupIdentInSource(id, ej.schema, ej.param, ej.oids, 0, ej.populate); oid != 0 {
				return oid, name
			}
		}
		return 0, ""
	}
	matchesPrefix := func(table, alias string, populated map[string]bool) bool {
		prefix := id.Parts[0]
		if len(id.Parts) == 2 && len(populated) > 0 && populated[id.PostgresPart(1)] {
			prefix = id.PostgresPart(0)
		}
		return (alias != "" && prefix == alias) || (table != "" && prefix == table)
	}
	if (len(s.joinPopulate) > 0 && matchesPrefix(s.joinTable, s.joinAlias, s.joinPopulate)) ||
		(len(s.joinPopulate) == 0 && s.isForeignPrefix(id.Parts[0])) {
		return lookupIdentInSource(id, s.joinSchema, s.joinParam, s.joinOIDs, 1, s.joinPopulate)
	}
	for i := range s.extraJoins {
		ej := &s.extraJoins[i]
		if matchesPrefix(ej.table, ej.alias, ej.populate) {
			return lookupIdentInSource(id, ej.schema, ej.param, ej.oids, 1, ej.populate)
		}
	}
	if s.unnestAlias != "" && id.Parts[0] == s.unnestAlias {
		return 0, ""
	}
	if matchesPrefix(s.primaryTable, s.primaryAlias, s.primaryPopulate) {
		return lookupIdentInSource(id, s.primarySchema, s.primaryParam, s.primaryOIDs, 1, s.primaryPopulate)
	}
	path := id.Path()
	if s.primarySchema != nil {
		if oid, ok := lookupSchemaOID(s.primarySchema, path, s.primaryParam); ok {
			return oid, ""
		}
		return 0, ""
	}
	if !s.primaryPopulate[path] {
		return s.primaryOIDs[path], ""
	}
	return 0, ""
}

func (c *connHandler) describeSelectAST(ast tdbsql.Stmt) []colDesc {
	return c.describeSelectASTWithParams(ast, nil)
}

func (c *connHandler) describeSelectASTWithParams(ast tdbsql.Stmt, paramOIDs []uint32) []colDesc {
	return c.describeSelectASTWithContext(ast, paramOIDs, false, nil, nil, nil)
}

func docConstraintsCols(meta *collections.CollectionMeta) []colDesc {
	return docConstraintsColsWithMapper(meta, sqlTypeToWireOID)
}

func docConstraintsColsWithMapper(meta *collections.CollectionMeta, mapOID func(tdbsql.SQLType) uint32) []colDesc {
	if meta == nil || meta.Options.DocumentConstraints == nil || len(meta.Options.DocumentConstraints.Columns) == 0 {
		return nil
	}
	cols := tdbsql.DeclaredSchemaColumns(*meta)
	byName := make(map[string]collections.DocumentColumnConstraint, len(meta.Options.DocumentConstraints.Columns))
	for _, cc := range meta.Options.DocumentConstraints.Columns {
		byName[cc.Name] = cc
	}
	out := make([]colDesc, 0, len(cols))
	for _, name := range cols {
		oid := OIDText
		if cc, ok := byName[name]; ok {
			if mapped := mapOID(tdbsql.TypeFromRowColumn(cc.ToRowColumnDef())); mapped != 0 {
				oid = mapped
			}
		}
		out = append(out, colDesc{Name: name, OID: oid})
	}
	return out
}

func (c *connHandler) describeExtendedStarCols(table string) ([]colDesc, bool) {
	if c.srv.mgr == nil || table == "" {
		return nil, false
	}
	meta, ok := c.srv.mgr.CachedMeta(table)
	if !ok || meta == nil {
		return nil, false
	}
	if rs := meta.Options.RowSchema; rs != nil && len(rs.Columns) > 0 {
		hasID := false
		for _, sc := range rs.Columns {
			if sc.Name == "_id" {
				hasID = true
				break
			}
		}
		out := make([]colDesc, 0, len(rs.Columns)+1)
		if !hasID {
			out = append(out, colDesc{Name: "_id", OID: OIDText})
		}
		for _, sc := range rs.Columns {
			oid := rowColDefToOID(sc)
			if oid == 0 {
				oid = OIDText
			}
			out = append(out, colDesc{Name: sc.Name, OID: oid})
		}
		return out, true
	}
	if dcCols := docConstraintsCols(meta); len(dcCols) > 0 {
		return dcCols, true
	}
	if cached, ok := c.srv.mgr.CachedTypedStorageLayout(table); ok && cached != nil && cached.Layout.Enabled && len(cached.Layout.Fields) > 0 {
		fields := cached.Layout.Fields
		hasID := false
		for _, f := range fields {
			if f.Name == "_id" {
				hasID = true
				break
			}
		}
		out := make([]colDesc, 0, len(fields)+1)
		if !hasID {
			out = append(out, colDesc{Name: "_id", OID: OIDText})
		}
		for _, f := range fields {
			out = append(out, colDesc{Name: f.Name, OID: OIDText})
		}
		return out, true
	}
	return nil, false
}

// populateViewDescription tracks dependencies for one description, without
// modifying cached statements or their column descriptors.
type populateViewDescription struct {
	hasPopulate bool
	recheck     bool
}

func (c *connHandler) resolveDescriptionRelation(name string, explicitSchema bool, seenViews map[string]bool) string {
	// Stored view children are already bound in the creator's search path.
	// Consult the actual driver path after any SET, including transaction-local SET.
	if !c.searchPathTouched || explicitSchema || len(seenViews) != 0 {
		return name
	}
	var (
		resolved string
		found    bool
	)
	if c.directSess != nil {
		resolved, found = c.directSess.ResolveSessionRelation(context.Background(), name)
	} else {
		resolved, found = tdbsql.ResolveSessionRelation(context.Background(), c.srv.mgr, c.sqlConn, name)
	}
	if !found {
		return ""
	}
	return resolved
}

func (c *connHandler) describeViewCols(name string, seenViews map[string]bool, views *populateViewDescription) ([]colDesc, bool, bool) {
	if name == "" || c.srv.mgr == nil || seenViews[name] {
		return nil, false, false
	}
	var (
		viewSel *tdbsql.SelectStmt
		ok      bool
		err     error
	)
	if c.directSess != nil {
		viewSel, ok, err = c.directSess.LookupSessionViewSelect(context.Background(), name)
	} else {
		viewSel, ok, err = tdbsql.LookupSessionViewSelect(context.Background(), c.srv.mgr, c.sqlConn, name)
	}
	if err != nil || !ok || viewSel == nil {
		return nil, false, false
	}
	nextSeen := make(map[string]bool, len(seenViews)+1)
	for k, v := range seenViews {
		nextSeen[k] = v
	}
	nextSeen[name] = true

	child := populateViewDescription{
		hasPopulate: tdbsql.UsesPGPopulateRecord(viewSel),
		// A prepared result can outlive the populate source in an inner view.
		recheck: views != nil && views.recheck,
	}
	cols := c.describeSelectASTWithContext(viewSel, nil, true, nil, nextSeen, &child)
	if views != nil && child.hasPopulate {
		views.hasPopulate = true
	}
	return cols, child.hasPopulate, true
}

func (c *connHandler) describeNamedStarCols(name string, explicitSchema bool, ctes map[string][]colDesc, seenViews map[string]bool, views *populateViewDescription) ([]colDesc, bool) {
	if name == "" {
		return nil, false
	}
	if cteCols, ok := ctes[name]; ok {
		return cteCols, true
	}
	name = c.resolveDescriptionRelation(name, explicitSchema, seenViews)
	if starCols, ok := c.describeExtendedStarCols(name); ok {
		return starCols, true
	}
	if viewCols, _, ok := c.describeViewCols(name, seenViews, views); ok {
		return viewCols, true
	}
	if vcols, ok := tdbsql.VirtualCatalogColumns(context.Background(), c.srv.mgr, name); ok {
		out := make([]colDesc, len(vcols))
		for i, vc := range vcols {
			out[i] = colDesc{Name: vc.Name, OID: vc.OID}
		}
		return out, true
	}
	return nil, false
}

func (c *connHandler) describeJoinStarCols(j *tdbsql.JoinClause, paramOIDs []uint32, ctes map[string][]colDesc, seenViews map[string]bool, views *populateViewDescription) []colDesc {
	if j == nil {
		return nil
	}
	if j.TableFunc != nil {
		return c.describeTableFuncCols(j.TableFunc, j.Alias, j.ColumnAliases)
	}
	if j.Subquery != nil {
		return applyColumnAliases(c.describeSelectASTWithContext(j.Subquery, paramOIDs, true, ctes, seenViews, views), j.ColumnAliases)
	}
	if jCols, ok := c.describeNamedStarCols(j.Table, false, ctes, seenViews, views); ok {
		return jCols
	}
	if j.Table != "" {
		// loadCollectionToMemTable hides _doc from extended star expansion for
		// schemaless collections, exposing _id (plus any runtime document fields).
		return []colDesc{
			{Name: "_id", OID: OIDText},
		}
	}
	return nil
}

func describeUnnestStarCol(u *tdbsql.UnnestClause) colDesc {
	name := u.Alias
	if name == "" {
		name = u.Path
	}
	return colDesc{Name: name, OID: OIDText}
}

func (c *connHandler) appendExtendedJoinAndUnnestStarCols(cols []colDesc, s *tdbsql.SelectStmt, paramOIDs []uint32, ctes map[string][]colDesc, seenViews map[string]bool, views *populateViewDescription) []colDesc {
	if s.Unnest != nil && !s.Unnest.AfterJoin {
		cols = append(cols, describeUnnestStarCol(s.Unnest))
	}
	cols = append(cols, c.describeJoinStarCols(s.Join, paramOIDs, ctes, seenViews, views)...)
	for _, ej := range s.ExtraJoins {
		cols = append(cols, c.describeJoinStarCols(ej, paramOIDs, ctes, seenViews, views)...)
	}
	if s.Unnest != nil && s.Unnest.AfterJoin {
		cols = append(cols, describeUnnestStarCol(s.Unnest))
	}
	return cols
}

func (c *connHandler) describeSelectASTWithContext(ast tdbsql.Stmt, paramOIDs []uint32, inExtended bool, ctes map[string][]colDesc, seenViews map[string]bool, views *populateViewDescription) []colDesc {
	return c.describeSelectASTInto(nil, ast, paramOIDs, inExtended, ctes, seenViews, views)
}

func (c *connHandler) describeSelectASTInto(dst []colDesc, ast tdbsql.Stmt, paramOIDs []uint32, inExtended bool, ctes map[string][]colDesc, seenViews map[string]bool, views *populateViewDescription) []colDesc {
	switch s := ast.(type) {
	case *tdbsql.ExplainDMLStmt:
		return append(dst, colDesc{Name: "QUERY PLAN", OID: OIDText})
	case *tdbsql.ShowTablesStmt:
		return append(dst,
			colDesc{Name: "name", OID: OIDText},
			colDesc{Name: "engine", OID: OIDText},
			colDesc{Name: "primary_layout", OID: OIDText},
			colDesc{Name: "document_format", OID: OIDText},
			colDesc{Name: "has_column_sidecars", OID: OIDBool},
			colDesc{Name: "index_count", OID: OIDInt8},
		)
	case *tdbsql.SelectStmt:
		if s.Explain {
			return append(dst,
				colDesc{Name: "engine", OID: OIDText},
				colDesc{Name: "route", OID: OIDText},
				colDesc{Name: "selected_indexes", OID: OIDText},
				colDesc{Name: "pushed_predicates", OID: OIDText},
				colDesc{Name: "notes", OID: OIDText},
			)
		}
		if len(s.With) > 0 {
			nextCTEs := make(map[string][]colDesc, len(ctes)+len(s.With))
			for k, v := range ctes {
				nextCTEs[k] = v
			}
			for _, cte := range s.With {
				if cte == nil || cte.Query == nil {
					continue
				}
				cteCols := c.describeSelectASTWithContext(cte.Query, paramOIDs, true, nextCTEs, seenViews, views)
				if len(cte.Columns) > 0 {
					renamed := make([]colDesc, len(cteCols))
					copy(renamed, cteCols)
					for i := 0; i < len(cte.Columns) && i < len(renamed); i++ {
						renamed[i].Name = cte.Columns[i]
					}
					cteCols = renamed
				}
				nextCTEs[cte.Name] = cteCols
			}
			ctes = nextCTEs
		}
		describeViewFields := false
		for _, item := range s.Select {
			if !item.Star {
				describeViewFields = true
				break
			}
		}
		var scope selectSchemaScope
		c.populateSelectSchemaScope(&scope, s, false, paramOIDs, ctes, seenViews, views, describeViewFields)
		extended := inExtended || s.HasExtended || len(s.With) > 0 || s.From.Subquery != nil || s.From.TableFunc != nil || (s.Join != nil && (s.Join.Subquery != nil || s.Join.TableFunc != nil))
		if !extended {
			if scope.primarySchema == nil {
				if _, ok := tdbsql.VirtualCatalogColumns(context.Background(), c.srv.mgr, s.From.Name); ok {
					extended = true
				}
			}
			if !extended && s.Join != nil && scope.joinSchema == nil {
				if _, ok := tdbsql.VirtualCatalogColumns(context.Background(), c.srv.mgr, s.Join.Table); ok {
					extended = true
				}
			}
			if !extended && len(s.ExtraJoins) > 0 {
				for _, ej := range s.ExtraJoins {
					if ej != nil && ej.Table != "" {
						if _, ok := tdbsql.VirtualCatalogColumns(context.Background(), c.srv.mgr, ej.Table); ok {
							extended = true
							break
						}
					}
				}
			}
		}
		var cols []colDesc
		if cap(dst) >= len(s.Select) {
			cols = dst[:0]
		} else {
			cols = make([]colDesc, 0, len(s.Select))
		}
		for i, item := range s.Select {
			if item.Star {
				id, _ := item.Expr.(*tdbsql.IdentExpr)
				var qual string
				if id != nil && len(id.Parts) > 0 {
					qual = strings.ToLower(id.Parts[len(id.Parts)-1])
				}
				matchesQual := func(alias, name string, populate bool) bool {
					if qual == "" {
						return true
					}
					source := alias
					if source == "" {
						source = name
					}
					if populate {
						return len(id.Parts) == 1 && id.PostgresPart(0) == source
					}
					return source != "" && strings.ToLower(source) == qual
				}
				appendFilteredJoins := func() {
					if qual == "" {
						cols = c.appendExtendedJoinAndUnnestStarCols(cols, s, paramOIDs, ctes, seenViews, views)
						return
					}
					for _, j := range append([]*tdbsql.JoinClause{s.Join}, s.ExtraJoins...) {
						if j == nil {
							continue
						}
						jName := j.Table
						if jName == "" && j.TableFunc != nil {
							jName = strings.ToLower(j.TableFunc.Name)
						}
						if matchesQual(j.Alias, jName, j.TableFunc.IsPGPopulateRecord()) {
							cols = append(cols, c.describeJoinStarCols(j, paramOIDs, ctes, seenViews, views)...)
						}
					}
				}
				if s.From.TableFunc != nil {
					tfName := strings.ToLower(s.From.TableFunc.Name)
					if matchesQual(s.From.Alias, tfName, s.From.TableFunc.IsPGPopulateRecord()) {
						cols = append(cols, c.describeTableFuncCols(s.From.TableFunc, s.From.Alias, s.From.ColumnAliases)...)
					}
					appendFilteredJoins()
					continue
				}
				if s.From.Subquery != nil {
					if matchesQual(s.From.Alias, "", false) {
						cols = append(cols, applyColumnAliases(c.describeSelectASTWithContext(s.From.Subquery, paramOIDs, true, ctes, seenViews, views), s.From.ColumnAliases)...)
					}
					appendFilteredJoins()
					continue
				}
				if extended {
					if starCols, ok := c.describeNamedStarCols(s.From.Name, s.From.HasExplicitSchema(), ctes, seenViews, views); ok {
						if matchesQual(s.From.Alias, s.From.Name, false) {
							cols = append(cols, starCols...)
						}
						appendFilteredJoins()
						continue
					}
				}
				// TreeDB/sql expands native SELECT * into declared RowSchema columns
				// (or 0 columns for explicit zero-column tables), and (_id, _doc) for
				// schemaless collections.
				name := c.resolveDescriptionRelation(s.From.Name, s.From.HasExplicitSchema(), seenViews)
				if meta, ok := c.lookupCollectionMeta(name); ok {
					if meta.Options.RowSchema == nil && (meta.Options.DocumentConstraints == nil || len(meta.Options.DocumentConstraints.Columns) == 0) && meta.Options.DeclaredColumns != nil && len(*meta.Options.DeclaredColumns) == 0 {
						continue
					}
					if meta.Options.RowSchema != nil && len(meta.Options.RowSchema.Columns) > 0 {
						for _, sc := range meta.Options.RowSchema.Columns {
							oid := rowColDefToOID(sc)
							if oid == 0 {
								oid = OIDText
							}
							cols = append(cols, colDesc{Name: sc.Name, OID: oid})
						}
						continue
					}
					if dcCols := docConstraintsCols(meta); len(dcCols) > 0 {
						cols = append(cols, dcCols...)
						continue
					}
				} else if !extended && matchesQual(s.From.Alias, s.From.Name, false) {
					// Most plain stars address collections. Look up views only when
					// that metadata lookup misses, and opt in for populate results
					// or when checking a previously prepared populate projection.
					viewCols, hasPopulate, ok := c.describeViewCols(name, seenViews, views)
					if ok && (hasPopulate || (views != nil && views.recheck)) {
						cols = append(cols, viewCols...)
						appendFilteredJoins()
						continue
					}
				}
				cols = append(cols,
					colDesc{Name: "_id", OID: OIDText},
					colDesc{Name: "_doc", OID: OIDJSON},
				)
				continue
			}
			name := item.Alias
			var oid uint32
			var populate bool
			if id, ok := item.Expr.(*tdbsql.IdentExpr); ok {
				var declaredName string
				oid, declaredName = scope.lookupIdent(id)
				// As in SQL projection, an explicit alias keeps the type
				// but uses ordinary identifier lookup in the outer query.
				populate = name == "" && declaredName != ""
				if name == "" {
					name = declaredName
				}
			} else {
				oid = inferExprOID(item.Expr, &scope)
			}
			if name == "" {
				name = inferExprName(item.Expr, i)
			}
			if oid == 0 {
				oid = OIDText
			}
			cols = append(cols, colDesc{Name: name, OID: oid, populate: populate})
		}
		return cols
	case *tdbsql.InsertStmt:
		return c.describeReturningASTInto(dst, s.Table, s.Returning, paramOIDs)
	case *tdbsql.UpdateStmt:
		return c.describeReturningASTInto(dst, s.Table, s.Returning, paramOIDs)
	case *tdbsql.DeleteStmt:
		return c.describeReturningASTInto(dst, s.Table, s.Returning, paramOIDs)
	default:
		return nil
	}
}

func typedFieldValueTypeToOID(v string) uint32 {
	switch v {
	case "int8", "uint8", "int16", "uint16", "int32", "uint32", "int64", "uint64":
		return OIDInt8
	case "float32", "double":
		return OIDFloat8
	case "bool":
		return OIDBool
	case "bytes":
		return OIDBytea
	default:
		return OIDText
	}
}

func (c *connHandler) lookupTypedStorageLayout(table string) (collections.TypedStorageLayout, bool) {
	if c.srv == nil || c.srv.mgr == nil || table == "" {
		return collections.TypedStorageLayout{}, false
	}
	cached, ok := c.srv.mgr.CachedTypedStorageLayout(table)
	if !ok || cached == nil || !cached.Layout.Enabled || len(cached.Layout.Fields) == 0 {
		return collections.TypedStorageLayout{}, false
	}
	return cached.Layout, true
}

func (c *connHandler) describeReturningAST(table string, items []tdbsql.SelectItem, paramOIDs []uint32) []colDesc {
	return c.describeReturningASTInto(nil, table, items, paramOIDs)
}

func (c *connHandler) describeReturningASTInto(dst []colDesc, table string, items []tdbsql.SelectItem, paramOIDs []uint32) []colDesc {
	if len(items) == 0 {
		return nil
	}
	schema := c.lookupRowSchema(table)
	var primaryOIDs map[string]uint32
	var typedLayout collections.TypedStorageLayout
	hasTypedLayout := false
	if schema == nil || len(schema.Columns) == 0 {
		schema = nil
		if layout, ok := c.lookupTypedStorageLayout(table); ok {
			typedLayout = layout
			hasTypedLayout = true
			primaryOIDs = make(map[string]uint32, len(layout.Fields))
			for _, f := range layout.Fields {
				primaryOIDs[f.Name] = typedFieldValueTypeToOID(string(f.ValueType))
			}
		}
	}
	scope := selectSchemaScope{
		primaryTable:  table,
		primarySchema: schema,
		primaryOIDs:   primaryOIDs,
		paramOIDs:     paramOIDs,
	}
	var cols []colDesc
	if cap(dst) >= len(items) {
		cols = dst[:0]
	} else {
		cols = make([]colDesc, 0, len(items))
	}
	for i, item := range items {
		if item.Star {
			if schema != nil {
				for _, sc := range schema.Columns {
					oid := rowColDefToOID(sc)
					if oid == 0 {
						oid = OIDText
					}
					cols = append(cols, colDesc{Name: sc.Name, OID: oid})
				}
			} else if hasTypedLayout {
				for _, f := range typedLayout.Fields {
					oid := scope.primaryOIDs[f.Name]
					if oid == 0 {
						oid = OIDText
					}
					cols = append(cols, colDesc{Name: f.Name, OID: oid})
				}
			} else {
				cols = append(cols,
					colDesc{Name: "_id", OID: OIDText},
					colDesc{Name: "_doc", OID: OIDJSON},
				)
			}
			continue
		}
		name := item.Alias
		var oid uint32
		if id, ok := item.Expr.(*tdbsql.IdentExpr); ok {
			oid = scope.lookupIdentOID(id)
		} else {
			oid = inferExprOID(item.Expr, &scope)
		}
		if name == "" {
			name = inferExprName(item.Expr, i)
		}
		if oid == 0 {
			oid = OIDText
		}
		cols = append(cols, colDesc{Name: name, OID: oid})
	}
	return cols
}

func colsMatchSignature(cached, live []colDesc) bool {
	if len(cached) != len(live) {
		return false
	}
	for i := range cached {
		if cached[i].OID != live[i].OID {
			return false
		}
	}
	return true
}

// The caller has already checked the column count.
func colsMatchNames(cached, live []colDesc) bool {
	for i := range cached {
		if cached[i].Name != live[i].Name {
			return false
		}
	}
	return true
}

func (c *connHandler) resolveRowsCols(rows *stdsql.Rows, ast tdbsql.Stmt, formats []int16, paramOIDs []uint32, useDescribedNames bool) ([]colDesc, error) {
	names, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	var astCols []colDesc
	if ast != nil {
		if useDescribedNames {
			views := populateViewDescription{recheck: true}
			astCols = c.describeSelectASTWithContext(ast, paramOIDs, false, nil, nil, &views)
		} else {
			astCols = c.describeSelectASTWithParams(ast, paramOIDs)
		}
	}
	cols := make([]colDesc, len(names))
	for i, name := range names {
		var oid uint32
		if i < len(astCols) {
			oid = astCols[i].OID
			// Prepared populate queries use the same projection labels as
			// Describe. The row adapter can retain an identifier qualifier.
			if useDescribedNames {
				name = astCols[i].Name
			}
		}
		var fmtCode int16 = FormatText
		if len(formats) == 1 {
			fmtCode = formats[0]
		} else if i < len(formats) {
			fmtCode = formats[i]
		}
		cols[i] = colDesc{Name: name, OID: oid, Format: fmtCode}
	}
	return cols, nil
}

// validateStreamSelectCols verifies that the live query output names and
// expression OIDs still match the prepared/bound portal column descriptors
// before emitting any rows on the direct streaming fast path. On any mismatch,
// returning false falls back to the standard path, which surfaces
// "cached plan must not change result type".
func (c *connHandler) validateStreamSelectCols(ps *preparedStmt, cols []string, schema *collections.RowSchema, cached []colDesc) bool {
	if len(cols) != len(cached) {
		return false
	}
	for i, name := range cols {
		if cached[i].Name != name {
			return false
		}
	}
	// Fast zero-alloc check using precomputed Parse-time projection metadata
	// validated against live RowSchema column OIDs.
	if schema != nil && ps != nil {
		if ps.isSimpleStreamSelect && len(ps.simpleStreamColNames) == len(cached) {
			allFound := true
			for i, colName := range ps.simpleStreamColNames {
				found := false
				for _, sc := range schema.Columns {
					if sc.Name == colName {
						if rowColDefToOID(sc) != cached[i].OID {
							return false
						}
						found = true
						break
					}
				}
				if !found {
					allFound = false
					break
				}
			}
			if allFound {
				return true
			}
		} else if ps.isSimpleStreamStar && len(schema.Columns) == len(cached) {
			matched := true
			for i, sc := range schema.Columns {
				if sc.Name != cols[i] || rowColDefToOID(sc) != cached[i].OID {
					matched = false
					break
				}
			}
			if matched {
				return true
			}
		}
	}
	var sel *tdbsql.SelectStmt
	if ps != nil {
		sel = ps.streamSel
	}
	if sel == nil {
		return false
	}
	liveAST := c.describeSelectAST(sel)
	if len(liveAST) != len(cols) {
		return false
	}
	liveCols := make([]colDesc, len(cols))
	for i, name := range cols {
		liveCols[i] = colDesc{Name: name, OID: liveAST[i].OID}
	}
	return colsMatchSignature(cached, liveCols)
}

func inferExprName(e tdbsql.Expr, idx int) string {
	switch x := e.(type) {
	case *tdbsql.IdentExpr:
		if len(x.Parts) > 0 {
			return x.Parts[len(x.Parts)-1]
		}
	case *tdbsql.FuncExpr:
		return strings.ToLower(x.Name)
	}
	return "col" + strconv.Itoa(idx+1)
}

func oidToSQLType(oid uint32) tdbsql.SQLType {
	switch oid {
	case 0:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeUnknown}
	case OIDBool:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeBool}
	case OIDBytea:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeBytea}
	case OIDName:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeName}
	case OIDInt2:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeInt2}
	case OIDInt4:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeInt4}
	case OIDInt8:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeInt8}
	case OIDOID:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeOID}
	case OIDFloat4:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeFloat4}
	case OIDFloat8:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeFloat8}
	case 1700:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeNumeric}
	case OIDText:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeText}
	case 1042:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeBPChar}
	case OIDVarchar:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeVarchar}
	case OIDDate:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeDate}
	case OIDTimestamp:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeTimestamp}
	case OIDTimestamptz:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeTimestamptz}
	case OIDVoid:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeVoid}
	case OIDUUID:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeUUID}
	case OIDJSON:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeJSON}
	case OIDJSONB:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeJSONB}
	case OIDBoolArray:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeArray, ElemKind: tdbsql.SQLTypeBool, ArrayDims: 1}
	case OIDByteaArray:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeArray, ElemKind: tdbsql.SQLTypeBytea, ArrayDims: 1}
	case OIDNameArray:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeArray, ElemKind: tdbsql.SQLTypeName, ArrayDims: 1}
	case OIDInt2Array:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeArray, ElemKind: tdbsql.SQLTypeInt2, ArrayDims: 1}
	case OIDInt4Array:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeArray, ElemKind: tdbsql.SQLTypeInt4, ArrayDims: 1}
	case OIDInt8Array:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeArray, ElemKind: tdbsql.SQLTypeInt8, ArrayDims: 1}
	case OIDArrayOID:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeArray, ElemKind: tdbsql.SQLTypeOID, ArrayDims: 1}
	case OIDFloat4Array:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeArray, ElemKind: tdbsql.SQLTypeFloat4, ArrayDims: 1}
	case OIDFloat8Array:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeArray, ElemKind: tdbsql.SQLTypeFloat8, ArrayDims: 1}
	case OIDNumericArray:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeArray, ElemKind: tdbsql.SQLTypeNumeric, ArrayDims: 1}
	case OIDTextArray:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeArray, ElemKind: tdbsql.SQLTypeText, ArrayDims: 1}
	case OIDBPCharArray:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeArray, ElemKind: tdbsql.SQLTypeBPChar, ArrayDims: 1}
	case OIDVarcharArray:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeArray, ElemKind: tdbsql.SQLTypeVarchar, ArrayDims: 1}
	case OIDDateArray:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeArray, ElemKind: tdbsql.SQLTypeDate, ArrayDims: 1}
	case OIDTimestampArray:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeArray, ElemKind: tdbsql.SQLTypeTimestamp, ArrayDims: 1}
	case OIDTimestamptzArray:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeArray, ElemKind: tdbsql.SQLTypeTimestamptz, ArrayDims: 1}
	case OIDUUIDArray:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeArray, ElemKind: tdbsql.SQLTypeUUID, ArrayDims: 1}
	case OIDJSONArray:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeArray, ElemKind: tdbsql.SQLTypeJSON, ArrayDims: 1}
	case OIDJSONBArray:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeArray, ElemKind: tdbsql.SQLTypeJSONB, ArrayDims: 1}
	default:
		return tdbsql.SQLType{Kind: tdbsql.SQLTypeUnknown}
	}
}

func sqlTypeToOID(t tdbsql.SQLType, wireOverflowSafe bool) uint32 {
	if wireOverflowSafe && t.MayOverflowInt64 {
		return OIDText
	}
	if t.Kind == tdbsql.SQLTypeArray {
		switch t.ElemKind {
		case tdbsql.SQLTypeVarchar:
			return OIDVarcharArray
		case tdbsql.SQLTypeBPChar:
			return OIDBPCharArray
		case tdbsql.SQLTypeName:
			return OIDNameArray
		case tdbsql.SQLTypeNumeric:
			return OIDNumericArray
		case tdbsql.SQLTypeNull, tdbsql.SQLTypeUnknown, tdbsql.SQLTypeUntypedLiteral, tdbsql.SQLTypeUntypedParam:
			return 0
		default:
			return scalarOIDToArrayOID(sqlTypeToOID(tdbsql.SQLType{Kind: t.ElemKind}, false))
		}
	}
	switch t.Kind {
	case tdbsql.SQLTypeBool:
		return OIDBool
	case tdbsql.SQLTypeBytea:
		return OIDBytea
	case tdbsql.SQLTypeInt2:
		return OIDInt2
	case tdbsql.SQLTypeInt4:
		return OIDInt4
	case tdbsql.SQLTypeInt8, tdbsql.SQLTypeUint64:
		return OIDInt8
	case tdbsql.SQLTypeOID:
		return OIDOID
	case tdbsql.SQLTypeFloat4:
		return OIDFloat4
	case tdbsql.SQLTypeFloat8:
		return OIDFloat8
	case tdbsql.SQLTypeText, tdbsql.SQLTypeVarchar, tdbsql.SQLTypeBPChar, tdbsql.SQLTypeName:
		return OIDText
	case tdbsql.SQLTypeDate:
		return OIDDate
	case tdbsql.SQLTypeTimestamp:
		return OIDTimestamp
	case tdbsql.SQLTypeTimestamptz:
		return OIDTimestamptz
	case tdbsql.SQLTypeUUID:
		return OIDUUID
	case tdbsql.SQLTypeJSON:
		return OIDJSON
	case tdbsql.SQLTypeJSONB:
		return OIDJSONB
	case tdbsql.SQLTypeVoid:
		return OIDVoid
	case tdbsql.SQLTypeFloat32Vector:
		return OIDFloat4Array
	default:
		return 0
	}
}

func sqlTypeToWireOID(t tdbsql.SQLType) uint32 {
	return sqlTypeToOID(t, true)
}

func sqlTypeToParamOID(t tdbsql.SQLType) uint32 {
	if oid := sqlTypeToOID(t, false); oid != OIDNumericArray {
		return oid
	}
	return OIDText
}

func (s *selectSchemaScope) exprTypeScope(params []uint32) tdbsql.ExprTypeScope {
	return tdbsql.ExprTypeScope{
		LookupIdent: func(id *tdbsql.IdentExpr) (tdbsql.SQLType, bool) {
			oid := s.lookupIdentOID(id)
			if oid == 0 {
				return tdbsql.SQLType{}, false
			}
			return oidToSQLType(oid), true
		},
		LookupParam: func(idx int) (tdbsql.SQLType, bool) {
			var oid uint32
			if params != nil && idx >= 0 && idx < len(params) && params[idx] != 0 {
				oid = params[idx]
			} else if s != nil && idx >= 0 && idx < len(s.paramOIDs) {
				oid = s.paramOIDs[idx]
			}
			if oid == 0 {
				return tdbsql.SQLType{}, false
			}
			return oidToSQLType(oid), true
		},
	}
}

func inferExprOID(e tdbsql.Expr, scope *selectSchemaScope) uint32 {
	return inferExprOIDWithParams(e, scope, nil)
}

func inferExprOIDWithParams(e tdbsql.Expr, scope *selectSchemaScope, params []uint32) uint32 {
	if pe, ok := e.(*tdbsql.ParamExpr); ok {
		var oid uint32
		if params != nil && pe.Index >= 0 && pe.Index < len(params) && params[pe.Index] != 0 {
			oid = params[pe.Index]
		} else if scope != nil && pe.Index >= 0 && pe.Index < len(scope.paramOIDs) {
			oid = scope.paramOIDs[pe.Index]
		}
		if oid != 0 {
			return oid
		}
	}
	if fn, ok := e.(*tdbsql.FuncExpr); ok && strings.EqualFold(fn.Name, "NULLIF") && len(fn.Args) == 2 {
		if oid := inferExprOIDWithParams(fn.Args[0], scope, params); oid != 0 {
			return oid
		}
	}
	return sqlTypeToWireOID(tdbsql.InferExprType(e, scope.exprTypeScope(params)))
}

func (c *connHandler) inferParamOIDs(ast tdbsql.Stmt) ([]uint32, error) {
	return c.inferParamOIDsWithClient(ast, nil)
}

func (c *connHandler) inferParamOIDsWithClient(ast tdbsql.Stmt, clientOIDs []uint32) ([]uint32, error) {
	if ast == nil || c.srv.mgr == nil {
		return nil, nil
	}
	if exp, ok := ast.(*tdbsql.ExplainDMLStmt); ok {
		return c.inferParamOIDsWithClient(exp.Target, clientOIDs)
	}
	nParams := astNumParams(ast)
	if nParams == 0 {
		return nil, nil
	}
	if nParams < 0 || nParams > math.MaxUint16 {
		return nil, &PGError{
			Code:    SQLStateProgramLimitExceeded,
			Message: fmt.Sprintf("number of parameters (%d) exceeds wire protocol maximum (%d)", nParams, math.MaxUint16),
		}
	}
	oids := make([]uint32, nParams)
	for i := 0; i < nParams && i < len(clientOIDs); i++ {
		if clientOIDs[i] != 0 {
			oids[i] = clientOIDs[i]
		}
	}

	switch s := ast.(type) {
	case *tdbsql.SelectStmt:
		c.collectSelectParamOIDsWithCTEs(s, oids, nil, clientOIDs)
	case *tdbsql.DeleteStmt:
		schema := c.lookupRowSchema(s.Table)
		var schemaOIDs map[string]uint32
		if schema == nil || len(schema.Columns) == 0 {
			schema = nil
			schemaOIDs = c.lookupTableParamOIDMap(s.Table)
		}
		scope := &selectSchemaScope{primaryTable: s.Table, primarySchema: schema, primaryParam: true, primaryOIDs: schemaOIDs, paramOIDs: clientOIDs}
		collectExprParamOIDs(s.Where, scope, oids)
		collectReturningParamOIDs(s.Returning, scope, oids)
	case *tdbsql.UpdateStmt:
		schema := c.lookupRowSchema(s.Table)
		var schemaOIDs map[string]uint32
		if schema == nil || len(schema.Columns) == 0 {
			schema = nil
			schemaOIDs = c.lookupTableParamOIDMap(s.Table)
		}
		scope := &selectSchemaScope{primaryTable: s.Table, primarySchema: schema, primaryParam: true, primaryOIDs: schemaOIDs, paramOIDs: clientOIDs}
		for _, a := range s.Assignments {
			if pe, ok := a.Value.(*tdbsql.ParamExpr); ok && pe.Index >= 0 && pe.Index < len(oids) {
				var oid uint32
				var found bool
				if schema != nil {
					oid, found = lookupSchemaOID(schema, a.Column, true)
				} else {
					oid, found = schemaOIDs[a.Column]
				}
				if found && !isClientParamOID(scope, pe.Index) {
					oids[pe.Index] = oid
				}
			} else {
				collectExprParamOIDs(a.Value, scope, oids)
			}
		}
		collectExprParamOIDs(s.Where, scope, oids)
		collectReturningParamOIDs(s.Returning, scope, oids)
	case *tdbsql.InsertStmt:
		if s.Select != nil {
			c.collectSelectParamOIDsWithCTEs(s.Select, oids, nil, clientOIDs)
		}
		scope := &selectSchemaScope{primaryTable: s.Table, primaryParam: true, paramOIDs: clientOIDs}
		var schema *collections.RowSchema
		var schemaOIDs map[string]uint32
		if s.Table != "" {
			if meta, ok := c.lookupCollectionMeta(s.Table); ok {
				if meta.Options.RowSchema != nil && len(meta.Options.RowSchema.Columns) > 0 {
					schema = meta.Options.RowSchema
				} else {
					schemaOIDs = c.lookupTableParamOIDMap(s.Table)
				}
				if schema != nil || schemaOIDs != nil {
					cols := s.Columns
					if len(cols) == 0 {
						cols = tdbsql.DeclaredSchemaColumns(*meta)
					}
					for _, row := range s.Rows {
						for ci, expr := range row {
							if ci >= len(cols) {
								break
							}
							if pe, ok := expr.(*tdbsql.ParamExpr); ok && pe.Index >= 0 && pe.Index < len(oids) {
								var oid uint32
								var found bool
								if schema != nil {
									oid, found = lookupSchemaOID(schema, cols[ci], true)
								} else {
									oid, found = schemaOIDs[cols[ci]]
								}
								if found && !isClientParamOID(scope, pe.Index) {
									oids[pe.Index] = oid
								}
							}
						}
					}
				}
			}
		}
		scope.primarySchema = schema
		scope.primaryOIDs = schemaOIDs
		for _, row := range s.Rows {
			for _, expr := range row {
				collectExprParamOIDs(expr, scope, oids)
			}
		}
		collectReturningParamOIDs(s.Returning, scope, oids)
	}
	return oids, nil
}

// inferParamExprOID infers the expected PostgreSQL parameter OID for an
// expression compared against or combined with a $N placeholder. Unlike
// inferExprOID (which maps integer arithmetic results to OIDText for wire
// overflow safety), parameter inference preserves numeric OIDs (OIDInt8 /
// OIDFloat8) so text-encoded parameters like "43" in `WHERE n + 1 = $1`
// decode as numbers rather than strings.
func (c *connHandler) lookupTableParamOIDMap(table string) map[string]uint32 {
	if m := schemaParamOIDMap(c.lookupRowSchema(table)); m != nil {
		return m
	}
	if meta, ok := c.lookupCollectionMeta(table); ok {
		if dcCols := docConstraintsColsWithMapper(meta, sqlTypeToParamOID); len(dcCols) > 0 {
			oids, _ := colDescOIDMap(dcCols)
			return oids
		}
	}
	if layout, ok := c.lookupTypedStorageLayout(table); ok {
		m := make(map[string]uint32, len(layout.Fields))
		for _, f := range layout.Fields {
			m[f.Name] = typedFieldValueTypeToOID(string(f.ValueType))
		}
		return m
	}
	return nil
}

func collectReturningParamOIDs(items []tdbsql.SelectItem, scope *selectSchemaScope, oids []uint32) {
	for _, item := range items {
		if !item.Star && item.Expr != nil {
			collectExprParamOIDs(item.Expr, scope, oids)
		}
	}
}

func isClientParamOID(scope *selectSchemaScope, idx int) bool {
	return scope != nil && idx >= 0 && idx < len(scope.paramOIDs) && scope.paramOIDs[idx] != 0
}

func (c *connHandler) collectSelectParamOIDs(s *tdbsql.SelectStmt, oids []uint32) {
	c.collectSelectParamOIDsWithCTEs(s, oids, nil, nil)
}

func (c *connHandler) collectSelectParamOIDsWithCTEs(s *tdbsql.SelectStmt, oids []uint32, inheritedCTEs map[string][]colDesc, clientOIDs []uint32) {
	if s == nil {
		return
	}
	scope, ctes := c.buildSelectParamSchemaScope(s, inheritedCTEs, clientOIDs)
	for _, cte := range s.With {
		if cte != nil && cte.Query != nil {
			c.collectSelectParamOIDsWithCTEs(cte.Query, oids, ctes, clientOIDs)
		}
	}
	if s.From.Subquery != nil {
		c.collectSelectParamOIDsWithCTEs(s.From.Subquery, oids, ctes, clientOIDs)
	}
	if s.Join != nil && s.Join.Subquery != nil {
		c.collectSelectParamOIDsWithCTEs(s.Join.Subquery, oids, ctes, clientOIDs)
	}
	for _, ej := range s.ExtraJoins {
		if ej != nil && ej.Subquery != nil {
			c.collectSelectParamOIDsWithCTEs(ej.Subquery, oids, ctes, clientOIDs)
		}
	}
	if s.Join != nil && s.Join.OnExpr != nil {
		collectExprParamOIDs(s.Join.OnExpr, scope, oids)
		c.collectExprSubqueryParamOIDs(s.Join.OnExpr, oids, ctes, clientOIDs)
	}
	for _, ej := range s.ExtraJoins {
		if ej != nil && ej.OnExpr != nil {
			collectExprParamOIDs(ej.OnExpr, scope, oids)
			c.collectExprSubqueryParamOIDs(ej.OnExpr, oids, ctes, clientOIDs)
		}
	}
	collectTableFuncParamOIDs := func(tf *tdbsql.TableFunc) {
		if tf == nil {
			return
		}
		if len(tf.Args) == 2 {
			var oid uint32
			switch tf.Name {
			case "JSON_POPULATE_RECORD", "JSON_POPULATE_RECORDSET":
				oid = OIDJSON
			case "JSONB_POPULATE_RECORD", "JSONB_POPULATE_RECORDSET":
				oid = OIDJSONB
			}
			if oid != 0 {
				doc := tf.Args[1]
				if cast, ok := doc.(*tdbsql.CastExpr); ok {
					switch cast.TargetType {
					case "JSON":
						oid = OIDJSON
					case "JSONB":
						oid = OIDJSONB
					default:
						oid = 0
					}
					doc = cast.Expr
				}
				if p, ok := doc.(*tdbsql.ParamExpr); ok && oid != 0 && p.Index >= 0 && p.Index < len(oids) && !isClientParamOID(scope, p.Index) {
					oids[p.Index] = oid
				}
			}
		}
		for _, arg := range tf.Args {
			if strings.EqualFold(tf.Name, "GENERATE_SERIES") {
				target := arg
				if ue, ok := target.(*tdbsql.UnaryExpr); ok && ue.Op == query.OpNeg {
					target = ue.Child
				}
				if pe, ok := target.(*tdbsql.ParamExpr); ok && pe.Index >= 0 && pe.Index < len(oids) {
					if !isClientParamOID(scope, pe.Index) {
						oids[pe.Index] = OIDInt8
					}
					continue
				}
			}
			collectExprParamOIDs(arg, scope, oids)
		}
	}
	collectTableFuncParamOIDs(s.From.TableFunc)
	if s.Join != nil {
		collectTableFuncParamOIDs(s.Join.TableFunc)
	}
	for _, ej := range s.ExtraJoins {
		if ej != nil {
			collectTableFuncParamOIDs(ej.TableFunc)
		}
	}
	for _, item := range s.Select {
		if !item.Star {
			collectExprParamOIDs(item.Expr, scope, oids)
			c.collectExprSubqueryParamOIDs(item.Expr, oids, ctes, clientOIDs)
		}
	}
	collectExprParamOIDs(s.Where, scope, oids)
	c.collectExprSubqueryParamOIDs(s.Where, oids, ctes, clientOIDs)
	for _, ge := range s.GroupBy {
		collectExprParamOIDs(ge, scope, oids)
		c.collectExprSubqueryParamOIDs(ge, oids, ctes, clientOIDs)
	}
	collectExprParamOIDs(s.Having, scope, oids)
	c.collectExprSubqueryParamOIDs(s.Having, oids, ctes, clientOIDs)
	for _, ob := range s.OrderBy {
		collectExprParamOIDs(ob.Expr, scope, oids)
		c.collectExprSubqueryParamOIDs(ob.Expr, oids, ctes, clientOIDs)
	}
	if pe, ok := s.Limit.(*tdbsql.ParamExpr); ok && pe.Index >= 0 && pe.Index < len(oids) && !isClientParamOID(scope, pe.Index) {
		oids[pe.Index] = OIDInt8
	}
	if pe, ok := s.Offset.(*tdbsql.ParamExpr); ok && pe.Index >= 0 && pe.Index < len(oids) && !isClientParamOID(scope, pe.Index) {
		oids[pe.Index] = OIDInt8
	}
	for _, rhs := range s.SetOpQueries() {
		c.collectSelectParamOIDsWithCTEs(rhs, oids, ctes, clientOIDs)
	}
}

func (c *connHandler) collectExprSubqueryParamOIDs(e tdbsql.Expr, oids []uint32, ctes map[string][]colDesc, clientOIDs []uint32) {
	if e == nil {
		return
	}
	switch x := e.(type) {
	case *tdbsql.InSubqueryExpr:
		c.collectExprSubqueryParamOIDs(x.Child, oids, ctes, clientOIDs)
		c.collectSelectParamOIDsWithCTEs(x.Query, oids, ctes, clientOIDs)
	case *tdbsql.ExistsExpr:
		c.collectSelectParamOIDsWithCTEs(x.Query, oids, ctes, clientOIDs)
	case *tdbsql.SubqueryExpr:
		c.collectSelectParamOIDsWithCTEs(x.Query, oids, ctes, clientOIDs)
	case *tdbsql.BinaryExpr:
		c.collectExprSubqueryParamOIDs(x.Left, oids, ctes, clientOIDs)
		c.collectExprSubqueryParamOIDs(x.Right, oids, ctes, clientOIDs)
	case *tdbsql.UnaryExpr:
		c.collectExprSubqueryParamOIDs(x.Child, oids, ctes, clientOIDs)
	case *tdbsql.BetweenExpr:
		c.collectExprSubqueryParamOIDs(x.Child, oids, ctes, clientOIDs)
		c.collectExprSubqueryParamOIDs(x.Low, oids, ctes, clientOIDs)
		c.collectExprSubqueryParamOIDs(x.High, oids, ctes, clientOIDs)
	case *tdbsql.InExpr:
		c.collectExprSubqueryParamOIDs(x.Child, oids, ctes, clientOIDs)
		for _, item := range x.List {
			c.collectExprSubqueryParamOIDs(item, oids, ctes, clientOIDs)
		}
	case *tdbsql.FuncExpr:
		for _, arg := range x.Args {
			c.collectExprSubqueryParamOIDs(arg, oids, ctes, clientOIDs)
		}
	case *tdbsql.ArrayExpr:
		for _, elem := range x.Elements {
			c.collectExprSubqueryParamOIDs(elem, oids, ctes, clientOIDs)
		}
	case *tdbsql.SubscriptExpr:
		c.collectExprSubqueryParamOIDs(x.Target, oids, ctes, clientOIDs)
		c.collectExprSubqueryParamOIDs(x.Index, oids, ctes, clientOIDs)
	case *tdbsql.CastExpr:
		c.collectExprSubqueryParamOIDs(x.Expr, oids, ctes, clientOIDs)
	case *tdbsql.CaseExpr:
		c.collectExprSubqueryParamOIDs(x.Operand, oids, ctes, clientOIDs)
		for _, w := range x.Whens {
			c.collectExprSubqueryParamOIDs(w.Cond, oids, ctes, clientOIDs)
			c.collectExprSubqueryParamOIDs(w.Result, oids, ctes, clientOIDs)
		}
		c.collectExprSubqueryParamOIDs(x.Else, oids, ctes, clientOIDs)
	}
}

func inferParamExprOID(e tdbsql.Expr, scope *selectSchemaScope) uint32 {
	return inferParamExprOIDWithParams(e, scope, nil)
}

func inferParamExprOIDWithParams(e tdbsql.Expr, scope *selectSchemaScope, params []uint32) uint32 {
	t := tdbsql.InferExprType(e, scope.exprTypeScope(params))
	if t.Kind == tdbsql.SQLTypeUntypedLiteral {
		return OIDText
	}
	return sqlTypeToParamOID(t)
}

// fixedBinaryOperandOID returns the parameter OID dictated directly by an
// operator regardless of its sibling operand's type (e.g. || accepts text next
// to numeric, ^ accepts float8 next to integer, regex ops require text).
func fixedBinaryOperandOID(op query.BinaryOp) uint32 {
	switch op {
	case query.OpPow:
		return OIDFloat8
	case query.OpConcat, query.OpRegexMatch, query.OpRegexIMatch, query.OpRegexNotMatch, query.OpRegexNotIMatch, query.OpTextSearchMatch:
		return OIDText
	default:
		return 0
	}
}

func defaultBinaryOperandOID(op query.BinaryOp) uint32 {
	switch op {
	case query.OpDiv:
		return OIDFloat8
	case query.OpBitAnd, query.OpBitOr, query.OpBitXor, query.OpBitShiftLeft, query.OpBitShiftRight:
		return OIDInt8
	default:
		return 0
	}
}

func binaryOIDOperandFallback(op query.BinaryOp) (uint32, bool) {
	switch op {
	case query.OpDiv:
		return OIDFloat8, true
	case query.OpAdd, query.OpSub, query.OpMul, query.OpMod,
		query.OpBitAnd, query.OpBitOr, query.OpBitXor, query.OpBitShiftLeft, query.OpBitShiftRight:
		return OIDInt8, true
	default:
		return 0, false
	}
}

func resolveBinaryParamOID(op query.BinaryOp, fixedOID, otherOID uint32) uint32 {
	if fixedOID != 0 {
		return fixedOID
	}
	if otherOID != 0 {
		if otherOID == OIDOID {
			if fb, noProp := binaryOIDOperandFallback(op); noProp {
				return fb
			}
		}
		return otherOID
	}
	return defaultBinaryOperandOID(op)
}

func collectExprParamOIDs(e tdbsql.Expr, scope *selectSchemaScope, out []uint32) {
	if e == nil {
		return
	}
	switch x := e.(type) {
	case *tdbsql.BinaryExpr:
		collectExprParamOIDs(x.Left, scope, out)
		collectExprParamOIDs(x.Right, scope, out)
		fixedOID := fixedBinaryOperandOID(x.Op)
		if pe, ok := x.Right.(*tdbsql.ParamExpr); ok && pe.Index >= 0 && pe.Index < len(out) && !isClientParamOID(scope, pe.Index) {
			if oid := resolveBinaryParamOID(x.Op, fixedOID, inferParamExprOIDWithParams(x.Left, scope, out)); oid != 0 {
				out[pe.Index] = oid
			}
		}
		if pe, ok := x.Left.(*tdbsql.ParamExpr); ok && pe.Index >= 0 && pe.Index < len(out) && !isClientParamOID(scope, pe.Index) {
			if oid := resolveBinaryParamOID(x.Op, fixedOID, inferParamExprOIDWithParams(x.Right, scope, out)); oid != 0 {
				out[pe.Index] = oid
			}
		}
		if pe, ok := quantifiedArrayParamExpr(x.Right); ok && pe.Index >= 0 && pe.Index < len(out) && !isClientParamOID(scope, pe.Index) {
			t := tdbsql.QuantifiedArrayElemType(x.Left, scope.exprTypeScope(out))
			var elemOID uint32
			if t.Kind == tdbsql.SQLTypeUntypedLiteral {
				elemOID = OIDText
			} else {
				elemOID = sqlTypeToParamOID(t)
			}
			if arrOID := scalarOIDToArrayOID(elemOID); arrOID != 0 {
				out[pe.Index] = reconcileQuantifiedArrayOID(out[pe.Index], arrOID)
			}
		}
	case *tdbsql.UnaryExpr:
		if x.Op == query.OpBitNot {
			if pe, ok := x.Child.(*tdbsql.ParamExpr); ok && pe.Index >= 0 && pe.Index < len(out) && !isClientParamOID(scope, pe.Index) {
				out[pe.Index] = OIDInt8
			}
		}
		collectExprParamOIDs(x.Child, scope, out)
	case *tdbsql.BetweenExpr:
		colOID := inferParamExprOID(x.Child, scope)
		if colOID != 0 {
			if pe, ok := x.Low.(*tdbsql.ParamExpr); ok && pe.Index >= 0 && pe.Index < len(out) && !isClientParamOID(scope, pe.Index) {
				out[pe.Index] = colOID
			}
			if pe, ok := x.High.(*tdbsql.ParamExpr); ok && pe.Index >= 0 && pe.Index < len(out) && !isClientParamOID(scope, pe.Index) {
				out[pe.Index] = colOID
			}
		}
		collectExprParamOIDs(x.Child, scope, out)
		collectExprParamOIDs(x.Low, scope, out)
		collectExprParamOIDs(x.High, scope, out)
	case *tdbsql.InExpr:
		colOID := inferParamExprOID(x.Child, scope)
		if colOID != 0 {
			for _, item := range x.List {
				if pe, ok := item.(*tdbsql.ParamExpr); ok && pe.Index >= 0 && pe.Index < len(out) && !isClientParamOID(scope, pe.Index) {
					out[pe.Index] = colOID
				}
			}
		} else if pe, ok := x.Child.(*tdbsql.ParamExpr); ok && pe.Index >= 0 && pe.Index < len(out) && out[pe.Index] == 0 {
			for _, item := range x.List {
				if inferParamExprOID(item, scope) == OIDUUID {
					out[pe.Index] = OIDUUID
					break
				}
			}
		}
		collectExprParamOIDs(x.Child, scope, out)
		for _, item := range x.List {
			collectExprParamOIDs(item, scope, out)
		}
	case *tdbsql.FuncExpr:
		upper := strings.ToUpper(x.Name)
		paramOID := advisoryLockParamOID(upper, len(x.Args))
		if paramOID == 0 && len(x.Args) == 1 && (upper == "PG_IS_OTHER_TEMP_SCHEMA" || upper == "PG_CATALOG.PG_IS_OTHER_TEMP_SCHEMA") {
			paramOID = OIDOID
		} else if paramOID == 0 && len(x.Args) == 1 && (upper == "TO_REGROLE" || upper == "PG_CATALOG.TO_REGROLE") {
			paramOID = OIDText
		}
		isParseIdent := upper == "PARSE_IDENT" || upper == "PG_CATALOG.PARSE_IDENT"
		var branchParamOID uint32
		if upper == "COALESCE" {
			branchParamOID = sqlTypeToParamOID(tdbsql.InferExprType(x, scope.exprTypeScope(out)))
		} else if upper == "NULLIF" && len(x.Args) == 2 {
			if oid := sqlTypeToParamOID(tdbsql.InferExprType(x.Args[0], scope.exprTypeScope(out))); oid != 0 {
				branchParamOID = oid
			} else {
				branchParamOID = sqlTypeToParamOID(tdbsql.InferExprType(x.Args[1], scope.exprTypeScope(out)))
			}
		}
		for i, arg := range x.Args {
			if x.Name == "ARRAY_TO_STRING" {
				collectArrayToStringParamOID(i, arg, out)
			}
			if branchParamOID != 0 {
				if pe, ok := arg.(*tdbsql.ParamExpr); ok && pe.Index >= 0 && pe.Index < len(out) && out[pe.Index] == 0 {
					out[pe.Index] = branchParamOID
				}
			}
			if isParseIdent {
				if pe, ok := arg.(*tdbsql.ParamExpr); ok && pe.Index >= 0 && pe.Index < len(out) && out[pe.Index] == 0 {
					if i == 0 {
						out[pe.Index] = OIDText
					} else if i == 1 {
						out[pe.Index] = OIDBool
					}
				}
			}
			if paramOID != 0 {
				if pe, ok := arg.(*tdbsql.ParamExpr); ok && pe.Index >= 0 && pe.Index < len(out) && out[pe.Index] == 0 {
					out[pe.Index] = paramOID
				}
			}
			collectExprParamOIDs(arg, scope, out)
		}
	case *tdbsql.ArrayExpr:
		for _, elem := range x.Elements {
			collectExprParamOIDs(elem, scope, out)
		}
	case *tdbsql.SubscriptExpr:
		collectExprParamOIDs(x.Target, scope, out)
		if pe, ok := x.Index.(*tdbsql.ParamExpr); ok && pe.Index >= 0 && pe.Index < len(out) && out[pe.Index] == 0 {
			out[pe.Index] = OIDInt4
		}
		collectExprParamOIDs(x.Index, scope, out)
	case *tdbsql.CastExpr:
		if t, ok := tdbsql.ResolveCastTarget(x.TargetType); ok {
			switch oid := sqlTypeToParamOID(t); oid {
			case OIDOID, OIDUUID:
				if pe, ok := x.Expr.(*tdbsql.ParamExpr); ok && pe.Index >= 0 && pe.Index < len(out) && out[pe.Index] == 0 {
					out[pe.Index] = oid
				}
			}
		}
		collectExprParamOIDs(x.Expr, scope, out)
	case *tdbsql.CaseExpr:
		caseParamOID := sqlTypeToParamOID(tdbsql.InferExprType(x, scope.exprTypeScope(out)))
		var opParamOID uint32
		if x.Operand != nil {
			opParamOID = inferParamExprOID(x.Operand, scope)
		}
		collectExprParamOIDs(x.Operand, scope, out)
		for _, w := range x.Whens {
			if x.Operand != nil {
				condParamOID := inferParamExprOID(w.Cond, scope)
				if opParamOID != 0 {
					if pe, ok := w.Cond.(*tdbsql.ParamExpr); ok && pe.Index >= 0 && pe.Index < len(out) && out[pe.Index] == 0 {
						out[pe.Index] = opParamOID
					}
				} else if condParamOID != 0 {
					if pe, ok := x.Operand.(*tdbsql.ParamExpr); ok && pe.Index >= 0 && pe.Index < len(out) && out[pe.Index] == 0 {
						out[pe.Index] = condParamOID
					}
				}
			}
			collectExprParamOIDs(w.Cond, scope, out)
			if caseParamOID != 0 {
				if pe, ok := w.Result.(*tdbsql.ParamExpr); ok && pe.Index >= 0 && pe.Index < len(out) && out[pe.Index] == 0 {
					out[pe.Index] = caseParamOID
				}
			}
			collectExprParamOIDs(w.Result, scope, out)
		}
		if caseParamOID != 0 {
			if pe, ok := x.Else.(*tdbsql.ParamExpr); ok && pe.Index >= 0 && pe.Index < len(out) && out[pe.Index] == 0 {
				out[pe.Index] = caseParamOID
			}
		}
		collectExprParamOIDs(x.Else, scope, out)
	}
}

func advisoryLockParamOID(upper string, argCount int) uint32 {
	upper = strings.TrimPrefix(upper, "PG_CATALOG.")
	switch upper {
	case "PG_ADVISORY_LOCK",
		"PG_ADVISORY_LOCK_SHARED",
		"PG_TRY_ADVISORY_LOCK",
		"PG_TRY_ADVISORY_LOCK_SHARED",
		"PG_ADVISORY_UNLOCK",
		"PG_ADVISORY_UNLOCK_SHARED",
		"PG_ADVISORY_XACT_LOCK",
		"PG_ADVISORY_XACT_LOCK_SHARED",
		"PG_TRY_ADVISORY_XACT_LOCK",
		"PG_TRY_ADVISORY_XACT_LOCK_SHARED":
		switch argCount {
		case 1:
			return OIDInt8
		case 2:
			return OIDInt4
		}
	}
	return 0
}

func reconcileQuantifiedArrayOID(existing, candidate uint32) uint32 {
	if existing == 0 {
		return candidate
	}
	if candidate == 0 || existing == candidate {
		return existing
	}
	isIntArr := func(oid uint32) bool {
		return oid == OIDInt2Array || oid == OIDInt4Array || oid == OIDInt8Array
	}
	isFloatArr := func(oid uint32) bool {
		return oid == OIDFloat4Array || oid == OIDFloat8Array
	}
	if (isIntArr(existing) && isFloatArr(candidate)) || (isFloatArr(existing) && isIntArr(candidate)) {
		return OIDFloat8Array
	}
	if isFloatArr(existing) && isFloatArr(candidate) {
		return OIDFloat8Array
	}
	if isIntArr(existing) && isIntArr(candidate) {
		if existing == OIDInt8Array || candidate == OIDInt8Array {
			return OIDInt8Array
		}
		if existing == OIDInt4Array || candidate == OIDInt4Array {
			return OIDInt4Array
		}
		return OIDInt2Array
	}
	return existing
}

func quantifiedArrayParamExpr(e tdbsql.Expr) (*tdbsql.ParamExpr, bool) {
	fn, ok := e.(*tdbsql.FuncExpr)
	if !ok || fn.Star || fn.Distinct || len(fn.Args) != 1 {
		return nil, false
	}
	switch strings.ToUpper(strings.TrimSpace(fn.Name)) {
	case "ANY", "SOME", "ALL":
		pe, ok := fn.Args[0].(*tdbsql.ParamExpr)
		return pe, ok
	default:
		return nil, false
	}
}

func collectQuantifiedArrayParams(ast tdbsql.Stmt, nParams int) []bool {
	if ast == nil || nParams <= 0 {
		return nil
	}
	var flags []bool
	mark := func(idx int) {
		if idx < 0 || idx >= nParams {
			return
		}
		if flags == nil {
			flags = make([]bool, nParams)
		}
		flags[idx] = true
	}
	var walkSelect func(s *tdbsql.SelectStmt)
	var walkExpr func(e tdbsql.Expr)
	walkExpr = func(e tdbsql.Expr) {
		if e == nil {
			return
		}
		switch x := e.(type) {
		case *tdbsql.BinaryExpr:
			if pe, ok := quantifiedArrayParamExpr(x.Right); ok {
				mark(pe.Index)
			}
			walkExpr(x.Left)
			walkExpr(x.Right)
		case *tdbsql.UnaryExpr:
			walkExpr(x.Child)
		case *tdbsql.BetweenExpr:
			walkExpr(x.Child)
			walkExpr(x.Low)
			walkExpr(x.High)
		case *tdbsql.InExpr:
			walkExpr(x.Child)
			for _, item := range x.List {
				walkExpr(item)
			}
		case *tdbsql.FuncExpr:
			for _, arg := range x.Args {
				walkExpr(arg)
			}
		case *tdbsql.ArrayExpr:
			for _, elem := range x.Elements {
				walkExpr(elem)
			}
		case *tdbsql.SubscriptExpr:
			walkExpr(x.Target)
			walkExpr(x.Index)
		case *tdbsql.CastExpr:
			walkExpr(x.Expr)
		case *tdbsql.CaseExpr:
			walkExpr(x.Operand)
			for _, w := range x.Whens {
				walkExpr(w.Cond)
				walkExpr(w.Result)
			}
			walkExpr(x.Else)
		case *tdbsql.InSubqueryExpr:
			walkExpr(x.Child)
			walkSelect(x.Query)
		case *tdbsql.ExistsExpr:
			walkSelect(x.Query)
		case *tdbsql.SubqueryExpr:
			walkSelect(x.Query)
		}
	}
	walkSelect = func(s *tdbsql.SelectStmt) {
		if s == nil {
			return
		}
		for _, cte := range s.With {
			if cte != nil {
				walkSelect(cte.Query)
			}
		}
		walkSelect(s.From.Subquery)
		if s.Join != nil {
			walkSelect(s.Join.Subquery)
			walkExpr(s.Join.OnExpr)
		}
		for _, ej := range s.ExtraJoins {
			if ej != nil {
				walkSelect(ej.Subquery)
				walkExpr(ej.OnExpr)
			}
		}
		for _, item := range s.Select {
			if !item.Star {
				walkExpr(item.Expr)
			}
		}
		walkExpr(s.Where)
		for _, ge := range s.GroupBy {
			walkExpr(ge)
		}
		walkExpr(s.Having)
		for _, ob := range s.OrderBy {
			walkExpr(ob.Expr)
		}
		for _, rhs := range s.SetOpQueries() {
			walkSelect(rhs)
		}
	}
	switch s := ast.(type) {
	case *tdbsql.ExplainDMLStmt:
		return collectQuantifiedArrayParams(s.Target, nParams)
	case *tdbsql.SelectStmt:
		walkSelect(s)
	case *tdbsql.DeleteStmt:
		walkExpr(s.Where)
		for _, item := range s.Returning {
			if !item.Star {
				walkExpr(item.Expr)
			}
		}
	case *tdbsql.UpdateStmt:
		for _, a := range s.Assignments {
			walkExpr(a.Value)
		}
		walkExpr(s.Where)
		for _, item := range s.Returning {
			if !item.Star {
				walkExpr(item.Expr)
			}
		}
	case *tdbsql.InsertStmt:
		walkSelect(s.Select)
		for _, row := range s.Rows {
			for _, expr := range row {
				walkExpr(expr)
			}
		}
		for _, item := range s.Returning {
			if !item.Star {
				walkExpr(item.Expr)
			}
		}
	}
	return flags
}

func collectArrayToStringParamOID(index int, arg tdbsql.Expr, out []uint32) {
	oid := OIDText
	if index == 0 {
		cast, ok := arg.(*tdbsql.CastExpr)
		if !ok {
			return
		}
		arg, oid = cast.Expr, arrayCastParamOID(cast.TargetType)
	}
	if param, ok := arg.(*tdbsql.ParamExpr); ok && oid != 0 && param.Index >= 0 && param.Index < len(out) && out[param.Index] == 0 {
		out[param.Index] = oid
	}
}

func pgArrayOIDToExactSQLType(oid uint32) string {
	switch oid {
	case OIDVarcharArray:
		return "VARCHAR[]"
	case OIDBPCharArray:
		return "BPCHAR[]"
	case OIDNameArray:
		return "NAME[]"
	default:
		return pgArrayOIDToSQLType(oid)
	}
}

func pgArrayOIDToSQLType(oid uint32) string {
	switch oid {
	case OIDBoolArray:
		return "BOOL[]"
	case OIDByteaArray:
		return "BYTEA[]"
	case OIDInt2Array:
		return "INT2[]"
	case OIDInt4Array:
		return "INT4[]"
	case OIDInt8Array:
		return "INT8[]"
	case OIDFloat4Array:
		return "FLOAT4[]"
	case OIDFloat8Array:
		return "FLOAT8[]"
	case OIDNumericArray:
		return "NUMERIC[]"
	case OIDArrayOID:
		return "OID[]"
	case OIDDateArray:
		return "DATE[]"
	case OIDTimestampArray:
		return "TIMESTAMP[]"
	case OIDTimestamptzArray:
		return "TIMESTAMPTZ[]"
	case OIDTextArray, OIDVarcharArray, OIDBPCharArray, OIDNameArray:
		return "TEXT[]"
	case OIDJSONArray:
		return "JSON[]"
	case OIDJSONBArray:
		return "JSONB[]"
	case OIDUUIDArray:
		return "UUID[]"
	default:
		return ""
	}
}

func isIdentChar(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '_'
}

func skipSQLTrivia(s string, pos int) int {
	n := len(s)
	for pos < n {
		ch := s[pos]
		if ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r' || ch == '\v' || ch == '\f' {
			pos++
			continue
		}
		if ch == '-' && pos+1 < n && s[pos+1] == '-' {
			pos += 2
			for pos < n && s[pos] != '\n' {
				pos++
			}
			continue
		}
		if ch == '/' && pos+1 < n && s[pos+1] == '*' {
			depth := 1
			pos += 2
			for pos < n && depth > 0 {
				if s[pos] == '/' && pos+1 < n && s[pos+1] == '*' {
					depth++
					pos += 2
					continue
				}
				if s[pos] == '*' && pos+1 < n && s[pos+1] == '/' {
					depth--
					pos += 2
					continue
				}
				pos++
			}
			continue
		}
		break
	}
	return pos
}

// annotateExplicitQuantifiedArrayParams inserts ::<TYPE> casts on bare $n
// parameters inside ANY($n) / SOME($n) / ALL($n) when the client explicitly
// supplied an array OID on Parse, skipping SQL string literals and comments.
func annotateExplicitQuantifiedArrayParams(sqlText string, explicit map[int]string) string {
	return annotateExplicitArrayParams(sqlText, explicit, nil)
}

func annotateExplicitArrayParams(sqlText string, explicitQuant, explicitArr map[int]string) string {
	if len(explicitQuant) == 0 && len(explicitArr) == 0 {
		return sqlText
	}
	var b strings.Builder
	n := len(sqlText)
	i := 0
	inSingle := false
	inEscapeSingle := false
	inDouble := false
	inBacktick := false
	inLineComment := false
	blockCommentDepth := 0
	for i < n {
		ch := sqlText[i]
		if inLineComment {
			b.WriteByte(ch)
			i++
			if ch == '\n' {
				inLineComment = false
			}
			continue
		}
		if blockCommentDepth > 0 {
			if ch == '/' && i+1 < n && sqlText[i+1] == '*' {
				blockCommentDepth++
				b.WriteString("/*")
				i += 2
				continue
			}
			if ch == '*' && i+1 < n && sqlText[i+1] == '/' {
				blockCommentDepth--
				b.WriteString("*/")
				i += 2
				continue
			}
			b.WriteByte(ch)
			i++
			continue
		}
		if inSingle {
			b.WriteByte(ch)
			i++
			if inEscapeSingle && ch == '\\' && i < n {
				b.WriteByte(sqlText[i])
				i++
				continue
			}
			if ch == '\'' {
				if i < n && sqlText[i] == '\'' {
					b.WriteByte(sqlText[i])
					i++
				} else {
					inSingle = false
					inEscapeSingle = false
				}
			}
			continue
		}
		if inDouble {
			b.WriteByte(ch)
			i++
			if ch == '"' {
				if i < n && sqlText[i] == '"' {
					b.WriteByte(sqlText[i])
					i++
				} else {
					inDouble = false
				}
			}
			continue
		}
		if inBacktick {
			b.WriteByte(ch)
			i++
			if ch == '`' {
				if i < n && sqlText[i] == '`' {
					b.WriteByte(sqlText[i])
					i++
				} else {
					inBacktick = false
				}
			}
			continue
		}
		if ch == '-' && i+1 < n && sqlText[i+1] == '-' {
			inLineComment = true
			b.WriteString("--")
			i += 2
			continue
		}
		if ch == '/' && i+1 < n && sqlText[i+1] == '*' {
			blockCommentDepth = 1
			b.WriteString("/*")
			i += 2
			continue
		}
		if (ch == 'E' || ch == 'e') && i+1 < n && sqlText[i+1] == '\'' && (i == 0 || !isIdentChar(sqlText[i-1])) {
			inSingle = true
			inEscapeSingle = true
			b.WriteByte(ch)
			b.WriteByte('\'')
			i += 2
			continue
		}
		if ch == '\'' {
			inSingle = true
			inEscapeSingle = false
			b.WriteByte(ch)
			i++
			continue
		}
		if ch == '"' {
			inDouble = true
			b.WriteByte(ch)
			i++
			continue
		}
		if ch == '`' {
			inBacktick = true
			b.WriteByte(ch)
			i++
			continue
		}
		if ch == '$' {
			// Skip dollar-quoted strings ($$...$$ and $tag$...$tag$).
			tagEnd := i + 1
			for tagEnd < n && isIdentChar(sqlText[tagEnd]) {
				tagEnd++
			}
			if tagEnd < n && sqlText[tagEnd] == '$' && (tagEnd == i+1 || !(sqlText[i+1] >= '0' && sqlText[i+1] <= '9')) {
				delim := sqlText[i : tagEnd+1]
				if closeIdx := strings.Index(sqlText[tagEnd+1:], delim); closeIdx >= 0 {
					end := tagEnd + 1 + closeIdx + len(delim)
					b.WriteString(sqlText[i:end])
					i = end
					continue
				}
				b.WriteString(sqlText[i:])
				break
			}
			// Annotate non-quantified array parameter placeholders unless already cast.
			if len(explicitArr) > 0 && i+1 < n && sqlText[i+1] >= '0' && sqlText[i+1] <= '9' && (i == 0 || !isIdentChar(sqlText[i-1])) {
				pStart := i + 1
				pEnd := pStart
				for pEnd < n && sqlText[pEnd] >= '0' && sqlText[pEnd] <= '9' {
					pEnd++
				}
				if pEnd == n || !isIdentChar(sqlText[pEnd]) {
					var idx int
					for k := pStart; k < pEnd; k++ {
						idx = idx*10 + int(sqlText[k]-'0')
					}
					if castType, ok := explicitArr[idx-1]; ok {
						after := skipSQLTrivia(sqlText, pEnd)
						alreadyCast := (after+1 < n && sqlText[after] == ':' && sqlText[after+1] == ':') ||
							(isPrevCastKeyword(sqlText, i) && startsWithSQLKeyword(sqlText, after, "AS"))
						if !alreadyCast {
							if after < n && sqlText[after] == '[' {
								b.WriteByte('(')
								b.WriteString(sqlText[i:pEnd])
								b.WriteString("::")
								b.WriteString(castType)
								b.WriteByte(')')
							} else {
								b.WriteString(sqlText[i:pEnd])
								b.WriteString("::")
								b.WriteString(castType)
							}
							i = pEnd
							continue
						}
					}
				}
			}
		}
		if isIdentChar(ch) && (i == 0 || !isIdentChar(sqlText[i-1])) {
			start := i
			for i < n && isIdentChar(sqlText[i]) {
				i++
			}
			word := sqlText[start:i]
			b.WriteString(word)
			upper := strings.ToUpper(word)
			if upper == "ANY" || upper == "SOME" || upper == "ALL" {
				j := skipSQLTrivia(sqlText, i)
				if j < n && sqlText[j] == '(' {
					j++
					parens := 1
					for {
						j = skipSQLTrivia(sqlText, j)
						if j < n && sqlText[j] == '(' {
							parens++
							j++
							continue
						}
						break
					}
					if j < n && sqlText[j] == '$' {
						pStart := j + 1
						pEnd := pStart
						for pEnd < n && sqlText[pEnd] >= '0' && sqlText[pEnd] <= '9' {
							pEnd++
						}
						if pEnd > pStart {
							var idx int
							for k := pStart; k < pEnd; k++ {
								idx = idx*10 + int(sqlText[k]-'0')
							}
							after := pEnd
							matched := 0
							for matched < parens {
								after = skipSQLTrivia(sqlText, after)
								if after < n && sqlText[after] == ')' {
									matched++
									after++
									continue
								}
								break
							}
							if castType, ok := explicitQuant[idx-1]; ok && matched == parens {
								b.WriteString(sqlText[i:pEnd])
								b.WriteString("::")
								b.WriteString(castType)
								i = pEnd
							}
						}
					}
				}
			}
			continue
		}
		b.WriteByte(ch)
		i++
	}
	return b.String()
}

func isPrevCastKeyword(s string, pos int) bool {
	j := pos
	for j > 0 {
		ch := s[j-1]
		if ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r' || ch == '\v' || ch == '\f' || ch == '(' {
			j--
			continue
		}
		break
	}
	end := j
	for j > 0 && isIdentChar(s[j-1]) {
		j--
	}
	return end-j == 4 && strings.EqualFold(s[j:end], "CAST")
}

func startsWithSQLKeyword(s string, pos int, kw string) bool {
	end := pos + len(kw)
	if end > len(s) {
		return false
	}
	if !strings.EqualFold(s[pos:end], kw) {
		return false
	}
	return end == len(s) || !isIdentChar(s[end])
}

func arrayCastParamOID(target string) uint32 {
	t, ok := tdbsql.ResolveCastTarget(target)
	if !ok || t.Kind != tdbsql.SQLTypeArray {
		return 0
	}
	switch oid := sqlTypeToParamOID(t); oid {
	case OIDInt2Array, OIDInt4Array, OIDInt8Array, OIDTextArray, OIDBoolArray, OIDByteaArray:
		return oid
	default:
		return 0
	}
}

var errMultiStatement = &PGError{
	Code:    SQLStateFeatureNotSupported,
	Message: "multi-statement SQL batches are not supported",
}

// hasMultipleStatements reports whether s contains more than one non-empty
// SQL statement separated by top-level semicolons.
func hasMultipleStatements(s string) bool {
	_, multi, _ := splitSingleSQLStatement(s)
	return multi
}

// splitSingleSQLStatement parses at most one statement from s and stops as
// soon as a second non-empty statement begins, avoiding slice allocations on
// large multi-statement Extended Query Parse payloads.
func splitSingleSQLStatement(s string) (stmt string, hasMultiple bool, err error) {
	first, _, multi, err := splitSQLStatementsLimit(s, true)
	return first, multi, err
}

// splitSQLStatements splits a SQL payload into non-empty statements separated
// by top-level semicolons. It respects PostgreSQL and TreeDB/sql lexical
// constructs so semicolons inside single-quoted strings ('...' with ” escapes,
// and E'...' with backslash escapes), double-quoted identifiers ("..." with ""
// escapes), backtick-quoted identifiers (`...` with “ escapes), line comments
// (-- ...\n or \r), nested block comments (/* ... /* ... */ ... */), and
// dollar-quoted strings ($$...$$ and $tag$...$tag$) do not split.
//
// Leading/trailing whitespace and comments around each statement are trimmed,
// inline comments are replaced with a single space so nested block comments
// execute cleanly downstream, empty/comment-only segments are skipped, and
// unterminated quotes/comments return a PostgreSQL syntax error (42601).
// The single-statement fast path without inline comments returns (first, nil, nil)
// with zero heap allocations.
func splitSQLStatements(s string) (first string, rest []string, err error) {
	first, rest, _, err = splitSQLStatementsLimit(s, false)
	return first, rest, err
}

var sqlSplitFastSpecial = [256]bool{
	'\'': true,
	'"':  true,
	'`':  true,
	'$':  true,
	'\\': true,
	'-':  true,
	'/':  true,
	';':  true,
}

func isSQLSplitSpaceByte(b byte) bool {
	return b == ' ' || (b >= '\t' && b <= '\r')
}

// trySplitSinglePlainSQLStatement handles the common single-statement plain SQL
// fast path (no quotes including backticks, dollar-quotes, backslashes, line or
// block comments, or internal semicolons) while allowing standalone arithmetic
// '-' and '/' to remain on the fast path.
func trySplitSinglePlainSQLStatement(s string) (string, bool) {
	n := len(s)
	start := 0
	for start < n && isSQLSplitSpaceByte(s[start]) {
		start++
	}
	if start == n {
		return "", true
	}
	fastEnd := n
	for i := start; i < n; i++ {
		if !sqlSplitFastSpecial[s[i]] {
			continue
		}
		switch s[i] {
		case '-':
			if i+1 < n && s[i+1] == '-' {
				return "", false
			}
		case '/':
			if i+1 < n && s[i+1] == '*' {
				return "", false
			}
		case ';':
			for j := i + 1; j < n; j++ {
				if !isSQLSplitSpaceByte(s[j]) {
					return "", false
				}
			}
			fastEnd = i
			goto done
		default:
			return "", false
		}
	}
done:
	for fastEnd > start && isSQLSplitSpaceByte(s[fastEnd-1]) {
		fastEnd--
	}
	if fastEnd <= start {
		return "", true
	}
	return s[start:fastEnd], true
}

func splitSQLStatementsLimit(s string, stopAfterTwo bool) (first string, rest []string, hasMore bool, err error) {
	if stmt, ok := trySplitSinglePlainSQLStatement(s); ok {
		return stmt, nil, false, nil
	}
	return splitSQLStatementsLimitSlow(s, stopAfterTwo)
}

func splitSQLStatementsLimitSlow(s string, stopAfterTwo bool) (first string, rest []string, hasMore bool, err error) {
	n := len(s)
	i := 0
	codeStart := -1
	codeEnd := -1
	hasInlineComment := false
	pendingComment := false

	emit := func() bool {
		if codeStart < 0 || codeEnd <= codeStart {
			codeStart = -1
			codeEnd = -1
			hasInlineComment = false
			pendingComment = false
			return false
		}
		stmt := s[codeStart:codeEnd]
		if hasInlineComment {
			stmt = stripSQLComments(stmt)
		}
		codeStart = -1
		codeEnd = -1
		hasInlineComment = false
		pendingComment = false
		if first == "" {
			first = stmt
			return false
		}
		if stopAfterTwo {
			hasMore = true
			return true
		}
		rest = append(rest, stmt)
		return false
	}

	markCode := func(start, end int) bool {
		if stopAfterTwo && first != "" {
			hasMore = true
			return true
		}
		if codeStart < 0 {
			codeStart = start
		} else if pendingComment {
			hasInlineComment = true
		}
		pendingComment = false
		codeEnd = end
		return false
	}

	for i < n {
		c := s[i]

		// Whitespace
		if isSpaceByte(c) || c == '\f' || c == '\v' {
			i++
			continue
		}

		// Line comment: -- ... \n or \r
		if c == '-' && i+1 < n && s[i+1] == '-' {
			if codeStart >= 0 {
				pendingComment = true
			}
			i += 2
			for i < n && s[i] != '\n' && s[i] != '\r' {
				i++
			}
			continue
		}

		// Nested block comment: /* ... /* ... */ ... */
		if c == '/' && i+1 < n && s[i+1] == '*' {
			if codeStart >= 0 {
				pendingComment = true
			}
			i += 2
			depth := 1
			for i < n && depth > 0 {
				if s[i] == '/' && i+1 < n && s[i+1] == '*' {
					depth++
					i += 2
				} else if s[i] == '*' && i+1 < n && s[i+1] == '/' {
					depth--
					i += 2
				} else {
					i++
				}
			}
			if depth > 0 {
				return "", nil, false, &PGError{Code: SQLStateSyntaxError, Message: "unterminated /* comment"}
			}
			continue
		}

		// Top-level statement separator
		if c == ';' {
			if emit() {
				return first, nil, true, nil
			}
			i++
			continue
		}

		// PostgreSQL escape string literal: E'...' or e'...'
		if (c == 'E' || c == 'e') && i+1 < n && s[i+1] == '\'' && (i == 0 || !isSQLIdentContinue(s[i-1])) {
			start := i
			i += 2
			closed := false
			for i < n {
				if s[i] == '\\' {
					if i+1 < n {
						i += 2
					} else {
						i++
					}
					continue
				}
				if s[i] == '\'' {
					if i+1 < n && s[i+1] == '\'' {
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				i++
			}
			if !closed {
				return "", nil, false, &PGError{Code: SQLStateSyntaxError, Message: "unterminated quoted string"}
			}
			if markCode(start, i) {
				return first, nil, true, nil
			}
			continue
		}

		// Standard single-quoted string literal: '...'
		if c == '\'' {
			start := i
			i++
			closed := false
			for i < n {
				if s[i] == '\'' {
					if i+1 < n && s[i+1] == '\'' {
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				i++
			}
			if !closed {
				return "", nil, false, &PGError{Code: SQLStateSyntaxError, Message: "unterminated quoted string"}
			}
			if markCode(start, i) {
				return first, nil, true, nil
			}
			continue
		}

		// Double-quoted identifier ("...") or backtick-quoted identifier (`...`)
		if c == '"' || c == '`' {
			q := c
			start := i
			i++
			closed := false
			for i < n {
				if s[i] == q {
					if i+1 < n && s[i+1] == q {
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				i++
			}
			if !closed {
				return "", nil, false, &PGError{Code: SQLStateSyntaxError, Message: "unterminated quoted identifier"}
			}
			if markCode(start, i) {
				return first, nil, true, nil
			}
			continue
		}

		// Dollar-quoted string literal: $$...$$ or $tag$...$tag$
		// Do not open a dollar quote if '$' is immediately preceded by an
		// identifier character (e.g. unquoted identifier foo$bar$baz).
		if c == '$' && (i == 0 || !isSQLIdentContinue(s[i-1])) {
			if tagEnd := matchDollarQuoteTag(s, i); tagEnd > i {
				start := i
				tag := s[i:tagEnd]
				i = tagEnd
				closeIdx := strings.Index(s[i:], tag)
				if closeIdx < 0 {
					return "", nil, false, &PGError{Code: SQLStateSyntaxError, Message: "unterminated dollar-quoted string"}
				}
				i += closeIdx + len(tag)
				if markCode(start, i) {
					return first, nil, true, nil
				}
				continue
			}
		}

		// Any other code byte
		if markCode(i, i+1) {
			return first, nil, true, nil
		}
		i++
	}

	emit()
	return first, rest, hasMore, nil
}

// stripSQLComments replaces top-level line comments (-- ...\n|\r) and nested
// block comments (/* ... /* ... */ ... */) outside quoted literals/identifiers
// with a single space so token boundaries are preserved and nested comments
// execute cleanly even when downstream lexers only support flat /* ... */.
func stripSQLComments(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	n := len(s)
	i := 0
	for i < n {
		c := s[i]
		if c == '-' && i+1 < n && s[i+1] == '-' {
			i += 2
			for i < n && s[i] != '\n' && s[i] != '\r' {
				i++
			}
			b.WriteByte(' ')
			continue
		}
		if c == '/' && i+1 < n && s[i+1] == '*' {
			i += 2
			depth := 1
			for i < n && depth > 0 {
				if s[i] == '/' && i+1 < n && s[i+1] == '*' {
					depth++
					i += 2
				} else if s[i] == '*' && i+1 < n && s[i+1] == '/' {
					depth--
					i += 2
				} else {
					i++
				}
			}
			b.WriteByte(' ')
			continue
		}
		if (c == 'E' || c == 'e') && i+1 < n && s[i+1] == '\'' && (i == 0 || !isSQLIdentContinue(s[i-1])) {
			start := i
			i += 2
			for i < n {
				if s[i] == '\\' && i+1 < n {
					i += 2
					continue
				}
				if s[i] == '\'' {
					if i+1 < n && s[i+1] == '\'' {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
			b.WriteString(s[start:i])
			continue
		}
		if c == '\'' || c == '"' || c == '`' {
			q := c
			start := i
			i++
			for i < n {
				if s[i] == q {
					if i+1 < n && s[i+1] == q {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
			b.WriteString(s[start:i])
			continue
		}
		if c == '$' && (i == 0 || !isSQLIdentContinue(s[i-1])) {
			if tagEnd := matchDollarQuoteTag(s, i); tagEnd > i {
				start := i
				tag := s[i:tagEnd]
				i = tagEnd
				if closeIdx := strings.Index(s[i:], tag); closeIdx >= 0 {
					i += closeIdx + len(tag)
				} else {
					i = n
				}
				b.WriteString(s[start:i])
				continue
			}
		}
		b.WriteByte(c)
		i++
	}
	return strings.TrimSpace(b.String())
}

func parseSetSessionCmd(s string) (key, val string, isLocal, ok bool) {
	i := 0
	n := len(s)
	skipSpace := func() {
		for i < n && (isSpaceByte(s[i]) || s[i] == '\f' || s[i] == '\v') {
			i++
		}
	}
	readWord := func() string {
		skipSpace()
		start := i
		if i < n && (s[i] == '"' || s[i] == '`') {
			q := s[i]
			i++
			for i < n {
				if s[i] == q {
					if i+1 < n && s[i+1] == q {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
			return s[start:i]
		}
		for i < n && !isSpaceByte(s[i]) && s[i] != '\f' && s[i] != '\v' && s[i] != '=' {
			i++
		}
		return s[start:i]
	}

	kw := readWord()
	if !strings.EqualFold(kw, "SET") {
		return "", "", false, false
	}
	w := readWord()
	if w == "" {
		return "", "", false, false
	}
	if w[0] != '"' && w[0] != '`' && (strings.EqualFold(w, "SESSION") || strings.EqualFold(w, "LOCAL")) {
		isLocal = strings.EqualFold(w, "LOCAL")
		w = readWord()
		if w == "" {
			return "", "", false, false
		}
	}
	key = strings.ToLower(unquoteToken(w))
	skipSpace()
	if i >= n {
		return "", "", false, false
	}
	if s[i] == '=' {
		i++
	} else {
		op := readWord()
		if !strings.EqualFold(op, "TO") {
			return "", "", false, false
		}
	}
	skipSpace()
	rawVal := strings.TrimSpace(s[i:])
	if rawVal == "" {
		return "", "", false, false
	}
	if len(rawVal) >= 2 && rawVal[0] == '\'' && rawVal[len(rawVal)-1] == '\'' {
		val = strings.ReplaceAll(rawVal[1:len(rawVal)-1], "''", "'")
	} else if len(rawVal) >= 2 && rawVal[0] == '"' && rawVal[len(rawVal)-1] == '"' {
		val = strings.ReplaceAll(rawVal[1:len(rawVal)-1], `""`, `"`)
	} else {
		val = rawVal
	}
	return key, val, isLocal, true
}

func isSQLIdentStart(b byte) bool {
	return (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z') || b == '_' || b >= 0x80
}

func isSQLIdentContinue(b byte) bool {
	return isSQLIdentStart(b) || (b >= '0' && b <= '9') || b == '$'
}

// matchDollarQuoteTag checks whether s[pos:] begins with a valid PostgreSQL
// dollar-quote delimiter ($$ or $tag$ where tag starts with a letter,
// underscore, or non-ASCII byte and continues with letters, digits,
// underscores, or non-ASCII bytes). If valid, it returns the byte index
// immediately after the closing '$' of the opening tag; otherwise 0.
func matchDollarQuoteTag(s string, pos int) int {
	n := len(s)
	if pos >= n || s[pos] != '$' {
		return 0
	}
	j := pos + 1
	if j >= n {
		return 0
	}
	if s[j] == '$' {
		return j + 1
	}
	if !isSQLIdentStart(s[j]) {
		return 0
	}
	j++
	for j < n && s[j] != '$' {
		if !isSQLIdentStart(s[j]) && !(s[j] >= '0' && s[j] <= '9') {
			return 0
		}
		j++
	}
	if j < n && s[j] == '$' {
		return j + 1
	}
	return 0
}

func firstKeywordUpper(s string) string {
	kw, _ := firstKeywordUpperAndRest(s)
	return kw
}

func isLeadingSpaceByte(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v'
}

// skipLeadingSQLSpaceAndComments advances past ASCII whitespace, -- line
// comments, and PostgreSQL nested /* ... */ block comments. Returns (pos, true)
// on success or (len(s), false) on an unterminated block comment.
func skipLeadingSQLSpaceAndComments(s string) (int, bool) {
	i := 0
	n := len(s)
	for i < n {
		c := s[i]
		if isLeadingSpaceByte(c) {
			i++
			continue
		}
		if c == '-' && i+1 < n && s[i+1] == '-' {
			i += 2
			for i < n && s[i] != '\n' && s[i] != '\r' {
				i++
			}
			continue
		}
		if c == '/' && i+1 < n && s[i+1] == '*' {
			i += 2
			depth := 1
			for i < n && depth > 0 {
				if s[i] == '/' && i+1 < n && s[i+1] == '*' {
					depth++
					i += 2
				} else if s[i] == '*' && i+1 < n && s[i+1] == '/' {
					depth--
					i += 2
				} else {
					i++
				}
			}
			if depth > 0 {
				return n, false
			}
			continue
		}
		break
	}
	return i, true
}

func equalFoldASCII(s, upper string) bool {
	if len(s) != len(upper) {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'a' && c <= 'z' {
			c -= 'a' - 'A'
		}
		if c != upper[i] {
			return false
		}
	}
	return true
}

func canonicalSQLKeywordUpper(raw string) (string, bool) {
	switch len(raw) {
	case 2:
		if equalFoldASCII(raw, "DO") {
			return "DO", true
		}
	case 3:
		switch raw[0] | 0x20 {
		case 'e':
			if equalFoldASCII(raw, "END") {
				return "END", true
			}
		case 's':
			if equalFoldASCII(raw, "SET") {
				return "SET", true
			}
		}
	case 4:
		switch raw[0] | 0x20 {
		case 's':
			if equalFoldASCII(raw, "SHOW") {
				return "SHOW", true
			}
		case 'w':
			if equalFoldASCII(raw, "WITH") {
				return "WITH", true
			}
		case 'd':
			if equalFoldASCII(raw, "DROP") {
				return "DROP", true
			}
		case 'c':
			if equalFoldASCII(raw, "COPY") {
				return "COPY", true
			}
			if equalFoldASCII(raw, "CALL") {
				return "CALL", true
			}
		case 'l':
			if equalFoldASCII(raw, "LOCK") {
				return "LOCK", true
			}
		case 'm':
			if equalFoldASCII(raw, "MOVE") {
				return "MOVE", true
			}
		}
	case 5:
		switch raw[0] | 0x20 {
		case 'b':
			if equalFoldASCII(raw, "BEGIN") {
				return "BEGIN", true
			}
		case 's':
			if equalFoldASCII(raw, "START") {
				return "START", true
			}
		case 'a':
			if equalFoldASCII(raw, "ABORT") {
				return "ABORT", true
			}
			if equalFoldASCII(raw, "ALTER") {
				return "ALTER", true
			}
		case 'r':
			if equalFoldASCII(raw, "RESET") {
				return "RESET", true
			}
		case 'f':
			if equalFoldASCII(raw, "FETCH") {
				return "FETCH", true
			}
		case 'c':
			if equalFoldASCII(raw, "CLOSE") {
				return "CLOSE", true
			}
		case 'g':
			if equalFoldASCII(raw, "GRANT") {
				return "GRANT", true
			}
		case 't':
			if equalFoldASCII(raw, "TABLE") {
				return "TABLE", true
			}
		}
	case 6:
		switch raw[0] | 0x20 {
		case 's':
			if equalFoldASCII(raw, "SELECT") {
				return "SELECT", true
			}
		case 'i':
			if equalFoldASCII(raw, "INSERT") {
				return "INSERT", true
			}
		case 'u':
			if equalFoldASCII(raw, "UPDATE") {
				return "UPDATE", true
			}
		case 'd':
			if equalFoldASCII(raw, "DELETE") {
				return "DELETE", true
			}
		case 'c':
			if equalFoldASCII(raw, "COMMIT") {
				return "COMMIT", true
			}
			if equalFoldASCII(raw, "CREATE") {
				return "CREATE", true
			}
		case 'v':
			if equalFoldASCII(raw, "VALUES") {
				return "VALUES", true
			}
			if equalFoldASCII(raw, "VACUUM") {
				return "VACUUM", true
			}
		case 'l':
			if equalFoldASCII(raw, "LISTEN") {
				return "LISTEN", true
			}
		case 'n':
			if equalFoldASCII(raw, "NOTIFY") {
				return "NOTIFY", true
			}
		case 'r':
			if equalFoldASCII(raw, "REVOKE") {
				return "REVOKE", true
			}
		}
	case 7:
		switch raw[0] | 0x20 {
		case 'r':
			if equalFoldASCII(raw, "RELEASE") {
				return "RELEASE", true
			}
		case 'd':
			if equalFoldASCII(raw, "DISCARD") {
				return "DISCARD", true
			}
			if equalFoldASCII(raw, "DECLARE") {
				return "DECLARE", true
			}
		case 'e':
			if equalFoldASCII(raw, "EXPLAIN") {
				return "EXPLAIN", true
			}
			if equalFoldASCII(raw, "EXECUTE") {
				return "EXECUTE", true
			}
		case 'p':
			if equalFoldASCII(raw, "PREPARE") {
				return "PREPARE", true
			}
		case 'a':
			if equalFoldASCII(raw, "ANALYZE") {
				return "ANALYZE", true
			}
		}
	case 8:
		switch raw[0] | 0x20 {
		case 'r':
			if equalFoldASCII(raw, "ROLLBACK") {
				return "ROLLBACK", true
			}
		case 't':
			if equalFoldASCII(raw, "TRUNCATE") {
				return "TRUNCATE", true
			}
		case 'u':
			if equalFoldASCII(raw, "UNLISTEN") {
				return "UNLISTEN", true
			}
		}
	case 9:
		if equalFoldASCII(raw, "SAVEPOINT") {
			return "SAVEPOINT", true
		}
	case 10:
		if equalFoldASCII(raw, "DEALLOCATE") {
			return "DEALLOCATE", true
		}
	}
	return "", false
}

// firstKeywordUpperAndRest scans the first SQL keyword without allocating on
// common unquoted statements, returning its canonical uppercase keyword and the
// slice of s starting at that keyword (stripping leading whitespace/comments).
func firstKeywordUpperAndRest(s string) (string, string) {
	start, ok := skipLeadingSQLSpaceAndComments(s)
	if !ok || start >= len(s) {
		return "", ""
	}
	b := s[start]
	if !isSQLIdentStart(b) {
		return "", ""
	}
	end := start + 1
	for end < len(s) && isSQLIdentContinue(s[end]) {
		end++
	}
	raw := s[start:end]
	if kw, known := canonicalSQLKeywordUpper(raw); known {
		return kw, s[start:]
	}
	return strings.ToUpper(raw), s[start:]
}

// matchSessionSelect matches the 4 short built-in session SELECT shortcuts
// without heap allocation. Non-matching queries (including large SELECTs) exit
// in O(1) as soon as non-space bytes exceed 24.
func matchSessionSelect(s string) string {
	const maxLen = len("selectcurrent_database()") // 24
	var buf [maxLen]byte
	n := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if isSpaceByte(c) {
			continue
		}
		if n >= maxLen {
			return ""
		}
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		buf[n] = c
		n++
	}
	switch n {
	case len("select1"):
		if string(buf[:n]) == "select1" {
			return "select1"
		}
	case len("selectversion()"):
		if string(buf[:n]) == "selectversion()" {
			return "selectversion()"
		}
	case len("selectpg_backend_pid()"):
		if string(buf[:n]) == "selectpg_backend_pid()" {
			return "selectpg_backend_pid()"
		}
	case len("selectcurrent_database()"):
		if string(buf[:n]) == "selectcurrent_database()" {
			return "selectcurrent_database()"
		}
	}
	return ""
}

func isSpaceByte(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r'
}
