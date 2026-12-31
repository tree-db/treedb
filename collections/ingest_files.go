package collections

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
	"unsafe"

	"github.com/buger/jsonparser"
	"github.com/tree-db/compress/gzip"
)

// IngestFilesFormat identifies the input record format for Collection.IngestFiles.
type IngestFilesFormat string

const (
	IngestFilesFormatAuto    IngestFilesFormat = ""
	IngestFilesFormatJSON    IngestFilesFormat = "json"
	IngestFilesFormatNDJSON  IngestFilesFormat = "ndjson"
	IngestFilesFormatJSONL   IngestFilesFormat = "jsonl"
	IngestFilesFormatTSV     IngestFilesFormat = "tsv"
	IngestFilesFormatParquet IngestFilesFormat = "parquet"
)

// IngestFilesOnError controls behavior when malformed records are encountered.
type IngestFilesOnError string

const (
	IngestFilesOnErrorStop   IngestFilesOnError = "stop"
	IngestFilesOnErrorIgnore IngestFilesOnError = "ignore"
)

const (
	defaultIngestFilesBatchSize           = 256_000
	defaultIngestFilesTargetBatchBytes    = 96 << 20 // 96 MiB
	defaultIngestFilesMaxLineBytes        = 16 << 20 // 16 MiB
	defaultIngestFilesReadBufBytes        = 256 << 10
	defaultIngestFilesPreparedMaxOwned    = 512 << 20 // 512 MiB
	defaultIngestLineChunkBytes           = 4 << 20   // 4 MiB line-aligned chunk size
	defaultIngestLiveByteBudget           = 256 << 20 // 256 MiB ingest-wide live batch byte budget floor
	ingestCompactWideSchemaCols           = 32
	ingestCompactMaxBulkAutoBudget        = 384 << 20       // 384 MiB cap on wide-schema bulk ingest live budget (<= 16 GiB hosts)
	ingestCompactLowRAMThresholdBytes     = int64(16) << 30 // 16 GiB host RAM threshold above which wide-schema bulk budget ramps smoothly
	ingestCompactHighRAMThresholdBytes    = int64(32) << 30 // 32 GiB host RAM threshold where smooth ramp reaches hostMemBytes/16 (2 GiB)
	ingestCompactMaxBulkAutoBudgetHighRAM = int64(8) << 30  // 8 GiB ceiling on wide-schema bulk ingest live budget on high-RAM hosts
	ingestCompactMinWorkerBatchBytes      = 16 << 20        // 16 MiB floor for scaled per-worker compact batch target
	ingestCompactMaxPoolRetainBytes       = 256 << 20       // 256 MiB cap on total retained compactSortBucketPool capacity (<= 384 MiB budget)
	ingestCompactWideCommitChCap          = 2
	ingestCompactWideCommitChMaxCap       = 32
	ingestCompactReleaseChCap             = 2
	ingestLineMaxConcurrentFeeders        = 8
	ingestLineMaxWorkChDepth              = 32
	ingestDocArenaSize                    = 2 << 20 // 2 MiB contiguous JSON slab per worker
	ingestIDArenaSize                     = 64 << 10
)

// Test hooks for deterministic line-chunk splitting and ingest byte budget verification.
var (
	ingestLineChunkBytesOverride   atomic.Int64
	ingestLineTestChunksDispatched atomic.Int64
	ingestLineTestCarrySplits      atomic.Int64
	ingestByteBudgetOverride       atomic.Int64
	ingestByteBudgetTestPeakBytes  atomic.Int64
)

// ingestByteBudget bounds total live document/batch bytes buffered across all
// workers, commitCh, and committer coalescing buffers, independent of Workers.
// Workers only call blocking acquire when holding 0 unflushed bytes (flushing
// early if tryAcquire fails on a non-empty batch), guaranteeing deadlock freedom.
type ingestByteBudget struct {
	mu        sync.Mutex
	cond      *sync.Cond
	limit     int64
	used      int64
	peak      int64
	dead      bool
	flushHint chan struct{}
}

func newIngestByteBudget(limit int64) *ingestByteBudget {
	if limit <= 0 {
		limit = defaultIngestLiveByteBudget
	}
	b := &ingestByteBudget{
		limit:     limit,
		flushHint: make(chan struct{}, 1),
	}
	b.cond = sync.NewCond(&b.mu)
	return b
}

func (b *ingestByteBudget) tryAcquire(n int64) bool {
	if b == nil || n <= 0 {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.dead {
		return false
	}
	if b.used+n <= b.limit || b.used == 0 {
		b.used += n
		if b.used > b.peak {
			b.peak = b.used
		}
		return true
	}
	return false
}

func (b *ingestByteBudget) acquire(ctx context.Context, n int64) error {
	if b == nil || n <= 0 {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for !b.dead && b.used > 0 && b.used+n > b.limit {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		select {
		case b.flushHint <- struct{}{}:
		default:
		}
		b.cond.Wait()
	}
	if b.dead || ctx.Err() != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
		return context.Canceled
	}
	b.used += n
	if b.used > b.peak {
		b.peak = b.used
	}
	return nil
}

func (b *ingestByteBudget) release(n int64) {
	if b == nil || n <= 0 {
		return
	}
	b.mu.Lock()
	b.used -= n
	if b.used < 0 {
		b.used = 0
	}
	b.cond.Broadcast()
	b.mu.Unlock()
}

func (b *ingestByteBudget) close() {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.dead = true
	b.cond.Broadcast()
	b.mu.Unlock()
}

func (b *ingestByteBudget) peakBytes() int64 {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	p := b.peak
	b.mu.Unlock()
	return p
}

var ingestLineChunkPool sync.Pool

func acquireIngestLineChunkBuf(minCap int) []byte {
	if p := ingestLineChunkPool.Get(); p != nil {
		bp := p.(*[]byte)
		buf := *bp
		if cap(buf) >= minCap {
			return buf[:cap(buf)]
		}
	}
	return make([]byte, minCap)
}

func releaseIngestLineChunkBuf(buf []byte, targetSize int) {
	if cap(buf) < targetSize || cap(buf) > targetSize*2 {
		return
	}
	b := buf[:cap(buf)]
	ingestLineChunkPool.Put(&b)
}

type ingestLineFileState struct {
	path      string
	format    IngestFilesFormat
	docCols   []string
	tsvPlan   *ingestTSVPlan
	remaining atomic.Int64
	hadErr    atomic.Bool
}

type ingestLineChunk struct {
	file      *ingestLineFileState
	buf       []byte
	data      []byte
	startLine int64
	targetCap int
}

type ingestWorkItem struct {
	task      ingestTask
	lineChunk *ingestLineChunk
}

var (
	ingestFilesIDNeedle            = []byte(`"_id"`)
	ingestFilesUnicodeEscapeNeedle = []byte(`\u`)
)

// IngestFilesOptions configures Collection.IngestFiles.
type IngestFilesOptions struct {
	// Format overrides per-file extension detection ("", "json", "ndjson", "jsonl", "tsv", "parquet").
	Format IngestFilesFormat
	// OnError controls malformed record handling ("stop" [default] or "ignore").
	OnError IngestFilesOnError
	// Workers sets parallel file reader/decompressor/parser/preparer concurrency.
	// Defaults to runtime.GOMAXPROCS(0) (at least 1).
	Workers int
	// BatchSize sets target row count per commit batch (default 256_000).
	BatchSize int
	// TargetBatchBytes sets soft byte threshold per commit batch (default 96 MiB).
	TargetBatchBytes int64
	// MaxLineBytes bounds the maximum line length in bytes (default 16 MiB).
	MaxLineBytes int
	// TSVColumns optionally supplies explicit column names for TSV files.
	// If empty for a RowSchema collection, the RowSchema column order is used.
	// If empty for a document collection, the first non-empty line of each TSV
	// file is treated as a header row of column names.
	TSVColumns []string
	// TSVHasHeader treats the first non-empty line of each TSV file as a header
	// row (skipped when TSVColumns is provided, or used as column names when empty).
	TSVHasHeader bool
	// ParquetColumns optionally supplies a projection list of top-level column
	// names for Parquet files. When empty, all columns are read; when set, only
	// the named top-level columns are projected from Parquet row groups.
	ParquetColumns []string
	// DisablePreparedInsert forces fallback to InsertBatch instead of PrepareInsertBatchOwned.
	DisablePreparedInsert bool
	// PreparedMaxOwnedBytes overrides the per-batch memory budget passed to
	// PrepareInsertBatchOwned (default max(512 MiB, 4*TargetBatchBytes)).
	PreparedMaxOwnedBytes int64
	// LiteralPaths treats every entry in patterns as a literal file path without
	// filepath.Glob expansion (use when callers have already expanded globs and
	// filenames may contain glob metacharacters such as '[' or ']').
	LiteralPaths bool
}

// IngestFilesResult summarizes a completed Collection.IngestFiles call.
type IngestFilesResult struct {
	FilesProcessed int
	RowsInserted   int64
	RowsSkipped    int64
	BytesRead      int64
	WallDuration   time.Duration
}

// ExpandIngestFilePatterns expands literal paths and filepath.Glob patterns
// into a deduplicated, deterministically sorted slice of regular file paths.
func ExpandIngestFilePatterns(patterns []string) ([]string, error) {
	if len(patterns) == 0 {
		return nil, errors.New("collections: ingest files requires at least one path or glob pattern")
	}
	seen := make(map[string]struct{}, len(patterns))
	files := make([]string, 0, len(patterns))
	for _, raw := range patterns {
		pat := strings.TrimSpace(raw)
		if pat == "" {
			return nil, errors.New("collections: ingest files pattern cannot be empty")
		}
		if hasIngestGlobMeta(pat) {
			matches, err := filepath.Glob(pat)
			if err != nil {
				return nil, fmt.Errorf("collections: invalid glob pattern %q: %w", pat, err)
			}
			matchedRegular := 0
			for _, m := range matches {
				fi, statErr := os.Stat(m)
				if statErr != nil {
					return nil, fmt.Errorf("collections: stat %q: %w", m, statErr)
				}
				if fi.IsDir() {
					continue
				}
				if !fi.Mode().IsRegular() {
					return nil, fmt.Errorf("collections: ingest path %q is not a regular file", m)
				}
				matchedRegular++
				cleaned := filepath.Clean(m)
				if _, dup := seen[cleaned]; !dup {
					seen[cleaned] = struct{}{}
					files = append(files, cleaned)
				}
			}
			if matchedRegular == 0 {
				return nil, fmt.Errorf("collections: ingest files pattern %q matched no files", pat)
			}
			continue
		}
		fi, err := os.Stat(pat)
		if err != nil {
			return nil, fmt.Errorf("collections: stat %q: %w", pat, err)
		}
		if fi.IsDir() {
			return nil, fmt.Errorf("collections: ingest path %q is a directory", pat)
		}
		if !fi.Mode().IsRegular() {
			return nil, fmt.Errorf("collections: ingest path %q is not a regular file", pat)
		}
		cleaned := filepath.Clean(pat)
		if _, dup := seen[cleaned]; !dup {
			seen[cleaned] = struct{}{}
			files = append(files, cleaned)
		}
	}
	sort.Strings(files)
	return files, nil
}

func expandLiteralIngestFilePaths(paths []string) ([]string, error) {
	if len(paths) == 0 {
		return nil, errors.New("collections: ingest files requires at least one path")
	}
	seen := make(map[string]struct{}, len(paths))
	files := make([]string, 0, len(paths))
	for _, p := range paths {
		if p == "" {
			return nil, errors.New("collections: ingest files path cannot be empty")
		}
		fi, err := os.Stat(p)
		if err != nil {
			return nil, fmt.Errorf("collections: stat %q: %w", p, err)
		}
		if fi.IsDir() {
			return nil, fmt.Errorf("collections: ingest path %q is a directory", p)
		}
		if !fi.Mode().IsRegular() {
			return nil, fmt.Errorf("collections: ingest path %q is not a regular file", p)
		}
		cleaned := filepath.Clean(p)
		if _, dup := seen[cleaned]; !dup {
			seen[cleaned] = struct{}{}
			files = append(files, cleaned)
		}
	}
	sort.Strings(files)
	return files, nil
}

func hasIngestGlobMeta(path string) bool {
	return strings.ContainsAny(path, "*?[")
}

func normalizeIngestFilesOptions(opts IngestFilesOptions) (IngestFilesOptions, error) {
	opts.Format = IngestFilesFormat(strings.ToLower(strings.TrimSpace(string(opts.Format))))
	switch opts.Format {
	case IngestFilesFormatAuto, IngestFilesFormatJSON, IngestFilesFormatNDJSON, IngestFilesFormatJSONL, IngestFilesFormatTSV, IngestFilesFormatParquet:
	default:
		return opts, fmt.Errorf("collections: unsupported ingest format %q", opts.Format)
	}
	opts.OnError = IngestFilesOnError(strings.ToLower(strings.TrimSpace(string(opts.OnError))))
	switch opts.OnError {
	case "":
		opts.OnError = IngestFilesOnErrorStop
	case IngestFilesOnErrorStop, IngestFilesOnErrorIgnore:
	default:
		return opts, fmt.Errorf("collections: unsupported ingest on_error mode %q", opts.OnError)
	}
	if opts.Workers <= 0 {
		opts.Workers = runtime.GOMAXPROCS(0)
	}
	if opts.Workers < 1 {
		opts.Workers = 1
	}
	if opts.BatchSize <= 0 {
		opts.BatchSize = defaultIngestFilesBatchSize
	}
	if opts.TargetBatchBytes <= 0 {
		opts.TargetBatchBytes = defaultIngestFilesTargetBatchBytes
	}
	if opts.MaxLineBytes <= 0 {
		opts.MaxLineBytes = defaultIngestFilesMaxLineBytes
	}
	if opts.PreparedMaxOwnedBytes <= 0 {
		budget := int64(defaultIngestFilesPreparedMaxOwned)
		if opts.TargetBatchBytes > 0 && opts.TargetBatchBytes <= math.MaxInt64/4 {
			if scaled := opts.TargetBatchBytes * 4; scaled > budget {
				budget = scaled
			}
		}
		opts.PreparedMaxOwnedBytes = budget
	}
	return opts, nil
}

func detectIngestFileFormat(path string, override IngestFilesFormat) (format IngestFilesFormat, isGzip bool) {
	if override == IngestFilesFormatParquet {
		return IngestFilesFormatParquet, false
	}
	lower := strings.ToLower(path)
	if override == IngestFilesFormatAuto && strings.HasSuffix(lower, ".parquet") {
		return IngestFilesFormatParquet, false
	}
	if strings.HasSuffix(lower, ".gz") {
		isGzip = true
		lower = strings.TrimSuffix(lower, ".gz")
	}
	if override != IngestFilesFormatAuto {
		return override, isGzip
	}
	switch {
	case strings.HasSuffix(lower, ".tsv"):
		return IngestFilesFormatTSV, isGzip
	case strings.HasSuffix(lower, ".json"), strings.HasSuffix(lower, ".ndjson"), strings.HasSuffix(lower, ".jsonl"):
		return IngestFilesFormatNDJSON, isGzip
	default:
		return IngestFilesFormatNDJSON, isGzip
	}
}

type ingestBatchKind uint8

const (
	ingestBatchRawDoc ingestBatchKind = iota
	ingestBatchPrepared
	ingestBatchPrebuiltColumn
	ingestBatchTemplateV1
	ingestBatchRowSchema
	ingestBatchPrebuiltRowSchema
)

const ingestRowSchemaBootstrapRows = 64

// Test-only observability counters and hooks for RowSchema worker TD1D
// pre-encoding activation, cold bootstrap, and concurrent metadata fallback.
var (
	ingestRowSchemaTestPrebuiltBatches  atomic.Int64
	ingestRowSchemaTestPrebuiltRows     atomic.Int64
	ingestRowSchemaTestFallbackCommits  atomic.Int64
	ingestRowSchemaTestBeforeCommitHook atomic.Pointer[func()]
)

type ingestCommitBatch struct {
	kind                 ingestBatchKind
	ids                  [][]byte
	docs                 [][]byte
	rows                 [][]RowValue
	prepared             *PreparedInsertBatch
	prebuilt             *ingestPrebuiltColumnBatch
	prebuiltRow          *ingestPrebuiltRowSchemaBatch
	bootstrapRowTemplate bool
	templateEnc          *TemplateV1Encoder
	bytes                int64
	budgetBytes          int64
}

type ingestCountingReader struct {
	r io.Reader
	n int64
}

func (cr *ingestCountingReader) Read(p []byte) (int, error) {
	n, err := cr.r.Read(p)
	cr.n += int64(n)
	return n, err
}

// beginBackgroundIndexVacuumDeferral defers automatic background index.db
// auto-vacuum on the collection's underlying backend DB (legacy or native) and
// returns an idempotent release function. Explicit/forced VacuumIndexOnline is
// unaffected.
func (c *Collection) beginBackgroundIndexVacuumDeferral() func() {
	if c == nil {
		return func() {}
	}
	if c.db != nil {
		return c.db.BeginBulkIngest()
	}
	if c.nativeJSON != nil && c.nativeJSON.db != nil {
		return c.nativeJSON.db.BeginBulkIngest()
	}
	return func() {}
}

// IngestFiles reads, decompresses, parses, and ingests one or more files or
// glob patterns in parallel into the collection.
//
// Files are expanded via filepath.Glob and sorted deterministically. Workers
// accumulate full-sized batches across small file boundaries without premature
// per-file flushes, prepare batches concurrently via PrepareInsertBatchOwned
// when eligible (falling back cleanly to InsertBatchContext), and commit rows
// while honoring ctx cancellation and OnError ("stop" or "ignore").
type ingestCompactMemoryPolicy struct {
	budgetLimit             int64
	workerBatchBytes        int64
	workerRowHintBatchBytes int64
	poolMaxPooled           int
	poolMaxRetainBytes      int64
	poolMaxTotalRetainBytes int64
	commitChCap             int
	releaseChCap            int
}

func resolveIngestWideBulkAutoBudgetCapWithInputs(hostMemBytes, goMemLimitBytes int64) int64 {
	capBytes := int64(ingestCompactMaxBulkAutoBudget)
	if strconv.IntSize >= 64 {
		var scaled int64
		switch {
		case hostMemBytes >= ingestCompactHighRAMThresholdBytes:
			scaled = hostMemBytes / 16
		case hostMemBytes > ingestCompactLowRAMThresholdBytes:
			// Continuous linear ramp from 384 MiB at 16 GiB to 2 GiB (32 GiB/16)
			// at 32 GiB so Linux 32 GB VMs (MemTotal ~30.7 GiB) do not fall off a
			// cliff back to 384 MiB:
			//   (2048 MiB - 384 MiB) / (32 GiB - 16 GiB) = 1664 / 16384 = 13 / 128.
			excess := hostMemBytes - ingestCompactLowRAMThresholdBytes
			scaled = ingestCompactMaxBulkAutoBudget + (excess*13)/128
		}
		if scaled > ingestCompactMaxBulkAutoBudgetHighRAM {
			scaled = ingestCompactMaxBulkAutoBudgetHighRAM
		}
		if scaled > capBytes {
			capBytes = scaled
		}
	}
	if goMemLimitBytes > 0 && goMemLimitBytes < math.MaxInt64 {
		memLimitCap := goMemLimitBytes / 4
		if memLimitCap < ingestCompactMinWorkerBatchBytes {
			memLimitCap = ingestCompactMinWorkerBatchBytes
		}
		if memLimitCap < capBytes {
			capBytes = memLimitCap
		}
	}
	return capBytes
}

func computeIngestBudgetLimit(normOpts IngestFilesOptions, colCount int, canBulkAtomicCommit bool) int64 {
	return computeIngestBudgetLimitWithMemoryInputs(
		normOpts,
		colCount,
		canBulkAtomicCommit,
		detectHostMemoryBytes(),
		detectGlobalSortCgroupMemoryLimitBytes(),
		debug.SetMemoryLimit(-1),
	)
}

func computeIngestBudgetLimitWithMemoryInputs(
	normOpts IngestFilesOptions,
	colCount int,
	canBulkAtomicCommit bool,
	hostMemBytes, cgroupMemLimitBytes, goMemLimitBytes int64,
) int64 {
	effHostMem := hostMemBytes
	if cgroupMemLimitBytes > 0 && (effHostMem <= 0 || cgroupMemLimitBytes < effHostMem) {
		effHostMem = cgroupMemLimitBytes
	}
	budgetLimit := computeIngestBudgetLimitWithInputs(normOpts, colCount, canBulkAtomicCommit, effHostMem, goMemLimitBytes)
	// Apply the hard container cgroup quarter-limit as a final clamp without the
	// 16 MiB batch-size floor used for soft GOMEMLIMIT caps.
	if cgroupMemLimitBytes > 0 {
		cgroupCap := cgroupMemLimitBytes / 4
		if cgroupCap < 1 {
			cgroupCap = 1
		}
		if budgetLimit > cgroupCap {
			budgetLimit = cgroupCap
		}
	}
	return budgetLimit
}

func computeIngestBudgetLimitWithInputs(normOpts IngestFilesOptions, colCount int, canBulkAtomicCommit bool, hostMemBytes, goMemLimitBytes int64) int64 {
	var budgetLimit int64
	if normOpts.TargetBatchBytes > math.MaxInt64/4 {
		budgetLimit = math.MaxInt64
	} else {
		budgetLimit = normOpts.TargetBatchBytes * 4
	}
	if budgetLimit < defaultIngestLiveByteBudget {
		budgetLimit = defaultIngestLiveByteBudget
	}
	wideBulkCap := resolveIngestWideBulkAutoBudgetCapWithInputs(hostMemBytes, goMemLimitBytes)
	maxBulkAutoBudget := int64(1 << 30)
	if wideBulkCap > maxBulkAutoBudget {
		maxBulkAutoBudget = wideBulkCap
	}
	if goMemLimitBytes > 0 && goMemLimitBytes < math.MaxInt64 {
		memLimitCap := goMemLimitBytes / 4
		if memLimitCap < ingestCompactMinWorkerBatchBytes {
			memLimitCap = ingestCompactMinWorkerBatchBytes
		}
		if memLimitCap < maxBulkAutoBudget {
			maxBulkAutoBudget = memLimitCap
		}
	}
	if colCount >= ingestCompactWideSchemaCols {
		maxBulkAutoBudget = wideBulkCap
	}
	if canBulkAtomicCommit && normOpts.Workers > 4 {
		mult := int64(normOpts.Workers)
		scaled := maxBulkAutoBudget
		if normOpts.TargetBatchBytes <= 0 {
			scaled = 0
		} else if mult <= maxBulkAutoBudget/normOpts.TargetBatchBytes {
			scaled = normOpts.TargetBatchBytes * mult
		}
		if scaled > budgetLimit {
			budgetLimit = scaled
		}
	}
	if canBulkAtomicCommit && normOpts.Workers > 1 {
		if colCount >= ingestCompactWideSchemaCols {
			if budgetLimit > wideBulkCap {
				budgetLimit = wideBulkCap
			}
		} else if goMemLimitBytes > 0 && goMemLimitBytes < math.MaxInt64 {
			if budgetLimit > maxBulkAutoBudget {
				budgetLimit = maxBulkAutoBudget
			}
		}
	}
	if goMemLimitBytes > 0 && goMemLimitBytes < math.MaxInt64 {
		memLimitCap := goMemLimitBytes / 4
		if memLimitCap < ingestCompactMinWorkerBatchBytes {
			memLimitCap = ingestCompactMinWorkerBatchBytes
		}
		if budgetLimit > memLimitCap {
			budgetLimit = memLimitCap
		}
	}
	return budgetLimit
}

func computeIngestCompactMemoryPolicy(normOpts IngestFilesOptions, workerCount int, colCount int, budgetLimit int64) ingestCompactMemoryPolicy {
	if workerCount < 1 {
		workerCount = 1
	}
	workerBatchBytes := normOpts.TargetBatchBytes
	if workerBatchBytes <= 0 {
		workerBatchBytes = defaultIngestFilesTargetBatchBytes
	}
	workerRowHintBatchBytes := workerBatchBytes
	if budgetLimit > 0 {
		perWorker := budgetLimit / int64(workerCount)
		if perWorker < 1 {
			perWorker = 1
		}
		if perWorker < workerRowHintBatchBytes {
			workerRowHintBatchBytes = perWorker
		}
		if colCount >= ingestCompactWideSchemaCols && workerCount > 1 {
			if perWorker < ingestCompactMinWorkerBatchBytes {
				perWorker = ingestCompactMinWorkerBatchBytes
			}
			if perWorker < workerBatchBytes {
				workerBatchBytes = perWorker
			}
		}
	}
	poolMaxRetainBytes := max(workerBatchBytes+workerBatchBytes/4, int64(16<<20))
	poolMaxTotalRetainBytes := int64(ingestCompactMaxPoolRetainBytes)
	if budgetLimit > ingestCompactMaxBulkAutoBudget {
		scaledPoolTotal := max(int64(ingestCompactMaxPoolRetainBytes), budgetLimit/2)
		if scaledPoolTotal > budgetLimit {
			scaledPoolTotal = budgetLimit
		}
		poolMaxTotalRetainBytes = scaledPoolTotal
	} else if budgetLimit > 0 && budgetLimit < poolMaxTotalRetainBytes {
		poolMaxTotalRetainBytes = budgetLimit
	}
	if workerCount == 1 && poolMaxRetainBytes < poolMaxTotalRetainBytes {
		poolMaxTotalRetainBytes = poolMaxRetainBytes
	}
	poolMaxPooled := workerCount
	commitChCap := workerCount * 2
	if commitChCap > 4 {
		commitChCap = 4
	}
	if colCount >= ingestCompactWideSchemaCols && workerCount >= 4 {
		if budgetLimit > ingestCompactMaxBulkAutoBudget {
			maxWideCap := workerCount
			if maxWideCap > ingestCompactWideCommitChMaxCap {
				maxWideCap = ingestCompactWideCommitChMaxCap
			}
			wideCap := int64(ingestCompactWideCommitChCap)
			if workerBatchBytes > 0 {
				wideCap = (budgetLimit / workerBatchBytes) / 2
			}
			if wideCap < ingestCompactWideCommitChCap {
				wideCap = ingestCompactWideCommitChCap
			}
			if wideCap > int64(maxWideCap) {
				wideCap = int64(maxWideCap)
			}
			commitChCap = int(wideCap)
		} else if commitChCap > ingestCompactWideCommitChCap {
			commitChCap = ingestCompactWideCommitChCap
		}
	}
	if commitChCap < 2 {
		commitChCap = 2
	}
	return ingestCompactMemoryPolicy{
		budgetLimit:             budgetLimit,
		workerBatchBytes:        workerBatchBytes,
		workerRowHintBatchBytes: workerRowHintBatchBytes,
		poolMaxPooled:           poolMaxPooled,
		poolMaxRetainBytes:      poolMaxRetainBytes,
		poolMaxTotalRetainBytes: poolMaxTotalRetainBytes,
		commitChCap:             commitChCap,
		releaseChCap:            ingestCompactReleaseChCap,
	}
}

func ingestDeclaredColumnCount(meta CollectionMeta) int {
	if meta.Options.ColumnStore == nil {
		return 0
	}
	return len(meta.Options.ColumnStore.Columns)
}

func (c *Collection) IngestFiles(ctx context.Context, patterns []string, opts IngestFilesOptions) (IngestFilesResult, error) {
	start := time.Now()
	if c == nil {
		return IngestFilesResult{}, errCollectionNil
	}
	defer c.beginBackgroundIndexVacuumDeferral()()
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return IngestFilesResult{}, err
	}
	normOpts, err := normalizeIngestFilesOptions(opts)
	if err != nil {
		return IngestFilesResult{}, err
	}
	var files []string
	if normOpts.LiteralPaths {
		files, err = expandLiteralIngestFilePaths(patterns)
	} else {
		files, err = ExpandIngestFilePatterns(patterns)
	}
	if err != nil {
		return IngestFilesResult{}, err
	}

	meta := c.Meta()
	schema := meta.Options.RowSchema
	docFormat := c.StorageLayoutSummary().DocumentFormat
	if schema == nil && docFormat == DocumentFormatBSON {
		return IngestFilesResult{}, errors.New("collections: IngestFiles is not supported for BSON collections")
	}

	var rowMapping *ingestRowSchemaMapping
	if schema != nil {
		rowMapping, err = buildIngestRowSchemaMapping(schema, normOpts.TSVColumns)
		if err != nil {
			return IngestFilesResult{}, err
		}
	}

	var colTypes map[string]ColumnStoreValueType
	if schema == nil && meta.Options.ColumnStore != nil && len(meta.Options.ColumnStore.Columns) > 0 {
		colTypes = make(map[string]ColumnStoreValueType, len(meta.Options.ColumnStore.Columns))
		for _, col := range meta.Options.ColumnStore.Columns {
			srcPath := col.Path
			if srcPath == "" {
				srcPath = col.Name
			}
			if srcPath != "" {
				colTypes[srcPath] = col.ValueType
			}
		}
	}

	var runPrefix [8]byte
	if _, err := rand.Read(runPrefix[:]); err != nil {
		return IngestFilesResult{}, fmt.Errorf("collections: generate ingest id prefix: %w", err)
	}

	hasParquet := false
	for _, f := range files {
		if fmtKind, _ := detectIngestFileFormat(f, normOpts.Format); fmtKind == IngestFilesFormatParquet {
			hasParquet = true
			break
		}
	}
	if hasParquet && schema != nil && len(normOpts.ParquetColumns) > 0 {
		if err := validateParquetRowSchemaColumns(schema, normOpts.ParquetColumns); err != nil {
			return IngestFilesResult{}, err
		}
	}

	canPrebuildColumn := schema == nil &&
		docFormat == DocumentFormatJSON &&
		!normOpts.DisablePreparedInsert &&
		!c.RLSEnabled() &&
		c.canPrebuildIngestColumnBatch(meta)
	canBulkAtomicCommit := canPrebuildColumn && c.canBulkAtomicCommitIngestColumnBatch(meta)

	workerCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	colCount := ingestDeclaredColumnCount(meta)
	budgetLimit := ingestByteBudgetOverride.Load()
	if budgetLimit <= 0 {
		budgetLimit = computeIngestBudgetLimit(normOpts, colCount, canBulkAtomicCommit)
	}
	budget := newIngestByteBudget(budgetLimit)
	stopBudgetWatch := context.AfterFunc(workerCtx, budget.close)
	defer func() {
		stopBudgetWatch()
		budget.close()
		ingestByteBudgetTestPeakBytes.Store(budget.peakBytes())
	}()
	// Cap committer coalescing below budgetLimit/4 so coalesced pending batches
	// can never saturate the ingest-wide byte budget and starve workers waiting
	// to acquire budget. In production budgetLimit >= TargetBatchBytes*4, so
	// coalesceTargetBytes == normOpts.TargetBatchBytes.
	coalesceTargetBytes := normOpts.TargetBatchBytes
	if maxCoalesce := budgetLimit / 4; maxCoalesce > 0 && coalesceTargetBytes > maxCoalesce {
		coalesceTargetBytes = maxCoalesce
	}

	var (
		firstErrOnce sync.Once
		firstErr     error
	)
	recordErr := func(err error) {
		if err == nil {
			return
		}
		firstErrOnce.Do(func() {
			firstErr = err
			cancel()
		})
	}

	var (
		filesProcessed      atomic.Int64
		rowsSkipped         atomic.Int64
		bytesRead           atomic.Int64
		rowsInserted        atomic.Int64
		bulkAtomicCommitted atomic.Int64
		bulkAtomicRows      atomic.Int64
		preparedIneligible  atomic.Bool
	)

	var (
		workCh            chan ingestWorkItem
		workerCount       int
		feederWG          sync.WaitGroup
		workChClosed      chan struct{}
		parquetRegistry   *ingestParquetOpenRegistry
		activeBeforeClose = -1
	)
	if hasParquet {
		parquetRegistry = newIngestParquetOpenRegistry()
	}
	closeAllOpenedParquet := func() {
		if parquetRegistry != nil {
			parquetRegistry.closeAll()
		}
	}
	defer func() {
		if parquetRegistry != nil && activeBeforeClose < 0 {
			activeBeforeClose, _ = parquetRegistry.stats()
		}
		closeAllOpenedParquet()
		if parquetRegistry != nil && ingestParquetTestRegistryHook != nil {
			activeAfter, peak := parquetRegistry.stats()
			ingestParquetTestRegistryHook(activeBeforeClose, activeAfter, peak)
		}
	}()

	if !hasParquet && normOpts.Workers > 1 && len(files) < normOpts.Workers {
		// Within-file parallel line-chunked ingest: fan out line-aligned byte
		// chunks across all normOpts.Workers cores so single-file or few-file
		// bulk loads (.tsv, .tsv.gz, .jsonl, .ndjson, .ndjson.gz, .json.gz)
		// parallelize parsing, schema validation, and columnar batch building.
		workerCount = normOpts.Workers
		workChCap := workerCount * 2
		if workChCap > ingestLineMaxWorkChDepth {
			workChCap = ingestLineMaxWorkChDepth
		}
		if workChCap < 4 {
			workChCap = 4
		}
		workCh = make(chan ingestWorkItem, workChCap)
		feederCount := len(files)
		if feederCount > ingestLineMaxConcurrentFeeders {
			feederCount = ingestLineMaxConcurrentFeeders
		}
		var nextFileIdx atomic.Int64
		for fi := 0; fi < feederCount; fi++ {
			feederWG.Add(1)
			go func() {
				defer feederWG.Done()
				for {
					if workerCtx.Err() != nil {
						return
					}
					idx := int(nextFileIdx.Add(1) - 1)
					if idx >= len(files) {
						return
					}
					feedIngestLineFileChunks(
						workerCtx,
						files[idx],
						meta,
						schema,
						normOpts,
						workCh,
						&bytesRead,
						&filesProcessed,
						recordErr,
					)
				}
			}()
		}
		workChClosed = make(chan struct{})
		go func() {
			feederWG.Wait()
			close(workCh)
			close(workChClosed)
		}()
	} else if !hasParquet {
		workerCount = normOpts.Workers
		if workerCount > len(files) {
			workerCount = len(files)
		}
		if workerCount < 1 {
			workerCount = 1
		}
		workCh = make(chan ingestWorkItem, len(files))
		for _, f := range files {
			workCh <- ingestWorkItem{task: ingestTask{path: f}}
		}
		close(workCh)
	} else if len(files) <= ingestParquetMaxOpenFiles {
		tasks := make([]ingestTask, 0, len(files))
		for _, f := range files {
			if err := workerCtx.Err(); err != nil {
				return IngestFilesResult{
					FilesProcessed: int(filesProcessed.Load()),
					RowsInserted:   rowsInserted.Load(),
					RowsSkipped:    rowsSkipped.Load(),
					BytesRead:      bytesRead.Load(),
					WallDuration:   time.Since(start),
				}, err
			}
			if fmtKind, _ := detectIngestFileFormat(f, normOpts.Format); fmtKind != IngestFilesFormatParquet {
				tasks = append(tasks, ingestTask{path: f})
				continue
			}
			fs, openErr := openIngestParquetFile(f, meta, schema, rowMapping, normOpts, nil)
			if openErr != nil {
				if normOpts.OnError == IngestFilesOnErrorIgnore {
					rowsSkipped.Add(1)
					continue
				}
				return IngestFilesResult{
					FilesProcessed: int(filesProcessed.Load()),
					RowsInserted:   rowsInserted.Load(),
					RowsSkipped:    rowsSkipped.Load(),
					BytesRead:      bytesRead.Load(),
					WallDuration:   time.Since(start),
				}, openErr
			}
			if fs == nil {
				// File skipped under OnError=ignore due to missing required columns.
				continue
			}
			if fs.skipFile {
				if fs.skippedRows > 0 {
					rowsSkipped.Add(fs.skippedRows)
				}
				fs.closeFile()
				continue
			}
			numRG := len(fs.rowGroups)
			if numRG == 0 {
				fs.closeFile()
				filesProcessed.Add(1)
				bytesRead.Add(fs.fileSize)
				continue
			}
			fs.registry = parquetRegistry
			parquetRegistry.add(fs)
			for rgIdx := 0; rgIdx < numRG; rgIdx++ {
				tasks = append(tasks, ingestTask{
					parquetFile: fs,
					rowGroupIdx: rgIdx,
				})
			}
		}
		workerCount = normOpts.Workers
		if workerCount > len(tasks) {
			workerCount = len(tasks)
		}
		if workerCount < 1 {
			workerCount = 1
		}
		workCh = make(chan ingestWorkItem, len(tasks))
		for _, t := range tasks {
			workCh <- ingestWorkItem{task: t}
		}
		close(workCh)
	} else {
		workerCount = normOpts.Workers
		if workerCount < 1 {
			workerCount = 1
		}
		workCh = make(chan ingestWorkItem, workerCount*2)
		openSem := make(chan struct{}, ingestParquetMaxOpenFiles)
		feederWG.Add(1)
		go func() {
			defer feederWG.Done()
			defer close(workCh)
			for _, f := range files {
				if workerCtx.Err() != nil {
					return
				}
				if fmtKind, _ := detectIngestFileFormat(f, normOpts.Format); fmtKind != IngestFilesFormatParquet {
					select {
					case workCh <- ingestWorkItem{task: ingestTask{path: f}}:
					case <-workerCtx.Done():
						return
					}
					continue
				}
				select {
				case openSem <- struct{}{}:
				case <-workerCtx.Done():
					return
				}
				fs, openErr := openIngestParquetFile(f, meta, schema, rowMapping, normOpts, openSem)
				if openErr != nil {
					<-openSem
					if normOpts.OnError == IngestFilesOnErrorIgnore {
						rowsSkipped.Add(1)
						continue
					}
					recordErr(openErr)
					return
				}
				if fs == nil {
					<-openSem
					continue
				}
				if fs.skipFile {
					if fs.skippedRows > 0 {
						rowsSkipped.Add(fs.skippedRows)
					}
					fs.closeFile()
					continue
				}
				numRG := len(fs.rowGroups)
				if numRG == 0 {
					fs.closeFile()
					filesProcessed.Add(1)
					bytesRead.Add(fs.fileSize)
					continue
				}
				fs.registry = parquetRegistry
				parquetRegistry.add(fs)
				for rgIdx := 0; rgIdx < numRG; rgIdx++ {
					select {
					case workCh <- ingestWorkItem{task: ingestTask{parquetFile: fs, rowGroupIdx: rgIdx}}:
					case <-workerCtx.Done():
						return
					}
				}
			}
		}()
	}

	var (
		rowCompiled           *compiledRowSchema
		canPrebuildRowSchema  bool
		rowPrebuildIneligible atomic.Bool
		rowBootstrapClaimed   atomic.Bool
		rowTemplateReady      chan struct{}
		rowBootstrapDoneOnce  sync.Once
	)
	signalRowBootstrapDone := func() {}
	if schema != nil {
		if compiled, compErr := c.compiledRowSchema(); compErr == nil {
			rowCompiled = compiled
			canPrebuildRowSchema = !normOpts.DisablePreparedInsert && c.canPrebuildRowSchemaBatch(meta, compiled)
			if canPrebuildRowSchema {
				// Warm cached rowTemplateID from existing persisted/buffered
				// templates on reopened collections before launching workers.
				c.warmRowTemplateIDFromStore(compiled)
				rowTemplateReady = make(chan struct{})
				signalRowBootstrapDone = func() {
					rowBootstrapDoneOnce.Do(func() {
						close(rowTemplateReady)
					})
				}
			}
		}
	}

	memPolicy := computeIngestCompactMemoryPolicy(normOpts, workerCount, colCount, budgetLimit)
	commitChCap := workerCount * 2
	if canPrebuildColumn {
		// Prebuilt column batches carry retained + typed buffers; keep enough
		// depth to keep the committer saturated without unbounded memory growth.
		commitChCap = memPolicy.commitChCap
	}
	commitCh := make(chan ingestCommitBatch, commitChCap)
	sealCh := make(chan PreparedInsertSealReceipt, workerCount*2)

	canTryPrepared := !canPrebuildColumn &&
		schema == nil &&
		docFormat == DocumentFormatJSON &&
		!normOpts.DisablePreparedInsert &&
		!c.RLSEnabled() &&
		normOpts.BatchSize <= preparedInsertMaxRows

	prebuildInnerWorkers := runtime.GOMAXPROCS(0) / workerCount
	if prebuildInnerWorkers < 1 {
		prebuildInnerWorkers = 1
	}

	// Start async seal-waiter goroutine so CommitWithSealReceipt() can overlap
	// subsequent prepared commits with physical sealing while still guaranteeing
	// every accepted commit finishes physical sealing before IngestFiles returns,
	// even if a later worker error cancels workerCtx.
	sealCtx := context.WithoutCancel(ctx)
	var sealWG sync.WaitGroup
	sealWG.Add(1)
	go func() {
		defer sealWG.Done()
		for receipt := range sealCh {
			if err := receipt.Wait(sealCtx); err != nil {
				recordErr(err)
			}
		}
	}()

	var (
		releaseCh chan *ingestPrebuiltColumnBatch
		releaseWG sync.WaitGroup
		releaseFn func(*ingestPrebuiltColumnBatch)
	)
	if canPrebuildColumn {
		releaseCh = make(chan *ingestPrebuiltColumnBatch, memPolicy.releaseChCap)
		releaseWG.Add(1)
		go func() {
			defer releaseWG.Done()
			for pb := range releaseCh {
				pb.release()
			}
		}()
		releaseFn = func(pb *ingestPrebuiltColumnBatch) {
			releaseCh <- pb
		}
	}

	// Start single committer goroutine.
	var commitWG sync.WaitGroup
	commitWG.Add(1)
	go func() {
		defer commitWG.Done()
		defer signalRowBootstrapDone()
		var (
			pendingRawIDs         [][]byte
			pendingRawDocs        [][]byte
			pendingRawBytes       int64
			pendingRawBudget      int64
			pendingRowIDs         [][]byte
			pendingRows           [][]RowValue
			pendingRowBytes       int64
			pendingRowBudget      int64
			pendingPrebuilt       []*ingestPrebuiltRowSchemaBatch
			pendingPrebuiltRows   int
			pendingPrebuiltBytes  int64
			pendingPrebuiltBudget int64
		)
		defer func() {
			if pendingRawBudget > 0 {
				budget.release(pendingRawBudget)
				pendingRawBudget = 0
			}
			if pendingRowBudget > 0 {
				budget.release(pendingRowBudget)
				pendingRowBudget = 0
			}
			if pendingPrebuiltBudget > 0 {
				budget.release(pendingPrebuiltBudget)
				pendingPrebuiltBudget = 0
			}
		}()

		commitRawDocs := func(rawIDs, rawDocs [][]byte) error {
			if len(rawDocs) == 0 {
				return nil
			}
			_, commitErr := c.InsertBatchContext(workerCtx, rawIDs, rawDocs)
			if commitErr != nil && normOpts.OnError == IngestFilesOnErrorIgnore &&
				errors.Is(commitErr, ErrColumnDeclaredValueUnsupported) &&
				docFormat != DocumentFormatBSON && docFormat != DocumentFormatTemplateV1 {
				validIDs, validDocs, _, skipped := filterIngestJSONDocsDeclaredCoercion(c, rawIDs, rawDocs, true)
				if skipped > 0 {
					rowsSkipped.Add(skipped)
					if len(validDocs) == 0 {
						return nil
					}
					rawIDs, rawDocs = validIDs, validDocs
					_, commitErr = c.InsertBatchContext(workerCtx, rawIDs, rawDocs)
				}
			}
			if commitErr != nil {
				return commitErr
			}
			rowsInserted.Add(int64(len(rawDocs)))
			return nil
		}

		flushPendingRaw := func() error {
			if len(pendingRawDocs) == 0 {
				return nil
			}
			if err := workerCtx.Err(); err != nil {
				return err
			}
			rawIDs, rawDocs := pendingRawIDs, pendingRawDocs
			pendingRawIDs = nil
			pendingRawDocs = nil
			pendingRawBytes = 0
			releasedBudget := pendingRawBudget
			pendingRawBudget = 0
			err := commitRawDocs(rawIDs, rawDocs)
			if releasedBudget > 0 {
				budget.release(releasedBudget)
			}
			return err
		}

		flushPendingRows := func() error {
			if len(pendingRows) == 0 {
				return nil
			}
			if err := workerCtx.Err(); err != nil {
				return err
			}
			if _, err := c.InsertRowBatchContext(workerCtx, pendingRowIDs, pendingRows); err != nil {
				return err
			}
			rowsInserted.Add(int64(len(pendingRows)))
			pendingRowIDs = nil
			pendingRows = nil
			pendingRowBytes = 0
			if pendingRowBudget > 0 {
				budget.release(pendingRowBudget)
				pendingRowBudget = 0
			}
			return nil
		}

		flushPendingPrebuilt := func() error {
			if len(pendingPrebuilt) == 0 {
				return nil
			}
			if err := workerCtx.Err(); err != nil {
				return err
			}
			merged, err := mergePrebuiltRowSchemaBatches(pendingPrebuilt)
			pendingPrebuilt = nil
			pendingPrebuiltRows = 0
			pendingPrebuiltBytes = 0
			releasedBudget := pendingPrebuiltBudget
			pendingPrebuiltBudget = 0
			if err != nil {
				if releasedBudget > 0 {
					budget.release(releasedBudget)
				}
				return err
			}
			if merged == nil || len(merged.ids) == 0 {
				if releasedBudget > 0 {
					budget.release(releasedBudget)
				}
				return nil
			}
			_, fellBack, err := c.commitPrebuiltRowSchemaBatch(workerCtx, merged)
			if releasedBudget > 0 {
				budget.release(releasedBudget)
			}
			if fellBack {
				rowPrebuildIneligible.Store(true)
			}
			if err != nil {
				return err
			}
			rowsInserted.Add(int64(len(merged.ids)))
			return nil
		}

		flushAllPending := func() {
			if workerCtx.Err() != nil {
				return
			}
			if err := flushPendingRaw(); err != nil {
				recordErr(err)
			}
			if err := flushPendingPrebuilt(); err != nil {
				recordErr(err)
			}
			if err := flushPendingRows(); err != nil {
				recordErr(err)
			}
		}

		for {
			var (
				batch ingestCommitBatch
				ok    bool
			)
			if len(pendingRawDocs) > 0 || len(pendingRows) > 0 || len(pendingPrebuilt) > 0 {
				select {
				case batch, ok = <-commitCh:
					if !ok {
						goto commitLoopDone
					}
				case <-budget.flushHint:
					flushAllPending()
					continue
				case <-workerCtx.Done():
					// Drain remaining commitCh items below so senders unblock.
					batch, ok = <-commitCh
					if !ok {
						goto commitLoopDone
					}
				}
			} else {
				batch, ok = <-commitCh
				if !ok {
					goto commitLoopDone
				}
			}
			if workerCtx.Err() != nil {
				if batch.prepared != nil {
					batch.prepared.Abandon()
				}
				if batch.prebuilt != nil {
					batch.prebuilt.release()
				}
				budget.release(batch.budgetBytes)
				continue
			}

			switch batch.kind {
			case ingestBatchPrebuiltColumn:
				if err := flushPendingRaw(); err != nil {
					batch.prebuilt.release()
					budget.release(batch.budgetBytes)
					recordErr(err)
					continue
				}
				if batch.prebuilt != nil && batch.prebuilt.bulkAtomicCommit {
					nInserted, usedBulk, err := c.commitIngestBulkColumnBatch(workerCtx, batch.prebuilt, releaseFn)
					if usedBulk {
						budget.release(batch.budgetBytes)
						if err != nil {
							recordErr(err)
							continue
						}
						bulkAtomicCommitted.Add(1)
						bulkAtomicRows.Add(nInserted)
						rowsInserted.Add(nInserted)
						continue
					}
				}
				nInserted, receipt, err := c.commitIngestPrebuiltColumnBatch(workerCtx, batch.prebuilt, releaseFn)
				budget.release(batch.budgetBytes)
				if err != nil {
					recordErr(err)
					continue
				}
				rowsInserted.Add(nInserted)
				if !receipt.sealed {
					sealCh <- receipt
				}

			case ingestBatchPrepared:
				if err := flushPendingRaw(); err != nil {
					batch.prepared.Abandon()
					budget.release(batch.budgetBytes)
					recordErr(err)
					continue
				}
				resIDs, receipt, err := batch.prepared.CommitWithSealReceipt()
				budget.release(batch.budgetBytes)
				if err != nil {
					batch.prepared.Abandon()
					recordErr(err)
					continue
				}
				rowsInserted.Add(int64(len(resIDs)))
				sealCh <- receipt

			case ingestBatchTemplateV1:
				if err := flushPendingRaw(); err != nil {
					budget.release(batch.budgetBytes)
					recordErr(err)
					continue
				}
				var commitErr error
				if c.RLSEnabled() {
					_, commitErr = c.InsertBatchContext(workerCtx, batch.ids, batch.docs)
				} else {
					_, commitErr = c.InsertBatchWithTemplateV1Encoder(batch.ids, batch.docs, batch.templateEnc)
				}
				budget.release(batch.budgetBytes)
				if commitErr != nil {
					recordErr(commitErr)
					continue
				}
				rowsInserted.Add(int64(len(batch.docs)))

			case ingestBatchRawDoc:
				// Coalesce small raw batches across workers to avoid tiny commits.
				if len(pendingRawDocs) == 0 && (len(batch.docs) >= normOpts.BatchSize || batch.bytes >= coalesceTargetBytes) {
					commitErr := commitRawDocs(batch.ids, batch.docs)
					budget.release(batch.budgetBytes)
					if commitErr != nil {
						recordErr(commitErr)
						continue
					}
					continue
				}
				if len(pendingRawDocs) > 0 && (len(pendingRawDocs)+len(batch.docs) > normOpts.BatchSize || pendingRawBytes+batch.bytes > coalesceTargetBytes) {
					if err := flushPendingRaw(); err != nil {
						budget.release(batch.budgetBytes)
						recordErr(err)
						continue
					}
				}
				pendingRawIDs = append(pendingRawIDs, batch.ids...)
				pendingRawDocs = append(pendingRawDocs, batch.docs...)
				pendingRawBytes += batch.bytes
				pendingRawBudget += batch.budgetBytes
				if len(pendingRawDocs) >= normOpts.BatchSize || pendingRawBytes >= coalesceTargetBytes {
					if err := flushPendingRaw(); err != nil {
						recordErr(err)
						continue
					}
				}

			case ingestBatchPrebuiltRowSchema:
				if err := flushPendingRows(); err != nil {
					budget.release(batch.budgetBytes)
					recordErr(err)
					continue
				}
				pb := batch.prebuiltRow
				if pb == nil || len(pb.ids) == 0 {
					budget.release(batch.budgetBytes)
					continue
				}
				if len(pendingPrebuilt) == 0 && (len(pb.ids) >= normOpts.BatchSize || batch.bytes >= coalesceTargetBytes) {
					_, fellBack, err := c.commitPrebuiltRowSchemaBatch(workerCtx, pb)
					budget.release(batch.budgetBytes)
					if fellBack {
						rowPrebuildIneligible.Store(true)
					}
					if err != nil {
						recordErr(err)
						continue
					}
					rowsInserted.Add(int64(len(pb.ids)))
					continue
				}
				if len(pendingPrebuilt) > 0 &&
					(pendingPrebuilt[0].templateID != pb.templateID ||
						!sameCollectionMeta(pendingPrebuilt[0].meta, pb.meta) ||
						pendingPrebuiltRows+len(pb.ids) > normOpts.BatchSize ||
						pendingPrebuiltBytes+batch.bytes > coalesceTargetBytes) {
					if err := flushPendingPrebuilt(); err != nil {
						budget.release(batch.budgetBytes)
						recordErr(err)
						continue
					}
				}
				pendingPrebuilt = append(pendingPrebuilt, pb)
				pendingPrebuiltRows += len(pb.ids)
				pendingPrebuiltBytes += batch.bytes
				pendingPrebuiltBudget += batch.budgetBytes
				if pendingPrebuiltRows >= normOpts.BatchSize || pendingPrebuiltBytes >= coalesceTargetBytes {
					if err := flushPendingPrebuilt(); err != nil {
						recordErr(err)
						continue
					}
				}

			case ingestBatchRowSchema:
				if err := flushPendingPrebuilt(); err != nil {
					if batch.bootstrapRowTemplate {
						signalRowBootstrapDone()
					}
					budget.release(batch.budgetBytes)
					recordErr(err)
					continue
				}
				if batch.bootstrapRowTemplate {
					if err := flushPendingRows(); err != nil {
						signalRowBootstrapDone()
						budget.release(batch.budgetBytes)
						recordErr(err)
						continue
					}
					_, err := c.InsertRowBatchContext(workerCtx, batch.ids, batch.rows)
					signalRowBootstrapDone()
					budget.release(batch.budgetBytes)
					if err != nil {
						recordErr(err)
						continue
					}
					rowsInserted.Add(int64(len(batch.rows)))
					continue
				}
				if len(pendingRows) == 0 && (len(batch.rows) >= normOpts.BatchSize || batch.bytes >= coalesceTargetBytes) {
					_, err := c.InsertRowBatchContext(workerCtx, batch.ids, batch.rows)
					budget.release(batch.budgetBytes)
					if err != nil {
						recordErr(err)
						continue
					}
					rowsInserted.Add(int64(len(batch.rows)))
					continue
				}
				if len(pendingRows) > 0 && (len(pendingRows)+len(batch.rows) > normOpts.BatchSize || pendingRowBytes+batch.bytes > coalesceTargetBytes) {
					if err := flushPendingRows(); err != nil {
						budget.release(batch.budgetBytes)
						recordErr(err)
						continue
					}
				}
				pendingRowIDs = append(pendingRowIDs, batch.ids...)
				pendingRows = append(pendingRows, batch.rows...)
				pendingRowBytes += batch.bytes
				pendingRowBudget += batch.budgetBytes
				if len(pendingRows) >= normOpts.BatchSize || pendingRowBytes >= coalesceTargetBytes {
					if err := flushPendingRows(); err != nil {
						recordErr(err)
						continue
					}
				}
			}
		}
	commitLoopDone:

		if workerCtx.Err() == nil {
			if err := flushPendingRaw(); err != nil {
				recordErr(err)
			}
			if err := flushPendingPrebuilt(); err != nil {
				recordErr(err)
			}
			if err := flushPendingRows(); err != nil {
				recordErr(err)
			}
		}
	}()

	compactBucketPool := newCompactSortBucketPoolWithTotalLimit(
		memPolicy.poolMaxPooled,
		memPolicy.poolMaxRetainBytes,
		memPolicy.poolMaxTotalRetainBytes,
	)

	// Launch parallel worker pool.
	var workerWG sync.WaitGroup
	for w := 0; w < workerCount; w++ {
		workerWG.Add(1)
		go func(workerID uint32) {
			defer workerWG.Done()
			st := &ingestWorkerState{
				col:                      c,
				schema:                   schema,
				rowMapping:               rowMapping,
				rowCompiled:              rowCompiled,
				rowMetaSnapshot:          meta,
				canPrebuildRowSchema:     canPrebuildRowSchema,
				rowPrebuildIneligible:    &rowPrebuildIneligible,
				rowBootstrapClaimed:      &rowBootstrapClaimed,
				rowTemplateReady:         rowTemplateReady,
				signalRowBootstrapDone:   signalRowBootstrapDone,
				tsvColTypes:              colTypes,
				docFormat:                docFormat,
				opts:                     normOpts,
				compactTargetBatchBytes:  memPolicy.workerBatchBytes,
				compactRowHintBatchBytes: memPolicy.workerRowHintBatchBytes,
				canPrebuildColumn:        canPrebuildColumn,
				canBulkAtomicCommit:      canBulkAtomicCommit,
				prebuildInnerWorkers:     prebuildInnerWorkers,
				canTryPrepared:           canTryPrepared,
				preparedIneligible:       &preparedIneligible,
				runPrefix:                runPrefix,
				workerID:                 workerID,
				commitCh:                 commitCh,
				budget:                   budget,
				compactBucketPool:        compactBucketPool,
				rowsSkipped:              &rowsSkipped,
			}
			defer st.cleanup()
			for item := range workCh {
				if workerCtx.Err() != nil {
					if item.lineChunk != nil {
						item.lineChunk.file.hadErr.Store(true)
						item.lineChunk.file.remaining.Add(-1)
						releaseIngestLineChunkBuf(item.lineChunk.buf, item.lineChunk.targetCap)
					}
					return
				}
				if item.lineChunk != nil {
					chunk := item.lineChunk
					chunkErr := st.processLineChunk(workerCtx, chunk)
					releaseIngestLineChunkBuf(chunk.buf, chunk.targetCap)
					if chunkErr != nil {
						chunk.file.hadErr.Store(true)
						chunk.file.remaining.Add(-1)
						recordErr(chunkErr)
						return
					}
					if chunk.file.remaining.Add(-1) == 0 && !chunk.file.hadErr.Load() {
						filesProcessed.Add(1)
					}
					continue
				}
				task := item.task
				if task.parquetFile != nil {
					rgErr := st.processParquetRowGroup(workerCtx, task.parquetFile, task.rowGroupIdx)
					if rgErr != nil {
						recordErr(rgErr)
						return
					}
					if task.parquetFile.remainingRowGroups.Add(-1) == 0 {
						task.parquetFile.closeFile()
						if !task.parquetFile.partialRead.Load() {
							filesProcessed.Add(1)
							bytesRead.Add(task.parquetFile.fileSize)
						}
					}
					continue
				}
				nRead, fileErr := st.processFile(workerCtx, task.path)
				bytesRead.Add(nRead)
				if fileErr != nil {
					recordErr(fileErr)
					return
				}
				filesProcessed.Add(1)
			}
			if workerCtx.Err() != nil {
				return
			}
			if err := st.flush(workerCtx); err != nil {
				recordErr(err)
			}
		}(uint32(w))
	}

	workerWG.Wait()
	feederWG.Wait()
	if workChClosed != nil {
		<-workChClosed
	}
	for item := range workCh {
		if item.lineChunk != nil {
			releaseIngestLineChunkBuf(item.lineChunk.buf, item.lineChunk.targetCap)
		}
	}
	if parquetRegistry != nil {
		activeBeforeClose, _ = parquetRegistry.stats()
	}
	closeAllOpenedParquet()
	close(commitCh)
	commitWG.Wait()
	close(sealCh)
	sealWG.Wait()
	if releaseCh != nil {
		close(releaseCh)
		releaseWG.Wait()
	}
	var checkpointErr error
	if bulkAtomicCommitted.Load() > 0 && c.db != nil {
		if chkErr := c.db.Checkpoint(); chkErr != nil {
			checkpointErr = fmt.Errorf("collections: ingest bulk columnar checkpoint failed (committed bulk rows may not be durable): %w", chkErr)
		}
	}

	reportedRowsInserted := rowsInserted.Load()
	if checkpointErr != nil {
		// Never over-report uncheckpointed bulk-committed rows as durably inserted.
		reportedRowsInserted -= bulkAtomicRows.Load()
		if reportedRowsInserted < 0 {
			reportedRowsInserted = 0
		}
	}
	res := IngestFilesResult{
		FilesProcessed: int(filesProcessed.Load()),
		RowsInserted:   reportedRowsInserted,
		RowsSkipped:    rowsSkipped.Load(),
		BytesRead:      bytesRead.Load(),
		WallDuration:   time.Since(start),
	}
	var retErr error
	if firstErr != nil {
		retErr = firstErr
	} else if err := ctx.Err(); err != nil {
		retErr = err
	}
	if checkpointErr != nil {
		retErr = errors.Join(retErr, checkpointErr)
	}
	if retErr != nil {
		return res, retErr
	}
	return res, nil
}

type compactSortBucketPool struct {
	mu                  sync.Mutex
	maxRetainBytes      int64
	maxTotalRetainBytes int64
	retainedBytes       int64
	maxPooled           int
	buckets             []*compactSortBucket
}

func newCompactSortBucketPool(maxPooled int, maxRetainBytes int64) *compactSortBucketPool {
	return newCompactSortBucketPoolWithTotalLimit(maxPooled, maxRetainBytes, 0)
}

func newCompactSortBucketPoolWithTotalLimit(maxPooled int, maxRetainBytes int64, maxTotalRetainBytes int64) *compactSortBucketPool {
	if maxPooled <= 0 {
		return nil
	}
	return &compactSortBucketPool{
		maxRetainBytes:      maxRetainBytes,
		maxTotalRetainBytes: maxTotalRetainBytes,
		maxPooled:           maxPooled,
	}
}

func (p *compactSortBucketPool) acquire(specs []ColumnStoreColumn, rowHint int) *compactSortBucket {
	if p != nil {
		p.mu.Lock()
		for i := len(p.buckets) - 1; i >= 0; i-- {
			b := p.buckets[i]
			p.buckets[i] = nil
			p.buckets = p.buckets[:i]
			p.retainedBytes -= b.capacityBytes()
			if p.retainedBytes < 0 {
				p.retainedBytes = 0
			}
			if len(b.cols) == len(specs) {
				matched := true
				for ci := range specs {
					if b.cols[ci].spec.ValueType != specs[ci].ValueType ||
						b.cols[ci].spec.Name != specs[ci].Name ||
						b.cols[ci].spec.Path != specs[ci].Path {
						matched = false
						break
					}
				}
				if matched {
					p.mu.Unlock()
					b.ensureRowCapacity(rowHint)
					return b
				}
			}
		}
		p.mu.Unlock()
	}
	return newCompactSortBucket(specs, rowHint)
}

func (p *compactSortBucketPool) release(b *compactSortBucket) {
	if p == nil || b == nil {
		return
	}
	b.reset(p.maxRetainBytes)
	capBytes := b.capacityBytes()
	if p.maxRetainBytes > 0 && capBytes > p.maxRetainBytes {
		return
	}
	p.mu.Lock()
	if len(p.buckets) < p.maxPooled && (p.maxTotalRetainBytes <= 0 || p.retainedBytes+capBytes <= p.maxTotalRetainBytes) {
		p.buckets = append(p.buckets, b)
		p.retainedBytes += capBytes
	}
	p.mu.Unlock()
}

type ingestWorkerState struct {
	col                      *Collection
	schema                   *RowSchema
	rowMapping               *ingestRowSchemaMapping
	rowCompiled              *compiledRowSchema
	rowMetaSnapshot          CollectionMeta
	canPrebuildRowSchema     bool
	rowPrebuildIneligible    *atomic.Bool
	rowBootstrapClaimed      *atomic.Bool
	rowTemplateReady         <-chan struct{}
	signalRowBootstrapDone   func()
	tsvColTypes              map[string]ColumnStoreValueType
	docFormat                DocumentFormat
	opts                     IngestFilesOptions
	compactTargetBatchBytes  int64
	compactRowHintBatchBytes int64
	canPrebuildColumn        bool
	canBulkAtomicCommit      bool
	prebuildInnerWorkers     int
	canTryPrepared           bool
	preparedIneligible       *atomic.Bool
	runPrefix                [8]byte
	workerID                 uint32
	seq                      uint64
	commitCh                 chan<- ingestCommitBatch
	budget                   *ingestByteBudget
	heldBudgetBytes          int64
	heldDirectBudgetBytes    int64
	rowsSkipped              *atomic.Int64

	// Accumulated batch across file boundaries.
	ids                      [][]byte
	docs                     [][]byte
	rows                     [][]RowValue
	rowDirectEnc             rowSchemaDirectEncoder
	rowDirectBytes           int64
	batchBytes               int64
	batchTrustedJSON         bool
	batchHasDeclared         bool
	batchAllDeclared         bool
	batchOmittedDocs         bool
	batchUseCompactBucket    bool
	batchDeclaredSchema      uint64
	batchDeclaredCfg         ColumnStoreConfig
	batchDeclaredRows        []columnDeclaredRow
	batchDeclaredSlabs       [][]columnDeclaredValue
	batchDeclaredSlabCur     []columnDeclaredValue
	batchDeclaredSlabOff     int
	batchCompactBucket       *compactSortBucket
	batchCompactBucketSchema uint64
	batchCompactBucketGen    uint64
	batchCompactPresorted    bool
	compactBucketPool        *compactSortBucketPool
	compactBatchScratch      compactBucketBatchScratch
	declaredInterner         *columnDeclaredStringInterner

	// Contiguous per-batch arenas & reusable line-parsing scratch.
	idArena        []byte
	docArena       []byte
	jsonScratch    []byte
	rowScratch     []RowValue
	tsvFields      []ingestTSVField
	tsvUnescapeBuf []byte
	tsvUTF8Buf     []byte
}

func (w *ingestWorkerState) cleanup() {
	if w.heldBudgetBytes > 0 {
		w.budget.release(w.heldBudgetBytes)
		w.heldBudgetBytes = 0
	}
	if w.heldDirectBudgetBytes > 0 {
		w.budget.release(w.heldDirectBudgetBytes)
		w.heldDirectBudgetBytes = 0
	}
	if len(w.batchDeclaredSlabs) > 0 {
		releaseColumnDeclaredValueSlabs(w.batchDeclaredSlabs)
		w.batchDeclaredSlabs = nil
		w.batchDeclaredSlabCur = nil
		w.batchDeclaredSlabOff = 0
	}
	w.batchDeclaredRows = nil
	w.batchCompactBucket = nil
	w.batchCompactBucketSchema = 0
	w.batchCompactPresorted = false
	if w.declaredInterner != nil {
		w.declaredInterner.release()
		w.declaredInterner = nil
	}
}

func (w *ingestWorkerState) pendingDocCount() int {
	if w.batchCompactBucket != nil && w.batchCompactBucket.rows > 0 {
		return w.batchCompactBucket.rows
	}
	return len(w.ids)
}

func (w *ingestWorkerState) resetDocBatchModeFlags() {
	w.batchTrustedJSON = false
	w.batchHasDeclared = false
	w.batchAllDeclared = false
	w.batchOmittedDocs = false
	w.batchUseCompactBucket = false
	w.batchDeclaredSchema = 0
	w.batchDeclaredCfg = ColumnStoreConfig{}
}

func (w *ingestWorkerState) resetDocBatchMode() {
	w.resetDocBatchModeFlags()
	w.batchCompactBucket = nil
	w.batchCompactBucketSchema = 0
	w.batchCompactPresorted = false
}

func (w *ingestWorkerState) useStandaloneOwnedBufs() bool {
	return w.canTryPrepared &&
		!w.canPrebuildColumn &&
		w.docFormat != DocumentFormatTemplateV1 &&
		w.schema == nil &&
		(w.preparedIneligible == nil || !w.preparedIneligible.Load())
}

func (w *ingestWorkerState) getDeclaredStringInterner() *columnDeclaredStringInterner {
	if w.declaredInterner == nil {
		w.declaredInterner = acquireColumnDeclaredStringInterner(nil)
	}
	return w.declaredInterner
}

// ingestTestDeclaredSlabAcquires counts acquireColumnDeclaredValueSlab calls
// made through ingestWorkerState.allocDeclaredValues for regression tests.
var ingestTestDeclaredSlabAcquires atomic.Int64

func (w *ingestWorkerState) allocDeclaredValues(numCols int) []columnDeclaredValue {
	if numCols <= 0 {
		return nil
	}
	if len(w.batchDeclaredSlabCur)-w.batchDeclaredSlabOff < numCols {
		targetRows := w.opts.BatchSize
		if targetRows <= 0 || targetRows > 4096 {
			targetRows = 4096
		}
		slabElems := targetRows * numCols
		if slabElems > columnDeclaredValueSlabPoolMaxElements {
			maxRows := columnDeclaredValueSlabPoolMaxElements / numCols
			if maxRows < 1 {
				slabElems = numCols
			} else {
				slabElems = maxRows * numCols
			}
		}
		if slabElems < numCols {
			slabElems = numCols
		}
		ingestTestDeclaredSlabAcquires.Add(1)
		slab := acquireColumnDeclaredValueSlab(slabElems)
		w.batchDeclaredSlabs = append(w.batchDeclaredSlabs, slab)
		w.batchDeclaredSlabCur = slab
		w.batchDeclaredSlabOff = 0
	}
	start := w.batchDeclaredSlabOff
	end := start + numCols
	w.batchDeclaredSlabOff = end
	return w.batchDeclaredSlabCur[start:end:end]
}

func (w *ingestWorkerState) discardLastDeclaredValues(numCols int) {
	if numCols <= 0 || w.batchDeclaredSlabOff < numCols {
		return
	}
	start := w.batchDeclaredSlabOff - numCols
	clear(w.batchDeclaredSlabCur[start:w.batchDeclaredSlabOff])
	w.batchDeclaredSlabOff = start
}

func (w *ingestWorkerState) ensureDocBatchMode(
	ctx context.Context,
	trustedJSON bool,
	hasDeclared bool,
	allDeclared bool,
	omittedDocs bool,
	declaredSchema uint64,
	declaredCfg ColumnStoreConfig,
) error {
	return w.ensureDocBatchModeWithCompact(ctx, trustedJSON, hasDeclared, allDeclared, omittedDocs, false, declaredSchema, declaredCfg)
}

func (w *ingestWorkerState) ensureDocBatchModeWithCompact(
	ctx context.Context,
	trustedJSON bool,
	hasDeclared bool,
	allDeclared bool,
	omittedDocs bool,
	useCompactBucket bool,
	declaredSchema uint64,
	declaredCfg ColumnStoreConfig,
) error {
	if w.pendingDocCount() > 0 {
		if w.batchTrustedJSON != trustedJSON ||
			w.batchHasDeclared != hasDeclared ||
			w.batchAllDeclared != allDeclared ||
			w.batchOmittedDocs != omittedDocs ||
			w.batchUseCompactBucket != useCompactBucket ||
			(hasDeclared && w.batchDeclaredSchema != declaredSchema) {
			if err := w.flush(ctx); err != nil {
				return err
			}
		}
	}
	if w.pendingDocCount() == 0 {
		if !useCompactBucket || (w.batchCompactBucket != nil && w.batchCompactBucketSchema != declaredSchema) {
			w.batchCompactBucket = nil
			w.batchCompactBucketSchema = 0
			w.batchCompactPresorted = false
		}
		w.batchTrustedJSON = trustedJSON
		w.batchHasDeclared = hasDeclared
		w.batchAllDeclared = allDeclared
		w.batchOmittedDocs = omittedDocs
		w.batchUseCompactBucket = useCompactBucket
		w.batchDeclaredSchema = declaredSchema
		w.batchDeclaredCfg = declaredCfg
	}
	return nil
}

func compactTSVRowHint(batchSize int, rowHintBatchBytes int64, cols []ColumnStoreColumn) int {
	rowHint := batchSize
	if rowHint <= 0 || rowHint > 4096 {
		rowHint = 4096
	}
	if rowHintBatchBytes > 0 {
		var fixedRowBytes int64 = 16
		for i := range cols {
			switch cols[i].ValueType {
			case ColumnStoreValueInt64, ColumnStoreValueUint64, ColumnStoreValueDouble:
				fixedRowBytes += 8
			case ColumnStoreValueInt32, ColumnStoreValueUint32, ColumnStoreValueFloat32, ColumnStoreValueString:
				fixedRowBytes += 4
			case ColumnStoreValueInt16, ColumnStoreValueUint16:
				fixedRowBytes += 2
			case ColumnStoreValueInt8, ColumnStoreValueUint8, ColumnStoreValueBool:
				fixedRowBytes += 1
			default:
				fixedRowBytes += 64
			}
		}
		byBudget := int(rowHintBatchBytes / fixedRowBytes)
		if byBudget < 1 {
			byBudget = 1
		}
		if byBudget < rowHint {
			rowHint = byBudget
		}
	}
	return rowHint
}

func (w *ingestWorkerState) appendCompactTSVRow(
	ctx context.Context,
	plan *ingestTSVPlan,
	fields []ingestTSVField,
) (parseErr error, err error) {
	for attempt := 0; attempt < 2; attempt++ {
		if w.batchCompactBucket == nil || w.batchCompactBucketSchema != plan.declaredSchemaHash {
			rowHintBatchBytes := w.compactRowHintBatchBytes
			if rowHintBatchBytes <= 0 {
				rowHintBatchBytes = w.compactTargetBatchBytes
			}
			rowHint := compactTSVRowHint(w.opts.BatchSize, rowHintBatchBytes, plan.declaredCfg.Columns)
			w.batchCompactBucket = newCompactSortBucket(plan.declaredCfg.Columns, rowHint)
			w.batchCompactBucketSchema = plan.declaredSchemaHash
			w.batchCompactPresorted = true
		}
		b := w.batchCompactBucket
		wasEmpty := b.rows == 0
		if wasEmpty {
			w.batchCompactPresorted = true
		}
		prevRows := b.rows
		prevIDArenaLen := len(b.idArena)
		prevApproxBytes := b.approxBytes
		prevPresorted := w.batchCompactPresorted
		prevSeq := w.seq

		delta, decErr := w.decodeTSVIntoCompactBucket(plan, fields, b)
		if decErr != nil {
			if b.rows == 0 {
				// Retain the empty bucket for reuse on consecutive malformed rows
				// in the same schema; switching modes or schemas clears it.
				w.resetDocBatchModeFlags()
			}
			return decErr, nil
		}
		if w.budget != nil && delta > 0 {
			if wasEmpty {
				if acqErr := w.budget.acquire(ctx, delta); acqErr != nil {
					compactBucketRollbackRow(b, prevRows, prevIDArenaLen)
					b.approxBytes = prevApproxBytes
					w.batchCompactPresorted = prevPresorted
					w.seq = prevSeq
					w.resetDocBatchModeFlags()
					return nil, acqErr
				}
				w.heldBudgetBytes += delta
			} else if w.budget.tryAcquire(delta) {
				w.heldBudgetBytes += delta
			} else {
				// Roll back this uncharged row, flush the already-charged batch so
				// we never block while holding budget bytes, then re-decode and
				// charge this row in a fresh bucket.
				compactBucketRollbackRow(b, prevRows, prevIDArenaLen)
				b.approxBytes = prevApproxBytes
				w.batchCompactPresorted = prevPresorted
				w.seq = prevSeq
				if flushErr := w.flush(ctx); flushErr != nil {
					return nil, flushErr
				}
				w.batchTrustedJSON = true
				w.batchHasDeclared = true
				w.batchAllDeclared = plan.allProjectedDeclared
				w.batchOmittedDocs = true
				w.batchUseCompactBucket = true
				w.batchDeclaredSchema = plan.declaredSchemaHash
				w.batchDeclaredCfg = plan.declaredCfg
				continue
			}
		}
		w.batchBytes += delta
		targetBytes := w.compactTargetBatchBytes
		if targetBytes <= 0 {
			targetBytes = w.opts.TargetBatchBytes
		}
		if b.rows >= w.opts.BatchSize || w.batchBytes >= targetBytes {
			return nil, w.flush(ctx)
		}
		return nil, nil
	}
	return nil, nil
}

func (w *ingestWorkerState) appendParquetDoc(
	ctx context.Context,
	id []byte,
	doc []byte,
	declaredRow columnDeclaredRow,
	hasDeclared bool,
	approxBytes int64,
) error {
	if hasDeclared && len(declaredRow.Values) > 0 {
		approxBytes += int64(len(declaredRow.Values)) * int64(unsafe.Sizeof(columnDeclaredValue{}))
	}
	needFlush := false
	if w.budget != nil && approxBytes > 0 {
		if len(w.ids) == 0 {
			if err := w.budget.acquire(ctx, approxBytes); err != nil {
				return err
			}
			w.heldBudgetBytes += approxBytes
		} else if w.budget.tryAcquire(approxBytes) {
			w.heldBudgetBytes += approxBytes
		} else {
			needFlush = true
		}
	}
	w.ids = append(w.ids, id)
	if !w.batchOmittedDocs {
		w.docs = append(w.docs, doc)
	}
	if hasDeclared {
		w.batchDeclaredRows = append(w.batchDeclaredRows, declaredRow)
	}
	w.batchBytes += approxBytes
	if needFlush || len(w.ids) >= w.opts.BatchSize || w.batchBytes >= w.opts.TargetBatchBytes {
		return w.flush(ctx)
	}
	return nil
}

func (w *ingestWorkerState) allocIDBytes(n int) []byte {
	if n <= 0 {
		return nil
	}
	if w.useStandaloneOwnedBufs() {
		return make([]byte, n)
	}
	if len(w.idArena)+n > cap(w.idArena) {
		sz := ingestIDArenaSize
		if n > sz {
			sz = n
		}
		w.idArena = make([]byte, 0, sz)
	}
	off := len(w.idArena)
	w.idArena = w.idArena[:off+n]
	return w.idArena[off : off+n : off+n]
}

func (w *ingestWorkerState) cloneIDBytes(src []byte) []byte {
	out := w.allocIDBytes(len(src))
	copy(out, src)
	return out
}

func (w *ingestWorkerState) cloneDocBytes(src []byte) []byte {
	n := len(src)
	if n == 0 {
		return nil
	}
	if w.useStandaloneOwnedBufs() {
		out := make([]byte, n)
		copy(out, src)
		return out
	}
	if len(w.docArena)+n > cap(w.docArena) {
		sz := ingestDocArenaSize
		if n > sz {
			sz = n
		}
		w.docArena = make([]byte, 0, sz)
	}
	off := len(w.docArena)
	w.docArena = w.docArena[:off+n]
	out := w.docArena[off : off+n : off+n]
	copy(out, src)
	return out
}

func (w *ingestWorkerState) nextGeneratedID() []byte {
	w.seq++
	var raw [20]byte
	copy(raw[0:8], w.runPrefix[:])
	binary.BigEndian.PutUint32(raw[8:12], w.workerID)
	binary.BigEndian.PutUint64(raw[12:20], w.seq)
	out := w.allocIDBytes(40)
	hex.Encode(out, raw[:])
	return out
}

func (w *ingestWorkerState) appendDoc(ctx context.Context, id, doc []byte) error {
	if w.pendingDocCount() > 0 && (w.batchTrustedJSON || w.batchHasDeclared || w.batchOmittedDocs || w.batchUseCompactBucket) {
		if err := w.flush(ctx); err != nil {
			return err
		}
	}
	if w.pendingDocCount() == 0 {
		w.resetDocBatchMode()
	}
	delta := int64(len(id) + len(doc))
	needFlush := false
	if w.budget != nil && delta > 0 {
		if len(w.ids) == 0 {
			if err := w.budget.acquire(ctx, delta); err != nil {
				return err
			}
			w.heldBudgetBytes += delta
		} else if w.budget.tryAcquire(delta) {
			w.heldBudgetBytes += delta
		} else {
			needFlush = true
		}
	}
	w.ids = append(w.ids, id)
	w.docs = append(w.docs, doc)
	w.batchBytes += delta
	if needFlush || len(w.docs) >= w.opts.BatchSize || w.batchBytes >= w.opts.TargetBatchBytes {
		return w.flush(ctx)
	}
	return nil
}

func (w *ingestWorkerState) canStreamPrebuiltRowSchema() bool {
	return w.canPrebuildRowSchema &&
		w.rowCompiled != nil &&
		w.rowPrebuildIneligible != nil && !w.rowPrebuildIneligible.Load() &&
		w.col.rowTemplateID.Load() != 0
}

func (w *ingestWorkerState) pendingRowCount() int {
	return len(w.rows) + w.rowDirectEnc.len()
}

func (w *ingestWorkerState) promoteBufferedRowsToDirectTD1D() error {
	if len(w.rows) == 0 {
		return nil
	}
	tid := w.col.rowTemplateID.Load()
	if tid == 0 {
		return nil
	}
	w.rowDirectEnc.init(w.rowMetaSnapshot, w.rowCompiled, tid, w.opts.BatchSize, w.opts.TargetBatchBytes)
	for i, row := range w.rows {
		if _, err := w.rowDirectEnc.appendRow(w.ids[i], row); err != nil {
			return err
		}
	}
	w.rowDirectBytes += w.batchBytes
	w.batchBytes = 0
	w.heldDirectBudgetBytes += w.heldBudgetBytes
	w.heldBudgetBytes = 0
	w.ids = nil
	w.rows = nil
	return nil
}

func (w *ingestWorkerState) flushDirectTD1D(ctx context.Context) error {
	if w.rowDirectEnc.len() == 0 {
		return nil
	}
	directBytes := w.rowDirectBytes
	w.rowDirectBytes = 0
	budgetBytes := w.heldDirectBudgetBytes
	w.heldDirectBudgetBytes = 0
	prebuilt, err := w.rowDirectEnc.finish()
	if err != nil {
		w.budget.release(budgetBytes)
		return err
	}
	if prebuilt == nil || len(prebuilt.ids) == 0 {
		w.budget.release(budgetBytes)
		return nil
	}
	ingestRowSchemaTestPrebuiltBatches.Add(1)
	ingestRowSchemaTestPrebuiltRows.Add(int64(len(prebuilt.ids)))
	return w.sendBatch(ctx, ingestCommitBatch{
		kind:        ingestBatchPrebuiltRowSchema,
		prebuiltRow: prebuilt,
		bytes:       directBytes,
		budgetBytes: budgetBytes,
	})
}

func (w *ingestWorkerState) appendRowDirectTD1D(ctx context.Context, id []byte, row []RowValue, approxBytes int64) error {
	tid := w.col.rowTemplateID.Load()
	if tid == 0 {
		return w.appendRow(ctx, id, row, approxBytes)
	}
	delta := int64(len(id)) + approxBytes
	needFlush := false
	if w.budget != nil && delta > 0 {
		if w.rowDirectEnc.len() == 0 {
			if err := w.budget.acquire(ctx, delta); err != nil {
				return err
			}
			w.heldDirectBudgetBytes += delta
		} else if w.budget.tryAcquire(delta) {
			w.heldDirectBudgetBytes += delta
		} else {
			needFlush = true
		}
	}
	w.rowDirectEnc.init(w.rowMetaSnapshot, w.rowCompiled, tid, w.opts.BatchSize, w.opts.TargetBatchBytes)
	if _, err := w.rowDirectEnc.appendRow(id, row); err != nil {
		return err
	}
	w.rowDirectBytes += delta
	if needFlush || w.rowDirectEnc.len() >= w.opts.BatchSize || w.rowDirectBytes >= w.opts.TargetBatchBytes {
		return w.flushDirectTD1D(ctx)
	}
	return nil
}

func (w *ingestWorkerState) appendRow(ctx context.Context, id []byte, row []RowValue, approxBytes int64) error {
	if w.canStreamPrebuiltRowSchema() {
		if len(w.rows) > 0 {
			if err := w.promoteBufferedRowsToDirectTD1D(); err != nil {
				return err
			}
		}
		return w.appendRowDirectTD1D(ctx, id, row, approxBytes)
	}
	if w.rowDirectEnc.len() > 0 {
		if err := w.flushDirectTD1D(ctx); err != nil {
			return err
		}
	}
	if len(row) > 0 && len(w.rowScratch) > 0 && &row[0] == &w.rowScratch[0] {
		cp := make([]RowValue, len(row))
		copy(cp, row)
		row = cp
	}
	delta := int64(len(id)) + approxBytes
	needFlush := false
	if w.budget != nil && delta > 0 {
		if len(w.rows) == 0 {
			if err := w.budget.acquire(ctx, delta); err != nil {
				return err
			}
			w.heldBudgetBytes += delta
		} else if w.budget.tryAcquire(delta) {
			w.heldBudgetBytes += delta
		} else {
			needFlush = true
		}
	}
	w.ids = append(w.ids, id)
	w.rows = append(w.rows, row)
	w.batchBytes += delta
	if needFlush || len(w.rows) >= w.opts.BatchSize || w.batchBytes >= w.opts.TargetBatchBytes {
		return w.flush(ctx)
	}
	if w.canPrebuildRowSchema &&
		w.rowPrebuildIneligible != nil && !w.rowPrebuildIneligible.Load() &&
		len(w.rows) == ingestRowSchemaBootstrapRows &&
		w.col.rowTemplateID.Load() == 0 &&
		w.rowBootstrapClaimed.CompareAndSwap(false, true) {
		return w.flushRowSchemaBootstrap(ctx)
	}
	return nil
}

func (w *ingestWorkerState) flushRowSchemaBootstrap(ctx context.Context) error {
	if len(w.rows) == 0 {
		if w.signalRowBootstrapDone != nil {
			w.signalRowBootstrapDone()
		}
		return nil
	}
	budgetBytes := w.heldBudgetBytes
	w.heldBudgetBytes = 0
	b := ingestCommitBatch{
		kind:                 ingestBatchRowSchema,
		ids:                  w.ids,
		rows:                 w.rows,
		bootstrapRowTemplate: true,
		bytes:                w.batchBytes,
		budgetBytes:          budgetBytes,
	}
	w.ids = nil
	w.rows = nil
	w.idArena = nil
	w.batchBytes = 0
	if err := w.sendBatch(ctx, b); err != nil {
		if w.signalRowBootstrapDone != nil {
			w.signalRowBootstrapDone()
		}
		return err
	}
	return nil
}

func (w *ingestWorkerState) sendBatch(ctx context.Context, b ingestCommitBatch) error {
	select {
	case w.commitCh <- b:
		return nil
	case <-ctx.Done():
		if b.prepared != nil {
			b.prepared.Abandon()
		}
		if b.prebuilt != nil {
			b.prebuilt.release()
		}
		w.budget.release(b.budgetBytes)
		return ctx.Err()
	}
}

func (w *ingestWorkerState) flush(ctx context.Context) error {
	if w.schema != nil {
		if w.rowDirectEnc.len() > 0 {
			if err := w.flushDirectTD1D(ctx); err != nil {
				return err
			}
		}
		if len(w.rows) == 0 {
			return nil
		}
		ids := w.ids
		rows := w.rows
		batchBytes := w.batchBytes
		budgetBytes := w.heldBudgetBytes
		w.ids = nil
		w.rows = nil
		w.batchBytes = 0
		w.heldBudgetBytes = 0
		budgetTransferred := false
		defer func() {
			if !budgetTransferred && budgetBytes > 0 {
				w.budget.release(budgetBytes)
			}
		}()

		if w.canPrebuildRowSchema &&
			w.rowCompiled != nil &&
			w.rowPrebuildIneligible != nil && !w.rowPrebuildIneligible.Load() {
			tid := w.col.rowTemplateID.Load()
			if tid == 0 {
				if w.rowBootstrapClaimed != nil && w.rowBootstrapClaimed.CompareAndSwap(false, true) {
					b := ingestCommitBatch{
						kind:                 ingestBatchRowSchema,
						ids:                  ids,
						rows:                 rows,
						bootstrapRowTemplate: true,
						bytes:                batchBytes,
						budgetBytes:          budgetBytes,
					}
					budgetTransferred = true
					if err := w.sendBatch(ctx, b); err != nil {
						if w.signalRowBootstrapDone != nil {
							w.signalRowBootstrapDone()
						}
						return err
					}
					return nil
				}
				if w.rowTemplateReady != nil {
					select {
					case <-w.rowTemplateReady:
					case <-ctx.Done():
						return ctx.Err()
					}
					tid = w.col.rowTemplateID.Load()
				}
			}
			if tid != 0 && !w.rowPrebuildIneligible.Load() {
				prebuilt, err := w.col.preparePrebuiltRowSchemaBatch(w.rowMetaSnapshot, w.rowCompiled, tid, ids, rows)
				if err != nil {
					if errors.Is(err, ErrPreparedInsertIneligible) {
						w.rowPrebuildIneligible.Store(true)
					} else {
						return err
					}
				} else if prebuilt != nil {
					ingestRowSchemaTestPrebuiltBatches.Add(1)
					ingestRowSchemaTestPrebuiltRows.Add(int64(len(prebuilt.ids)))
					budgetTransferred = true
					return w.sendBatch(ctx, ingestCommitBatch{
						kind:        ingestBatchPrebuiltRowSchema,
						prebuiltRow: prebuilt,
						bytes:       batchBytes,
						budgetBytes: budgetBytes,
					})
				}
			}
		}

		budgetTransferred = true
		return w.sendBatch(ctx, ingestCommitBatch{
			kind:        ingestBatchRowSchema,
			ids:         ids,
			rows:        rows,
			bytes:       batchBytes,
			budgetBytes: budgetBytes,
		})
	}

	if w.pendingDocCount() == 0 {
		return nil
	}
	ids := w.ids
	docs := w.docs
	batchBytes := w.batchBytes
	budgetBytes := w.heldBudgetBytes
	trustedJSON := w.batchTrustedJSON
	hasDeclared := w.batchHasDeclared
	allDeclared := w.batchAllDeclared
	omittedDocs := w.batchOmittedDocs
	declaredSchema := w.batchDeclaredSchema
	declaredCfg := w.batchDeclaredCfg
	declaredRows := w.batchDeclaredRows
	declaredSlabs := w.batchDeclaredSlabs
	compactBucket := w.batchCompactBucket
	compactPresorted := w.batchCompactPresorted
	w.ids = nil
	w.docs = nil
	w.idArena = nil
	w.docArena = nil
	w.batchBytes = 0
	w.heldBudgetBytes = 0
	w.resetDocBatchMode()
	w.batchDeclaredRows = nil
	w.batchDeclaredSlabs = nil
	w.batchDeclaredSlabCur = nil
	w.batchDeclaredSlabOff = 0
	w.batchCompactBucket = nil
	w.batchCompactPresorted = false
	if w.declaredInterner != nil {
		w.declaredInterner.release()
		w.declaredInterner = nil
	}

	slabsOwnedByPrebuilt := false
	compactBucketOwnedByPrebuilt := false
	budgetTransferred := false
	defer func() {
		if !compactBucketOwnedByPrebuilt && compactBucket != nil {
			w.compactBucketPool.release(compactBucket)
		}
		if !slabsOwnedByPrebuilt && len(declaredSlabs) > 0 {
			releaseColumnDeclaredValueSlabs(declaredSlabs)
		}
		if !budgetTransferred && budgetBytes > 0 {
			w.budget.release(budgetBytes)
		}
	}()

	ensureDocsMaterialized := func() error {
		if !omittedDocs {
			return nil
		}
		if compactBucket != nil {
			order, ordErr := compactBucketDuplicateCheckAndOrder(compactBucket, compactPresorted)
			if ordErr != nil {
				return ordErr
			}
			recIDs, recDocs, recErr := reconstructIngestDocumentsFromCompactBucket(declaredCfg, compactBucket, order)
			if recErr != nil {
				return recErr
			}
			var totalBytes int64
			for i := range recIDs {
				totalBytes += int64(len(recIDs[i]) + len(recDocs[i]))
			}
			ids = recIDs
			docs = recDocs
			batchBytes = totalBytes
			w.compactBucketPool.release(compactBucket)
			compactBucket = nil
			omittedDocs = false
			return nil
		}
		if len(declaredRows) != len(ids) {
			return errors.New("collections: ingest worker missing declared rows for omitted documents")
		}
		docs = make([][]byte, len(ids))
		var arena []byte
		var totalBytes int64
		for i := range ids {
			var doc []byte
			var err error
			arena, doc, err = reconstructColumnJSONDocumentProjectedInto(arena, declaredCfg, nil, declaredRows[i].Values, nil, nil)
			if err != nil {
				return err
			}
			docs[i] = doc
			totalBytes += int64(len(ids[i]) + len(doc))
		}
		batchBytes = totalBytes
		omittedDocs = false
		return nil
	}

	if w.docFormat == DocumentFormatTemplateV1 {
		if err := ensureDocsMaterialized(); err != nil {
			return err
		}
		rlsEnabled := w.col.RLSEnabled()
		var enc *TemplateV1Encoder
		if !rlsEnabled {
			enc = &TemplateV1Encoder{}
		}
		encodedDocs := make([][]byte, 0, len(docs))
		validIDs := make([][]byte, 0, len(ids))
		for i, rawJSON := range docs {
			var (
				encoded []byte
				err     error
			)
			if rlsEnabled {
				// Use self-contained TD1I encoding when RLS is enabled so
				// materializeRLSDoc can inspect each record independently
				// without bare TD1H template references.
				encoded, err = EncodeTemplateV1DocumentJSON(rawJSON)
			} else {
				encoded, err = enc.EncodeDocumentJSON(rawJSON)
			}
			if err != nil {
				if w.opts.OnError == IngestFilesOnErrorIgnore {
					w.rowsSkipped.Add(1)
					continue
				}
				return fmt.Errorf("collections: encode template-v1 document: %w", err)
			}
			encodedDocs = append(encodedDocs, encoded)
			validIDs = append(validIDs, ids[i])
		}
		if len(encodedDocs) == 0 {
			return nil
		}
		budgetTransferred = true
		return w.sendBatch(ctx, ingestCommitBatch{
			kind:        ingestBatchTemplateV1,
			ids:         validIDs,
			docs:        encodedDocs,
			templateEnc: enc,
			bytes:       batchBytes,
			budgetBytes: budgetBytes,
		})
	}

	if w.canPrebuildColumn && !w.preparedIneligible.Load() {
		var prebuildOpts ingestColumnPrebuildOptions
		prebuildOpts.trustedValidJSON = trustedJSON
		if hasDeclared {
			prebuildOpts.allProjectedDeclared = allDeclared
			prebuildOpts.omittedDocuments = omittedDocs
			prebuildOpts.bulkAtomicCommit = w.canBulkAtomicCommit
			prebuildOpts.declaredSchemaHash = declaredSchema
			if compactBucket != nil {
				prebuildOpts.compactBucket = compactBucket
				prebuildOpts.compactPresorted = compactPresorted
				prebuildOpts.compactScratch = &w.compactBatchScratch
			} else {
				prebuildOpts.declaredRows = declaredRows
				prebuildOpts.declaredValueSlabs = declaredSlabs
			}
		}
		prebuilt, err := w.col.prepareIngestColumnBatchWithOptions(ids, docs, w.prebuildInnerWorkers, prebuildOpts)
		if err == nil {
			if hasDeclared && compactBucket == nil {
				slabsOwnedByPrebuilt = true
			}
			if compactBucket != nil && prebuilt != nil && prebuilt.compactBucket == compactBucket {
				prebuilt.compactBucketPool = w.compactBucketPool
				compactBucketOwnedByPrebuilt = true
			}
			budgetTransferred = true
			return w.sendBatch(ctx, ingestCommitBatch{
				kind:        ingestBatchPrebuiltColumn,
				prebuilt:    prebuilt,
				bytes:       batchBytes,
				budgetBytes: budgetBytes,
			})
		}
		if !errors.Is(err, ErrPreparedInsertIneligible) && w.opts.OnError == IngestFilesOnErrorIgnore && !trustedJSON {
			// Deferred JSON validation fallback: filter out malformed JSON rows
			// in this batch and retry prebuilding the valid subset.
			validIDs := make([][]byte, 0, len(ids))
			validDocs := make([][]byte, 0, len(docs))
			var validBytes int64
			skipped := int64(0)
			for i, doc := range docs {
				if len(doc) == 0 || doc[0] != '{' || !json.Valid(doc) {
					skipped++
					continue
				}
				validIDs = append(validIDs, ids[i])
				validDocs = append(validDocs, doc)
				validBytes += int64(len(ids[i]) + len(doc))
			}
			if skipped > 0 {
				w.rowsSkipped.Add(skipped)
				if len(validDocs) == 0 {
					return nil
				}
				prebuilt, err = w.col.prepareIngestColumnBatch(validIDs, validDocs, w.prebuildInnerWorkers)
				if err == nil {
					budgetTransferred = true
					return w.sendBatch(ctx, ingestCommitBatch{
						kind:        ingestBatchPrebuiltColumn,
						prebuilt:    prebuilt,
						bytes:       validBytes,
						budgetBytes: budgetBytes,
					})
				}
				ids, docs, batchBytes = validIDs, validDocs, validBytes
			}
		}
		if errors.Is(err, ErrColumnDeclaredValueUnsupported) && w.opts.OnError == IngestFilesOnErrorIgnore {
			if matErr := ensureDocsMaterialized(); matErr != nil {
				return matErr
			}
			coercedIDs, coercedDocs, coercedBytes, coercionSkipped := filterIngestJSONDocsDeclaredCoercion(w.col, ids, docs, !trustedJSON)
			if coercionSkipped > 0 {
				w.rowsSkipped.Add(coercionSkipped)
				if len(coercedDocs) == 0 {
					return nil
				}
				prebuilt, err = w.col.prepareIngestColumnBatch(coercedIDs, coercedDocs, w.prebuildInnerWorkers)
				if err == nil {
					budgetTransferred = true
					return w.sendBatch(ctx, ingestCommitBatch{
						kind:        ingestBatchPrebuiltColumn,
						prebuilt:    prebuilt,
						bytes:       coercedBytes,
						budgetBytes: budgetBytes,
					})
				}
				ids, docs, batchBytes = coercedIDs, coercedDocs, coercedBytes
			}
			if errors.Is(err, ErrColumnDeclaredValueUnsupported) && len(docs) > 0 {
				probeIDs := make([][]byte, 0, len(ids))
				probeDocs := make([][]byte, 0, len(docs))
				var probeBytes int64
				var probeSkipped int64
				for i := range docs {
					pb1, err1 := w.col.prepareIngestColumnBatch(ids[i:i+1], docs[i:i+1], 1)
					if pb1 != nil {
						pb1.release()
					}
					if err1 != nil && errors.Is(err1, ErrColumnDeclaredValueUnsupported) {
						probeSkipped++
						continue
					}
					probeIDs = append(probeIDs, ids[i])
					probeDocs = append(probeDocs, docs[i])
					probeBytes += int64(len(ids[i]) + len(docs[i]))
				}
				if probeSkipped > 0 {
					w.rowsSkipped.Add(probeSkipped)
					if len(probeDocs) == 0 {
						return nil
					}
					prebuilt, err = w.col.prepareIngestColumnBatch(probeIDs, probeDocs, w.prebuildInnerWorkers)
					if err == nil {
						budgetTransferred = true
						return w.sendBatch(ctx, ingestCommitBatch{
							kind:        ingestBatchPrebuiltColumn,
							prebuilt:    prebuilt,
							bytes:       probeBytes,
							budgetBytes: budgetBytes,
						})
					}
					ids, docs, batchBytes = probeIDs, probeDocs, probeBytes
				}
			}
		}
		if errors.Is(err, ErrPreparedInsertIneligible) {
			w.preparedIneligible.Store(true)
			if matErr := ensureDocsMaterialized(); matErr != nil {
				return matErr
			}
			if trustedJSON {
				budgetTransferred = true
				return w.sendBatch(ctx, ingestCommitBatch{
					kind:        ingestBatchRawDoc,
					ids:         ids,
					docs:        docs,
					bytes:       batchBytes,
					budgetBytes: budgetBytes,
				})
			}
			// Validate any rows that bypassed upfront json.Valid before falling back.
			validIDs := make([][]byte, 0, len(ids))
			validDocs := make([][]byte, 0, len(docs))
			var validBytes int64
			for i, doc := range docs {
				if len(doc) == 0 || doc[0] != '{' || !json.Valid(doc) {
					if w.opts.OnError == IngestFilesOnErrorIgnore {
						w.rowsSkipped.Add(1)
						continue
					}
					return fmt.Errorf("collections: invalid JSON object in fallback batch")
				}
				validIDs = append(validIDs, ids[i])
				validDocs = append(validDocs, doc)
				validBytes += int64(len(ids[i]) + len(doc))
			}
			if len(validDocs) == 0 {
				return nil
			}
			budgetTransferred = true
			return w.sendBatch(ctx, ingestCommitBatch{
				kind:        ingestBatchRawDoc,
				ids:         validIDs,
				docs:        validDocs,
				bytes:       validBytes,
				budgetBytes: budgetBytes,
			})
		}
		return err
	}

	if err := ensureDocsMaterialized(); err != nil {
		return err
	}

	if w.canTryPrepared && !w.preparedIneligible.Load() && len(ids) <= preparedInsertMaxRows {
		// Trim unused outer slice slots to satisfy PrepareInsertBatchOwned ownership contract.
		exactIDs := make([][]byte, len(ids))
		copy(exactIDs, ids)
		exactDocs := make([][]byte, len(docs))
		copy(exactDocs, docs)

		prepared, err := w.col.PrepareInsertBatchOwned(exactIDs, exactDocs, w.opts.PreparedMaxOwnedBytes)
		if err != nil && w.opts.OnError == IngestFilesOnErrorIgnore &&
			errors.Is(err, ErrColumnDeclaredValueUnsupported) &&
			w.docFormat != DocumentFormatBSON && w.docFormat != DocumentFormatTemplateV1 {
			coercedIDs, coercedDocs, coercedBytes, coercionSkipped := filterIngestJSONDocsDeclaredCoercion(w.col, exactIDs, exactDocs, !trustedJSON)
			if coercionSkipped > 0 {
				w.rowsSkipped.Add(coercionSkipped)
				if len(coercedDocs) == 0 {
					return nil
				}
				exactIDs = make([][]byte, len(coercedIDs))
				copy(exactIDs, coercedIDs)
				exactDocs = make([][]byte, len(coercedDocs))
				copy(exactDocs, coercedDocs)
				batchBytes = coercedBytes
				prepared, err = w.col.PrepareInsertBatchOwned(exactIDs, exactDocs, w.opts.PreparedMaxOwnedBytes)
			}
		}
		if err == nil {
			budgetTransferred = true
			return w.sendBatch(ctx, ingestCommitBatch{
				kind:        ingestBatchPrepared,
				prepared:    prepared,
				bytes:       batchBytes,
				budgetBytes: budgetBytes,
			})
		}
		if errors.Is(err, ErrPreparedInsertIneligible) {
			w.preparedIneligible.Store(true)
			budgetTransferred = true
			return w.sendBatch(ctx, ingestCommitBatch{
				kind:        ingestBatchRawDoc,
				ids:         exactIDs,
				docs:        exactDocs,
				bytes:       batchBytes,
				budgetBytes: budgetBytes,
			})
		}
		if errors.Is(err, ErrPreparedInsertResourceLimit) {
			budgetTransferred = true
			return w.sendBatch(ctx, ingestCommitBatch{
				kind:        ingestBatchRawDoc,
				ids:         exactIDs,
				docs:        exactDocs,
				bytes:       batchBytes,
				budgetBytes: budgetBytes,
			})
		}
		return err
	}

	budgetTransferred = true
	return w.sendBatch(ctx, ingestCommitBatch{
		kind:        ingestBatchRawDoc,
		ids:         ids,
		docs:        docs,
		bytes:       batchBytes,
		budgetBytes: budgetBytes,
	})
}

func filterIngestJSONDocsDeclaredCoercion(
	col *Collection,
	ids, docs [][]byte,
	checkSyntax bool,
) (validIDs, validDocs [][]byte, validBytes int64, skipped int64) {
	if col == nil || len(docs) == 0 {
		return ids, docs, 0, 0
	}
	meta := col.currentMeta()
	cfg := meta.Options.ColumnStore
	var hasDeclared bool
	var declCfg ColumnStoreConfig
	if cfg != nil && cfg.Enabled && len(cfg.Columns) > 0 {
		hasDeclared = true
		declCfg = *cfg
	}
	validIDs = make([][]byte, 0, len(ids))
	validDocs = make([][]byte, 0, len(docs))
	var scratchValues []columnDeclaredValue
	if hasDeclared {
		scratchValues = make([]columnDeclaredValue, len(declCfg.Columns))
	}
	for i, doc := range docs {
		if len(doc) == 0 || doc[0] != '{' || (checkSyntax && !json.Valid(doc)) {
			skipped++
			continue
		}
		if hasDeclared {
			if _, err := extractColumnDeclaredRowFromJSONExact(declCfg, i, ids[i], doc, scratchValues); err != nil {
				skipped++
				continue
			}
		}
		validIDs = append(validIDs, ids[i])
		validDocs = append(validDocs, doc)
		validBytes += int64(len(ids[i]) + len(doc))
	}
	return validIDs, validDocs, validBytes, skipped
}

func (w *ingestWorkerState) processFile(ctx context.Context, path string) (int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, fmt.Errorf("collections: open %q: %w", path, err)
	}
	defer func() { _ = f.Close() }()

	cr := &ingestCountingReader{r: f}
	var reader io.Reader = cr

	format, isGzip := detectIngestFileFormat(path, w.opts.Format)
	if isGzip {
		gz, gzErr := gzip.NewReader(cr)
		if gzErr != nil {
			return cr.n, fmt.Errorf("collections: open gzip %q: %w", path, gzErr)
		}
		defer func() { _ = gz.Close() }()
		reader = gz
	}

	br := bufio.NewReaderSize(reader, defaultIngestFilesReadBufBytes)
	switch format {
	case IngestFilesFormatTSV:
		err = w.processTSVStream(ctx, path, br)
	default:
		err = w.processJSONStream(ctx, path, br)
	}
	return cr.n, err
}

func feedIngestLineFileChunks(
	ctx context.Context,
	path string,
	meta CollectionMeta,
	schema *RowSchema,
	opts IngestFilesOptions,
	workCh chan<- ingestWorkItem,
	bytesRead *atomic.Int64,
	filesProcessed *atomic.Int64,
	recordErr func(error),
) {
	f, err := os.Open(path)
	if err != nil {
		recordErr(fmt.Errorf("collections: open %q: %w", path, err))
		return
	}
	defer func() { _ = f.Close() }()

	cr := &ingestCountingReader{r: f}
	defer func() {
		bytesRead.Add(cr.n)
	}()
	var reader io.Reader = cr
	format, isGzip := detectIngestFileFormat(path, opts.Format)
	if isGzip {
		gz, gzErr := gzip.NewReader(cr)
		if gzErr != nil {
			recordErr(fmt.Errorf("collections: open gzip %q: %w", path, gzErr))
			return
		}
		defer func() { _ = gz.Close() }()
		reader = gz
	}

	br := bufio.NewReaderSize(reader, defaultIngestFilesReadBufBytes)
	fs := &ingestLineFileState{
		path:   path,
		format: format,
	}
	fs.remaining.Store(1)

	var lineNum int64
	if format == IngestFilesFormatTSV {
		headerDone := false
		if schema == nil && len(opts.TSVColumns) > 0 {
			fs.docCols = opts.TSVColumns
			headerDone = !opts.TSVHasHeader
		} else if schema != nil {
			headerDone = !opts.TSVHasHeader
		}
		var hdrBuf []byte
		var fields []ingestTSVField
		for !headerDone {
			if ctx.Err() != nil {
				fs.hadErr.Store(true)
				return
			}
			rawLine, eof, readErr := readIngestLine(br, hdrBuf[:0], opts.MaxLineBytes)
			if readErr != nil {
				fs.hadErr.Store(true)
				recordErr(fmt.Errorf("collections: read %q line %d: %w", path, lineNum+1, readErr))
				return
			}
			hdrBuf = rawLine
			if len(rawLine) == 0 && eof {
				if fs.remaining.Add(-1) == 0 && !fs.hadErr.Load() {
					filesProcessed.Add(1)
				}
				return
			}
			lineNum++
			line := trimIngestLineEnding(rawLine)
			if len(line) == 0 {
				if eof {
					if fs.remaining.Add(-1) == 0 && !fs.hadErr.Load() {
						filesProcessed.Add(1)
					}
					return
				}
				continue
			}
			fields = splitIngestTSVLineBounded(fields[:0], line, 0)
			headerDone = true
			if schema == nil && len(fs.docCols) == 0 {
				docCols := make([]string, len(fields))
				for i, fld := range fields {
					name := strings.TrimSpace(string(fld.data))
					if name == "" {
						fs.hadErr.Store(true)
						recordErr(fmt.Errorf("collections: %s:%d: empty TSV header column at index %d", path, lineNum, i))
						return
					}
					docCols[i] = name
				}
				fs.docCols = docCols
			}
			if eof {
				if fs.remaining.Add(-1) == 0 && !fs.hadErr.Load() {
					filesProcessed.Add(1)
				}
				return
			}
		}
		if schema == nil && len(fs.docCols) > 0 {
			fs.tsvPlan = buildIngestTSVPlan(fs.docCols, meta)
		}
	}

	chunkSize := int(ingestLineChunkBytesOverride.Load())
	if chunkSize <= 0 {
		chunkSize = defaultIngestLineChunkBytes
	}

	var carry []byte
	eof := false
	for {
		if ctx.Err() != nil {
			fs.hadErr.Store(true)
			return
		}
		needCap := chunkSize
		if len(carry)+1 > needCap {
			needCap = len(carry) + chunkSize
		}
		buf := acquireIngestLineChunkBuf(needCap)
		filled := 0
		if len(carry) > 0 {
			copy(buf, carry)
			filled = len(carry)
			carry = carry[:0]
		}
		for !eof && filled < chunkSize {
			n, rerr := br.Read(buf[filled:chunkSize])
			if n > 0 {
				filled += n
			}
			if rerr != nil {
				if errors.Is(rerr, io.EOF) {
					eof = true
					break
				}
				releaseIngestLineChunkBuf(buf, chunkSize)
				fs.hadErr.Store(true)
				recordErr(fmt.Errorf("collections: read %q line %d: %w", path, lineNum+1, rerr))
				return
			}
		}

		lastNL := bytes.LastIndexByte(buf[:filled], '\n')
		for lastNL < 0 && !eof {
			if filled > opts.MaxLineBytes {
				releaseIngestLineChunkBuf(buf, chunkSize)
				fs.hadErr.Store(true)
				recordErr(fmt.Errorf("collections: read %q line %d: line exceeds max length (%d bytes)", path, lineNum+1, opts.MaxLineBytes))
				return
			}
			if filled == len(buf) {
				nextCap := len(buf) * 2
				maxCap := opts.MaxLineBytes + 1
				if nextCap > maxCap {
					nextCap = maxCap
				}
				if nextCap <= len(buf) {
					nextCap = len(buf) + 1
				}
				grown := make([]byte, nextCap)
				copy(grown, buf[:filled])
				releaseIngestLineChunkBuf(buf, chunkSize)
				buf = grown
			}
			prev := filled
			n, rerr := br.Read(buf[filled:])
			if n > 0 {
				filled += n
				if rel := bytes.LastIndexByte(buf[prev:filled], '\n'); rel >= 0 {
					lastNL = prev + rel
				}
			}
			if rerr != nil {
				if errors.Is(rerr, io.EOF) {
					eof = true
					break
				}
				releaseIngestLineChunkBuf(buf, chunkSize)
				fs.hadErr.Store(true)
				recordErr(fmt.Errorf("collections: read %q line %d: %w", path, lineNum+1, rerr))
				return
			}
		}

		if lastNL >= 0 {
			chunkData := buf[:lastNL+1]
			tail := buf[lastNL+1 : filled]
			nLines := int64(bytes.Count(chunkData, []byte{'\n'}))
			if len(tail) > opts.MaxLineBytes {
				releaseIngestLineChunkBuf(buf, chunkSize)
				fs.hadErr.Store(true)
				recordErr(fmt.Errorf("collections: read %q line %d: line exceeds max length (%d bytes)", path, lineNum+nLines+1, opts.MaxLineBytes))
				return
			}
			if len(tail) > 0 {
				ingestLineTestCarrySplits.Add(1)
			}
			carry = append(carry[:0], tail...)
			chunkStartLine := lineNum + 1
			lineNum += nLines

			ingestLineTestChunksDispatched.Add(1)
			fs.remaining.Add(1)
			item := ingestWorkItem{
				lineChunk: &ingestLineChunk{
					file:      fs,
					buf:       buf,
					data:      chunkData,
					startLine: chunkStartLine,
					targetCap: chunkSize,
				},
			}
			select {
			case workCh <- item:
			case <-ctx.Done():
				fs.hadErr.Store(true)
				fs.remaining.Add(-1)
				releaseIngestLineChunkBuf(buf, chunkSize)
				return
			}
			if eof && len(carry) == 0 {
				break
			}
			continue
		}

		// No newline found and reached EOF.
		if filled == 0 {
			releaseIngestLineChunkBuf(buf, chunkSize)
			break
		}
		if filled > opts.MaxLineBytes {
			releaseIngestLineChunkBuf(buf, chunkSize)
			fs.hadErr.Store(true)
			recordErr(fmt.Errorf("collections: read %q line %d: line exceeds max length (%d bytes)", path, lineNum+1, opts.MaxLineBytes))
			return
		}
		chunkStartLine := lineNum + 1
		lineNum++
		ingestLineTestChunksDispatched.Add(1)
		fs.remaining.Add(1)
		item := ingestWorkItem{
			lineChunk: &ingestLineChunk{
				file:      fs,
				buf:       buf,
				data:      buf[:filled],
				startLine: chunkStartLine,
				targetCap: chunkSize,
			},
		}
		select {
		case workCh <- item:
		case <-ctx.Done():
			fs.hadErr.Store(true)
			fs.remaining.Add(-1)
			releaseIngestLineChunkBuf(buf, chunkSize)
			return
		}
		break
	}

	if fs.remaining.Add(-1) == 0 && !fs.hadErr.Load() {
		filesProcessed.Add(1)
	}
}

func (w *ingestWorkerState) processLineChunk(ctx context.Context, chunk *ingestLineChunk) error {
	if chunk.file.format == IngestFilesFormatTSV {
		return w.processTSVChunk(ctx, chunk)
	}
	return w.processJSONChunk(ctx, chunk)
}

func (w *ingestWorkerState) processJSONChunk(ctx context.Context, chunk *ingestLineChunk) error {
	path := chunk.file.path
	rem := chunk.data
	lineNum := chunk.startLine
	for len(rem) > 0 {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var rawLine []byte
		if nl := bytes.IndexByte(rem, '\n'); nl >= 0 {
			rawLine = rem[:nl+1]
			rem = rem[nl+1:]
		} else {
			rawLine = rem
			rem = nil
		}
		if len(rawLine) > w.opts.MaxLineBytes {
			return fmt.Errorf("collections: read %q line %d: line exceeds max length (%d bytes)", path, lineNum, w.opts.MaxLineBytes)
		}
		if err := w.processJSONLine(ctx, path, lineNum, rawLine); err != nil {
			return err
		}
		lineNum++
	}
	return nil
}

func (w *ingestWorkerState) processJSONLine(ctx context.Context, path string, lineNum int64, rawLine []byte) error {
	line := bytes.TrimSpace(rawLine)
	if len(line) == 0 {
		return nil
	}
	deferJSONValid := w.schema == nil && w.canPrebuildColumn && !w.preparedIneligible.Load()
	var invalidObj bool
	if deferJSONValid {
		invalidObj = line[0] != '{' || line[len(line)-1] != '}'
	} else {
		invalidObj = line[0] != '{' || !json.Valid(line)
	}
	if invalidObj {
		if w.opts.OnError == IngestFilesOnErrorIgnore {
			w.rowsSkipped.Add(1)
			return nil
		}
		return fmt.Errorf("collections: %s:%d: invalid JSON object", path, lineNum)
	}

	if w.schema != nil {
		id, row, parseErr := w.parseJSONRowSchema(line)
		if parseErr != nil {
			if w.opts.OnError == IngestFilesOnErrorIgnore {
				w.rowsSkipped.Add(1)
				return nil
			}
			return fmt.Errorf("collections: %s:%d: %w", path, lineNum, parseErr)
		}
		return w.appendRow(ctx, id, row, int64(len(line)))
	}

	var id []byte
	if bytes.Contains(line, ingestFilesIDNeedle) || bytes.Contains(line, ingestFilesUnicodeEscapeNeedle) {
		explicitID, dupID := extractIngestJSONExplicitID(line)
		if dupID {
			if w.opts.OnError == IngestFilesOnErrorIgnore {
				w.rowsSkipped.Add(1)
				return nil
			}
			return fmt.Errorf("collections: %s:%d: duplicate top-level _id", path, lineNum)
		}
		if len(explicitID) > 0 {
			id = w.cloneIDBytes(explicitID)
		}
	}
	if len(id) == 0 {
		id = w.nextGeneratedID()
	}
	docCopy := w.cloneDocBytes(line)
	return w.appendDoc(ctx, id, docCopy)
}

func (w *ingestWorkerState) processJSONStream(ctx context.Context, path string, br *bufio.Reader) error {
	var lineNum int64
	var lineBuf []byte
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		rawLine, eof, err := readIngestLine(br, lineBuf[:0], w.opts.MaxLineBytes)
		if err != nil {
			return fmt.Errorf("collections: read %q line %d: %w", path, lineNum+1, err)
		}
		lineBuf = rawLine
		if len(rawLine) == 0 && eof {
			return nil
		}
		lineNum++
		if err := w.processJSONLine(ctx, path, lineNum, rawLine); err != nil {
			return err
		}
		if eof {
			return nil
		}
	}
}

type ingestTSVColSpec struct {
	name           string
	jsonKeyPrefix  []byte // `"name":` for col 0, `,"name":` for col > 0
	valType        ColumnStoreValueType
	declaredColIdx int
	isID           bool
}

type ingestTSVPlan struct {
	cols                    []ingestTSVColSpec
	idColIdx                int
	declaredCfg             ColumnStoreConfig
	declaredSchemaHash      uint64
	numDeclaredCols         int
	canDirectDecodeDeclared bool
	canUseCompactBucket     bool
	compactFixedRowBytes    int64
	allProjectedDeclared    bool
	unboundColIndices       []int
	stringColIndices        []int
}

func isIngestDirectScalarColumnType(vt ColumnStoreValueType) bool {
	switch vt {
	case ColumnStoreValueInt8, ColumnStoreValueInt16, ColumnStoreValueInt32, ColumnStoreValueInt64,
		ColumnStoreValueUint8, ColumnStoreValueUint16, ColumnStoreValueUint32, ColumnStoreValueUint64,
		ColumnStoreValueFloat32, ColumnStoreValueDouble, ColumnStoreValueBool, ColumnStoreValueString:
		return true
	default:
		return false
	}
}

func buildIngestTSVPlan(cols []string, meta CollectionMeta) *ingestTSVPlan {
	plan := &ingestTSVPlan{
		cols:     make([]ingestTSVColSpec, len(cols)),
		idColIdx: -1,
	}

	var colTypes map[string]ColumnStoreValueType
	var declaredByPath map[string]int
	var bound []bool
	cfg := meta.Options.ColumnStore
	allScalarDirect := cfg != nil && cfg.Enabled && len(cfg.Columns) > 0
	if cfg != nil && len(cfg.Columns) > 0 {
		colTypes = make(map[string]ColumnStoreValueType, len(cfg.Columns))
		declaredByPath = make(map[string]int, len(cfg.Columns))
		bound = make([]bool, len(cfg.Columns))
		for idx, col := range cfg.Columns {
			srcPath := col.Path
			if srcPath == "" {
				srcPath = col.Name
			}
			if srcPath != "" {
				colTypes[srcPath] = col.ValueType
			}
			if !allScalarDirect {
				continue
			}
			if srcPath == "" || strings.Contains(srcPath, ".") || !isIngestDirectScalarColumnType(col.ValueType) {
				allScalarDirect = false
				continue
			}
			if _, dup := declaredByPath[srcPath]; dup {
				allScalarDirect = false
				continue
			}
			declaredByPath[srcPath] = idx
		}
	}

	seenTSVCols := make(map[string]struct{}, len(cols))
	hasDupTSV := false
	hasInvalidUTF8Header := false
	var stringColIndices []int
	allDecl := allScalarDirect && len(cols) > 0
	for i, name := range cols {
		if !utf8.ValidString(name) {
			hasInvalidUTF8Header = true
		}
		if _, dup := seenTSVCols[name]; dup {
			hasDupTSV = true
		}
		seenTSVCols[name] = struct{}{}

		var prefix []byte
		if i > 0 {
			prefix = append(prefix, ',')
		}
		prefix = appendIngestJSONString(prefix, name)
		prefix = append(prefix, ':')

		spec := ingestTSVColSpec{
			name:           name,
			jsonKeyPrefix:  prefix,
			declaredColIdx: -1,
			isID:           name == "_id",
		}
		if spec.isID {
			plan.idColIdx = i
		}
		if len(colTypes) > 0 {
			spec.valType = colTypes[name]
		}
		if allScalarDirect {
			if dIdx, ok := declaredByPath[name]; ok {
				spec.declaredColIdx = dIdx
				bound[dIdx] = true
				if spec.valType == ColumnStoreValueString {
					stringColIndices = append(stringColIndices, i)
				}
			} else {
				allDecl = false
			}
		}
		if strings.Contains(name, ".") {
			allDecl = false
		}
		plan.cols[i] = spec
	}

	if allScalarDirect && !hasDupTSV && !hasInvalidUTF8Header {
		var unbound []int
		hasUnboundRequired := false
		for dIdx, col := range cfg.Columns {
			if !bound[dIdx] {
				unbound = append(unbound, dIdx)
				if !col.Nullable {
					hasUnboundRequired = true
				}
			}
		}
		if !hasUnboundRequired {
			plan.declaredCfg = *cfg
			plan.declaredSchemaHash = cfg.SchemaHash
			plan.numDeclaredCols = len(cfg.Columns)
			plan.canDirectDecodeDeclared = true
			plan.canUseCompactBucket = canUseCompactIngestColumnBucket(*cfg)
			plan.compactFixedRowBytes = compactBucketColumnFixedRowBytesSum(*cfg)
			plan.allProjectedDeclared = allDecl
			plan.unboundColIndices = unbound
			plan.stringColIndices = stringColIndices
		}
	}
	return plan
}

func (w *ingestWorkerState) tsvColumnPrebuildFlags(plan *ingestTSVPlan) (trustedJSON, useDirectDeclared, allDeclared, omitJSON bool) {
	if w.schema != nil || plan == nil || !w.canPrebuildColumn || w.preparedIneligible.Load() {
		return false, false, false, false
	}
	trustedJSON = true
	if !plan.canDirectDecodeDeclared {
		return true, false, false, false
	}
	useDirectDeclared = true
	allDeclared = plan.allProjectedDeclared
	if allDeclared &&
		(w.col == nil || w.col.manager == nil || !w.col.manager.changeStreamEnabled()) &&
		(w.col == nil || w.col.db == nil || !w.col.db.CommandWALEnabled() || w.canBulkAtomicCommit) {
		omitJSON = true
	}
	return trustedJSON, useDirectDeclared, allDeclared, omitJSON
}

func (w *ingestWorkerState) processTSVChunk(ctx context.Context, chunk *ingestLineChunk) error {
	path := chunk.file.path
	docCols := chunk.file.docCols
	tsvPlan := chunk.file.tsvPlan
	rem := chunk.data
	lineNum := chunk.startLine
	maxFields := 0
	if w.schema != nil {
		maxFields = len(w.rowMapping.tsvToSchemaIdx) + 1
	} else if len(docCols) > 0 {
		maxFields = len(docCols) + 1
	}
	for len(rem) > 0 {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var rawLine []byte
		if nl := bytes.IndexByte(rem, '\n'); nl >= 0 {
			rawLine = rem[:nl+1]
			rem = rem[nl+1:]
		} else {
			rawLine = rem
			rem = nil
		}
		if len(rawLine) > w.opts.MaxLineBytes {
			return fmt.Errorf("collections: read %q line %d: line exceeds max length (%d bytes)", path, lineNum, w.opts.MaxLineBytes)
		}
		line := trimIngestLineEnding(rawLine)
		if err := w.processTSVDataLine(ctx, path, lineNum, line, docCols, tsvPlan, maxFields); err != nil {
			return err
		}
		lineNum++
	}
	return nil
}

func (w *ingestWorkerState) processTSVDataLine(
	ctx context.Context,
	path string,
	lineNum int64,
	line []byte,
	docCols []string,
	tsvPlan *ingestTSVPlan,
	maxFields int,
) error {
	w.tsvUnescapeBuf = w.tsvUnescapeBuf[:0]
	w.tsvFields = splitIngestTSVLineBoundedInto(w.tsvFields[:0], &w.tsvUnescapeBuf, line, maxFields)
	fields := w.tsvFields

	if w.schema != nil {
		id, row, parseErr := w.parseTSVRowSchema(fields)
		if parseErr != nil {
			if w.opts.OnError == IngestFilesOnErrorIgnore {
				w.rowsSkipped.Add(1)
				return nil
			}
			return fmt.Errorf("collections: %s:%d: %w", path, lineNum, parseErr)
		}
		return w.appendRow(ctx, id, row, int64(len(line)))
	}

	if len(fields) != len(docCols) {
		if w.opts.OnError == IngestFilesOnErrorIgnore {
			w.rowsSkipped.Add(1)
			return nil
		}
		return fmt.Errorf("collections: %s:%d: TSV expected %d columns, got %d", path, lineNum, len(docCols), len(fields))
	}

	trustedJSON, useDirectDeclared, allDeclared, omitJSON := w.tsvColumnPrebuildFlags(tsvPlan)
	if useDirectDeclared {
		if omitJSON && w.canBulkAtomicCommit && tsvPlan.canUseCompactBucket {
			if err := w.ensureDocBatchModeWithCompact(
				ctx,
				trustedJSON,
				true,
				allDeclared,
				true,
				true,
				tsvPlan.declaredSchemaHash,
				tsvPlan.declaredCfg,
			); err != nil {
				return err
			}
			parseErr, flushErr := w.appendCompactTSVRow(ctx, tsvPlan, fields)
			if parseErr != nil {
				if w.opts.OnError == IngestFilesOnErrorIgnore {
					w.rowsSkipped.Add(1)
					return nil
				}
				return fmt.Errorf("collections: %s:%d: %w", path, lineNum, parseErr)
			}
			return flushErr
		}
		if err := w.ensureDocBatchMode(
			ctx,
			trustedJSON,
			true,
			allDeclared,
			omitJSON,
			tsvPlan.declaredSchemaHash,
			tsvPlan.declaredCfg,
		); err != nil {
			return err
		}
		numDecl := tsvPlan.numDeclaredCols
		declaredVals := w.allocDeclaredValues(numDecl)
		if omitJSON {
			id, decErr := w.decodeTSVDeclaredOnly(tsvPlan, fields, declaredVals, w.getDeclaredStringInterner())
			if decErr != nil {
				w.discardLastDeclaredValues(numDecl)
				if w.pendingDocCount() == 0 {
					w.resetDocBatchMode()
				}
				if w.opts.OnError == IngestFilesOnErrorIgnore {
					w.rowsSkipped.Add(1)
					return nil
				}
				return fmt.Errorf("collections: %s:%d: %w", path, lineNum, decErr)
			}
			return w.appendParquetDoc(ctx, id, nil, columnDeclaredRow{ID: id, Values: declaredVals}, true, int64(len(id)+len(line)))
		}
		id, docBytes, encErr := w.encodeTSVDocumentAndDeclared(tsvPlan, fields, declaredVals, w.getDeclaredStringInterner())
		if encErr != nil {
			w.discardLastDeclaredValues(numDecl)
			if w.pendingDocCount() == 0 {
				w.resetDocBatchMode()
			}
			if w.opts.OnError == IngestFilesOnErrorIgnore {
				w.rowsSkipped.Add(1)
				return nil
			}
			return fmt.Errorf("collections: %s:%d: %w", path, lineNum, encErr)
		}
		return w.appendParquetDoc(ctx, id, docBytes, columnDeclaredRow{ID: id, Values: declaredVals}, true, int64(len(id)+len(docBytes)))
	}

	if trustedJSON {
		if err := w.ensureDocBatchMode(ctx, true, false, false, false, 0, ColumnStoreConfig{}); err != nil {
			return err
		}
		id, docBytes, encErr := w.encodeTSVDocumentWithPlan(tsvPlan, fields)
		if encErr != nil {
			if w.pendingDocCount() == 0 {
				w.resetDocBatchMode()
			}
			if w.opts.OnError == IngestFilesOnErrorIgnore {
				w.rowsSkipped.Add(1)
				return nil
			}
			return fmt.Errorf("collections: %s:%d: %w", path, lineNum, encErr)
		}
		return w.appendParquetDoc(ctx, id, docBytes, columnDeclaredRow{}, false, int64(len(id)+len(docBytes)))
	}

	var (
		id       []byte
		docBytes []byte
		encErr   error
	)
	if tsvPlan != nil {
		id, docBytes, encErr = w.encodeTSVDocumentWithPlan(tsvPlan, fields)
	} else {
		id, docBytes, encErr = w.encodeTSVDocument(docCols, fields)
	}
	if encErr != nil {
		if w.opts.OnError == IngestFilesOnErrorIgnore {
			w.rowsSkipped.Add(1)
			return nil
		}
		return fmt.Errorf("collections: %s:%d: %w", path, lineNum, encErr)
	}
	return w.appendDoc(ctx, id, docBytes)
}

func (w *ingestWorkerState) processTSVStream(ctx context.Context, path string, br *bufio.Reader) error {
	var (
		lineNum    int64
		lineBuf    []byte
		docCols    []string
		tsvPlan    *ingestTSVPlan
		headerDone bool
		fields     []ingestTSVField
	)
	if w.schema == nil && len(w.opts.TSVColumns) > 0 {
		docCols = w.opts.TSVColumns
		headerDone = !w.opts.TSVHasHeader
		tsvPlan = buildIngestTSVPlan(docCols, w.rowMetaSnapshot)
	} else if w.schema != nil {
		headerDone = !w.opts.TSVHasHeader
	}

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		rawLine, eof, err := readIngestLine(br, lineBuf[:0], w.opts.MaxLineBytes)
		if err != nil {
			return fmt.Errorf("collections: read %q line %d: %w", path, lineNum+1, err)
		}
		lineBuf = rawLine
		if len(rawLine) == 0 && eof {
			return nil
		}
		lineNum++
		line := trimIngestLineEnding(rawLine)
		if !headerDone {
			if len(line) == 0 {
				if eof {
					return nil
				}
				continue
			}
			fields = splitIngestTSVLineBounded(fields[:0], line, 0)
			headerDone = true
			if w.schema == nil && len(docCols) == 0 {
				docCols = make([]string, len(fields))
				for i, f := range fields {
					name := strings.TrimSpace(string(f.data))
					if name == "" {
						return fmt.Errorf("collections: %s:%d: empty TSV header column at index %d", path, lineNum, i)
					}
					docCols[i] = name
				}
				tsvPlan = buildIngestTSVPlan(docCols, w.rowMetaSnapshot)
			}
			if eof {
				return nil
			}
			continue
		}

		maxFields := 0
		if w.schema != nil {
			maxFields = len(w.rowMapping.tsvToSchemaIdx) + 1
		} else if len(docCols) > 0 {
			maxFields = len(docCols) + 1
		}
		if err := w.processTSVDataLine(ctx, path, lineNum, line, docCols, tsvPlan, maxFields); err != nil {
			return err
		}
		if eof {
			return nil
		}
	}
}

func trimASCIIWhitespaceBytes(b []byte) ([]byte, bool) {
	start := 0
	end := len(b)
	for start < end {
		c := b[start]
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\v' || c == '\f' {
			start++
			continue
		}
		if c >= utf8.RuneSelf {
			return b[start:end], false
		}
		break
	}
	for end > start {
		c := b[end-1]
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\v' || c == '\f' {
			end--
			continue
		}
		if c >= utf8.RuneSelf {
			return b[start:end], false
		}
		break
	}
	return b[start:end], true
}

func parseIngestInt64Bytes(raw []byte, bitSize int, trimSpace bool) (int64, error) {
	b := raw
	if trimSpace {
		var asciiOK bool
		b, asciiOK = trimASCIIWhitespaceBytes(raw)
		if !asciiOK {
			return strconv.ParseInt(strings.TrimSpace(string(raw)), 10, bitSize)
		}
	}
	if len(b) == 0 {
		return strconv.ParseInt("", 10, bitSize)
	}
	neg := false
	i := 0
	switch b[0] {
	case '-':
		neg = true
		i = 1
	case '+':
		i = 1
	}
	if i >= len(b) {
		return strconv.ParseInt(string(b), 10, bitSize)
	}
	var maxMag uint64
	switch bitSize {
	case 8:
		if neg {
			maxMag = 128
		} else {
			maxMag = 127
		}
	case 16:
		if neg {
			maxMag = 32768
		} else {
			maxMag = 32767
		}
	case 32:
		if neg {
			maxMag = 1 << 31
		} else {
			maxMag = (1 << 31) - 1
		}
	default:
		if neg {
			maxMag = 1 << 63
		} else {
			maxMag = (1 << 63) - 1
		}
	}
	cutoff := maxMag / 10
	var acc uint64
	for ; i < len(b); i++ {
		d := b[i] - '0'
		if d > 9 {
			return strconv.ParseInt(string(b), 10, bitSize)
		}
		if acc > cutoff {
			return strconv.ParseInt(string(b), 10, bitSize)
		}
		acc *= 10
		du := uint64(d)
		if acc > maxMag-du {
			return strconv.ParseInt(string(b), 10, bitSize)
		}
		acc += du
	}
	if neg {
		return -int64(acc), nil
	}
	return int64(acc), nil
}

func parseIngestUint64Bytes(raw []byte, bitSize int, trimSpace bool) (uint64, error) {
	b := raw
	if trimSpace {
		var asciiOK bool
		b, asciiOK = trimASCIIWhitespaceBytes(raw)
		if !asciiOK {
			return strconv.ParseUint(strings.TrimSpace(string(raw)), 10, bitSize)
		}
	}
	if len(b) == 0 {
		return strconv.ParseUint("", 10, bitSize)
	}
	var maxVal uint64
	switch bitSize {
	case 8:
		maxVal = math.MaxUint8
	case 16:
		maxVal = math.MaxUint16
	case 32:
		maxVal = math.MaxUint32
	default:
		maxVal = math.MaxUint64
	}
	cutoff := maxVal / 10
	var acc uint64
	for i := 0; i < len(b); i++ {
		d := b[i] - '0'
		if d > 9 {
			return strconv.ParseUint(string(b), 10, bitSize)
		}
		if acc > cutoff {
			return strconv.ParseUint(string(b), 10, bitSize)
		}
		acc *= 10
		du := uint64(d)
		if acc > maxVal-du {
			return strconv.ParseUint(string(b), 10, bitSize)
		}
		acc += du
	}
	return acc, nil
}

func parseIngestTSVDocBoolBytes(raw []byte) (bool, bool) {
	b, asciiOK := trimASCIIWhitespaceBytes(raw)
	if !asciiOK {
		switch strings.ToLower(strings.TrimSpace(string(raw))) {
		case "true", "t", "1", "yes", "y":
			return true, true
		case "false", "f", "0", "no", "n":
			return false, true
		default:
			return false, false
		}
	}
	switch len(b) {
	case 1:
		switch b[0] {
		case '1', 't', 'T', 'y', 'Y':
			return true, true
		case '0', 'f', 'F', 'n', 'N':
			return false, true
		}
	case 2:
		if (b[0] == 'n' || b[0] == 'N') && (b[1] == 'o' || b[1] == 'O') {
			return false, true
		}
	case 3:
		if (b[0] == 'y' || b[0] == 'Y') && (b[1] == 'e' || b[1] == 'E') && (b[2] == 's' || b[2] == 'S') {
			return true, true
		}
	case 4:
		if (b[0] == 't' || b[0] == 'T') && (b[1] == 'r' || b[1] == 'R') && (b[2] == 'u' || b[2] == 'U') && (b[3] == 'e' || b[3] == 'E') {
			return true, true
		}
	case 5:
		if (b[0] == 'f' || b[0] == 'F') && (b[1] == 'a' || b[1] == 'A') && (b[2] == 'l' || b[2] == 'L') && (b[3] == 's' || b[3] == 'S') && (b[4] == 'e' || b[4] == 'E') {
			return false, true
		}
	}
	return false, false
}

func parseIngestRowBoolBytes(raw []byte) (bool, bool) {
	b, asciiOK := trimASCIIWhitespaceBytes(raw)
	if !asciiOK {
		return parseIngestBool(string(raw))
	}
	if v, ok := parseIngestTSVDocBoolBytes(b); ok {
		return v, true
	}
	if len(b) == 2 && (b[0] == 'o' || b[0] == 'O') && (b[1] == 'n' || b[1] == 'N') {
		return true, true
	}
	if len(b) == 3 && (b[0] == 'o' || b[0] == 'O') && (b[1] == 'f' || b[1] == 'F') && (b[2] == 'f' || b[2] == 'F') {
		return false, true
	}
	return false, false
}

func (w *ingestWorkerState) decodeTSVDeclaredOnly(
	plan *ingestTSVPlan,
	fields []ingestTSVField,
	dst []columnDeclaredValue,
	interner *columnDeclaredStringInterner,
) ([]byte, error) {
	for _, uIdx := range plan.unboundColIndices {
		dst[uIdx] = columnDeclaredValue{
			Type:    plan.declaredCfg.Columns[uIdx].ValueType,
			Present: false,
			Null:    true,
		}
	}
	var idRaw []byte
	for i := range plan.cols {
		spec := &plan.cols[i]
		f := fields[i]
		if spec.isID {
			if f.isNull || len(f.data) == 0 {
				return nil, errors.New("TSV _id column cannot be NULL or empty")
			}
			idRaw = f.data
		}
		dIdx := spec.declaredColIdx
		if dIdx < 0 {
			continue
		}
		vt := spec.valType
		if f.isNull {
			dst[dIdx] = columnDeclaredValue{Type: vt, Present: true, Null: true}
			continue
		}
		switch vt {
		case ColumnStoreValueInt64:
			v, err := parseIngestInt64Bytes(f.data, 64, true)
			if err != nil {
				return nil, fmt.Errorf("TSV column %q invalid %s %q: %w", spec.name, vt, string(f.data), err)
			}
			dst[dIdx] = columnDeclaredValue{Type: vt, Present: true, Int64: v}
		case ColumnStoreValueInt32:
			v, err := parseIngestInt64Bytes(f.data, 32, true)
			if err != nil {
				return nil, fmt.Errorf("TSV column %q invalid %s %q: %w", spec.name, vt, string(f.data), err)
			}
			dst[dIdx] = columnDeclaredValue{Type: vt, Present: true, Int32: int32(v)}
		case ColumnStoreValueInt16:
			v, err := parseIngestInt64Bytes(f.data, 16, true)
			if err != nil {
				return nil, fmt.Errorf("TSV column %q invalid %s %q: %w", spec.name, vt, string(f.data), err)
			}
			dst[dIdx] = columnDeclaredValue{Type: vt, Present: true, Int16: int16(v)}
		case ColumnStoreValueInt8:
			v, err := parseIngestInt64Bytes(f.data, 8, true)
			if err != nil {
				return nil, fmt.Errorf("TSV column %q invalid %s %q: %w", spec.name, vt, string(f.data), err)
			}
			dst[dIdx] = columnDeclaredValue{Type: vt, Present: true, Int8: int8(v)}
		case ColumnStoreValueUint64:
			v, err := parseIngestUint64Bytes(f.data, 64, true)
			if err != nil {
				return nil, fmt.Errorf("TSV column %q invalid %s %q: %w", spec.name, vt, string(f.data), err)
			}
			dst[dIdx] = columnDeclaredValue{Type: vt, Present: true, Uint64: v}
		case ColumnStoreValueUint32:
			v, err := parseIngestUint64Bytes(f.data, 32, true)
			if err != nil {
				return nil, fmt.Errorf("TSV column %q invalid %s %q: %w", spec.name, vt, string(f.data), err)
			}
			dst[dIdx] = columnDeclaredValue{Type: vt, Present: true, Uint32: uint32(v)}
		case ColumnStoreValueUint16:
			v, err := parseIngestUint64Bytes(f.data, 16, true)
			if err != nil {
				return nil, fmt.Errorf("TSV column %q invalid %s %q: %w", spec.name, vt, string(f.data), err)
			}
			dst[dIdx] = columnDeclaredValue{Type: vt, Present: true, Uint16: uint16(v)}
		case ColumnStoreValueUint8:
			v, err := parseIngestUint64Bytes(f.data, 8, true)
			if err != nil {
				return nil, fmt.Errorf("TSV column %q invalid %s %q: %w", spec.name, vt, string(f.data), err)
			}
			dst[dIdx] = columnDeclaredValue{Type: vt, Present: true, Uint8: uint8(v)}
		case ColumnStoreValueDouble:
			v, err := strconv.ParseFloat(strings.TrimSpace(string(f.data)), 64)
			if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
				return nil, fmt.Errorf("TSV column %q invalid %s %q", spec.name, vt, string(f.data))
			}
			dst[dIdx] = columnDeclaredValue{Type: vt, Present: true, Double: v}
		case ColumnStoreValueFloat32:
			v, err := strconv.ParseFloat(strings.TrimSpace(string(f.data)), 32)
			if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
				return nil, fmt.Errorf("TSV column %q invalid %s %q", spec.name, vt, string(f.data))
			}
			dst[dIdx] = columnDeclaredValue{Type: vt, Present: true, Float32: float32(v)}
		case ColumnStoreValueBool:
			b, ok := parseIngestTSVDocBoolBytes(f.data)
			if !ok {
				return nil, fmt.Errorf("TSV column %q invalid bool %q", spec.name, string(f.data))
			}
			dst[dIdx] = columnDeclaredValue{Type: vt, Present: true, Bool: b}
		default:
			// Deferred until all fallible columns validate so rejected rows
			// never retain entries in interner.
		}
	}
	for _, i := range plan.stringColIndices {
		f := fields[i]
		if f.isNull {
			continue
		}
		var norm []byte
		norm, w.tsvUTF8Buf = normalizeIngestTSVUTF8Bytes(w.tsvUTF8Buf, f.data)
		dst[plan.cols[i].declaredColIdx] = columnDeclaredValue{
			Type:    ColumnStoreValueString,
			Present: true,
			String:  interner.intern(norm),
		}
	}
	var id []byte
	if len(idRaw) > 0 {
		id = w.cloneIDBytes(idRaw)
	} else {
		id = w.nextGeneratedID()
	}
	return id, nil
}

func (w *ingestWorkerState) encodeTSVDocumentAndDeclared(
	plan *ingestTSVPlan,
	fields []ingestTSVField,
	dst []columnDeclaredValue,
	interner *columnDeclaredStringInterner,
) ([]byte, []byte, error) {
	for _, uIdx := range plan.unboundColIndices {
		dst[uIdx] = columnDeclaredValue{
			Type:    plan.declaredCfg.Columns[uIdx].ValueType,
			Present: false,
			Null:    true,
		}
	}
	var idRaw []byte
	buf := append(w.jsonScratch[:0], '{')
	for i := range plan.cols {
		spec := &plan.cols[i]
		f := fields[i]
		if spec.isID {
			if f.isNull || len(f.data) == 0 {
				w.jsonScratch = buf[:0]
				return nil, nil, errors.New("TSV _id column cannot be NULL or empty")
			}
			idRaw = f.data
		}
		buf = append(buf, spec.jsonKeyPrefix...)
		dIdx := spec.declaredColIdx
		vt := spec.valType
		if f.isNull {
			buf = append(buf, "null"...)
			if dIdx >= 0 {
				dst[dIdx] = columnDeclaredValue{Type: vt, Present: true, Null: true}
			}
			continue
		}
		switch vt {
		case ColumnStoreValueInt64:
			v, err := parseIngestInt64Bytes(f.data, 64, true)
			if err != nil {
				w.jsonScratch = buf[:0]
				return nil, nil, fmt.Errorf("TSV column %q invalid %s %q: %w", spec.name, vt, string(f.data), err)
			}
			buf = strconv.AppendInt(buf, v, 10)
			if dIdx >= 0 {
				dst[dIdx] = columnDeclaredValue{Type: vt, Present: true, Int64: v}
			}
		case ColumnStoreValueInt32:
			v, err := parseIngestInt64Bytes(f.data, 32, true)
			if err != nil {
				w.jsonScratch = buf[:0]
				return nil, nil, fmt.Errorf("TSV column %q invalid %s %q: %w", spec.name, vt, string(f.data), err)
			}
			buf = strconv.AppendInt(buf, v, 10)
			if dIdx >= 0 {
				dst[dIdx] = columnDeclaredValue{Type: vt, Present: true, Int32: int32(v)}
			}
		case ColumnStoreValueInt16:
			v, err := parseIngestInt64Bytes(f.data, 16, true)
			if err != nil {
				w.jsonScratch = buf[:0]
				return nil, nil, fmt.Errorf("TSV column %q invalid %s %q: %w", spec.name, vt, string(f.data), err)
			}
			buf = strconv.AppendInt(buf, v, 10)
			if dIdx >= 0 {
				dst[dIdx] = columnDeclaredValue{Type: vt, Present: true, Int16: int16(v)}
			}
		case ColumnStoreValueInt8:
			v, err := parseIngestInt64Bytes(f.data, 8, true)
			if err != nil {
				w.jsonScratch = buf[:0]
				return nil, nil, fmt.Errorf("TSV column %q invalid %s %q: %w", spec.name, vt, string(f.data), err)
			}
			buf = strconv.AppendInt(buf, v, 10)
			if dIdx >= 0 {
				dst[dIdx] = columnDeclaredValue{Type: vt, Present: true, Int8: int8(v)}
			}
		case ColumnStoreValueUint64:
			v, err := parseIngestUint64Bytes(f.data, 64, true)
			if err != nil {
				w.jsonScratch = buf[:0]
				return nil, nil, fmt.Errorf("TSV column %q invalid %s %q: %w", spec.name, vt, string(f.data), err)
			}
			buf = strconv.AppendUint(buf, v, 10)
			if dIdx >= 0 {
				dst[dIdx] = columnDeclaredValue{Type: vt, Present: true, Uint64: v}
			}
		case ColumnStoreValueUint32:
			v, err := parseIngestUint64Bytes(f.data, 32, true)
			if err != nil {
				w.jsonScratch = buf[:0]
				return nil, nil, fmt.Errorf("TSV column %q invalid %s %q: %w", spec.name, vt, string(f.data), err)
			}
			buf = strconv.AppendUint(buf, v, 10)
			if dIdx >= 0 {
				dst[dIdx] = columnDeclaredValue{Type: vt, Present: true, Uint32: uint32(v)}
			}
		case ColumnStoreValueUint16:
			v, err := parseIngestUint64Bytes(f.data, 16, true)
			if err != nil {
				w.jsonScratch = buf[:0]
				return nil, nil, fmt.Errorf("TSV column %q invalid %s %q: %w", spec.name, vt, string(f.data), err)
			}
			buf = strconv.AppendUint(buf, v, 10)
			if dIdx >= 0 {
				dst[dIdx] = columnDeclaredValue{Type: vt, Present: true, Uint16: uint16(v)}
			}
		case ColumnStoreValueUint8:
			v, err := parseIngestUint64Bytes(f.data, 8, true)
			if err != nil {
				w.jsonScratch = buf[:0]
				return nil, nil, fmt.Errorf("TSV column %q invalid %s %q: %w", spec.name, vt, string(f.data), err)
			}
			buf = strconv.AppendUint(buf, v, 10)
			if dIdx >= 0 {
				dst[dIdx] = columnDeclaredValue{Type: vt, Present: true, Uint8: uint8(v)}
			}
		case ColumnStoreValueDouble:
			v, err := strconv.ParseFloat(strings.TrimSpace(string(f.data)), 64)
			if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
				w.jsonScratch = buf[:0]
				return nil, nil, fmt.Errorf("TSV column %q invalid %s %q", spec.name, vt, string(f.data))
			}
			buf = strconv.AppendFloat(buf, v, 'g', -1, 64)
			if dIdx >= 0 {
				dst[dIdx] = columnDeclaredValue{Type: vt, Present: true, Double: v}
			}
		case ColumnStoreValueFloat32:
			v, err := strconv.ParseFloat(strings.TrimSpace(string(f.data)), 32)
			if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
				w.jsonScratch = buf[:0]
				return nil, nil, fmt.Errorf("TSV column %q invalid %s %q", spec.name, vt, string(f.data))
			}
			buf = strconv.AppendFloat(buf, v, 'g', -1, 32)
			if dIdx >= 0 {
				dst[dIdx] = columnDeclaredValue{Type: vt, Present: true, Float32: float32(v)}
			}
		case ColumnStoreValueBool:
			b, ok := parseIngestTSVDocBoolBytes(f.data)
			if !ok {
				w.jsonScratch = buf[:0]
				return nil, nil, fmt.Errorf("TSV column %q invalid bool %q", spec.name, string(f.data))
			}
			if b {
				buf = append(buf, "true"...)
			} else {
				buf = append(buf, "false"...)
			}
			if dIdx >= 0 {
				dst[dIdx] = columnDeclaredValue{Type: vt, Present: true, Bool: b}
			}
		default:
			buf = appendIngestJSONStringBytes(buf, f.data)
			// String interning is deferred until after all fallible columns
			// succeed so rejected rows never retain entries in interner.
		}
	}
	for _, i := range plan.stringColIndices {
		f := fields[i]
		if f.isNull {
			continue
		}
		var norm []byte
		norm, w.tsvUTF8Buf = normalizeIngestTSVUTF8Bytes(w.tsvUTF8Buf, f.data)
		dst[plan.cols[i].declaredColIdx] = columnDeclaredValue{
			Type:    ColumnStoreValueString,
			Present: true,
			String:  interner.intern(norm),
		}
	}
	buf = append(buf, '}')
	w.jsonScratch = buf
	var id []byte
	if len(idRaw) > 0 {
		id = w.cloneIDBytes(idRaw)
	} else {
		id = w.nextGeneratedID()
	}
	out := w.cloneDocBytes(buf)
	return id, out, nil
}

func (w *ingestWorkerState) encodeTSVDocumentWithPlan(plan *ingestTSVPlan, fields []ingestTSVField) ([]byte, []byte, error) {
	var id []byte
	buf := append(w.jsonScratch[:0], '{')
	for i := range plan.cols {
		spec := &plan.cols[i]
		f := fields[i]
		if spec.isID {
			if f.isNull || len(f.data) == 0 {
				w.jsonScratch = buf[:0]
				return nil, nil, errors.New("TSV _id column cannot be NULL or empty")
			}
			id = w.cloneIDBytes(f.data)
		}
		buf = append(buf, spec.jsonKeyPrefix...)
		if f.isNull {
			buf = append(buf, "null"...)
			continue
		}
		vt := spec.valType
		switch vt {
		case ColumnStoreValueInt8, ColumnStoreValueInt16, ColumnStoreValueInt32, ColumnStoreValueInt64:
			bitSize := 64
			switch vt {
			case ColumnStoreValueInt8:
				bitSize = 8
			case ColumnStoreValueInt16:
				bitSize = 16
			case ColumnStoreValueInt32:
				bitSize = 32
			}
			v, err := parseIngestInt64Bytes(f.data, bitSize, true)
			if err != nil {
				w.jsonScratch = buf[:0]
				return nil, nil, fmt.Errorf("TSV column %q invalid %s %q: %w", spec.name, vt, string(f.data), err)
			}
			buf = strconv.AppendInt(buf, v, 10)
		case ColumnStoreValueUint8, ColumnStoreValueUint16, ColumnStoreValueUint32, ColumnStoreValueUint64:
			bitSize := 64
			switch vt {
			case ColumnStoreValueUint8:
				bitSize = 8
			case ColumnStoreValueUint16:
				bitSize = 16
			case ColumnStoreValueUint32:
				bitSize = 32
			}
			v, err := parseIngestUint64Bytes(f.data, bitSize, true)
			if err != nil {
				w.jsonScratch = buf[:0]
				return nil, nil, fmt.Errorf("TSV column %q invalid %s %q: %w", spec.name, vt, string(f.data), err)
			}
			buf = strconv.AppendUint(buf, v, 10)
		case ColumnStoreValueFloat32, ColumnStoreValueDouble:
			bitSize := 64
			if vt == ColumnStoreValueFloat32 {
				bitSize = 32
			}
			v, err := strconv.ParseFloat(strings.TrimSpace(string(f.data)), bitSize)
			if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
				w.jsonScratch = buf[:0]
				return nil, nil, fmt.Errorf("TSV column %q invalid %s %q", spec.name, vt, string(f.data))
			}
			buf = strconv.AppendFloat(buf, v, 'g', -1, bitSize)
		case ColumnStoreValueBool:
			b, ok := parseIngestTSVDocBoolBytes(f.data)
			if !ok {
				w.jsonScratch = buf[:0]
				return nil, nil, fmt.Errorf("TSV column %q invalid bool %q", spec.name, string(f.data))
			}
			if b {
				buf = append(buf, "true"...)
			} else {
				buf = append(buf, "false"...)
			}
		default:
			buf = appendIngestJSONStringBytes(buf, f.data)
		}
	}
	buf = append(buf, '}')
	w.jsonScratch = buf
	if len(id) == 0 {
		id = w.nextGeneratedID()
	}
	out := w.cloneDocBytes(buf)
	return id, out, nil
}

func (w *ingestWorkerState) encodeTSVDocument(cols []string, fields []ingestTSVField) ([]byte, []byte, error) {
	var id []byte
	buf := make([]byte, 0, 128)
	buf = append(buf, '{')
	wroteAny := false
	for i, colName := range cols {
		f := fields[i]
		if colName == "_id" {
			if f.isNull || len(f.data) == 0 {
				return nil, nil, errors.New("TSV _id column cannot be NULL or empty")
			}
			id = make([]byte, len(f.data))
			copy(id, f.data)
		}
		if wroteAny {
			buf = append(buf, ',')
		}
		wroteAny = true
		buf = appendIngestJSONString(buf, colName)
		buf = append(buf, ':')
		if f.isNull {
			buf = append(buf, "null"...)
		} else {
			var vt ColumnStoreValueType
			if len(w.tsvColTypes) > 0 {
				vt = w.tsvColTypes[colName]
			}
			switch vt {
			case ColumnStoreValueInt8, ColumnStoreValueInt16, ColumnStoreValueInt32, ColumnStoreValueInt64:
				bitSize := 64
				switch vt {
				case ColumnStoreValueInt8:
					bitSize = 8
				case ColumnStoreValueInt16:
					bitSize = 16
				case ColumnStoreValueInt32:
					bitSize = 32
				}
				v, err := strconv.ParseInt(strings.TrimSpace(string(f.data)), 10, bitSize)
				if err != nil {
					return nil, nil, fmt.Errorf("TSV column %q invalid %s %q: %w", colName, vt, string(f.data), err)
				}
				buf = strconv.AppendInt(buf, v, 10)
			case ColumnStoreValueUint8, ColumnStoreValueUint16, ColumnStoreValueUint32, ColumnStoreValueUint64:
				bitSize := 64
				switch vt {
				case ColumnStoreValueUint8:
					bitSize = 8
				case ColumnStoreValueUint16:
					bitSize = 16
				case ColumnStoreValueUint32:
					bitSize = 32
				}
				v, err := strconv.ParseUint(strings.TrimSpace(string(f.data)), 10, bitSize)
				if err != nil {
					return nil, nil, fmt.Errorf("TSV column %q invalid %s %q: %w", colName, vt, string(f.data), err)
				}
				buf = strconv.AppendUint(buf, v, 10)
			case ColumnStoreValueFloat32, ColumnStoreValueDouble:
				bitSize := 64
				if vt == ColumnStoreValueFloat32 {
					bitSize = 32
				}
				v, err := strconv.ParseFloat(strings.TrimSpace(string(f.data)), bitSize)
				if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
					return nil, nil, fmt.Errorf("TSV column %q invalid %s %q", colName, vt, string(f.data))
				}
				buf = strconv.AppendFloat(buf, v, 'g', -1, bitSize)
			case ColumnStoreValueBool:
				switch strings.ToLower(strings.TrimSpace(string(f.data))) {
				case "true", "t", "1", "yes", "y":
					buf = append(buf, "true"...)
				case "false", "f", "0", "no", "n":
					buf = append(buf, "false"...)
				default:
					return nil, nil, fmt.Errorf("TSV column %q invalid bool %q", colName, string(f.data))
				}
			default:
				buf = appendIngestJSONStringBytes(buf, f.data)
			}
		}
	}
	buf = append(buf, '}')
	if len(id) == 0 {
		id = w.nextGeneratedID()
	}
	out := make([]byte, len(buf))
	copy(out, buf)
	return id, out, nil
}

func appendIngestJSONString(dst []byte, s string) []byte {
	return appendIngestJSONStringBytes(dst, []byte(s))
}

// normalizeIngestTSVUTF8Bytes returns valid UTF-8 bytes matching the exact
// invalid-sequence replacement behavior of appendIngestJSONStringBytes (each
// invalid UTF-8 byte becomes U+FFFD). Valid UTF-8 (including ASCII) takes a
// zero-allocation fast path and returns b directly.
func normalizeIngestTSVUTF8Bytes(scratch, b []byte) (out []byte, nextScratch []byte) {
	if utf8.Valid(b) {
		return b, scratch
	}
	dst := scratch[:0]
	start := 0
	for i := 0; i < len(b); {
		if b[i] < utf8.RuneSelf {
			i++
			continue
		}
		r, size := utf8.DecodeRune(b[i:])
		if r == utf8.RuneError && size == 1 {
			dst = append(dst, b[start:i]...)
			dst = utf8.AppendRune(dst, utf8.RuneError)
			i++
			start = i
			continue
		}
		i += size
	}
	dst = append(dst, b[start:]...)
	return dst, dst
}

func appendIngestJSONStringBytes(dst, b []byte) []byte {
	dst = append(dst, '"')
	start := 0
	for i := 0; i < len(b); {
		c := b[i]
		if c < 0x20 || c == '"' || c == '\\' {
			dst = append(dst, b[start:i]...)
			switch c {
			case '"':
				dst = append(dst, '\\', '"')
			case '\\':
				dst = append(dst, '\\', '\\')
			case '\b':
				dst = append(dst, '\\', 'b')
			case '\f':
				dst = append(dst, '\\', 'f')
			case '\n':
				dst = append(dst, '\\', 'n')
			case '\r':
				dst = append(dst, '\\', 'r')
			case '\t':
				dst = append(dst, '\\', 't')
			default:
				const hexChars = "0123456789abcdef"
				dst = append(dst, '\\', 'u', '0', '0', hexChars[c>>4], hexChars[c&0x0f])
			}
			i++
			start = i
			continue
		}
		if c >= utf8.RuneSelf {
			r, size := utf8.DecodeRune(b[i:])
			if r == utf8.RuneError && size == 1 {
				dst = append(dst, b[start:i]...)
				dst = append(dst, `\ufffd`...)
				i++
				start = i
				continue
			}
			i += size
			continue
		}
		i++
	}
	dst = append(dst, b[start:]...)
	dst = append(dst, '"')
	return dst
}

// readIngestLine reads a single '\n'-terminated line from br into dst,
// bounding line length at maxBytes.
func readIngestLine(br *bufio.Reader, dst []byte, maxBytes int) ([]byte, bool, error) {
	for {
		frag, err := br.ReadSlice('\n')
		if len(frag) > 0 {
			if len(dst)+len(frag) > maxBytes {
				return nil, false, fmt.Errorf("line exceeds max length (%d bytes)", maxBytes)
			}
			dst = append(dst, frag...)
		}
		if err == nil {
			return dst, false, nil
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if errors.Is(err, io.EOF) {
			return dst, true, nil
		}
		return nil, false, err
	}
}

func trimIngestLineEnding(line []byte) []byte {
	n := len(line)
	if n > 0 && line[n-1] == '\n' {
		n--
	}
	if n > 0 && line[n-1] == '\r' {
		n--
	}
	return line[:n]
}

// extractIngestJSONExplicitID extracts a top-level "_id" string/scalar value
// from a valid JSON object line, reporting duplicate top-level "_id" keys.
func extractIngestJSONExplicitID(line []byte) (id []byte, duplicate bool) {
	seen := false
	_ = jsonparser.ObjectEach(line, func(key, value []byte, dataType jsonparser.ValueType, _ int) error {
		if string(key) != "_id" {
			return nil
		}
		if seen {
			duplicate = true
			return errors.New("duplicate _id")
		}
		seen = true
		switch dataType {
		case jsonparser.String:
			if bytes.IndexByte(value, '\\') >= 0 {
				if unescaped, err := jsonparser.Unescape(value, nil); err == nil {
					id = unescaped
					return nil
				}
			}
			id = value
		case jsonparser.Number, jsonparser.Boolean:
			id = value
		}
		return nil
	})
	if duplicate {
		return nil, true
	}
	return id, false
}

type ingestTSVField struct {
	data   []byte
	isNull bool
}

func splitIngestTSVLineBounded(dst []ingestTSVField, line []byte, maxFields int) []ingestTSVField {
	return splitIngestTSVLineBoundedInto(dst, nil, line, maxFields)
}

func splitIngestTSVLineBoundedInto(dst []ingestTSVField, unescapeBuf *[]byte, line []byte, maxFields int) []ingestTSVField {
	start := 0
	for {
		rel := bytes.IndexByte(line[start:], '\t')
		var raw []byte
		if rel < 0 {
			raw = line[start:]
		} else {
			raw = line[start : start+rel]
		}
		if len(raw) == 2 && raw[0] == '\\' && raw[1] == 'N' {
			dst = append(dst, ingestTSVField{isNull: true})
		} else {
			dst = append(dst, ingestTSVField{data: unescapeIngestTSVInto(unescapeBuf, raw)})
		}
		if rel < 0 || (maxFields > 0 && len(dst) >= maxFields) {
			return dst
		}
		start += rel + 1
	}
}

func unescapeIngestTSVInto(scratch *[]byte, raw []byte) []byte {
	if bytes.IndexByte(raw, '\\') < 0 {
		return raw
	}
	var out []byte
	var base int
	if scratch != nil {
		base = len(*scratch)
		out = *scratch
	} else {
		out = make([]byte, 0, len(raw))
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] != '\\' || i+1 >= len(raw) {
			out = append(out, raw[i])
			continue
		}
		i++
		switch raw[i] {
		case 'b':
			out = append(out, '\b')
		case 'f':
			out = append(out, '\f')
		case 'n':
			out = append(out, '\n')
		case 'r':
			out = append(out, '\r')
		case 't':
			out = append(out, '\t')
		case 'v':
			out = append(out, '\v')
		case '\\':
			out = append(out, '\\')
		case '0', '1', '2', '3', '4', '5', '6', '7':
			val := int(raw[i] - '0')
			for digits := 1; digits < 3 && i+1 < len(raw); digits++ {
				next := raw[i+1]
				if next < '0' || next > '7' {
					break
				}
				i++
				val = (val << 3) | int(next-'0')
			}
			out = append(out, byte(val))
		case 'x':
			if i+1 < len(raw) {
				if hi, ok := ingestHexDigitValue(raw[i+1]); ok {
					i++
					val := hi
					if i+1 < len(raw) {
						if lo, ok := ingestHexDigitValue(raw[i+1]); ok {
							i++
							val = (val << 4) | lo
						}
					}
					out = append(out, val)
					continue
				}
			}
			out = append(out, 'x')
		default:
			out = append(out, raw[i])
		}
	}
	if scratch != nil {
		*scratch = out
		return out[base:len(out):len(out)]
	}
	return out
}

func unescapeIngestTSV(raw []byte) []byte {
	return unescapeIngestTSVInto(nil, raw)
}

func ingestHexDigitValue(b byte) (byte, bool) {
	switch {
	case b >= '0' && b <= '9':
		return b - '0', true
	case b >= 'a' && b <= 'f':
		return b - 'a' + 10, true
	case b >= 'A' && b <= 'F':
		return b - 'A' + 10, true
	default:
		return 0, false
	}
}

// decodeIngestPGByteaText decodes PostgreSQL bytea text input (hex `\x...` or
// escape/plain format) after COPY-text TSV unescaping.
func decodeIngestPGByteaText(data []byte) ([]byte, error) {
	if len(data) >= 2 && data[0] == '\\' && (data[1] == 'x' || data[1] == 'X') {
		hexPart := data[2:]
		if len(hexPart)%2 != 0 {
			return nil, fmt.Errorf("invalid hexadecimal data: odd number of digits")
		}
		out := make([]byte, hex.DecodedLen(len(hexPart)))
		if _, err := hex.Decode(out, hexPart); err != nil {
			return nil, fmt.Errorf("invalid hexadecimal data: %w", err)
		}
		return out, nil
	}
	out := make([]byte, 0, len(data))
	for i := 0; i < len(data); i++ {
		if data[i] != '\\' {
			out = append(out, data[i])
			continue
		}
		if i+1 >= len(data) {
			return nil, fmt.Errorf("invalid bytea escape sequence at end of input")
		}
		if data[i+1] == '\\' {
			out = append(out, '\\')
			i++
			continue
		}
		if i+3 < len(data) && isIngestOctal(data[i+1]) && isIngestOctal(data[i+2]) && isIngestOctal(data[i+3]) {
			v := (data[i+1]-'0')*64 + (data[i+2]-'0')*8 + (data[i+3] - '0')
			out = append(out, v)
			i += 3
			continue
		}
		out = append(out, data[i])
	}
	return out, nil
}

func isIngestOctal(b byte) bool {
	return b >= '0' && b <= '7'
}

// --- RowSchema support ---

type ingestRowSchemaMapping struct {
	schema         *RowSchema
	colByName      map[string]int
	tsvToSchemaIdx []int
	tsvIDIdx       int
	pkSchemaIdx    int
	idSchemaIdx    int
}

func buildIngestRowSchemaMapping(schema *RowSchema, explicitCols []string) (*ingestRowSchemaMapping, error) {
	m := &ingestRowSchemaMapping{
		schema:      schema,
		colByName:   make(map[string]int, len(schema.Columns)),
		tsvIDIdx:    -1,
		pkSchemaIdx: -1,
		idSchemaIdx: -1,
	}
	for i, sc := range schema.Columns {
		m.colByName[sc.Name] = i
		if sc.PrimaryKey {
			m.pkSchemaIdx = i
		}
		if sc.Name == "_id" {
			m.idSchemaIdx = i
		}
	}
	if len(explicitCols) == 0 {
		m.tsvToSchemaIdx = make([]int, len(schema.Columns))
		for i := range schema.Columns {
			m.tsvToSchemaIdx[i] = i
		}
		return m, nil
	}
	seen := make(map[string]struct{}, len(explicitCols))
	provided := make([]bool, len(schema.Columns))
	m.tsvToSchemaIdx = make([]int, len(explicitCols))
	for ci, name := range explicitCols {
		if _, dup := seen[name]; dup {
			return nil, fmt.Errorf("collections: duplicate column %q in ingest column list", name)
		}
		seen[name] = struct{}{}
		if si, ok := m.colByName[name]; ok {
			m.tsvToSchemaIdx[ci] = si
			provided[si] = true
		} else if name == "_id" && m.idSchemaIdx < 0 {
			m.tsvToSchemaIdx[ci] = -1
			m.tsvIDIdx = ci
		} else {
			return nil, fmt.Errorf("collections: unknown column %q in row schema", name)
		}
	}
	for si, sc := range schema.Columns {
		if !provided[si] && !sc.Nullable {
			return nil, fmt.Errorf("collections: missing required NOT NULL column %q", sc.Name)
		}
	}
	return m, nil
}

func (w *ingestWorkerState) deriveRowSchemaID(explicitID []byte, row []RowValue) ([]byte, error) {
	m := w.rowMapping
	if m.pkSchemaIdx >= 0 {
		pkCol := m.schema.Columns[m.pkSchemaIdx]
		v := row[m.pkSchemaIdx]
		if v.IsNull {
			return nil, fmt.Errorf("primary key column %q cannot be NULL", pkCol.Name)
		}
		if m.schema.OrderedPrimaryKeyIDs || pkCol.Name != "_id" {
			return EncodeRowPrimaryKeyID(pkCol, v)
		}
		if v.String != "" {
			return []byte(v.String), nil
		}
	}
	if len(explicitID) > 0 {
		out := make([]byte, len(explicitID))
		copy(out, explicitID)
		return out, nil
	}
	if m.idSchemaIdx >= 0 && !row[m.idSchemaIdx].IsNull {
		v := row[m.idSchemaIdx]
		if v.String != "" {
			return []byte(v.String), nil
		}
	}
	return w.nextGeneratedID(), nil
}

func (w *ingestWorkerState) parseTSVRowSchema(fields []ingestTSVField) ([]byte, []RowValue, error) {
	m := w.rowMapping
	if len(fields) != len(m.tsvToSchemaIdx) {
		return nil, nil, fmt.Errorf("TSV expected %d columns, got %d", len(m.tsvToSchemaIdx), len(fields))
	}
	numCols := len(m.schema.Columns)
	var row []RowValue
	if w.canStreamPrebuiltRowSchema() {
		if cap(w.rowScratch) < numCols {
			w.rowScratch = make([]RowValue, numCols)
		} else {
			w.rowScratch = w.rowScratch[:numCols]
		}
		row = w.rowScratch
	} else {
		row = make([]RowValue, numCols)
	}
	for i := range row {
		row[i] = RowNull()
	}
	var explicitID []byte
	for ci, f := range fields {
		si := m.tsvToSchemaIdx[ci]
		if si < 0 {
			if ci == m.tsvIDIdx {
				if f.isNull || len(f.data) == 0 {
					return nil, nil, errors.New("_id cannot be NULL or empty")
				}
				explicitID = f.data
			}
			continue
		}
		sc := m.schema.Columns[si]
		if f.isNull {
			if !sc.Nullable {
				return nil, nil, fmt.Errorf("column %q is NOT NULL", sc.Name)
			}
			row[si] = RowNull()
			continue
		}
		rv, err := decodeIngestTextCell(f.data, sc)
		if err != nil {
			return nil, nil, err
		}
		row[si] = rv
	}
	id, err := w.deriveRowSchemaID(explicitID, row)
	if err != nil {
		return nil, nil, err
	}
	return id, row, nil
}

func (w *ingestWorkerState) parseJSONRowSchema(line []byte) ([]byte, []RowValue, error) {
	m := w.rowMapping
	row := make([]RowValue, len(m.schema.Columns))
	for i := range row {
		row[i] = RowNull()
	}
	var (
		explicitID []byte
		seenID     bool
		parseErr   error
	)
	_ = jsonparser.ObjectEach(line, func(key, value []byte, dataType jsonparser.ValueType, _ int) error {
		keyStr := string(key)
		if keyStr == "_id" {
			if seenID {
				parseErr = errors.New("duplicate top-level _id")
				return parseErr
			}
			seenID = true
			if dataType == jsonparser.String {
				if bytes.IndexByte(value, '\\') >= 0 {
					if u, err := jsonparser.Unescape(value, nil); err == nil {
						explicitID = u
					} else {
						explicitID = value
					}
				} else {
					explicitID = value
				}
			} else if dataType == jsonparser.Number || dataType == jsonparser.Boolean {
				explicitID = value
			}
		}
		si, ok := m.colByName[keyStr]
		if !ok {
			if keyStr == "_id" {
				return nil
			}
			parseErr = fmt.Errorf("unknown column %q in row schema", keyStr)
			return parseErr
		}
		sc := m.schema.Columns[si]
		if dataType == jsonparser.Null {
			if !sc.Nullable {
				parseErr = fmt.Errorf("column %q is NOT NULL", sc.Name)
				return parseErr
			}
			row[si] = RowNull()
			return nil
		}
		rv, err := decodeIngestJSONCell(value, dataType, sc)
		if err != nil {
			parseErr = err
			return err
		}
		row[si] = rv
		return nil
	})
	if parseErr != nil {
		return nil, nil, parseErr
	}
	for si, sc := range m.schema.Columns {
		if row[si].IsNull && !sc.Nullable {
			return nil, nil, fmt.Errorf("missing required NOT NULL column %q", sc.Name)
		}
	}
	id, err := w.deriveRowSchemaID(explicitID, row)
	if err != nil {
		return nil, nil, err
	}
	return id, row, nil
}

func decodeIngestTextCell(raw []byte, sc RowColumnDef) (RowValue, error) {
	switch sc.Type {
	case RowColInt64:
		v, err := parseIngestInt64Bytes(raw, 64, false)
		if err != nil {
			return RowValue{}, fmt.Errorf("column %q invalid int64 %q", sc.Name, string(raw))
		}
		return RowInt64(v), nil
	case RowColUint64:
		v, err := parseIngestUint64Bytes(raw, 64, false)
		if err != nil {
			return RowValue{}, fmt.Errorf("column %q invalid uint64 %q", sc.Name, string(raw))
		}
		return RowUint64(v), nil
	case RowColFloat64:
		v, err := strconv.ParseFloat(string(raw), 64)
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
			return RowValue{}, fmt.Errorf("column %q invalid float64 %q", sc.Name, string(raw))
		}
		return RowFloat64(v), nil
	case RowColBool:
		b, ok := parseIngestRowBoolBytes(raw)
		if !ok {
			return RowValue{}, fmt.Errorf("column %q invalid bool %q", sc.Name, string(raw))
		}
		return RowBool(b), nil
	case RowColString:
		return RowString(string(raw)), nil
	case RowColBytes:
		decoded, err := decodeIngestPGByteaText(raw)
		if err != nil {
			return RowValue{}, fmt.Errorf("column %q invalid bytea: %w", sc.Name, err)
		}
		return RowBytes(decoded), nil
	case RowColJSON:
		if !json.Valid(raw) {
			return RowValue{}, fmt.Errorf("column %q invalid JSON %q", sc.Name, string(raw))
		}
		cp := make([]byte, len(raw))
		copy(cp, raw)
		return RowJSON(cp), nil
	case RowColFloat32Vector:
		return decodeIngestFloat32Vector(raw, sc.Name)
	default:
		return RowValue{}, fmt.Errorf("column %q unsupported TSV column type %s", sc.Name, sc.Type)
	}
}

func decodeIngestJSONCell(raw []byte, dt jsonparser.ValueType, sc RowColumnDef) (RowValue, error) {
	switch sc.Type {
	case RowColInt64:
		if dt != jsonparser.Number && dt != jsonparser.String {
			return RowValue{}, fmt.Errorf("column %q expects int64", sc.Name)
		}
		v, err := strconv.ParseInt(string(raw), 10, 64)
		if err != nil {
			return RowValue{}, fmt.Errorf("column %q invalid int64 %q", sc.Name, string(raw))
		}
		return RowInt64(v), nil
	case RowColUint64:
		if dt != jsonparser.Number && dt != jsonparser.String {
			return RowValue{}, fmt.Errorf("column %q expects uint64", sc.Name)
		}
		v, err := strconv.ParseUint(string(raw), 10, 64)
		if err != nil {
			return RowValue{}, fmt.Errorf("column %q invalid uint64 %q", sc.Name, string(raw))
		}
		return RowUint64(v), nil
	case RowColFloat64:
		if dt != jsonparser.Number && dt != jsonparser.String {
			return RowValue{}, fmt.Errorf("column %q expects float64", sc.Name)
		}
		v, err := strconv.ParseFloat(string(raw), 64)
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
			return RowValue{}, fmt.Errorf("column %q invalid float64 %q", sc.Name, string(raw))
		}
		return RowFloat64(v), nil
	case RowColBool:
		if dt == jsonparser.Boolean {
			return RowBool(bytes.Equal(raw, []byte("true"))), nil
		}
		if dt == jsonparser.String {
			if b, ok := parseIngestBool(string(raw)); ok {
				return RowBool(b), nil
			}
		}
		return RowValue{}, fmt.Errorf("column %q invalid bool %q", sc.Name, string(raw))
	case RowColString:
		if dt == jsonparser.String {
			if bytes.IndexByte(raw, '\\') >= 0 {
				u, err := jsonparser.Unescape(raw, nil)
				if err != nil {
					return RowValue{}, fmt.Errorf("column %q invalid JSON string: %w", sc.Name, err)
				}
				return RowString(string(u)), nil
			}
			return RowString(string(raw)), nil
		}
		return RowString(string(raw)), nil
	case RowColBytes:
		if dt != jsonparser.String {
			return RowValue{}, fmt.Errorf("column %q expects base64 JSON string for bytes", sc.Name)
		}
		unescaped := raw
		if bytes.IndexByte(raw, '\\') >= 0 {
			var err error
			unescaped, err = jsonparser.Unescape(raw, nil)
			if err != nil {
				return RowValue{}, fmt.Errorf("column %q invalid JSON string: %w", sc.Name, err)
			}
		}
		decoded, err := base64.StdEncoding.DecodeString(string(unescaped))
		if err != nil {
			return RowValue{}, fmt.Errorf("column %q invalid base64 bytes: %w", sc.Name, err)
		}
		return RowBytes(decoded), nil
	case RowColJSON:
		if dt == jsonparser.String {
			// jsonparser.ObjectEach supplies raw JSON string contents with escapes
			// intact (without surrounding quotes). Wrap directly in quotes to
			// avoid double-escaping sequences like \n or \".
			quoted := make([]byte, len(raw)+2)
			quoted[0] = '"'
			copy(quoted[1:], raw)
			quoted[len(raw)+1] = '"'
			if !json.Valid(quoted) {
				return RowValue{}, fmt.Errorf("column %q invalid JSON string", sc.Name)
			}
			return RowJSON(quoted), nil
		}
		cp := make([]byte, len(raw))
		copy(cp, raw)
		return RowJSON(cp), nil
	case RowColFloat32Vector:
		if dt != jsonparser.Array {
			return RowValue{}, fmt.Errorf("column %q expects JSON array for float32_vector", sc.Name)
		}
		return decodeIngestFloat32Vector(raw, sc.Name)
	default:
		return RowValue{}, fmt.Errorf("column %q unsupported JSON column type %s", sc.Name, sc.Type)
	}
}

func decodeIngestFloat32Vector(raw []byte, colName string) (RowValue, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) < 2 || trimmed[0] != '[' || trimmed[len(trimmed)-1] != ']' || !json.Valid(trimmed) {
		return RowValue{}, fmt.Errorf("column %q invalid float32_vector %q (expected JSON array)", colName, string(raw))
	}
	var (
		vec     []float32
		elemErr error
		elemIdx int
	)
	_, arrErr := jsonparser.ArrayEach(trimmed, func(value []byte, dataType jsonparser.ValueType, _ int, err error) {
		if elemErr != nil {
			return
		}
		if err != nil {
			elemErr = fmt.Errorf("column %q invalid float32_vector element %d: %w", colName, elemIdx, err)
			return
		}
		if dataType != jsonparser.Number {
			elemErr = fmt.Errorf("column %q float32_vector element %d must be a number, got %s", colName, elemIdx, dataType.String())
			return
		}
		f, parseErr := strconv.ParseFloat(string(value), 64)
		if parseErr != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			elemErr = fmt.Errorf("column %q float32_vector element %d must be finite", colName, elemIdx)
			return
		}
		f32 := float32(f)
		if math.IsNaN(float64(f32)) || math.IsInf(float64(f32), 0) {
			elemErr = fmt.Errorf("column %q float32_vector element %d overflows float32", colName, elemIdx)
			return
		}
		vec = append(vec, f32)
		elemIdx++
	})
	if elemErr != nil {
		return RowValue{}, elemErr
	}
	if arrErr != nil {
		return RowValue{}, fmt.Errorf("column %q invalid float32_vector: %w", colName, arrErr)
	}
	if len(vec) == 0 {
		return RowValue{}, fmt.Errorf("column %q float32_vector cannot be empty", colName)
	}
	return RowFloat32Vector(vec), nil
}

func parseIngestBool(s string) (bool, bool) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "t", "true", "y", "yes", "on", "1":
		return true, true
	case "f", "false", "n", "no", "off", "0":
		return false, true
	default:
		return false, false
	}
}
