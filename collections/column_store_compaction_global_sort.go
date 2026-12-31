package collections

import (
	"bufio"
	"bytes"
	"container/heap"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/tree-db/compress/s2"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/storagemaintenance"
)

const (
	globalSortMaxSpillBuckets                            = 256
	globalSortHighCoreMaxSpillBuckets                    = 512
	globalSortHighCoreSpillMinProcs                      = 64
	globalSortHighRAMAutoBudgetThresholdBytes     int64  = 8 << 30
	globalSortVeryHighRAMAutoBudgetThresholdBytes int64  = 32 << 30
	globalSortMaxSamplesTotal                            = 262144
	globalSortSpillBufBytes                              = 512 << 10
	globalSortHighCoreSpillBufBytes                      = 256 << 10
	globalSortSpillReadBufBytes                          = 1 << 20
	globalSortSpillMinCompressBytes                      = 1024
	globalSortSpillChunkCompressedFlag            uint32 = 1 << 31
	globalSortSpillMaxFramePayloadBytes           int64  = math.MaxInt32 // 0x7fffffff (31-bit payload length limit; bit 31 is compressed flag)
	defaultGlobalSortSpillMaxFramePayloadBytes    int64  = 64 << 20      // 64 MiB default target spill frame payload budget
	globalSortMaxWorkers                                 = 192
	globalSortMergeMaxBucketWorkers                      = 192
	defaultGlobalSortMergeMemoryBudgetBytes              = 512 << 20
	globalSortMergeAutoPerWorkerTargetBytes              = 256 << 20
	globalSortScatterAutoPerWorkerTargetBytes            = 256 << 20
	globalSortMergeMinPerWorkerBudgetBytes               = 64 << 20
	globalSortExternalRunChunkRows                       = 2048
	globalSortMergeMaxFanIn                              = 64
	defaultGlobalSortMergeMaxTotalFDs                    = 512
	defaultGlobalSortMergeDarwinMaxTotalFDs              = 128
	minGlobalSortMergeMaxTotalFDs                        = 4
)

// maxGlobalSortInMemAutoTotalBudgetBytes caps the automatic Phase 1 in-memory
// scatter total budget on <= 32 GiB hosts when callers do not specify
// GlobalSortMergeMemoryBudgetBytes.
const maxGlobalSortInMemAutoTotalBudgetBytes int64 = 4 << 30

// maxGlobalSortInMemHighRAMAutoTotalBudgetBytes caps the automatic Phase 1
// in-memory scatter total budget on > 32 GiB hosts (e.g. 96 GiB = 25% of a
// 384 GiB c8g.metal-48xl host).
const maxGlobalSortInMemHighRAMAutoTotalBudgetBytes int64 = 96 << 30

// maxGlobalSortPhase3AutoTotalBudgetBytes caps the automatic Phase 3 bucket
// worker live-heap target on <= 32 GiB hosts when callers do not specify an
// explicit budget. Wide schemas (e.g. 105-column ClickBench) still saturate
// all CPU cores via inner per-column parallelism (ColumnPartBuilder.BuildWorkers)
// without holding 10+ full decoded buckets and scratch slabs in RAM simultaneously.
const maxGlobalSortPhase3AutoTotalBudgetBytes int64 = 2560 << 20

// maxGlobalSortPhase3HighRAMAutoTotalBudgetBytes caps the automatic Phase 3
// bucket worker live-heap target on > 32 GiB hosts.
const maxGlobalSortPhase3HighRAMAutoTotalBudgetBytes int64 = 32 << 30

// maxGlobalSortPhase3HighRAMPerWorkerBudgetBytes caps automatic per-worker
// Phase 3 budgets at the 32 GiB host transition (Phase 3 totalBudget = 4 GiB)
// so wide buckets stay in RAM on high-memory hosts without spurious external
// spill runs.
const maxGlobalSortPhase3HighRAMPerWorkerBudgetBytes int64 = 2 << 30

// maxGlobalSortPhase3VeryHighRAMPerWorkerBudgetBytes caps automatic per-worker
// Phase 3 budgets on > 32 GiB hosts (Phase 3 totalBudget > 4 GiB) so large
// consolidated wide buckets (2M-4M rows) stay in RAM without spurious external
// spill runs or early part splits.
const maxGlobalSortPhase3VeryHighRAMPerWorkerBudgetBytes int64 = 8 << 30

const (
	// globalSortAutoTargetDesiredParts is the baseline target L1 part count
	// for large tables on <= 48-core hosts when TargetMergedPartRows is left
	// automatic (0) and host/cgroup memory allows larger consolidated parts:
	// few enough parts to avoid cold file-open and dictionary duplication
	// overhead, while preserving fine sort-key zone-map pruning and multi-core
	// scan parallelism.
	globalSortAutoTargetDesiredParts = 32

	// globalSortAutoTargetMaxDesiredParts caps CPU-core-scaled target L1 part
	// counts on high-core hosts (e.g. 192-vCPU hosts -> (192*2)/3 = 128) so
	// per-part dictionary/regex/LIKE and scan fan-out keep all cores saturated
	// without over-fragmenting into thousands of tiny parts.
	globalSortAutoTargetMaxDesiredParts = 128

	// globalSortAutoTargetMaxRows caps automatic merged part row targets for
	// narrow / numeric-heavy schemas so single-part footprints remain bounded
	// and point-lookup zone-map selectivity stays high (exact multiple of
	// 8192-row granules).
	globalSortAutoTargetMaxRows = 4_096_000

	// globalSortAutoTargetMediumStringColsThreshold and
	// globalSortAutoTargetMediumStringMaxRows cap automatic part row targets
	// on schemas with moderate string-column fan-out (8..15 string columns) so
	// per-part string dictionaries stay safely below the 256 MiB compressed-
	// dictionary limit (exact multiple of 8192-row granules).
	globalSortAutoTargetMediumStringColsThreshold = 8
	globalSortAutoTargetMediumStringMaxRows       = 1_048_576 // 128 * 8192

	// globalSortAutoTargetWideStringColsThreshold and
	// globalSortAutoTargetWideStringMaxRows cap automatic part row targets on
	// wide string-heavy schemas (>= 16 string columns) across all host sizes
	// so single-column string dictionaries stay below the 256 MiB compressed-
	// dictionary limit (preserving FrontCoded/FSST + ZSTD), Phase-3 buckets
	// fit in RAM without spilling to disk, and multi-core per-part workloads
	// stay saturated (exact multiple of 8192-row granules).
	globalSortAutoTargetWideStringColsThreshold = 16
	globalSortAutoTargetWideStringMaxRows       = 786_432 // 96 * 8192

	// globalSortAutoTargetLowRAMMaxRows caps automatic target rows on
	// memory-constrained hosts/cgroups (effective auto budget <= 2 GiB, i.e.
	// <= 8 GiB RAM) so small instances never build oversized in-memory parts.
	globalSortAutoTargetLowRAMMaxRows = 512_000

	// globalSortAutoTargetLowRAMBudgetBytes is the raw auto budget threshold
	// (host/cgroup RAM / 4 = 2 GiB => 8 GiB RAM) at or below which automatic
	// target sizing stays conservatively capped by globalSortAutoTargetLowRAMMaxRows.
	globalSortAutoTargetLowRAMBudgetBytes int64 = 2 << 30

	// globalSortAutoTargetGranuleAlignRows aligns automatic targets above
	// DefaultTargetMergedPartRows to typed-column granule boundaries.
	globalSortAutoTargetGranuleAlignRows = 8192
)

// globalSortCgroupUnlimitedBytes treats cgroup v1/v2 memory limits at or above
// 1 EiB (e.g. Linux cgroup v1 unlimited sentinels near math.MaxInt64) as unbounded.
const globalSortCgroupUnlimitedBytes int64 = 1 << 60

// globalSortSpillStreamMaxRetainRawBufBytes caps per-worker spill read buffer
// retention across buckets so occasional wide uncompressed chunks do not stay
// pinned on the heap during Phase 3 sorting and encoding.
const globalSortSpillStreamMaxRetainRawBufBytes = 4 << 20

// compactBucketStrScratchMaxRetainBytes caps per-column string dictionary
// scratch retention after a bucket emission finishes.
const compactBucketStrScratchMaxRetainBytes = 512 << 10

// globalSortMergeDirectDisjointCompactions counts compactions that used the
// zero-spill disjoint-range direct fast path (observed in unit tests).
var globalSortMergeDirectDisjointCompactions atomic.Int64

// globalSortMergeDirectBudgetSpillRuns counts external runs spilled by
// processDirectGroup when runtime staged bytes (including document IDs) exceed
// perWorkerBudget.
var globalSortMergeDirectBudgetSpillRuns atomic.Int64

// globalSortMergePhase1ScatterSpillChunks counts spill chunks encoded and
// written to disk by Phase 1 scatter (partitionInsertOnlyPartsToSpill).
var globalSortMergePhase1ScatterSpillChunks atomic.Int64

// globalSortMergePhase1ScatterInMemCompactions counts compactions that used
// the bounded in-memory Phase 1 scatter fast path (observed in unit tests).
var globalSortMergePhase1ScatterInMemCompactions atomic.Int64

var errGlobalSortInMemBudgetExceeded = errors.New("collections: global sort-merge in-memory scatter budget exceeded")

// globalSortMergeMaxFanInOverride allows tests to force multi-pass external
// merge fan-in without creating >64 spill files.
var globalSortMergeMaxFanInOverride int

// globalSortScatterWorkersOverride allows tests to force a specific Phase 1
// scatter worker count (still capped by the source part count).
var globalSortScatterWorkersOverride int

// globalSortMergeBucketWorkersOverride allows tests to force a specific
// Phase 3 bucket worker count (still capped by the non-empty bucket count).
var globalSortMergeBucketWorkersOverride int

// globalSortSpillMaxFramePayloadBytesOverride allows tests to lower the target
// per-frame spill payload limit (clamped to globalSortSpillMaxFramePayloadBytes)
// to verify multi-frame spill splitting without multi-GiB fixtures.
var globalSortSpillMaxFramePayloadBytesOverride int64

func resolveGlobalSortSpillMaxFramePayloadBytes() int64 {
	limit := defaultGlobalSortSpillMaxFramePayloadBytes
	if v := globalSortSpillMaxFramePayloadBytesOverride; v > 0 {
		limit = v
	}
	if limit > globalSortSpillMaxFramePayloadBytes {
		limit = globalSortSpillMaxFramePayloadBytes
	}
	return limit
}

var (
	globalSortMergeBucketEmitTestHookMu sync.Mutex
	globalSortMergeBucketEmitTestHook   func(bucketIdx int) error
)

func setGlobalSortMergeBucketEmitTestHook(hook func(bucketIdx int) error) func() {
	globalSortMergeBucketEmitTestHookMu.Lock()
	prev := globalSortMergeBucketEmitTestHook
	globalSortMergeBucketEmitTestHook = hook
	globalSortMergeBucketEmitTestHookMu.Unlock()
	return func() {
		globalSortMergeBucketEmitTestHookMu.Lock()
		globalSortMergeBucketEmitTestHook = prev
		globalSortMergeBucketEmitTestHookMu.Unlock()
	}
}

func runGlobalSortMergeBucketEmitTestHook(bucketIdx int) error {
	globalSortMergeBucketEmitTestHookMu.Lock()
	hook := globalSortMergeBucketEmitTestHook
	globalSortMergeBucketEmitTestHookMu.Unlock()
	if hook == nil {
		return nil
	}
	return hook(bucketIdx)
}

func parseGlobalSortCgroupMemoryLimitBytes(raw string) int64 {
	s := strings.TrimSpace(raw)
	if s == "" || s == "max" {
		return 0
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil || v <= 0 || v >= globalSortCgroupUnlimitedBytes {
		return 0
	}
	return v
}

func readGlobalSortCgroupLimitFileWithReader(readFile func(string) ([]byte, error), p string) int64 {
	data, err := readFile(p)
	if err != nil {
		return 0
	}
	return parseGlobalSortCgroupMemoryLimitBytes(string(data))
}

func readGlobalSortCgroupLimitFile(p string) int64 {
	return readGlobalSortCgroupLimitFileWithReader(os.ReadFile, p)
}

func clampMinPositiveInt64(cur, candidate int64) int64 {
	if candidate <= 0 {
		return cur
	}
	if cur <= 0 || candidate < cur {
		return candidate
	}
	return cur
}

type globalSortCgroupMount struct {
	root       string
	mountPoint string
}

func unescapeGlobalSortMountInfoPath(s string) string {
	if !strings.ContainsRune(s, '\\') {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+3 < len(s) &&
			s[i+1] >= '0' && s[i+1] <= '7' &&
			s[i+2] >= '0' && s[i+2] <= '7' &&
			s[i+3] >= '0' && s[i+3] <= '7' {
			val := (s[i+1]-'0')*64 + (s[i+2]-'0')*8 + (s[i+3] - '0')
			b.WriteByte(val)
			i += 3
			continue
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

func splitASCIIFields(s string) []string {
	var fields []string
	i := 0
	for i < len(s) {
		for i < len(s) && (s[i] == ' ' || s[i] == '\t') {
			i++
		}
		if i >= len(s) {
			break
		}
		start := i
		for i < len(s) && s[i] != ' ' && s[i] != '\t' {
			i++
		}
		fields = append(fields, s[start:i])
	}
	return fields
}

func parseGlobalSortCgroupMounts(raw string) (v2Mounts, v1MemMounts []globalSortCgroupMount) {
	for _, line := range strings.Split(raw, "\n") {
		line = strings.Trim(line, " \t\r")
		if line == "" {
			continue
		}
		fields := splitASCIIFields(line)
		if len(fields) < 7 {
			continue
		}
		sep := -1
		for i := 6; i < len(fields); i++ {
			if fields[i] == "-" {
				sep = i
				break
			}
		}
		if sep < 0 || sep+1 >= len(fields) {
			continue
		}
		fstype := fields[sep+1]
		mountRoot := path.Clean("/" + unescapeGlobalSortMountInfoPath(fields[3]))
		mountPoint := path.Clean("/" + unescapeGlobalSortMountInfoPath(fields[4]))
		switch fstype {
		case "cgroup2":
			v2Mounts = append(v2Mounts, globalSortCgroupMount{root: mountRoot, mountPoint: mountPoint})
		case "cgroup":
			if sep+3 >= len(fields) {
				continue
			}
			for _, opt := range strings.Split(fields[sep+3], ",") {
				if opt == "memory" {
					v1MemMounts = append(v1MemMounts, globalSortCgroupMount{root: mountRoot, mountPoint: mountPoint})
					break
				}
			}
		}
	}
	return v2Mounts, v1MemMounts
}

func resolveGlobalSortCgroupDirUnderMount(m globalSortCgroupMount, procPath string) (string, bool) {
	cleanProc := path.Clean("/" + procPath)
	cleanRoot := path.Clean("/" + m.root)
	cleanMount := path.Clean("/" + m.mountPoint)
	if cleanRoot == "/" {
		return path.Join(cleanMount, strings.TrimPrefix(cleanProc, "/")), true
	}
	if cleanProc == cleanRoot {
		return cleanMount, true
	}
	if strings.HasPrefix(cleanProc, cleanRoot+"/") {
		return path.Join(cleanMount, strings.TrimPrefix(cleanProc, cleanRoot+"/")), true
	}
	return "", false
}

func walkGlobalSortCgroupLimit(readFile func(string) ([]byte, error), startDir, mountPoint, limitFile string) int64 {
	var limit int64
	cur := path.Clean(startDir)
	stop := path.Clean(mountPoint)
	for {
		limit = clampMinPositiveInt64(limit, readGlobalSortCgroupLimitFileWithReader(readFile, path.Join(cur, limitFile)))
		if cur == stop {
			break
		}
		parent := path.Dir(cur)
		if parent == cur || !strings.HasPrefix(cur, stop+"/") && stop != "/" {
			break
		}
		cur = parent
	}
	return limit
}

func detectGlobalSortCgroupMemoryLimitBytesWithReader(readFile func(string) ([]byte, error)) int64 {
	if readFile == nil {
		return 0
	}
	var v2Mounts, v1MemMounts []globalSortCgroupMount
	if mountData, err := readFile("/proc/self/mountinfo"); err == nil {
		v2Mounts, v1MemMounts = parseGlobalSortCgroupMounts(string(mountData))
	}
	var v2ProcPaths, v1MemProcPaths []string
	if procData, err := readFile("/proc/self/cgroup"); err == nil {
		for _, line := range strings.Split(string(procData), "\n") {
			line = strings.TrimSuffix(line, "\r")
			if line == "" {
				continue
			}
			parts := strings.SplitN(line, ":", 3)
			if len(parts) != 3 {
				continue
			}
			subsys, procPath := parts[1], path.Clean("/"+parts[2])
			if parts[0] == "0" && subsys == "" {
				v2ProcPaths = append(v2ProcPaths, procPath)
				continue
			}
			for _, ctrl := range strings.Split(subsys, ",") {
				if ctrl == "memory" {
					v1MemProcPaths = append(v1MemProcPaths, procPath)
					break
				}
			}
		}
	}

	var limit int64
	walkMounts := func(mounts []globalSortCgroupMount, procPaths []string, limitFile string) {
		for _, m := range mounts {
			matched := false
			for _, procPath := range procPaths {
				dir, ok := resolveGlobalSortCgroupDirUnderMount(m, procPath)
				if !ok {
					continue
				}
				matched = true
				limit = clampMinPositiveInt64(limit, walkGlobalSortCgroupLimit(readFile, dir, m.mountPoint, limitFile))
			}
			if !matched && len(procPaths) == 0 {
				limit = clampMinPositiveInt64(limit, readGlobalSortCgroupLimitFileWithReader(readFile, path.Join(m.mountPoint, limitFile)))
			}
		}
	}
	if len(v2Mounts) > 0 {
		walkMounts(v2Mounts, v2ProcPaths, "memory.max")
	} else {
		walkMounts([]globalSortCgroupMount{{root: "/", mountPoint: "/sys/fs/cgroup"}}, v2ProcPaths, "memory.max")
	}
	if len(v1MemMounts) > 0 {
		walkMounts(v1MemMounts, v1MemProcPaths, "memory.limit_in_bytes")
	} else {
		walkMounts([]globalSortCgroupMount{{root: "/", mountPoint: "/sys/fs/cgroup/memory"}}, v1MemProcPaths, "memory.limit_in_bytes")
	}
	return limit
}

func detectGlobalSortCgroupMemoryLimitBytes() int64 {
	if runtime.GOOS != "linux" {
		return 0
	}
	return detectGlobalSortCgroupMemoryLimitBytesWithReader(os.ReadFile)
}

func resolveGlobalSortRawAutoTotalBudgetBytes() int64 {
	return resolveGlobalSortRawAutoTotalBudgetBytesWithInputs(
		resolveInsertOnlyMergeWindowMemoryBudgetBytes(0),
		detectGlobalSortCgroupMemoryLimitBytes(),
	)
}

func resolveGlobalSortRawAutoTotalBudgetBytesWithInputs(rawAutoTotalBudget, cgroupMemLimitBytes int64) int64 {
	budget := rawAutoTotalBudget
	if cgroupMemLimitBytes > 0 {
		cgroupBudget := cgroupMemLimitBytes / 4
		if cgroupBudget < 1 {
			cgroupBudget = 1
		}
		if budget <= 0 || cgroupBudget < budget {
			budget = cgroupBudget
		}
	}
	return budget
}

func parseProcSelfLimitsMaxOpenFiles(raw string) int {
	for _, line := range strings.Split(raw, "\n") {
		if !strings.HasPrefix(line, "Max open files") {
			continue
		}
		rest := strings.TrimSpace(strings.TrimPrefix(line, "Max open files"))
		fields := strings.Fields(rest)
		if len(fields) == 0 || fields[0] == "unlimited" {
			return 0
		}
		v, err := strconv.ParseInt(fields[0], 10, 64)
		if err != nil || v <= 0 {
			return 0
		}
		if v > math.MaxInt32 {
			return math.MaxInt32
		}
		return int(v)
	}
	return 0
}

func detectGlobalSortProcessSoftNoFileLimit() int {
	if runtime.GOOS != "linux" {
		return 0
	}
	data, err := os.ReadFile("/proc/self/limits")
	if err != nil {
		return 0
	}
	return parseProcSelfLimitsMaxOpenFiles(string(data))
}

func resolveGlobalSortMergeMaxTotalFDs() int {
	return resolveGlobalSortMergeMaxTotalFDsWithInputs(runtime.GOOS, detectGlobalSortProcessSoftNoFileLimit())
}

func resolveGlobalSortMergeMaxTotalFDsWithInputs(goos string, softNoFileLimit int) int {
	budget := defaultGlobalSortMergeMaxTotalFDs
	if goos == "darwin" {
		budget = defaultGlobalSortMergeDarwinMaxTotalFDs
	}
	if softNoFileLimit > 0 {
		half := softNoFileLimit / 2
		if half < minGlobalSortMergeMaxTotalFDs {
			half = minGlobalSortMergeMaxTotalFDs
		}
		if half < budget {
			budget = half
		}
	}
	return budget
}

func resolveGlobalSortMergeMaxFanInWithInputs(bucketWorkers int, maxTotalFDs int) int {
	maxFanIn, _ := resolveGlobalSortMergeExternalFanInAndConcurrencyWithInputs(bucketWorkers, maxTotalFDs, 0)
	return maxFanIn
}

func resolveGlobalSortMergeExternalFanInAndConcurrencyWithInputs(
	bucketWorkers int,
	maxTotalFDs int,
	fanInOverride int,
) (maxFanIn int, maxConcurrentMergers int) {
	if bucketWorkers < 1 {
		bucketWorkers = 1
	}
	if maxTotalFDs < 3 {
		maxTotalFDs = 3
	}
	if fanInOverride >= 2 {
		maxFanIn = fanInOverride
	} else {
		// Reserve 1 FD per concurrent merger for the intermediate-pass output run
		// file so aggregate open input + output FDs stay <= maxTotalFDs.
		maxFanIn = (maxTotalFDs / bucketWorkers) - 1
		if maxFanIn > globalSortMergeMaxFanIn {
			maxFanIn = globalSortMergeMaxFanIn
		}
		if maxFanIn < 2 {
			maxFanIn = 2
		}
	}
	maxConcurrentMergers = maxTotalFDs / (maxFanIn + 1)
	if maxConcurrentMergers < 1 {
		maxConcurrentMergers = 1
	}
	if maxConcurrentMergers > bucketWorkers {
		maxConcurrentMergers = bucketWorkers
	}
	return maxFanIn, maxConcurrentMergers
}

func resolveGlobalSortMaxSpillBuckets(explicitMemBudget int64) int {
	if runtime.GOOS != "linux" {
		return globalSortMaxSpillBuckets
	}
	if softNoFile := detectGlobalSortProcessSoftNoFileLimit(); softNoFile > 0 && softNoFile < globalSortHighCoreMaxSpillBuckets*2 {
		return globalSortMaxSpillBuckets
	}
	budget := explicitMemBudget
	if budget <= 0 {
		budget = resolveGlobalSortRawAutoTotalBudgetBytes()
	}
	return resolveGlobalSortMaxSpillBucketsWithInputs(runtime.GOMAXPROCS(0), budget)
}

func resolveGlobalSortMaxSpillBucketsWithInputs(maxProcs int, rawAutoTotalBudget int64) int {
	if maxProcs >= globalSortHighCoreSpillMinProcs && rawAutoTotalBudget > globalSortHighRAMAutoBudgetThresholdBytes {
		return globalSortHighCoreMaxSpillBuckets
	}
	return globalSortMaxSpillBuckets
}

func resolveGlobalSortSpillWriterBufBytes(bucketCount int) int {
	if bucketCount > globalSortMaxSpillBuckets {
		return globalSortHighCoreSpillBufBytes
	}
	return globalSortSpillBufBytes
}

func resolveGlobalSortPhase3AutoTotalBudgetBytes(rawAutoTotalBudget int64) int64 {
	if rawAutoTotalBudget <= 0 {
		return rawAutoTotalBudget
	}
	// Keep <= 20 GiB hosts (rawAuto = hostRAM/4 <= 5 GiB) bounded at 2.5 GiB,
	// then scale continuously at rawAuto/2 above 5 GiB so 32 GB VMs reporting
	// ~30.7 GiB MemTotal (rawAuto ~7.68 GiB) get ~3.84 GiB instead of falling
	// off a discontinuity back to 2.5 GiB.
	if rawAutoTotalBudget <= maxGlobalSortPhase3AutoTotalBudgetBytes*2 {
		if rawAutoTotalBudget > maxGlobalSortPhase3AutoTotalBudgetBytes {
			return maxGlobalSortPhase3AutoTotalBudgetBytes
		}
		return rawAutoTotalBudget
	}
	scaled := rawAutoTotalBudget / 2
	if scaled > maxGlobalSortPhase3HighRAMAutoTotalBudgetBytes {
		scaled = maxGlobalSortPhase3HighRAMAutoTotalBudgetBytes
	}
	return scaled
}

func resolveGlobalSortScatterWorkers(explicitMemBudget int64, numParts int) int {
	var autoTotalBudget int64
	if explicitMemBudget <= 0 {
		autoTotalBudget = resolveGlobalSortRawAutoTotalBudgetBytes()
	}
	return resolveGlobalSortScatterWorkersWithInputs(
		explicitMemBudget,
		numParts,
		runtime.GOMAXPROCS(0),
		globalSortScatterWorkersOverride,
		autoTotalBudget,
	)
}

func resolveGlobalSortScatterWorkersWithInputs(
	explicitMemBudget int64,
	numParts int,
	maxProcs int,
	workersOverride int,
	autoTotalBudget int64,
) int {
	if numParts <= 0 {
		return 1
	}
	if maxProcs < 1 {
		maxProcs = 1
	}
	workers := maxProcs
	if workers > globalSortMaxWorkers {
		workers = globalSortMaxWorkers
	}
	if workersOverride > 0 {
		workers = workersOverride
	}
	if workers > numParts {
		workers = numParts
	}
	if workers < 1 {
		workers = 1
	}

	if workersOverride > 0 {
		return workers
	}
	if explicitMemBudget > 0 {
		maxByMem := explicitMemBudget / globalSortMergeMinPerWorkerBudgetBytes
		if maxByMem < 1 {
			maxByMem = 1
		}
		if maxByMem < int64(workers) {
			workers = int(maxByMem)
		}
		return workers
	}

	totalBudget := autoTotalBudget
	if totalBudget <= 0 {
		totalBudget = defaultGlobalSortMergeMemoryBudgetBytes
	}
	maxByMem := totalBudget / globalSortScatterAutoPerWorkerTargetBytes
	if maxByMem < 1 {
		maxByMem = 1
	}
	if maxByMem < int64(workers) {
		workers = int(maxByMem)
	}
	return workers
}

func estimateGlobalSortAutoTargetRowWorkingBytes(cols []ColumnStoreColumn) int64 {
	var fixedRowBytes int64 = 16
	var stringCols int64
	for i := range cols {
		switch cols[i].ValueType {
		case ColumnStoreValueInt64, ColumnStoreValueUint64, ColumnStoreValueDouble:
			fixedRowBytes += 8
		case ColumnStoreValueInt32, ColumnStoreValueUint32, ColumnStoreValueFloat32:
			fixedRowBytes += 4
		case ColumnStoreValueString:
			fixedRowBytes += 4
			stringCols++
		case ColumnStoreValueInt16, ColumnStoreValueUint16:
			fixedRowBytes += 2
		case ColumnStoreValueInt8, ColumnStoreValueUint8, ColumnStoreValueBool:
			fixedRowBytes += 1
		default:
			fixedRowBytes += 64
		}
	}
	// Conservatively account for live bucket storage + concurrent emitter
	// staging (~2.5x fixed row width), sort index scratch (~68B/row), and
	// amortized per-string-column dictionary/arena + double-packed emit
	// staging (~40B/col/row).
	working := saturatingAddInt64((fixedRowBytes*5)/2+68, saturatingMulInt64(stringCols, 40))
	if working < 128 {
		working = 128
	}
	return working
}

func countGlobalSortAutoTargetStringCols(cols []ColumnStoreColumn) int {
	stringCols := 0
	for i := range cols {
		switch cols[i].ValueType {
		case ColumnStoreValueString, ColumnStoreValueStringList:
			stringCols++
		}
	}
	return stringCols
}

func resolveGlobalSortAutoTargetDesiredParts(maxProcs int) int64 {
	desired := int64(globalSortAutoTargetDesiredParts)
	if maxProcs > globalSortAutoTargetDesiredParts {
		scaled := int64(globalSortAutoTargetMaxDesiredParts)
		if int64(maxProcs) <= math.MaxInt64/2 {
			scaled = (int64(maxProcs) * 2) / 3
		}
		if scaled > desired {
			desired = scaled
		}
	}
	if desired > globalSortAutoTargetMaxDesiredParts {
		desired = globalSortAutoTargetMaxDesiredParts
	}
	return desired
}

// resolveGlobalSortSplitThreshold returns the maximum row count a single
// global-sort bucket may reach before Phase 3 splits it into targetRows-sized
// parts.
//
// Preserving 1.5x quantile-sampling skew headroom above the automatic ceiling
// (maxSplit = (maxRows * 3) / 2) is intentional and required: normal quantile
// sampling variance across sort keys produces buckets moderately above
// targetRows (e.g. +1..+25%). Clamping splitThreshold to maxRows itself
// removes all skew headroom when targetRows == maxRows and chops every
// slightly-heavy bucket into (targetRows, tiny remainder) fragment parts,
// inflating part counts, multi-core scan waves, and disk size.
func resolveGlobalSortSplitThreshold(targetRows int, autoTarget bool, cols []ColumnStoreColumn) int {
	if targetRows <= 0 {
		return 1
	}
	var st int64
	if int64(targetRows) > math.MaxInt64/3 {
		st = math.MaxInt64
	} else {
		st = (int64(targetRows) * 3) / 2
	}
	if st <= int64(targetRows) {
		if int64(targetRows) < math.MaxInt64 {
			st = int64(targetRows) + 1
		} else {
			st = math.MaxInt64
		}
	}
	if autoTarget {
		maxRows := resolveGlobalSortAutoTargetMaxRows(cols)
		if maxRows > 0 {
			var maxSplit int64
			if maxRows > math.MaxInt64/3 {
				maxSplit = math.MaxInt64
			} else {
				maxSplit = (maxRows * 3) / 2
			}
			if maxSplit <= maxRows && maxRows < math.MaxInt64 {
				maxSplit = maxRows + 1
			}
			if st > maxSplit {
				st = maxSplit
			}
		}
	}
	if st < int64(targetRows) {
		st = int64(targetRows)
	}
	if st > math.MaxInt {
		return math.MaxInt
	}
	return int(st)
}

func resolveGlobalSortAutoTargetMaxRows(cols []ColumnStoreColumn) int64 {
	stringCols := countGlobalSortAutoTargetStringCols(cols)
	switch {
	case stringCols >= globalSortAutoTargetWideStringColsThreshold:
		return globalSortAutoTargetWideStringMaxRows
	case stringCols >= globalSortAutoTargetMediumStringColsThreshold:
		return globalSortAutoTargetMediumStringMaxRows
	default:
		return globalSortAutoTargetMaxRows
	}
}

func resolveGlobalSortPhase3MaxPerWorkerBudgetBytes(totalBudget int64) int64 {
	maxPerWorker := int64(defaultGlobalSortMergeMemoryBudgetBytes)
	if totalBudget <= maxGlobalSortPhase3AutoTotalBudgetBytes {
		return maxPerWorker
	}
	// Smoothly ramp the automatic per-worker ceiling with slope 1 from
	// 512 MiB at totalBudget = 2.5 GiB (20 GiB host) to 2 GiB at
	// totalBudget = 4 GiB (32 GiB host), preserving full 2 GiB direct-
	// compaction and per-worker eligibility on all >= 32 GiB hosts without
	// a 4x jump across 2.5 GiB.
	const highRAMTransitionTotalBytes = maxGlobalSortPhase3AutoTotalBudgetBytes +
		(maxGlobalSortPhase3HighRAMPerWorkerBudgetBytes - defaultGlobalSortMergeMemoryBudgetBytes)
	if totalBudget <= highRAMTransitionTotalBytes {
		return maxPerWorker + (totalBudget - maxGlobalSortPhase3AutoTotalBudgetBytes)
	}
	// Above 4 GiB Phase 3 totalBudget (> 32 GiB host RAM), continue ramping
	// continuously at totalBudget/2 (2 GiB -> 4 GiB at 64 GiB RAM -> 8 GiB at
	// >= 128 GiB RAM) so consolidated wide parts (2M-4M rows) stay in RAM
	// without spurious external spills or early part splits.
	scaled := totalBudget / 2
	if scaled > maxGlobalSortPhase3VeryHighRAMPerWorkerBudgetBytes {
		scaled = maxGlobalSortPhase3VeryHighRAMPerWorkerBudgetBytes
	}
	return scaled
}

func resolveAutoTargetMergedPartRows(totalRows int, cols []ColumnStoreColumn, explicitMemBudget int64) int {
	var rawAutoTotalBudget int64
	if explicitMemBudget <= 0 {
		rawAutoTotalBudget = resolveGlobalSortRawAutoTotalBudgetBytes()
	}
	return resolveAutoTargetMergedPartRowsWithInputsAndProcs(totalRows, cols, explicitMemBudget, rawAutoTotalBudget, runtime.GOMAXPROCS(0))
}

func resolveAutoTargetMergedPartRowsWithInputs(
	totalRows int,
	cols []ColumnStoreColumn,
	explicitMemBudget int64,
	rawAutoTotalBudget int64,
) int {
	return resolveAutoTargetMergedPartRowsWithInputsAndProcs(totalRows, cols, explicitMemBudget, rawAutoTotalBudget, runtime.GOMAXPROCS(0))
}

func resolveAutoTargetMergedPartRowsWithInputsAndProcs(
	totalRows int,
	cols []ColumnStoreColumn,
	explicitMemBudget int64,
	rawAutoTotalBudget int64,
	maxProcs int,
) int {
	if totalRows <= DefaultTargetMergedPartRows {
		return DefaultTargetMergedPartRows
	}
	desiredParts := resolveGlobalSortAutoTargetDesiredParts(maxProcs)
	schemaMaxRows := resolveGlobalSortAutoTargetMaxRows(cols)
	scaleTarget := (int64(totalRows)-1)/desiredParts + 1
	if scaleTarget < DefaultTargetMergedPartRows {
		scaleTarget = DefaultTargetMergedPartRows
	}
	if scaleTarget > schemaMaxRows {
		scaleTarget = schemaMaxRows
	}

	var (
		partBudget int64
		lowRAM     bool
	)
	if explicitMemBudget > 0 {
		partBudget = explicitMemBudget / 2
		lowRAM = explicitMemBudget <= globalSortAutoTargetLowRAMBudgetBytes
	} else {
		if rawAutoTotalBudget <= 0 {
			return DefaultTargetMergedPartRows
		}
		phase3Budget := resolveGlobalSortPhase3AutoTotalBudgetBytes(rawAutoTotalBudget)
		maxPerWorker := resolveGlobalSortPhase3MaxPerWorkerBudgetBytes(phase3Budget)
		partBudget = phase3Budget / 2
		if partBudget > maxPerWorker {
			partBudget = maxPerWorker
		}
		lowRAM = rawAutoTotalBudget <= globalSortAutoTargetLowRAMBudgetBytes
	}
	if partBudget <= 0 {
		return DefaultTargetMergedPartRows
	}

	rowWorking := estimateGlobalSortAutoTargetRowWorkingBytes(cols)
	memCapRows := partBudget / rowWorking
	target := scaleTarget
	if memCapRows < target {
		target = memCapRows
	}
	if lowRAM && target > globalSortAutoTargetLowRAMMaxRows {
		target = globalSortAutoTargetLowRAMMaxRows
	}
	if target <= DefaultTargetMergedPartRows {
		return DefaultTargetMergedPartRows
	}
	aligned := (target / globalSortAutoTargetGranuleAlignRows) * globalSortAutoTargetGranuleAlignRows
	if aligned < DefaultTargetMergedPartRows {
		return DefaultTargetMergedPartRows
	}
	target = aligned
	if target > schemaMaxRows {
		target = schemaMaxRows
	}
	return int(target)
}

func estimateGlobalSortBucketWorkerPeakBytes(cols []ColumnStoreColumn, targetRows int) int64 {
	return estimateGlobalSortBucketWorkerPeakBytesWithCap(cols, targetRows, maxGlobalSortPhase3HighRAMPerWorkerBudgetBytes)
}

func estimateGlobalSortBucketWorkerPeakBytesWithCap(cols []ColumnStoreColumn, targetRows int, capBytes int64) int64 {
	if len(cols) == 0 || targetRows <= 0 {
		return globalSortMergeAutoPerWorkerTargetBytes
	}
	if capBytes < globalSortMergeAutoPerWorkerTargetBytes {
		capBytes = globalSortMergeAutoPerWorkerTargetBytes
	}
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
	// Each Phase 3 bucket worker concurrently retains curBucket, batchScratch,
	// and the in-flight ColumnPartImage builder (plus dictionary / AutoCodec
	// scratch for wide string-heavy schemas).
	rowScale := fixedRowBytes * 2
	var rowBytes int64
	if int64(targetRows) > capBytes/rowScale {
		rowBytes = capBytes
	} else {
		rowBytes = int64(targetRows) * rowScale
	}
	colBytes := int64(len(cols)) * (4 << 20)
	est := rowBytes + colBytes
	if est < rowBytes || est > capBytes {
		est = capBytes
	}
	workingEst := saturatingMulInt64(int64(targetRows), estimateGlobalSortAutoTargetRowWorkingBytes(cols))
	if capBytes > maxGlobalSortPhase3HighRAMPerWorkerBudgetBytes {
		// On > 32 GiB hosts where per-worker budgets can exceed 2 GiB, reserve
		// 1.5x targetRows working-set headroom (matching splitThreshold =
		// targetRows*3/2) so skewed wide string buckets stay in RAM during
		// Phase 3 sort+emit without triggering external spill runs while inner
		// per-column workers keep all CPU cores saturated.
		workingEst = saturatingAddInt64(workingEst, workingEst/2)
	}
	if workingEst > capBytes {
		workingEst = capBytes
	}
	if workingEst > est {
		est = workingEst
	}
	if est < globalSortMergeAutoPerWorkerTargetBytes {
		return globalSortMergeAutoPerWorkerTargetBytes
	}
	return est
}

func resolveGlobalSortMergeBucketWorkersAndBudget(explicitMemBudget int64, nonEmptyBuckets int) (int, int64) {
	return resolveGlobalSortMergeBucketWorkersAndBudgetForSchema(explicitMemBudget, nonEmptyBuckets, nil, 0)
}

func resolveGlobalSortMergeBucketWorkersAndBudgetForSchema(explicitMemBudget int64, nonEmptyBuckets int, cols []ColumnStoreColumn, targetRows int) (int, int64) {
	var rawAutoTotalBudget int64
	if explicitMemBudget <= 0 {
		rawAutoTotalBudget = resolveGlobalSortRawAutoTotalBudgetBytes()
	}
	return resolveGlobalSortMergeBucketWorkersAndBudgetForSchemaWithInputs(
		explicitMemBudget,
		nonEmptyBuckets,
		runtime.GOMAXPROCS(0),
		globalSortMergeBucketWorkersOverride,
		rawAutoTotalBudget,
		cols,
		targetRows,
	)
}

func resolveGlobalSortMergeBucketWorkersAndBudgetForSchemaWithInputs(
	explicitMemBudget int64,
	nonEmptyBuckets int,
	maxProcs int,
	workersOverride int,
	rawAutoTotalBudget int64,
	cols []ColumnStoreColumn,
	targetRows int,
) (int, int64) {
	autoTotalBudget := rawAutoTotalBudget
	if explicitMemBudget <= 0 {
		autoTotalBudget = resolveGlobalSortPhase3AutoTotalBudgetBytes(rawAutoTotalBudget)
	}
	peakCap := maxGlobalSortPhase3HighRAMPerWorkerBudgetBytes
	if explicitMemBudget <= 0 {
		if highCap := resolveGlobalSortPhase3MaxPerWorkerBudgetBytes(autoTotalBudget); highCap > peakCap {
			peakCap = highCap
		}
	}
	return resolveGlobalSortMergeBucketWorkersAndBudgetWithTargetInputs(
		explicitMemBudget,
		nonEmptyBuckets,
		maxProcs,
		workersOverride,
		autoTotalBudget,
		estimateGlobalSortBucketWorkerPeakBytesWithCap(cols, targetRows, peakCap),
	)
}

func resolveGlobalSortMergeBucketWorkersAndBudgetWithInputs(
	explicitMemBudget int64,
	nonEmptyBuckets int,
	maxProcs int,
	workersOverride int,
	autoTotalBudget int64,
) (int, int64) {
	return resolveGlobalSortMergeBucketWorkersAndBudgetWithTargetInputs(
		explicitMemBudget,
		nonEmptyBuckets,
		maxProcs,
		workersOverride,
		autoTotalBudget,
		globalSortMergeAutoPerWorkerTargetBytes,
	)
}

func resolveGlobalSortMergeBucketWorkersAndBudgetWithTargetInputs(
	explicitMemBudget int64,
	nonEmptyBuckets int,
	maxProcs int,
	workersOverride int,
	autoTotalBudget int64,
	autoPerWorkerTargetBytes int64,
) (int, int64) {
	if nonEmptyBuckets <= 0 {
		return 1, defaultGlobalSortMergeMemoryBudgetBytes
	}
	if maxProcs < 1 {
		maxProcs = 1
	}
	workers := maxProcs
	if workers > globalSortMergeMaxBucketWorkers {
		workers = globalSortMergeMaxBucketWorkers
	}
	if workersOverride > 0 {
		workers = workersOverride
	}
	if workers > nonEmptyBuckets {
		workers = nonEmptyBuckets
	}
	if workers < 1 {
		workers = 1
	}

	if explicitMemBudget > 0 {
		if workersOverride <= 0 {
			maxByMem := explicitMemBudget / globalSortMergeMinPerWorkerBudgetBytes
			if maxByMem < 1 {
				maxByMem = 1
			}
			if maxByMem < int64(workers) {
				workers = int(maxByMem)
			}
		}
		perWorkerBudget := explicitMemBudget / int64(workers)
		if perWorkerBudget < 1 {
			perWorkerBudget = 1
		}
		return workers, perWorkerBudget
	}

	totalBudget := autoTotalBudget
	if totalBudget <= 0 {
		totalBudget = defaultGlobalSortMergeMemoryBudgetBytes
	}
	if autoPerWorkerTargetBytes < globalSortMergeAutoPerWorkerTargetBytes {
		autoPerWorkerTargetBytes = globalSortMergeAutoPerWorkerTargetBytes
	}
	if workersOverride <= 0 {
		maxByMem := totalBudget / autoPerWorkerTargetBytes
		if maxByMem < 1 {
			maxByMem = 1
		}
		if maxByMem < int64(workers) {
			workers = int(maxByMem)
		}
	}
	perWorkerBudget := totalBudget / int64(workers)
	maxPerWorker := int64(defaultGlobalSortMergeMemoryBudgetBytes)
	if totalBudget > maxGlobalSortPhase3AutoTotalBudgetBytes {
		// Smoothly ramp the automatic per-worker ceiling with slope 1 from
		// 512 MiB at totalBudget = 2.5 GiB (20 GiB host) to 2 GiB at
		// totalBudget = 4 GiB (32 GiB host), preserving full 2 GiB direct-
		// compaction and per-worker eligibility on all >= 32 GiB hosts without
		// a 4x jump across 2.5 GiB.
		excess := totalBudget - maxGlobalSortPhase3AutoTotalBudgetBytes
		if excess >= maxGlobalSortPhase3HighRAMPerWorkerBudgetBytes-maxPerWorker {
			maxPerWorker = maxGlobalSortPhase3HighRAMPerWorkerBudgetBytes
		} else {
			maxPerWorker += excess
		}
		// Only expand above 2 GiB on > 32 GiB hosts when the schema+targetRows
		// working-set estimate (autoPerWorkerTargetBytes) actually needs it,
		// capped by resolveGlobalSortPhase3MaxPerWorkerBudgetBytes(totalBudget).
		if autoPerWorkerTargetBytes > maxPerWorker {
			highCap := resolveGlobalSortPhase3MaxPerWorkerBudgetBytes(totalBudget)
			if autoPerWorkerTargetBytes < highCap {
				maxPerWorker = autoPerWorkerTargetBytes
			} else if highCap > maxPerWorker {
				maxPerWorker = highCap
			}
		}
	}
	if perWorkerBudget > maxPerWorker {
		perWorkerBudget = maxPerWorker
	}
	if perWorkerBudget < 1 {
		perWorkerBudget = 1
	}
	return workers, perWorkerBudget
}

func estimateGlobalSortExplicitAutoBucketWorkerTargetBytes(cols []ColumnStoreColumn, targetRows int) int64 {
	if len(cols) == 0 || targetRows <= 0 {
		return globalSortMergeMinPerWorkerBudgetBytes
	}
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
	rowBytes := saturatingMulInt64(int64(targetRows), fixedRowBytes*2)
	colBytes := saturatingMulInt64(int64(len(cols)), 4<<20)
	est := saturatingAddInt64(rowBytes, colBytes)
	workingEst := saturatingMulInt64(int64(targetRows), estimateGlobalSortAutoTargetRowWorkingBytes(cols))
	workingEst = saturatingAddInt64(workingEst, workingEst/2)
	if workingEst > est {
		est = workingEst
	}
	if est < globalSortMergeMinPerWorkerBudgetBytes {
		return globalSortMergeMinPerWorkerBudgetBytes
	}
	return est
}

func resolveGlobalSortDiskPhase3BucketWorkersAndBudgetForSchema(
	explicitMemBudget int64,
	nonEmptyBuckets int,
	cols []ColumnStoreColumn,
	targetRows int,
	autoTarget bool,
) (int, int64) {
	var rawAutoTotalBudget int64
	if explicitMemBudget <= 0 {
		rawAutoTotalBudget = resolveGlobalSortRawAutoTotalBudgetBytes()
	}
	return resolveGlobalSortDiskPhase3BucketWorkersAndBudgetForSchemaWithInputs(
		explicitMemBudget,
		nonEmptyBuckets,
		runtime.GOMAXPROCS(0),
		globalSortMergeBucketWorkersOverride,
		rawAutoTotalBudget,
		cols,
		targetRows,
		autoTarget,
	)
}

func resolveGlobalSortDiskPhase3BucketWorkersAndBudgetForSchemaWithInputs(
	explicitMemBudget int64,
	nonEmptyBuckets int,
	maxProcs int,
	workersOverride int,
	rawAutoTotalBudget int64,
	cols []ColumnStoreColumn,
	targetRows int,
	autoTarget bool,
) (int, int64) {
	if explicitMemBudget <= 0 || !autoTarget || workersOverride > 0 {
		return resolveGlobalSortMergeBucketWorkersAndBudgetForSchemaWithInputs(
			explicitMemBudget,
			nonEmptyBuckets,
			maxProcs,
			workersOverride,
			rawAutoTotalBudget,
			cols,
			targetRows,
		)
	}
	if nonEmptyBuckets <= 0 {
		return 1, defaultGlobalSortMergeMemoryBudgetBytes
	}
	if maxProcs < 1 {
		maxProcs = 1
	}
	workers := maxProcs
	if workers > globalSortMergeMaxBucketWorkers {
		workers = globalSortMergeMaxBucketWorkers
	}
	if workers > nonEmptyBuckets {
		workers = nonEmptyBuckets
	}
	if workers < 1 {
		workers = 1
	}
	perWorkerTarget := estimateGlobalSortExplicitAutoBucketWorkerTargetBytes(cols, targetRows)
	maxByMem := explicitMemBudget / perWorkerTarget
	if maxByMem < 1 {
		maxByMem = 1
	}
	if maxByMem < int64(workers) {
		workers = int(maxByMem)
	}
	perWorkerBudget := explicitMemBudget / int64(workers)
	if perWorkerBudget < 1 {
		perWorkerBudget = 1
	}
	return workers, perWorkerBudget
}

// globalSortMergeIntermediatePasses counts intermediate merge passes executed
// by mergeExternalRunBatchToRunFile (observed in unit tests).
var globalSortMergeIntermediatePasses atomic.Int64

type globalSortKeyAtom struct {
	isNull    bool
	isFloat64 bool
	isString  bool
	isUint64  bool
	i64       int64
	u64       uint64
	f64       float64
	str       string
}

func compareGlobalSortKeyAtom(a, b globalSortKeyAtom, dir ColumnSortDirection) int {
	if a.isNull || b.isNull {
		// NULLs and missing values always sort LAST regardless of ASC/DESC,
		// matching compareOrderByCells in collections/column_store_orderby.go.
		if a.isNull && b.isNull {
			return 0
		}
		if a.isNull {
			return 1
		}
		return -1
	}
	var cmp int
	if a.isFloat64 {
		nanA, nanB := math.IsNaN(a.f64), math.IsNaN(b.f64)
		if nanA || nanB {
			if nanA && nanB {
				cmp = 0
			} else if nanA {
				cmp = 1
			} else {
				cmp = -1
			}
		} else {
			fa, fb := a.f64, b.f64
			if fa == 0 {
				fa = 0
			}
			if fb == 0 {
				fb = 0
			}
			if fa < fb {
				cmp = -1
			} else if fa > fb {
				cmp = 1
			}
		}
	} else if a.isString {
		if a.str < b.str {
			cmp = -1
		} else if a.str > b.str {
			cmp = 1
		}
	} else if a.isUint64 {
		if a.u64 < b.u64 {
			cmp = -1
		} else if a.u64 > b.u64 {
			cmp = 1
		}
	} else {
		if a.i64 < b.i64 {
			cmp = -1
		} else if a.i64 > b.i64 {
			cmp = 1
		}
	}
	if cmp != 0 && dir == ColumnSortDescending {
		return -cmp
	}
	return cmp
}

func compareGlobalSortKey(a, b []globalSortKeyAtom, dirs []ColumnSortDirection) int {
	for i := range dirs {
		if cmp := compareGlobalSortKeyAtom(a[i], b[i], dirs[i]); cmp != 0 {
			return cmp
		}
	}
	return 0
}

func findGlobalSortBucket(splitters [][]globalSortKeyAtom, dirs []ColumnSortDirection, key []globalSortKeyAtom) int {
	lo, hi := 0, len(splitters)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if compareGlobalSortKey(key, splitters[mid], dirs) < 0 {
			hi = mid
		} else {
			lo = mid + 1
		}
	}
	return lo
}

func globalSortAtomFromProjectedSlice(col *ProjectedColumnSlice, valueType ColumnStoreValueType, rowIdx int) (globalSortKeyAtom, error) {
	if col.Valid != nil && !col.Valid[rowIdx] {
		return globalSortKeyAtom{isNull: true}, nil
	}
	switch col.Kind {
	case ProjectedColumnInt64:
		switch valueType {
		case ColumnStoreValueUint64, ColumnStoreValueUint32, ColumnStoreValueUint16, ColumnStoreValueUint8:
			return globalSortKeyAtom{isUint64: true, u64: uint64(col.Int64s[rowIdx])}, nil
		default:
			return globalSortKeyAtom{i64: col.Int64s[rowIdx]}, nil
		}
	case ProjectedColumnFloat64:
		return globalSortKeyAtom{isFloat64: true, f64: col.Float64s[rowIdx]}, nil
	case ProjectedColumnBool:
		var v int64
		if col.Bools[rowIdx] {
			v = 1
		}
		return globalSortKeyAtom{i64: v}, nil
	case ProjectedColumnString:
		if col.DictBytes != nil || col.Dict != nil || len(col.DictOffsets) > 1 {
			var code int64
			if len(col.DictCodesU32) > rowIdx {
				code = int64(col.DictCodesU32[rowIdx])
			} else if len(col.DictCodes) > rowIdx {
				code = col.DictCodes[rowIdx]
			} else {
				code = -1
			}
			if col.DictBytes != nil {
				if code >= 0 && int(code) < len(col.DictBytes) {
					return globalSortKeyAtom{isString: true, str: string(col.DictBytes[code])}, nil
				}
				return globalSortKeyAtom{isString: true}, nil
			}
			if col.Dict != nil {
				if code >= 0 && int(code) < len(col.Dict) {
					return globalSortKeyAtom{isString: true, str: col.Dict[code]}, nil
				}
				return globalSortKeyAtom{isString: true}, nil
			}
			if code >= 0 && int(code)+1 < len(col.DictOffsets) {
				start, end := col.DictOffsets[code], col.DictOffsets[code+1]
				return globalSortKeyAtom{isString: true, str: string(col.DictArena[start:end])}, nil
			}
			return globalSortKeyAtom{isString: true}, nil
		}
		return globalSortKeyAtom{isString: true, str: col.Strings[rowIdx]}, nil
	default:
		return globalSortKeyAtom{}, fmt.Errorf("collections: global sort-merge unsupported projected sort-key kind %d", col.Kind)
	}
}

func globalSortAtomFromDeclaredValue(v columnDeclaredValue) (globalSortKeyAtom, error) {
	if !v.Present || v.Null {
		return globalSortKeyAtom{isNull: true}, nil
	}
	switch v.Type {
	case ColumnStoreValueInt64:
		return globalSortKeyAtom{i64: v.Int64}, nil
	case ColumnStoreValueInt32:
		return globalSortKeyAtom{i64: int64(v.Int32)}, nil
	case ColumnStoreValueInt16:
		return globalSortKeyAtom{i64: int64(v.Int16)}, nil
	case ColumnStoreValueInt8:
		return globalSortKeyAtom{i64: int64(v.Int8)}, nil
	case ColumnStoreValueUint64:
		return globalSortKeyAtom{isUint64: true, u64: v.Uint64}, nil
	case ColumnStoreValueUint32:
		return globalSortKeyAtom{isUint64: true, u64: uint64(v.Uint32)}, nil
	case ColumnStoreValueUint16:
		return globalSortKeyAtom{isUint64: true, u64: uint64(v.Uint16)}, nil
	case ColumnStoreValueUint8:
		return globalSortKeyAtom{isUint64: true, u64: uint64(v.Uint8)}, nil
	case ColumnStoreValueDouble:
		return globalSortKeyAtom{isFloat64: true, f64: v.Double}, nil
	case ColumnStoreValueFloat32:
		return globalSortKeyAtom{isFloat64: true, f64: float64(v.Float32)}, nil
	case ColumnStoreValueBool:
		var b int64
		if v.Bool {
			b = 1
		}
		return globalSortKeyAtom{i64: b}, nil
	case ColumnStoreValueString:
		return globalSortKeyAtom{isString: true, str: v.String}, nil
	default:
		return globalSortKeyAtom{}, fmt.Errorf("collections: global sort-merge unsupported sort-key value type %q", v.Type)
	}
}

// hashCompactBytes computes a fast, allocation-free 64-bit hash for byte slices
// stored in pointer-free compaction string arenas.
func hashCompactBytes(b []byte) uint64 {
	const (
		c1 = 0x9e3779b97f4a7c15
		c2 = 0xbf58476d1ce4e5b9
		c3 = 0x94d049bb133111eb
	)
	h := uint64(len(b)) ^ c1
	i := 0
	for ; i+8 <= len(b); i += 8 {
		k := binary.LittleEndian.Uint64(b[i:])
		k *= c2
		k ^= k >> 30
		k *= c3
		h ^= k
		h = (h<<27|h>>37)*c1 + 0x52dce729
	}
	if i < len(b) {
		var tail uint64
		for shift := uint(0); i < len(b); i, shift = i+1, shift+8 {
			tail |= uint64(b[i]) << shift
		}
		tail *= c2
		tail ^= tail >> 30
		tail *= c3
		h ^= tail
	}
	h ^= h >> 30
	h *= c2
	h ^= h >> 27
	h *= c3
	h ^= h >> 31
	return h
}

// compactStringDictArena stores unique strings for one bucket column in a
// 100% pointer-free contiguous byte arena + uint32 offsets + open-addressing
// hash table (slot = code+1, 0 = empty). This eliminates per-string heap
// allocations and GC pointer scanning of []string and map[string]uint32.
type compactStringDictArena struct {
	arena     []byte
	offsets   []uint32 // len = numUnique + 1; entry c is arena[offsets[c]:offsets[c+1]]
	hashes    []uint64 // len = numUnique; cached 64-bit hash per entry
	slots     []uint32 // power-of-2 open-addressing table storing code+1 (0 = empty)
	mask      uint32
	tableLive bool
}

func (d *compactStringDictArena) init() {
	if len(d.offsets) == 0 {
		d.offsets = append(d.offsets, 0)
	}
}

func (d *compactStringDictArena) count() int {
	if len(d.offsets) <= 1 {
		return 0
	}
	return len(d.offsets) - 1
}

func (d *compactStringDictArena) bytesAt(code uint32) []byte {
	start := d.offsets[code]
	end := d.offsets[code+1]
	return d.arena[start:end]
}

func (d *compactStringDictArena) stringAt(code uint32) string {
	return string(d.bytesAt(code))
}

func (d *compactStringDictArena) stringViewAt(code uint32) string {
	raw := d.bytesAt(code)
	if len(raw) == 0 {
		return ""
	}
	return unsafe.String(unsafe.SliceData(raw), len(raw))
}

func (d *compactStringDictArena) estimatedBytes() int64 {
	total := int64(len(d.arena)) + int64(len(d.offsets))*4 + int64(len(d.hashes))*8
	if d.tableLive {
		total += int64(len(d.slots)) * 4
	}
	return total
}

func (d *compactStringDictArena) capacityBytes() int64 {
	return int64(cap(d.arena)) + int64(cap(d.offsets))*4 + int64(cap(d.hashes))*8 + int64(cap(d.slots))*4
}

func (d *compactStringDictArena) ensureTableFor(minEntries int) {
	need := 64
	for need*2 < minEntries*3 {
		need <<= 1
	}
	if d.tableLive && len(d.slots) >= need {
		return
	}
	if cap(d.slots) >= need {
		d.slots = d.slots[:need]
		clear(d.slots)
	} else {
		d.slots = make([]uint32, need)
	}
	d.mask = uint32(need - 1)
	d.tableLive = true
	for code, h := range d.hashes {
		pos := uint32(h) & d.mask
		for d.slots[pos] != 0 {
			pos = (pos + 1) & d.mask
		}
		d.slots[pos] = uint32(code) + 1
	}
}

func (d *compactStringDictArena) intern(b []byte) (uint32, bool, error) {
	if len(d.offsets) == 0 {
		d.offsets = append(d.offsets, 0)
	}
	n := len(d.offsets) - 1
	if !d.tableLive || (n+1)*3 >= len(d.slots)*2 {
		d.ensureTableFor(n + 1)
	}
	h := hashCompactBytes(b)
	mask := d.mask
	slots := d.slots
	arena := d.arena
	offsets := d.offsets
	hashes := d.hashes
	pos := uint32(h) & mask
	for {
		entry := slots[pos]
		if entry == 0 {
			code := uint32(n)
			if uint64(len(arena))+uint64(len(b)) > math.MaxUint32 {
				return 0, false, fmt.Errorf("collections: global sort-merge string arena exceeds uint32 offset capacity")
			}
			if code >= math.MaxUint32-1 {
				return 0, false, fmt.Errorf("collections: global sort-merge string dictionary exceeds uint32 code capacity")
			}
			d.arena = append(d.arena, b...)
			d.offsets = append(d.offsets, uint32(len(d.arena)))
			d.hashes = append(d.hashes, h)
			slots[pos] = code + 1
			return code, true, nil
		}
		code := entry - 1
		if hashes[code] == h {
			start := offsets[code]
			end := offsets[code+1]
			if bytes.Equal(arena[start:end], b) {
				return code, false, nil
			}
		}
		pos = (pos + 1) & mask
	}
}

// appendUnique inserts a string guaranteed not to exist in d yet (e.g., from a
// deduplicated first spill chunk's local dictionary), avoiding bytes.Equal
// probes while populating the open-addressing hash table for subsequent chunks.
func (d *compactStringDictArena) appendUnique(b []byte) (uint32, error) {
	if len(d.offsets) == 0 {
		d.offsets = append(d.offsets, 0)
	}
	n := len(d.offsets) - 1
	if !d.tableLive || (n+1)*3 >= len(d.slots)*2 {
		d.ensureTableFor(n + 1)
	}
	code := uint32(n)
	if uint64(len(d.arena))+uint64(len(b)) > math.MaxUint32 {
		return 0, fmt.Errorf("collections: global sort-merge string arena exceeds uint32 offset capacity")
	}
	if code >= math.MaxUint32-1 {
		return 0, fmt.Errorf("collections: global sort-merge string dictionary exceeds uint32 code capacity")
	}
	h := hashCompactBytes(b)
	d.arena = append(d.arena, b...)
	d.offsets = append(d.offsets, uint32(len(d.arena)))
	d.hashes = append(d.hashes, h)
	mask := d.mask
	slots := d.slots
	pos := uint32(h) & mask
	for slots[pos] != 0 {
		pos = (pos + 1) & mask
	}
	slots[pos] = code + 1
	return code, nil
}

func (d *compactStringDictArena) internString(s string) (uint32, bool, error) {
	if len(d.offsets) == 0 {
		d.offsets = append(d.offsets, 0)
	}
	n := len(d.offsets) - 1
	if !d.tableLive || (n+1)*3 >= len(d.slots)*2 {
		d.ensureTableFor(n + 1)
	}
	h := hashCompactString(s)
	mask := d.mask
	slots := d.slots
	arena := d.arena
	offsets := d.offsets
	hashes := d.hashes
	pos := uint32(h) & mask
	for {
		entry := slots[pos]
		if entry == 0 {
			code := uint32(n)
			if uint64(len(arena))+uint64(len(s)) > math.MaxUint32 {
				return 0, false, fmt.Errorf("collections: global sort-merge string arena exceeds uint32 offset capacity")
			}
			if code >= math.MaxUint32-1 {
				return 0, false, fmt.Errorf("collections: global sort-merge string dictionary exceeds uint32 code capacity")
			}
			d.arena = append(d.arena, s...)
			d.offsets = append(d.offsets, uint32(len(d.arena)))
			d.hashes = append(d.hashes, h)
			slots[pos] = code + 1
			return code, true, nil
		}
		code := entry - 1
		if hashes[code] == h {
			start := offsets[code]
			end := offsets[code+1]
			if string(arena[start:end]) == s {
				return code, false, nil
			}
		}
		pos = (pos + 1) & mask
	}
}

func (d *compactStringDictArena) appendUniqueString(s string) (uint32, error) {
	if len(d.offsets) == 0 {
		d.offsets = append(d.offsets, 0)
	}
	n := len(d.offsets) - 1
	if !d.tableLive || (n+1)*3 >= len(d.slots)*2 {
		d.ensureTableFor(n + 1)
	}
	code := uint32(n)
	if uint64(len(d.arena))+uint64(len(s)) > math.MaxUint32 {
		return 0, fmt.Errorf("collections: global sort-merge string arena exceeds uint32 offset capacity")
	}
	if code >= math.MaxUint32-1 {
		return 0, fmt.Errorf("collections: global sort-merge string dictionary exceeds uint32 code capacity")
	}
	h := hashCompactString(s)
	d.arena = append(d.arena, s...)
	d.offsets = append(d.offsets, uint32(len(d.arena)))
	d.hashes = append(d.hashes, h)
	mask := d.mask
	slots := d.slots
	pos := uint32(h) & mask
	for slots[pos] != 0 {
		pos = (pos + 1) & mask
	}
	slots[pos] = code + 1
	return code, nil
}

func hashCompactString(s string) uint64 {
	const (
		c1 = 0x9e3779b97f4a7c15
		c2 = 0xbf58476d1ce4e5b9
		c3 = 0x94d049bb133111eb
	)
	h := uint64(len(s)) ^ c1
	i := 0
	for ; i+8 <= len(s); i += 8 {
		k := uint64(s[i]) | uint64(s[i+1])<<8 | uint64(s[i+2])<<16 | uint64(s[i+3])<<24 |
			uint64(s[i+4])<<32 | uint64(s[i+5])<<40 | uint64(s[i+6])<<48 | uint64(s[i+7])<<56
		k *= c2
		k ^= k >> 30
		k *= c3
		h ^= k
		h = (h<<27|h>>37)*c1 + 0x52dce729
	}
	if i < len(s) {
		var tail uint64
		for shift := uint(0); i < len(s); i, shift = i+1, shift+8 {
			tail |= uint64(s[i]) << shift
		}
		tail *= c2
		tail ^= tail >> 30
		tail *= c3
		h ^= tail
	}
	h ^= h >> 30
	h *= c2
	h ^= h >> 27
	h *= c3
	h ^= h >> 31
	return h
}

func compactDictPrefixU64(b []byte) uint64 {
	if len(b) >= 8 {
		return binary.BigEndian.Uint64(b)
	}
	var buf [8]byte
	copy(buf[:], b)
	return binary.BigEndian.Uint64(buf[:])
}

type compactDictSortEntry struct {
	prefix uint64
	code   uint32
}

func sortCompactDictCodes(codes []uint32, arena []byte, offsets []uint32, entriesScratch *[]compactDictSortEntry) {
	n := len(codes)
	if n <= 1 {
		return
	}
	var entries []compactDictSortEntry
	if entriesScratch != nil {
		if cap(*entriesScratch) < n {
			*entriesScratch = make([]compactDictSortEntry, n)
		} else {
			*entriesScratch = (*entriesScratch)[:n]
		}
		entries = *entriesScratch
	} else {
		entries = make([]compactDictSortEntry, n)
	}
	for i, c := range codes {
		entries[i] = compactDictSortEntry{
			prefix: compactDictPrefixU64(arena[offsets[c]:offsets[c+1]]),
			code:   c,
		}
	}
	slices.SortFunc(entries, func(a, b compactDictSortEntry) int {
		if a.prefix != b.prefix {
			if a.prefix < b.prefix {
				return -1
			}
			return 1
		}
		sa := arena[offsets[a.code]:offsets[a.code+1]]
		sb := arena[offsets[b.code]:offsets[b.code+1]]
		if len(sa) >= 8 && len(sb) >= 8 {
			return bytes.Compare(sa[8:], sb[8:])
		}
		return bytes.Compare(sa, sb)
	})
	for i := range entries {
		codes[i] = entries[i].code
	}
}

func (d *compactStringDictArena) reserve(addEntries int, addArenaBytes int) {
	if len(d.offsets) == 0 {
		d.offsets = append(d.offsets, 0)
	}
	if addEntries <= 0 {
		return
	}
	cur := len(d.offsets) - 1
	target := cur + addEntries
	if cap(d.offsets) < target+1 {
		d.offsets = slices.Grow(d.offsets, addEntries)
	}
	if cap(d.hashes) < target {
		d.hashes = slices.Grow(d.hashes, addEntries)
	}
	if addArenaBytes > 0 && cap(d.arena)-len(d.arena) < addArenaBytes {
		d.arena = slices.Grow(d.arena, addArenaBytes)
	}
	if !d.tableLive || target*3 >= len(d.slots)*2 {
		d.ensureTableFor(target)
	}
}

func (d *compactStringDictArena) seal() {
	d.tableLive = false
	if cap(d.slots) > 1<<20 {
		d.slots = nil
		d.mask = 0
	}
}

func (d *compactStringDictArena) reset(dropLarge bool) {
	if dropLarge {
		d.arena = nil
		d.offsets = nil
		d.hashes = nil
		d.slots = nil
		d.mask = 0
		d.tableLive = false
		return
	}
	d.arena = d.arena[:0]
	if cap(d.offsets) > 0 {
		d.offsets = append(d.offsets[:0], 0)
	} else {
		d.offsets = nil
	}
	d.hashes = d.hashes[:0]
	d.slots = d.slots[:0]
	d.mask = 0
	d.tableLive = false
}

// compactBucketColumn holds one column of a partitioned bucket in exact-width,
// pointer-free typed slices (plus a pointer-free contiguous string arena for
// dictionary-coded strings), eliminating per-row DeclaredValue / []string GC
// overhead and minimizing memory bandwidth during sort-merge.
type compactBucketColumn struct {
	spec          ColumnStoreColumn
	flags         []uint8 // nil if all rows are present & non-null; else 0=missing, 1=null, 2=present
	flagsBuf      []uint8 // reusable backing buffer for flags across bucket resets
	i64           []int64
	i32           []int32
	i16           []int16
	i8            []int8
	u64           []uint64
	u32           []uint32
	u16           []uint16
	u8            []uint8
	f64           []float64
	f32           []float32
	bools         []bool
	strDict       compactStringDictArena
	dictDirty     bool // true if a rolled-back row may have left unreferenced codes in strDict
	codes         []uint32
	fallback      []columnDeclaredValue
	fallbackBytes int64
}

func (col *compactBucketColumn) appendFallback(dv columnDeclaredValue) {
	col.fallback = append(col.fallback, dv)
	col.fallbackBytes += estimateColumnDeclaredValueBytes(dv)
}

func (col *compactBucketColumn) fixedRowBytes() int64 {
	switch col.spec.ValueType {
	case ColumnStoreValueInt64, ColumnStoreValueUint64, ColumnStoreValueDouble:
		return 8
	case ColumnStoreValueInt32, ColumnStoreValueUint32, ColumnStoreValueFloat32, ColumnStoreValueString:
		return 4
	case ColumnStoreValueInt16, ColumnStoreValueUint16:
		return 2
	case ColumnStoreValueInt8, ColumnStoreValueUint8, ColumnStoreValueBool:
		return 1
	default:
		return 256
	}
}

const (
	compactFlagMissing uint8 = 0
	compactFlagNull    uint8 = 1
	compactFlagPresent uint8 = 2
)

func (col *compactBucketColumn) ensureFlags(n int) {
	if col.flags != nil {
		return
	}
	if cap(col.flagsBuf) < n {
		col.flagsBuf = make([]uint8, n)
	} else {
		col.flagsBuf = col.flagsBuf[:n]
	}
	for i := range col.flagsBuf {
		col.flagsBuf[i] = compactFlagPresent
	}
	col.flags = col.flagsBuf
}

func (col *compactBucketColumn) isCompactScalar() bool {
	switch col.spec.ValueType {
	case ColumnStoreValueInt64, ColumnStoreValueInt32, ColumnStoreValueInt16, ColumnStoreValueInt8,
		ColumnStoreValueUint64, ColumnStoreValueUint32, ColumnStoreValueUint16, ColumnStoreValueUint8,
		ColumnStoreValueDouble, ColumnStoreValueFloat32, ColumnStoreValueBool, ColumnStoreValueString:
		return true
	default:
		return false
	}
}

func (col *compactBucketColumn) capacityBytes() int64 {
	total := int64(cap(col.flagsBuf))
	if cap(col.flags) > cap(col.flagsBuf) {
		total = int64(cap(col.flags))
	}
	total += int64(cap(col.i64)) * 8
	total += int64(cap(col.i32)) * 4
	total += int64(cap(col.i16)) * 2
	total += int64(cap(col.i8))
	total += int64(cap(col.u64)) * 8
	total += int64(cap(col.u32)) * 4
	total += int64(cap(col.u16)) * 2
	total += int64(cap(col.u8))
	total += int64(cap(col.f64)) * 8
	total += int64(cap(col.f32)) * 4
	total += int64(cap(col.bools))
	total += int64(cap(col.codes)) * 4
	total += col.strDict.capacityBytes()
	if len(col.fallback) > 0 || col.fallbackBytes > 0 {
		total += col.fallbackBytes + int64(cap(col.fallback)-len(col.fallback))*256
	} else {
		total += int64(cap(col.fallback)) * 256
	}
	return total
}

func (col *compactBucketColumn) reset(dropLarge bool) {
	if cap(col.flags) > cap(col.flagsBuf) {
		col.flagsBuf = col.flags
	}
	col.flags = nil
	if dropLarge {
		col.flagsBuf = nil
		col.i64 = nil
		col.i32 = nil
		col.i16 = nil
		col.i8 = nil
		col.u64 = nil
		col.u32 = nil
		col.u16 = nil
		col.u8 = nil
		col.f64 = nil
		col.f32 = nil
		col.bools = nil
		col.codes = nil
		col.strDict.reset(true)
		col.dictDirty = false
		col.fallback = nil
		col.fallbackBytes = 0
		return
	}
	col.flagsBuf = col.flagsBuf[:0]
	col.i64 = col.i64[:0]
	col.i32 = col.i32[:0]
	col.i16 = col.i16[:0]
	col.i8 = col.i8[:0]
	col.u64 = col.u64[:0]
	col.u32 = col.u32[:0]
	col.u16 = col.u16[:0]
	col.u8 = col.u8[:0]
	col.f64 = col.f64[:0]
	col.f32 = col.f32[:0]
	col.bools = col.bools[:0]
	col.codes = col.codes[:0]
	col.strDict.reset(false)
	col.dictDirty = false
	if len(col.fallback) > 0 {
		clear(col.fallback)
		col.fallback = col.fallback[:0]
	}
	col.fallbackBytes = 0
}

func (col *compactBucketColumn) valueAt(rowIdx int) columnDeclaredValue {
	if !col.isCompactScalar() {
		return col.fallback[rowIdx]
	}
	if col.flags != nil {
		switch col.flags[rowIdx] {
		case compactFlagMissing:
			return columnDeclaredValue{Type: col.spec.ValueType, Present: false, Null: true}
		case compactFlagNull:
			return columnDeclaredValue{Type: col.spec.ValueType, Present: true, Null: true}
		}
	}
	out := columnDeclaredValue{Type: col.spec.ValueType, Present: true}
	switch col.spec.ValueType {
	case ColumnStoreValueInt64:
		out.Int64 = col.i64[rowIdx]
	case ColumnStoreValueInt32:
		out.Int32 = col.i32[rowIdx]
	case ColumnStoreValueInt16:
		out.Int16 = col.i16[rowIdx]
	case ColumnStoreValueInt8:
		out.Int8 = col.i8[rowIdx]
	case ColumnStoreValueUint64:
		out.Uint64 = col.u64[rowIdx]
	case ColumnStoreValueUint32:
		out.Uint32 = col.u32[rowIdx]
	case ColumnStoreValueUint16:
		out.Uint16 = col.u16[rowIdx]
	case ColumnStoreValueUint8:
		out.Uint8 = col.u8[rowIdx]
	case ColumnStoreValueDouble:
		out.Double = col.f64[rowIdx]
	case ColumnStoreValueFloat32:
		out.Float32 = col.f32[rowIdx]
	case ColumnStoreValueBool:
		out.Bool = col.bools[rowIdx]
	case ColumnStoreValueString:
		out.String = col.strDict.stringAt(col.codes[rowIdx])
	}
	return out
}

func (col *compactBucketColumn) sortAtomAt(rowIdx int) (globalSortKeyAtom, error) {
	return col.sortAtomWithStringMode(rowIdx, false)
}

func (col *compactBucketColumn) sortAtomViewAt(rowIdx int) (globalSortKeyAtom, error) {
	return col.sortAtomWithStringMode(rowIdx, true)
}

func (col *compactBucketColumn) sortAtomWithStringMode(rowIdx int, borrowArena bool) (globalSortKeyAtom, error) {
	if col.flags != nil && col.flags[rowIdx] != compactFlagPresent {
		return globalSortKeyAtom{isNull: true}, nil
	}
	switch col.spec.ValueType {
	case ColumnStoreValueInt64:
		return globalSortKeyAtom{i64: col.i64[rowIdx]}, nil
	case ColumnStoreValueInt32:
		return globalSortKeyAtom{i64: int64(col.i32[rowIdx])}, nil
	case ColumnStoreValueInt16:
		return globalSortKeyAtom{i64: int64(col.i16[rowIdx])}, nil
	case ColumnStoreValueInt8:
		return globalSortKeyAtom{i64: int64(col.i8[rowIdx])}, nil
	case ColumnStoreValueUint64:
		return globalSortKeyAtom{isUint64: true, u64: col.u64[rowIdx]}, nil
	case ColumnStoreValueUint32:
		return globalSortKeyAtom{isUint64: true, u64: uint64(col.u32[rowIdx])}, nil
	case ColumnStoreValueUint16:
		return globalSortKeyAtom{isUint64: true, u64: uint64(col.u16[rowIdx])}, nil
	case ColumnStoreValueUint8:
		return globalSortKeyAtom{isUint64: true, u64: uint64(col.u8[rowIdx])}, nil
	case ColumnStoreValueDouble:
		return globalSortKeyAtom{isFloat64: true, f64: col.f64[rowIdx]}, nil
	case ColumnStoreValueFloat32:
		return globalSortKeyAtom{isFloat64: true, f64: float64(col.f32[rowIdx])}, nil
	case ColumnStoreValueBool:
		var b int64
		if col.bools[rowIdx] {
			b = 1
		}
		return globalSortKeyAtom{i64: b}, nil
	case ColumnStoreValueString:
		if borrowArena {
			return globalSortKeyAtom{isString: true, str: col.strDict.stringViewAt(col.codes[rowIdx])}, nil
		}
		return globalSortKeyAtom{isString: true, str: col.strDict.stringAt(col.codes[rowIdx])}, nil
	default:
		return globalSortAtomFromDeclaredValue(col.valueAt(rowIdx))
	}
}

type compactSortBucket struct {
	rows                      int
	approxBytes               int64
	declaredStrCopyBytes      int64
	declaredStrCopyBytesValid bool
	idArena                   []byte
	idOffsets                 []uint32
	retainedLocators          []uint64
	cols                      []compactBucketColumn
	colByPath                 map[string]int
	colByName                 map[string]int
}

func newCompactSortBucket(specs []ColumnStoreColumn, rowHint int) *compactSortBucket {
	b := &compactSortBucket{
		declaredStrCopyBytesValid: true,
		idOffsets:                 make([]uint32, 1, rowHint+1),
		cols:                      make([]compactBucketColumn, len(specs)),
		colByPath:                 make(map[string]int, len(specs)),
		colByName:                 make(map[string]int, len(specs)),
	}
	for i, sp := range specs {
		b.cols[i].spec = sp
		if sp.Path != "" {
			b.colByPath[sp.Path] = i
		}
		if sp.Name != "" {
			b.colByName[sp.Name] = i
		}
		if rowHint > 0 {
			switch sp.ValueType {
			case ColumnStoreValueInt64:
				b.cols[i].i64 = make([]int64, 0, rowHint)
			case ColumnStoreValueInt32:
				b.cols[i].i32 = make([]int32, 0, rowHint)
			case ColumnStoreValueInt16:
				b.cols[i].i16 = make([]int16, 0, rowHint)
			case ColumnStoreValueInt8:
				b.cols[i].i8 = make([]int8, 0, rowHint)
			case ColumnStoreValueUint64:
				b.cols[i].u64 = make([]uint64, 0, rowHint)
			case ColumnStoreValueUint32:
				b.cols[i].u32 = make([]uint32, 0, rowHint)
			case ColumnStoreValueUint16:
				b.cols[i].u16 = make([]uint16, 0, rowHint)
			case ColumnStoreValueUint8:
				b.cols[i].u8 = make([]uint8, 0, rowHint)
			case ColumnStoreValueDouble:
				b.cols[i].f64 = make([]float64, 0, rowHint)
			case ColumnStoreValueFloat32:
				b.cols[i].f32 = make([]float32, 0, rowHint)
			case ColumnStoreValueBool:
				b.cols[i].bools = make([]bool, 0, rowHint)
			case ColumnStoreValueString:
				b.cols[i].codes = make([]uint32, 0, rowHint)
				b.cols[i].strDict.init()
			default:
				b.cols[i].fallback = make([]columnDeclaredValue, 0, rowHint)
			}
		} else if sp.ValueType == ColumnStoreValueString {
			b.cols[i].strDict.init()
		}
	}
	b.recomputeEstimatedBytes()
	return b
}

func (b *compactSortBucket) capacityBytes() int64 {
	if b == nil {
		return 0
	}
	total := int64(cap(b.idArena)) + int64(cap(b.idOffsets))*4 + int64(cap(b.retainedLocators))*8
	for i := range b.cols {
		total += b.cols[i].capacityBytes()
	}
	return total
}

func (b *compactSortBucket) ensureRowCapacity(rowHint int) {
	if b == nil || rowHint <= 0 {
		return
	}
	if cap(b.idOffsets) < rowHint+1 {
		b.idOffsets = slices.Grow(b.idOffsets, rowHint+1-len(b.idOffsets))
	}
	if cap(b.idArena) < rowHint*8 {
		b.idArena = slices.Grow(b.idArena, rowHint*8-len(b.idArena))
	}
	for i := range b.cols {
		col := &b.cols[i]
		switch col.spec.ValueType {
		case ColumnStoreValueInt64:
			if cap(col.i64) < rowHint {
				col.i64 = slices.Grow(col.i64, rowHint-len(col.i64))
			}
		case ColumnStoreValueInt32:
			if cap(col.i32) < rowHint {
				col.i32 = slices.Grow(col.i32, rowHint-len(col.i32))
			}
		case ColumnStoreValueInt16:
			if cap(col.i16) < rowHint {
				col.i16 = slices.Grow(col.i16, rowHint-len(col.i16))
			}
		case ColumnStoreValueInt8:
			if cap(col.i8) < rowHint {
				col.i8 = slices.Grow(col.i8, rowHint-len(col.i8))
			}
		case ColumnStoreValueUint64:
			if cap(col.u64) < rowHint {
				col.u64 = slices.Grow(col.u64, rowHint-len(col.u64))
			}
		case ColumnStoreValueUint32:
			if cap(col.u32) < rowHint {
				col.u32 = slices.Grow(col.u32, rowHint-len(col.u32))
			}
		case ColumnStoreValueUint16:
			if cap(col.u16) < rowHint {
				col.u16 = slices.Grow(col.u16, rowHint-len(col.u16))
			}
		case ColumnStoreValueUint8:
			if cap(col.u8) < rowHint {
				col.u8 = slices.Grow(col.u8, rowHint-len(col.u8))
			}
		case ColumnStoreValueDouble:
			if cap(col.f64) < rowHint {
				col.f64 = slices.Grow(col.f64, rowHint-len(col.f64))
			}
		case ColumnStoreValueFloat32:
			if cap(col.f32) < rowHint {
				col.f32 = slices.Grow(col.f32, rowHint-len(col.f32))
			}
		case ColumnStoreValueBool:
			if cap(col.bools) < rowHint {
				col.bools = slices.Grow(col.bools, rowHint-len(col.bools))
			}
		case ColumnStoreValueString:
			if cap(col.codes) < rowHint {
				col.codes = slices.Grow(col.codes, rowHint-len(col.codes))
			}
		}
	}
}

type compactBucketTrimCandidate struct {
	colIdx int // -1 for bucket-level arena/offsets, >= 0 for b.cols[colIdx]
	bytes  int64
}

func sortCompactBucketTrimCandidatesDesc(candidates []compactBucketTrimCandidate) {
	slices.SortFunc(candidates, func(a, b compactBucketTrimCandidate) int {
		if a.bytes != b.bytes {
			if a.bytes > b.bytes {
				return -1
			}
			return 1
		}
		if a.colIdx < b.colIdx {
			return -1
		}
		if a.colIdx > b.colIdx {
			return 1
		}
		return 0
	})
}

func (b *compactSortBucket) reset(maxRetainBytes int64) {
	if b == nil {
		return
	}
	b.rows = 0
	b.declaredStrCopyBytes = 0
	b.declaredStrCopyBytesValid = true
	b.idArena = b.idArena[:0]
	b.idOffsets = append(b.idOffsets[:0], 0)
	b.retainedLocators = b.retainedLocators[:0]
	for i := range b.cols {
		b.cols[i].reset(false)
		if b.cols[i].spec.ValueType == ColumnStoreValueString {
			b.cols[i].strDict.init()
		}
	}
	if maxRetainBytes > 0 {
		if curCap := b.capacityBytes(); curCap > maxRetainBytes {
			b.trimRetainedCapacity(curCap, maxRetainBytes)
		}
	}
	b.recomputeEstimatedBytes()
}

func (b *compactSortBucket) trimRetainedCapacity(curCap, maxRetainBytes int64) {
	var candidatesBuf [32]compactBucketTrimCandidate
	candidates := candidatesBuf[:0]

	// Stage 1: selectively drop the largest variable-width string dictionaries
	// and idArena in descending capacity order so wide schemas retain their
	// fixed-width column slices across pool cycles.
	for i := range b.cols {
		if b.cols[i].spec.ValueType == ColumnStoreValueString {
			d := &b.cols[i].strDict
			if cap(d.arena) > 0 || cap(d.offsets) > 2 || cap(d.hashes) > 0 || cap(d.slots) > 0 {
				candidates = append(candidates, compactBucketTrimCandidate{
					colIdx: i,
					bytes:  d.capacityBytes(),
				})
			}
		}
	}
	if idCap := int64(cap(b.idArena)); idCap > 0 {
		candidates = append(candidates, compactBucketTrimCandidate{
			colIdx: -1,
			bytes:  idCap,
		})
	}
	sortCompactBucketTrimCandidatesDesc(candidates)
	for _, c := range candidates {
		if curCap <= maxRetainBytes {
			return
		}
		if c.colIdx < 0 {
			curCap -= int64(cap(b.idArena))
			b.idArena = nil
			continue
		}
		col := &b.cols[c.colIdx]
		before := col.strDict.capacityBytes()
		col.strDict.reset(true)
		col.strDict.init()
		after := col.strDict.capacityBytes()
		curCap -= before - after
	}
	if curCap <= maxRetainBytes {
		return
	}

	// Stage 2: fallback — drop fixed-width/fallback column backing slices (and
	// oversized idOffsets) in descending capacity order until within budget.
	candidates = candidates[:0]
	for i := range b.cols {
		colCap := b.cols[i].capacityBytes()
		minCap := int64(0)
		if b.cols[i].spec.ValueType == ColumnStoreValueString {
			minCap = 4
		}
		if colCap > minCap {
			candidates = append(candidates, compactBucketTrimCandidate{
				colIdx: i,
				bytes:  colCap,
			})
		}
	}
	if cap(b.idOffsets) > 1 {
		candidates = append(candidates, compactBucketTrimCandidate{
			colIdx: -1,
			bytes:  int64(cap(b.idOffsets)) * 4,
		})
	}
	if cap(b.retainedLocators) > 0 {
		candidates = append(candidates, compactBucketTrimCandidate{
			colIdx: -2,
			bytes:  int64(cap(b.retainedLocators)) * 8,
		})
	}
	sortCompactBucketTrimCandidatesDesc(candidates)
	for _, c := range candidates {
		if curCap <= maxRetainBytes {
			return
		}
		if c.colIdx == -2 {
			curCap -= int64(cap(b.retainedLocators)) * 8
			b.retainedLocators = nil
			continue
		}
		if c.colIdx < 0 {
			before := int64(cap(b.idOffsets)) * 4
			b.idOffsets = make([]uint32, 1)
			after := int64(cap(b.idOffsets)) * 4
			curCap -= before - after
			continue
		}
		col := &b.cols[c.colIdx]
		before := col.capacityBytes()
		col.reset(true)
		if col.spec.ValueType == ColumnStoreValueString {
			col.strDict.init()
		}
		after := col.capacityBytes()
		curCap -= before - after
	}
}

func (b *compactSortBucket) sealDictionaries() {
	for i := range b.cols {
		b.cols[i].strDict.seal()
	}
	b.recomputeEstimatedBytes()
}

func (b *compactSortBucket) idAt(rowIdx int) []byte {
	start := b.idOffsets[rowIdx]
	end := b.idOffsets[rowIdx+1]
	return b.idArena[start:end:end]
}

// compactBucketRowView projects a compactSortBucket (or a sorted sub-range
// order[start:end]) as both a columnDeclaredRowSource (for row-owned assets)
// and a typedColumnAdapterIndexedRowSource (for typed_column_part building)
// with zero []columnDeclaredRow slab allocations.
type compactBucketRowView struct {
	bucket                       *compactSortBucket
	order                        []uint32 // nil => identity 0..bucket.rows-1
	rowAssetIdx                  []int    // indices into bucket.cols for TypedStorageOwnerRowAsset columns
	rowValBuf                    []columnDeclaredValue
	implicitEmptyRetainedLocator bool
}

func (v *compactBucketRowView) Len() int {
	if v.order != nil {
		return len(v.order)
	}
	return v.bucket.rows
}

func (v *compactBucketRowView) rawRow(i int) int {
	if v.order != nil {
		return int(v.order[i])
	}
	return i
}

// Row implements columnDeclaredRowSource for row-asset preparation.
func (v *compactBucketRowView) Row(i int) (columnDeclaredRow, error) {
	r := v.rawRow(i)
	id := v.bucket.idAt(r)
	var retainedLocator uint64
	if len(v.bucket.retainedLocators) == v.bucket.rows && r < len(v.bucket.retainedLocators) {
		retainedLocator = v.bucket.retainedLocators[r]
	} else if v.implicitEmptyRetainedLocator {
		retainedLocator = semanticStreamPackedLocatorEmptyObject
	}
	if len(v.rowAssetIdx) == 0 {
		return columnDeclaredRow{ID: id, RetainedLocator: retainedLocator}, nil
	}
	if len(v.rowValBuf) != len(v.rowAssetIdx) {
		v.rowValBuf = make([]columnDeclaredValue, len(v.rowAssetIdx))
	}
	for dstIdx, colIdx := range v.rowAssetIdx {
		v.rowValBuf[dstIdx] = v.bucket.cols[colIdx].valueAt(r)
	}
	return columnDeclaredRow{ID: id, Values: v.rowValBuf, RetainedLocator: retainedLocator}, nil
}

// PrimaryID implements typedColumnAdapterRowSource.
func (v *compactBucketRowView) PrimaryID(i int) int64 {
	return int64(i)
}

// RetainedLocator implements typedColumnAdapterRetainedLocatorRowSource.
func (v *compactBucketRowView) RetainedLocator(i int) (uint64, error) {
	if v.implicitEmptyRetainedLocator && len(v.bucket.retainedLocators) == 0 {
		return semanticStreamPackedLocatorEmptyObject, nil
	}
	r := v.rawRow(i)
	if len(v.bucket.retainedLocators) != v.bucket.rows || r < 0 || r >= len(v.bucket.retainedLocators) {
		return 0, fmt.Errorf("collections: global sort-merge bucket missing retained locator for row %d (locators=%d rows=%d)", r, len(v.bucket.retainedLocators), v.bucket.rows)
	}
	loc := v.bucket.retainedLocators[r]
	if _, _, err := unpackSemanticStreamV2Locator(loc); err != nil {
		return 0, fmt.Errorf("collections: global sort-merge bucket row %d: %w", r, err)
	}
	return loc, nil
}

// ValueIndex implements typedColumnAdapterIndexedRowSource.
func (v *compactBucketRowView) ValueIndex(column typedColumnAdapterColumn) (int, error) {
	if column.Field.Path != "" {
		if idx, ok := v.bucket.colByPath[column.Field.Path]; ok {
			return idx, nil
		}
	}
	if column.Field.Name != "" {
		if idx, ok := v.bucket.colByName[column.Field.Name]; ok {
			return idx, nil
		}
	}
	return -1, fmt.Errorf("collections: global sort-merge missing bucket column %q (path=%q)", column.Field.Name, column.Field.Path)
}

// ValueAt implements typedColumnAdapterIndexedRowSource (read-only, race-free).
func (v *compactBucketRowView) ValueAt(i, valueIdx int) (columnDeclaredValue, bool, error) {
	if valueIdx < 0 || valueIdx >= len(v.bucket.cols) {
		return columnDeclaredValue{}, false, fmt.Errorf("collections: global sort-merge invalid column index %d", valueIdx)
	}
	return v.bucket.cols[valueIdx].valueAt(v.rawRow(i)), true, nil
}

// Value implements typedColumnAdapterRowSource.
func (v *compactBucketRowView) Value(i int, column typedColumnAdapterColumn) (columnDeclaredValue, bool, error) {
	idx, err := v.ValueIndex(column)
	if err != nil {
		return columnDeclaredValue{}, false, err
	}
	return v.ValueAt(i, idx)
}

func (v *compactBucketRowView) materializeDeclaredRows() ([]columnDeclaredRow, [][]columnDeclaredValue) {
	n := v.Len()
	numCols := len(v.bucket.cols)
	rows := make([]columnDeclaredRow, n)
	if n == 0 {
		return rows, nil
	}
	var totalIDBytes int
	for i := 0; i < n; i++ {
		totalIDBytes += len(v.bucket.idAt(v.rawRow(i)))
	}
	idSlab := make([]byte, totalIDBytes)
	idPos := 0
	var slabs [][]columnDeclaredValue
	if numCols > 0 {
		const slabRows = 4096
		for start := 0; start < n; start += slabRows {
			end := start + slabRows
			if end > n {
				end = n
			}
			slab := acquireColumnDeclaredValueSlabLoose((end - start) * numCols)
			slabs = append(slabs, slab)
			for i := start; i < end; i++ {
				r := v.rawRow(i)
				off := (i - start) * numCols
				vals := slab[off : off+numCols : off+numCols]
				for c := 0; c < numCols; c++ {
					vals[c] = v.bucket.cols[c].valueAt(r)
				}
				srcID := v.bucket.idAt(r)
				copy(idSlab[idPos:], srcID)
				id := idSlab[idPos : idPos+len(srcID) : idPos+len(srcID)]
				idPos += len(srcID)
				var retainedLocator uint64
				if len(v.bucket.retainedLocators) == v.bucket.rows {
					retainedLocator = v.bucket.retainedLocators[r]
				} else if v.implicitEmptyRetainedLocator {
					retainedLocator = semanticStreamPackedLocatorEmptyObject
				}
				rows[i] = columnDeclaredRow{
					ID:              id,
					Values:          vals,
					RetainedLocator: retainedLocator,
				}
			}
		}
	} else {
		for i := 0; i < n; i++ {
			r := v.rawRow(i)
			srcID := v.bucket.idAt(r)
			copy(idSlab[idPos:], srcID)
			id := idSlab[idPos : idPos+len(srcID) : idPos+len(srcID)]
			idPos += len(srcID)
			var retainedLocator uint64
			if len(v.bucket.retainedLocators) == v.bucket.rows {
				retainedLocator = v.bucket.retainedLocators[r]
			} else if v.implicitEmptyRetainedLocator {
				retainedLocator = semanticStreamPackedLocatorEmptyObject
			}
			rows[i] = columnDeclaredRow{ID: id, RetainedLocator: retainedLocator}
		}
	}
	return rows, slabs
}

// --- Spill chunk binary codec ---

func appendUvarint(dst []byte, v uint64) []byte {
	var tmp [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(tmp[:], v)
	return append(dst, tmp[:n]...)
}

func uvarintEncodedLen(v uint64) int64 {
	n := int64(1)
	for v >= 0x80 {
		v >>= 7
		n++
	}
	return n
}

func encodedDeclaredValueBinarySize(v columnDeclaredValue) int64 {
	if !v.Present || v.Null {
		return 1
	}
	switch v.Type {
	case ColumnStoreValueInt64, ColumnStoreValueUint64, ColumnStoreValueDouble:
		return 1 + 8
	case ColumnStoreValueInt32, ColumnStoreValueUint32, ColumnStoreValueFloat32:
		return 1 + 4
	case ColumnStoreValueInt16, ColumnStoreValueUint16, ColumnStoreValueFloat16, ColumnStoreValueBFloat16:
		return 1 + 2
	case ColumnStoreValueInt8, ColumnStoreValueUint8, ColumnStoreValueBool:
		return 1 + 1
	case ColumnStoreValueString:
		n := int64(len(v.String))
		if v.StringBytes != nil {
			n = int64(len(v.StringBytes))
		}
		return 1 + uvarintEncodedLen(uint64(n)) + n
	case ColumnStoreValueBytes:
		n := int64(len(v.Bytes))
		return 1 + uvarintEncodedLen(uint64(n)) + n
	case ColumnStoreValueFloat32Vector:
		n := int64(len(v.Float32Vector))
		return 1 + uvarintEncodedLen(uint64(n)) + n*4
	case ColumnStoreValueUint32List:
		n := int64(len(v.Uint32List))
		return 1 + uvarintEncodedLen(uint64(n)) + n*4
	case ColumnStoreValueStringList:
		total := 1 + uvarintEncodedLen(uint64(len(v.StringList)))
		for _, s := range v.StringList {
			n := int64(len(s))
			total += uvarintEncodedLen(uint64(n)) + n
		}
		return total
	case ColumnStoreValueAdjacencyList:
		n := int64(len(v.AdjacencyList))
		return 1 + uvarintEncodedLen(uint64(n)) + n*4
	default:
		dn := int64(len(v.DenseNumericVector))
		bn := int64(len(v.Bytes))
		return 1 +
			uvarintEncodedLen(uint64(dn)) + dn +
			uvarintEncodedLen(uint64(bn)) + bn +
			uvarintEncodedLen(uint64(v.ElementsPerRow)) +
			uvarintEncodedLen(uint64(v.BitsPerElement)) +
			uvarintEncodedLen(uint64(v.BytesPerRow))
	}
}

func encodeDeclaredValueBinary(dst []byte, v columnDeclaredValue) []byte {
	var flag uint8 = compactFlagPresent
	if !v.Present {
		flag = compactFlagMissing
	} else if v.Null {
		flag = compactFlagNull
	}
	dst = append(dst, flag)
	if flag != compactFlagPresent {
		return dst
	}
	switch v.Type {
	case ColumnStoreValueInt64:
		dst = binary.LittleEndian.AppendUint64(dst, uint64(v.Int64))
	case ColumnStoreValueInt32:
		dst = binary.LittleEndian.AppendUint32(dst, uint32(v.Int32))
	case ColumnStoreValueInt16:
		dst = binary.LittleEndian.AppendUint16(dst, uint16(v.Int16))
	case ColumnStoreValueInt8:
		dst = append(dst, byte(v.Int8))
	case ColumnStoreValueUint64:
		dst = binary.LittleEndian.AppendUint64(dst, v.Uint64)
	case ColumnStoreValueUint32:
		dst = binary.LittleEndian.AppendUint32(dst, v.Uint32)
	case ColumnStoreValueUint16:
		dst = binary.LittleEndian.AppendUint16(dst, v.Uint16)
	case ColumnStoreValueUint8:
		dst = append(dst, v.Uint8)
	case ColumnStoreValueDouble:
		dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(v.Double))
	case ColumnStoreValueFloat32:
		dst = binary.LittleEndian.AppendUint32(dst, math.Float32bits(v.Float32))
	case ColumnStoreValueFloat16:
		dst = binary.LittleEndian.AppendUint16(dst, v.Float16)
	case ColumnStoreValueBFloat16:
		dst = binary.LittleEndian.AppendUint16(dst, v.BFloat16)
	case ColumnStoreValueBool:
		if v.Bool {
			dst = append(dst, 1)
		} else {
			dst = append(dst, 0)
		}
	case ColumnStoreValueString:
		dst = appendUvarint(dst, uint64(len(v.String)))
		dst = append(dst, v.String...)
	case ColumnStoreValueBytes:
		dst = appendUvarint(dst, uint64(len(v.Bytes)))
		dst = append(dst, v.Bytes...)
	case ColumnStoreValueFloat32Vector:
		dst = appendUvarint(dst, uint64(len(v.Float32Vector)))
		for _, f := range v.Float32Vector {
			dst = binary.LittleEndian.AppendUint32(dst, math.Float32bits(f))
		}
	case ColumnStoreValueUint32List:
		dst = appendUvarint(dst, uint64(len(v.Uint32List)))
		for _, u := range v.Uint32List {
			dst = binary.LittleEndian.AppendUint32(dst, u)
		}
	case ColumnStoreValueStringList:
		dst = appendUvarint(dst, uint64(len(v.StringList)))
		for _, s := range v.StringList {
			dst = appendUvarint(dst, uint64(len(s)))
			dst = append(dst, s...)
		}
	case ColumnStoreValueAdjacencyList:
		dst = appendUvarint(dst, uint64(len(v.AdjacencyList)))
		for _, u := range v.AdjacencyList {
			dst = binary.LittleEndian.AppendUint32(dst, u)
		}
	default:
		// DenseNumericVector / packed vector types.
		dst = appendUvarint(dst, uint64(len(v.DenseNumericVector)))
		dst = append(dst, v.DenseNumericVector...)
		dst = appendUvarint(dst, uint64(len(v.Bytes)))
		dst = append(dst, v.Bytes...)
		dst = appendUvarint(dst, uint64(v.ElementsPerRow))
		dst = appendUvarint(dst, uint64(v.BitsPerElement))
		dst = appendUvarint(dst, uint64(v.BytesPerRow))
	}
	return dst
}

type spillChunkReader struct {
	data []byte
	pos  int
}

func (r *spillChunkReader) readByte() (byte, error) {
	if r.pos >= len(r.data) {
		return 0, io.ErrUnexpectedEOF
	}
	b := r.data[r.pos]
	r.pos++
	return b, nil
}

func (r *spillChunkReader) readBytes(n int) ([]byte, error) {
	if n < 0 || r.pos+n > len(r.data) {
		return nil, io.ErrUnexpectedEOF
	}
	out := r.data[r.pos : r.pos+n]
	r.pos += n
	return out, nil
}

func (r *spillChunkReader) readUvarint() (uint64, error) {
	v, n := binary.Uvarint(r.data[r.pos:])
	if n <= 0 {
		return 0, io.ErrUnexpectedEOF
	}
	r.pos += n
	return v, nil
}

func (r *spillChunkReader) readUint32() (uint32, error) {
	b, err := r.readBytes(4)
	if err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint32(b), nil
}

func (r *spillChunkReader) readUint64() (uint64, error) {
	b, err := r.readBytes(8)
	if err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint64(b), nil
}

func (r *spillChunkReader) readUint16() (uint16, error) {
	b, err := r.readBytes(2)
	if err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint16(b), nil
}

func decodeDeclaredValueBinary(r *spillChunkReader, vt ColumnStoreValueType) (columnDeclaredValue, error) {
	flag, err := r.readByte()
	if err != nil {
		return columnDeclaredValue{}, err
	}
	switch flag {
	case compactFlagMissing:
		return columnDeclaredValue{Type: vt, Present: false, Null: true}, nil
	case compactFlagNull:
		return columnDeclaredValue{Type: vt, Present: true, Null: true}, nil
	case compactFlagPresent:
	default:
		return columnDeclaredValue{}, fmt.Errorf("collections: corrupt spill value flag %d", flag)
	}
	out := columnDeclaredValue{Type: vt, Present: true}
	switch vt {
	case ColumnStoreValueInt64:
		u, err := r.readUint64()
		if err != nil {
			return out, err
		}
		out.Int64 = int64(u)
	case ColumnStoreValueInt32:
		u, err := r.readUint32()
		if err != nil {
			return out, err
		}
		out.Int32 = int32(u)
	case ColumnStoreValueInt16:
		u, err := r.readUint16()
		if err != nil {
			return out, err
		}
		out.Int16 = int16(u)
	case ColumnStoreValueInt8:
		b, err := r.readByte()
		if err != nil {
			return out, err
		}
		out.Int8 = int8(b)
	case ColumnStoreValueUint64:
		u, err := r.readUint64()
		if err != nil {
			return out, err
		}
		out.Uint64 = u
	case ColumnStoreValueUint32:
		u, err := r.readUint32()
		if err != nil {
			return out, err
		}
		out.Uint32 = u
	case ColumnStoreValueUint16:
		u, err := r.readUint16()
		if err != nil {
			return out, err
		}
		out.Uint16 = u
	case ColumnStoreValueUint8:
		b, err := r.readByte()
		if err != nil {
			return out, err
		}
		out.Uint8 = b
	case ColumnStoreValueDouble:
		u, err := r.readUint64()
		if err != nil {
			return out, err
		}
		out.Double = math.Float64frombits(u)
	case ColumnStoreValueFloat32:
		u, err := r.readUint32()
		if err != nil {
			return out, err
		}
		out.Float32 = math.Float32frombits(u)
	case ColumnStoreValueFloat16:
		u, err := r.readUint16()
		if err != nil {
			return out, err
		}
		out.Float16 = u
	case ColumnStoreValueBFloat16:
		u, err := r.readUint16()
		if err != nil {
			return out, err
		}
		out.BFloat16 = u
	case ColumnStoreValueBool:
		b, err := r.readByte()
		if err != nil {
			return out, err
		}
		out.Bool = b != 0
	case ColumnStoreValueString:
		n, err := r.readUvarint()
		if err != nil {
			return out, err
		}
		b, err := r.readBytes(int(n))
		if err != nil {
			return out, err
		}
		out.String = string(b)
	case ColumnStoreValueBytes:
		n, err := r.readUvarint()
		if err != nil {
			return out, err
		}
		b, err := r.readBytes(int(n))
		if err != nil {
			return out, err
		}
		out.Bytes = bytes.Clone(b)
	case ColumnStoreValueFloat32Vector:
		n, err := r.readUvarint()
		if err != nil {
			return out, err
		}
		vec := make([]float32, int(n))
		for i := range vec {
			u, err := r.readUint32()
			if err != nil {
				return out, err
			}
			vec[i] = math.Float32frombits(u)
		}
		out.Float32Vector = vec
	case ColumnStoreValueUint32List:
		n, err := r.readUvarint()
		if err != nil {
			return out, err
		}
		list := make([]uint32, int(n))
		for i := range list {
			u, err := r.readUint32()
			if err != nil {
				return out, err
			}
			list[i] = u
		}
		out.Uint32List = list
	case ColumnStoreValueStringList:
		n, err := r.readUvarint()
		if err != nil {
			return out, err
		}
		if n > 0 {
			list := make([]string, int(n))
			for i := range list {
				sl, err := r.readUvarint()
				if err != nil {
					return out, err
				}
				b, err := r.readBytes(int(sl))
				if err != nil {
					return out, err
				}
				list[i] = string(b)
			}
			out.StringList = list
		}
	case ColumnStoreValueAdjacencyList:
		n, err := r.readUvarint()
		if err != nil {
			return out, err
		}
		list := make([]uint32, int(n))
		for i := range list {
			u, err := r.readUint32()
			if err != nil {
				return out, err
			}
			list[i] = u
		}
		out.AdjacencyList = list
	default:
		dn, err := r.readUvarint()
		if err != nil {
			return out, err
		}
		db, err := r.readBytes(int(dn))
		if err != nil {
			return out, err
		}
		if len(db) > 0 {
			out.DenseNumericVector = bytes.Clone(db)
		}
		bn, err := r.readUvarint()
		if err != nil {
			return out, err
		}
		bb, err := r.readBytes(int(bn))
		if err != nil {
			return out, err
		}
		if len(bb) > 0 {
			out.Bytes = bytes.Clone(bb)
		}
		ep, err := r.readUvarint()
		if err != nil {
			return out, err
		}
		bp, err := r.readUvarint()
		if err != nil {
			return out, err
		}
		bpr, err := r.readUvarint()
		if err != nil {
			return out, err
		}
		out.ElementsPerRow = int(ep)
		out.BitsPerElement = int(bp)
		out.BytesPerRow = int(bpr)
	}
	return out, nil
}

type spillRowRef struct {
	physRow uint32
	partRow uint32
}

// globalSortPartIDs holds row IDs for one L0 part in a 100% pointer-free
// representation (eliminating [][]byte slice headers during scatter/merge).
type globalSortPartIDs struct {
	isDenseRange bool
	baseID       uint64
	fixedWidth   int
	arena        []byte
	offsets      []uint32
}

func (p *globalSortPartIDs) reset() {
	p.isDenseRange = false
	p.baseID = 0
	p.fixedWidth = 0
	p.arena = p.arena[:0]
	p.offsets = append(p.offsets[:0], 0)
}

func (p *globalSortPartIDs) appendID(id []byte) error {
	if uint64(len(p.arena))+uint64(len(id)) > math.MaxUint32 {
		return fmt.Errorf("collections: global sort-merge part id arena exceeds uint32 capacity")
	}
	if len(p.offsets) == 0 {
		p.offsets = append(p.offsets, 0)
	}
	p.arena = append(p.arena, id...)
	p.offsets = append(p.offsets, uint32(len(p.arena)))
	return nil
}

// globalSortSplitterPlan flattens the leading sort-key columns of splitters
// into contiguous cache-friendly slices so Phase 2 bucket lookup avoids per-row
// globalSortKeyAtom boxing and pointer chasing, including col0 ties and
// dictionary-coded string leading keys.
type globalSortSplitterPlan struct {
	splitters [][]globalSortKeyAtom
	dirs      []ColumnSortDirection
	col0Kind  uint8 // 1=int64, 2=uint64, 3=string
	col0Desc  bool
	col0I64   []int64
	col0U64   []uint64
	col0Str   []string
	col1Kind  uint8 // 0=none, 1=int64, 2=uint64, 3=string
	col1Desc  bool
	col1I64   []int64
	col1U64   []uint64
	col1Str   []string
}

func newGlobalSortSplitterPlan(splitters [][]globalSortKeyAtom, dirs []ColumnSortDirection) globalSortSplitterPlan {
	p := globalSortSplitterPlan{
		splitters: splitters,
		dirs:      dirs,
	}
	if len(splitters) == 0 || len(dirs) == 0 {
		return p
	}
	p.col0Desc = dirs[0] == ColumnSortDescending
	col0HasNullOrFloat := false
	for _, sp := range splitters {
		if sp[0].isNull || sp[0].isFloat64 {
			col0HasNullOrFloat = true
			break
		}
	}
	if !col0HasNullOrFloat {
		if splitters[0][0].isString {
			p.col0Kind = 3
			p.col0Str = make([]string, len(splitters))
			for i, sp := range splitters {
				p.col0Str[i] = sp[0].str
			}
		} else if splitters[0][0].isUint64 {
			p.col0Kind = 2
			p.col0U64 = make([]uint64, len(splitters))
			for i, sp := range splitters {
				p.col0U64[i] = sp[0].u64
			}
		} else {
			p.col0Kind = 1
			p.col0I64 = make([]int64, len(splitters))
			for i, sp := range splitters {
				p.col0I64[i] = sp[0].i64
			}
		}
	}
	if len(dirs) > 1 && len(splitters[0]) > 1 {
		p.col1Desc = dirs[1] == ColumnSortDescending
		col1HasNullOrFloat := false
		for _, sp := range splitters {
			if sp[1].isNull || sp[1].isFloat64 {
				col1HasNullOrFloat = true
				break
			}
		}
		if !col1HasNullOrFloat {
			if splitters[0][1].isString {
				p.col1Kind = 3
				p.col1Str = make([]string, len(splitters))
				for i, sp := range splitters {
					p.col1Str[i] = sp[1].str
				}
			} else if splitters[0][1].isUint64 {
				p.col1Kind = 2
				p.col1U64 = make([]uint64, len(splitters))
				for i, sp := range splitters {
					p.col1U64[i] = sp[1].u64
				}
			} else {
				p.col1Kind = 1
				p.col1I64 = make([]int64, len(splitters))
				for i, sp := range splitters {
					p.col1I64[i] = sp[1].i64
				}
			}
		}
	}
	return p
}

// globalSortPartCol0StringLookup caches per-dictionary-code splitter bounds
// for a part whose leading sort key is a dictionary-encoded string column.
type globalSortPartCol0StringLookup struct {
	lo []int32
	hi []int32
}

func (l *globalSortPartCol0StringLookup) build(p *globalSortSplitterPlan, dict []string) {
	n := len(dict)
	if cap(l.lo) < n {
		l.lo = make([]int32, n)
		l.hi = make([]int32, n)
	} else {
		l.lo = l.lo[:n]
		l.hi = l.hi[:n]
	}
	col0 := p.col0Str
	m := len(col0)
	if !p.col0Desc {
		for code, s := range dict {
			// lower_bound: first splitter with col0[i] >= s
			lo, hi := 0, m
			for lo < hi {
				mid := int(uint(lo+hi) >> 1)
				if col0[mid] < s {
					lo = mid + 1
				} else {
					hi = mid
				}
			}
			first := lo
			// upper_bound: first splitter with col0[i] > s
			hi = m
			for lo < hi {
				mid := int(uint(lo+hi) >> 1)
				if col0[mid] <= s {
					lo = mid + 1
				} else {
					hi = mid
				}
			}
			l.lo[code] = int32(first)
			l.hi[code] = int32(lo)
		}
	} else {
		for code, s := range dict {
			// descending: first splitter with col0[i] <= s
			lo, hi := 0, m
			for lo < hi {
				mid := int(uint(lo+hi) >> 1)
				if col0[mid] > s {
					lo = mid + 1
				} else {
					hi = mid
				}
			}
			first := lo
			// first splitter with col0[i] < s
			hi = m
			for lo < hi {
				mid := int(uint(lo+hi) >> 1)
				if col0[mid] >= s {
					lo = mid + 1
				} else {
					hi = mid
				}
			}
			l.lo[code] = int32(first)
			l.hi[code] = int32(lo)
		}
	}
}

func (p *globalSortSplitterPlan) findBucketFastWithStrLookup(
	part *globalSortTypedPartBuffer,
	sortColIdxInTyped []int,
	partRow int,
	keyBuf []globalSortKeyAtom,
	strLookup *globalSortPartCol0StringLookup,
) (int, error) {
	if len(p.splitters) == 0 {
		return 0, nil
	}
	if p.col0Kind == 3 && strLookup != nil {
		c0 := &part.columns[sortColIdxInTyped[0]]
		if c0.kind == gsPartColString {
			code := c0.i64[partRow]
			if uint64(code) < uint64(len(strLookup.lo)) {
				lo := int(strLookup.lo[code])
				hi := int(strLookup.hi[code])
				if len(sortColIdxInTyped) == 1 {
					return hi, nil
				}
				if lo == hi {
					return lo, nil
				}
				for lo < hi {
					mid := int(uint(lo+hi) >> 1)
					cmp, err := p.compareRemainingCols(part, sortColIdxInTyped, partRow, mid)
					if err != nil {
						return 0, err
					}
					if cmp < 0 {
						hi = mid
					} else {
						lo = mid + 1
					}
				}
				return lo, nil
			}
		}
	}
	return p.findBucketFast(part, sortColIdxInTyped, partRow, keyBuf)
}

func (p *globalSortSplitterPlan) findBucketFast(
	part *globalSortTypedPartBuffer,
	sortColIdxInTyped []int,
	partRow int,
	keyBuf []globalSortKeyAtom,
) (int, error) {
	if len(p.splitters) == 0 {
		return 0, nil
	}
	c0 := &part.columns[sortColIdxInTyped[0]]
	multiCol := len(sortColIdxInTyped) > 1
	if p.col0Kind == 1 {
		var v int64
		okFast := true
		switch c0.kind {
		case gsPartColInt64, gsPartColBool:
			v = c0.i64[partRow]
		case gsPartColInt32:
			v = int64(c0.i32[partRow])
		case gsPartColInt16:
			v = int64(c0.i16[partRow])
		case gsPartColInt8:
			v = int64(c0.i8[partRow])
		default:
			okFast = false
		}
		if okFast {
			col0 := p.col0I64
			lo, hi := 0, len(col0)
			if !p.col0Desc {
				for lo < hi {
					mid := int(uint(lo+hi) >> 1)
					sv := col0[mid]
					if v < sv {
						hi = mid
					} else if v > sv {
						lo = mid + 1
					} else if !multiCol {
						lo = mid + 1
					} else {
						cmp, err := p.compareRemainingCols(part, sortColIdxInTyped, partRow, mid)
						if err != nil {
							return 0, err
						}
						if cmp < 0 {
							hi = mid
						} else {
							lo = mid + 1
						}
					}
				}
			} else {
				for lo < hi {
					mid := int(uint(lo+hi) >> 1)
					sv := col0[mid]
					if v > sv {
						hi = mid
					} else if v < sv {
						lo = mid + 1
					} else if !multiCol {
						lo = mid + 1
					} else {
						cmp, err := p.compareRemainingCols(part, sortColIdxInTyped, partRow, mid)
						if err != nil {
							return 0, err
						}
						if cmp < 0 {
							hi = mid
						} else {
							lo = mid + 1
						}
					}
				}
			}
			return lo, nil
		}
	} else if p.col0Kind == 2 {
		var v uint64
		okFast := true
		switch c0.kind {
		case gsPartColUint64:
			v = c0.u64[partRow]
		case gsPartColUint32:
			v = uint64(c0.u32[partRow])
		case gsPartColUint16:
			v = uint64(c0.u16[partRow])
		case gsPartColUint8:
			v = uint64(c0.u8[partRow])
		default:
			okFast = false
		}
		if okFast {
			col0 := p.col0U64
			lo, hi := 0, len(col0)
			if !p.col0Desc {
				for lo < hi {
					mid := int(uint(lo+hi) >> 1)
					sv := col0[mid]
					if v < sv {
						hi = mid
					} else if v > sv {
						lo = mid + 1
					} else if !multiCol {
						lo = mid + 1
					} else {
						cmp, err := p.compareRemainingCols(part, sortColIdxInTyped, partRow, mid)
						if err != nil {
							return 0, err
						}
						if cmp < 0 {
							hi = mid
						} else {
							lo = mid + 1
						}
					}
				}
			} else {
				for lo < hi {
					mid := int(uint(lo+hi) >> 1)
					sv := col0[mid]
					if v > sv {
						hi = mid
					} else if v < sv {
						lo = mid + 1
					} else if !multiCol {
						lo = mid + 1
					} else {
						cmp, err := p.compareRemainingCols(part, sortColIdxInTyped, partRow, mid)
						if err != nil {
							return 0, err
						}
						if cmp < 0 {
							hi = mid
						} else {
							lo = mid + 1
						}
					}
				}
			}
			return lo, nil
		}
	}
	for si, tIdx := range sortColIdxInTyped {
		atom, err := part.sortAtomAt(tIdx, partRow)
		if err != nil {
			return 0, err
		}
		keyBuf[si] = atom
	}
	return findGlobalSortBucket(p.splitters, p.dirs, keyBuf), nil
}

func (p *globalSortSplitterPlan) compareRemainingCols(
	part *globalSortTypedPartBuffer,
	sortColIdxInTyped []int,
	partRow int,
	splitterIdx int,
) (int, error) {
	// Fast non-boxing comparison for col1 (the overwhelmingly most common
	// tie-breaker when col0 has repeated values across buckets).
	startIdx := 1
	if p.col1Kind != 0 {
		c1 := &part.columns[sortColIdxInTyped[1]]
		var cmp int
		handled := false
		switch p.col1Kind {
		case 1:
			var v int64
			handled = true
			switch c1.kind {
			case gsPartColInt64, gsPartColBool:
				v = c1.i64[partRow]
			case gsPartColInt32:
				v = int64(c1.i32[partRow])
			case gsPartColInt16:
				v = int64(c1.i16[partRow])
			case gsPartColInt8:
				v = int64(c1.i8[partRow])
			default:
				handled = false
			}
			if handled {
				sv := p.col1I64[splitterIdx]
				if v < sv {
					cmp = -1
				} else if v > sv {
					cmp = 1
				}
			}
		case 2:
			var v uint64
			handled = true
			switch c1.kind {
			case gsPartColUint64:
				v = c1.u64[partRow]
			case gsPartColUint32:
				v = uint64(c1.u32[partRow])
			case gsPartColUint16:
				v = uint64(c1.u16[partRow])
			case gsPartColUint8:
				v = uint64(c1.u8[partRow])
			default:
				handled = false
			}
			if handled {
				sv := p.col1U64[splitterIdx]
				if v < sv {
					cmp = -1
				} else if v > sv {
					cmp = 1
				}
			}
		case 3:
			if c1.kind == gsPartColString && len(c1.dictByCode) > 0 {
				code := c1.i64[partRow]
				if uint64(code) < uint64(len(c1.dictByCode)) {
					handled = true
					s := c1.dictByCode[code]
					sv := p.col1Str[splitterIdx]
					if s < sv {
						cmp = -1
					} else if s > sv {
						cmp = 1
					}
				}
			}
		}
		if handled {
			if cmp != 0 {
				if p.col1Desc {
					return -cmp, nil
				}
				return cmp, nil
			}
			startIdx = 2
		}
	}
	sp := p.splitters[splitterIdx]
	for si := startIdx; si < len(sortColIdxInTyped); si++ {
		atom, err := part.sortAtomAt(sortColIdxInTyped[si], partRow)
		if err != nil {
			return 0, err
		}
		if cmp := compareGlobalSortKeyAtom(atom, sp[si], p.dirs[si]); cmp != 0 {
			return cmp, nil
		}
	}
	return 0, nil
}

type globalSortSpillEncodeScratch struct {
	flags            []uint8
	codes            []uint32
	localDictIdx     []uint32 // pointer-free indices into source dict (zero []string copy on fast path)
	localDict        []string // used only on fallback string path
	localDictMap     map[string]uint32
	codeRemap        []uint32
	codeRemapGen     []uint32
	remapEpoch       uint32
	preflightCode    []uint32
	preflightGen     []uint32
	preflightEpoch   uint32
	preflightStrMaps []map[string]uint32
	compBuf          []byte
}

func (s *globalSortSpillEncodeScratch) nextPreflightEpoch(totalDictCodes int) uint32 {
	if totalDictCodes <= 0 {
		return 0
	}
	if cap(s.preflightGen) < totalDictCodes {
		s.preflightCode = make([]uint32, totalDictCodes)
		s.preflightGen = make([]uint32, totalDictCodes)
		s.preflightEpoch = 1
		return 1
	}
	s.preflightCode = s.preflightCode[:totalDictCodes]
	s.preflightGen = s.preflightGen[:totalDictCodes]
	s.preflightEpoch++
	if s.preflightEpoch == 0 {
		clear(s.preflightGen)
		s.preflightEpoch = 1
	}
	return s.preflightEpoch
}

func (s *globalSortSpillEncodeScratch) preparePreflightStrMaps(count int) []map[string]uint32 {
	if count <= 0 {
		return nil
	}
	if cap(s.preflightStrMaps) < count {
		next := make([]map[string]uint32, count)
		copy(next, s.preflightStrMaps)
		s.preflightStrMaps = next
	} else {
		s.preflightStrMaps = s.preflightStrMaps[:count]
	}
	for i := 0; i < count; i++ {
		if s.preflightStrMaps[i] == nil {
			s.preflightStrMaps[i] = make(map[string]uint32)
		} else {
			clear(s.preflightStrMaps[i])
		}
	}
	return s.preflightStrMaps
}

func (s *globalSortSpillEncodeScratch) clearPreflightStrMaps() {
	for i := range s.preflightStrMaps {
		clear(s.preflightStrMaps[i])
	}
}

func (s *globalSortSpillEncodeScratch) prepareCodes(n int) []uint32 {
	if cap(s.codes) < n {
		s.codes = make([]uint32, n)
	} else {
		s.codes = s.codes[:n]
	}
	return s.codes
}

func (s *globalSortSpillEncodeScratch) prepareBuffers(n int) ([]uint8, []uint32) {
	if cap(s.flags) < n {
		s.flags = make([]uint8, n)
	} else {
		s.flags = s.flags[:n]
	}
	if cap(s.codes) < n {
		s.codes = make([]uint32, n)
	} else {
		s.codes = s.codes[:n]
	}
	return s.flags, s.codes
}

func (s *globalSortSpillEncodeScratch) nextRemapEpoch(dictLen int) uint32 {
	if cap(s.codeRemap) < dictLen {
		s.codeRemap = make([]uint32, dictLen)
		s.codeRemapGen = make([]uint32, dictLen)
		s.remapEpoch = 1
		return 1
	}
	s.codeRemap = s.codeRemap[:dictLen]
	s.codeRemapGen = s.codeRemapGen[:dictLen]
	s.remapEpoch++
	if s.remapEpoch == 0 {
		clear(s.codeRemapGen)
		s.remapEpoch = 1
	}
	return s.remapEpoch
}

func (s *globalSortSpillEncodeScratch) clearLocalDictScratch() {
	clear(s.localDict)
	s.localDict = s.localDict[:0]
	if s.localDictMap != nil {
		clear(s.localDictMap)
	}
}

func (s *globalSortSpillEncodeScratch) resetLocalDictMap() {
	clear(s.localDict)
	s.localDict = s.localDict[:0]
	if s.localDictMap == nil {
		s.localDictMap = make(map[string]uint32)
	} else {
		clear(s.localDictMap)
	}
}

type globalSortSpillDecodeScratch struct {
	remap []uint32
}

func (s *globalSortSpillDecodeScratch) ensureRemap(n int) []uint32 {
	if cap(s.remap) < n {
		s.remap = make([]uint32, n)
	} else {
		s.remap = s.remap[:n]
	}
	return s.remap
}

// encodeGlobalSortSpillChunk encodes a subset of rows from one L0 part in a
// compact columnar format (with local dictionary deduplication for strings)
// ready for s2 compression.
// inMemBucketsFitBudgetWithSortScratch returns true when the total retained
// capacity across all in-memory buckets plus a conservative bound for Phase 3
// sort scratch (order, sort-entry, and string dict-rank buffers across the
// largest buckets that may sort concurrently) fits within totalBudget.
func inMemBucketsFitBudgetWithSortScratch(
	buckets []*compactSortBucket,
	sortColIdxInAll []int,
	bucketWorkers int,
	totalBudget int64,
) bool {
	if totalBudget <= 0 {
		return true
	}
	if bucketWorkers < 1 {
		bucketWorkers = 1
	}
	return resolveGlobalSortInMemSortWorkers(buckets, sortColIdxInAll, bucketWorkers, totalBudget, 0) >= bucketWorkers
}

func saturatingAddInt64(a, b int64) int64 {
	if a <= 0 {
		if b < 0 {
			return 0
		}
		return b
	}
	if b <= 0 {
		return a
	}
	if b > math.MaxInt64-a {
		return math.MaxInt64
	}
	return a + b
}

func saturatingMulInt64(a, b int64) int64 {
	if a <= 0 || b <= 0 {
		return 0
	}
	if a > math.MaxInt64/b {
		return math.MaxInt64
	}
	return a * b
}

func scaleCeilInt64(total int64, num, den int) int64 {
	if total <= 0 || num <= 0 || den <= 0 {
		return 0
	}
	if num >= den {
		return total
	}
	q := total / int64(den)
	r := total % int64(den)
	part := saturatingMulInt64(q, int64(num))
	rem := saturatingMulInt64(r, int64(num))
	if rem > 0 {
		extra := rem / int64(den)
		if rem%int64(den) != 0 {
			extra++
		}
		part = saturatingAddInt64(part, extra)
	}
	return part
}

// globalSortMaxEstimatedDictSectionBytes is a conservative ceiling below the
// 256 MiB typedcolumn DICT v2 section raw-byte limit. Above-target skewed
// buckets (targetRows < rows <= splitThreshold) are split into targetRows
// parts when their estimated uncompressed dictionary section reaches this
// threshold so extreme high-cardinality string columns cannot exceed the codec
// limit, while low-cardinality skewed buckets stay unsplit.
const globalSortMaxEstimatedDictSectionBytes int64 = 224 << 20

func estimateCompactSortBucketDictSectionBytes(b *compactSortBucket) int64 {
	if b == nil || b.rows <= 0 {
		return 0
	}
	// DICT v2 header: magic(4) + version(2) + reserved(2) + count(4).
	var est int64 = 12
	for i := range b.cols {
		col := &b.cols[i]
		if col.spec.ValueType != ColumnStoreValueString {
			continue
		}
		entries := int64(col.strDict.count())
		if entries <= 0 {
			continue
		}
		// Table entry: strLen(4) + name + entryCount(4) + flags(2) + codec(2) + offset(8) + compLen(8) + rawLen(8).
		est = saturatingAddInt64(est, saturatingAddInt64(36, int64(len(col.spec.Name))))
		// Dense block upper bound: 4-byte length prefix per entry + arena bytes.
		est = saturatingAddInt64(est, saturatingAddInt64(saturatingMulInt64(entries, 4), int64(len(col.strDict.arena))))
	}
	return est
}

func compactSortBucketShouldSplitWithLimit(b *compactSortBucket, splitThreshold, targetRows int, maxDictBytes int64) bool {
	if b == nil || b.rows <= 0 {
		return false
	}
	if b.rows > splitThreshold {
		return true
	}
	if maxDictBytes > 0 && targetRows > 0 && b.rows > targetRows && estimateCompactSortBucketDictSectionBytes(b) >= maxDictBytes {
		return true
	}
	return false
}

func compactSortBucketShouldSplit(b *compactSortBucket, splitThreshold, targetRows int) bool {
	return compactSortBucketShouldSplitWithLimit(b, splitThreshold, targetRows, globalSortMaxEstimatedDictSectionBytes)
}

func compactSortBucketEmitRowsForBucket(b *compactSortBucket, splitThreshold, targetRows int) int {
	if b == nil || b.rows <= 0 {
		return 0
	}
	if !compactSortBucketShouldSplit(b, splitThreshold, targetRows) {
		return b.rows
	}
	if targetRows > 0 && targetRows < b.rows {
		return targetRows
	}
	return b.rows
}

func compactSortBucketEmitRows(bucketRows, splitThreshold, targetRows int) int {
	if bucketRows <= 0 {
		return 0
	}
	if bucketRows <= splitThreshold {
		return bucketRows
	}
	if targetRows > 0 && targetRows < bucketRows {
		return targetRows
	}
	return bucketRows
}

func compactSortBucketAllCompact(b *compactSortBucket, sortColIdxInAll []int) bool {
	if b == nil {
		return true
	}
	for _, cIdx := range sortColIdxInAll {
		if cIdx < 0 || cIdx >= len(b.cols) {
			return false
		}
		col := &b.cols[cIdx]
		switch col.spec.ValueType {
		case ColumnStoreValueInt64, ColumnStoreValueUint64:
			if col.flags != nil {
				return false
			}
		case ColumnStoreValueInt32, ColumnStoreValueInt16, ColumnStoreValueInt8,
			ColumnStoreValueUint32, ColumnStoreValueUint16, ColumnStoreValueUint8,
			ColumnStoreValueBool, ColumnStoreValueString:
		default:
			return false
		}
	}
	return true
}

func estimateCompactSortBucketSortScratchBytes(b *compactSortBucket, sortColIdxInAll []int) int64 {
	if b == nil || b.rows <= 1 {
		return 0
	}
	// order ([]uint32) + conservative sort-entry/temp scratch per row;
	// when falling back to keySlab ([]globalSortKeyAtom), also reserve
	// len(sortColIdxInAll) * sizeof(globalSortKeyAtom) bytes per row.
	perRow := int64(68)
	if !compactSortBucketAllCompact(b, sortColIdxInAll) {
		atomSlabPerRow := saturatingMulInt64(int64(len(sortColIdxInAll)), int64(unsafe.Sizeof(globalSortKeyAtom{})))
		perRow = saturatingAddInt64(perRow, atomSlabPerRow)
	}
	est := saturatingMulInt64(int64(b.rows), perRow)
	dictEntryScratchBytes := int64(8) + int64(unsafe.Sizeof(compactDictSortEntry{}))
	for _, cIdx := range sortColIdxInAll {
		if cIdx >= 0 && cIdx < len(b.cols) && b.cols[cIdx].spec.ValueType == ColumnStoreValueString {
			est = saturatingAddInt64(est, saturatingMulInt64(int64(b.cols[cIdx].strDict.count()), dictEntryScratchBytes))
		}
	}
	return est
}

// estimateCompactSortBucketEmitStagingBytes bounds the transient output staging
// memory allocated while emitting emitRows from b while b itself remains live
// (typed-column builder buffers / batch scratch, full-dictionary remap, sort,
// and double-packed string buffers, plus rounded declared-value row slabs and
// per-row string copy bounds when declaredEmit is true). Variable-length
// payloads (idArena, string dictionaries, fallback bytes) are NOT prorated by
// emitRows/b.rows because a single sorted output slice can carry most of the
// bucket's variable-length payload.
func estimateCompactSortBucketEmitStagingBytes(b *compactSortBucket, emitRows int, declaredEmit bool) int64 {
	if b == nil || b.rows <= 0 || emitRows <= 0 {
		return 0
	}
	if emitRows > b.rows {
		emitRows = b.rows
	}
	varBytes := int64(len(b.idArena))
	var dictScratch int64
	var packedExtra int64
	var declaredStrCopyBytes int64
	useCachedDeclaredStr := declaredEmit && emitRows == b.rows && b.declaredStrCopyBytesValid
	if useCachedDeclaredStr {
		declaredStrCopyBytes = b.declaredStrCopyBytes
	}
	dictEntryScratchBytes := int64(17) + int64(unsafe.Sizeof(compactDictSortEntry{}))
	for i := range b.cols {
		col := &b.cols[i]
		if col.spec.ValueType == ColumnStoreValueString {
			arenaLen := int64(len(col.strDict.arena))
			varBytes = saturatingAddInt64(varBytes, arenaLen)
			// Fast typed-string emitter keeps packed []byte live while copying
			// into an immutable string, plus usedCodes (4B) + used (1B) +
			// packedLens (4B) + bucketToFinal (8B) + sort entries sized to the
			// full source dictionary.
			packedExtra = saturatingAddInt64(packedExtra, arenaLen)
			dictScratch = saturatingAddInt64(dictScratch, saturatingMulInt64(int64(col.strDict.count()), dictEntryScratchBytes))
			if declaredEmit && col.strDict.count() > 0 && len(col.codes) > 0 {
				if emitRows == b.rows {
					if !useCachedDeclaredStr {
						limit := b.rows
						if len(col.codes) < limit {
							limit = len(col.codes)
						}
						for r := 0; r < limit; r++ {
							if col.flags != nil && r < len(col.flags) && col.flags[r] != compactFlagPresent {
								continue
							}
							code := int(col.codes[r])
							if code >= 0 && code+1 < len(col.strDict.offsets) {
								entryLen := int64(col.strDict.offsets[code+1] - col.strDict.offsets[code])
								declaredStrCopyBytes = saturatingAddInt64(declaredStrCopyBytes, entryLen)
							}
						}
					}
				} else {
					var maxLen int64
					for c := 0; c+1 < len(col.strDict.offsets); c++ {
						if l := int64(col.strDict.offsets[c+1] - col.strDict.offsets[c]); l > maxLen {
							maxLen = l
						}
					}
					declaredStrCopyBytes = saturatingAddInt64(declaredStrCopyBytes, saturatingMulInt64(int64(emitRows), maxLen))
				}
			}
		}
		if col.fallbackBytes > 0 {
			varBytes = saturatingAddInt64(varBytes, col.fallbackBytes)
		}
	}
	baseBytes := b.estimatedBytes()
	if baseBytes <= 0 {
		baseBytes = b.capacityBytes()
	}
	fixedBytes := baseBytes - varBytes
	if fixedBytes < 0 {
		fixedBytes = 0
	}
	est := saturatingAddInt64(scaleCeilInt64(fixedBytes, emitRows, b.rows), varBytes)
	est = saturatingAddInt64(est, packedExtra)
	est = saturatingAddInt64(est, dictScratch)
	if declaredEmit {
		rowBytes := saturatingMulInt64(int64(emitRows), int64(unsafe.Sizeof(columnDeclaredRow{})))
		var slabCapValues int64
		numCols := len(b.cols)
		if numCols > 0 {
			const slabRows = 4096
			for start := 0; start < emitRows; start += slabRows {
				end := start + slabRows
				if end > emitRows {
					end = emitRows
				}
				slabCapValues = saturatingAddInt64(slabCapValues, int64(columnDeclaredValueSlabAllocCap((end-start)*numCols)))
			}
		}
		slabBytes := saturatingMulInt64(slabCapValues, int64(unsafe.Sizeof(columnDeclaredValue{})))
		est = saturatingAddInt64(est, saturatingAddInt64(rowBytes, slabBytes))
		est = saturatingAddInt64(est, declaredStrCopyBytes)
	}
	return est
}

func compactSortBucketFitsBudget(retained, sortScratch, emitScratch, totalBudget int64) bool {
	if totalBudget <= 0 {
		return true
	}
	if retained < 0 || sortScratch < 0 || emitScratch < 0 {
		return false
	}
	if retained > totalBudget {
		return false
	}
	rem := totalBudget - retained
	if sortScratch > rem {
		return false
	}
	rem -= sortScratch
	return emitScratch <= rem
}

// resolveGlobalSortInMemSortWorkers returns the largest worker count in
// [1..maxWorkers] for which total retained in-memory bucket capacity plus
// concurrent Phase 3 sort scratch (for buckets with rows > splitThreshold)
// fits within totalBudget, or 0 if even a single worker exceeds totalBudget
// (requiring disk spill fallback).
func resolveGlobalSortInMemSortWorkers(
	buckets []*compactSortBucket,
	sortColIdxInAll []int,
	maxWorkers int,
	totalBudget int64,
	splitThreshold int,
) int {
	return resolveGlobalSortInMemWorkers(buckets, sortColIdxInAll, maxWorkers, totalBudget, splitThreshold, 0, false)
}

// resolveGlobalSortInMemWorkers returns the largest worker count in
// [1..maxWorkers] for which total retained in-memory bucket capacity plus
// concurrent Phase 3 emitter staging (including buckets at or below
// splitThreshold that skip sorting) and sort scratch (charged separately only
// when rows > splitThreshold) fits within totalBudget, or 0 if even a single
// active emitter exceeds totalBudget (requiring disk spill fallback).
func resolveGlobalSortInMemWorkers(
	buckets []*compactSortBucket,
	sortColIdxInAll []int,
	maxWorkers int,
	totalBudget int64,
	splitThreshold int,
	targetRows int,
	declaredEmit bool,
) int {
	return resolveGlobalSortInMemWorkersWithMustSort(
		buckets, sortColIdxInAll, maxWorkers, totalBudget, splitThreshold, targetRows, declaredEmit, false,
	)
}

func resolveGlobalSortInMemWorkersWithMustSort(
	buckets []*compactSortBucket,
	sortColIdxInAll []int,
	maxWorkers int,
	totalBudget int64,
	splitThreshold int,
	targetRows int,
	declaredEmit bool,
	mustSortBucket bool,
) int {
	if maxWorkers < 1 {
		maxWorkers = 1
	}
	if totalBudget <= 0 {
		return maxWorkers
	}
	var retained int64
	var scratchSizes []int64
	for _, b := range buckets {
		if b == nil {
			continue
		}
		capBytes := b.capacityBytes()
		if capBytes > math.MaxInt64-retained {
			return 0
		}
		retained += capBytes
		if b.rows <= 0 {
			continue
		}
		emitRows := compactSortBucketEmitRowsForBucket(b, splitThreshold, targetRows)
		emitScratch := estimateCompactSortBucketEmitStagingBytes(b, emitRows, declaredEmit)
		var sortScratch int64
		if b.rows > 1 && (mustSortBucket || compactSortBucketShouldSplit(b, splitThreshold, targetRows)) {
			sortScratch = estimateCompactSortBucketSortScratchBytes(b, sortColIdxInAll)
		}
		workerScratch := saturatingAddInt64(emitScratch, sortScratch)
		if workerScratch > 0 {
			scratchSizes = append(scratchSizes, workerScratch)
		}
	}
	if retained > totalBudget {
		return 0
	}
	if len(scratchSizes) == 0 {
		return maxWorkers
	}
	sort.Slice(scratchSizes, func(i, j int) bool { return scratchSizes[i] > scratchSizes[j] })
	limit := len(scratchSizes)
	if limit > maxWorkers {
		limit = maxWorkers
	}
	var activeScratch int64
	fit := 0
	for i := 0; i < limit; i++ {
		s := scratchSizes[i]
		if s > math.MaxInt64-activeScratch || retained > totalBudget-(activeScratch+s) {
			break
		}
		activeScratch += s
		fit = i + 1
	}
	if fit == len(scratchSizes) {
		return maxWorkers
	}
	return fit
}

// resolveGlobalSortDirectWorkersAndBudget picks the largest worker count in
// [1..defaultWorkers] whose per-worker budget keeps maxGroupEstBytes <=
// perWorkerBudget/2, returning (0, 0) only if even 1 worker cannot fit
// maxGroupEstBytes. This prevents higher worker concurrency from rejecting
// direct compaction when reducing concurrency fits the aggregate budget.
func resolveGlobalSortDirectWorkersAndBudget(
	explicitMemBudget int64,
	numGroups int,
	maxGroupEstBytes int64,
	cols []ColumnStoreColumn,
	targetRows int,
) (int, int64) {
	var rawAutoTotalBudget int64
	if explicitMemBudget <= 0 {
		rawAutoTotalBudget = resolveGlobalSortRawAutoTotalBudgetBytes()
	}
	return resolveGlobalSortDirectWorkersAndBudgetWithInputs(
		explicitMemBudget,
		numGroups,
		maxGroupEstBytes,
		runtime.GOMAXPROCS(0),
		globalSortMergeBucketWorkersOverride,
		rawAutoTotalBudget,
		cols,
		targetRows,
	)
}

func resolveGlobalSortDirectWorkersAndBudgetWithInputs(
	explicitMemBudget int64,
	numGroups int,
	maxGroupEstBytes int64,
	maxProcs int,
	workersOverride int,
	rawAutoTotalBudget int64,
	cols []ColumnStoreColumn,
	targetRows int,
) (int, int64) {
	if numGroups <= 0 || maxGroupEstBytes <= 0 {
		return 0, 0
	}
	workers, perWorkerBudget := resolveGlobalSortMergeBucketWorkersAndBudgetForSchemaWithInputs(
		explicitMemBudget,
		numGroups,
		maxProcs,
		workersOverride,
		rawAutoTotalBudget,
		cols,
		targetRows,
	)
	if maxGroupEstBytes <= perWorkerBudget/2 {
		return workers, perWorkerBudget
	}
	if workersOverride > 0 {
		return 0, 0
	}
	for w := workers - 1; w >= 1; w-- {
		_, b := resolveGlobalSortMergeBucketWorkersAndBudgetForSchemaWithInputs(
			explicitMemBudget,
			numGroups,
			maxProcs,
			w,
			rawAutoTotalBudget,
			cols,
			targetRows,
		)
		if maxGroupEstBytes <= b/2 {
			return w, b
		}
	}
	return 0, 0
}

func resolveGlobalSortInMemScatterTotalBudget(explicitMemBudget int64) int64 {
	var rawAutoTotalBudget int64
	if explicitMemBudget <= 0 {
		rawAutoTotalBudget = resolveGlobalSortRawAutoTotalBudgetBytes()
	}
	return resolveGlobalSortInMemScatterTotalBudgetWithInputs(explicitMemBudget, rawAutoTotalBudget)
}

func resolveGlobalSortInMemScatterTotalBudgetWithInputs(explicitMemBudget, rawAutoTotalBudget int64) int64 {
	if explicitMemBudget > 0 {
		return explicitMemBudget
	}
	if rawAutoTotalBudget <= globalSortHighRAMAutoBudgetThresholdBytes {
		if rawAutoTotalBudget > maxGlobalSortInMemAutoTotalBudgetBytes {
			return maxGlobalSortInMemAutoTotalBudgetBytes
		}
		return rawAutoTotalBudget
	}
	scaled := rawAutoTotalBudget / 2
	if rawAutoTotalBudget >= globalSortVeryHighRAMAutoBudgetThresholdBytes {
		scaled = rawAutoTotalBudget
	}
	if scaled > maxGlobalSortInMemHighRAMAutoTotalBudgetBytes {
		scaled = maxGlobalSortInMemHighRAMAutoTotalBudgetBytes
	}
	if scaled < maxGlobalSortInMemAutoTotalBudgetBytes {
		scaled = maxGlobalSortInMemAutoTotalBudgetBytes
	}
	return scaled
}

func estimateGlobalSortSpillChunkBytes(cols []ColumnStoreColumn, partIDs *globalSortPartIDs, n int) int {
	if n <= 0 {
		return 4
	}
	est := 4
	if partIDs != nil {
		if partIDs.isDenseRange {
			est += n * 9
		} else if partIDs.fixedWidth > 0 {
			est += n * (partIDs.fixedWidth + 1)
		} else {
			est += n * 16
		}
	}
	for i := range cols {
		switch cols[i].ValueType {
		case ColumnStoreValueInt64, ColumnStoreValueUint64, ColumnStoreValueDouble:
			est += 1 + n*8
		case ColumnStoreValueInt32, ColumnStoreValueUint32, ColumnStoreValueFloat32:
			est += 1 + n*4
		case ColumnStoreValueInt16, ColumnStoreValueUint16:
			est += 1 + n*2
		case ColumnStoreValueInt8, ColumnStoreValueUint8, ColumnStoreValueBool:
			est += 1 + n
		case ColumnStoreValueString:
			// Flag byte + dict count header + 1-byte code baseline per row.
			est += 5 + n
		default:
			est += 1 + n*4
		}
	}
	return est
}

func encodeGlobalSortSpillChunk(
	dst []byte,
	cols []ColumnStoreColumn,
	colRoutes []insertOnlyColumnRoute,
	partIDs *globalSortPartIDs,
	rowAssetVals [][]columnDeclaredValue,
	partBuf *globalSortTypedPartBuffer,
	refs []spillRowRef,
	scratch *globalSortSpillEncodeScratch,
) ([]byte, error) {
	return encodeGlobalSortSpillChunkAt(dst, 0, cols, colRoutes, partIDs, rowAssetVals, partBuf, refs, scratch)
}

func encodeGlobalSortSpillChunkAt(
	dst []byte,
	headReserve int,
	cols []ColumnStoreColumn,
	colRoutes []insertOnlyColumnRoute,
	partIDs *globalSortPartIDs,
	rowAssetVals [][]columnDeclaredValue,
	partBuf *globalSortTypedPartBuffer,
	refs []spillRowRef,
	scratch *globalSortSpillEncodeScratch,
) ([]byte, error) {
	if scratch == nil {
		scratch = &globalSortSpillEncodeScratch{}
	}
	defer func() {
		if len(scratch.localDict) > 0 || len(scratch.localDictMap) > 0 {
			scratch.clearLocalDictScratch()
		}
	}()
	n := len(refs)
	if estCap := headReserve + estimateGlobalSortSpillChunkBytes(cols, partIDs, n); cap(dst) < estCap {
		newCap := cap(dst) * 2
		if newCap < estCap {
			newCap = estCap
		}
		dst = make([]byte, headReserve, newCap)
	} else {
		dst = dst[:headReserve]
	}
	dst = binary.LittleEndian.AppendUint32(dst, uint32(n))
	if partIDs.isDenseRange {
		dst = slices.Grow(dst, n*9)
		base := len(dst)
		dst = dst[:base+n*9]
		out := dst[base:]
		baseID := partIDs.baseID
		pos := 0
		for _, ref := range refs {
			out[pos] = 8
			binary.BigEndian.PutUint64(out[pos+1:], baseID+uint64(ref.physRow))
			pos += 9
		}
	} else if partIDs.fixedWidth > 0 {
		w := partIDs.fixedWidth
		var lenHdr [binary.MaxVarintLen64]byte
		hdrLen := binary.PutUvarint(lenHdr[:], uint64(w))
		step := hdrLen + w
		dst = slices.Grow(dst, n*step)
		base := len(dst)
		dst = dst[:base+n*step]
		out := dst[base:]
		arena := partIDs.arena
		pos := 0
		for _, ref := range refs {
			copy(out[pos:], lenHdr[:hdrLen])
			off := int(ref.physRow) * w
			copy(out[pos+hdrLen:], arena[off:off+w])
			pos += step
		}
	} else {
		arena := partIDs.arena
		offsets := partIDs.offsets
		for _, ref := range refs {
			start := offsets[ref.physRow]
			end := offsets[ref.physRow+1]
			dst = appendUvarint(dst, uint64(end-start))
			dst = append(dst, arena[start:end]...)
		}
	}

	var dv columnDeclaredValue

	for colIdx, colSpec := range cols {
		route := colRoutes[colIdx]
		if colSpec.ValueType == ColumnStoreValueString {
			var flags []uint8
			var codes []uint32
			allPresent := true
			fastMapped := false

			if route.isTyped {
				tc := &partBuf.columns[route.srcIdx]
				if len(tc.dictByCode) > 0 {
					switch tc.kind {
					case gsPartColString:
						fastMapped = true
						codes = scratch.prepareCodes(n)
						dictLen := len(tc.dictByCode)
						epoch := scratch.nextRemapEpoch(dictLen)
						localIdx := scratch.localDictIdx[:0]
						codeRemap := scratch.codeRemap
						codeRemapGen := scratch.codeRemapGen
						srcVals := tc.i64
						for i, ref := range refs {
							srcCode := srcVals[ref.partRow]
							if uint64(srcCode) >= uint64(dictLen) {
								return nil, fmt.Errorf("collections: typed-column adapter row %d column %q: missing dictionary value for code %d", ref.partRow, tc.colName, srcCode)
							}
							if codeRemapGen[srcCode] != epoch {
								codeRemapGen[srcCode] = epoch
								localCode := uint32(len(localIdx))
								codeRemap[srcCode] = localCode
								localIdx = append(localIdx, uint32(srcCode))
								codes[i] = localCode
							} else {
								codes[i] = codeRemap[srcCode]
							}
						}
						scratch.localDictIdx = localIdx
						srcDict := tc.dictByCode
						dictBytes := 0
						for _, sc := range localIdx {
							sLen := len(srcDict[sc])
							if sLen < 0x80 {
								dictBytes += 1 + sLen
							} else {
								dictBytes += binary.MaxVarintLen64 + sLen
							}
						}
						dst = slices.Grow(dst, 5+dictBytes+n)
						dst = append(dst, 0) // all present
						dst = binary.LittleEndian.AppendUint32(dst, uint32(len(localIdx)))
						for _, sc := range localIdx {
							s := srcDict[sc]
							if len(s) < 0x80 {
								dst = append(dst, byte(len(s)))
							} else {
								dst = appendUvarint(dst, uint64(len(s)))
							}
							dst = append(dst, s...)
						}
						if len(localIdx) <= 0x80 {
							base := len(dst)
							dst = dst[:base+n]
							out := dst[base:]
							if n > 0 {
								_ = out[n-1]
								_ = codes[n-1]
							}
							for i := 0; i < n; i++ {
								out[i] = byte(codes[i])
							}
						} else if len(localIdx) <= 0x4000 {
							base := len(dst)
							dst = slices.Grow(dst, n*2)[:base+n*2]
							out := dst[base:]
							pos := 0
							for i := 0; i < n; i++ {
								c := codes[i]
								if c < 0x80 {
									out[pos] = byte(c)
									pos++
								} else {
									out[pos] = byte(c) | 0x80
									out[pos+1] = byte(c >> 7)
									pos += 2
								}
							}
							dst = dst[:base+pos]
						} else {
							dst = slices.Grow(dst, n*2)
							for i := 0; i < n; i++ {
								c := codes[i]
								if c < 0x80 {
									dst = append(dst, byte(c))
								} else {
									dst = appendUvarint(dst, uint64(c))
								}
							}
						}
					case gsPartColNullableScalar:
						if tc.scalarType == typedColumnCompactScalarString {
							fastMapped = true
							flags, codes = scratch.prepareBuffers(n)
							dictLen := len(tc.dictByCode)
							epoch := scratch.nextRemapEpoch(dictLen)
							localIdx := scratch.localDictIdx[:0]
							codeRemap := scratch.codeRemap
							codeRemapGen := scratch.codeRemapGen
							srcVals := tc.i64
							srcNulls := tc.nulls
							srcDefaults := tc.defaults
							for i, ref := range refs {
								pr := ref.partRow
								if srcNulls[pr] {
									flags[i] = compactFlagNull
									allPresent = false
									continue
								}
								if srcDefaults[pr] {
									flags[i] = compactFlagMissing
									allPresent = false
									continue
								}
								flags[i] = compactFlagPresent
								srcCode := srcVals[pr]
								if uint64(srcCode) >= uint64(dictLen) {
									return nil, fmt.Errorf("collections: typed-column adapter row %d column %q: missing dictionary value for code %d", pr, tc.colName, srcCode)
								}
								if codeRemapGen[srcCode] != epoch {
									codeRemapGen[srcCode] = epoch
									localCode := uint32(len(localIdx))
									codeRemap[srcCode] = localCode
									localIdx = append(localIdx, uint32(srcCode))
									codes[i] = localCode
								} else {
									codes[i] = codeRemap[srcCode]
								}
							}
							scratch.localDictIdx = localIdx
							srcDict := tc.dictByCode
							dictBytes := 0
							for _, sc := range localIdx {
								sLen := len(srcDict[sc])
								if sLen < 0x80 {
									dictBytes += 1 + sLen
								} else {
									dictBytes += binary.MaxVarintLen64 + sLen
								}
							}
							flagBytes := 1
							if !allPresent {
								flagBytes += n
							}
							dst = slices.Grow(dst, flagBytes+4+dictBytes+n)
							if allPresent {
								dst = append(dst, 0)
							} else {
								dst = append(dst, 1)
								dst = append(dst, flags...)
							}
							dst = binary.LittleEndian.AppendUint32(dst, uint32(len(localIdx)))
							for _, sc := range localIdx {
								s := srcDict[sc]
								if len(s) < 0x80 {
									dst = append(dst, byte(len(s)))
								} else {
									dst = appendUvarint(dst, uint64(len(s)))
								}
								dst = append(dst, s...)
							}
							if allPresent && len(localIdx) <= 0x80 {
								base := len(dst)
								dst = dst[:base+n]
								out := dst[base:]
								if n > 0 {
									_ = out[n-1]
									_ = codes[n-1]
								}
								for i := 0; i < n; i++ {
									out[i] = byte(codes[i])
								}
							} else {
								for i := 0; i < n; i++ {
									if allPresent || flags[i] == compactFlagPresent {
										c := codes[i]
										if c < 0x80 {
											dst = append(dst, byte(c))
										} else {
											dst = appendUvarint(dst, uint64(c))
										}
									}
								}
							}
						}
					}
				}
			}

			if !fastMapped {
				flags, codes = scratch.prepareBuffers(n)
				scratch.resetLocalDictMap()
				localDict := scratch.localDict
				localDictMap := scratch.localDictMap
				for i, ref := range refs {
					if route.isTyped {
						if err := partBuf.writeValueAt(route.srcIdx, int(ref.partRow), &dv); err != nil {
							scratch.localDict = localDict
							return nil, err
						}
					} else {
						dv = rowAssetVals[ref.physRow][route.srcIdx]
					}
					if !dv.Present {
						flags[i] = compactFlagMissing
						allPresent = false
						continue
					}
					if dv.Null {
						flags[i] = compactFlagNull
						allPresent = false
						continue
					}
					flags[i] = compactFlagPresent
					code, ok := localDictMap[dv.String]
					if !ok {
						code = uint32(len(localDict))
						localDict = append(localDict, dv.String)
						localDictMap[dv.String] = code
					}
					codes[i] = code
				}
				scratch.localDict = localDict
				dictBytes := 0
				for _, s := range localDict {
					if len(s) < 0x80 {
						dictBytes += 1 + len(s)
					} else {
						dictBytes += binary.MaxVarintLen64 + len(s)
					}
				}
				flagBytes := 1
				if !allPresent {
					flagBytes += n
				}
				dst = slices.Grow(dst, flagBytes+4+dictBytes+n)
				if allPresent {
					dst = append(dst, 0)
				} else {
					dst = append(dst, 1)
					dst = append(dst, flags...)
				}
				dst = binary.LittleEndian.AppendUint32(dst, uint32(len(localDict)))
				for _, s := range localDict {
					if len(s) < 0x80 {
						dst = append(dst, byte(len(s)))
					} else {
						dst = appendUvarint(dst, uint64(len(s)))
					}
					dst = append(dst, s...)
				}
				for i := 0; i < n; i++ {
					if allPresent || flags[i] == compactFlagPresent {
						c := codes[i]
						if c < 0x80 {
							dst = append(dst, byte(c))
						} else {
							dst = appendUvarint(dst, uint64(c))
						}
					}
				}
				scratch.clearLocalDictScratch()
			}
			continue
		}

		// Fast paths for pointer-free dense & nullable typed scalar columns.
		if route.isTyped {
			tc := &partBuf.columns[route.srcIdx]
			switch tc.kind {
			case gsPartColInt64, gsPartColInt64Float64:
				dst = slices.Grow(dst, 1+n*8)
				dst = append(dst, 0)
				base := len(dst)
				dst = dst[:base+n*8]
				out := dst[base:]
				srcVals := tc.i64
				for i, ref := range refs {
					binary.LittleEndian.PutUint64(out[i*8:], uint64(srcVals[ref.partRow]))
				}
				continue
			case gsPartColInt32:
				dst = slices.Grow(dst, 1+n*4)
				dst = append(dst, 0)
				base := len(dst)
				dst = dst[:base+n*4]
				out := dst[base:]
				srcVals := tc.i32
				for i, ref := range refs {
					binary.LittleEndian.PutUint32(out[i*4:], uint32(srcVals[ref.partRow]))
				}
				continue
			case gsPartColInt16:
				dst = slices.Grow(dst, 1+n*2)
				dst = append(dst, 0)
				base := len(dst)
				dst = dst[:base+n*2]
				out := dst[base:]
				srcVals := tc.i16
				for i, ref := range refs {
					binary.LittleEndian.PutUint16(out[i*2:], uint16(srcVals[ref.partRow]))
				}
				continue
			case gsPartColInt8:
				dst = slices.Grow(dst, 1+n)
				dst = append(dst, 0)
				base := len(dst)
				dst = dst[:base+n]
				out := dst[base:]
				srcVals := tc.i8
				for i, ref := range refs {
					out[i] = byte(srcVals[ref.partRow])
				}
				continue
			case gsPartColUint64:
				dst = slices.Grow(dst, 1+n*8)
				dst = append(dst, 0)
				base := len(dst)
				dst = dst[:base+n*8]
				out := dst[base:]
				srcVals := tc.u64
				for i, ref := range refs {
					binary.LittleEndian.PutUint64(out[i*8:], srcVals[ref.partRow])
				}
				continue
			case gsPartColUint32:
				dst = slices.Grow(dst, 1+n*4)
				dst = append(dst, 0)
				base := len(dst)
				dst = dst[:base+n*4]
				out := dst[base:]
				srcVals := tc.u32
				for i, ref := range refs {
					binary.LittleEndian.PutUint32(out[i*4:], srcVals[ref.partRow])
				}
				continue
			case gsPartColUint16:
				dst = slices.Grow(dst, 1+n*2)
				dst = append(dst, 0)
				base := len(dst)
				dst = dst[:base+n*2]
				out := dst[base:]
				srcVals := tc.u16
				for i, ref := range refs {
					binary.LittleEndian.PutUint16(out[i*2:], srcVals[ref.partRow])
				}
				continue
			case gsPartColUint8:
				dst = slices.Grow(dst, 1+n)
				dst = append(dst, 0)
				base := len(dst)
				dst = dst[:base+n]
				out := dst[base:]
				srcVals := tc.u8
				for i, ref := range refs {
					out[i] = srcVals[ref.partRow]
				}
				continue
			case gsPartColFloat64:
				dst = slices.Grow(dst, 1+n*8)
				dst = append(dst, 0)
				base := len(dst)
				dst = dst[:base+n*8]
				out := dst[base:]
				srcVals := tc.f64
				for i, ref := range refs {
					binary.LittleEndian.PutUint64(out[i*8:], math.Float64bits(srcVals[ref.partRow]))
				}
				continue
			case gsPartColFloat32:
				dst = slices.Grow(dst, 1+n*4)
				dst = append(dst, 0)
				base := len(dst)
				dst = dst[:base+n*4]
				out := dst[base:]
				srcVals := tc.f32
				for i, ref := range refs {
					binary.LittleEndian.PutUint32(out[i*4:], math.Float32bits(srcVals[ref.partRow]))
				}
				continue
			case gsPartColInt64Float32:
				dst = slices.Grow(dst, 1+n*4)
				dst = append(dst, 0)
				base := len(dst)
				dst = dst[:base+n*4]
				out := dst[base:]
				srcVals := tc.i64
				for i, ref := range refs {
					raw := srcVals[ref.partRow]
					if uint64(raw) > uint64(^uint32(0)) {
						return nil, fmt.Errorf("collections: typed-column adapter row %d column %q: float32 encoded bits %d outside uint32", ref.partRow, tc.colName, raw)
					}
					binary.LittleEndian.PutUint32(out[i*4:], uint32(raw))
				}
				continue
			case gsPartColBool:
				dst = slices.Grow(dst, 1+n)
				dst = append(dst, 0)
				base := len(dst)
				dst = dst[:base+n]
				out := dst[base:]
				srcVals := tc.i64
				for i, ref := range refs {
					raw := srcVals[ref.partRow]
					if uint64(raw) > 1 {
						return nil, fmt.Errorf("collections: typed-column adapter row %d column %q: bool encoded value %d outside 0/1", ref.partRow, tc.colName, raw)
					}
					out[i] = byte(raw)
				}
				continue
			case gsPartColNullableScalar:
				vt := string(colSpec.ValueType)
				switch vt {
				case "int64", "double", "float32", "bool":
					flags, _ := scratch.prepareBuffers(n)
					allPresent := true
					srcNulls := tc.nulls
					srcDefaults := tc.defaults
					for i, ref := range refs {
						pr := ref.partRow
						if srcNulls[pr] {
							flags[i] = compactFlagNull
							allPresent = false
						} else if srcDefaults[pr] {
							flags[i] = compactFlagMissing
							allPresent = false
						} else {
							flags[i] = compactFlagPresent
						}
					}
					if allPresent {
						dst = append(dst, 0)
					} else {
						dst = append(dst, 1)
						dst = append(dst, flags...)
					}
					srcVals := tc.i64
					switch vt {
					case "int64", "double":
						base := len(dst)
						dst = slices.Grow(dst, n*8)[:base+n*8]
						out := dst[base:]
						off := 0
						for i, ref := range refs {
							if allPresent || flags[i] == compactFlagPresent {
								binary.LittleEndian.PutUint64(out[off:], uint64(srcVals[ref.partRow]))
								off += 8
							}
						}
						dst = dst[:base+off]
					case "float32":
						base := len(dst)
						dst = slices.Grow(dst, n*4)[:base+n*4]
						out := dst[base:]
						off := 0
						for i, ref := range refs {
							if allPresent || flags[i] == compactFlagPresent {
								raw := srcVals[ref.partRow]
								if uint64(raw) > uint64(^uint32(0)) {
									return nil, fmt.Errorf("collections: typed-column adapter row %d column %q: float32 encoded bits %d outside uint32", ref.partRow, tc.colName, raw)
								}
								binary.LittleEndian.PutUint32(out[off:], uint32(raw))
								off += 4
							}
						}
						dst = dst[:base+off]
					case "bool":
						base := len(dst)
						dst = slices.Grow(dst, n)[:base+n]
						out := dst[base:]
						off := 0
						for i, ref := range refs {
							if allPresent || flags[i] == compactFlagPresent {
								raw := srcVals[ref.partRow]
								if uint64(raw) > 1 {
									return nil, fmt.Errorf("collections: typed-column adapter row %d column %q: bool encoded value %d outside 0/1", ref.partRow, tc.colName, raw)
								}
								out[off] = byte(raw)
								off++
							}
						}
						dst = dst[:base+off]
					}
					continue
				}
			}
		}

		// General columnar path for remaining fallback types.
		dst = append(dst, 2) // per-row tagged value encoding
		for _, ref := range refs {
			if route.isTyped {
				if err := partBuf.writeValueAt(route.srcIdx, int(ref.partRow), &dv); err != nil {
					return nil, err
				}
			} else {
				dv = rowAssetVals[ref.physRow][route.srcIdx]
			}
			dst = encodeDeclaredValueBinary(dst, dv)
		}
	}
	if partBuf != nil && len(partBuf.retainedLocators) > 0 {
		dst = slices.Grow(dst, 1+n*8)
		dst = append(dst, globalSortSpillRetainedLocatorTag)
		base := len(dst)
		dst = dst[:base+n*8]
		out := dst[base:]
		locs := partBuf.retainedLocators
		for i, ref := range refs {
			binary.LittleEndian.PutUint64(out[i*8:], locs[ref.partRow])
		}
	}
	return dst, nil
}

func decodeGlobalSortSpillChunkIntoBucket(chunk []byte, bucket *compactSortBucket, scratch *globalSortSpillDecodeScratch) error {
	if scratch == nil {
		scratch = &globalSortSpillDecodeScratch{}
	}
	r := spillChunkReader{data: chunk}
	n32, err := r.readUint32()
	if err != nil {
		return err
	}
	n := int(n32)
	if n == 0 {
		return nil
	}
	bucket.declaredStrCopyBytesValid = false
	baseRows := bucket.rows
	baseOff := len(bucket.idOffsets)
	bucket.idOffsets = slices.Grow(bucket.idOffsets, n)[:baseOff+n]
	dstOff := bucket.idOffsets[baseOff : baseOff+n]
	bucket.idArena = slices.Grow(bucket.idArena, n*8)
	idArena := bucket.idArena
	data := r.data
	pos := r.pos
	if uint64(len(idArena))+uint64(len(data)-pos) <= math.MaxUint32 {
		for i := 0; i < n; i++ {
			if pos >= len(data) {
				return io.ErrUnexpectedEOF
			}
			var idLen uint64
			if b := data[pos]; b < 0x80 {
				idLen = uint64(b)
				pos++
			} else {
				v, sz := binary.Uvarint(data[pos:])
				if sz <= 0 {
					return io.ErrUnexpectedEOF
				}
				idLen = v
				pos += sz
			}
			end := pos + int(idLen)
			if idLen > uint64(len(data)-pos) {
				return io.ErrUnexpectedEOF
			}
			idArena = append(idArena, data[pos:end]...)
			dstOff[i] = uint32(len(idArena))
			pos = end
		}
	} else {
		for i := 0; i < n; i++ {
			if pos >= len(data) {
				return io.ErrUnexpectedEOF
			}
			var idLen uint64
			if b := data[pos]; b < 0x80 {
				idLen = uint64(b)
				pos++
			} else {
				v, sz := binary.Uvarint(data[pos:])
				if sz <= 0 {
					return io.ErrUnexpectedEOF
				}
				idLen = v
				pos += sz
			}
			if idLen > uint64(len(data)-pos) {
				return io.ErrUnexpectedEOF
			}
			if uint64(len(idArena))+idLen > math.MaxUint32 {
				return fmt.Errorf("collections: global sort-merge bucket id arena exceeds uint32 capacity")
			}
			end := pos + int(idLen)
			idArena = append(idArena, data[pos:end]...)
			dstOff[i] = uint32(len(idArena))
			pos = end
		}
	}
	bucket.idArena = idArena
	r.pos = pos

	for colIdx := range bucket.cols {
		col := &bucket.cols[colIdx]
		vt := col.spec.ValueType
		mode, err := r.readByte()
		if err != nil {
			return err
		}
		if vt == ColumnStoreValueString {
			var flags []byte
			if mode == 1 {
				flags, err = r.readBytes(n)
				if err != nil {
					return err
				}
				col.ensureFlags(baseRows)
				col.flags = append(col.flags, flags...)
			} else if mode != 0 {
				return fmt.Errorf("collections: corrupt string spill mode %d", mode)
			} else if col.flags != nil {
				baseF := len(col.flags)
				col.flags = slices.Grow(col.flags, n)[:baseF+n]
				dstF := col.flags[baseF:]
				for i := range dstF {
					dstF[i] = compactFlagPresent
				}
			}
			dictLen32, err := r.readUint32()
			if err != nil {
				return err
			}
			dictLen := int(dictLen32)
			remap := scratch.ensureRemap(dictLen)
			firstChunk := col.strDict.count() == 0 && dictLen > 0
			dictData := r.data
			dictPos := r.pos
			if firstChunk {
				col.strDict.reserve(dictLen, dictLen*16)
				for j := 0; j < dictLen; j++ {
					if dictPos >= len(dictData) {
						return io.ErrUnexpectedEOF
					}
					var sLen uint64
					if b := dictData[dictPos]; b < 0x80 {
						sLen = uint64(b)
						dictPos++
					} else {
						v, sz := binary.Uvarint(dictData[dictPos:])
						if sz <= 0 {
							return io.ErrUnexpectedEOF
						}
						sLen = v
						dictPos += sz
					}
					if sLen > uint64(len(dictData)-dictPos) {
						return io.ErrUnexpectedEOF
					}
					end := dictPos + int(sLen)
					code, err := col.strDict.appendUnique(dictData[dictPos:end])
					if err != nil {
						return err
					}
					dictPos = end
					remap[j] = code
				}
			} else {
				for j := 0; j < dictLen; j++ {
					if dictPos >= len(dictData) {
						return io.ErrUnexpectedEOF
					}
					var sLen uint64
					if b := dictData[dictPos]; b < 0x80 {
						sLen = uint64(b)
						dictPos++
					} else {
						v, sz := binary.Uvarint(dictData[dictPos:])
						if sz <= 0 {
							return io.ErrUnexpectedEOF
						}
						sLen = v
						dictPos += sz
					}
					if sLen > uint64(len(dictData)-dictPos) {
						return io.ErrUnexpectedEOF
					}
					end := dictPos + int(sLen)
					code, _, err := col.strDict.intern(dictData[dictPos:end])
					if err != nil {
						return err
					}
					dictPos = end
					remap[j] = code
				}
			}
			r.pos = dictPos
			baseC := len(col.codes)
			col.codes = slices.Grow(col.codes, n)[:baseC+n]
			dstCodes := col.codes[baseC:]
			data := r.data
			pos := r.pos
			remapLen := uint64(len(remap))
			if mode == 0 && dictLen <= 0x80 {
				if pos+n > len(data) {
					return io.ErrUnexpectedEOF
				}
				src := data[pos : pos+n]
				pos += n
				for i, b := range src {
					if uint64(b) >= remapLen {
						return fmt.Errorf("collections: corrupt spill string code %d >= %d", b, remapLen)
					}
					dstCodes[i] = remap[b]
				}
			} else if mode == 0 {
				for i := 0; i < n; i++ {
					if pos >= len(data) {
						return io.ErrUnexpectedEOF
					}
					var localCode uint64
					if b := data[pos]; b < 0x80 {
						localCode = uint64(b)
						pos++
					} else {
						v, sz := binary.Uvarint(data[pos:])
						if sz <= 0 {
							return io.ErrUnexpectedEOF
						}
						localCode = v
						pos += sz
					}
					if localCode >= remapLen {
						return fmt.Errorf("collections: corrupt spill string code %d >= %d", localCode, remapLen)
					}
					dstCodes[i] = remap[localCode]
				}
			} else {
				for i := 0; i < n; i++ {
					if flags[i] != compactFlagPresent {
						dstCodes[i] = 0
						continue
					}
					if pos >= len(data) {
						return io.ErrUnexpectedEOF
					}
					var localCode uint64
					if b := data[pos]; b < 0x80 {
						localCode = uint64(b)
						pos++
					} else {
						v, sz := binary.Uvarint(data[pos:])
						if sz <= 0 {
							return io.ErrUnexpectedEOF
						}
						localCode = v
						pos += sz
					}
					if localCode >= remapLen {
						return fmt.Errorf("collections: corrupt spill string code %d >= %d", localCode, remapLen)
					}
					dstCodes[i] = remap[localCode]
				}
			}
			r.pos = pos
			continue
		}

		if mode == 0 || mode == 1 {
			var flags []byte
			if mode == 1 {
				flags, err = r.readBytes(n)
				if err != nil {
					return err
				}
				col.ensureFlags(baseRows)
				col.flags = append(col.flags, flags...)
			} else if col.flags != nil {
				baseF := len(col.flags)
				col.flags = slices.Grow(col.flags, n)[:baseF+n]
				dstF := col.flags[baseF:]
				for i := range dstF {
					dstF[i] = compactFlagPresent
				}
			}
			switch vt {
			case ColumnStoreValueInt64:
				base := len(col.i64)
				col.i64 = slices.Grow(col.i64, n)[:base+n]
				dst := col.i64[base:]
				if mode == 0 {
					src, err := r.readBytes(n * 8)
					if err != nil {
						return err
					}
					if n > 0 {
						_ = dst[n-1]
						_ = src[n*8-1]
					}
					for i := 0; i < n; i++ {
						dst[i] = int64(binary.LittleEndian.Uint64(src[i*8:]))
					}
				} else {
					for i := range dst {
						if flags[i] != compactFlagPresent {
							dst[i] = 0
							continue
						}
						u, err := r.readUint64()
						if err != nil {
							return err
						}
						dst[i] = int64(u)
					}
				}
			case ColumnStoreValueInt32:
				base := len(col.i32)
				col.i32 = slices.Grow(col.i32, n)[:base+n]
				dst := col.i32[base:]
				if mode == 0 {
					src, err := r.readBytes(n * 4)
					if err != nil {
						return err
					}
					if n > 0 {
						_ = dst[n-1]
						_ = src[n*4-1]
					}
					for i := 0; i < n; i++ {
						dst[i] = int32(binary.LittleEndian.Uint32(src[i*4:]))
					}
				} else {
					for i := range dst {
						if flags[i] != compactFlagPresent {
							dst[i] = 0
							continue
						}
						u, err := r.readUint32()
						if err != nil {
							return err
						}
						dst[i] = int32(u)
					}
				}
			case ColumnStoreValueInt16:
				base := len(col.i16)
				col.i16 = slices.Grow(col.i16, n)[:base+n]
				dst := col.i16[base:]
				if mode == 0 {
					src, err := r.readBytes(n * 2)
					if err != nil {
						return err
					}
					for i := range dst {
						dst[i] = int16(binary.LittleEndian.Uint16(src[i*2:]))
					}
				} else {
					for i := range dst {
						if flags[i] != compactFlagPresent {
							dst[i] = 0
							continue
						}
						u, err := r.readUint16()
						if err != nil {
							return err
						}
						dst[i] = int16(u)
					}
				}
			case ColumnStoreValueInt8:
				base := len(col.i8)
				col.i8 = slices.Grow(col.i8, n)[:base+n]
				dst := col.i8[base:]
				if mode == 0 {
					src, err := r.readBytes(n)
					if err != nil {
						return err
					}
					for i, b := range src {
						dst[i] = int8(b)
					}
				} else {
					for i := range dst {
						if flags[i] != compactFlagPresent {
							dst[i] = 0
							continue
						}
						b, err := r.readByte()
						if err != nil {
							return err
						}
						dst[i] = int8(b)
					}
				}
			case ColumnStoreValueUint64:
				base := len(col.u64)
				col.u64 = slices.Grow(col.u64, n)[:base+n]
				dst := col.u64[base:]
				if mode == 0 {
					src, err := r.readBytes(n * 8)
					if err != nil {
						return err
					}
					if n > 0 {
						_ = dst[n-1]
						_ = src[n*8-1]
					}
					for i := 0; i < n; i++ {
						dst[i] = binary.LittleEndian.Uint64(src[i*8:])
					}
				} else {
					for i := range dst {
						if flags[i] != compactFlagPresent {
							dst[i] = 0
							continue
						}
						u, err := r.readUint64()
						if err != nil {
							return err
						}
						dst[i] = u
					}
				}
			case ColumnStoreValueUint32:
				base := len(col.u32)
				col.u32 = slices.Grow(col.u32, n)[:base+n]
				dst := col.u32[base:]
				if mode == 0 {
					src, err := r.readBytes(n * 4)
					if err != nil {
						return err
					}
					for i := range dst {
						dst[i] = binary.LittleEndian.Uint32(src[i*4:])
					}
				} else {
					for i := range dst {
						if flags[i] != compactFlagPresent {
							dst[i] = 0
							continue
						}
						u, err := r.readUint32()
						if err != nil {
							return err
						}
						dst[i] = u
					}
				}
			case ColumnStoreValueUint16:
				base := len(col.u16)
				col.u16 = slices.Grow(col.u16, n)[:base+n]
				dst := col.u16[base:]
				if mode == 0 {
					src, err := r.readBytes(n * 2)
					if err != nil {
						return err
					}
					for i := range dst {
						dst[i] = binary.LittleEndian.Uint16(src[i*2:])
					}
				} else {
					for i := range dst {
						if flags[i] != compactFlagPresent {
							dst[i] = 0
							continue
						}
						u, err := r.readUint16()
						if err != nil {
							return err
						}
						dst[i] = u
					}
				}
			case ColumnStoreValueUint8:
				base := len(col.u8)
				col.u8 = slices.Grow(col.u8, n)[:base+n]
				dst := col.u8[base:]
				if mode == 0 {
					src, err := r.readBytes(n)
					if err != nil {
						return err
					}
					copy(dst, src)
				} else {
					for i := range dst {
						if flags[i] != compactFlagPresent {
							dst[i] = 0
							continue
						}
						b, err := r.readByte()
						if err != nil {
							return err
						}
						dst[i] = b
					}
				}
			case ColumnStoreValueDouble:
				base := len(col.f64)
				col.f64 = slices.Grow(col.f64, n)[:base+n]
				dst := col.f64[base:]
				if mode == 0 {
					src, err := r.readBytes(n * 8)
					if err != nil {
						return err
					}
					if n > 0 {
						_ = dst[n-1]
						_ = src[n*8-1]
					}
					for i := 0; i < n; i++ {
						dst[i] = math.Float64frombits(binary.LittleEndian.Uint64(src[i*8:]))
					}
				} else {
					for i := range dst {
						if flags[i] != compactFlagPresent {
							dst[i] = 0
							continue
						}
						u, err := r.readUint64()
						if err != nil {
							return err
						}
						dst[i] = math.Float64frombits(u)
					}
				}
			case ColumnStoreValueFloat32:
				base := len(col.f32)
				col.f32 = slices.Grow(col.f32, n)[:base+n]
				dst := col.f32[base:]
				if mode == 0 {
					src, err := r.readBytes(n * 4)
					if err != nil {
						return err
					}
					for i := range dst {
						dst[i] = math.Float32frombits(binary.LittleEndian.Uint32(src[i*4:]))
					}
				} else {
					for i := range dst {
						if flags[i] != compactFlagPresent {
							dst[i] = 0
							continue
						}
						u, err := r.readUint32()
						if err != nil {
							return err
						}
						dst[i] = math.Float32frombits(u)
					}
				}
			case ColumnStoreValueBool:
				base := len(col.bools)
				col.bools = slices.Grow(col.bools, n)[:base+n]
				dst := col.bools[base:]
				if mode == 0 {
					src, err := r.readBytes(n)
					if err != nil {
						return err
					}
					for i, b := range src {
						dst[i] = b != 0
					}
				} else {
					for i := range dst {
						if flags[i] != compactFlagPresent {
							dst[i] = false
							continue
						}
						b, err := r.readByte()
						if err != nil {
							return err
						}
						dst[i] = b != 0
					}
				}
			default:
				return fmt.Errorf("collections: unsupported dense spill mode %d for type %q", mode, vt)
			}
			continue
		}
		if mode != 2 {
			return fmt.Errorf("collections: corrupt spill column mode %d", mode)
		}
		for i := 0; i < n; i++ {
			dv, err := decodeDeclaredValueBinary(&r, vt)
			if err != nil {
				return err
			}
			if !col.isCompactScalar() {
				col.appendFallback(dv)
				continue
			}
			if !dv.Present || dv.Null {
				col.ensureFlags(baseRows + i)
				if !dv.Present {
					col.flags = append(col.flags, compactFlagMissing)
				} else {
					col.flags = append(col.flags, compactFlagNull)
				}
				switch vt {
				case ColumnStoreValueInt64:
					col.i64 = append(col.i64, 0)
				case ColumnStoreValueInt32:
					col.i32 = append(col.i32, 0)
				case ColumnStoreValueInt16:
					col.i16 = append(col.i16, 0)
				case ColumnStoreValueInt8:
					col.i8 = append(col.i8, 0)
				case ColumnStoreValueUint64:
					col.u64 = append(col.u64, 0)
				case ColumnStoreValueUint32:
					col.u32 = append(col.u32, 0)
				case ColumnStoreValueUint16:
					col.u16 = append(col.u16, 0)
				case ColumnStoreValueUint8:
					col.u8 = append(col.u8, 0)
				case ColumnStoreValueDouble:
					col.f64 = append(col.f64, 0)
				case ColumnStoreValueFloat32:
					col.f32 = append(col.f32, 0)
				case ColumnStoreValueBool:
					col.bools = append(col.bools, false)
				}
				continue
			}
			if col.flags != nil {
				col.flags = append(col.flags, compactFlagPresent)
			}
			switch vt {
			case ColumnStoreValueInt64:
				col.i64 = append(col.i64, dv.Int64)
			case ColumnStoreValueInt32:
				col.i32 = append(col.i32, dv.Int32)
			case ColumnStoreValueInt16:
				col.i16 = append(col.i16, dv.Int16)
			case ColumnStoreValueInt8:
				col.i8 = append(col.i8, dv.Int8)
			case ColumnStoreValueUint64:
				col.u64 = append(col.u64, dv.Uint64)
			case ColumnStoreValueUint32:
				col.u32 = append(col.u32, dv.Uint32)
			case ColumnStoreValueUint16:
				col.u16 = append(col.u16, dv.Uint16)
			case ColumnStoreValueUint8:
				col.u8 = append(col.u8, dv.Uint8)
			case ColumnStoreValueDouble:
				col.f64 = append(col.f64, dv.Double)
			case ColumnStoreValueFloat32:
				col.f32 = append(col.f32, dv.Float32)
			case ColumnStoreValueBool:
				col.bools = append(col.bools, dv.Bool)
			}
		}
	}
	if r.pos < len(r.data) {
		tag, err := r.readByte()
		if err != nil {
			return err
		}
		if tag != globalSortSpillRetainedLocatorTag {
			return fmt.Errorf("collections: corrupt global sort spill trailing tag 0x%02x", tag)
		}
		rawLocs, err := r.readBytes(n * 8)
		if err != nil {
			return err
		}
		if r.pos != len(r.data) {
			return fmt.Errorf("collections: trailing %d bytes after retained locators in global sort spill chunk", len(r.data)-r.pos)
		}
		if len(bucket.retainedLocators) != baseRows {
			return fmt.Errorf("collections: global sort spill retained_locator len=%d want %d", len(bucket.retainedLocators), baseRows)
		}
		bucket.retainedLocators = slices.Grow(bucket.retainedLocators, n)[:baseRows+n]
		dstLocs := bucket.retainedLocators[baseRows:]
		for i := 0; i < n; i++ {
			dstLocs[i] = binary.LittleEndian.Uint64(rawLocs[i*8:])
		}
	} else if len(bucket.retainedLocators) > 0 {
		return fmt.Errorf("collections: global sort spill chunk missing retained locators (bucket already has %d)", len(bucket.retainedLocators))
	}
	bucket.rows += n
	bucket.recomputeEstimatedBytes()
	return nil
}

type globalSortSpillBucketWriter struct {
	mu   sync.Mutex
	path string
	file *os.File
	bw   *bufio.Writer
	rows int
}

// encodeGlobalSortSpillFrameHeader encodes a 32-bit little-endian spill frame
// header where bit 31 is globalSortSpillChunkCompressedFlag and bits 0..30 hold
// payloadLen. It fails closed whenever payloadLen is negative or exceeds the
// 31-bit limit (0x7fffffff) so lengths can never alias bit 31 or truncate.
func encodeGlobalSortSpillFrameHeader(payloadLen int64, compressed bool) (uint32, error) {
	if payloadLen < 0 || payloadLen > globalSortSpillMaxFramePayloadBytes {
		return 0, fmt.Errorf("collections: global sort-merge spill frame payload length %d exceeds 31-bit limit %d", payloadLen, globalSortSpillMaxFramePayloadBytes)
	}
	hdrVal := uint32(payloadLen)
	if compressed {
		hdrVal |= globalSortSpillChunkCompressedFlag
	}
	return hdrVal, nil
}

// validateGlobalSortSpillFramedChunkHeader verifies that a pre-framed
// uncompressed spill chunk buffer has a 4-byte header matching its payload
// length and fitting strictly within the 31-bit length limit without bit 31 set.
func validateGlobalSortSpillFramedChunkHeader(framedLen int64, rawHdr uint32) error {
	return validateGlobalSortSpillPreFramedHeader(framedLen, rawHdr, false)
}

// validateGlobalSortSpillPreFramedHeader verifies that a pre-framed spill chunk
// buffer has a 4-byte header matching its payload length and compression flag,
// fitting strictly within the 31-bit length limit (and non-empty when compressed).
func validateGlobalSortSpillPreFramedHeader(framedLen int64, rawHdr uint32, compressed bool) error {
	if framedLen < 4 {
		return fmt.Errorf("collections: global sort-merge framed spill chunk too short (%d bytes)", framedLen)
	}
	payloadLen := framedLen - 4
	if compressed && payloadLen == 0 {
		return fmt.Errorf("collections: global sort-merge compressed spill chunk cannot be empty")
	}
	wantHdr, err := encodeGlobalSortSpillFrameHeader(payloadLen, compressed)
	if err != nil {
		return err
	}
	if rawHdr != wantHdr {
		return fmt.Errorf("collections: global sort-merge framed spill chunk header 0x%08x does not match payload length %d (compressed=%v, want 0x%08x)", rawHdr, payloadLen, compressed, wantHdr)
	}
	return nil
}

// shouldAcceptGlobalSortSpillCompressed reports whether an S2-compressed spill
// frame achieves at least a 6.25% size reduction over rawLen, guaranteeing
// 0 < compLen < rawLen <= globalSortSpillMaxFramePayloadBytes.
func shouldAcceptGlobalSortSpillCompressed(rawLen, compLen int) bool {
	return compLen > 0 && compLen < rawLen-(rawLen>>4)
}

func shrinkGlobalSortSpillBatchCount(curCount int, payloadLen, maxFramePayload int64) int {
	if curCount <= 1 {
		return 1
	}
	var next int
	if payloadLen > 0 && maxFramePayload > 0 {
		if int64(curCount) <= math.MaxInt64/maxFramePayload {
			next = int((int64(curCount) * maxFramePayload) / payloadLen)
		} else {
			next = int(float64(curCount) * (float64(maxFramePayload) / float64(payloadLen)))
		}
	}
	if next < 1 {
		next = 1
	}
	if next >= curCount {
		next = curCount / 2
	}
	if next < 1 {
		next = 1
	}
	return next
}

// maybeReleaseOversizedSpillBuf drops a reusable spill encoding buffer if an
// outlier frame caused its capacity to grow well beyond the frame target, so
// oversized allocations are not retained across subsequent frames.
func maybeReleaseOversizedSpillBuf(buf []byte, maxFramePayload int64) []byte {
	retainCap := maxFramePayload * 2
	if retainCap < 8<<20 {
		retainCap = 8 << 20
	}
	if int64(cap(buf)) > retainCap {
		return nil
	}
	return buf
}

func writeGlobalSortSpillFrame(bw *bufio.Writer, raw []byte, compBuf *[]byte) error {
	hdrVal, err := encodeGlobalSortSpillFrameHeader(int64(len(raw)), false)
	if err != nil {
		return err
	}
	payload := raw
	usedCompBuf := false
	if len(raw) >= globalSortSpillMinCompressBytes {
		if maxEnc := s2.MaxEncodedLen(len(raw)); maxEnc > 0 {
			var localBuf []byte
			bufPtr := compBuf
			if bufPtr == nil {
				bufPtr = &localBuf
			}
			*bufPtr = growGlobalSortByteBuf(*bufPtr, maxEnc)
			usedCompBuf = compBuf != nil
			comp := s2.Encode((*bufPtr)[:maxEnc], raw)
			if shouldAcceptGlobalSortSpillCompressed(len(raw), len(comp)) {
				compHdr, err := encodeGlobalSortSpillFrameHeader(int64(len(comp)), true)
				if err != nil {
					if usedCompBuf {
						*compBuf = maybeReleaseOversizedSpillBuf(*compBuf, resolveGlobalSortSpillMaxFramePayloadBytes())
					}
					return err
				}
				hdrVal = compHdr
				payload = comp
			}
		}
	}
	var hdr [4]byte
	binary.LittleEndian.PutUint32(hdr[:], hdrVal)
	if _, err := bw.Write(hdr[:]); err != nil {
		if usedCompBuf {
			*compBuf = maybeReleaseOversizedSpillBuf(*compBuf, resolveGlobalSortSpillMaxFramePayloadBytes())
		}
		return err
	}
	_, err = bw.Write(payload)
	if usedCompBuf {
		*compBuf = maybeReleaseOversizedSpillBuf(*compBuf, resolveGlobalSortSpillMaxFramePayloadBytes())
	}
	return err
}

func (w *globalSortSpillBucketWriter) appendFramedChunk(framed []byte, rowCount int) error {
	return w.appendPreFramedChunk(framed, false, rowCount)
}

func (w *globalSortSpillBucketWriter) appendPreFramedChunk(framed []byte, compressed bool, rowCount int) error {
	if len(framed) < 4 {
		return validateGlobalSortSpillPreFramedHeader(int64(len(framed)), 0, compressed)
	}
	if err := validateGlobalSortSpillPreFramedHeader(int64(len(framed)), binary.LittleEndian.Uint32(framed[:4]), compressed); err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(framed) >= w.bw.Size() {
		if w.bw.Buffered() > 0 {
			if err := w.bw.Flush(); err != nil {
				return err
			}
		}
		if _, err := w.file.Write(framed); err != nil {
			return err
		}
		w.rows += rowCount
		return nil
	}
	if _, err := w.bw.Write(framed); err != nil {
		return err
	}
	w.rows += rowCount
	return nil
}

func (w *globalSortSpillBucketWriter) appendChunk(payload []byte, compressed bool, rowCount int) error {
	if compressed && len(payload) == 0 {
		return fmt.Errorf("collections: global sort-merge compressed spill chunk cannot be empty")
	}
	hdrVal, err := encodeGlobalSortSpillFrameHeader(int64(len(payload)), compressed)
	if err != nil {
		return err
	}
	var hdr [4]byte
	binary.LittleEndian.PutUint32(hdr[:], hdrVal)
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, err := w.bw.Write(hdr[:]); err != nil {
		return err
	}
	if _, err := w.bw.Write(payload); err != nil {
		return err
	}
	w.rows += rowCount
	return nil
}

func (w *globalSortSpillBucketWriter) appendCompressed(comp []byte, rowCount int) error {
	return w.appendChunk(comp, true, rowCount)
}

func (w *globalSortSpillBucketWriter) close() error {
	if w.file == nil {
		return nil
	}
	var err error
	if w.bw != nil {
		err = w.bw.Flush()
	}
	if cerr := w.file.Close(); cerr != nil && err == nil {
		err = cerr
	}
	w.file = nil
	w.bw = nil
	return err
}

func estimateColumnDeclaredValueBytes(dv columnDeclaredValue) int64 {
	// Include the struct footprint plus all retained variable-sized backing slices.
	const structBytes int64 = 256
	stringListBytes := int64(len(dv.StringList)) * 16
	for _, s := range dv.StringList {
		stringListBytes += int64(len(s))
	}
	return structBytes +
		int64(len(dv.String)) +
		int64(len(dv.StringBytes)) +
		int64(len(dv.Bytes)) +
		int64(len(dv.DenseNumericVector)) +
		int64(len(dv.Float32Vector))*4 +
		int64(len(dv.Uint32List))*4 +
		int64(len(dv.AdjacencyList))*4 +
		stringListBytes
}

func (b *compactSortBucket) recomputeEstimatedBytes() int64 {
	if b == nil {
		return 0
	}
	total := int64(len(b.idArena)) + int64(len(b.idOffsets))*4 + int64(len(b.retainedLocators))*8
	for i := range b.cols {
		c := &b.cols[i]
		total += int64(len(c.flags))
		total += int64(len(c.i64)) * 8
		total += int64(len(c.i32)) * 4
		total += int64(len(c.i16)) * 2
		total += int64(len(c.i8))
		total += int64(len(c.u64)) * 8
		total += int64(len(c.u32)) * 4
		total += int64(len(c.u16)) * 2
		total += int64(len(c.u8))
		total += int64(len(c.f64)) * 8
		total += int64(len(c.f32)) * 4
		total += int64(len(c.bools))
		total += int64(len(c.codes)) * 4
		total += c.strDict.estimatedBytes()
		total += c.fallbackBytes
	}
	b.approxBytes = total
	return total
}

func (b *compactSortBucket) recomputeDeclaredStrCopyBytes() int64 {
	if b == nil {
		return 0
	}
	var declStrSum int64
	for i := range b.cols {
		c := &b.cols[i]
		if c.spec.ValueType == ColumnStoreValueString && c.strDict.count() > 0 && len(c.codes) > 0 {
			limit := b.rows
			if len(c.codes) < limit {
				limit = len(c.codes)
			}
			for r := 0; r < limit; r++ {
				if c.flags != nil && r < len(c.flags) && c.flags[r] != compactFlagPresent {
					continue
				}
				code := int(c.codes[r])
				if code >= 0 && code+1 < len(c.strDict.offsets) {
					declStrSum = saturatingAddInt64(declStrSum, int64(c.strDict.offsets[code+1]-c.strDict.offsets[code]))
				}
			}
		}
	}
	b.declaredStrCopyBytes = declStrSum
	b.declaredStrCopyBytesValid = true
	return declStrSum
}

func (b *compactSortBucket) estimatedBytes() int64 {
	if b == nil {
		return 0
	}
	return b.approxBytes
}

func (b *compactSortBucket) appendRowFrom(src *compactSortBucket, rowIdx int) error {
	id := src.idAt(rowIdx)
	if uint64(len(b.idArena))+uint64(len(id)) > math.MaxUint32 {
		return fmt.Errorf("collections: global sort-merge bucket id arena exceeds uint32 capacity")
	}
	if len(b.idOffsets) == 0 {
		b.idOffsets = append(b.idOffsets, 0)
		b.approxBytes += 4
	}
	b.idArena = append(b.idArena, id...)
	b.idOffsets = append(b.idOffsets, uint32(len(b.idArena)))
	b.approxBytes += int64(len(id)) + 4
	baseRows := b.rows
	for ci := range b.cols {
		dstCol := &b.cols[ci]
		srcCol := &src.cols[ci]
		vt := dstCol.spec.ValueType
		if !dstCol.isCompactScalar() {
			dv := srcCol.fallback[rowIdx]
			dstCol.appendFallback(dv)
			b.approxBytes += estimateColumnDeclaredValueBytes(dv)
			continue
		}
		if srcCol.flags != nil && srcCol.flags[rowIdx] != compactFlagPresent {
			if dstCol.flags == nil {
				dstCol.ensureFlags(baseRows)
				b.approxBytes += int64(baseRows)
			}
			dstCol.flags = append(dstCol.flags, srcCol.flags[rowIdx])
			b.approxBytes++
			b.approxBytes += dstCol.fixedRowBytes()
			switch vt {
			case ColumnStoreValueInt64:
				dstCol.i64 = append(dstCol.i64, 0)
			case ColumnStoreValueInt32:
				dstCol.i32 = append(dstCol.i32, 0)
			case ColumnStoreValueInt16:
				dstCol.i16 = append(dstCol.i16, 0)
			case ColumnStoreValueInt8:
				dstCol.i8 = append(dstCol.i8, 0)
			case ColumnStoreValueUint64:
				dstCol.u64 = append(dstCol.u64, 0)
			case ColumnStoreValueUint32:
				dstCol.u32 = append(dstCol.u32, 0)
			case ColumnStoreValueUint16:
				dstCol.u16 = append(dstCol.u16, 0)
			case ColumnStoreValueUint8:
				dstCol.u8 = append(dstCol.u8, 0)
			case ColumnStoreValueDouble:
				dstCol.f64 = append(dstCol.f64, 0)
			case ColumnStoreValueFloat32:
				dstCol.f32 = append(dstCol.f32, 0)
			case ColumnStoreValueBool:
				dstCol.bools = append(dstCol.bools, false)
			case ColumnStoreValueString:
				dstCol.codes = append(dstCol.codes, 0)
			}
			continue
		}
		if dstCol.flags != nil {
			dstCol.flags = append(dstCol.flags, compactFlagPresent)
			b.approxBytes++
		}
		b.approxBytes += dstCol.fixedRowBytes()
		switch vt {
		case ColumnStoreValueInt64:
			dstCol.i64 = append(dstCol.i64, srcCol.i64[rowIdx])
		case ColumnStoreValueInt32:
			dstCol.i32 = append(dstCol.i32, srcCol.i32[rowIdx])
		case ColumnStoreValueInt16:
			dstCol.i16 = append(dstCol.i16, srcCol.i16[rowIdx])
		case ColumnStoreValueInt8:
			dstCol.i8 = append(dstCol.i8, srcCol.i8[rowIdx])
		case ColumnStoreValueUint64:
			dstCol.u64 = append(dstCol.u64, srcCol.u64[rowIdx])
		case ColumnStoreValueUint32:
			dstCol.u32 = append(dstCol.u32, srcCol.u32[rowIdx])
		case ColumnStoreValueUint16:
			dstCol.u16 = append(dstCol.u16, srcCol.u16[rowIdx])
		case ColumnStoreValueUint8:
			dstCol.u8 = append(dstCol.u8, srcCol.u8[rowIdx])
		case ColumnStoreValueDouble:
			dstCol.f64 = append(dstCol.f64, srcCol.f64[rowIdx])
		case ColumnStoreValueFloat32:
			dstCol.f32 = append(dstCol.f32, srcCol.f32[rowIdx])
		case ColumnStoreValueBool:
			dstCol.bools = append(dstCol.bools, srcCol.bools[rowIdx])
		case ColumnStoreValueString:
			sBytes := srcCol.strDict.bytesAt(srcCol.codes[rowIdx])
			beforeBytes := dstCol.strDict.estimatedBytes()
			code, _, err := dstCol.strDict.intern(sBytes)
			if err != nil {
				return err
			}
			b.approxBytes += dstCol.strDict.estimatedBytes() - beforeBytes
			b.declaredStrCopyBytes = saturatingAddInt64(b.declaredStrCopyBytes, int64(len(sBytes)))
			dstCol.codes = append(dstCol.codes, code)
		}
	}
	if len(src.retainedLocators) > 0 {
		if len(b.retainedLocators) != baseRows {
			return fmt.Errorf("collections: global sort-merge bucket retained_locator len=%d want %d", len(b.retainedLocators), baseRows)
		}
		b.retainedLocators = append(b.retainedLocators, src.retainedLocators[rowIdx])
		b.approxBytes += 8
	} else if len(b.retainedLocators) > 0 {
		return fmt.Errorf("collections: global sort-merge source bucket missing retained locators (dst has %d)", len(b.retainedLocators))
	}
	b.rows++
	return nil
}

type compactSortEntry1 struct {
	k0  uint64
	row uint32
}

type compactSortEntry2 struct {
	k0  uint64
	k1  uint64
	row uint32
}

type compactSortEntry3 struct {
	k0  uint64
	k1  uint64
	k2  uint64
	row uint32
}

type compactBucketSortScratch struct {
	order       []uint32
	entries1    []compactSortEntry1
	entries2    []compactSortEntry2
	entries3    []compactSortEntry3
	dictOrd     []uint32
	dictEntries []compactDictSortEntry
	dictRank    [][]uint32
}

func (s *compactBucketSortScratch) resetLarge(maxRows int) {
	if s == nil || maxRows <= 0 {
		return
	}
	if cap(s.order) > maxRows {
		s.order = nil
	}
	if cap(s.entries1) > maxRows {
		s.entries1 = nil
	}
	if cap(s.entries2) > maxRows {
		s.entries2 = nil
	}
	if cap(s.entries3) > maxRows {
		s.entries3 = nil
	}
}

const (
	compactSortColInt64 uint8 = iota + 1
	compactSortColInt32
	compactSortColInt16
	compactSortColInt8
	compactSortColUint64
	compactSortColUint32
	compactSortColUint16
	compactSortColUint8
	compactSortColFloat64
	compactSortColFloat32
	compactSortColBool
	compactSortColString
)

type compactSortColPlan struct {
	col      *compactBucketColumn
	kind     uint8
	desc     bool
	is32Bit  bool
	dictRank []uint32
}

// float64OrderKeyU64 maps every non-null float64 (normalizing -0.0 to +0.0 and
// placing NaN strictly after +Inf) into [0x000FFFFFFFFFFFFF, 0xFFFFFFFFFFFFFFFE]
// so both k and ^k stay strictly below math.MaxUint64 (reserved for NULLS LAST).
func float64OrderKeyU64(f float64) uint64 {
	if math.IsNaN(f) {
		return math.MaxUint64 - 1
	}
	if f == 0 {
		f = 0
	}
	bits := math.Float64bits(f)
	if bits&(uint64(1)<<63) != 0 {
		return ^bits
	}
	return bits ^ (uint64(1) << 63)
}

func (p *compactSortColPlan) keyU64(row int) uint64 {
	if p.col.flags != nil && p.col.flags[row] != compactFlagPresent {
		return math.MaxUint64
	}
	var k uint64
	switch p.kind {
	case compactSortColInt64:
		k = uint64(p.col.i64[row]) ^ (1 << 63)
	case compactSortColInt32:
		k = uint64(uint32(p.col.i32[row]) ^ (1 << 31))
	case compactSortColInt16:
		k = uint64(uint32(int32(p.col.i16[row])) ^ (1 << 31))
	case compactSortColInt8:
		k = uint64(uint32(int32(p.col.i8[row])) ^ (1 << 31))
	case compactSortColUint64:
		k = p.col.u64[row]
	case compactSortColUint32:
		k = uint64(p.col.u32[row])
	case compactSortColUint16:
		k = uint64(p.col.u16[row])
	case compactSortColUint8:
		k = uint64(p.col.u8[row])
	case compactSortColFloat64:
		k = float64OrderKeyU64(p.col.f64[row])
	case compactSortColFloat32:
		k = float64OrderKeyU64(float64(p.col.f32[row]))
	case compactSortColBool:
		if p.col.bools[row] {
			k = 1
		}
	case compactSortColString:
		if len(p.dictRank) > 0 {
			k = uint64(p.dictRank[p.col.codes[row]])
		}
	}
	if p.desc {
		if p.is32Bit {
			return uint64(^uint32(k))
		}
		return ^k
	}
	return k
}

func sortCompactBucketOrder(
	bucket *compactSortBucket,
	sortColIdxInAll []int,
	sortDirs []ColumnSortDirection,
) ([]uint32, error) {
	return sortCompactBucketOrderWithScratch(bucket, sortColIdxInAll, sortDirs, nil)
}

func sortCompactBucketOrderWithScratch(
	bucket *compactSortBucket,
	sortColIdxInAll []int,
	sortDirs []ColumnSortDirection,
	scratch *compactBucketSortScratch,
) ([]uint32, error) {
	n := bucket.rows
	var order []uint32
	if scratch != nil {
		if cap(scratch.order) < n {
			scratch.order = make([]uint32, n)
		} else {
			scratch.order = scratch.order[:n]
		}
		order = scratch.order
	} else {
		order = make([]uint32, n)
	}
	if n <= 1 {
		for i := range order {
			order[i] = uint32(i)
		}
		return order, nil
	}

	plans := make([]compactSortColPlan, len(sortColIdxInAll))
	if scratch != nil && len(scratch.dictRank) < len(sortColIdxInAll) {
		scratch.dictRank = make([][]uint32, len(sortColIdxInAll))
	}
	allCompact := compactSortBucketAllCompact(bucket, sortColIdxInAll)
	for si, cIdx := range sortColIdxInAll {
		col := &bucket.cols[cIdx]
		plan := compactSortColPlan{
			col:  col,
			desc: sortDirs[si] == ColumnSortDescending,
		}
		switch col.spec.ValueType {
		case ColumnStoreValueInt64:
			if col.flags != nil {
				allCompact = false
			}
			plan.kind = compactSortColInt64
		case ColumnStoreValueInt32:
			plan.kind = compactSortColInt32
			plan.is32Bit = true
		case ColumnStoreValueInt16:
			plan.kind = compactSortColInt16
			plan.is32Bit = true
		case ColumnStoreValueInt8:
			plan.kind = compactSortColInt8
			plan.is32Bit = true
		case ColumnStoreValueUint64:
			if col.flags != nil {
				allCompact = false
			}
			plan.kind = compactSortColUint64
		case ColumnStoreValueUint32:
			plan.kind = compactSortColUint32
			plan.is32Bit = true
		case ColumnStoreValueUint16:
			plan.kind = compactSortColUint16
			plan.is32Bit = true
		case ColumnStoreValueUint8:
			plan.kind = compactSortColUint8
			plan.is32Bit = true
		case ColumnStoreValueDouble:
			plan.kind = compactSortColFloat64
		case ColumnStoreValueFloat32:
			plan.kind = compactSortColFloat32
		case ColumnStoreValueBool:
			plan.kind = compactSortColBool
			plan.is32Bit = true
		case ColumnStoreValueString:
			plan.kind = compactSortColString
			plan.is32Bit = true
			dictCount := col.strDict.count()
			if dictCount > 0 {
				var dictOrder []uint32
				if scratch != nil {
					if cap(scratch.dictOrd) < dictCount {
						scratch.dictOrd = make([]uint32, dictCount)
					} else {
						scratch.dictOrd = scratch.dictOrd[:dictCount]
					}
					dictOrder = scratch.dictOrd
				} else {
					dictOrder = make([]uint32, dictCount)
				}
				for i := range dictOrder {
					dictOrder[i] = uint32(i)
				}
				arena := col.strDict.arena
				offsets := col.strDict.offsets
				var dictEntriesPtr *[]compactDictSortEntry
				if scratch != nil {
					dictEntriesPtr = &scratch.dictEntries
				}
				sortCompactDictCodes(dictOrder, arena, offsets, dictEntriesPtr)
				var rank []uint32
				if scratch != nil {
					if cap(scratch.dictRank[si]) < dictCount {
						scratch.dictRank[si] = make([]uint32, dictCount)
					} else {
						scratch.dictRank[si] = scratch.dictRank[si][:dictCount]
					}
					rank = scratch.dictRank[si]
				} else {
					rank = make([]uint32, dictCount)
				}
				var curRank uint32
				for pos, code := range dictOrder {
					if pos > 0 {
						prev := dictOrder[pos-1]
						if !bytes.Equal(arena[offsets[code]:offsets[code+1]], arena[offsets[prev]:offsets[prev+1]]) {
							curRank++
						}
					}
					rank[code] = curRank
				}
				plan.dictRank = rank
			}
		default:
			allCompact = false
		}
		plans[si] = plan
	}

	if allCompact {
		idArena := bucket.idArena
		idOffsets := bucket.idOffsets
		switch len(plans) {
		case 1:
			var entries []compactSortEntry1
			if scratch != nil {
				if cap(scratch.entries1) < n {
					scratch.entries1 = make([]compactSortEntry1, n)
				} else {
					scratch.entries1 = scratch.entries1[:n]
				}
				entries = scratch.entries1
			} else {
				entries = make([]compactSortEntry1, n)
			}
			p0 := &plans[0]
			for i := 0; i < n; i++ {
				entries[i] = compactSortEntry1{k0: p0.keyU64(i), row: uint32(i)}
			}
			slices.SortFunc(entries, func(a, b compactSortEntry1) int {
				if a.k0 < b.k0 {
					return -1
				}
				if a.k0 > b.k0 {
					return 1
				}
				return bytes.Compare(
					idArena[idOffsets[a.row]:idOffsets[a.row+1]],
					idArena[idOffsets[b.row]:idOffsets[b.row+1]],
				)
			})
			for i := range entries {
				order[i] = entries[i].row
			}
			return order, nil
		case 2:
			var entries []compactSortEntry2
			if scratch != nil {
				if cap(scratch.entries2) < n {
					scratch.entries2 = make([]compactSortEntry2, n)
				} else {
					scratch.entries2 = scratch.entries2[:n]
				}
				entries = scratch.entries2
			} else {
				entries = make([]compactSortEntry2, n)
			}
			p0, p1 := &plans[0], &plans[1]
			for i := 0; i < n; i++ {
				entries[i] = compactSortEntry2{
					k0:  p0.keyU64(i),
					k1:  p1.keyU64(i),
					row: uint32(i),
				}
			}
			slices.SortFunc(entries, func(a, b compactSortEntry2) int {
				if a.k0 != b.k0 {
					if a.k0 < b.k0 {
						return -1
					}
					return 1
				}
				if a.k1 != b.k1 {
					if a.k1 < b.k1 {
						return -1
					}
					return 1
				}
				return bytes.Compare(
					idArena[idOffsets[a.row]:idOffsets[a.row+1]],
					idArena[idOffsets[b.row]:idOffsets[b.row+1]],
				)
			})
			for i := range entries {
				order[i] = entries[i].row
			}
			return order, nil
		case 3:
			var entries []compactSortEntry3
			if scratch != nil {
				if cap(scratch.entries3) < n {
					scratch.entries3 = make([]compactSortEntry3, n)
				} else {
					scratch.entries3 = scratch.entries3[:n]
				}
				entries = scratch.entries3
			} else {
				entries = make([]compactSortEntry3, n)
			}
			p0, p1, p2 := &plans[0], &plans[1], &plans[2]
			for i := 0; i < n; i++ {
				entries[i] = compactSortEntry3{
					k0:  p0.keyU64(i),
					k1:  p1.keyU64(i),
					k2:  p2.keyU64(i),
					row: uint32(i),
				}
			}
			slices.SortFunc(entries, func(a, b compactSortEntry3) int {
				if a.k0 != b.k0 {
					if a.k0 < b.k0 {
						return -1
					}
					return 1
				}
				if a.k1 != b.k1 {
					if a.k1 < b.k1 {
						return -1
					}
					return 1
				}
				if a.k2 != b.k2 {
					if a.k2 < b.k2 {
						return -1
					}
					return 1
				}
				return bytes.Compare(
					idArena[idOffsets[a.row]:idOffsets[a.row+1]],
					idArena[idOffsets[b.row]:idOffsets[b.row+1]],
				)
			})
			for i := range entries {
				order[i] = entries[i].row
			}
			return order, nil
		default:
			for i := range order {
				order[i] = uint32(i)
			}
			slices.SortFunc(order, func(a, b uint32) int {
				ia, ib := int(a), int(b)
				for i := range plans {
					ka, kb := plans[i].keyU64(ia), plans[i].keyU64(ib)
					if ka != kb {
						if ka < kb {
							return -1
						}
						return 1
					}
				}
				return bytes.Compare(
					idArena[idOffsets[a]:idOffsets[a+1]],
					idArena[idOffsets[b]:idOffsets[b+1]],
				)
			})
			return order, nil
		}
	}

	for i := range order {
		order[i] = uint32(i)
	}
	// Fallback for non-compact sort key column types: single flat backing slab.
	numKeys := len(sortColIdxInAll)
	keySlab := make([]globalSortKeyAtom, n*numKeys)
	for i := 0; i < n; i++ {
		off := i * numKeys
		for si, cIdx := range sortColIdxInAll {
			atom, err := bucket.cols[cIdx].sortAtomViewAt(i)
			if err != nil {
				return nil, err
			}
			keySlab[off+si] = atom
		}
	}
	slices.SortFunc(order, func(a, b uint32) int {
		ia, ib := int(a), int(b)
		ka := keySlab[ia*numKeys : (ia+1)*numKeys]
		kb := keySlab[ib*numKeys : (ib+1)*numKeys]
		if cmp := compareGlobalSortKey(ka, kb, sortDirs); cmp != 0 {
			return cmp
		}
		return bytes.Compare(bucket.idAt(ia), bucket.idAt(ib))
	})
	return order, nil
}

func encodeCompactBucketSpillChunk(dst []byte, bucket *compactSortBucket, order []uint32, scratch *globalSortSpillEncodeScratch) []byte {
	if scratch == nil {
		scratch = &globalSortSpillEncodeScratch{}
	}
	dst = dst[:0]
	n := len(order)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(n))
	for _, r := range order {
		id := bucket.idAt(int(r))
		dst = appendUvarint(dst, uint64(len(id)))
		dst = append(dst, id...)
	}

	for ci := range bucket.cols {
		col := &bucket.cols[ci]
		vt := col.spec.ValueType
		if vt == ColumnStoreValueString {
			flags, codes := scratch.prepareBuffers(n)
			allPresent := true
			dictLen := col.strDict.count()
			epoch := scratch.nextRemapEpoch(dictLen)
			localIdx := scratch.localDictIdx[:0]
			codeRemap := scratch.codeRemap
			codeRemapGen := scratch.codeRemapGen
			srcCodes := col.codes
			if col.flags == nil {
				for i, r := range order {
					srcCode := srcCodes[r]
					if codeRemapGen[srcCode] != epoch {
						codeRemapGen[srcCode] = epoch
						localCode := uint32(len(localIdx))
						codeRemap[srcCode] = localCode
						localIdx = append(localIdx, srcCode)
						codes[i] = localCode
					} else {
						codes[i] = codeRemap[srcCode]
					}
				}
			} else {
				srcFlags := col.flags
				for i, r := range order {
					f := srcFlags[r]
					if f != compactFlagPresent {
						flags[i] = f
						allPresent = false
						continue
					}
					flags[i] = compactFlagPresent
					srcCode := srcCodes[r]
					if codeRemapGen[srcCode] != epoch {
						codeRemapGen[srcCode] = epoch
						localCode := uint32(len(localIdx))
						codeRemap[srcCode] = localCode
						localIdx = append(localIdx, srcCode)
						codes[i] = localCode
					} else {
						codes[i] = codeRemap[srcCode]
					}
				}
			}
			scratch.localDictIdx = localIdx
			if allPresent {
				dst = append(dst, 0)
			} else {
				dst = append(dst, 1)
				dst = append(dst, flags...)
			}
			dst = binary.LittleEndian.AppendUint32(dst, uint32(len(localIdx)))
			for _, sc := range localIdx {
				sb := col.strDict.bytesAt(sc)
				dst = appendUvarint(dst, uint64(len(sb)))
				dst = append(dst, sb...)
			}
			for i := 0; i < n; i++ {
				if allPresent || flags[i] == compactFlagPresent {
					c := codes[i]
					if c < 0x80 {
						dst = append(dst, byte(c))
					} else {
						dst = appendUvarint(dst, uint64(c))
					}
				}
			}
			continue
		}
		if col.isCompactScalar() {
			allPresent := col.flags == nil
			var flags []uint8
			if !allPresent {
				flags, _ = scratch.prepareBuffers(n)
				allPresent = true
				srcFlags := col.flags
				for i, r := range order {
					f := srcFlags[r]
					flags[i] = f
					if f != compactFlagPresent {
						allPresent = false
					}
				}
			}
			if allPresent {
				dst = append(dst, 0)
			} else {
				dst = append(dst, 1)
				dst = append(dst, flags...)
			}
			switch vt {
			case ColumnStoreValueInt64:
				if allPresent {
					dst = slices.Grow(dst, n*8)
					base := len(dst)
					dst = dst[:base+n*8]
					out := dst[base:]
					src := col.i64
					for i, r := range order {
						binary.LittleEndian.PutUint64(out[i*8:], uint64(src[r]))
					}
				} else {
					for i, r := range order {
						if flags[i] == compactFlagPresent {
							dst = binary.LittleEndian.AppendUint64(dst, uint64(col.i64[r]))
						}
					}
				}
			case ColumnStoreValueInt32:
				if allPresent {
					dst = slices.Grow(dst, n*4)
					base := len(dst)
					dst = dst[:base+n*4]
					out := dst[base:]
					src := col.i32
					for i, r := range order {
						binary.LittleEndian.PutUint32(out[i*4:], uint32(src[r]))
					}
				} else {
					for i, r := range order {
						if flags[i] == compactFlagPresent {
							dst = binary.LittleEndian.AppendUint32(dst, uint32(col.i32[r]))
						}
					}
				}
			case ColumnStoreValueInt16:
				if allPresent {
					dst = slices.Grow(dst, n*2)
					base := len(dst)
					dst = dst[:base+n*2]
					out := dst[base:]
					src := col.i16
					for i, r := range order {
						binary.LittleEndian.PutUint16(out[i*2:], uint16(src[r]))
					}
				} else {
					for i, r := range order {
						if flags[i] == compactFlagPresent {
							dst = binary.LittleEndian.AppendUint16(dst, uint16(col.i16[r]))
						}
					}
				}
			case ColumnStoreValueInt8:
				if allPresent {
					dst = slices.Grow(dst, n)
					base := len(dst)
					dst = dst[:base+n]
					out := dst[base:]
					src := col.i8
					for i, r := range order {
						out[i] = byte(src[r])
					}
				} else {
					for i, r := range order {
						if flags[i] == compactFlagPresent {
							dst = append(dst, byte(col.i8[r]))
						}
					}
				}
			case ColumnStoreValueUint64:
				if allPresent {
					dst = slices.Grow(dst, n*8)
					base := len(dst)
					dst = dst[:base+n*8]
					out := dst[base:]
					src := col.u64
					for i, r := range order {
						binary.LittleEndian.PutUint64(out[i*8:], src[r])
					}
				} else {
					for i, r := range order {
						if flags[i] == compactFlagPresent {
							dst = binary.LittleEndian.AppendUint64(dst, col.u64[r])
						}
					}
				}
			case ColumnStoreValueUint32:
				if allPresent {
					dst = slices.Grow(dst, n*4)
					base := len(dst)
					dst = dst[:base+n*4]
					out := dst[base:]
					src := col.u32
					for i, r := range order {
						binary.LittleEndian.PutUint32(out[i*4:], src[r])
					}
				} else {
					for i, r := range order {
						if flags[i] == compactFlagPresent {
							dst = binary.LittleEndian.AppendUint32(dst, col.u32[r])
						}
					}
				}
			case ColumnStoreValueUint16:
				if allPresent {
					dst = slices.Grow(dst, n*2)
					base := len(dst)
					dst = dst[:base+n*2]
					out := dst[base:]
					src := col.u16
					for i, r := range order {
						binary.LittleEndian.PutUint16(out[i*2:], src[r])
					}
				} else {
					for i, r := range order {
						if flags[i] == compactFlagPresent {
							dst = binary.LittleEndian.AppendUint16(dst, col.u16[r])
						}
					}
				}
			case ColumnStoreValueUint8:
				if allPresent {
					dst = slices.Grow(dst, n)
					base := len(dst)
					dst = dst[:base+n]
					out := dst[base:]
					src := col.u8
					for i, r := range order {
						out[i] = src[r]
					}
				} else {
					for i, r := range order {
						if flags[i] == compactFlagPresent {
							dst = append(dst, col.u8[r])
						}
					}
				}
			case ColumnStoreValueDouble:
				if allPresent {
					dst = slices.Grow(dst, n*8)
					base := len(dst)
					dst = dst[:base+n*8]
					out := dst[base:]
					src := col.f64
					for i, r := range order {
						binary.LittleEndian.PutUint64(out[i*8:], math.Float64bits(src[r]))
					}
				} else {
					for i, r := range order {
						if flags[i] == compactFlagPresent {
							dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(col.f64[r]))
						}
					}
				}
			case ColumnStoreValueFloat32:
				if allPresent {
					dst = slices.Grow(dst, n*4)
					base := len(dst)
					dst = dst[:base+n*4]
					out := dst[base:]
					src := col.f32
					for i, r := range order {
						binary.LittleEndian.PutUint32(out[i*4:], math.Float32bits(src[r]))
					}
				} else {
					for i, r := range order {
						if flags[i] == compactFlagPresent {
							dst = binary.LittleEndian.AppendUint32(dst, math.Float32bits(col.f32[r]))
						}
					}
				}
			case ColumnStoreValueBool:
				if allPresent {
					dst = slices.Grow(dst, n)
					base := len(dst)
					dst = dst[:base+n]
					out := dst[base:]
					src := col.bools
					for i, r := range order {
						if src[r] {
							out[i] = 1
						} else {
							out[i] = 0
						}
					}
				} else {
					for i, r := range order {
						if flags[i] == compactFlagPresent {
							if col.bools[r] {
								dst = append(dst, 1)
							} else {
								dst = append(dst, 0)
							}
						}
					}
				}
			}
			continue
		}
		dst = append(dst, 2)
		for _, r := range order {
			dst = encodeDeclaredValueBinary(dst, col.valueAt(int(r)))
		}
	}
	if len(bucket.retainedLocators) > 0 {
		dst = slices.Grow(dst, 1+n*8)
		dst = append(dst, globalSortSpillRetainedLocatorTag)
		base := len(dst)
		dst = dst[:base+n*8]
		out := dst[base:]
		locs := bucket.retainedLocators
		for i, r := range order {
			binary.LittleEndian.PutUint64(out[i*8:], locs[r])
		}
	}
	return dst
}

const (
	compactPreflightColString uint8 = iota + 1
	compactPreflightColNullableFixed
	compactPreflightColFallback
)

type compactBucketPreflightCol struct {
	kind          uint8
	colIdx        int
	genBase       int
	dictLen       int
	hasFlags      bool
	fixedWidth    int64
	hasNonPresent bool
	uniqueCount   uint32
}

type compactBucketPreflightPlan struct {
	baseHeaderBytes  int64
	fixedPerRowBytes int64
	totalDictCodes   int
	dynCols          []compactBucketPreflightCol
}

func buildCompactBucketPreflightPlan(bucket *compactSortBucket) compactBucketPreflightPlan {
	plan := compactBucketPreflightPlan{
		baseHeaderBytes: 4, // uint32 row count
	}
	if bucket == nil {
		return plan
	}
	if len(bucket.retainedLocators) > 0 {
		plan.baseHeaderBytes += 1
		plan.fixedPerRowBytes += 8
	}
	for ci := range bucket.cols {
		col := &bucket.cols[ci]
		hasFlags := col.flags != nil
		switch col.spec.ValueType {
		case ColumnStoreValueInt64, ColumnStoreValueUint64, ColumnStoreValueDouble:
			plan.baseHeaderBytes++
			if !hasFlags {
				plan.fixedPerRowBytes += 8
			} else {
				plan.dynCols = append(plan.dynCols, compactBucketPreflightCol{
					kind:       compactPreflightColNullableFixed,
					colIdx:     ci,
					hasFlags:   true,
					fixedWidth: 8,
				})
			}
		case ColumnStoreValueInt32, ColumnStoreValueUint32, ColumnStoreValueFloat32:
			plan.baseHeaderBytes++
			if !hasFlags {
				plan.fixedPerRowBytes += 4
			} else {
				plan.dynCols = append(plan.dynCols, compactBucketPreflightCol{
					kind:       compactPreflightColNullableFixed,
					colIdx:     ci,
					hasFlags:   true,
					fixedWidth: 4,
				})
			}
		case ColumnStoreValueInt16, ColumnStoreValueUint16:
			plan.baseHeaderBytes++
			if !hasFlags {
				plan.fixedPerRowBytes += 2
			} else {
				plan.dynCols = append(plan.dynCols, compactBucketPreflightCol{
					kind:       compactPreflightColNullableFixed,
					colIdx:     ci,
					hasFlags:   true,
					fixedWidth: 2,
				})
			}
		case ColumnStoreValueInt8, ColumnStoreValueUint8, ColumnStoreValueBool:
			plan.baseHeaderBytes++
			if !hasFlags {
				plan.fixedPerRowBytes++
			} else {
				plan.dynCols = append(plan.dynCols, compactBucketPreflightCol{
					kind:       compactPreflightColNullableFixed,
					colIdx:     ci,
					hasFlags:   true,
					fixedWidth: 1,
				})
			}
		case ColumnStoreValueString:
			plan.baseHeaderBytes += 5 // allPresent byte + uint32 dict count
			dictLen := col.strDict.count()
			plan.dynCols = append(plan.dynCols, compactBucketPreflightCol{
				kind:     compactPreflightColString,
				colIdx:   ci,
				genBase:  plan.totalDictCodes,
				dictLen:  dictLen,
				hasFlags: hasFlags,
			})
			plan.totalDictCodes += dictLen
		default:
			plan.baseHeaderBytes++ // mode=2 tagged value header
			plan.dynCols = append(plan.dynCols, compactBucketPreflightCol{
				kind:   compactPreflightColFallback,
				colIdx: ci,
			})
		}
	}
	return plan
}

// selectNextCompactBucketSpillSpan scans order[start:] incrementally and
// returns the largest non-empty span [start:end] whose preflight encoded size
// fits within maxFramePayload (charging each distinct dictionary entry once per
// span and charging nullable fixed-width values only when present). It fails
// closed before allocation if row start alone exceeds the 31-bit wire limit
// (0x7fffffff).
func selectNextCompactBucketSpillSpan(
	plan *compactBucketPreflightPlan,
	bucket *compactSortBucket,
	order []uint32,
	start int,
	maxFramePayload int64,
	encodeScratch *globalSortSpillEncodeScratch,
) (int, int64, error) {
	epoch := encodeScratch.nextPreflightEpoch(plan.totalDictCodes)
	preflightGen := encodeScratch.preflightGen
	preflightCode := encodeScratch.preflightCode
	for di := range plan.dynCols {
		plan.dynCols[di].hasNonPresent = false
		plan.dynCols[di].uniqueCount = 0
	}

	spanBytes := plan.baseHeaderBytes
	end := start
	for i := start; i < len(order); i++ {
		r := order[i]
		rowsInSpan := i - start + 1
		idLen := int64(bucket.idOffsets[int(r)+1] - bucket.idOffsets[int(r)])
		rowDelta := plan.fixedPerRowBytes + uvarintEncodedLen(uint64(idLen)) + idLen

		for di := range plan.dynCols {
			dc := &plan.dynCols[di]
			col := &bucket.cols[dc.colIdx]
			switch dc.kind {
			case compactPreflightColNullableFixed:
				if col.flags[r] != compactFlagPresent {
					if !dc.hasNonPresent {
						dc.hasNonPresent = true
						rowDelta += int64(rowsInSpan)
					} else {
						rowDelta++
					}
					continue
				}
				if dc.hasNonPresent {
					rowDelta++
				}
				rowDelta += dc.fixedWidth
			case compactPreflightColString:
				if dc.hasFlags && col.flags[r] != compactFlagPresent {
					if !dc.hasNonPresent {
						dc.hasNonPresent = true
						rowDelta += int64(rowsInSpan)
					} else {
						rowDelta++
					}
					continue
				}
				if dc.hasNonPresent {
					rowDelta++
				}
				sc := int(col.codes[r])
				var localCode uint32
				if sc >= 0 && sc < dc.dictLen {
					slot := dc.genBase + sc
					if preflightGen[slot] != epoch {
						preflightGen[slot] = epoch
						localCode = dc.uniqueCount
						preflightCode[slot] = localCode
						dc.uniqueCount++
						sLen := int64(len(col.strDict.bytesAt(uint32(sc))))
						rowDelta += uvarintEncodedLen(uint64(sLen)) + sLen
					} else {
						localCode = preflightCode[slot]
					}
				}
				rowDelta += uvarintEncodedLen(uint64(localCode))
			case compactPreflightColFallback:
				rowDelta += encodedDeclaredValueBinarySize(col.valueAt(int(r)))
			}
		}

		nextBytes := spanBytes + rowDelta
		if rowsInSpan == 1 {
			if _, err := encodeGlobalSortSpillFrameHeader(nextBytes, false); err != nil {
				return 0, 0, err
			}
			spanBytes = nextBytes
			end = i + 1
			if spanBytes >= maxFramePayload {
				break
			}
			continue
		}
		if nextBytes > maxFramePayload {
			break
		}
		spanBytes = nextBytes
		end = i + 1
	}
	return end, spanBytes, nil
}

func writeCompactBucketSpillFrames(
	bw *bufio.Writer,
	rawBuf []byte,
	compBuf *[]byte,
	maxFramePayload int64,
	bucket *compactSortBucket,
	order []uint32,
	encodeScratch *globalSortSpillEncodeScratch,
) ([]byte, int, error) {
	if len(order) == 0 {
		return rawBuf, 0, nil
	}
	if maxFramePayload <= 0 || maxFramePayload > globalSortSpillMaxFramePayloadBytes {
		maxFramePayload = globalSortSpillMaxFramePayloadBytes
	}
	if encodeScratch == nil {
		encodeScratch = &globalSortSpillEncodeScratch{}
	}

	// Fast path: whole bucket fits comfortably within maxFramePayload.
	needPreflight := bucket != nil && bucket.rows > 0 && bucket.estimatedBytes() > maxFramePayload
	var plan compactBucketPreflightPlan
	if needPreflight {
		plan = buildCompactBucketPreflightPlan(bucket)
	}

	framesWritten := 0
	for start := 0; start < len(order); {
		end := len(order)
		if needPreflight {
			var err error
			end, _, err = selectNextCompactBucketSpillSpan(&plan, bucket, order, start, maxFramePayload, encodeScratch)
			if err != nil {
				return rawBuf, framesWritten, err
			}
		}
		for {
			rawBuf = encodeCompactBucketSpillChunk(rawBuf, bucket, order[start:end], encodeScratch)
			payloadLen := int64(len(rawBuf))
			if payloadLen > maxFramePayload && end-start > 1 {
				end = start + shrinkGlobalSortSpillBatchCount(end-start, payloadLen, maxFramePayload)
				continue
			}
			if err := writeGlobalSortSpillFrame(bw, rawBuf, compBuf); err != nil {
				return rawBuf, framesWritten, err
			}
			rawBuf = maybeReleaseOversizedSpillBuf(rawBuf, maxFramePayload)
			if compBuf != nil {
				*compBuf = maybeReleaseOversizedSpillBuf(*compBuf, maxFramePayload)
			}
			framesWritten++
			start = end
			break
		}
	}
	return rawBuf, framesWritten, nil
}

const (
	globalSortMinCursorFrameBytes      int64 = 64 << 10
	globalSortPerCursorFrameMultiplier int64 = 3 // raw frame + compressed buffer + decoded bucket/scratch
)

func resolveGlobalSortMergeMemoryAwareFanIn(fdMaxFanIn int, memBudget int64) int {
	if fdMaxFanIn < 2 {
		fdMaxFanIn = 2
	}
	if memBudget <= 0 {
		return fdMaxFanIn
	}
	// Reserve half of the worker budget for output accumulation + staging;
	// size cursor fan-in against each cursor's reader buffer plus minimum
	// raw/compressed/decoded frame footprint (min 2 so multi-pass external
	// merges always make forward progress).
	cursorPoolBudget := memBudget / 2
	minPerCursor := int64(globalSortSpillReadBufBytes) + globalSortPerCursorFrameMultiplier*globalSortMinCursorFrameBytes
	memMaxFanIn := int(cursorPoolBudget / minPerCursor)
	if memMaxFanIn < 2 {
		memMaxFanIn = 2
	}
	if memMaxFanIn < fdMaxFanIn {
		return memMaxFanIn
	}
	return fdMaxFanIn
}

func resolveGlobalSortPerCursorFrameBudget(memBudget int64, fanIn int) int64 {
	defaultMax := resolveGlobalSortSpillMaxFramePayloadBytes()
	if memBudget <= 0 || fanIn <= 0 {
		return defaultMax
	}
	// Derive per-cursor frame payload from the same half-budget cursor pool
	// after subtracting each cursor's reader buffer, dividing the remainder
	// across raw frame + compressed buffer + decoded bucket/scratch state.
	cursorPoolBudget := memBudget / 2
	perCursorBudget := cursorPoolBudget / int64(fanIn)
	allowance := (perCursorBudget - int64(globalSortSpillReadBufBytes)) / globalSortPerCursorFrameMultiplier
	if allowance < globalSortMinCursorFrameBytes {
		allowance = globalSortMinCursorFrameBytes
	}
	if allowance < defaultMax {
		return allowance
	}
	return defaultMax
}

func writeSortedExternalRunFile(
	path string,
	bucket *compactSortBucket,
	order []uint32,
	chunkRows int,
	encodeScratch *globalSortSpillEncodeScratch,
) error {
	return writeSortedExternalRunFileWithMaxFrame(path, bucket, order, chunkRows, resolveGlobalSortSpillMaxFramePayloadBytes(), encodeScratch)
}

func writeSortedExternalRunFileWithMaxFrame(
	path string,
	bucket *compactSortBucket,
	order []uint32,
	chunkRows int,
	maxFramePayload int64,
	encodeScratch *globalSortSpillEncodeScratch,
) error {
	if chunkRows <= 0 {
		chunkRows = globalSortExternalRunChunkRows
	}
	if maxFramePayload <= 0 {
		maxFramePayload = resolveGlobalSortSpillMaxFramePayloadBytes()
	}
	fh, err := os.Create(path)
	if err != nil {
		return err
	}
	bw := bufio.NewWriterSize(fh, globalSortSpillBufBytes)
	var rawBuf []byte
	var compBuf []byte
	if encodeScratch == nil {
		encodeScratch = &globalSortSpillEncodeScratch{}
	}
	for start := 0; start < len(order); start += chunkRows {
		end := start + chunkRows
		if end > len(order) {
			end = len(order)
		}
		rawBuf, _, err = writeCompactBucketSpillFrames(bw, rawBuf, &compBuf, maxFramePayload, bucket, order[start:end], encodeScratch)
		if err != nil {
			_ = fh.Close()
			return err
		}
	}
	if err := bw.Flush(); err != nil {
		_ = fh.Close()
		return err
	}
	return fh.Close()
}

type globalSortSpillStream struct {
	file    *os.File
	br      *bufio.Reader
	hdr     [4]byte
	compBuf []byte
	rawBuf  []byte
}

func openGlobalSortSpillStream(path string) (*globalSortSpillStream, error) {
	s := &globalSortSpillStream{}
	if err := s.open(path); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *globalSortSpillStream) open(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	s.file = f
	if s.br == nil {
		s.br = bufio.NewReaderSize(f, globalSortSpillReadBufBytes)
	} else {
		s.br.Reset(f)
	}
	return nil
}

func growGlobalSortByteBuf(buf []byte, need int) []byte {
	if cap(buf) >= need {
		return buf[:need]
	}
	newCap := cap(buf) * 2
	if newCap < need {
		newCap = need
	}
	return make([]byte, need, newCap)
}

func (s *globalSortSpillStream) nextChunk() ([]byte, bool, error) {
	_, err := io.ReadFull(s.br, s.hdr[:])
	if errors.Is(err, io.EOF) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	rawHdr := binary.LittleEndian.Uint32(s.hdr[:])
	compressed := (rawHdr & globalSortSpillChunkCompressedFlag) != 0
	payloadLen := int(rawHdr &^ globalSortSpillChunkCompressedFlag)
	if compressed {
		if payloadLen == 0 {
			return nil, false, fmt.Errorf("collections: global sort-merge corrupt empty compressed spill chunk")
		}
		s.compBuf = growGlobalSortByteBuf(s.compBuf, payloadLen)
		if _, err := io.ReadFull(s.br, s.compBuf); err != nil {
			return nil, false, err
		}
		decLen, err := s2.DecodedLen(s.compBuf)
		if err != nil {
			return nil, false, fmt.Errorf("collections: global sort-merge corrupt compressed spill chunk header: %w", err)
		}
		if decLen < 0 || int64(decLen) > globalSortSpillMaxFramePayloadBytes {
			return nil, false, fmt.Errorf("collections: global sort-merge compressed spill chunk decoded length %d exceeds limit %d", decLen, globalSortSpillMaxFramePayloadBytes)
		}
		s.rawBuf = growGlobalSortByteBuf(s.rawBuf, decLen)
		out, err := s2.Decode(s.rawBuf, s.compBuf)
		if err != nil {
			return nil, false, fmt.Errorf("collections: global sort-merge corrupt compressed spill chunk: %w", err)
		}
		if len(out) != decLen {
			return nil, false, fmt.Errorf("collections: global sort-merge compressed spill chunk decoded length mismatch: got %d want %d", len(out), decLen)
		}
		return out, true, nil
	}
	s.rawBuf = growGlobalSortByteBuf(s.rawBuf, payloadLen)
	if _, err := io.ReadFull(s.br, s.rawBuf); err != nil {
		return nil, false, err
	}
	return s.rawBuf, true, nil
}

func (s *globalSortSpillStream) retainedBufferBytes() int64 {
	if s == nil {
		return 0
	}
	total := saturatingAddInt64(int64(cap(s.rawBuf)), int64(cap(s.compBuf)))
	if s.br != nil {
		total = saturatingAddInt64(total, int64(s.br.Size()))
	}
	return total
}

func (s *globalSortSpillStream) releaseBuffers() {
	if s == nil {
		return
	}
	s.rawBuf = nil
	s.compBuf = nil
	s.br = nil
}

func (s *globalSortSpillStream) close() error {
	if s == nil {
		return nil
	}
	if cap(s.rawBuf) > globalSortSpillStreamMaxRetainRawBufBytes {
		s.rawBuf = nil
	}
	if cap(s.compBuf) > globalSortSpillStreamMaxRetainRawBufBytes {
		s.compBuf = nil
	}
	if s.file == nil {
		return nil
	}
	err := s.file.Close()
	s.file = nil
	return err
}

type externalRunCursor struct {
	path          string
	stream        *globalSortSpillStream
	cols          []ColumnStoreColumn
	chunk         *compactSortBucket
	chunkGen      uint64
	pos           int
	curKey        []globalSortKeyAtom
	decodeScratch globalSortSpillDecodeScratch
}

func (rc *externalRunCursor) retainedBytes() int64 {
	if rc == nil {
		return 0
	}
	total := saturatingAddInt64(rc.chunk.capacityBytes(), rc.stream.retainedBufferBytes())
	return saturatingAddInt64(total, saturatingMulInt64(int64(cap(rc.decodeScratch.remap)), 4))
}

func (rc *externalRunCursor) curKeyBytes() int64 {
	if rc == nil {
		return 0
	}
	var total int64
	for i := range rc.curKey {
		if rc.curKey[i].isString {
			total = saturatingAddInt64(total, int64(len(rc.curKey[i].str)))
		}
	}
	return total
}

func (rc *externalRunCursor) advance(sortColIdxInAll []int) (bool, error) {
	rc.pos++
	for rc.chunk == nil || rc.pos >= rc.chunk.rows {
		raw, ok, err := rc.stream.nextChunk()
		if err != nil {
			return false, err
		}
		if !ok {
			_ = rc.stream.close()
			rc.stream.releaseBuffers()
			_ = os.Remove(rc.path)
			rc.chunk = nil
			rc.curKey = nil
			rc.decodeScratch = globalSortSpillDecodeScratch{}
			rc.chunkGen++
			return false, nil
		}
		if rc.chunk == nil {
			rc.chunk = newCompactSortBucket(rc.cols, 0)
		} else {
			rc.chunk.reset(0)
		}
		if err := decodeGlobalSortSpillChunkIntoBucket(raw, rc.chunk, &rc.decodeScratch); err != nil {
			return false, err
		}
		rc.chunk.sealDictionaries()
		rc.chunkGen++
		rc.pos = 0
	}
	if len(rc.curKey) != len(sortColIdxInAll) {
		rc.curKey = make([]globalSortKeyAtom, len(sortColIdxInAll))
	}
	for si, cIdx := range sortColIdxInAll {
		atom, err := rc.chunk.cols[cIdx].sortAtomAt(rc.pos)
		if err != nil {
			return false, err
		}
		rc.curKey[si] = atom
	}
	return true, nil
}

func (rc *externalRunCursor) closeAndRemove() {
	if rc == nil {
		return
	}
	if rc.stream != nil {
		_ = rc.stream.close()
		rc.stream.releaseBuffers()
	}
	rc.chunk = nil
	rc.curKey = nil
	rc.decodeScratch = globalSortSpillDecodeScratch{}
	if rc.path != "" {
		_ = os.Remove(rc.path)
	}
}

type externalRunMergeHeap struct {
	cursors  []*externalRunCursor
	sortDirs []ColumnSortDirection
}

func (h *externalRunMergeHeap) Len() int { return len(h.cursors) }
func (h *externalRunMergeHeap) Less(i, j int) bool {
	cmp := compareGlobalSortKey(h.cursors[i].curKey, h.cursors[j].curKey, h.sortDirs)
	if cmp != 0 {
		return cmp < 0
	}
	return bytes.Compare(h.cursors[i].chunk.idAt(h.cursors[i].pos), h.cursors[j].chunk.idAt(h.cursors[j].pos)) < 0
}
func (h *externalRunMergeHeap) Swap(i, j int) {
	h.cursors[i], h.cursors[j] = h.cursors[j], h.cursors[i]
}
func (h *externalRunMergeHeap) Push(x any) { h.cursors = append(h.cursors, x.(*externalRunCursor)) }
func (h *externalRunMergeHeap) Pop() any {
	old := h.cursors
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	h.cursors = old[:n-1]
	return item
}

func mergeExternalRunBatchToRunFile(
	ctx context.Context,
	batchPaths []string,
	outPath string,
	cols []ColumnStoreColumn,
	sortColIdxInAll []int,
	sortDirs []ColumnSortDirection,
	chunkRows int,
	memBudget int64,
	downstreamMaxFanIn int,
) error {
	globalSortMergeIntermediatePasses.Add(1)
	if chunkRows <= 0 {
		chunkRows = globalSortExternalRunChunkRows
	}
	cursors := make([]*externalRunCursor, 0, len(batchPaths))
	defer func() {
		for _, rc := range cursors {
			rc.closeAndRemove()
		}
	}()
	var cursorBytes int64
	var cursorKeyBytes int64
	cursorCaps := make([]int64, 0, len(batchPaths))
	cursorKeyCaps := make([]int64, 0, len(batchPaths))
	cursorIndex := make(map[*externalRunCursor]int, len(batchPaths))
	h := &externalRunMergeHeap{sortDirs: sortDirs}
	for _, rp := range batchPaths {
		rs, err := openGlobalSortSpillStream(rp)
		if err != nil {
			return err
		}
		rc := &externalRunCursor{
			path:   rp,
			stream: rs,
			cols:   cols,
			pos:    -1,
		}
		cursors = append(cursors, rc)
		hasRow, err := rc.advance(sortColIdxInAll)
		if err != nil {
			return err
		}
		cIdx := len(cursorCaps)
		cCap := rc.retainedBytes()
		kCap := rc.curKeyBytes()
		cursorCaps = append(cursorCaps, cCap)
		cursorKeyCaps = append(cursorKeyCaps, kCap)
		cursorIndex[rc] = cIdx
		cursorBytes = saturatingAddInt64(cursorBytes, cCap)
		cursorKeyBytes = saturatingAddInt64(cursorKeyBytes, kCap)
		if hasRow {
			heap.Push(h, rc)
		}
	}

	fh, err := os.Create(outPath)
	if err != nil {
		return err
	}
	closed := false
	defer func() {
		if !closed {
			_ = fh.Close()
			_ = os.Remove(outPath)
		}
	}()
	bw := bufio.NewWriterSize(fh, globalSortSpillBufBytes)
	frameFanIn := downstreamMaxFanIn
	if frameFanIn < len(batchPaths) {
		frameFanIn = len(batchPaths)
	}
	maxFramePayload := resolveGlobalSortPerCursorFrameBudget(memBudget, frameFanIn)
	var rawBuf []byte
	var compBuf []byte
	var orderBuf []uint32
	var encodeScratch globalSortSpillEncodeScratch

	chunkBucket := newCompactSortBucket(cols, 0)
	flushChunk := func() error {
		if chunkBucket.rows == 0 {
			return nil
		}
		if cap(orderBuf) < chunkBucket.rows {
			orderBuf = make([]uint32, chunkBucket.rows)
		} else {
			orderBuf = orderBuf[:chunkBucket.rows]
		}
		for i := range orderBuf {
			orderBuf[i] = uint32(i)
		}
		var flushErr error
		rawBuf, _, flushErr = writeCompactBucketSpillFrames(bw, rawBuf, &compBuf, maxFramePayload, chunkBucket, orderBuf, &encodeScratch)
		if flushErr != nil {
			return flushErr
		}
		chunkBucket.reset(memBudget)
		return nil
	}

	minUsefulChunkRows := chunkRows
	if minUsefulChunkRows > 64 {
		minUsefulChunkRows = 64
	}
	if minUsefulChunkRows < 1 {
		minUsefulChunkRows = 1
	}
	for h.Len() > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		rc := heap.Pop(h).(*externalRunCursor)
		if err := chunkBucket.appendRowFrom(rc.chunk, rc.pos); err != nil {
			return err
		}
		prevGen := rc.chunkGen
		hasMore, err := rc.advance(sortColIdxInAll)
		if err != nil {
			return err
		}
		cIdx := cursorIndex[rc]
		if rc.chunkGen != prevGen {
			newCap := rc.retainedBytes()
			cursorBytes -= cursorCaps[cIdx]
			if cursorBytes < 0 {
				cursorBytes = 0
			}
			cursorCaps[cIdx] = newCap
			cursorBytes = saturatingAddInt64(cursorBytes, newCap)
		}
		newKeyCap := rc.curKeyBytes()
		if newKeyCap != cursorKeyCaps[cIdx] {
			cursorKeyBytes -= cursorKeyCaps[cIdx]
			if cursorKeyBytes < 0 {
				cursorKeyBytes = 0
			}
			cursorKeyCaps[cIdx] = newKeyCap
			cursorKeyBytes = saturatingAddInt64(cursorKeyBytes, newKeyCap)
		}
		if hasMore {
			heap.Push(h, rc)
		}
		shouldFlush := chunkBucket.rows >= chunkRows
		if !shouldFlush && chunkBucket.rows > 0 && memBudget > 0 {
			outEst := chunkBucket.estimatedBytes()
			if outEst >= memBudget {
				shouldFlush = true
			} else if chunkBucket.rows >= minUsefulChunkRows {
				outRetained := chunkBucket.capacityBytes()
				if outEst > outRetained {
					outRetained = outEst
				}
				pendingEnc := outEst
				if pendingEnc > maxFramePayload {
					pendingEnc = maxFramePayload
				}
				estRawCap := int64(cap(rawBuf))
				if pendingEnc > estRawCap {
					estRawCap = pendingEnc
				}
				estCompCap := int64(cap(compBuf))
				if pendingEnc > estCompCap {
					estCompCap = pendingEnc
				}
				encBufCap := saturatingAddInt64(estRawCap, estCompCap)
				inputTotal := saturatingAddInt64(cursorBytes, cursorKeyBytes)
				total := saturatingAddInt64(inputTotal, saturatingAddInt64(outRetained, encBufCap))
				shouldFlush = total >= memBudget
			}
		}
		if shouldFlush {
			if err := flushChunk(); err != nil {
				return err
			}
		}
	}
	if err := flushChunk(); err != nil {
		return err
	}
	if err := bw.Flush(); err != nil {
		return err
	}
	if err := fh.Close(); err != nil {
		return err
	}
	closed = true
	return nil
}

// globalSortBucketWorkerState holds reusable pointer-free staging buffers owned
// by one Phase 3 bucket worker across all buckets it processes.
type globalSortBucketWorkerState struct {
	curBucket     *compactSortBucket
	outBucket     *compactSortBucket
	stream        globalSortSpillStream
	decodeScratch globalSortSpillDecodeScratch
	encodeScratch globalSortSpillEncodeScratch
	sortScratch   compactBucketSortScratch
	batchScratch  compactBucketBatchScratch
}

func newGlobalSortBucketWorkerState(cols []ColumnStoreColumn) *globalSortBucketWorkerState {
	return &globalSortBucketWorkerState{
		curBucket: newCompactSortBucket(cols, 0),
	}
}

func processSpillBucketBounded(
	ctx context.Context,
	bucketPath string,
	spillDir string,
	bucketIdx int,
	cols []ColumnStoreColumn,
	rowAssetIdx []int,
	sortColIdxInAll []int,
	sortDirs []ColumnSortDirection,
	targetRows int,
	splitThreshold int,
	memBudget int64,
	expectedRows int,
	externalMergeMaxFanIn int,
	externalMergeLimiter chan struct{},
	hasDeclaredEmit bool,
	workerState *globalSortBucketWorkerState,
	emitPart func(*compactBucketRowView, *compactBucketBatchScratch) error,
) error {
	return processSpillBucketBoundedWithMustSort(
		ctx,
		bucketPath,
		spillDir,
		bucketIdx,
		cols,
		rowAssetIdx,
		sortColIdxInAll,
		sortDirs,
		targetRows,
		splitThreshold,
		memBudget,
		expectedRows,
		externalMergeMaxFanIn,
		externalMergeLimiter,
		hasDeclaredEmit,
		false,
		workerState,
		emitPart,
	)
}

func processSpillBucketBoundedWithMustSort(
	ctx context.Context,
	bucketPath string,
	spillDir string,
	bucketIdx int,
	cols []ColumnStoreColumn,
	rowAssetIdx []int,
	sortColIdxInAll []int,
	sortDirs []ColumnSortDirection,
	targetRows int,
	splitThreshold int,
	memBudget int64,
	expectedRows int,
	externalMergeMaxFanIn int,
	externalMergeLimiter chan struct{},
	hasDeclaredEmit bool,
	mustSortBucket bool,
	workerState *globalSortBucketWorkerState,
	emitPart func(*compactBucketRowView, *compactBucketBatchScratch) error,
) error {
	var localState *globalSortBucketWorkerState
	if workerState == nil {
		localState = newGlobalSortBucketWorkerState(cols)
		workerState = localState
	}
	stream := &workerState.stream
	if err := stream.open(bucketPath); err != nil {
		return err
	}
	defer func() {
		_ = stream.close()
		_ = os.Remove(bucketPath)
	}()

	var runPaths []string
	var cleanupRuns []string
	defer func() {
		for _, p := range cleanupRuns {
			_ = os.Remove(p)
		}
	}()

	runChunkRows := targetRows / 4
	if runChunkRows < 64 {
		runChunkRows = 64
	}
	if runChunkRows > globalSortExternalRunChunkRows {
		runChunkRows = globalSortExternalRunChunkRows
	}

	if workerState.curBucket == nil {
		workerState.curBucket = newCompactSortBucket(cols, 0)
	} else {
		workerState.curBucket.reset(memBudget)
	}
	curBucket := workerState.curBucket
	if expectedRows > 0 {
		rowCap := expectedRows
		var fixedRowBytes int64 = 12 // idArena (~8B) + idOffsets (4B)
		for i := range curBucket.cols {
			fixedRowBytes += curBucket.cols[i].fixedRowBytes()
		}
		if memBudget > 0 && fixedRowBytes > 0 {
			if maxByMem := int(memBudget / fixedRowBytes); maxByMem < rowCap {
				rowCap = maxByMem
			}
		}
		if rowCap > 0 {
			curBucket.ensureRowCapacity(rowCap)
		}
	}
	flushRun := func() error {
		if curBucket.rows == 0 {
			return nil
		}
		curBucket.sealDictionaries()
		order, err := sortCompactBucketOrderWithScratch(curBucket, sortColIdxInAll, sortDirs, &workerState.sortScratch)
		if err != nil {
			return err
		}
		runPath := filepath.Join(spillDir, fmt.Sprintf("bucket_%04d_run_%04d.spill", bucketIdx, len(runPaths)))
		runMaxFrame := resolveGlobalSortPerCursorFrameBudget(memBudget, resolveGlobalSortMergeMemoryAwareFanIn(externalMergeMaxFanIn, memBudget))
		if err := writeSortedExternalRunFileWithMaxFrame(runPath, curBucket, order, runChunkRows, runMaxFrame, &workerState.encodeScratch); err != nil {
			return err
		}
		runPaths = append(runPaths, runPath)
		cleanupRuns = append(cleanupRuns, runPath)
		curBucket.reset(memBudget)
		return nil
	}

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		raw, ok, err := stream.nextChunk()
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		if err := decodeGlobalSortSpillChunkIntoBucket(raw, curBucket, &workerState.decodeScratch); err != nil {
			return err
		}
		emitRows := compactSortBucketEmitRowsForBucket(curBucket, splitThreshold, targetRows)
		emitScratch := estimateCompactSortBucketEmitStagingBytes(curBucket, emitRows, hasDeclaredEmit)
		var sortScratch int64
		if curBucket.rows > 1 {
			sortScratch = estimateCompactSortBucketSortScratchBytes(curBucket, sortColIdxInAll)
		}
		retained := curBucket.capacityBytes()
		if est := curBucket.estimatedBytes(); est > retained {
			retained = est
		}
		if memBudget > 0 && curBucket.rows > 0 && (memBudget == 1 || !compactSortBucketFitsBudget(retained, sortScratch, emitScratch, memBudget-1)) {
			if err := flushRun(); err != nil {
				return err
			}
		}
	}
	_ = stream.close()
	_ = os.Remove(bucketPath)

	// Fast path: entire bucket stayed within memBudget in memory (zero external runs).
	if len(runPaths) == 0 {
		if curBucket.rows == 0 {
			return nil
		}
		curBucket.sealDictionaries()
		shouldSplit := compactSortBucketShouldSplit(curBucket, splitThreshold, targetRows)
		needSort := mustSortBucket || shouldSplit
		emitRows := compactSortBucketEmitRowsForBucket(curBucket, splitThreshold, targetRows)
		var sortScratch int64
		if curBucket.rows > 1 && needSort {
			sortScratch = estimateCompactSortBucketSortScratchBytes(curBucket, sortColIdxInAll)
		}
		retained := curBucket.capacityBytes()
		if est := curBucket.estimatedBytes(); est > retained {
			retained = est
		}
		emitScratch := estimateCompactSortBucketEmitStagingBytes(curBucket, emitRows, hasDeclaredEmit)
		if memBudget > 0 && !compactSortBucketFitsBudget(retained, sortScratch, emitScratch, memBudget) {
			if err := flushRun(); err != nil {
				return err
			}
		} else {
			if needSort {
				order, err := sortCompactBucketOrderWithScratch(curBucket, sortColIdxInAll, sortDirs, &workerState.sortScratch)
				if err != nil {
					return err
				}
				if shouldSplit {
					for start := 0; start < len(order); start += targetRows {
						if err := ctx.Err(); err != nil {
							return err
						}
						end := start + targetRows
						if end > len(order) {
							end = len(order)
						}
						if err := emitPart(&compactBucketRowView{
							bucket:      curBucket,
							order:       order[start:end],
							rowAssetIdx: rowAssetIdx,
						}, &workerState.batchScratch); err != nil {
							return err
						}
					}
					curBucket.reset(memBudget)
					return nil
				}
				err = emitPart(&compactBucketRowView{
					bucket:      curBucket,
					order:       order,
					rowAssetIdx: rowAssetIdx,
				}, &workerState.batchScratch)
				curBucket.reset(memBudget)
				return err
			}
			err := emitPart(&compactBucketRowView{
				bucket:      curBucket,
				rowAssetIdx: rowAssetIdx,
			}, &workerState.batchScratch)
			curBucket.reset(memBudget)
			return err
		}
	}

	// Spill any trailing rows as the final sorted run before K-way merge.
	if curBucket.rows > 0 {
		if err := flushRun(); err != nil {
			return err
		}
	}
	// Release the run-building bucket before opening merge cursors so its
	// retained backing arrays cannot stack with cursors, outBucket, and emitter
	// staging during the final K-way merge.
	curBucket = nil
	workerState.curBucket = nil

	return mergeSortedExternalRunsToParts(
		ctx,
		runPaths,
		&cleanupRuns,
		spillDir,
		bucketIdx,
		cols,
		rowAssetIdx,
		sortColIdxInAll,
		sortDirs,
		targetRows,
		runChunkRows,
		memBudget,
		externalMergeMaxFanIn,
		externalMergeLimiter,
		hasDeclaredEmit,
		workerState,
		emitPart,
	)
}

func mergeSortedExternalRunsToParts(
	ctx context.Context,
	runPaths []string,
	cleanupRuns *[]string,
	spillDir string,
	bucketIdx int,
	cols []ColumnStoreColumn,
	rowAssetIdx []int,
	sortColIdxInAll []int,
	sortDirs []ColumnSortDirection,
	targetRows int,
	runChunkRows int,
	memBudget int64,
	maxFanIn int,
	mergeLimiter chan struct{},
	hasDeclaredEmit bool,
	workerState *globalSortBucketWorkerState,
	emitPart func(*compactBucketRowView, *compactBucketBatchScratch) error,
) error {
	// Gate concurrent external-run merges against the shared FD budget when
	// bucket worker concurrency exceeds maxTotalFDs / (maxFanIn + 1). Acquire
	// before opening cursors so LIFO defers close all run FDs before releasing.
	if mergeLimiter != nil {
		select {
		case mergeLimiter <- struct{}{}:
			defer func() { <-mergeLimiter }()
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	// Cap simultaneously open run files using both the file-descriptor budget
	// and the worker memory budget so wide/high-fan-in merges stay bounded
	// before opening cursors.
	if globalSortMergeMaxFanInOverride >= 2 {
		maxFanIn = globalSortMergeMaxFanInOverride
	} else if maxFanIn < 2 {
		maxFanIn = globalSortMergeMaxFanIn
	}
	maxFanIn = resolveGlobalSortMergeMemoryAwareFanIn(maxFanIn, memBudget)
	for mergePass := 1; len(runPaths) > maxFanIn; mergePass++ {
		nextRuns := make([]string, 0, (len(runPaths)+maxFanIn-1)/maxFanIn)
		for start := 0; start < len(runPaths); start += maxFanIn {
			end := start + maxFanIn
			if end > len(runPaths) {
				end = len(runPaths)
			}
			batch := runPaths[start:end]
			if len(batch) == 1 {
				nextRuns = append(nextRuns, batch[0])
				continue
			}
			mergedPath := filepath.Join(spillDir, fmt.Sprintf("bucket_%04d_pass_%02d_run_%04d.spill", bucketIdx, mergePass, len(nextRuns)))
			*cleanupRuns = append(*cleanupRuns, mergedPath)
			if err := mergeExternalRunBatchToRunFile(ctx, batch, mergedPath, cols, sortColIdxInAll, sortDirs, runChunkRows, memBudget, maxFanIn); err != nil {
				return err
			}
			nextRuns = append(nextRuns, mergedPath)
		}
		runPaths = nextRuns
	}

	// Final bounded K-way min-heap merge (len(runPaths) <= maxFanIn) into L1 parts.
	cursors := make([]*externalRunCursor, 0, len(runPaths))
	defer func() {
		for _, rc := range cursors {
			rc.closeAndRemove()
		}
	}()
	var curBucketCap int64
	if workerState != nil && workerState.curBucket != nil {
		curBucketCap = workerState.curBucket.capacityBytes()
	}
	var cursorBytes int64
	var cursorKeyBytes int64
	cursorCaps := make([]int64, 0, len(runPaths))
	cursorKeyCaps := make([]int64, 0, len(runPaths))
	cursorIndex := make(map[*externalRunCursor]int, len(runPaths))
	h := &externalRunMergeHeap{sortDirs: sortDirs}
	for _, rp := range runPaths {
		rs, err := openGlobalSortSpillStream(rp)
		if err != nil {
			return err
		}
		rc := &externalRunCursor{
			path:   rp,
			stream: rs,
			cols:   cols,
			pos:    -1,
		}
		cursors = append(cursors, rc)
		hasRow, err := rc.advance(sortColIdxInAll)
		if err != nil {
			return err
		}
		cIdx := len(cursorCaps)
		cCap := rc.retainedBytes()
		kCap := rc.curKeyBytes()
		cursorCaps = append(cursorCaps, cCap)
		cursorKeyCaps = append(cursorKeyCaps, kCap)
		cursorIndex[rc] = cIdx
		cursorBytes = saturatingAddInt64(cursorBytes, cCap)
		cursorKeyBytes = saturatingAddInt64(cursorKeyBytes, kCap)
		if hasRow {
			heap.Push(h, rc)
		}
	}

	if workerState.outBucket == nil {
		workerState.outBucket = newCompactSortBucket(cols, 0)
	} else {
		workerState.outBucket.reset(memBudget)
	}
	outBucket := workerState.outBucket
	emitOut := func() error {
		if outBucket.rows == 0 {
			return nil
		}
		outBucket.sealDictionaries()
		err := emitPart(&compactBucketRowView{
			bucket:      outBucket,
			rowAssetIdx: rowAssetIdx,
		}, &workerState.batchScratch)
		outBucket.reset(memBudget)
		return err
	}

	minUsefulBatchRows := targetRows
	if minUsefulBatchRows > 64 {
		minUsefulBatchRows = 64
	}
	if minUsefulBatchRows < 1 {
		minUsefulBatchRows = 1
	}
	for h.Len() > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		rc := heap.Pop(h).(*externalRunCursor)
		if err := outBucket.appendRowFrom(rc.chunk, rc.pos); err != nil {
			return err
		}
		prevGen := rc.chunkGen
		hasMore, err := rc.advance(sortColIdxInAll)
		if err != nil {
			return err
		}
		cIdx := cursorIndex[rc]
		if rc.chunkGen != prevGen {
			newCap := rc.retainedBytes()
			cursorBytes -= cursorCaps[cIdx]
			if cursorBytes < 0 {
				cursorBytes = 0
			}
			cursorCaps[cIdx] = newCap
			cursorBytes = saturatingAddInt64(cursorBytes, newCap)
		}
		newKeyCap := rc.curKeyBytes()
		if newKeyCap != cursorKeyCaps[cIdx] {
			cursorKeyBytes -= cursorKeyCaps[cIdx]
			if cursorKeyBytes < 0 {
				cursorKeyBytes = 0
			}
			cursorKeyCaps[cIdx] = newKeyCap
			cursorKeyBytes = saturatingAddInt64(cursorKeyBytes, newKeyCap)
		}
		if hasMore {
			heap.Push(h, rc)
		}
		shouldFlush := outBucket.rows >= targetRows
		if !shouldFlush && outBucket.rows > 0 && memBudget > 0 {
			outEst := outBucket.estimatedBytes()
			if outEst >= memBudget || memBudget == 1 {
				shouldFlush = true
			} else {
				inputBaseline := saturatingAddInt64(curBucketCap, saturatingAddInt64(cursorBytes, cursorKeyBytes))
				outRetained := outBucket.capacityBytes()
				if outEst > outRetained {
					outRetained = outEst
				}
				emitScratch := estimateCompactSortBucketEmitStagingBytes(outBucket, outBucket.rows, hasDeclaredEmit)
				minSlabBytes := int64(0)
				if hasDeclaredEmit && len(cols) > 0 {
					minSlabBytes = saturatingMulInt64(int64(columnDeclaredValueSlabAllocCap(len(cols))), int64(unsafe.Sizeof(columnDeclaredValue{})))
				}
				remaining := memBudget - inputBaseline
				if inputBaseline < memBudget && (minSlabBytes == 0 || remaining >= minSlabBytes) {
					retained := saturatingAddInt64(inputBaseline, outRetained)
					shouldFlush = !compactSortBucketFitsBudget(retained, 0, emitScratch, memBudget-1)
				} else {
					// If the remaining headroom (or memBudget itself) cannot hold one
					// minimum pooled declared slab, batch only as many rows as stay
					// inside that minimum slab class so wide schemas do not grow the
					// slab 32x while cursor memory is still live.
					lowHeadroomBatchRows := minUsefulBatchRows
					if hasDeclaredEmit && len(cols) > 0 {
						minSlabRows := columnDeclaredValueSlabAllocCap(len(cols)) / len(cols)
						if minSlabRows < 1 {
							minSlabRows = 1
						}
						if minSlabRows < lowHeadroomBatchRows {
							lowHeadroomBatchRows = minSlabRows
						}
					}
					if outBucket.rows >= lowHeadroomBatchRows || (minSlabBytes < memBudget && saturatingAddInt64(outEst, emitScratch) >= memBudget) {
						shouldFlush = true
					}
				}
			}
		}
		if shouldFlush {
			if err := emitOut(); err != nil {
				return err
			}
		}
	}
	return emitOut()
}

func compactBucketTypedColumnSupportedFast(column typedColumnAdapterColumn) bool {
	switch string(column.Definition.Type) {
	case "int64", "bool", "float32", "float64",
		"int8", "uint8", "int16", "uint16", "int32", "uint32", "uint64":
		return true
	case "low_cardinality_code":
		return typedColumnAdapterFusedStringDictionaryColumn(column)
	default:
		return false
	}
}

type compactBucketStrDictBuildScratch struct {
	used          []bool
	usedCodes     []uint32
	sortEntries   []compactDictSortEntry
	bucketToFinal []int64
	packedBytes   []byte
	packedLens    []uint32
}

// compactBucketBatchScratch owns reusable per-worker batch slabs across
// multiple L1 part emissions, avoiding repeated multi-hundred-MiB allocations
// for large parts that exceed the global sync.Pool size tiers.
type compactBucketBatchScratch struct {
	primaryIDs    []int64
	int64Slab     []int64
	boolSlab      []bool
	i8Cols        [][]int8
	u8Cols        [][]uint8
	i16Cols       [][]int16
	u16Cols       [][]uint16
	i32Cols       [][]int32
	u32Cols       [][]uint32
	u64Cols       [][]uint64
	f32Cols       [][]float32
	f64Cols       [][]float64
	strColScratch []compactBucketStrDictBuildScratch
}

func (s *compactBucketBatchScratch) ensurePrimaryIDs(n int) []int64 {
	if cap(s.primaryIDs) < n {
		oldLen := len(s.primaryIDs)
		next := make([]int64, n)
		copy(next, s.primaryIDs)
		for i := oldLen; i < n; i++ {
			next[i] = int64(i)
		}
		s.primaryIDs = next
		return next
	}
	oldLen := len(s.primaryIDs)
	if oldLen < n {
		s.primaryIDs = s.primaryIDs[:n]
		for i := oldLen; i < n; i++ {
			s.primaryIDs[i] = int64(i)
		}
	}
	return s.primaryIDs[:n:n]
}

func (s *compactBucketBatchScratch) ensureInt64Slab(n int) []int64 {
	if n <= 0 {
		return nil
	}
	if cap(s.int64Slab) < n {
		s.int64Slab = make([]int64, n)
	} else {
		s.int64Slab = s.int64Slab[:n]
	}
	return s.int64Slab
}

func (s *compactBucketBatchScratch) ensureBoolSlab(n int) []bool {
	if n <= 0 {
		return nil
	}
	if cap(s.boolSlab) < n {
		s.boolSlab = make([]bool, n)
	} else {
		s.boolSlab = s.boolSlab[:n]
		clear(s.boolSlab)
	}
	return s.boolSlab
}

// trimOversized releases high-water string-dictionary scratch slabs whose
// combined retained byte capacity exceeds compactBucketStrScratchMaxRetainBytes
// so wide string columns and large-bucket dictionary remap tables do not stay
// pinned on the heap across buckets and workers.
func (s *compactBucketBatchScratch) trimOversized() {
	if s == nil {
		return
	}
	for i := range s.strColScratch {
		sc := &s.strColScratch[i]
		retainedBytes := cap(sc.packedBytes) +
			cap(sc.packedLens)*4 +
			cap(sc.sortEntries)*16 +
			cap(sc.usedCodes)*4 +
			cap(sc.bucketToFinal)*8 +
			cap(sc.used)
		if retainedBytes > compactBucketStrScratchMaxRetainBytes {
			sc.packedBytes = nil
			sc.packedLens = nil
			sc.sortEntries = nil
			sc.usedCodes = nil
			sc.bucketToFinal = nil
			sc.used = nil
		}
	}
}

func ensureScratchSlice[T any](cols *[][]T, idx, n int) []T {
	if len(*cols) <= idx {
		grown := make([][]T, idx+1)
		copy(grown, *cols)
		*cols = grown
	}
	buf := (*cols)[idx]
	if cap(buf) < n {
		buf = make([]T, n)
	} else {
		buf = buf[:n]
	}
	(*cols)[idx] = buf
	return buf
}

func prepareTypedColumnPartBatchFromCompactBucketView(
	adapterOpts typedColumnAdapterOptions,
	view *compactBucketRowView,
	colFillMaxWorkers int,
) (*typedColumnAdapterPreparedBatch, bool, error) {
	return prepareTypedColumnPartBatchFromCompactBucketViewWithScratch(adapterOpts, view, colFillMaxWorkers, nil)
}

func prepareTypedColumnPartBatchFromCompactBucketViewWithScratch(
	adapterOpts typedColumnAdapterOptions,
	view *compactBucketRowView,
	colFillMaxWorkers int,
	batchScratch *compactBucketBatchScratch,
) (*typedColumnAdapterPreparedBatch, bool, error) {
	if adapterOpts.PartID == 0 {
		adapterOpts.PartID = 1
	}

	var metrics typedColumnAdapterBuildMetrics
	columns, err := typedColumnAdapterColumnsForFieldsWithOptions(adapterOpts.Fields, adapterOpts)
	if err != nil {
		return nil, false, err
	}
	for i := range columns {
		if !compactBucketTypedColumnSupportedFast(columns[i]) {
			return nil, false, nil
		}
	}
	valueIndexes := make([]int, len(columns))
	for i, column := range columns {
		idx, err := view.ValueIndex(column)
		if err != nil {
			return nil, false, err
		}
		valueIndexes[i] = idx
	}

	rowCount := view.Len()
	order := view.order
	bucket := view.bucket
	batchAllocStart := time.Now()

	borrowed := make([]bool, len(columns))
	int64Cols := 0
	if batchScratch == nil {
		int64Cols = 1 // primaryIDs
	}
	if adapterOpts.IncludeRetainedLocator {
		int64Cols++
	}
	nullableBoolCols := 0
	for i, column := range columns {
		col := &bucket.cols[valueIndexes[i]]
		canBorrow := order == nil && rowCount > 0 && col.flags == nil
		switch string(column.Definition.Type) {
		case "float32":
			if canBorrow && col.spec.ValueType == ColumnStoreValueFloat32 {
				if _, err := encodeTypedColumnAdapterNativeFloat32Value(column, col.valueAt(0)); err != nil {
					return nil, false, fmt.Errorf("collections: typed-column adapter row 0 field %q: %w", column.Field.Path, err)
				}
				borrowed[i] = true
			}
		case "float64":
			if canBorrow && col.spec.ValueType == ColumnStoreValueDouble {
				if _, err := encodeTypedColumnAdapterNativeFloat64Value(column, col.valueAt(0)); err != nil {
					return nil, false, fmt.Errorf("collections: typed-column adapter row 0 field %q: %w", column.Field.Path, err)
				}
				borrowed[i] = true
			}
		case "int8":
			if canBorrow && col.spec.ValueType == ColumnStoreValueInt8 {
				borrowed[i] = true
			}
		case "uint8":
			if canBorrow && col.spec.ValueType == ColumnStoreValueUint8 {
				borrowed[i] = true
			}
		case "int16":
			if canBorrow && col.spec.ValueType == ColumnStoreValueInt16 {
				borrowed[i] = true
			}
		case "uint16":
			if canBorrow && col.spec.ValueType == ColumnStoreValueUint16 {
				borrowed[i] = true
			}
		case "int32":
			if canBorrow && col.spec.ValueType == ColumnStoreValueInt32 {
				borrowed[i] = true
			}
		case "uint32":
			if canBorrow && col.spec.ValueType == ColumnStoreValueUint32 {
				borrowed[i] = true
			}
		case "uint64":
			if canBorrow && col.spec.ValueType == ColumnStoreValueUint64 {
				borrowed[i] = true
			}
		default:
			if canBorrow && col.spec.ValueType == ColumnStoreValueInt64 && column.Field.ValueType == ColumnStoreValueInt64 {
				borrowed[i] = true
			} else {
				int64Cols++
			}
			if column.Field.Nullable {
				nullableBoolCols += 2
			}
		}
	}

	var int64Slab []int64
	var int64Holder *typedColumnInt64SlabHolder
	var boolSlab []bool
	var boolHolder *typedColumnBoolSlabHolder
	if batchScratch != nil {
		int64Slab = batchScratch.ensureInt64Slab(int64Cols * rowCount)
		boolSlab = batchScratch.ensureBoolSlab(nullableBoolCols * rowCount)
		if len(batchScratch.strColScratch) < len(columns) {
			grown := make([]compactBucketStrDictBuildScratch, len(columns))
			copy(grown, batchScratch.strColScratch)
			batchScratch.strColScratch = grown
		}
	} else {
		int64Slab, int64Holder = acquireTypedColumnBatchInt64Slab(int64Cols * rowCount)
		boolSlab, boolHolder = acquireTypedColumnBatchBoolSlab(nullableBoolCols * rowCount)
	}
	slabsOwned := false
	defer func() {
		if !slabsOwned {
			releaseTypedColumnBatchInt64Slab(int64Holder)
			releaseTypedColumnBatchBoolSlab(boolHolder)
		}
	}()
	nullableCount := nullableBoolCols / 2
	var prepared typedColumnAdapterPreparedBatch
	batch := &prepared.Batch
	batch.Rows = rowCount
	batch.Columns = make(map[string][]int64, len(columns)+2)
	batch.Nulls = make(map[string][]bool, nullableCount)
	batch.Defaults = make(map[string][]bool, nullableCount)

	int64Off := 0
	boolOff := 0
	nextInt64Slice := func() []int64 {
		if rowCount == 0 {
			return []int64{}
		}
		s := int64Slab[int64Off : int64Off+rowCount : int64Off+rowCount]
		int64Off += rowCount
		return s
	}
	nextBoolSlice := func() []bool {
		if rowCount == 0 {
			return []bool{}
		}
		s := boolSlab[boolOff : boolOff+rowCount : boolOff+rowCount]
		boolOff += rowCount
		return s
	}
	if batchScratch != nil {
		if rowCount == 0 {
			batch.Columns[typedColumnAdapterPrimaryIDColumn] = []int64{}
		} else {
			batch.Columns[typedColumnAdapterPrimaryIDColumn] = batchScratch.ensurePrimaryIDs(rowCount)
		}
	} else {
		primaryIDs := nextInt64Slice()
		batch.Columns[typedColumnAdapterPrimaryIDColumn] = primaryIDs
		for i := 0; i < rowCount; i++ {
			primaryIDs[i] = int64(i)
		}
	}
	if adapterOpts.IncludeRetainedLocator {
		retainedLocatorsCol := nextInt64Slice()
		batch.Columns[typedColumnAdapterRetainedLocatorColumn] = retainedLocatorsCol
		if rowCount > 0 {
			if view.implicitEmptyRetainedLocator && len(bucket.retainedLocators) == 0 {
				for i := 0; i < rowCount; i++ {
					retainedLocatorsCol[i] = int64(semanticStreamPackedLocatorEmptyObject)
				}
			} else {
				if len(bucket.retainedLocators) != bucket.rows {
					return nil, false, fmt.Errorf("collections: global sort-merge bucket retained_locator len=%d want %d", len(bucket.retainedLocators), bucket.rows)
				}
				srcLocs := bucket.retainedLocators
				if order == nil {
					for i := 0; i < rowCount; i++ {
						loc := srcLocs[i]
						if _, _, locErr := unpackSemanticStreamV2Locator(loc); locErr != nil {
							return nil, false, fmt.Errorf("collections: global sort-merge row %d retained locator: %w", i, locErr)
						}
						retainedLocatorsCol[i] = int64(loc)
					}
				} else {
					for i, r := range order {
						loc := srcLocs[r]
						if _, _, locErr := unpackSemanticStreamV2Locator(loc); locErr != nil {
							return nil, false, fmt.Errorf("collections: global sort-merge row %d retained locator: %w", i, locErr)
						}
						retainedLocatorsCol[i] = int64(loc)
					}
				}
			}
		}
	}

	var i8Slot, u8Slot, i16Slot, u16Slot, i32Slot, u32Slot, u64Slot, f32Slot, f64Slot int
	for i, column := range columns {
		col := &bucket.cols[valueIndexes[i]]
		colName := column.Definition.Name
		switch string(column.Definition.Type) {
		case "float32":
			if batch.Float32Columns == nil {
				batch.Float32Columns = make(map[string][]float32)
			}
			if borrowed[i] {
				batch.Float32Columns[colName] = col.f32[:rowCount:rowCount]
			} else if batchScratch != nil {
				batch.Float32Columns[colName] = ensureScratchSlice(&batchScratch.f32Cols, f32Slot, rowCount)
				f32Slot++
			} else {
				batch.Float32Columns[colName] = make([]float32, rowCount)
			}
		case "float64":
			if batch.Float64Columns == nil {
				batch.Float64Columns = make(map[string][]float64)
			}
			if borrowed[i] {
				batch.Float64Columns[colName] = col.f64[:rowCount:rowCount]
			} else if batchScratch != nil {
				batch.Float64Columns[colName] = ensureScratchSlice(&batchScratch.f64Cols, f64Slot, rowCount)
				f64Slot++
			} else {
				batch.Float64Columns[colName] = make([]float64, rowCount)
			}
		case "int8":
			if batch.Int8Columns == nil {
				batch.Int8Columns = make(map[string][]int8)
			}
			if borrowed[i] {
				batch.Int8Columns[colName] = col.i8[:rowCount:rowCount]
			} else if batchScratch != nil {
				batch.Int8Columns[colName] = ensureScratchSlice(&batchScratch.i8Cols, i8Slot, rowCount)
				i8Slot++
			} else {
				batch.Int8Columns[colName] = make([]int8, rowCount)
			}
		case "uint8":
			if batch.Uint8Columns == nil {
				batch.Uint8Columns = make(map[string][]uint8)
			}
			if borrowed[i] {
				batch.Uint8Columns[colName] = col.u8[:rowCount:rowCount]
			} else if batchScratch != nil {
				batch.Uint8Columns[colName] = ensureScratchSlice(&batchScratch.u8Cols, u8Slot, rowCount)
				u8Slot++
			} else {
				batch.Uint8Columns[colName] = make([]uint8, rowCount)
			}
		case "int16":
			if batch.Int16Columns == nil {
				batch.Int16Columns = make(map[string][]int16)
			}
			if borrowed[i] {
				batch.Int16Columns[colName] = col.i16[:rowCount:rowCount]
			} else if batchScratch != nil {
				batch.Int16Columns[colName] = ensureScratchSlice(&batchScratch.i16Cols, i16Slot, rowCount)
				i16Slot++
			} else {
				batch.Int16Columns[colName] = make([]int16, rowCount)
			}
		case "uint16":
			if batch.Uint16Columns == nil {
				batch.Uint16Columns = make(map[string][]uint16)
			}
			if borrowed[i] {
				batch.Uint16Columns[colName] = col.u16[:rowCount:rowCount]
			} else if batchScratch != nil {
				batch.Uint16Columns[colName] = ensureScratchSlice(&batchScratch.u16Cols, u16Slot, rowCount)
				u16Slot++
			} else {
				batch.Uint16Columns[colName] = make([]uint16, rowCount)
			}
		case "int32":
			if batch.Int32Columns == nil {
				batch.Int32Columns = make(map[string][]int32)
			}
			if borrowed[i] {
				batch.Int32Columns[colName] = col.i32[:rowCount:rowCount]
			} else if batchScratch != nil {
				batch.Int32Columns[colName] = ensureScratchSlice(&batchScratch.i32Cols, i32Slot, rowCount)
				i32Slot++
			} else {
				batch.Int32Columns[colName] = make([]int32, rowCount)
			}
		case "uint32":
			if batch.Uint32Columns == nil {
				batch.Uint32Columns = make(map[string][]uint32)
			}
			if borrowed[i] {
				batch.Uint32Columns[colName] = col.u32[:rowCount:rowCount]
			} else if batchScratch != nil {
				batch.Uint32Columns[colName] = ensureScratchSlice(&batchScratch.u32Cols, u32Slot, rowCount)
				u32Slot++
			} else {
				batch.Uint32Columns[colName] = make([]uint32, rowCount)
			}
		case "uint64":
			if batch.Uint64Columns == nil {
				batch.Uint64Columns = make(map[string][]uint64)
			}
			if borrowed[i] {
				batch.Uint64Columns[colName] = col.u64[:rowCount:rowCount]
			} else if batchScratch != nil {
				batch.Uint64Columns[colName] = ensureScratchSlice(&batchScratch.u64Cols, u64Slot, rowCount)
				u64Slot++
			} else {
				batch.Uint64Columns[colName] = make([]uint64, rowCount)
			}
		default:
			if borrowed[i] {
				batch.Columns[colName] = col.i64[:rowCount:rowCount]
			} else {
				batch.Columns[colName] = nextInt64Slice()
			}
			if column.Field.Nullable {
				batch.Nulls[colName] = nextBoolSlice()
				batch.Defaults[colName] = nextBoolSlice()
			}
		}
	}
	metrics.BatchAllocation += time.Since(batchAllocStart)

	batchFillStart := time.Now()

	fillOneColumn := func(columnIdx int) error {
		if borrowed[columnIdx] {
			return nil
		}
		column := columns[columnIdx]
		col := &bucket.cols[valueIndexes[columnIdx]]
		colName := column.Definition.Name
		srcFlags := col.flags

		switch string(column.Definition.Type) {
		case "float32":
			dst := batch.Float32Columns[colName]
			if rowCount == 0 {
				return nil
			}
			if col.spec.ValueType == ColumnStoreValueFloat32 && srcFlags == nil {
				firstRow := 0
				if order != nil {
					firstRow = int(order[0])
				}
				if _, err := encodeTypedColumnAdapterNativeFloat32Value(column, col.valueAt(firstRow)); err != nil {
					return fmt.Errorf("collections: typed-column adapter row 0 field %q: %w", column.Field.Path, err)
				}
				src := col.f32
				if order == nil {
					copy(dst, src[:rowCount])
				} else {
					for i, r := range order {
						dst[i] = src[r]
					}
				}
				return nil
			}
			for i := 0; i < rowCount; i++ {
				r := i
				if order != nil {
					r = int(order[i])
				}
				encoded, err := encodeTypedColumnAdapterNativeFloat32Value(column, col.valueAt(r))
				if err != nil {
					return fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
				}
				dst[i] = encoded
			}
		case "float64":
			dst := batch.Float64Columns[colName]
			if rowCount == 0 {
				return nil
			}
			if col.spec.ValueType == ColumnStoreValueDouble && srcFlags == nil {
				firstRow := 0
				if order != nil {
					firstRow = int(order[0])
				}
				if _, err := encodeTypedColumnAdapterNativeFloat64Value(column, col.valueAt(firstRow)); err != nil {
					return fmt.Errorf("collections: typed-column adapter row 0 field %q: %w", column.Field.Path, err)
				}
				src := col.f64
				if order == nil {
					copy(dst, src[:rowCount])
				} else {
					for i, r := range order {
						dst[i] = src[r]
					}
				}
				return nil
			}
			for i := 0; i < rowCount; i++ {
				r := i
				if order != nil {
					r = int(order[i])
				}
				encoded, err := encodeTypedColumnAdapterNativeFloat64Value(column, col.valueAt(r))
				if err != nil {
					return fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
				}
				dst[i] = encoded
			}
		case "int8":
			if col.spec.ValueType == ColumnStoreValueInt8 && srcFlags == nil {
				dst := batch.Int8Columns[colName]
				src := col.i8
				if order == nil {
					copy(dst, src[:rowCount])
				} else {
					for i, r := range order {
						dst[i] = src[r]
					}
				}
				return nil
			}
			for i := 0; i < rowCount; i++ {
				r := i
				if order != nil {
					r = int(order[i])
				}
				if err := encodeTypedColumnAdapterPrimitiveScalarValue(batch, i, column, col.valueAt(r)); err != nil {
					return fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
				}
			}
		case "int16":
			if col.spec.ValueType == ColumnStoreValueInt16 && srcFlags == nil {
				dst := batch.Int16Columns[colName]
				src := col.i16
				if order == nil {
					copy(dst, src[:rowCount])
				} else {
					for i, r := range order {
						dst[i] = src[r]
					}
				}
				return nil
			}
			for i := 0; i < rowCount; i++ {
				r := i
				if order != nil {
					r = int(order[i])
				}
				if err := encodeTypedColumnAdapterPrimitiveScalarValue(batch, i, column, col.valueAt(r)); err != nil {
					return fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
				}
			}
		case "int32":
			if col.spec.ValueType == ColumnStoreValueInt32 && srcFlags == nil {
				dst := batch.Int32Columns[colName]
				src := col.i32
				if order == nil {
					copy(dst, src[:rowCount])
				} else {
					for i, r := range order {
						dst[i] = src[r]
					}
				}
				return nil
			}
			for i := 0; i < rowCount; i++ {
				r := i
				if order != nil {
					r = int(order[i])
				}
				if err := encodeTypedColumnAdapterPrimitiveScalarValue(batch, i, column, col.valueAt(r)); err != nil {
					return fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
				}
			}
		case "uint8":
			if col.spec.ValueType == ColumnStoreValueUint8 && srcFlags == nil {
				dst := batch.Uint8Columns[colName]
				src := col.u8
				if order == nil {
					copy(dst, src[:rowCount])
				} else {
					for i, r := range order {
						dst[i] = src[r]
					}
				}
				return nil
			}
			for i := 0; i < rowCount; i++ {
				r := i
				if order != nil {
					r = int(order[i])
				}
				if err := encodeTypedColumnAdapterPrimitiveScalarValue(batch, i, column, col.valueAt(r)); err != nil {
					return fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
				}
			}
		case "uint16":
			if col.spec.ValueType == ColumnStoreValueUint16 && srcFlags == nil {
				dst := batch.Uint16Columns[colName]
				src := col.u16
				if order == nil {
					copy(dst, src[:rowCount])
				} else {
					for i, r := range order {
						dst[i] = src[r]
					}
				}
				return nil
			}
			for i := 0; i < rowCount; i++ {
				r := i
				if order != nil {
					r = int(order[i])
				}
				if err := encodeTypedColumnAdapterPrimitiveScalarValue(batch, i, column, col.valueAt(r)); err != nil {
					return fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
				}
			}
		case "uint32":
			if col.spec.ValueType == ColumnStoreValueUint32 && srcFlags == nil {
				dst := batch.Uint32Columns[colName]
				src := col.u32
				if order == nil {
					copy(dst, src[:rowCount])
				} else {
					for i, r := range order {
						dst[i] = src[r]
					}
				}
				return nil
			}
			for i := 0; i < rowCount; i++ {
				r := i
				if order != nil {
					r = int(order[i])
				}
				if err := encodeTypedColumnAdapterPrimitiveScalarValue(batch, i, column, col.valueAt(r)); err != nil {
					return fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
				}
			}
		case "uint64":
			if col.spec.ValueType == ColumnStoreValueUint64 && srcFlags == nil {
				dst := batch.Uint64Columns[colName]
				src := col.u64
				if order == nil {
					copy(dst, src[:rowCount])
				} else {
					for i, r := range order {
						dst[i] = src[r]
					}
				}
				return nil
			}
			for i := 0; i < rowCount; i++ {
				r := i
				if order != nil {
					r = int(order[i])
				}
				if err := encodeTypedColumnAdapterPrimitiveScalarValue(batch, i, column, col.valueAt(r)); err != nil {
					return fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
				}
			}
		default:
			dst := batch.Columns[colName]
			if typedColumnAdapterFusedStringDictionaryColumn(column) && col.spec.ValueType == ColumnStoreValueString {
				srcCodes := col.codes
				dictCount := col.strDict.count()
				if !column.Field.Nullable && srcFlags != nil {
					for i := 0; i < rowCount; i++ {
						r := i
						if order != nil {
							r = int(order[i])
						}
						if srcFlags[r] != compactFlagPresent {
							return fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, validateTypedColumnAdapterDeclaredValue(column, col.valueAt(r)))
						}
					}
				}
				var sc *compactBucketStrDictBuildScratch
				if batchScratch != nil {
					sc = &batchScratch.strColScratch[columnIdx]
				}
				var usedCodes []uint32
				if sc != nil {
					usedCodes = sc.usedCodes[:0]
					if cap(usedCodes) < dictCount {
						usedCodes = make([]uint32, 0, dictCount)
					}
				} else {
					usedCodes = make([]uint32, 0, dictCount)
				}
				if order == nil && srcFlags == nil && !col.dictDirty && rowCount > 0 {
					// Entire bucket emitted with no nulls: every code interned
					// in col.strDict was referenced by at least one row.
					usedCodes = usedCodes[:dictCount]
					for code := 0; code < dictCount; code++ {
						usedCodes[code] = uint32(code)
					}
				} else {
					var used []bool
					if sc != nil {
						if cap(sc.used) < dictCount {
							sc.used = make([]bool, dictCount)
						} else {
							sc.used = sc.used[:dictCount]
							clear(sc.used)
						}
						used = sc.used
					} else {
						used = make([]bool, dictCount)
					}
					if srcFlags == nil {
						if order == nil {
							for i := 0; i < rowCount; i++ {
								used[srcCodes[i]] = true
							}
						} else {
							for _, r := range order {
								used[srcCodes[r]] = true
							}
						}
					} else if order == nil {
						for i := 0; i < rowCount; i++ {
							if srcFlags[i] == compactFlagPresent {
								used[srcCodes[i]] = true
							}
						}
					} else {
						for _, r := range order {
							if srcFlags[r] == compactFlagPresent {
								used[srcCodes[r]] = true
							}
						}
					}
					for code, ok := range used {
						if ok {
							usedCodes = append(usedCodes, uint32(code))
						}
					}
				}
				if sc != nil {
					sc.usedCodes = usedCodes
				}
				arena := col.strDict.arena
				offsets := col.strDict.offsets
				var sortEntriesPtr *[]compactDictSortEntry
				if sc != nil {
					sortEntriesPtr = &sc.sortEntries
				}
				sortCompactDictCodes(usedCodes, arena, offsets, sortEntriesPtr)

				// Pack all used strings into one contiguous immutable string so Go
				// allocates 1 heap object per column dictionary instead of one per string.
				var totalBytes int
				for _, bc := range usedCodes {
					totalBytes += int(offsets[bc+1] - offsets[bc])
				}
				var packedBytes []byte
				if sc != nil {
					if cap(sc.packedBytes) < totalBytes {
						sc.packedBytes = make([]byte, totalBytes)
					} else {
						sc.packedBytes = sc.packedBytes[:totalBytes]
					}
					packedBytes = sc.packedBytes
				} else {
					packedBytes = make([]byte, totalBytes)
				}
				var packedLens []uint32
				if sc != nil {
					if cap(sc.packedLens) < len(usedCodes) {
						sc.packedLens = make([]uint32, len(usedCodes))
					} else {
						sc.packedLens = sc.packedLens[:len(usedCodes)]
					}
					packedLens = sc.packedLens
				} else {
					packedLens = make([]uint32, len(usedCodes))
				}
				var bucketToFinal []int64
				if sc != nil {
					if cap(sc.bucketToFinal) < dictCount {
						sc.bucketToFinal = make([]int64, dictCount)
					} else {
						sc.bucketToFinal = sc.bucketToFinal[:dictCount]
					}
					bucketToFinal = sc.bucketToFinal
				} else {
					bucketToFinal = make([]int64, dictCount)
				}
				packPos := 0
				for finalCode, bucketCode := range usedCodes {
					sb := arena[offsets[bucketCode]:offsets[bucketCode+1]]
					copy(packedBytes[packPos:], sb)
					packPos += len(sb)
					packedLens[finalCode] = uint32(len(sb))
					bucketToFinal[bucketCode] = int64(finalCode)
				}
				arenaStr := string(packedBytes)
				mode := typedColumnAdapterBuildDictionaryModeForColumn(adapterOpts, colName)
				needValuesByCode := mode.ValuesByCode || mode.Reverse
				var sortedValues []string
				if needValuesByCode {
					sortedValues = make([]string, len(usedCodes))
				}
				dict := make(map[string]int64, len(usedCodes))
				strPos := 0
				for finalCode, ln := range packedLens {
					s := arenaStr[strPos : strPos+int(ln)]
					strPos += int(ln)
					dict[s] = int64(finalCode)
					if needValuesByCode {
						sortedValues[finalCode] = s
					}
				}
				if column.Field.Nullable {
					nulls := batch.Nulls[colName]
					defaults := batch.Defaults[colName]
					if srcFlags == nil {
						if order == nil {
							for i := 0; i < rowCount; i++ {
								dst[i] = bucketToFinal[srcCodes[i]]
							}
						} else {
							for i, r := range order {
								dst[i] = bucketToFinal[srcCodes[r]]
							}
						}
					} else if order == nil {
						for i := 0; i < rowCount; i++ {
							switch srcFlags[i] {
							case compactFlagMissing:
								dst[i] = 0
								defaults[i] = true
							case compactFlagNull:
								dst[i] = 0
								nulls[i] = true
							default:
								dst[i] = bucketToFinal[srcCodes[i]]
							}
						}
					} else {
						for i, r := range order {
							switch srcFlags[r] {
							case compactFlagMissing:
								dst[i] = 0
								defaults[i] = true
							case compactFlagNull:
								dst[i] = 0
								nulls[i] = true
							default:
								dst[i] = bucketToFinal[srcCodes[r]]
							}
						}
					}
				} else {
					if order == nil {
						for i := 0; i < rowCount; i++ {
							dst[i] = bucketToFinal[srcCodes[i]]
						}
					} else {
						for i, r := range order {
							dst[i] = bucketToFinal[srcCodes[r]]
						}
					}
				}
				columns[columnIdx].Dictionary = dict
				if mode.Reverse {
					reverse := make(map[int64]string, len(sortedValues))
					for code, val := range sortedValues {
						reverse[int64(code)] = val
					}
					columns[columnIdx].ReverseDictionary = reverse
				}
				if mode.ValuesByCode {
					columns[columnIdx].DictionaryValuesByCode = sortedValues
				}
				columns[columnIdx].Definition.Cardinality = uint32(len(dict))
				return nil
			}

			if col.spec.ValueType == ColumnStoreValueInt64 && column.Field.ValueType == ColumnStoreValueInt64 {
				src := col.i64
				if column.Field.Nullable {
					nulls := batch.Nulls[colName]
					defaults := batch.Defaults[colName]
					if srcFlags == nil {
						if order == nil {
							copy(dst, src[:rowCount])
						} else {
							for i, r := range order {
								dst[i] = src[r]
							}
						}
					} else if order == nil {
						for i := 0; i < rowCount; i++ {
							switch srcFlags[i] {
							case compactFlagMissing:
								dst[i] = 0
								defaults[i] = true
							case compactFlagNull:
								dst[i] = 0
								nulls[i] = true
							default:
								dst[i] = src[i]
							}
						}
					} else {
						for i, r := range order {
							switch srcFlags[r] {
							case compactFlagMissing:
								dst[i] = 0
								defaults[i] = true
							case compactFlagNull:
								dst[i] = 0
								nulls[i] = true
							default:
								dst[i] = src[r]
							}
						}
					}
					return nil
				}
				if srcFlags == nil {
					if order == nil {
						copy(dst, src[:rowCount])
					} else {
						for i, r := range order {
							dst[i] = src[r]
						}
					}
					return nil
				}
			}

			if col.spec.ValueType == ColumnStoreValueBool && column.Field.ValueType == ColumnStoreValueBool {
				src := col.bools
				if column.Field.Nullable {
					nulls := batch.Nulls[colName]
					defaults := batch.Defaults[colName]
					if srcFlags == nil {
						if order == nil {
							for i := 0; i < rowCount; i++ {
								if src[i] {
									dst[i] = 1
								} else {
									dst[i] = 0
								}
							}
						} else {
							for i, r := range order {
								if src[r] {
									dst[i] = 1
								} else {
									dst[i] = 0
								}
							}
						}
					} else if order == nil {
						for i := 0; i < rowCount; i++ {
							switch srcFlags[i] {
							case compactFlagMissing:
								dst[i] = 0
								defaults[i] = true
							case compactFlagNull:
								dst[i] = 0
								nulls[i] = true
							default:
								if src[i] {
									dst[i] = 1
								} else {
									dst[i] = 0
								}
							}
						}
					} else {
						for i, r := range order {
							switch srcFlags[r] {
							case compactFlagMissing:
								dst[i] = 0
								defaults[i] = true
							case compactFlagNull:
								dst[i] = 0
								nulls[i] = true
							default:
								if src[r] {
									dst[i] = 1
								} else {
									dst[i] = 0
								}
							}
						}
					}
					return nil
				}
				if srcFlags == nil {
					if order == nil {
						for i := 0; i < rowCount; i++ {
							if src[i] {
								dst[i] = 1
							} else {
								dst[i] = 0
							}
						}
					} else {
						for i, r := range order {
							if src[r] {
								dst[i] = 1
							} else {
								dst[i] = 0
							}
						}
					}
					return nil
				}
			}

			if col.spec.ValueType == ColumnStoreValueDouble && column.Field.ValueType == ColumnStoreValueDouble {
				src := col.f64
				if column.Field.Nullable {
					nulls := batch.Nulls[colName]
					defaults := batch.Defaults[colName]
					if srcFlags == nil {
						if order == nil {
							for i := 0; i < rowCount; i++ {
								dst[i] = int64(math.Float64bits(src[i]))
							}
						} else {
							for i, r := range order {
								dst[i] = int64(math.Float64bits(src[r]))
							}
						}
					} else if order == nil {
						for i := 0; i < rowCount; i++ {
							switch srcFlags[i] {
							case compactFlagMissing:
								dst[i] = 0
								defaults[i] = true
							case compactFlagNull:
								dst[i] = 0
								nulls[i] = true
							default:
								dst[i] = int64(math.Float64bits(src[i]))
							}
						}
					} else {
						for i, r := range order {
							switch srcFlags[r] {
							case compactFlagMissing:
								dst[i] = 0
								defaults[i] = true
							case compactFlagNull:
								dst[i] = 0
								nulls[i] = true
							default:
								dst[i] = int64(math.Float64bits(src[r]))
							}
						}
					}
					return nil
				}
				if srcFlags == nil {
					if order == nil {
						for i := 0; i < rowCount; i++ {
							dst[i] = int64(math.Float64bits(src[i]))
						}
					} else {
						for i, r := range order {
							dst[i] = int64(math.Float64bits(src[r]))
						}
					}
					return nil
				}
			}

			if col.spec.ValueType == ColumnStoreValueFloat32 && column.Field.ValueType == ColumnStoreValueFloat32 {
				src := col.f32
				if column.Field.Nullable {
					nulls := batch.Nulls[colName]
					defaults := batch.Defaults[colName]
					if srcFlags == nil {
						if order == nil {
							for i := 0; i < rowCount; i++ {
								dst[i] = int64(math.Float32bits(src[i]))
							}
						} else {
							for i, r := range order {
								dst[i] = int64(math.Float32bits(src[r]))
							}
						}
					} else if order == nil {
						for i := 0; i < rowCount; i++ {
							switch srcFlags[i] {
							case compactFlagMissing:
								dst[i] = 0
								defaults[i] = true
							case compactFlagNull:
								dst[i] = 0
								nulls[i] = true
							default:
								dst[i] = int64(math.Float32bits(src[i]))
							}
						}
					} else {
						for i, r := range order {
							switch srcFlags[r] {
							case compactFlagMissing:
								dst[i] = 0
								defaults[i] = true
							case compactFlagNull:
								dst[i] = 0
								nulls[i] = true
							default:
								dst[i] = int64(math.Float32bits(src[r]))
							}
						}
					}
					return nil
				}
				if srcFlags == nil {
					if order == nil {
						for i := 0; i < rowCount; i++ {
							dst[i] = int64(math.Float32bits(src[i]))
						}
					} else {
						for i, r := range order {
							dst[i] = int64(math.Float32bits(src[r]))
						}
					}
					return nil
				}
			}

			// Fallback for any remaining scalar column types or non-nullable null error paths.
			if column.Field.Nullable {
				nulls := batch.Nulls[colName]
				defaults := batch.Defaults[colName]
				for i := 0; i < rowCount; i++ {
					r := i
					if order != nil {
						r = int(order[i])
					}
					encoded, isNull, isDefault, err := encodeTypedColumnAdapterScalarValue(column, col.valueAt(r))
					if err != nil {
						return fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
					}
					dst[i] = encoded
					nulls[i] = isNull
					defaults[i] = isDefault
				}
			} else {
				for i := 0; i < rowCount; i++ {
					r := i
					if order != nil {
						r = int(order[i])
					}
					encoded, err := encodeTypedColumnAdapterValue(column, col.valueAt(r))
					if err != nil {
						return fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
					}
					dst[i] = encoded
				}
			}
		}
		return nil
	}

	fillWorkers := colFillMaxWorkers
	if fillWorkers <= 0 {
		fillWorkers = runtime.GOMAXPROCS(0)
	}
	if fillWorkers > len(columns) {
		fillWorkers = len(columns)
	}
	if len(columns) > 1 && rowCount >= 1024 && fillWorkers > 1 {
		errs := make([]error, len(columns))
		var nextCol atomic.Int64
		var wg sync.WaitGroup
		wg.Add(fillWorkers)
		for w := 0; w < fillWorkers; w++ {
			go func() {
				defer wg.Done()
				for {
					colIdx := int(nextCol.Add(1) - 1)
					if colIdx >= len(columns) {
						return
					}
					errs[colIdx] = fillOneColumn(colIdx)
				}
			}()
		}
		wg.Wait()
		for i := range columns {
			if errs[i] != nil {
				return nil, false, errs[i]
			}
		}
	} else {
		for columnIdx := range columns {
			if err := fillOneColumn(columnIdx); err != nil {
				return nil, false, err
			}
		}
	}
	metrics.BatchFill += time.Since(batchFillStart)

	// PartID belongs to the later ordered publication, not to this token.
	adapterOpts.PartID = 0
	slabsOwned = true
	prepared.Options = adapterOpts
	prepared.Columns = columns
	prepared.Metrics = metrics
	prepared.pooledInt64Holder = int64Holder
	prepared.pooledBoolHolder = boolHolder
	return &prepared, true, nil
}

func (c *Collection) prepareColumnStoreCompactionAssetsFromCompactBucket(
	state columnStoreCompactionState,
	cfg ColumnStoreConfig,
	allowCompactionZSTD bool,
	aggregateMetadataMaxWorkers int,
	view *compactBucketRowView,
) (ColumnPublishPreparedAssets, error) {
	return c.prepareColumnStoreCompactionAssetsFromCompactBucketWithScratch(state, cfg, allowCompactionZSTD, aggregateMetadataMaxWorkers, view, nil)
}

func (c *Collection) prepareColumnStoreCompactionAssetsFromCompactBucketWithScratch(
	state columnStoreCompactionState,
	cfg ColumnStoreConfig,
	allowCompactionZSTD bool,
	aggregateMetadataMaxWorkers int,
	view *compactBucketRowView,
	batchScratch *compactBucketBatchScratch,
) (ColumnPublishPreparedAssets, error) {
	n := view.Len()
	prepared := ColumnPublishPreparedAssets{RowCount: n}
	if n == 0 {
		return prepared, nil
	}
	if len(cfg.AggregateMetadata) > 0 || len(view.rowAssetIdx) > 0 {
		rows, slabs := view.materializeDeclaredRows()
		defer releaseColumnDeclaredValueSlabs(slabs)
		return c.prepareColumnStoreCompactionAssetsWithConfigAndWorkers(state, cfg, allowCompactionZSTD, aggregateMetadataMaxWorkers, rows)
	}
	var preparedTypedBatch *typedColumnAdapterPreparedBatch
	if columnStoreHasTypedColumnPartOwners(cfg) {
		fields := columnStoreTypedColumnPartFields(cfg)
		if len(fields) > 0 {
			sortKey, err := typedColumnPartPublicationSortKey(cfg, fields)
			if err != nil {
				return ColumnPublishPreparedAssets{}, err
			}
			adapterOpts, err := typedColumnPublicationAdapterOptionsFromConfigWithCompactionZSTDAndVectorIndexFields(cfg, typedColumnPartAssetPartID, fields, sortKey, allowCompactionZSTD, vectorIndexFieldsFromMeta(state.meta))
			if err != nil {
				return ColumnPublishPreparedAssets{}, err
			}
			adapterOpts.DictionaryModes = typedColumnPublicationDictionaryModes(fields)
			adapterOpts.BuildWorkers = aggregateMetadataMaxWorkers
			var usedFast bool
			preparedTypedBatch, usedFast, err = prepareTypedColumnPartBatchFromCompactBucketViewWithScratch(
				adapterOpts,
				view,
				aggregateMetadataMaxWorkers,
				batchScratch,
			)
			if err != nil {
				return ColumnPublishPreparedAssets{}, err
			}
			if !usedFast {
				preparedTypedBatch, err = prepareTypedColumnPartBatchFromSourceWithOptionsValidatorAndCompactionZSTDAndVectorIndexFields(
					cfg,
					typedColumnPartAssetPartID,
					view,
					nil,
					allowCompactionZSTD,
					vectorIndexFieldsFromMeta(state.meta),
				)
				if err != nil {
					return ColumnPublishPreparedAssets{}, err
				}
			}
			if preparedTypedBatch != nil {
				defer preparedTypedBatch.release()
			}
		}
	}
	generation := uint64(1)
	if cfg.ActiveManifest != nil {
		generation = cfg.ActiveManifest.Generation + 1
	}
	input := columnWritePublishInput{
		allowCompactionZSTD: allowCompactionZSTD,
		meta:                state.meta,
		operation:           ColumnPublishOperationInsert,
		rows:                n,
		preparedTypedBatch:  preparedTypedBatch,
	}
	hookInput := ColumnPublishAssetPrepareInput{
		Collection:        state.meta.Name,
		ColumnStore:       cfg,
		Operation:         ColumnPublishOperationInsert,
		AppliedCommandLSN: cfg.RecoveryAuthoritativeAppliedCommandLSN,
		CurrentManifest:   cfg.ActiveManifest,
	}
	return (columnPhysicalAssetBuildContext{
		rootDir:      c.db.ColumnAssetRootDir(),
		registry:     c.db.StableResourceIdentityPinRegistry(),
		cipher:       handleColumnAssetWriteCipher(c.db),
		cipherBound:  true,
		singleOutput: ordinaryColumnStableAuthorityEnabled(),
	}).prepareRows(prepared, input, hookInput, nil, view, view, generation, columnPhysicalRowAssetPartID+input.partIDOffset, typedColumnPartAssetPartID)
}

func globalSortMergeSortKey(cfg ColumnStoreConfig) ([]ColumnSortKey, error) {
	if len(cfg.SortKey) == 0 {
		return nil, nil
	}
	if uint64(len(cfg.SortKey)) > columnManifestSortKeyMaxColumns {
		return nil, fmt.Errorf("collections: global sort-merge sort key columns=%d exceeds cap %d", len(cfg.SortKey), columnManifestSortKeyMaxColumns)
	}
	colByName := make(map[string]ColumnStoreColumn, len(cfg.Columns))
	for _, col := range cfg.Columns {
		colByName[col.Name] = col
	}
	allTyped := true
	for _, sk := range cfg.SortKey {
		col, ok := colByName[sk.Column]
		if !ok {
			return nil, fmt.Errorf("collections: global sort-merge sort key references unknown column %q", sk.Column)
		}
		if !columnStoreValueTypeSupportsSort(col.ValueType) {
			return nil, nil
		}
		switch sk.effectiveDirection() {
		case ColumnSortAscending, ColumnSortDescending:
		default:
			return nil, fmt.Errorf("collections: global sort-merge sort key column %q direction %q is unsupported", sk.Column, sk.Direction)
		}
		if !columnStoreColumnIsTypedColumnPart(col) {
			allTyped = false
		}
	}
	if allTyped && len(cfg.SortKey) > typedColumnPartSortKeyMaxColumns {
		return nil, fmt.Errorf("collections: global sort-merge sort key columns=%d exceeds cap %d", len(cfg.SortKey), typedColumnPartSortKeyMaxColumns)
	}
	return cloneColumnSortKeys(cfg.SortKey), nil
}

var errSingleGenNotSorted = errors.New("collections: single generation not sorted")

func (c *Collection) isSingleGenerationAlreadySorted(
	ctx context.Context,
	state columnStoreCompactionState,
	view columnPhysicalScanSnapshotView,
	typedRefsByGen map[uint64]columnManifestAssetRefForScan,
	colRoutes []insertOnlyColumnRoute,
	typedFields []TypedStorageField,
	sortNames []string,
	sortFields []TypedStorageField,
	sortColIdxInAll []int,
	sortDirs []ColumnSortDirection,
	allSortColsTyped bool,
	expectedRowCols int,
	readIntegrity ColumnAssetReadIntegrity,
) (bool, error) {
	numSortCols := len(sortDirs)
	if numSortCols == 0 {
		return true, nil
	}
	if allSortColsTyped {
		var skipCols []bool
		for ci, sf := range sortFields {
			if sf.ValueType == ColumnStoreValueUint64 {
				if skipCols == nil {
					skipCols = make([]bool, numSortCols)
				}
				skipCols[ci] = true
			}
		}
		adapterOpts := typedColumnAdapterOptions{
			Fields:        typedFields,
			SchemaVersion: uint32(state.cfg.SchemaHash),
		}
		rc, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, readIntegrity)
		if err != nil {
			return false, err
		}
		rc.operationLocal = c.nativeOperationLocalReads
		rc.returnViews = true
		rc.setCipherBound(view.cipher, view.cipherBound)
		defer func() { _ = rc.close() }()

		var rawScratch []byte
		scanDst := make(map[string][]int64, numSortCols)
		scanColNames := make([]string, 0, numSortCols)
		batch := ProjectedColumnBatch{
			Columns: make([]ProjectedColumnSlice, numSortCols),
		}
		var (
			u64Cols    [][]uint64
			u64Scratch uint64SortColDecodeScratch
		)
		if skipCols != nil {
			u64Cols = make([][]uint64, numSortCols)
		}
		prevKey := make([]globalSortKeyAtom, numSortCols)
		curKey := make([]globalSortKeyAtom, numSortCols)
		hasPrev := false

		for _, ar := range view.AssetRefs {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			if ar.Reason == ColumnPublishOperationDelete {
				continue
			}
			tref, ok := typedRefsByGen[ar.Ref.Generation]
			if !ok {
				return false, fmt.Errorf("collections: global sort-merge missing typed_column_part for generation=%d", ar.Ref.Generation)
			}
			raw, err := rc.read(tref.Ref, rawScratch)
			if err != nil {
				return false, err
			}
			rawScratch = raw
			part, rowCount, _, err := typedColumnAdapterParseProjectedPartWithLocators(adapterOpts, raw, false)
			if err != nil {
				return false, err
			}
			if rowCount == 0 {
				continue
			}
			batch.Rows = rowCount
			if _, _, err := typedColumnAdapterDecodeProjectedBatchWithMaskOptionsAndSkip(
				part, sortNames, sortFields, skipCols, scanDst, &scanColNames, nil, &batch, false, false, false, false,
			); err != nil {
				return false, err
			}
			for ci := 0; ci < numSortCols; ci++ {
				if skipCols != nil && skipCols[ci] {
					u64Cols[ci], err = decodeUint64SortColFromPartInto(u64Cols[ci], part, sortNames[ci], rowCount, &u64Scratch)
					if err != nil {
						return false, err
					}
				}
			}
			for r := 0; r < rowCount; r++ {
				for ci := 0; ci < numSortCols; ci++ {
					if skipCols != nil && skipCols[ci] {
						curKey[ci] = globalSortKeyAtom{isUint64: true, u64: u64Cols[ci][r]}
						continue
					}
					atom, err := globalSortAtomFromProjectedSlice(&batch.Columns[ci], sortFields[ci].ValueType, r)
					if err != nil {
						return false, err
					}
					curKey[ci] = atom
				}
				if hasPrev && compareGlobalSortKey(prevKey, curKey, sortDirs) > 0 {
					return false, nil
				}
				copy(prevKey, curKey)
				hasPrev = true
			}
		}
		return true, nil
	}

	readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, readIntegrity)
	if err != nil {
		return false, err
	}
	readCache.operationLocal = c.nativeOperationLocalReads
	readCache.returnViews = true
	readCache.setCipherBound(view.cipher, view.cipherBound)
	defer func() { _ = readCache.close() }()

	typedReadCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, readIntegrity)
	if err != nil {
		return false, err
	}
	typedReadCache.operationLocal = c.nativeOperationLocalReads
	typedReadCache.returnViews = true
	typedReadCache.setCipherBound(view.cipher, view.cipherBound)
	defer func() { _ = typedReadCache.close() }()

	typedCache := typedColumnPartReconstructionCache{
		ReadCache:  &typedReadCache,
		Refs:       typedRefsByGen,
		RefsLoaded: true,
	}
	typedDictModes := typedColumnValuesByCodeDictionaryModes(typedFields)
	var partBuf globalSortTypedPartBuffer
	defer partBuf.resetRefs()

	prevKey := make([]globalSortKeyAtom, numSortCols)
	curKey := make([]globalSortKeyAtom, numSortCols)
	hasPrev := false

	for idx, ar := range view.AssetRefs {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if ar.Reason == ColumnPublishOperationDelete {
			continue
		}
		partLoaded := false
		physRow := 0
		subView := view
		subView.AssetRefs = view.AssetRefs[idx : idx+1]
		if tref, ok := typedRefsByGen[ar.Ref.Generation]; ok {
			subView.TypedColumnPartRefs = []columnManifestAssetRefForScan{tref}
		} else {
			subView.TypedColumnPartRefs = nil
		}
		_, err := c.scanColumnPhysicalRowsInSnapshotView(subView, columnPhysicalScanRequest{
			ReadIntegrity: readIntegrity,
			ReadCache:     &readCache,
			ShouldCancel:  func() bool { return ctx.Err() != nil },
			Visitor: func(row columnPhysicalScanRowView) error {
				if len(row.Values) != expectedRowCols {
					return fmt.Errorf("collections: global sort-merge row values=%d want %d", len(row.Values), expectedRowCols)
				}
				partRow := physRow
				if len(typedFields) > 0 {
					if !partLoaded {
						if lErr := c.loadInsertOnlyPointerFreePart(state, ar.Ref.Generation, typedFields, typedDictModes, &typedCache, &partBuf); lErr != nil {
							return lErr
						}
						partLoaded = true
					}
					if physRow >= partBuf.rows {
						return fmt.Errorf("collections: global sort-merge row_count=%d >= typed_column_part rows=%d", physRow, partBuf.rows)
					}
					if partBuf.hasRowByPrimaryID {
						var rErr error
						partRow, rErr = partBuf.resolveRow(physRow)
						if rErr != nil {
							return rErr
						}
					}
				}
				physRow++
				for si, allIdx := range sortColIdxInAll {
					route := colRoutes[allIdx]
					var (
						atom globalSortKeyAtom
						aErr error
					)
					if route.isTyped {
						atom, aErr = partBuf.sortAtomAt(route.srcIdx, partRow)
					} else {
						atom, aErr = globalSortAtomFromDeclaredValue(row.Values[route.srcIdx])
					}
					if aErr != nil {
						return aErr
					}
					curKey[si] = atom
				}
				if hasPrev && compareGlobalSortKey(prevKey, curKey, sortDirs) > 0 {
					return errSingleGenNotSorted
				}
				copy(prevKey, curKey)
				hasPrev = true
				return nil
			},
		})
		partBuf.resetRefs()
		if err != nil {
			if errors.Is(err, errSingleGenNotSorted) {
				return false, nil
			}
			return false, err
		}
	}
	return true, nil
}

func (c *Collection) columnStoreCompactGlobalSortMerge(
	ctx context.Context,
	state columnStoreCompactionState,
	opts ColumnStoreCompactOptions,
	initialStats ColumnStoreCompactStats,
	closeStatePtr *func(),
	mutationLockTimeout time.Duration,
) (ColumnStoreCompactStats, bool, error) {
	stats := initialStats
	if !columnStoreHasTypedColumnPartOwners(state.cfg) {
		return stats, false, nil
	}
	// Decline unencrypted disk-spill global sort-merge when column-asset
	// encryption at rest is enabled so plaintext rows are never spilled to disk.
	if handleColumnAssetCipher(c.db) != nil {
		return stats, false, nil
	}
	typedFields := columnStoreTypedColumnPartFields(state.cfg)
	if len(typedFields) == 0 {
		return stats, false, nil
	}
	sortKey, err := globalSortMergeSortKey(state.cfg)
	if err != nil || len(sortKey) == 0 {
		return stats, false, err
	}
	inPartSortKey, err := typedColumnPartPublicationSortKey(state.cfg, typedFields)
	if err != nil {
		return stats, false, err
	}
	mustSortBucket := len(inPartSortKey) == 0

	// Collect all active insert-only generations and verify no mutations exist.
	genRows := make(map[uint64]int)
	for _, rec := range state.records {
		if !bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes) {
			continue
		}
		part, err := decodeColumnManifestPartRecord(rec.value)
		if err != nil {
			return stats, false, err
		}
		if part.PartRole == ColumnManifestPartRoleTombstone || part.PartRole == ColumnManifestPartRoleDelta {
			return stats, false, nil
		}
		if part.AssetRef.Kind == ColumnAssetKindTCS1PartImage && part.Rows > 0 {
			genRows[part.AssetRef.Generation] += part.Rows
		}
	}
	gens := make([]uint64, 0, len(genRows))
	totalRows := 0
	for gen, rows := range genRows {
		gens = append(gens, gen)
		totalRows += rows
	}
	sort.Slice(gens, func(i, j int) bool { return gens[i] < gens[j] })
	stats.PartsBefore = len(gens)
	stats.PartsAfter = len(gens)

	if len(gens) == 0 || totalRows == 0 {
		return stats, true, nil
	}
	plan := resolveCompactionCompressionPlan(state.cfg, opts)
	forceRecompress := plan.forceRecompress
	if len(gens) == 1 && forceRecompress {
		if plan.isAutoTarget {
			wantAutoProfile, err := resolveCompactionAutoCodecProfile(plan.prepCfg)
			if err != nil {
				return stats, true, err
			}
			wantPolicyStamp, err := resolveTypedColumnPolicyStamp(plan.prepCfg)
			if err != nil {
				return stats, true, err
			}
			allowZSTD := resolveCompactionAutoCodecAllowsZSTD(plan.prepCfg)
			need, err := c.typedColumnPartNeedsAutoRecompress(state, opts.ReadIntegrity, gens[0], wantAutoProfile, wantPolicyStamp, allowZSTD)
			if err != nil {
				return stats, true, err
			}
			forceRecompress = need
		} else if columnStoreHasTypedColumnPartOwners(state.cfg) {
			need, err := c.typedColumnPartNeedsConcreteRecompress(state, plan.prepCfg, plan.allowCompactionZSTD, opts.ReadIntegrity, gens[0])
			if err != nil {
				return stats, true, err
			}
			forceRecompress = need
		}
	}
	if len(gens) == 1 && !forceRecompress && !mustSortBucket {
		return stats, true, nil
	}

	autoTarget := opts.TargetMergedPartRows <= 0
	targetRows := opts.TargetMergedPartRows
	if autoTarget {
		targetRows = resolveAutoTargetMergedPartRows(totalRows, state.cfg.Columns, opts.GlobalSortMergeMemoryBudgetBytes)
	}
	numBuckets := (totalRows + targetRows - 1) / targetRows
	if numBuckets < 1 {
		numBuckets = 1
	}
	maxSpillBuckets := resolveGlobalSortMaxSpillBuckets(opts.GlobalSortMergeMemoryBudgetBytes)
	if numBuckets > maxSpillBuckets {
		numBuckets = maxSpillBuckets
	}

	view, err := c.prepareColumnPhysicalScanSnapshotViewAtSnapshotWithSidecars(
		state.snap,
		state.catalog,
		state.meta.Name,
		state.baseRoot,
		state.cfg,
		true,
		columnManifestScanNoSidecars(),
	)
	if err != nil {
		return stats, true, err
	}
	typedRefsByGen, err := typedColumnPhysicalQueryRefsByGeneration(view)
	if err != nil {
		return stats, true, err
	}
	if err := validateTypedColumnMultipartAssetPairing(typedRefsByGen, view.AssetRefs); err != nil {
		return stats, true, err
	}

	colRoutes, expectedRowCols, expectedTypedCols, err := state.buildInsertOnlyColumnRoutes()
	if err != nil {
		return stats, true, err
	}
	if expectedTypedCols == 0 {
		return stats, false, nil
	}

	// Build sort-key column lookups (in typedFields and in state.cfg.Columns).
	sortDirs := make([]ColumnSortDirection, len(sortKey))
	sortNames := make([]string, len(sortKey))
	sortColIdxInAll := make([]int, len(sortKey))
	sortColIdxInTyped := make([]int, len(sortKey))
	sortFields := make([]TypedStorageField, len(sortKey))
	colIdxByName := make(map[string]int, len(state.cfg.Columns))
	for i, col := range state.cfg.Columns {
		colIdxByName[col.Name] = i
	}
	typedIdxByName := make(map[string]int, len(typedFields))
	for i, f := range typedFields {
		typedIdxByName[f.Name] = i
	}
	allSortColsTyped := true
	for i, sk := range sortKey {
		sortDirs[i] = sk.effectiveDirection()
		sortNames[i] = sk.Column
		allIdx, ok := colIdxByName[sk.Column]
		if !ok {
			return stats, false, nil
		}
		sortColIdxInAll[i] = allIdx
		if tIdx, ok := typedIdxByName[sk.Column]; ok {
			sortColIdxInTyped[i] = tIdx
			sortFields[i] = typedFields[tIdx]
		} else {
			sortColIdxInTyped[i] = -1
			allSortColsTyped = false
		}
	}
	if !allSortColsTyped {
		numBuckets = 1
	}

	rowAssetIdx := make([]int, 0, expectedRowCols)
	for i, route := range colRoutes {
		if !route.isTyped {
			rowAssetIdx = append(rowAssetIdx, i)
		}
	}

	if len(gens) == 1 && !forceRecompress && mustSortBucket {
		alreadySorted, err := c.isSingleGenerationAlreadySorted(
			ctx,
			state,
			view,
			typedRefsByGen,
			colRoutes,
			typedFields,
			sortNames,
			sortFields,
			sortColIdxInAll,
			sortDirs,
			allSortColsTyped,
			expectedRowCols,
			opts.ReadIntegrity,
		)
		if err != nil {
			return stats, true, err
		}
		if alreadySorted {
			return stats, true, nil
		}
	}

	// --- Phase 1: Lightweight quantile sampling + disjoint-range detection ---
	var splitters [][]globalSortKeyAtom
	var disjointOrder []int
	if allSortColsTyped && (numBuckets > 1 || (expectedRowCols == 0 && len(view.AssetRefs) == 1)) {
		splitters, disjointOrder, err = c.sampleGlobalSortSplitters(
			ctx, state, view, typedRefsByGen, typedFields, sortNames, sortFields, sortDirs, numBuckets, opts.ReadIntegrity, opts.GlobalSortMergeMemoryBudgetBytes,
		)
		if err != nil {
			return stats, true, err
		}
	}

	// Build direct zero-spill part groups if:
	//  (a) all input parts are strictly disjoint in SortKey order (no key spans
	//      two parts), OR
	//  (b) numBuckets == 1 (all rows fit into one target bucket),
	// and expectedRowCols == 0 with estimated per-group memory within budget.
	splitThreshold := resolveGlobalSortSplitThreshold(targetRows, autoTarget, state.cfg.Columns)

	var (
		directGroups  [][]int
		directWorkers int
		directBudget  int64
	)
	if expectedRowCols == 0 && len(view.AssetRefs) > 0 {
		var candidateGroups [][]int
		if len(disjointOrder) > 0 {
			var cur []int
			curRows := 0
			for _, assetIdx := range disjointOrder {
				pr := view.AssetRefs[assetIdx].Rows
				if len(cur) > 0 && curRows+pr > targetRows {
					candidateGroups = append(candidateGroups, cur)
					cur = nil
					curRows = 0
				}
				cur = append(cur, assetIdx)
				curRows += pr
			}
			if len(cur) > 0 {
				candidateGroups = append(candidateGroups, cur)
			}
		} else if numBuckets == 1 {
			grp := make([]int, 0, len(view.AssetRefs))
			for idx, ar := range view.AssetRefs {
				if ar.Reason != ColumnPublishOperationDelete {
					grp = append(grp, idx)
				}
			}
			if len(grp) > 0 {
				candidateGroups = [][]int{grp}
			}
		}
		if len(candidateGroups) > 0 {
			var fixedRowBytes int64 = 16
			for i := range state.cfg.Columns {
				switch state.cfg.Columns[i].ValueType {
				case ColumnStoreValueInt64, ColumnStoreValueUint64, ColumnStoreValueDouble:
					fixedRowBytes += 8
				case ColumnStoreValueInt32, ColumnStoreValueUint32, ColumnStoreValueFloat32, ColumnStoreValueString:
					fixedRowBytes += 4
				case ColumnStoreValueInt16, ColumnStoreValueUint16:
					fixedRowBytes += 2
				case ColumnStoreValueInt8, ColumnStoreValueUint8, ColumnStoreValueBool:
					fixedRowBytes += 1
				default:
					fixedRowBytes += 256
				}
			}
			var maxGroupEstBytes int64
			validEstimates := true
			for _, grp := range candidateGroups {
				var grpRows int64
				var grpTypedBytes int64
				var grpPhysBytes int64
				for _, assetIdx := range grp {
					ar := view.AssetRefs[assetIdx]
					grpRows += int64(ar.Rows)
					if ar.Ref.Length > 0 {
						grpPhysBytes += ar.Ref.Length
					}
					if tref, ok := typedRefsByGen[ar.Ref.Generation]; ok && tref.Ref.Length > 0 {
						grpTypedBytes += tref.Ref.Length
					}
				}
				// Account for typed columns, row ID offsets, and conservatively
				// expanded physical/document-ID payload bytes (which may be ZSTD-compressed).
				estBytes := grpRows*(fixedRowBytes+16) + grpTypedBytes*2 + grpPhysBytes*4
				if estBytes <= 0 {
					validEstimates = false
					break
				}
				if estBytes > maxGroupEstBytes {
					maxGroupEstBytes = estBytes
				}
			}
			if validEstimates && maxGroupEstBytes > 0 {
				if dw, db := resolveGlobalSortDirectWorkersAndBudget(
					opts.GlobalSortMergeMemoryBudgetBytes,
					len(candidateGroups),
					maxGroupEstBytes,
					state.cfg.Columns,
					targetRows,
				); dw > 0 {
					directGroups = candidateGroups
					directWorkers = dw
					directBudget = db
				}
			}
		}
	}

	var (
		spillDir         string
		writers          []*globalSortSpillBucketWriter
		inMemBuckets     []*compactSortBucket
		inMemSortWorkers int
		physBytesRead    int64
		bucketCount      int
	)
	defer func() {
		for _, b := range inMemBuckets {
			if b != nil {
				b.reset(0)
			}
		}
	}()
	if len(directGroups) > 0 {
		bucketCount = len(directGroups)
		globalSortMergeDirectDisjointCompactions.Add(1)
	} else {
		bucketCount = len(splitters) + 1
		inMemTotalBudget := resolveGlobalSortInMemScatterTotalBudget(opts.GlobalSortMergeMemoryBudgetBytes)
		totalEstBytes := estimateGlobalSortTotalInputBytes(view.AssetRefs, typedRefsByGen, state.cfg.Columns)
		usedInMem := false
		if totalEstBytes > 0 && totalEstBytes <= inMemTotalBudget {
			inMemBuckets, physBytesRead, err = c.partitionInsertOnlyPartsInMemory(
				ctx,
				state,
				view,
				typedRefsByGen,
				colRoutes,
				expectedRowCols,
				typedFields,
				sortColIdxInTyped,
				sortDirs,
				splitters,
				bucketCount,
				opts.ReadIntegrity,
				opts.GlobalSortMergeMemoryBudgetBytes,
				inMemTotalBudget,
			)
			if err == nil {
				nonEmpty := 0
				for _, b := range inMemBuckets {
					if b != nil && b.rows > 0 {
						nonEmpty++
					}
				}
				bucketWorkers, _ := resolveGlobalSortMergeBucketWorkersAndBudgetForSchema(
					opts.GlobalSortMergeMemoryBudgetBytes,
					nonEmpty,
					state.cfg.Columns,
					targetRows,
				)
				declaredEmit := len(state.cfg.AggregateMetadata) > 0 || len(rowAssetIdx) > 0
				inMemSortWorkers = resolveGlobalSortInMemWorkersWithMustSort(inMemBuckets, sortColIdxInAll, bucketWorkers, inMemTotalBudget, splitThreshold, targetRows, declaredEmit, mustSortBucket)
				if inMemSortWorkers > 0 {
					usedInMem = true
					globalSortMergePhase1ScatterInMemCompactions.Add(1)
				} else {
					for _, b := range inMemBuckets {
						if b != nil {
							b.reset(0)
						}
					}
					inMemBuckets = nil
				}
			} else if !errors.Is(err, errGlobalSortInMemBudgetExceeded) {
				return stats, true, err
			}
		}
		if !usedInMem {
			// --- Phase 2: Parallel single-pass partition-and-spill ---
			spillParent := os.TempDir()
			if rootDir := c.db.ColumnAssetRootDir(); rootDir != "" {
				if parent := filepath.Dir(rootDir); parent != "" {
					if info, statErr := os.Stat(parent); statErr == nil && info.IsDir() {
						spillParent = parent
					}
				}
			}
			spillDir, err = os.MkdirTemp(spillParent, ".treedb-compact-spill-*")
			if err != nil {
				return stats, true, fmt.Errorf("collections: global sort-merge create spill dir: %w", err)
			}
			defer func() { _ = os.RemoveAll(spillDir) }()

			writers = make([]*globalSortSpillBucketWriter, bucketCount)
			closeAllWriters := func() {
				for _, w := range writers {
					if w != nil {
						_ = w.close()
					}
				}
			}
			defer closeAllWriters()
			spillBufBytes := resolveGlobalSortSpillWriterBufBytes(bucketCount)
			for b := 0; b < bucketCount; b++ {
				p := filepath.Join(spillDir, fmt.Sprintf("bucket_%04d.spill", b))
				fh, err := os.Create(p)
				if err != nil {
					return stats, true, fmt.Errorf("collections: global sort-merge create spill file: %w", err)
				}
				writers[b] = &globalSortSpillBucketWriter{
					path: p,
					file: fh,
					bw:   bufio.NewWriterSize(fh, spillBufBytes),
				}
			}

			physBytesRead, err = c.partitionInsertOnlyPartsToSpill(
				ctx,
				state,
				view,
				typedRefsByGen,
				colRoutes,
				expectedRowCols,
				typedFields,
				sortColIdxInTyped,
				sortDirs,
				splitters,
				writers,
				opts.ReadIntegrity,
				opts.GlobalSortMergeMemoryBudgetBytes,
			)
			if err != nil {
				return stats, true, err
			}
			for _, w := range writers {
				if err := w.close(); err != nil {
					return stats, true, fmt.Errorf("collections: global sort-merge flush spill file: %w", err)
				}
			}
		}
	}

	// --- Phase 3: Parallel bounded bucket sort-and-emit + atomic publish ---
	type wavePreparedItem struct {
		prepared            ColumnPublishPreparedAssets
		ownedCleanupTargets []unpublishedRebuildOwnedSegmentTarget
		rows                int
		locator             columnPrimaryRowLocatorWaveWindow
	}
	type bucketPartResult struct {
		prepared            ColumnPublishPreparedAssets
		ownedCleanupTargets []unpublishedRebuildOwnedSegmentTarget
		rows                int
		targetGen           uint64
		locator             columnPrimaryRowLocatorWaveWindow
		rangeCandidate      bool
		rangeValue          columnPrimaryRowLocatorRange
		firstKey            []byte
		lastKey             []byte
	}
	bucketResults := make([][]bucketPartResult, bucketCount)
	var waveItems []wavePreparedItem
	var waveLocators []columnPrimaryRowLocatorWaveWindow
	var mergedStableResources *rootpublication.StableResourceSet

	releaseWaveStable := func() {
		if mergedStableResources != nil {
			mergedStableResources.Release()
			mergedStableResources = nil
		}
		for i := range waveItems {
			if waveItems[i].prepared.stableResources != nil {
				waveItems[i].prepared.stableResources.Release()
				waveItems[i].prepared.stableResources = nil
			}
		}
		for b := range bucketResults {
			for i := range bucketResults[b] {
				if bucketResults[b][i].prepared.stableResources != nil {
					bucketResults[b][i].prepared.stableResources.Release()
					bucketResults[b][i].prepared.stableResources = nil
				}
			}
		}
	}
	cleanupWave := func(baseErr error) error {
		releaseWaveStable()
		var cleanupErrs []error
		if baseErr != nil {
			cleanupErrs = append(cleanupErrs, baseErr)
		}
		var legacyAssets []ColumnPreparedAsset
		var ownedTargets []unpublishedRebuildOwnedSegmentTarget
		for i := range waveItems {
			if !waveItems[i].prepared.stableResourcesRequired {
				if len(waveItems[i].prepared.Assets) > 0 {
					legacyAssets = append(legacyAssets, waveItems[i].prepared.Assets...)
				}
			} else if len(waveItems[i].ownedCleanupTargets) > 0 {
				ownedTargets = append(ownedTargets, waveItems[i].ownedCleanupTargets...)
			}
		}
		for b := range bucketResults {
			for i := range bucketResults[b] {
				if !bucketResults[b][i].prepared.stableResourcesRequired {
					if len(bucketResults[b][i].prepared.Assets) > 0 {
						legacyAssets = append(legacyAssets, bucketResults[b][i].prepared.Assets...)
					}
				} else if len(bucketResults[b][i].ownedCleanupTargets) > 0 {
					ownedTargets = append(ownedTargets, bucketResults[b][i].ownedCleanupTargets...)
				}
			}
		}
		if len(legacyAssets) > 0 {
			if cerr := cleanupColumnPreparedAssets(c.db.ColumnAssetRootDir(), legacyAssets); cerr != nil {
				cleanupErrs = append(cleanupErrs, cerr)
			}
		}
		if len(ownedTargets) > 0 {
			if cerr := c.deleteUnpublishedCompactionOwnedSegments(ownedTargets); cerr != nil {
				cleanupErrs = append(cleanupErrs, cerr)
			}
		}
		return errors.Join(cleanupErrs...)
	}

	allGenSet := make(map[uint64]struct{}, len(gens))
	for _, g := range gens {
		allGenSet[g] = struct{}{}
	}
	omitPK := columnStoreOmitPrimaryKeyIndex(state.meta)
	allowRange := columnMetaAllowsRangeLocators(state.meta)
	locatorRootName := collectionColumnRowLocatorRootName(state.meta.Name)
	locatorRoots := state.catalog.rootStack(locatorRootName)

	nonEmptyBuckets := make([]int, 0, bucketCount)
	bucketRowCounts := make([]int, bucketCount)
	if len(directGroups) > 0 {
		for b, grp := range directGroups {
			rows := 0
			for _, assetIdx := range grp {
				rows += view.AssetRefs[assetIdx].Rows
			}
			bucketRowCounts[b] = rows
			nonEmptyBuckets = append(nonEmptyBuckets, b)
		}
	} else if len(inMemBuckets) > 0 {
		for b := 0; b < bucketCount; b++ {
			if inMemBuckets[b] == nil || inMemBuckets[b].rows == 0 {
				inMemBuckets[b] = nil
				continue
			}
			bucketRowCounts[b] = inMemBuckets[b].rows
			nonEmptyBuckets = append(nonEmptyBuckets, b)
		}
	} else {
		for b := 0; b < bucketCount; b++ {
			if writers[b].rows == 0 {
				_ = os.Remove(writers[b].path)
				continue
			}
			bucketRowCounts[b] = writers[b].rows
			nonEmptyBuckets = append(nonEmptyBuckets, b)
		}
	}
	if len(nonEmptyBuckets) == 0 {
		return stats, true, nil
	}

	var (
		bucketWorkers   int
		perWorkerBudget int64
	)
	if len(directGroups) > 0 && directWorkers > 0 {
		bucketWorkers = directWorkers
		perWorkerBudget = directBudget
	} else if len(inMemBuckets) > 0 {
		bucketWorkers, perWorkerBudget = resolveGlobalSortMergeBucketWorkersAndBudgetForSchema(opts.GlobalSortMergeMemoryBudgetBytes, len(nonEmptyBuckets), state.cfg.Columns, targetRows)
		if inMemSortWorkers > 0 && inMemSortWorkers < bucketWorkers {
			bucketWorkers = inMemSortWorkers
		}
	} else {
		bucketWorkers, perWorkerBudget = resolveGlobalSortDiskPhase3BucketWorkersAndBudgetForSchema(opts.GlobalSortMergeMemoryBudgetBytes, len(nonEmptyBuckets), state.cfg.Columns, targetRows, autoTarget)
	}
	externalMergeMaxFanIn, externalMergeMaxConcurrency := resolveGlobalSortMergeExternalFanInAndConcurrencyWithInputs(
		bucketWorkers,
		resolveGlobalSortMergeMaxTotalFDs(),
		globalSortMergeMaxFanInOverride,
	)
	var externalMergeLimiter chan struct{}
	if externalMergeMaxConcurrency < bucketWorkers {
		externalMergeLimiter = make(chan struct{}, externalMergeMaxConcurrency)
	}
	maxProcs := runtime.GOMAXPROCS(0)
	if maxProcs < 1 {
		maxProcs = 1
	}
	var activeBucketWorkers atomic.Int32
	if bucketWorkers > 1 {
		// Schedule largest buckets first (LPT) so skewed buckets do not create
		// a single-core tail straggler; final assembly still flattens 0..bucketCount-1.
		sort.Slice(nonEmptyBuckets, func(i, j int) bool {
			bi, bj := nonEmptyBuckets[i], nonEmptyBuckets[j]
			if bucketRowCounts[bi] != bucketRowCounts[bj] {
				return bucketRowCounts[bi] > bucketRowCounts[bj]
			}
			return bi < bj
		})
	}

	var nextTargetGen atomic.Uint64
	nextTargetGen.Store(state.manifest.Generation)
	var locatorCheckMu sync.Mutex

	emitPartForBucket := func(workCtx context.Context, bucketIdx int) func(*compactBucketRowView, *compactBucketBatchScratch) error {
		return func(rowView *compactBucketRowView, batchScratch *compactBucketBatchScratch) error {
			if err := workCtx.Err(); err != nil {
				return err
			}
			partRows := rowView.Len()
			if partRows == 0 {
				return nil
			}
			targetGen := nextTargetGen.Add(1)
			prepCfg := state.cfg.copy()
			prevIdentity := ColumnManifestIdentity{Generation: targetGen - 1}
			prepCfg.ActiveManifest = &prevIdentity
			allowCompactionZSTD := applyCompactionCompressionOverridesWithBalanceProfileExplicit(&prepCfg, opts.TypedColumnCompression, opts.AutoCodecProfile, opts.CompressionGoal, opts.BalanceProfile, opts.OverrideBalanceProfile)
			// Dynamically scale inner column-fill and ColumnPartBuilder workers
			// as sibling bucket workers finish, saturating all cores without
			// spawning bucketWorkers * GOMAXPROCS concurrent encoders.
			colWorkers := maxProcs
			if active := int(activeBucketWorkers.Load()); active > 1 {
				colWorkers = (maxProcs + active - 1) / active
				if colWorkers < 1 {
					colWorkers = 1
				}
			}
			prepared, err := c.prepareColumnStoreCompactionAssetsFromCompactBucketWithScratch(state, prepCfg, allowCompactionZSTD, colWorkers, rowView, batchScratch)
			if batchScratch != nil {
				batchScratch.trimOversized()
			}
			if err != nil {
				return err
			}
			ownedTargets := collectUnpublishedRebuildOwnedSegmentTargets(c.db.ColumnAssetRootDir(), &prepared)
			// Attach prepared assets immediately so unified post-wave cleanup
			// releases stableResources and unlinks unpublished owned segments on
			// any downstream validation, locator, hook, or sibling-worker error.
			resIdx := len(bucketResults[bucketIdx])
			bucketResults[bucketIdx] = append(bucketResults[bucketIdx], bucketPartResult{
				prepared:            prepared,
				ownedCleanupTargets: ownedTargets,
				rows:                partRows,
				targetGen:           targetGen,
			})
			if prepared.stableResourcesRequired || prepared.stableResources != nil {
				if err := validateStableColumnResourcesMatchPrepared(prepared.Assets, prepared.stableResources); err != nil {
					return err
				}
			}

			if !omitPK {
				var totalIDBytes int
				for i := 0; i < partRows; i++ {
					totalIDBytes += len(rowView.bucket.idAt(rowView.rawRow(i)))
				}
				idSlab := make([]byte, totalIDBytes)
				locatorDocs := make([]columnWriteDocument, partRows)
				idPos := 0
				for i := 0; i < partRows; i++ {
					srcID := rowView.bucket.idAt(rowView.rawRow(i))
					copy(idSlab[idPos:], srcID)
					locatorDocs[i].ID = idSlab[idPos : idPos+len(srcID) : idPos+len(srcID)]
					idPos += len(srcID)
				}
				locWin := columnPrimaryRowLocatorWaveWindow{
					generation:        targetGen,
					appliedCommandLSN: state.cfg.RecoveryAuthoritativeAppliedCommandLSN,
				}
				rangeCandidate := false
				var rangeVal columnPrimaryRowLocatorRange
				var firstKey, lastKey []byte
				if allowRange {
					winPlan := ColumnPublishPlan{
						Operation:             ColumnPublishOperationInsert,
						AppliedCommandLSN:     state.cfg.RecoveryAuthoritativeAppliedCommandLSN,
						UpdatedActiveManifest: ColumnManifestIdentity{Generation: targetGen},
						Rows:                  partRows,
					}
					if r, fk, lk, ok := detectColumnPrimaryRowLocatorRange(winPlan, locatorDocs); ok {
						locatorCheckMu.Lock()
						canEmit, checkErr := columnPrimaryRowLocatorRangeCanEmit(state.snap, locatorRoots, fk, lk, allGenSet)
						locatorCheckMu.Unlock()
						if checkErr != nil {
							return checkErr
						}
						if canEmit {
							rangeCandidate = true
							rangeVal = r
							firstKey = bytes.Clone(fk)
							lastKey = bytes.Clone(lk)
							locatorDocs = nil
						}
					}
				}
				if !rangeCandidate {
					locWin.documents = locatorDocs
				}
				res := &bucketResults[bucketIdx][resIdx]
				res.locator = locWin
				res.rangeCandidate = rangeCandidate
				res.rangeValue = rangeVal
				res.firstKey = firstKey
				res.lastKey = lastKey
			}
			if err := runGlobalSortMergeBucketEmitTestHook(bucketIdx); err != nil {
				return err
			}
			return nil
		}
	}

	workCtx, cancelWork := context.WithCancel(ctx)
	var firstErrMu sync.Mutex
	var firstErr error
	recordErr := func(err error) {
		if err == nil {
			return
		}
		firstErrMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		firstErrMu.Unlock()
		cancelWork()
	}

	var directPhysBytes atomic.Int64
	typedDictModesDirect := typedColumnValuesByCodeDictionaryModes(typedFields)
	processDirectGroup := func(
		workCtx context.Context,
		groupIdx int,
		assetIndices []int,
		workerState *globalSortBucketWorkerState,
		readCache *columnPhysicalAssetReadCache,
		typedCache *typedColumnPartReconstructionCache,
		rawScratch *[]byte,
		partBuf *globalSortTypedPartBuffer,
		partIDs *globalSortPartIDs,
	) error {
		if workerState.curBucket == nil {
			workerState.curBucket = newCompactSortBucket(state.cfg.Columns, 0)
		}
		curBucket := workerState.curBucket
		curBucket.reset(perWorkerBudget)
		if expRows := bucketRowCounts[groupIdx]; expRows > 0 {
			rowCap := expRows
			var fixedRowBytes int64 = 16
			for i := range curBucket.cols {
				fixedRowBytes += curBucket.cols[i].fixedRowBytes()
			}
			if perWorkerBudget > 0 && fixedRowBytes > 0 {
				if maxByMem := int(perWorkerBudget / fixedRowBytes); maxByMem < rowCap {
					rowCap = maxByMem
				}
			}
			if rowCap > 0 {
				curBucket.ensureRowCapacity(rowCap)
			}
		}
		var (
			groupSpillDir string
			runPaths      []string
			cleanupRuns   []string
		)
		defer func() {
			for _, p := range cleanupRuns {
				_ = os.Remove(p)
			}
			if groupSpillDir != "" {
				_ = os.RemoveAll(groupSpillDir)
			}
		}()
		runChunkRows := targetRows / 4
		if runChunkRows < 64 {
			runChunkRows = 64
		}
		if runChunkRows > globalSortExternalRunChunkRows {
			runChunkRows = globalSortExternalRunChunkRows
		}
		ensureGroupSpillDir := func() error {
			if groupSpillDir != "" {
				return nil
			}
			spillParent := os.TempDir()
			if rootDir := c.db.ColumnAssetRootDir(); rootDir != "" {
				if parent := filepath.Dir(rootDir); parent != "" {
					if info, statErr := os.Stat(parent); statErr == nil && info.IsDir() {
						spillParent = parent
					}
				}
			}
			dir, err := os.MkdirTemp(spillParent, ".treedb-compact-direct-spill-*")
			if err != nil {
				return fmt.Errorf("collections: global sort-merge create direct spill dir: %w", err)
			}
			groupSpillDir = dir
			return nil
		}
		flushDirectRun := func() error {
			if curBucket.rows == 0 {
				return nil
			}
			if err := ensureGroupSpillDir(); err != nil {
				return err
			}
			curBucket.sealDictionaries()
			order, err := sortCompactBucketOrderWithScratch(curBucket, sortColIdxInAll, sortDirs, &workerState.sortScratch)
			if err != nil {
				return err
			}
			runPath := filepath.Join(groupSpillDir, fmt.Sprintf("direct_%04d_run_%04d.spill", groupIdx, len(runPaths)))
			runMaxFrame := resolveGlobalSortPerCursorFrameBudget(perWorkerBudget, resolveGlobalSortMergeMemoryAwareFanIn(externalMergeMaxFanIn, perWorkerBudget))
			if err := writeSortedExternalRunFileWithMaxFrame(runPath, curBucket, order, runChunkRows, runMaxFrame, &workerState.encodeScratch); err != nil {
				return err
			}
			runPaths = append(runPaths, runPath)
			cleanupRuns = append(cleanupRuns, runPath)
			globalSortMergeDirectBudgetSpillRuns.Add(1)
			curBucket.reset(perWorkerBudget)
			return nil
		}
		for _, assetIdx := range assetIndices {
			if err := workCtx.Err(); err != nil {
				return err
			}
			assetRef := view.AssetRefs[assetIdx]
			if assetRef.Reason == ColumnPublishOperationDelete {
				continue
			}
			ref := assetRef.Ref
			partIDs.reset()
			var physBytes int64
			var rowCount int
			usedFastIDs := false
			if view.Config.Enabled && view.Config.ActiveManifest != nil {
				raw, err := readCache.read(ref, *rawScratch)
				if err != nil {
					return fmt.Errorf("collections: global sort-merge read generation=%d part_id=%d: %w", ref.Generation, ref.PartID, err)
				}
				*rawScratch = raw
				physBytes = int64(len(raw))
				meta, ok, err := parseColumnPhysicalAssetEncodedIDMeta(raw, ref, &view, assetRef.Reason)
				if err != nil {
					return fmt.Errorf("collections: global sort-merge decode generation=%d part_id=%d: %w", ref.Generation, ref.PartID, err)
				}
				if ok {
					if meta.RowCount > 0 && meta.Operation == ColumnPublishOperationDelete {
						return errors.New("collections: unexpected delete row during global sort-merge")
					}
					rowCount = meta.RowCount
					if rowCount > 0 {
						if meta.IsDenseIDRange {
							partIDs.isDenseRange = true
							partIDs.baseID = meta.BaseID
						} else if meta.IsFixedIDBlocksZSTD {
							idArena, err := decodeColumnPhysicalFixedIDBlocksIntoArena(workCtx, raw, meta.FixedIDBlocks)
							if err != nil {
								return fmt.Errorf("collections: global sort-merge decode generation=%d part_id=%d: %w", ref.Generation, ref.PartID, err)
							}
							partIDs.fixedWidth = meta.IDWidth
							partIDs.arena = idArena
						} else {
							partIDs.fixedWidth = meta.IDWidth
							need := rowCount * meta.IDWidth
							if cap(partIDs.arena) < need {
								partIDs.arena = make([]byte, need)
							} else {
								partIDs.arena = partIDs.arena[:need]
							}
							copy(partIDs.arena, meta.FixedIDBytes)
						}
					}
					usedFastIDs = true
				}
			}
			if !usedFastIDs {
				subView := view
				subView.AssetRefs = view.AssetRefs[assetIdx : assetIdx+1]
				if tref, ok := typedRefsByGen[ref.Generation]; ok {
					subView.TypedColumnPartRefs = []columnManifestAssetRefForScan{tref}
				} else {
					subView.TypedColumnPartRefs = nil
				}
				diag, err := c.scanColumnPhysicalRowsInSnapshotView(subView, columnPhysicalScanRequest{
					ReadIntegrity: opts.ReadIntegrity,
					ReadCache:     readCache,
					ShouldCancel:  func() bool { return workCtx.Err() != nil },
					Visitor: func(row columnPhysicalScanRowView) error {
						if row.Operation == ColumnPublishOperationDelete {
							return errors.New("collections: unexpected delete row during global sort-merge")
						}
						if err := partIDs.appendID(row.ID); err != nil {
							return err
						}
						rowCount++
						return nil
					},
				})
				if err != nil {
					return err
				}
				physBytes = diag.PhysicalBytesScanned
			}
			directPhysBytes.Add(physBytes)
			if rowCount == 0 {
				continue
			}
			if perWorkerBudget > 0 && curBucket.rows > 0 {
				incomingIDBytes := int64(len(partIDs.arena))
				if incomingIDBytes == 0 && partIDs.isDenseRange {
					incomingIDBytes = int64(rowCount) * 8
				}
				if curBucket.estimatedBytes()+incomingIDBytes >= perWorkerBudget {
					if err := flushDirectRun(); err != nil {
						return err
					}
				}
			}
			if err := c.loadInsertOnlyPointerFreePart(state, ref.Generation, typedFields, typedDictModesDirect, typedCache, partBuf); err != nil {
				return err
			}
			if rowCount > partBuf.rows {
				partBuf.resetRefs()
				return fmt.Errorf("collections: global sort-merge row_count=%d > typed_column_part rows=%d", rowCount, partBuf.rows)
			}
			if err := appendPointerFreePartToCompactBucket(curBucket, partIDs, rowCount, colRoutes, partBuf, &workerState.decodeScratch); err != nil {
				partBuf.resetRefs()
				return err
			}
			partBuf.resetRefs()
			curBucket.recomputeEstimatedBytes()
			if perWorkerBudget > 0 && curBucket.rows > 0 {
				hasDeclaredEmit := len(state.cfg.AggregateMetadata) > 0 || len(rowAssetIdx) > 0
				emitRows := compactSortBucketEmitRowsForBucket(curBucket, splitThreshold, targetRows)
				emitScratch := estimateCompactSortBucketEmitStagingBytes(curBucket, emitRows, hasDeclaredEmit)
				var sortScratch int64
				if curBucket.rows > 1 {
					sortScratch = estimateCompactSortBucketSortScratchBytes(curBucket, sortColIdxInAll)
				}
				retained := curBucket.capacityBytes()
				if est := curBucket.estimatedBytes(); est > retained {
					retained = est
				}
				if perWorkerBudget == 1 || !compactSortBucketFitsBudget(retained, sortScratch, emitScratch, perWorkerBudget-1) {
					if err := flushDirectRun(); err != nil {
						return err
					}
				}
			}
		}
		emit := emitPartForBucket(workCtx, groupIdx)
		if len(runPaths) > 0 {
			if curBucket.rows > 0 {
				if err := flushDirectRun(); err != nil {
					return err
				}
			}
			// Release the run-building bucket before entering final K-way merge.
			curBucket = nil
			workerState.curBucket = nil
			hasDeclaredEmit := len(state.cfg.AggregateMetadata) > 0 || len(rowAssetIdx) > 0
			return mergeSortedExternalRunsToParts(
				workCtx,
				runPaths,
				&cleanupRuns,
				groupSpillDir,
				groupIdx,
				state.cfg.Columns,
				rowAssetIdx,
				sortColIdxInAll,
				sortDirs,
				targetRows,
				runChunkRows,
				perWorkerBudget,
				externalMergeMaxFanIn,
				externalMergeLimiter,
				hasDeclaredEmit,
				workerState,
				emit,
			)
		}
		if curBucket.rows == 0 {
			return nil
		}
		curBucket.sealDictionaries()
		hasDeclaredEmit := len(state.cfg.AggregateMetadata) > 0 || len(rowAssetIdx) > 0
		shouldSplit := compactSortBucketShouldSplit(curBucket, splitThreshold, targetRows)
		needSort := mustSortBucket || shouldSplit
		emitRows := compactSortBucketEmitRowsForBucket(curBucket, splitThreshold, targetRows)
		var sortScratch int64
		if curBucket.rows > 1 && needSort {
			sortScratch = estimateCompactSortBucketSortScratchBytes(curBucket, sortColIdxInAll)
		}
		retained := curBucket.capacityBytes()
		if est := curBucket.estimatedBytes(); est > retained {
			retained = est
		}
		emitScratch := estimateCompactSortBucketEmitStagingBytes(curBucket, emitRows, hasDeclaredEmit)
		if perWorkerBudget > 0 && !compactSortBucketFitsBudget(retained, sortScratch, emitScratch, perWorkerBudget) {
			if err := flushDirectRun(); err != nil {
				return err
			}
			curBucket = nil
			workerState.curBucket = nil
			return mergeSortedExternalRunsToParts(
				workCtx,
				runPaths,
				&cleanupRuns,
				groupSpillDir,
				groupIdx,
				state.cfg.Columns,
				rowAssetIdx,
				sortColIdxInAll,
				sortDirs,
				targetRows,
				runChunkRows,
				perWorkerBudget,
				externalMergeMaxFanIn,
				externalMergeLimiter,
				hasDeclaredEmit,
				workerState,
				emit,
			)
		}
		if needSort {
			order, err := sortCompactBucketOrderWithScratch(curBucket, sortColIdxInAll, sortDirs, &workerState.sortScratch)
			if err != nil {
				return err
			}
			if shouldSplit {
				for start := 0; start < len(order); start += targetRows {
					if err := workCtx.Err(); err != nil {
						return err
					}
					end := start + targetRows
					if end > len(order) {
						end = len(order)
					}
					if err := emit(&compactBucketRowView{
						bucket:      curBucket,
						order:       order[start:end],
						rowAssetIdx: rowAssetIdx,
					}, &workerState.batchScratch); err != nil {
						return err
					}
				}
				curBucket.reset(perWorkerBudget)
				return nil
			}
			err = emit(&compactBucketRowView{
				bucket:      curBucket,
				order:       order,
				rowAssetIdx: rowAssetIdx,
			}, &workerState.batchScratch)
			curBucket.reset(perWorkerBudget)
			return err
		}
		err := emit(&compactBucketRowView{
			bucket:      curBucket,
			rowAssetIdx: rowAssetIdx,
		}, &workerState.batchScratch)
		curBucket.reset(perWorkerBudget)
		return err
	}

	if len(directGroups) > 0 {
		var nextDispatch atomic.Int64
		var wg sync.WaitGroup
		wg.Add(bucketWorkers)
		for w := 0; w < bucketWorkers; w++ {
			go func() {
				activeBucketWorkers.Add(1)
				defer activeBucketWorkers.Add(-1)
				defer wg.Done()
				readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, opts.ReadIntegrity)
				if err != nil {
					recordErr(err)
					return
				}
				readCache.operationLocal = c.nativeOperationLocalReads
				readCache.returnViews = true
				readCache.setCipherBound(view.cipher, view.cipherBound)
				defer func() { _ = readCache.close() }()

				typedReadCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, opts.ReadIntegrity)
				if err != nil {
					recordErr(err)
					return
				}
				typedReadCache.operationLocal = c.nativeOperationLocalReads
				typedReadCache.returnViews = true
				typedReadCache.setCipherBound(view.cipher, view.cipherBound)
				defer func() { _ = typedReadCache.close() }()

				typedCache := typedColumnPartReconstructionCache{
					ReadCache:  &typedReadCache,
					Refs:       typedRefsByGen,
					RefsLoaded: true,
				}
				workerState := newGlobalSortBucketWorkerState(state.cfg.Columns)
				var rawScratch []byte
				var partBuf globalSortTypedPartBuffer
				defer partBuf.resetRefs()
				var partIDs globalSortPartIDs

				for {
					if workCtx.Err() != nil {
						return
					}
					idx := int(nextDispatch.Add(1) - 1)
					if idx >= len(nonEmptyBuckets) {
						return
					}
					b := nonEmptyBuckets[idx]
					if err := processDirectGroup(workCtx, b, directGroups[b], workerState, &readCache, &typedCache, &rawScratch, &partBuf, &partIDs); err != nil {
						recordErr(err)
						return
					}
				}
			}()
		}
		wg.Wait()
		physBytesRead = directPhysBytes.Load()
	} else if len(inMemBuckets) > 0 {
		processInMemBucket := func(workCtx context.Context, b int, workerState *globalSortBucketWorkerState) error {
			curBucket := inMemBuckets[b]
			inMemBuckets[b] = nil
			if curBucket == nil || curBucket.rows == 0 {
				return nil
			}
			defer curBucket.reset(0)
			curBucket.sealDictionaries()
			emit := emitPartForBucket(workCtx, b)
			shouldSplit := compactSortBucketShouldSplit(curBucket, splitThreshold, targetRows)
			if mustSortBucket || shouldSplit {
				order, err := sortCompactBucketOrderWithScratch(curBucket, sortColIdxInAll, sortDirs, &workerState.sortScratch)
				if err != nil {
					return err
				}
				if shouldSplit {
					for start := 0; start < len(order); start += targetRows {
						if err := workCtx.Err(); err != nil {
							return err
						}
						end := start + targetRows
						if end > len(order) {
							end = len(order)
						}
						if err := emit(&compactBucketRowView{
							bucket:      curBucket,
							order:       order[start:end],
							rowAssetIdx: rowAssetIdx,
						}, &workerState.batchScratch); err != nil {
							return err
						}
					}
					return nil
				}
				return emit(&compactBucketRowView{
					bucket:      curBucket,
					order:       order,
					rowAssetIdx: rowAssetIdx,
				}, &workerState.batchScratch)
			}
			return emit(&compactBucketRowView{
				bucket:      curBucket,
				rowAssetIdx: rowAssetIdx,
			}, &workerState.batchScratch)
		}
		if bucketWorkers == 1 {
			activeBucketWorkers.Store(1)
			workerState := newGlobalSortBucketWorkerState(state.cfg.Columns)
			for _, b := range nonEmptyBuckets {
				if err := workCtx.Err(); err != nil {
					recordErr(err)
					break
				}
				if err := processInMemBucket(workCtx, b, workerState); err != nil {
					recordErr(err)
					break
				}
			}
			activeBucketWorkers.Store(0)
		} else {
			var nextDispatch atomic.Int64
			var wg sync.WaitGroup
			wg.Add(bucketWorkers)
			for w := 0; w < bucketWorkers; w++ {
				go func() {
					activeBucketWorkers.Add(1)
					defer activeBucketWorkers.Add(-1)
					defer wg.Done()
					workerState := newGlobalSortBucketWorkerState(state.cfg.Columns)
					for {
						if workCtx.Err() != nil {
							return
						}
						idx := int(nextDispatch.Add(1) - 1)
						if idx >= len(nonEmptyBuckets) {
							return
						}
						b := nonEmptyBuckets[idx]
						if err := processInMemBucket(workCtx, b, workerState); err != nil {
							recordErr(err)
							return
						}
					}
				}()
			}
			wg.Wait()
		}
	} else if bucketWorkers == 1 {
		hasDeclaredEmit := len(state.cfg.AggregateMetadata) > 0 || len(rowAssetIdx) > 0
		activeBucketWorkers.Store(1)
		workerState := newGlobalSortBucketWorkerState(state.cfg.Columns)
		for _, b := range nonEmptyBuckets {
			if err := workCtx.Err(); err != nil {
				recordErr(err)
				break
			}
			w := writers[b]
			if err := processSpillBucketBoundedWithMustSort(
				workCtx,
				w.path,
				spillDir,
				b,
				state.cfg.Columns,
				rowAssetIdx,
				sortColIdxInAll,
				sortDirs,
				targetRows,
				splitThreshold,
				perWorkerBudget,
				w.rows,
				externalMergeMaxFanIn,
				externalMergeLimiter,
				hasDeclaredEmit,
				mustSortBucket,
				workerState,
				emitPartForBucket(workCtx, b),
			); err != nil {
				recordErr(err)
				break
			}
		}
		activeBucketWorkers.Store(0)
	} else {
		hasDeclaredEmit := len(state.cfg.AggregateMetadata) > 0 || len(rowAssetIdx) > 0
		var nextDispatch atomic.Int64
		var wg sync.WaitGroup
		wg.Add(bucketWorkers)
		for w := 0; w < bucketWorkers; w++ {
			go func() {
				activeBucketWorkers.Add(1)
				defer activeBucketWorkers.Add(-1)
				defer wg.Done()
				workerState := newGlobalSortBucketWorkerState(state.cfg.Columns)
				for {
					if workCtx.Err() != nil {
						return
					}
					idx := int(nextDispatch.Add(1) - 1)
					if idx >= len(nonEmptyBuckets) {
						return
					}
					b := nonEmptyBuckets[idx]
					bw := writers[b]
					if err := processSpillBucketBoundedWithMustSort(
						workCtx,
						bw.path,
						spillDir,
						b,
						state.cfg.Columns,
						rowAssetIdx,
						sortColIdxInAll,
						sortDirs,
						targetRows,
						splitThreshold,
						perWorkerBudget,
						bw.rows,
						externalMergeMaxFanIn,
						externalMergeLimiter,
						hasDeclaredEmit,
						mustSortBucket,
						workerState,
						emitPartForBucket(workCtx, b),
					); err != nil {
						recordErr(err)
						return
					}
				}
			}()
		}
		wg.Wait()
	}
	cancelWork()

	if firstErr != nil {
		return stats, true, cleanupWave(firstErr)
	}
	if err := ctx.Err(); err != nil {
		return stats, true, cleanupWave(err)
	}

	totalEmittedParts := 0
	for b := 0; b < bucketCount; b++ {
		totalEmittedParts += len(bucketResults[b])
	}
	if totalEmittedParts == 0 {
		return stats, true, nil
	}

	waveItems = make([]wavePreparedItem, 0, totalEmittedParts)
	if !omitPK {
		waveLocators = make([]columnPrimaryRowLocatorWaveWindow, 0, totalEmittedParts)
	}
	var maxTargetGen uint64
	for b := 0; b < bucketCount; b++ {
		for i := range bucketResults[b] {
			res := &bucketResults[b][i]
			if res.targetGen > maxTargetGen {
				maxTargetGen = res.targetGen
			}
			locWin := res.locator
			if !omitPK && res.rangeCandidate {
				if !columnPrimaryRowLocatorRangeOverlapsAny(res.firstKey, res.lastKey, waveLocators) {
					locWin.hasRange = true
					locWin.rangeValue = res.rangeValue
					locWin.firstKey = res.firstKey
					locWin.lastKey = res.lastKey
				} else {
					locWin.documents = expandColumnPrimaryRowLocatorRangeDocuments(res.rangeValue)
				}
			}
			// Transfer ownership of prepared assets & stableResources into
			// waveItems so cleanupWave never double-releases or duplicates.
			prepared := res.prepared
			ownedTargets := res.ownedCleanupTargets
			res.prepared = ColumnPublishPreparedAssets{}
			res.ownedCleanupTargets = nil
			waveItems = append(waveItems, wavePreparedItem{
				prepared:            prepared,
				ownedCleanupTargets: ownedTargets,
				rows:                res.rows,
				locator:             locWin,
			})
			if !omitPK {
				waveLocators = append(waveLocators, locWin)
			}
		}
	}
	bucketResults = nil
	writers = nil

	combinedPrepared := ColumnPublishPreparedAssets{}
	for i := range waveItems {
		combinedPrepared.RowCount += waveItems[i].prepared.RowCount
		combinedPrepared.Assets = append(combinedPrepared.Assets, waveItems[i].prepared.Assets...)
		if waveItems[i].prepared.stableResourcesRequired {
			combinedPrepared.stableResourcesRequired = true
		}
		if len(waveItems[i].prepared.ownedSegmentFileIDs) > 0 {
			if combinedPrepared.ownedSegmentFileIDs == nil {
				combinedPrepared.ownedSegmentFileIDs = make(map[uint32]struct{}, len(waveItems[i].prepared.ownedSegmentFileIDs))
			}
			for fid := range waveItems[i].prepared.ownedSegmentFileIDs {
				combinedPrepared.ownedSegmentFileIDs[fid] = struct{}{}
			}
		}
	}
	if err := runColumnStoreCompactionAfterPrepareHook(combinedPrepared); err != nil {
		return stats, true, cleanupWave(err)
	}

	var stableBuilder *rootpublication.StableResourceSetBuilder
	for i := range waveItems {
		res := waveItems[i].prepared.stableResources
		if res == nil {
			continue
		}
		if stableBuilder == nil {
			stableBuilder = rootpublication.NewStableResourceSetBuilder()
		}
		waveItems[i].prepared.stableResources = nil
		if err := stableBuilder.Merge(res); err != nil {
			res.Release()
			stableBuilder.Abandon()
			return stats, true, cleanupWave(err)
		}
	}
	if stableBuilder != nil {
		frozen, err := stableBuilder.Freeze()
		if err != nil {
			stableBuilder.Abandon()
			return stats, true, cleanupWave(err)
		}
		mergedStableResources = frozen
	}

	retainedRecords, supersededRefs, err := filterManifestRecordsExcludingGenerations(state.records, allGenSet, state.manifest.Generation, state.cfg.AssetManager.Namespace)
	if err != nil {
		return stats, true, cleanupWave(err)
	}
	finalGen := maxTargetGen
	if finalGen == 0 {
		finalGen = state.manifest.Generation + uint64(len(waveItems))
	}
	manifest, err := encodeColumnManifestAtGeneration(ColumnPublishManifestEncodeInput{
		Collection:             state.meta.Name,
		ColumnStore:            state.cfg,
		Operation:              ColumnPublishOperationInsert,
		AppliedCommandLSN:      state.cfg.RecoveryAuthoritativeAppliedCommandLSN,
		CurrentManifest:        state.cfg.ActiveManifest,
		CurrentManifestRecords: retainedRecords,
		Prepared:               combinedPrepared,
	}, finalGen)
	if err != nil {
		return stats, true, cleanupWave(fmt.Errorf("collections: global sort-merge manifest encode failed: %w", err))
	}
	updatedMeta, err := columnStoreCompactionUpdatedMeta(state.meta, manifest.Identity)
	if err != nil {
		return stats, true, cleanupWave(err)
	}
	policy, err := columnStoreCompactionManifestRootStoragePolicy(state)
	if err != nil {
		return stats, true, cleanupWave(err)
	}
	identityRecord := encodeColumnManifestIdentityRecordArray(manifest.Identity)
	deltaIter := columnStoreCompactionManifestDeltaIterator(identityRecord, state.records, manifest.Records)
	durableRequirements, err := stableColumnManifestDurableRequirements(manifest.Records, manifest.Identity.Generation, state.cfg.AssetManager.Namespace)
	if err != nil {
		_ = deltaIter.Close()
		return stats, true, cleanupWave(fmt.Errorf("collections: global sort-merge durable requirements: %w", err))
	}
	durableRequirements, _, err = c.unionTypedGraphBaseRequirements(durableRequirements, state.catalog.typedGraphBase)
	if err != nil {
		_ = deltaIter.Close()
		return stats, true, cleanupWave(err)
	}

	rootNames := []string{state.rootName}
	baseRootIDs := map[string]uint64{state.rootName: state.baseRoot}
	var locatorBaseRoot uint64
	var locatorPolicy backenddb.OrderedRootStoragePolicy
	var locatorIter iterator.UnsafeIterator
	var locatorTable memtable.Table
	if !omitPK {
		locatorBaseRoot = state.catalog.rootID(locatorRootName)
		locatorPolicy, err = collectionRootStoragePolicyForDB(c.db, state.meta, locatorRootName)
		if err != nil {
			_ = deltaIter.Close()
			return stats, true, cleanupWave(err)
		}
		locatorTable, err = buildColumnPrimaryRowLocatorTableForCompactionWave(waveLocators, columnPrimaryRowLocatorBuildOptions{
			snap:                  state.snap,
			roots:                 locatorRoots,
			allowRange:            allowRange,
			supersededGenerations: allGenSet,
		})
		if err != nil {
			_ = deltaIter.Close()
			return stats, true, cleanupWave(err)
		}
		locatorIter = locatorTable.NewIterator(nil, nil)
		rootNames = append(rootNames, locatorRootName)
		baseRootIDs[locatorRootName] = locatorBaseRoot
	}
	preflight := c.columnStoreCompactionRootDescriptorPreflight(state, rootNames, baseRootIDs)
	if err := ctx.Err(); err != nil {
		_ = deltaIter.Close()
		if locatorIter != nil {
			_ = locatorIter.Close()
		}
		return stats, true, cleanupWave(err)
	}
	publishResources := mergedStableResources
	mergedStableResources = nil
	orderedInputs := []backenddb.StorageMaintenanceRootDeltaPublishInput{{
		BaseRoot:                    state.baseRoot,
		Iter:                        deltaIter,
		StoragePolicy:               policy,
		DurableResources:            publishResources,
		DurableResourceRequirements: durableRequirements,
	}}
	if locatorIter != nil {
		orderedInputs = append(orderedInputs, backenddb.StorageMaintenanceRootDeltaPublishInput{
			BaseRoot:      locatorBaseRoot,
			Iter:          locatorIter,
			StoragePolicy: locatorPolicy,
		})
	}
	unlock, err := c.lockMutationWithOptionalTimeout(ctx, mutationLockTimeout)
	if err != nil {
		if publishResources != nil {
			publishResources.Release()
			publishResources = nil
		}
		_ = deltaIter.Close()
		if locatorIter != nil {
			_ = locatorIter.Close()
		}
		return stats, true, cleanupWave(err)
	}
	defer unlock.Unlock()
	newSystemRoot, rootIDs, err := runTypedStorageCompactionPublish(
		func() {
			if publishResources != nil {
				publishResources.Release()
				publishResources = nil
			}
			_ = deltaIter.Close()
			if locatorIter != nil {
				_ = locatorIter.Close()
			}
		},
		func() (uint64, []uint64, error) {
			return c.db.PublishOrderedRootDeltaGroupWithPreflightMaintenanceSystemDeltaBuilder(
				storagemaintenance.ColumnAssetRewritePlan(),
				orderedInputs,
				preflight,
				func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
					return c.buildColumnAssetRewriteSystemDeltaIteratorForMeta(state.meta, updatedMeta, state.baseCommitSeq, state.baseSystemRoot, rootNames, baseRootIDs, rootIDs)
				},
			)
		},
	)
	if closeStatePtr != nil && *closeStatePtr != nil {
		(*closeStatePtr)()
		*closeStatePtr = nil
	}
	if err != nil {
		if columnAssetRewritePublishFailedBeforeApply(err) {
			return stats, true, cleanupWave(err)
		}
		return stats, true, err
	}
	if len(rootIDs) != len(rootNames) || rootIDs[0] == 0 {
		return stats, true, unexpectedOrderedRootCountError(state.meta.Name, len(rootNames), len(rootIDs))
	}

	stats.PhysicalBytesRead = physBytesRead
	stats.RowsScanned = totalRows
	stats.RowsCompacted = combinedPrepared.RowCount
	stats.Compacted = true
	stats.Commits = 1
	stats.NewGeneration = manifest.Identity.Generation
	stats.ManifestRoot = rootIDs[0]
	stats.SystemRoot = newSystemRoot
	stats.ManifestRecordsAfter = len(manifest.Records)
	stats.PartsAfter = len(waveItems)
	stats.MutationPartsAfter = 0
	stats.AssetsPublished = len(combinedPrepared.Assets)
	stats.AggregateMetadataPublished = columnStoreCompactionAggregateMetadataAssets(combinedPrepared.Assets)
	stats.PublishedRefs = columnStoreCompactionPreparedRefs(combinedPrepared.Assets)
	stats.SupersededRefs = supersededRefs
	nextCatalog := cloneCatalogWithRootUpdates(state.catalog, updatedMeta, rootNames, rootIDs)
	c.setMeta(updatedMeta)
	c.rememberCatalogAtSystemRoot(newSystemRoot, nextCatalog)
	c.noteWriteDomainCatalog(newSystemRoot, nextCatalog)
	c.invalidateTypedGraphPublication()
	return stats, true, nil
}

func globalSortPartMatchesSortKey(partSortKeys []ColumnSortKey, sortNames []string, sortDirs []ColumnSortDirection) bool {
	if len(partSortKeys) < len(sortNames) {
		return false
	}
	for i, name := range sortNames {
		if partSortKeys[i].Column != name {
			return false
		}
		if partSortKeys[i].effectiveDirection() != sortDirs[i] {
			return false
		}
	}
	return true
}

func (c *Collection) sampleGlobalSortSplitters(
	ctx context.Context,
	state columnStoreCompactionState,
	view columnPhysicalScanSnapshotView,
	typedRefsByGen map[uint64]columnManifestAssetRefForScan,
	allTypedFields []TypedStorageField,
	sortNames []string,
	sortFields []TypedStorageField,
	sortDirs []ColumnSortDirection,
	numBuckets int,
	readIntegrity ColumnAssetReadIntegrity,
	explicitMemBudget int64,
) ([][]globalSortKeyAtom, []int, error) {
	if len(view.AssetRefs) == 0 {
		return nil, nil, nil
	}
	numParts := len(view.AssetRefs)
	samplesPerPart := (numBuckets*32 + numParts - 1) / numParts
	if samplesPerPart < 16 {
		samplesPerPart = 16
	}
	maxPerPart := globalSortMaxSamplesTotal / numParts
	if maxPerPart < 4 {
		maxPerPart = 4
	}
	if samplesPerPart > maxPerPart {
		samplesPerPart = maxPerPart
	}
	if samplesPerPart > 2048 {
		samplesPerPart = 2048
	}

	dictModes := make(map[string]typedColumnAdapterDictionaryMode, len(sortFields))
	for i, f := range sortFields {
		if f.ValueType == ColumnStoreValueString {
			dictModes[sortNames[i]] = typedColumnAdapterDictionaryMode{ValuesByCode: true}
		}
	}
	adapterOpts := typedColumnAdapterOptions{
		Fields:          allTypedFields,
		SchemaVersion:   uint32(state.cfg.SchemaHash),
		DictionaryModes: dictModes,
	}

	workers := resolveGlobalSortScatterWorkers(explicitMemBudget, numParts)

	type partBoundsInfo struct {
		assetIdx int
		gen      uint64
		hasRows  bool
		okSorted bool
		minKey   []globalSortKeyAtom
		maxKey   []globalSortKeyAtom
	}
	partBounds := make([]partBoundsInfo, numParts)
	perWorkerSamples := make([][][]globalSortKeyAtom, workers)
	var nextIdx atomic.Int64
	var errMu sync.Mutex
	var firstErr error
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	setErr := func(err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		errMu.Unlock()
		cancel()
	}

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func(workerID int) {
			defer wg.Done()
			rc, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, readIntegrity)
			if err != nil {
				setErr(err)
				return
			}
			rc.operationLocal = c.nativeOperationLocalReads
			rc.returnViews = true
			rc.setCipherBound(view.cipher, view.cipherBound)
			defer func() { _ = rc.close() }()

			var rawScratch []byte
			scanDst := make(map[string][]int64, len(sortNames))
			var scanColNames []string
			batch := ProjectedColumnBatch{
				Columns: make([]ProjectedColumnSlice, len(sortNames)),
			}
			var skipCols []bool
			for ci, sf := range sortFields {
				if sf.ValueType == ColumnStoreValueUint64 {
					if skipCols == nil {
						skipCols = make([]bool, len(sortNames))
					}
					skipCols[ci] = true
				}
			}
			var (
				u64Cols    [][]uint64
				u64Scratch uint64SortColDecodeScratch
			)
			if skipCols != nil {
				u64Cols = make([][]uint64, len(sortNames))
			}
			var localSamples [][]globalSortKeyAtom

			for {
				if workCtx.Err() != nil {
					return
				}
				idx := int(nextIdx.Add(1) - 1)
				if idx >= numParts {
					break
				}
				physical := view.AssetRefs[idx]
				if physical.Reason == ColumnPublishOperationDelete {
					continue
				}
				typedRef, ok := typedRefsByGen[physical.Ref.Generation]
				if !ok {
					setErr(fmt.Errorf("collections: global sort-merge missing typed_column_part for generation=%d", physical.Ref.Generation))
					return
				}
				raw, err := rc.read(typedRef.Ref, rawScratch)
				if err != nil {
					setErr(err)
					return
				}
				rawScratch = raw

				part, rowCount, _, err := typedColumnAdapterParseProjectedPartWithLocators(adapterOpts, raw, false)
				if err != nil {
					setErr(err)
					return
				}
				if rowCount == 0 {
					continue
				}
				batch.Rows = rowCount
				if _, _, err := typedColumnAdapterDecodeProjectedBatchWithMaskOptionsAndSkip(
					part, sortNames, sortFields, skipCols, scanDst, &scanColNames, nil, &batch, false, false, false, false,
				); err != nil {
					setErr(err)
					return
				}
				for ci := range sortNames {
					if skipCols != nil && skipCols[ci] {
						u64Cols[ci], err = decodeUint64SortColFromPartInto(u64Cols[ci], part, sortNames[ci], rowCount, &u64Scratch)
						if err != nil {
							setErr(err)
							return
						}
					}
				}
				take := samplesPerPart
				if take > rowCount {
					take = rowCount
				}
				if take < 2 && rowCount >= 2 {
					take = 2
				}
				numSortCols := len(sortNames)
				atomSlab := make([]globalSortKeyAtom, take*numSortCols)
				sortedOK := skipCols == nil &&
					len(part.Part.Descriptor.SortKey) >= len(sortNames) &&
					part.Part.Descriptor.SortKey[0].Column == sortNames[0] &&
					globalSortPartMatchesSortKey(columnSortKeysFromTypedColumnSortKeys(part.Part.Descriptor.SortKey), sortNames, sortDirs)
				if sortedOK {
					for ci := range sortNames {
						if batch.Columns[ci].Valid != nil {
							sortedOK = false
							break
						}
					}
				}
				var prevTup []globalSortKeyAtom
				for s := 0; s < take; s++ {
					var r int
					if take == 1 {
						r = 0
					} else {
						r = (s * (rowCount - 1)) / (take - 1)
					}
					off := s * numSortCols
					tup := atomSlab[off : off+numSortCols : off+numSortCols]
					for ci := range sortNames {
						if skipCols != nil && skipCols[ci] {
							tup[ci] = globalSortKeyAtom{isUint64: true, u64: u64Cols[ci][r]}
							continue
						}
						atom, aErr := globalSortAtomFromProjectedSlice(&batch.Columns[ci], sortFields[ci].ValueType, r)
						if aErr != nil {
							setErr(aErr)
							return
						}
						tup[ci] = atom
					}
					if sortedOK && prevTup != nil && compareGlobalSortKey(prevTup, tup, sortDirs) > 0 {
						sortedOK = false
					}
					prevTup = tup
					localSamples = append(localSamples, tup)
				}
				partBounds[idx] = partBoundsInfo{
					assetIdx: idx,
					gen:      physical.Ref.Generation,
					hasRows:  true,
					okSorted: sortedOK,
					minKey:   atomSlab[:numSortCols:numSortCols],
					maxKey:   atomSlab[(take-1)*numSortCols : take*numSortCols : take*numSortCols],
				}
			}
			perWorkerSamples[workerID] = localSamples
		}(w)
	}
	wg.Wait()
	if firstErr != nil {
		return nil, nil, firstErr
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}

	// Check whether all non-empty parts are internally sorted by sortKey and
	// have strictly disjoint SortKey ranges (max[i] < min[i+1]).
	ordered := make([]partBoundsInfo, 0, numParts)
	allSorted := true
	for _, pb := range partBounds {
		if !pb.hasRows {
			continue
		}
		if !pb.okSorted {
			allSorted = false
			break
		}
		ordered = append(ordered, pb)
	}
	var disjointOrder []int
	if allSorted && len(ordered) > 0 {
		sort.Slice(ordered, func(i, j int) bool {
			if cmp := compareGlobalSortKey(ordered[i].minKey, ordered[j].minKey, sortDirs); cmp != 0 {
				return cmp < 0
			}
			if cmp := compareGlobalSortKey(ordered[i].maxKey, ordered[j].maxKey, sortDirs); cmp != 0 {
				return cmp < 0
			}
			return ordered[i].gen < ordered[j].gen
		})
		disjoint := true
		for i := 0; i < len(ordered)-1; i++ {
			if compareGlobalSortKey(ordered[i].maxKey, ordered[i+1].minKey, sortDirs) >= 0 {
				disjoint = false
				break
			}
		}
		if disjoint {
			disjointOrder = make([]int, len(ordered))
			for i, pb := range ordered {
				disjointOrder[i] = pb.assetIdx
			}
		}
	}

	if numBuckets <= 1 {
		return nil, disjointOrder, nil
	}

	totalSamples := 0
	for _, ls := range perWorkerSamples {
		totalSamples += len(ls)
	}
	if totalSamples < numBuckets {
		return nil, disjointOrder, nil
	}
	samples := make([][]globalSortKeyAtom, 0, totalSamples)
	for _, ls := range perWorkerSamples {
		samples = append(samples, ls...)
	}
	sort.Slice(samples, func(i, j int) bool {
		return compareGlobalSortKey(samples[i], samples[j], sortDirs) < 0
	})

	splitters := make([][]globalSortKeyAtom, 0, numBuckets-1)
	for b := 1; b < numBuckets; b++ {
		idx := (b * len(samples)) / numBuckets
		if idx >= len(samples) {
			idx = len(samples) - 1
		}
		cand := samples[idx]
		if len(splitters) == 0 || compareGlobalSortKey(splitters[len(splitters)-1], cand, sortDirs) < 0 {
			splitters = append(splitters, cand)
		}
	}
	return splitters, disjointOrder, nil
}

func (c *Collection) partitionInsertOnlyPartsToSpill(
	ctx context.Context,
	state columnStoreCompactionState,
	view columnPhysicalScanSnapshotView,
	typedRefsByGen map[uint64]columnManifestAssetRefForScan,
	colRoutes []insertOnlyColumnRoute,
	expectedRowCols int,
	typedFields []TypedStorageField,
	sortColIdxInTyped []int,
	sortDirs []ColumnSortDirection,
	splitters [][]globalSortKeyAtom,
	writers []*globalSortSpillBucketWriter,
	readIntegrity ColumnAssetReadIntegrity,
	explicitMemBudget int64,
) (int64, error) {
	numParts := len(view.AssetRefs)
	bucketCount := len(writers)
	typedDictModes := typedColumnValuesByCodeDictionaryModes(typedFields)
	splitterPlan := newGlobalSortSplitterPlan(splitters, sortDirs)

	workers := resolveGlobalSortScatterWorkers(explicitMemBudget, numParts)
	maxFramePayload := resolveGlobalSortSpillMaxFramePayloadBytes()

	var nextIdx atomic.Int64
	var totalBytes atomic.Int64
	var errMu sync.Mutex
	var firstErr error
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	setErr := func(err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		errMu.Unlock()
		cancel()
	}

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func(workerID int) {
			defer wg.Done()
			readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, readIntegrity)
			if err != nil {
				setErr(err)
				return
			}
			readCache.operationLocal = c.nativeOperationLocalReads
			readCache.returnViews = true
			readCache.setCipherBound(view.cipher, view.cipherBound)
			defer func() { _ = readCache.close() }()

			typedReadCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, readIntegrity)
			if err != nil {
				setErr(err)
				return
			}
			typedReadCache.operationLocal = c.nativeOperationLocalReads
			typedReadCache.returnViews = true
			typedReadCache.setCipherBound(view.cipher, view.cipherBound)
			defer func() { _ = typedReadCache.close() }()

			typedCache := typedColumnPartReconstructionCache{
				ReadCache:  &typedReadCache,
				Refs:       typedRefsByGen,
				RefsLoaded: true,
			}

			var rawScratch []byte
			var partBuf globalSortTypedPartBuffer
			defer partBuf.resetRefs()
			var partIDs globalSortPartIDs
			perBucketRefs := make([][]spillRowRef, bucketCount)
			keyBuf := make([]globalSortKeyAtom, len(sortColIdxInTyped))
			var col0StrLookup globalSortPartCol0StringLookup
			var chunkRaw []byte
			var encodeScratch globalSortSpillEncodeScratch

			for {
				if workCtx.Err() != nil {
					return
				}
				idx := int(nextIdx.Add(1) - 1)
				if idx >= numParts {
					return
				}
				assetRef := view.AssetRefs[idx]
				if assetRef.Reason == ColumnPublishOperationDelete {
					continue
				}
				ref := assetRef.Ref

				partIDs.reset()
				var rowAssetVals [][]columnDeclaredValue
				var physBytes int64
				var rowCount int

				// Fast path for encoded-ID physical assets with zero inline row columns.
				usedFastIDs := false
				if expectedRowCols == 0 && view.Config.Enabled && view.Config.ActiveManifest != nil {
					raw, err := readCache.read(ref, rawScratch)
					if err != nil {
						setErr(fmt.Errorf("collections: global sort-merge read generation=%d part_id=%d: %w", ref.Generation, ref.PartID, err))
						return
					}
					rawScratch = raw
					physBytes = int64(len(raw))
					meta, ok, err := parseColumnPhysicalAssetEncodedIDMeta(raw, ref, &view, assetRef.Reason)
					if err != nil {
						setErr(fmt.Errorf("collections: global sort-merge decode generation=%d part_id=%d: %w", ref.Generation, ref.PartID, err))
						return
					}
					if ok {
						if meta.RowCount > 0 && meta.Operation == ColumnPublishOperationDelete {
							setErr(errors.New("collections: unexpected delete row during global sort-merge"))
							return
						}
						rowCount = meta.RowCount
						if rowCount > 0 {
							if meta.IsDenseIDRange {
								partIDs.isDenseRange = true
								partIDs.baseID = meta.BaseID
							} else if meta.IsFixedIDBlocksZSTD {
								idArena, err := decodeColumnPhysicalFixedIDBlocksIntoArena(workCtx, raw, meta.FixedIDBlocks)
								if err != nil {
									if workCtx.Err() != nil {
										return
									}
									setErr(fmt.Errorf("collections: global sort-merge decode generation=%d part_id=%d: %w", ref.Generation, ref.PartID, err))
									return
								}
								partIDs.fixedWidth = meta.IDWidth
								partIDs.arena = idArena
							} else {
								partIDs.fixedWidth = meta.IDWidth
								need := rowCount * meta.IDWidth
								if cap(partIDs.arena) < need {
									partIDs.arena = make([]byte, need)
								} else {
									partIDs.arena = partIDs.arena[:need]
								}
								copy(partIDs.arena, meta.FixedIDBytes)
							}
						}
						usedFastIDs = true
					}
				}
				if !usedFastIDs {
					subView := view
					subView.AssetRefs = view.AssetRefs[idx : idx+1]
					var genTyped []columnManifestAssetRefForScan
					if tref, ok := typedRefsByGen[ref.Generation]; ok {
						genTyped = []columnManifestAssetRefForScan{tref}
					}
					subView.TypedColumnPartRefs = genTyped
					diag, err := c.scanColumnPhysicalRowsInSnapshotView(subView, columnPhysicalScanRequest{
						ReadIntegrity: readIntegrity,
						ReadCache:     &readCache,
						ShouldCancel:  func() bool { return workCtx.Err() != nil },
						Visitor: func(row columnPhysicalScanRowView) error {
							if row.Operation == ColumnPublishOperationDelete {
								return errors.New("collections: unexpected delete row during global sort-merge")
							}
							if len(row.Values) != expectedRowCols {
								return fmt.Errorf("collections: global sort-merge row values=%d want %d", len(row.Values), expectedRowCols)
							}
							if err := partIDs.appendID(row.ID); err != nil {
								return err
							}
							if expectedRowCols > 0 {
								cloned := make([]columnDeclaredValue, expectedRowCols)
								for ci := range cloned {
									cloneColumnDeclaredValueInto(&cloned[ci], row.Values[ci])
								}
								rowAssetVals = append(rowAssetVals, cloned)
							}
							rowCount++
							return nil
						},
					})
					if err != nil {
						setErr(err)
						return
					}
					physBytes = diag.PhysicalBytesScanned
				}
				totalBytes.Add(physBytes)
				if rowCount == 0 {
					continue
				}

				if err := c.loadInsertOnlyPointerFreePart(state, ref.Generation, typedFields, typedDictModes, &typedCache, &partBuf); err != nil {
					setErr(err)
					return
				}
				if rowCount > partBuf.rows {
					partBuf.resetRefs()
					setErr(fmt.Errorf("collections: global sort-merge row_count=%d > typed_column_part rows=%d", rowCount, partBuf.rows))
					return
				}

				for b := range perBucketRefs {
					perBucketRefs[b] = perBucketRefs[b][:0]
				}
				if len(splitters) == 0 {
					if !partBuf.hasRowByPrimaryID {
						refs0 := slices.Grow(perBucketRefs[0], rowCount)
						for physRow := 0; physRow < rowCount; physRow++ {
							refs0 = append(refs0, spillRowRef{physRow: uint32(physRow), partRow: uint32(physRow)})
						}
						perBucketRefs[0] = refs0
					} else {
						refs0 := slices.Grow(perBucketRefs[0], rowCount)
						for physRow := 0; physRow < rowCount; physRow++ {
							partRow, err := partBuf.resolveRow(physRow)
							if err != nil {
								partBuf.resetRefs()
								setErr(err)
								return
							}
							refs0 = append(refs0, spillRowRef{physRow: uint32(physRow), partRow: uint32(partRow)})
						}
						perBucketRefs[0] = refs0
					}
				} else {
					var strLookupPtr *globalSortPartCol0StringLookup
					if splitterPlan.col0Kind == 3 {
						c0 := &partBuf.columns[sortColIdxInTyped[0]]
						if c0.kind == gsPartColString && len(c0.dictByCode) > 0 {
							col0StrLookup.build(&splitterPlan, c0.dictByCode)
							strLookupPtr = &col0StrLookup
						}
					}
					identityRows := !partBuf.hasRowByPrimaryID
					for physRow := 0; physRow < rowCount; physRow++ {
						partRow := physRow
						if !identityRows {
							var err error
							partRow, err = partBuf.resolveRow(physRow)
							if err != nil {
								partBuf.resetRefs()
								setErr(err)
								return
							}
						}
						b, bErr := splitterPlan.findBucketFastWithStrLookup(&partBuf, sortColIdxInTyped, partRow, keyBuf, strLookupPtr)
						if bErr != nil {
							partBuf.resetRefs()
							setErr(bErr)
							return
						}
						perBucketRefs[b] = append(perBucketRefs[b], spillRowRef{physRow: uint32(physRow), partRow: uint32(partRow)})
					}
				}

				partEstBytes := estimateGlobalSortTypedPartBufferBytes(&partBuf) + estimateGlobalSortRowAssetValsBytes(rowAssetVals) + int64(len(partIDs.arena))
				for step := 0; step < bucketCount; step++ {
					b := (workerID + step) % bucketCount
					refs := perBucketRefs[b]
					if len(refs) == 0 {
						continue
					}
					var chunksWritten int
					chunkRaw, chunksWritten, err = writeGlobalSortScatterBucketSpillChunks(
						writers[b],
						chunkRaw,
						maxFramePayload,
						partEstBytes,
						state.cfg.Columns,
						colRoutes,
						&partIDs,
						rowAssetVals,
						&partBuf,
						refs,
						&encodeScratch,
					)
					if err != nil {
						partBuf.resetRefs()
						setErr(err)
						return
					}
					globalSortMergePhase1ScatterSpillChunks.Add(int64(chunksWritten))
				}
				partBuf.resetRefs()
			}
		}(w)
	}
	wg.Wait()
	if firstErr != nil {
		return totalBytes.Load(), firstErr
	}
	return totalBytes.Load(), ctx.Err()
}

const (
	scatterPreflightColTypedDictStr uint8 = iota + 1
	scatterPreflightColFallbackStr
	scatterPreflightColNullableFixed
	scatterPreflightColDeclaredVal
)

type scatterSpillPreflightCol struct {
	kind          uint8
	route         insertOnlyColumnRoute
	genBase       int
	dictLen       int
	nullable      bool
	fixedWidth    int64
	strMapIdx     int
	hasNonPresent bool
	uniqueCount   uint32
}

// borrowGlobalSortTypedPartValue returns a read-only columnDeclaredValue for
// (colIdx, partRow) without cloning variable-width slices from gsPartColFallback.
// Callers must not mutate any returned slice. If a fallback value stores its
// string in StringBytes, borrowGlobalSortTypedPartValue leaves StringBytes intact
// so preflight sizing preserves cloneColumnDeclaredValueInto normalization without
// copying payload bytes.
func borrowGlobalSortTypedPartValue(partBuf *globalSortTypedPartBuffer, colIdx, partRow int, dst *columnDeclaredValue) error {
	c := &partBuf.columns[colIdx]
	if c.kind == gsPartColFallback {
		*dst = c.fallbackVals[partRow]
		return nil
	}
	return partBuf.writeValueAt(colIdx, partRow, dst)
}

type scatterSpillPreflightPlan struct {
	baseHeaderBytes  int64
	fixedPerRowBytes int64
	varIDs           bool
	totalDictCodes   int
	strMapCount      int
	dynCols          []scatterSpillPreflightCol
}

func buildScatterSpillPreflightPlan(
	cols []ColumnStoreColumn,
	colRoutes []insertOnlyColumnRoute,
	partIDs *globalSortPartIDs,
	partBuf *globalSortTypedPartBuffer,
) scatterSpillPreflightPlan {
	plan := scatterSpillPreflightPlan{
		baseHeaderBytes: 4, // uint32 row count
	}
	if partBuf != nil && len(partBuf.retainedLocators) > 0 {
		plan.baseHeaderBytes += 1
		plan.fixedPerRowBytes += 8
	}
	if partIDs != nil {
		if partIDs.isDenseRange {
			plan.fixedPerRowBytes += 9
		} else if partIDs.fixedWidth > 0 {
			w := int64(partIDs.fixedWidth)
			plan.fixedPerRowBytes += uvarintEncodedLen(uint64(w)) + w
		} else {
			plan.varIDs = true
		}
	}

	for ci := range cols {
		vt := cols[ci].ValueType
		route := colRoutes[ci]
		var tc *globalSortTypedPartCol
		if route.isTyped && partBuf != nil && route.srcIdx < len(partBuf.columns) {
			tc = &partBuf.columns[route.srcIdx]
		}
		if vt == ColumnStoreValueString {
			plan.baseHeaderBytes += 5 // allPresent byte + uint32 dict count
			if tc != nil && len(tc.dictByCode) > 0 && (tc.kind == gsPartColString || (tc.kind == gsPartColNullableScalar && tc.scalarType == typedColumnCompactScalarString)) {
				nullable := tc.kind == gsPartColNullableScalar
				dictLen := len(tc.dictByCode)
				plan.dynCols = append(plan.dynCols, scatterSpillPreflightCol{
					kind:     scatterPreflightColTypedDictStr,
					route:    route,
					genBase:  plan.totalDictCodes,
					dictLen:  dictLen,
					nullable: nullable,
				})
				plan.totalDictCodes += dictLen
			} else {
				plan.dynCols = append(plan.dynCols, scatterSpillPreflightCol{
					kind:      scatterPreflightColFallbackStr,
					route:     route,
					strMapIdx: plan.strMapCount,
					nullable:  true,
				})
				plan.strMapCount++
			}
			continue
		}

		if tc != nil {
			switch tc.kind {
			case gsPartColInt64, gsPartColUint64, gsPartColFloat64:
				plan.baseHeaderBytes++
				plan.fixedPerRowBytes += 8
				continue
			case gsPartColInt32, gsPartColUint32, gsPartColFloat32, gsPartColInt64Float32:
				plan.baseHeaderBytes++
				plan.fixedPerRowBytes += 4
				continue
			case gsPartColInt16, gsPartColUint16:
				plan.baseHeaderBytes++
				plan.fixedPerRowBytes += 2
				continue
			case gsPartColInt8, gsPartColUint8, gsPartColBool:
				plan.baseHeaderBytes++
				plan.fixedPerRowBytes++
				continue
			case gsPartColNullableScalar:
				var fixedWidth int64
				switch string(vt) {
				case "int64", "double":
					fixedWidth = 8
				case "float32":
					fixedWidth = 4
				case "bool":
					fixedWidth = 1
				}
				if fixedWidth > 0 {
					plan.baseHeaderBytes++ // allPresent mode byte
					plan.dynCols = append(plan.dynCols, scatterSpillPreflightCol{
						kind:       scatterPreflightColNullableFixed,
						route:      route,
						nullable:   true,
						fixedWidth: fixedWidth,
					})
					continue
				}
			}
		}

		// General columnar path in encodeGlobalSortSpillChunkAt writes mode=2 +
		// encodeDeclaredValueBinary per row.
		plan.baseHeaderBytes++
		plan.dynCols = append(plan.dynCols, scatterSpillPreflightCol{
			kind:  scatterPreflightColDeclaredVal,
			route: route,
		})
	}
	return plan
}

// selectNextGlobalSortScatterSpillSpan scans refs[start:] incrementally and
// returns the largest non-empty span [start:end] whose preflight encoded size
// fits within maxFramePayload (charging each distinct dictionary entry once per
// span and charging nullable fixed-width values only when present). It fails
// closed before allocation if row start alone exceeds the 31-bit wire limit
// (0x7fffffff).
func selectNextGlobalSortScatterSpillSpan(
	plan *scatterSpillPreflightPlan,
	partIDs *globalSortPartIDs,
	rowAssetVals [][]columnDeclaredValue,
	partBuf *globalSortTypedPartBuffer,
	refs []spillRowRef,
	start int,
	maxFramePayload int64,
	encodeScratch *globalSortSpillEncodeScratch,
) (int, int64, error) {
	epoch := encodeScratch.nextPreflightEpoch(plan.totalDictCodes)
	preflightGen := encodeScratch.preflightGen
	preflightCode := encodeScratch.preflightCode
	strMaps := encodeScratch.preparePreflightStrMaps(plan.strMapCount)
	if plan.strMapCount > 0 {
		defer encodeScratch.clearPreflightStrMaps()
	}
	for di := range plan.dynCols {
		plan.dynCols[di].hasNonPresent = false
		plan.dynCols[di].uniqueCount = 0
	}

	var idOffsets []uint32
	if plan.varIDs && partIDs != nil {
		idOffsets = partIDs.offsets
	}
	var dv columnDeclaredValue

	spanBytes := plan.baseHeaderBytes
	end := start
	for i := start; i < len(refs); i++ {
		ref := refs[i]
		rowsInSpan := i - start + 1
		rowDelta := plan.fixedPerRowBytes
		if plan.varIDs && int(ref.physRow)+1 < len(idOffsets) {
			idLen := int64(idOffsets[ref.physRow+1] - idOffsets[ref.physRow])
			rowDelta += uvarintEncodedLen(uint64(idLen)) + idLen
		}

		for di := range plan.dynCols {
			dc := &plan.dynCols[di]
			switch dc.kind {
			case scatterPreflightColNullableFixed:
				tc := &partBuf.columns[dc.route.srcIdx]
				pr := ref.partRow
				if tc.nulls[pr] || tc.defaults[pr] {
					if !dc.hasNonPresent {
						dc.hasNonPresent = true
						rowDelta += int64(rowsInSpan)
					} else {
						rowDelta++
					}
					continue
				}
				if dc.hasNonPresent {
					rowDelta++
				}
				rowDelta += dc.fixedWidth
			case scatterPreflightColTypedDictStr:
				tc := &partBuf.columns[dc.route.srcIdx]
				pr := ref.partRow
				if dc.nullable && (tc.nulls[pr] || tc.defaults[pr]) {
					if !dc.hasNonPresent {
						dc.hasNonPresent = true
						rowDelta += int64(rowsInSpan)
					} else {
						rowDelta++
					}
					continue
				}
				if dc.hasNonPresent {
					rowDelta++
				}
				sc := tc.i64[pr]
				var localCode uint32
				if uint64(sc) < uint64(dc.dictLen) {
					slot := dc.genBase + int(sc)
					if preflightGen[slot] != epoch {
						preflightGen[slot] = epoch
						localCode = dc.uniqueCount
						preflightCode[slot] = localCode
						dc.uniqueCount++
						sLen := int64(len(tc.dictByCode[sc]))
						rowDelta += uvarintEncodedLen(uint64(sLen)) + sLen
					} else {
						localCode = preflightCode[slot]
					}
				}
				rowDelta += uvarintEncodedLen(uint64(localCode))
			case scatterPreflightColFallbackStr:
				if dc.route.isTyped && partBuf != nil && dc.route.srcIdx < len(partBuf.columns) {
					if err := borrowGlobalSortTypedPartValue(partBuf, dc.route.srcIdx, int(ref.partRow), &dv); err != nil {
						return 0, 0, err
					}
				} else if !dc.route.isTyped && len(rowAssetVals) > 0 {
					dv = rowAssetVals[ref.physRow][dc.route.srcIdx]
				} else {
					dv = columnDeclaredValue{}
				}
				if !dv.Present || dv.Null {
					if !dc.hasNonPresent {
						dc.hasNonPresent = true
						rowDelta += int64(rowsInSpan)
					} else {
						rowDelta++
					}
					continue
				}
				if dc.hasNonPresent {
					rowDelta++
				}
				seen := strMaps[dc.strMapIdx]
				var localCode uint32
				var ok bool
				if dv.StringBytes != nil {
					localCode, ok = seen[string(dv.StringBytes)]
					if !ok {
						localCode = dc.uniqueCount
						seen[string(dv.StringBytes)] = localCode
						dc.uniqueCount++
						sLen := int64(len(dv.StringBytes))
						rowDelta += uvarintEncodedLen(uint64(sLen)) + sLen
					}
				} else {
					localCode, ok = seen[dv.String]
					if !ok {
						localCode = dc.uniqueCount
						seen[dv.String] = localCode
						dc.uniqueCount++
						sLen := int64(len(dv.String))
						rowDelta += uvarintEncodedLen(uint64(sLen)) + sLen
					}
				}
				rowDelta += uvarintEncodedLen(uint64(localCode))
			case scatterPreflightColDeclaredVal:
				if dc.route.isTyped && partBuf != nil && dc.route.srcIdx < len(partBuf.columns) {
					if err := borrowGlobalSortTypedPartValue(partBuf, dc.route.srcIdx, int(ref.partRow), &dv); err != nil {
						return 0, 0, err
					}
				} else if !dc.route.isTyped && len(rowAssetVals) > 0 {
					dv = rowAssetVals[ref.physRow][dc.route.srcIdx]
				} else {
					dv = columnDeclaredValue{}
				}
				rowDelta += encodedDeclaredValueBinarySize(dv)
			}
		}

		nextBytes := spanBytes + rowDelta
		if rowsInSpan == 1 {
			if _, err := encodeGlobalSortSpillFrameHeader(nextBytes, false); err != nil {
				return 0, 0, err
			}
			spanBytes = nextBytes
			end = i + 1
			if spanBytes >= maxFramePayload {
				break
			}
			continue
		}
		if nextBytes > maxFramePayload {
			break
		}
		spanBytes = nextBytes
		end = i + 1
	}
	return end, spanBytes, nil
}

func writeGlobalSortScatterBucketSpillChunks(
	writer *globalSortSpillBucketWriter,
	chunkRaw []byte,
	maxFramePayload int64,
	partEstBytes int64,
	cols []ColumnStoreColumn,
	colRoutes []insertOnlyColumnRoute,
	partIDs *globalSortPartIDs,
	rowAssetVals [][]columnDeclaredValue,
	partBuf *globalSortTypedPartBuffer,
	refs []spillRowRef,
	encodeScratch *globalSortSpillEncodeScratch,
) ([]byte, int, error) {
	if len(refs) == 0 {
		return chunkRaw, 0, nil
	}
	if maxFramePayload <= 0 || maxFramePayload > globalSortSpillMaxFramePayloadBytes {
		maxFramePayload = globalSortSpillMaxFramePayloadBytes
	}
	if encodeScratch == nil {
		encodeScratch = &globalSortSpillEncodeScratch{}
	}

	baseEst := int64(estimateGlobalSortSpillChunkBytes(cols, partIDs, len(refs)))
	needPreflight := baseEst < 0 || baseEst > maxFramePayload || partEstBytes > maxFramePayload
	var plan scatterSpillPreflightPlan
	if needPreflight {
		plan = buildScatterSpillPreflightPlan(cols, colRoutes, partIDs, partBuf)
	}

	chunksWritten := 0
	for start := 0; start < len(refs); {
		end := len(refs)
		if needPreflight {
			var err error
			end, _, err = selectNextGlobalSortScatterSpillSpan(&plan, partIDs, rowAssetVals, partBuf, refs, start, maxFramePayload, encodeScratch)
			if err != nil {
				return chunkRaw, chunksWritten, err
			}
		}
		for {
			subRefs := refs[start:end]
			var err error
			chunkRaw, err = encodeGlobalSortSpillChunkAt(chunkRaw, 4, cols, colRoutes, partIDs, rowAssetVals, partBuf, subRefs, encodeScratch)
			if err != nil {
				return chunkRaw, chunksWritten, err
			}
			rawPayload := chunkRaw[4:]
			payloadLen := int64(len(rawPayload))
			if payloadLen > maxFramePayload && end-start > 1 {
				end = start + shrinkGlobalSortSpillBatchCount(end-start, payloadLen, maxFramePayload)
				continue
			}
			hdrVal, err := encodeGlobalSortSpillFrameHeader(payloadLen, false)
			if err != nil {
				return chunkRaw, chunksWritten, err
			}
			framed := chunkRaw
			compressed := false
			if len(rawPayload) >= globalSortSpillMinCompressBytes {
				if maxEnc := s2.MaxEncodedLen(len(rawPayload)); maxEnc > 0 && int64(maxEnc) <= math.MaxInt-4 {
					encodeScratch.compBuf = growGlobalSortByteBuf(encodeScratch.compBuf, 4+maxEnc)
					comp := s2.Encode(encodeScratch.compBuf[4:4+maxEnc], rawPayload)
					if shouldAcceptGlobalSortSpillCompressed(len(rawPayload), len(comp)) {
						compHdr, err := encodeGlobalSortSpillFrameHeader(int64(len(comp)), true)
						if err != nil {
							return chunkRaw, chunksWritten, err
						}
						if &comp[0] != &encodeScratch.compBuf[4] {
							encodeScratch.compBuf = growGlobalSortByteBuf(encodeScratch.compBuf, 4+len(comp))
							copy(encodeScratch.compBuf[4:], comp)
						}
						framed = encodeScratch.compBuf[:4+len(comp)]
						hdrVal = compHdr
						compressed = true
					}
				}
			}
			binary.LittleEndian.PutUint32(framed[:4], hdrVal)
			if err := writer.appendPreFramedChunk(framed, compressed, len(subRefs)); err != nil {
				return chunkRaw, chunksWritten, err
			}
			chunkRaw = maybeReleaseOversizedSpillBuf(chunkRaw, maxFramePayload)
			encodeScratch.compBuf = maybeReleaseOversizedSpillBuf(encodeScratch.compBuf, maxFramePayload)
			chunksWritten++
			start = end
			break
		}
	}
	return chunkRaw, chunksWritten, nil
}

func estimateGlobalSortTotalInputBytes(
	assetRefs []columnManifestAssetRefForScan,
	typedRefsByGen map[uint64]columnManifestAssetRefForScan,
	cols []ColumnStoreColumn,
) int64 {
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
			fixedRowBytes += 256
		}
	}
	var totalRows, totalPhysBytes, totalTypedBytes int64
	for _, ar := range assetRefs {
		if ar.Reason == ColumnPublishOperationDelete {
			continue
		}
		totalRows += int64(ar.Rows)
		if ar.Ref.Length > 0 {
			totalPhysBytes += ar.Ref.Length
		}
		if tref, ok := typedRefsByGen[ar.Ref.Generation]; ok && tref.Ref.Length > 0 {
			totalTypedBytes += tref.Ref.Length
		}
	}
	if totalRows == 0 {
		return 0
	}
	est := totalRows*(fixedRowBytes+16) + totalTypedBytes*2 + totalPhysBytes*4
	if est <= 0 {
		return math.MaxInt64
	}
	return est
}

func appendGlobalSortRefsToCompactBucket(
	bucket *compactSortBucket,
	partIDs *globalSortPartIDs,
	rowAssetVals [][]columnDeclaredValue,
	colRoutes []insertOnlyColumnRoute,
	partBuf *globalSortTypedPartBuffer,
	refs []spillRowRef,
	scratch *globalSortSpillEncodeScratch,
) error {
	n := len(refs)
	if n == 0 {
		return nil
	}
	bucket.declaredStrCopyBytesValid = false
	if scratch == nil {
		scratch = &globalSortSpillEncodeScratch{}
	}
	baseRows := bucket.rows

	if partIDs.isDenseRange {
		need := n * 8
		if uint64(len(bucket.idArena))+uint64(need) > math.MaxUint32 {
			return fmt.Errorf("collections: global sort-merge in-mem bucket id arena exceeds uint32 capacity")
		}
		baseIDOff := len(bucket.idArena)
		bucket.idArena = slices.Grow(bucket.idArena, need)[:baseIDOff+need]
		bucket.idOffsets = slices.Grow(bucket.idOffsets, n)
		baseID := partIDs.baseID
		out := bucket.idArena[baseIDOff:]
		for i, ref := range refs {
			off := i * 8
			binary.BigEndian.PutUint64(out[off:off+8], baseID+uint64(ref.physRow))
			bucket.idOffsets = append(bucket.idOffsets, uint32(baseIDOff+off+8))
		}
	} else if partIDs.fixedWidth > 0 {
		w := partIDs.fixedWidth
		need := n * w
		if uint64(len(bucket.idArena))+uint64(need) > math.MaxUint32 {
			return fmt.Errorf("collections: global sort-merge in-mem bucket id arena exceeds uint32 capacity")
		}
		baseIDOff := len(bucket.idArena)
		bucket.idArena = slices.Grow(bucket.idArena, need)[:baseIDOff+need]
		bucket.idOffsets = slices.Grow(bucket.idOffsets, n)
		out := bucket.idArena[baseIDOff:]
		arena := partIDs.arena
		for i, ref := range refs {
			srcOff := int(ref.physRow) * w
			dstOff := i * w
			copy(out[dstOff:dstOff+w], arena[srcOff:srcOff+w])
			bucket.idOffsets = append(bucket.idOffsets, uint32(baseIDOff+dstOff+w))
		}
	} else {
		arena := partIDs.arena
		offsets := partIDs.offsets
		var addBytes uint64
		for _, ref := range refs {
			addBytes += uint64(offsets[ref.physRow+1] - offsets[ref.physRow])
		}
		if uint64(len(bucket.idArena))+addBytes > math.MaxUint32 {
			return fmt.Errorf("collections: global sort-merge in-mem bucket id arena exceeds uint32 capacity")
		}
		bucket.idArena = slices.Grow(bucket.idArena, int(addBytes))
		bucket.idOffsets = slices.Grow(bucket.idOffsets, n)
		for _, ref := range refs {
			start := offsets[ref.physRow]
			end := offsets[ref.physRow+1]
			bucket.idArena = append(bucket.idArena, arena[start:end]...)
			bucket.idOffsets = append(bucket.idOffsets, uint32(len(bucket.idArena)))
		}
	}

	fillPresentFlags := func(col *compactBucketColumn) {
		if col.flags == nil {
			return
		}
		baseF := len(col.flags)
		col.flags = slices.Grow(col.flags, n)[:baseF+n]
		dstF := col.flags[baseF:]
		for i := range dstF {
			dstF[i] = compactFlagPresent
		}
	}

	var dv columnDeclaredValue
	for ci := range bucket.cols {
		col := &bucket.cols[ci]
		route := colRoutes[ci]
		vt := col.spec.ValueType

		if vt == ColumnStoreValueString {
			fastMapped := false
			if route.isTyped {
				tc := &partBuf.columns[route.srcIdx]
				if len(tc.dictByCode) > 0 {
					switch tc.kind {
					case gsPartColString:
						fastMapped = true
						fillPresentFlags(col)
						dictLen := len(tc.dictByCode)
						epoch := scratch.nextRemapEpoch(dictLen)
						codeRemap := scratch.codeRemap
						codeRemapGen := scratch.codeRemapGen
						srcVals := tc.i64
						srcDict := tc.dictByCode
						baseC := len(col.codes)
						col.codes = slices.Grow(col.codes, n)[:baseC+n]
						dstCodes := col.codes[baseC:]
						for i, ref := range refs {
							srcCode := srcVals[ref.partRow]
							if uint64(srcCode) >= uint64(dictLen) {
								return fmt.Errorf("collections: typed-column adapter row %d column %q: missing dictionary value for code %d", ref.partRow, tc.colName, srcCode)
							}
							if codeRemapGen[srcCode] != epoch {
								codeRemapGen[srcCode] = epoch
								dstCode, _, err := col.strDict.intern([]byte(srcDict[srcCode]))
								if err != nil {
									return err
								}
								codeRemap[srcCode] = dstCode
								dstCodes[i] = dstCode
							} else {
								dstCodes[i] = codeRemap[srcCode]
							}
						}
					case gsPartColNullableScalar:
						if tc.scalarType == typedColumnCompactScalarString {
							fastMapped = true
							dictLen := len(tc.dictByCode)
							epoch := scratch.nextRemapEpoch(dictLen)
							codeRemap := scratch.codeRemap
							codeRemapGen := scratch.codeRemapGen
							srcVals := tc.i64
							srcNulls := tc.nulls
							srcDefaults := tc.defaults
							srcDict := tc.dictByCode
							baseC := len(col.codes)
							col.codes = slices.Grow(col.codes, n)[:baseC+n]
							dstCodes := col.codes[baseC:]
							for i, ref := range refs {
								pr := ref.partRow
								if srcNulls[pr] {
									col.ensureFlags(baseRows + i)
									col.flags = append(col.flags, compactFlagNull)
									dstCodes[i] = 0
									continue
								}
								if srcDefaults[pr] {
									col.ensureFlags(baseRows + i)
									col.flags = append(col.flags, compactFlagMissing)
									dstCodes[i] = 0
									continue
								}
								if col.flags != nil {
									col.flags = append(col.flags, compactFlagPresent)
								}
								srcCode := srcVals[pr]
								if uint64(srcCode) >= uint64(dictLen) {
									return fmt.Errorf("collections: typed-column adapter row %d column %q: missing dictionary value for code %d", pr, tc.colName, srcCode)
								}
								if codeRemapGen[srcCode] != epoch {
									codeRemapGen[srcCode] = epoch
									dstCode, _, err := col.strDict.intern([]byte(srcDict[srcCode]))
									if err != nil {
										return err
									}
									codeRemap[srcCode] = dstCode
									dstCodes[i] = dstCode
								} else {
									dstCodes[i] = codeRemap[srcCode]
								}
							}
						}
					}
				}
			}
			if !fastMapped {
				baseC := len(col.codes)
				col.codes = slices.Grow(col.codes, n)[:baseC+n]
				dstCodes := col.codes[baseC:]
				for i, ref := range refs {
					if route.isTyped {
						if err := partBuf.writeValueAt(route.srcIdx, int(ref.partRow), &dv); err != nil {
							return err
						}
					} else {
						dv = rowAssetVals[ref.physRow][route.srcIdx]
					}
					if !dv.Present || dv.Null {
						col.ensureFlags(baseRows + i)
						if !dv.Present {
							col.flags = append(col.flags, compactFlagMissing)
						} else {
							col.flags = append(col.flags, compactFlagNull)
						}
						dstCodes[i] = 0
						continue
					}
					if col.flags != nil {
						col.flags = append(col.flags, compactFlagPresent)
					}
					dstCode, _, err := col.strDict.intern([]byte(dv.String))
					if err != nil {
						return err
					}
					dstCodes[i] = dstCode
				}
			}
			continue
		}

		if route.isTyped {
			tc := &partBuf.columns[route.srcIdx]
			switch tc.kind {
			case gsPartColInt64:
				fillPresentFlags(col)
				base := len(col.i64)
				col.i64 = slices.Grow(col.i64, n)[:base+n]
				dst := col.i64[base:]
				srcVals := tc.i64
				for i, ref := range refs {
					dst[i] = srcVals[ref.partRow]
				}
				continue
			case gsPartColInt64Float64:
				fillPresentFlags(col)
				base := len(col.f64)
				col.f64 = slices.Grow(col.f64, n)[:base+n]
				dst := col.f64[base:]
				srcVals := tc.i64
				for i, ref := range refs {
					dst[i] = math.Float64frombits(uint64(srcVals[ref.partRow]))
				}
				continue
			case gsPartColInt32:
				fillPresentFlags(col)
				base := len(col.i32)
				col.i32 = slices.Grow(col.i32, n)[:base+n]
				dst := col.i32[base:]
				srcVals := tc.i32
				for i, ref := range refs {
					dst[i] = srcVals[ref.partRow]
				}
				continue
			case gsPartColInt16:
				fillPresentFlags(col)
				base := len(col.i16)
				col.i16 = slices.Grow(col.i16, n)[:base+n]
				dst := col.i16[base:]
				srcVals := tc.i16
				for i, ref := range refs {
					dst[i] = srcVals[ref.partRow]
				}
				continue
			case gsPartColInt8:
				fillPresentFlags(col)
				base := len(col.i8)
				col.i8 = slices.Grow(col.i8, n)[:base+n]
				dst := col.i8[base:]
				srcVals := tc.i8
				for i, ref := range refs {
					dst[i] = srcVals[ref.partRow]
				}
				continue
			case gsPartColUint64:
				fillPresentFlags(col)
				base := len(col.u64)
				col.u64 = slices.Grow(col.u64, n)[:base+n]
				dst := col.u64[base:]
				srcVals := tc.u64
				for i, ref := range refs {
					dst[i] = srcVals[ref.partRow]
				}
				continue
			case gsPartColUint32:
				fillPresentFlags(col)
				base := len(col.u32)
				col.u32 = slices.Grow(col.u32, n)[:base+n]
				dst := col.u32[base:]
				srcVals := tc.u32
				for i, ref := range refs {
					dst[i] = srcVals[ref.partRow]
				}
				continue
			case gsPartColUint16:
				fillPresentFlags(col)
				base := len(col.u16)
				col.u16 = slices.Grow(col.u16, n)[:base+n]
				dst := col.u16[base:]
				srcVals := tc.u16
				for i, ref := range refs {
					dst[i] = srcVals[ref.partRow]
				}
				continue
			case gsPartColUint8:
				fillPresentFlags(col)
				base := len(col.u8)
				col.u8 = slices.Grow(col.u8, n)[:base+n]
				dst := col.u8[base:]
				srcVals := tc.u8
				for i, ref := range refs {
					dst[i] = srcVals[ref.partRow]
				}
				continue
			case gsPartColFloat64:
				fillPresentFlags(col)
				base := len(col.f64)
				col.f64 = slices.Grow(col.f64, n)[:base+n]
				dst := col.f64[base:]
				srcVals := tc.f64
				for i, ref := range refs {
					dst[i] = srcVals[ref.partRow]
				}
				continue
			case gsPartColFloat32:
				fillPresentFlags(col)
				base := len(col.f32)
				col.f32 = slices.Grow(col.f32, n)[:base+n]
				dst := col.f32[base:]
				srcVals := tc.f32
				for i, ref := range refs {
					dst[i] = srcVals[ref.partRow]
				}
				continue
			case gsPartColInt64Float32:
				fillPresentFlags(col)
				base := len(col.f32)
				col.f32 = slices.Grow(col.f32, n)[:base+n]
				dst := col.f32[base:]
				srcVals := tc.i64
				for i, ref := range refs {
					raw := srcVals[ref.partRow]
					if uint64(raw) > uint64(^uint32(0)) {
						return fmt.Errorf("collections: typed-column adapter row %d column %q: float32 encoded bits %d outside uint32", ref.partRow, tc.colName, raw)
					}
					dst[i] = math.Float32frombits(uint32(raw))
				}
				continue
			case gsPartColBool:
				fillPresentFlags(col)
				base := len(col.bools)
				col.bools = slices.Grow(col.bools, n)[:base+n]
				dst := col.bools[base:]
				srcVals := tc.i64
				for i, ref := range refs {
					raw := srcVals[ref.partRow]
					if uint64(raw) > 1 {
						return fmt.Errorf("collections: typed-column adapter row %d column %q: bool encoded value %d outside 0/1", ref.partRow, tc.colName, raw)
					}
					dst[i] = raw != 0
				}
				continue
			case gsPartColNullableScalar:
				switch vt {
				case ColumnStoreValueInt64, ColumnStoreValueDouble, ColumnStoreValueFloat32, ColumnStoreValueBool:
					srcNulls := tc.nulls
					srcDefaults := tc.defaults
					srcVals := tc.i64
					for i, ref := range refs {
						pr := ref.partRow
						if srcNulls[pr] || srcDefaults[pr] {
							col.ensureFlags(baseRows + i)
							if srcNulls[pr] {
								col.flags = append(col.flags, compactFlagNull)
							} else {
								col.flags = append(col.flags, compactFlagMissing)
							}
							switch vt {
							case ColumnStoreValueInt64:
								col.i64 = append(col.i64, 0)
							case ColumnStoreValueDouble:
								col.f64 = append(col.f64, 0)
							case ColumnStoreValueFloat32:
								col.f32 = append(col.f32, 0)
							case ColumnStoreValueBool:
								col.bools = append(col.bools, false)
							}
							continue
						}
						if col.flags != nil {
							col.flags = append(col.flags, compactFlagPresent)
						}
						switch vt {
						case ColumnStoreValueInt64:
							col.i64 = append(col.i64, srcVals[pr])
						case ColumnStoreValueDouble:
							col.f64 = append(col.f64, math.Float64frombits(uint64(srcVals[pr])))
						case ColumnStoreValueFloat32:
							raw := srcVals[pr]
							if uint64(raw) > uint64(^uint32(0)) {
								return fmt.Errorf("collections: typed-column adapter row %d column %q: float32 encoded bits %d outside uint32", pr, tc.colName, raw)
							}
							col.f32 = append(col.f32, math.Float32frombits(uint32(raw)))
						case ColumnStoreValueBool:
							raw := srcVals[pr]
							if uint64(raw) > 1 {
								return fmt.Errorf("collections: typed-column adapter row %d column %q: bool encoded value %d outside 0/1", pr, tc.colName, raw)
							}
							col.bools = append(col.bools, raw != 0)
						}
					}
					continue
				}
			}
		}

		// General path for non-typed columns and remaining fallback types.
		for i, ref := range refs {
			if route.isTyped {
				if err := partBuf.writeValueAt(route.srcIdx, int(ref.partRow), &dv); err != nil {
					return err
				}
			} else {
				dv = rowAssetVals[ref.physRow][route.srcIdx]
			}
			if !col.isCompactScalar() {
				col.appendFallback(dv)
				continue
			}
			if !dv.Present || dv.Null {
				col.ensureFlags(baseRows + i)
				if !dv.Present {
					col.flags = append(col.flags, compactFlagMissing)
				} else {
					col.flags = append(col.flags, compactFlagNull)
				}
				switch vt {
				case ColumnStoreValueInt64:
					col.i64 = append(col.i64, 0)
				case ColumnStoreValueInt32:
					col.i32 = append(col.i32, 0)
				case ColumnStoreValueInt16:
					col.i16 = append(col.i16, 0)
				case ColumnStoreValueInt8:
					col.i8 = append(col.i8, 0)
				case ColumnStoreValueUint64:
					col.u64 = append(col.u64, 0)
				case ColumnStoreValueUint32:
					col.u32 = append(col.u32, 0)
				case ColumnStoreValueUint16:
					col.u16 = append(col.u16, 0)
				case ColumnStoreValueUint8:
					col.u8 = append(col.u8, 0)
				case ColumnStoreValueDouble:
					col.f64 = append(col.f64, 0)
				case ColumnStoreValueFloat32:
					col.f32 = append(col.f32, 0)
				case ColumnStoreValueBool:
					col.bools = append(col.bools, false)
				}
				continue
			}
			if col.flags != nil {
				col.flags = append(col.flags, compactFlagPresent)
			}
			switch vt {
			case ColumnStoreValueInt64:
				col.i64 = append(col.i64, dv.Int64)
			case ColumnStoreValueInt32:
				col.i32 = append(col.i32, dv.Int32)
			case ColumnStoreValueInt16:
				col.i16 = append(col.i16, dv.Int16)
			case ColumnStoreValueInt8:
				col.i8 = append(col.i8, dv.Int8)
			case ColumnStoreValueUint64:
				col.u64 = append(col.u64, dv.Uint64)
			case ColumnStoreValueUint32:
				col.u32 = append(col.u32, dv.Uint32)
			case ColumnStoreValueUint16:
				col.u16 = append(col.u16, dv.Uint16)
			case ColumnStoreValueUint8:
				col.u8 = append(col.u8, dv.Uint8)
			case ColumnStoreValueDouble:
				col.f64 = append(col.f64, dv.Double)
			case ColumnStoreValueFloat32:
				col.f32 = append(col.f32, dv.Float32)
			case ColumnStoreValueBool:
				col.bools = append(col.bools, dv.Bool)
			}
		}
	}

	if partBuf != nil && len(partBuf.retainedLocators) > 0 {
		if len(bucket.retainedLocators) != baseRows {
			return fmt.Errorf("collections: global sort-merge in-mem bucket retained_locator len=%d want %d", len(bucket.retainedLocators), baseRows)
		}
		bucket.retainedLocators = slices.Grow(bucket.retainedLocators, n)[:baseRows+n]
		dstLocs := bucket.retainedLocators[baseRows:]
		srcLocs := partBuf.retainedLocators
		for i, ref := range refs {
			dstLocs[i] = srcLocs[ref.partRow]
		}
	} else if len(bucket.retainedLocators) > 0 {
		return fmt.Errorf("collections: global sort-merge in-mem source part missing retained locators (bucket already has %d)", len(bucket.retainedLocators))
	}

	bucket.rows += n
	return nil
}

func (c *Collection) partitionInsertOnlyPartsInMemory(
	ctx context.Context,
	state columnStoreCompactionState,
	view columnPhysicalScanSnapshotView,
	typedRefsByGen map[uint64]columnManifestAssetRefForScan,
	colRoutes []insertOnlyColumnRoute,
	expectedRowCols int,
	typedFields []TypedStorageField,
	sortColIdxInTyped []int,
	sortDirs []ColumnSortDirection,
	splitters [][]globalSortKeyAtom,
	bucketCount int,
	readIntegrity ColumnAssetReadIntegrity,
	explicitMemBudget int64,
	inMemBudget int64,
) ([]*compactSortBucket, int64, error) {
	numParts := len(view.AssetRefs)
	typedDictModes := typedColumnValuesByCodeDictionaryModes(typedFields)
	splitterPlan := newGlobalSortSplitterPlan(splitters, sortDirs)
	workers := resolveGlobalSortScatterWorkers(explicitMemBudget, numParts)

	buckets := make([]*compactSortBucket, bucketCount)
	bucketMu := make([]sync.Mutex, bucketCount)
	for b := 0; b < bucketCount; b++ {
		buckets[b] = newCompactSortBucket(state.cfg.Columns, 0)
	}

	var nextIdx atomic.Int64
	var totalBytes atomic.Int64
	var totalInMemBytes atomic.Int64
	for b := 0; b < bucketCount; b++ {
		totalInMemBytes.Add(buckets[b].capacityBytes())
	}
	var errMu sync.Mutex
	var firstErr error
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	setErr := func(err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		errMu.Unlock()
		cancel()
	}

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func(workerID int) {
			defer wg.Done()
			readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, readIntegrity)
			if err != nil {
				setErr(err)
				return
			}
			readCache.operationLocal = c.nativeOperationLocalReads
			readCache.returnViews = true
			readCache.setCipherBound(view.cipher, view.cipherBound)
			defer func() { _ = readCache.close() }()

			typedReadCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, readIntegrity)
			if err != nil {
				setErr(err)
				return
			}
			typedReadCache.operationLocal = c.nativeOperationLocalReads
			typedReadCache.returnViews = true
			typedReadCache.setCipherBound(view.cipher, view.cipherBound)
			defer func() { _ = typedReadCache.close() }()

			typedCache := typedColumnPartReconstructionCache{
				ReadCache:  &typedReadCache,
				Refs:       typedRefsByGen,
				RefsLoaded: true,
			}

			var rawScratch []byte
			var partBuf globalSortTypedPartBuffer
			defer partBuf.resetRefs()
			var partIDs globalSortPartIDs
			var livePartBytes int64
			releasePartBytes := func() {
				if livePartBytes != 0 {
					totalInMemBytes.Add(-livePartBytes)
					livePartBytes = 0
				}
			}
			defer releasePartBytes()
			reconcilePartBytes := func(target int64) bool {
				delta := target - livePartBytes
				livePartBytes = target
				if delta == 0 {
					return true
				}
				if delta > 0 {
					// Revert livePartBytes tracking if atomic reservation fails so
					// deferred releasePartBytes subtracts only what was actually held.
					if !reserveGlobalSortInMemBytes(&totalInMemBytes, inMemBudget, delta) {
						livePartBytes -= delta
						return false
					}
					return true
				}
				totalInMemBytes.Add(delta)
				return true
			}
			perBucketRefs := make([][]spillRowRef, bucketCount)
			keyBuf := make([]globalSortKeyAtom, len(sortColIdxInTyped))
			var col0StrLookup globalSortPartCol0StringLookup
			var encodeScratch globalSortSpillEncodeScratch

			for {
				if workCtx.Err() != nil {
					return
				}
				if inMemBudget > 0 && totalInMemBytes.Load() > inMemBudget {
					setErr(errGlobalSortInMemBudgetExceeded)
					return
				}
				idx := int(nextIdx.Add(1) - 1)
				if idx >= numParts {
					return
				}
				assetRef := view.AssetRefs[idx]
				if assetRef.Reason == ColumnPublishOperationDelete {
					continue
				}
				ref := assetRef.Ref

				// Pre-reserve staging capacity before physicalID decode and typed part load;
				// reconciled against exact backing capacities after decode.
				var typedRefLen int64
				if tref, ok := typedRefsByGen[ref.Generation]; ok && tref.Ref.Length > 0 {
					typedRefLen = tref.Ref.Length
				}
				var physRefLen int64
				if ref.Length > 0 {
					physRefLen = ref.Length
				}
				prePartBytes := physRefLen*2 + typedRefLen*2
				if prePartBytes < 0 {
					prePartBytes = math.MaxInt64
				}
				if !reconcilePartBytes(prePartBytes) {
					setErr(errGlobalSortInMemBudgetExceeded)
					return
				}

				partIDs.reset()
				var rowAssetVals [][]columnDeclaredValue
				var physBytes int64
				var rowCount int

				usedFastIDs := false
				if expectedRowCols == 0 && view.Config.Enabled && view.Config.ActiveManifest != nil {
					raw, err := readCache.read(ref, rawScratch)
					if err != nil {
						setErr(fmt.Errorf("collections: global sort-merge read generation=%d part_id=%d: %w", ref.Generation, ref.PartID, err))
						return
					}
					rawScratch = raw
					physBytes = int64(len(raw))
					meta, ok, err := parseColumnPhysicalAssetEncodedIDMeta(raw, ref, &view, assetRef.Reason)
					if err != nil {
						setErr(fmt.Errorf("collections: global sort-merge decode generation=%d part_id=%d: %w", ref.Generation, ref.PartID, err))
						return
					}
					if ok {
						if meta.RowCount > 0 && meta.Operation == ColumnPublishOperationDelete {
							setErr(errors.New("collections: unexpected delete row during global sort-merge"))
							return
						}
						rowCount = meta.RowCount
						if rowCount > 0 {
							if meta.IsDenseIDRange {
								partIDs.isDenseRange = true
								partIDs.baseID = meta.BaseID
							} else if meta.IsFixedIDBlocksZSTD {
								idArena, err := decodeColumnPhysicalFixedIDBlocksIntoArena(workCtx, raw, meta.FixedIDBlocks)
								if err != nil {
									if workCtx.Err() != nil {
										return
									}
									setErr(fmt.Errorf("collections: global sort-merge decode generation=%d part_id=%d: %w", ref.Generation, ref.PartID, err))
									return
								}
								partIDs.fixedWidth = meta.IDWidth
								partIDs.arena = idArena
							} else {
								partIDs.fixedWidth = meta.IDWidth
								need := rowCount * meta.IDWidth
								if cap(partIDs.arena) < need {
									partIDs.arena = make([]byte, need)
								} else {
									partIDs.arena = partIDs.arena[:need]
								}
								copy(partIDs.arena, meta.FixedIDBytes)
							}
						}
						usedFastIDs = true
					}
				}
				if !usedFastIDs {
					subView := view
					subView.AssetRefs = view.AssetRefs[idx : idx+1]
					var genTyped []columnManifestAssetRefForScan
					if tref, ok := typedRefsByGen[ref.Generation]; ok {
						genTyped = []columnManifestAssetRefForScan{tref}
					}
					subView.TypedColumnPartRefs = genTyped
					diag, err := c.scanColumnPhysicalRowsInSnapshotView(subView, columnPhysicalScanRequest{
						ReadIntegrity: readIntegrity,
						ReadCache:     &readCache,
						ShouldCancel:  func() bool { return workCtx.Err() != nil },
						Visitor: func(row columnPhysicalScanRowView) error {
							if row.Operation == ColumnPublishOperationDelete {
								return errors.New("collections: unexpected delete row during global sort-merge")
							}
							if len(row.Values) != expectedRowCols {
								return fmt.Errorf("collections: global sort-merge row values=%d want %d", len(row.Values), expectedRowCols)
							}
							if err := partIDs.appendID(row.ID); err != nil {
								return err
							}
							if expectedRowCols > 0 {
								cloned := make([]columnDeclaredValue, expectedRowCols)
								for ci := range cloned {
									cloneColumnDeclaredValueInto(&cloned[ci], row.Values[ci])
								}
								rowAssetVals = append(rowAssetVals, cloned)
							}
							rowCount++
							return nil
						},
					})
					if err != nil {
						setErr(err)
						return
					}
					physBytes = diag.PhysicalBytesScanned
				}
				totalBytes.Add(physBytes)
				if rowCount == 0 {
					continue
				}

				if err := c.loadInsertOnlyPointerFreePart(state, ref.Generation, typedFields, typedDictModes, &typedCache, &partBuf); err != nil {
					setErr(err)
					return
				}
				rowAssetBytes := estimateGlobalSortRowAssetValsBytes(rowAssetVals)
				actualPartBytes := estimateGlobalSortTypedPartBufferBytes(&partBuf) + int64(cap(partIDs.arena)) + int64(cap(partIDs.offsets))*4 + rowAssetBytes + estimateGlobalSortPerBucketRefsBytes(perBucketRefs)
				if !reconcilePartBytes(actualPartBytes) {
					partBuf.resetRefs()
					setErr(errGlobalSortInMemBudgetExceeded)
					return
				}
				if rowCount > partBuf.rows {
					partBuf.resetRefs()
					setErr(fmt.Errorf("collections: global sort-merge row_count=%d > typed_column_part rows=%d", rowCount, partBuf.rows))
					return
				}

				for b := range perBucketRefs {
					perBucketRefs[b] = perBucketRefs[b][:0]
				}
				if len(splitters) == 0 {
					if !partBuf.hasRowByPrimaryID {
						refs0 := slices.Grow(perBucketRefs[0], rowCount)
						for physRow := 0; physRow < rowCount; physRow++ {
							refs0 = append(refs0, spillRowRef{physRow: uint32(physRow), partRow: uint32(physRow)})
						}
						perBucketRefs[0] = refs0
					} else {
						refs0 := slices.Grow(perBucketRefs[0], rowCount)
						for physRow := 0; physRow < rowCount; physRow++ {
							partRow, err := partBuf.resolveRow(physRow)
							if err != nil {
								releasePartBytes()
								partBuf.resetRefs()
								setErr(err)
								return
							}
							refs0 = append(refs0, spillRowRef{physRow: uint32(physRow), partRow: uint32(partRow)})
						}
						perBucketRefs[0] = refs0
					}
				} else {
					var strLookupPtr *globalSortPartCol0StringLookup
					if splitterPlan.col0Kind == 3 {
						c0 := &partBuf.columns[sortColIdxInTyped[0]]
						if c0.kind == gsPartColString && len(c0.dictByCode) > 0 {
							col0StrLookup.build(&splitterPlan, c0.dictByCode)
							strLookupPtr = &col0StrLookup
						}
					}
					identityRows := !partBuf.hasRowByPrimaryID
					for physRow := 0; physRow < rowCount; physRow++ {
						partRow := physRow
						if !identityRows {
							var err error
							partRow, err = partBuf.resolveRow(physRow)
							if err != nil {
								releasePartBytes()
								partBuf.resetRefs()
								setErr(err)
								return
							}
						}
						b, bErr := splitterPlan.findBucketFastWithStrLookup(&partBuf, sortColIdxInTyped, partRow, keyBuf, strLookupPtr)
						if bErr != nil {
							releasePartBytes()
							partBuf.resetRefs()
							setErr(bErr)
							return
						}
						perBucketRefs[b] = append(perBucketRefs[b], spillRowRef{physRow: uint32(physRow), partRow: uint32(partRow)})
					}
				}

				// Reconcile retained spillRowRef slice capacities after partitioning.
				actualPartBytes = estimateGlobalSortTypedPartBufferBytes(&partBuf) + int64(cap(partIDs.arena)) + int64(cap(partIDs.offsets))*4 + rowAssetBytes + estimateGlobalSortPerBucketRefsBytes(perBucketRefs)
				if !reconcilePartBytes(actualPartBytes) {
					partBuf.resetRefs()
					setErr(errGlobalSortInMemBudgetExceeded)
					return
				}

				for step := 0; step < bucketCount; step++ {
					b := (workerID + step) % bucketCount
					refs := perBucketRefs[b]
					if len(refs) == 0 {
						continue
					}
					reserveBytes := estimateGlobalSortRefsReserveBytes(state.cfg.Columns, &partIDs, rowAssetVals, colRoutes, &partBuf, refs)
					// Account for Go's slices.Grow doubling slack during append.
					if reserveBytes > math.MaxInt64/2 {
						reserveBytes = math.MaxInt64
					} else {
						reserveBytes *= 2
					}
					bucketMu[b].Lock()
					if workCtx.Err() != nil {
						bucketMu[b].Unlock()
						partBuf.resetRefs()
						return
					}
					if !reserveGlobalSortInMemBytes(&totalInMemBytes, inMemBudget, reserveBytes) {
						bucketMu[b].Unlock()
						partBuf.resetRefs()
						setErr(errGlobalSortInMemBudgetExceeded)
						return
					}
					bkt := buckets[b]
					prevBytes := bkt.capacityBytes()
					appendErr := appendGlobalSortRefsToCompactBucket(bkt, &partIDs, rowAssetVals, colRoutes, &partBuf, refs, &encodeScratch)
					bkt.recomputeEstimatedBytes()
					newBytes := bkt.capacityBytes()
					cur := totalInMemBytes.Add((newBytes - prevBytes) - reserveBytes)
					bucketMu[b].Unlock()
					if appendErr != nil {
						partBuf.resetRefs()
						setErr(appendErr)
						return
					}
					if inMemBudget > 0 && cur > inMemBudget {
						partBuf.resetRefs()
						setErr(errGlobalSortInMemBudgetExceeded)
						return
					}
				}
				partBuf.resetRefs()
			}
		}(w)
	}
	wg.Wait()
	if firstErr != nil {
		for _, b := range buckets {
			if b != nil {
				b.reset(0)
			}
		}
		return nil, totalBytes.Load(), firstErr
	}
	if err := ctx.Err(); err != nil {
		for _, b := range buckets {
			if b != nil {
				b.reset(0)
			}
		}
		return nil, totalBytes.Load(), err
	}
	return buckets, totalBytes.Load(), nil
}

func reserveGlobalSortInMemBytes(total *atomic.Int64, budget int64, delta int64) bool {
	if delta <= 0 {
		return true
	}
	if budget <= 0 {
		total.Add(delta)
		return true
	}
	for {
		cur := total.Load()
		if delta > budget || cur > budget-delta {
			return false
		}
		if total.CompareAndSwap(cur, cur+delta) {
			return true
		}
	}
}

func estimateGlobalSortRowAssetValsBytes(rowAssetVals [][]columnDeclaredValue) int64 {
	if len(rowAssetVals) == 0 {
		return 0
	}
	total := int64(cap(rowAssetVals)) * 24
	for i := range rowAssetVals {
		row := rowAssetVals[i]
		total += int64(cap(row)-len(row)) * 256
		for j := range row {
			total += estimateColumnDeclaredValueBytes(row[j])
		}
	}
	return total
}

func estimateGlobalSortPerBucketRefsBytes(perBucketRefs [][]spillRowRef) int64 {
	var total int64
	for i := range perBucketRefs {
		total += int64(cap(perBucketRefs[i])) * 8 // sizeof(spillRowRef) == 8
	}
	return total
}

func estimateGlobalSortTypedPartBufferBytes(partBuf *globalSortTypedPartBuffer) int64 {
	if partBuf == nil {
		return 0
	}
	total := int64(cap(partBuf.primaryIDs))*8 +
		int64(cap(partBuf.rowByPrimaryID))*8 +
		int64(cap(partBuf.retainedLocators))*8
	if locScan, ok := partBuf.scanDst[typedColumnAdapterRetainedLocatorColumn]; ok {
		total += int64(cap(locScan)) * 8
	}
	for i := range partBuf.columns {
		c := &partBuf.columns[i]
		total += int64(cap(c.i64)) * 8
		total += int64(cap(c.i32)) * 4
		total += int64(cap(c.i16)) * 2
		total += int64(cap(c.i8))
		total += int64(cap(c.u64)) * 8
		total += int64(cap(c.u32)) * 4
		total += int64(cap(c.u16)) * 2
		total += int64(cap(c.u8))
		total += int64(cap(c.f64)) * 8
		total += int64(cap(c.f32)) * 4
		total += int64(cap(c.nulls))
		total += int64(cap(c.defaults))
		if len(c.dictByCode) > 0 {
			total += int64(cap(c.dictByCode)) * 16
			for _, s := range c.dictByCode {
				total += int64(len(s))
			}
		}
		if len(c.revDict) > 0 {
			total += int64(len(c.revDict)) * 32
			for _, s := range c.revDict {
				total += int64(len(s))
			}
		}
		for j := range c.fallbackVals {
			total += estimateColumnDeclaredValueBytes(c.fallbackVals[j])
		}
	}
	return total
}

func estimateGlobalSortRefsReserveBytes(
	cols []ColumnStoreColumn,
	partIDs *globalSortPartIDs,
	rowAssetVals [][]columnDeclaredValue,
	colRoutes []insertOnlyColumnRoute,
	partBuf *globalSortTypedPartBuffer,
	refs []spillRowRef,
) int64 {
	n := int64(len(refs))
	if n == 0 {
		return 0
	}
	var total int64
	if partIDs.isDenseRange {
		total += n * 12 // 8B ID + 4B offset
	} else if partIDs.fixedWidth > 0 {
		total += n * int64(partIDs.fixedWidth+4)
	} else {
		offsets := partIDs.offsets
		for _, ref := range refs {
			total += int64(offsets[ref.physRow+1]-offsets[ref.physRow]) + 4
		}
	}
	for ci := range cols {
		vt := cols[ci].ValueType
		route := colRoutes[ci]
		switch vt {
		case ColumnStoreValueInt64, ColumnStoreValueUint64, ColumnStoreValueDouble:
			total += n * 8
		case ColumnStoreValueInt32, ColumnStoreValueUint32, ColumnStoreValueFloat32:
			total += n * 4
		case ColumnStoreValueInt16, ColumnStoreValueUint16:
			total += n * 2
		case ColumnStoreValueInt8, ColumnStoreValueUint8, ColumnStoreValueBool:
			total += n
		case ColumnStoreValueString:
			// Per-row conservative overhead: codes (4B) + strDict offsets (4B) + hashes (8B) + slots (4B) + flags (1B), rounded up.
			total += n * 24
			if route.isTyped && partBuf != nil && route.srcIdx < len(partBuf.columns) {
				tc := &partBuf.columns[route.srcIdx]
				if len(tc.dictByCode) > 0 && (tc.kind == gsPartColString || (tc.kind == gsPartColNullableScalar && tc.scalarType == typedColumnCompactScalarString)) {
					dictLen := len(tc.dictByCode)
					srcDict := tc.dictByCode
					srcVals := tc.i64
					srcNulls := tc.nulls
					srcDefaults := tc.defaults
					nullable := tc.kind == gsPartColNullableScalar
					for _, ref := range refs {
						pr := ref.partRow
						if nullable && (srcNulls[pr] || srcDefaults[pr]) {
							continue
						}
						if sc := srcVals[pr]; uint64(sc) < uint64(dictLen) {
							total += int64(len(srcDict[sc]))
						}
					}
				} else if len(tc.fallbackVals) > 0 {
					for _, ref := range refs {
						if int(ref.partRow) < len(tc.fallbackVals) {
							total += int64(len(tc.fallbackVals[ref.partRow].String))
						}
					}
				}
			} else if !route.isTyped && len(rowAssetVals) > 0 {
				for _, ref := range refs {
					total += int64(len(rowAssetVals[ref.physRow][route.srcIdx].String))
				}
			}
		default:
			if !route.isTyped && len(rowAssetVals) > 0 {
				for _, ref := range refs {
					total += estimateColumnDeclaredValueBytes(rowAssetVals[ref.physRow][route.srcIdx])
				}
			} else if route.isTyped && partBuf != nil && route.srcIdx < len(partBuf.columns) {
				tc := &partBuf.columns[route.srcIdx]
				if len(tc.fallbackVals) > 0 {
					for _, ref := range refs {
						if int(ref.partRow) < len(tc.fallbackVals) {
							total += estimateColumnDeclaredValueBytes(tc.fallbackVals[ref.partRow])
						} else {
							total += 256
						}
					}
				} else {
					total += n * 256
				}
			} else {
				total += n * 256
			}
		}
	}
	return total
}
