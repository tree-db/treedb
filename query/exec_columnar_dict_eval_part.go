package query

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"math/bits"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/zeebo/xxh3"
	"treedb.dev/collections"
)

// ============================================================================
// 2-Phase L2-Partitioned Same-Column Dict-Eval GROUP BY (e.g. ClickBench Q28)
// ============================================================================
//
// For single-key dictionary-encoded GROUP BY queries whose aggregates all
// depend only on the group-key column or COUNT(*) — including transformed keys
// like `REGEXP_REPLACE(Referer, ...)` with `AVG(LENGTH(Referer))`, `COUNT(*)`,
// and `MIN(Referer)` — executing via per-worker arenaGroupTables duplicates
// the entire high-cardinality hash table W times across workers and pays heavy
// cross-worker merge, string-clone, and GC overhead.
//
// This lock-free 2-phase architecture eliminates that duplication:
//   - Phase 1 (parallel per-part scan):
//       1. Counts dictionary code frequencies in a tight sequential code loop
//          (with direct dict-LUT filtering when predicates only touch keySlot,
//          bypassing matched-row slice materialization).
//       2. For transformed keys (REGEXP_REPLACE), collapses active dict codes
//          in a pooled worker-private, pointer-free 4-byte-bucket local hash
//          table (`dictEvalLocalTable`), keeping MIN/MAX strings as zero-copy
//          dict code indices during the dictionary loop.
//       3. Scatters unique per-part output keys and compact partial aggregate
//          states into 64 hash-disjoint worker-private flat byte buffers
//          (`h >> 58`) — only 64 active write streams (4 KiB of L1d cache
//          lines, 0 GC pointers) — with in-place deduplication/compaction when
//          memory pressure approaches MaxMemoryBytes or buffers grow large.
//   - Phase 2 (parallel per-partition L2-resident aggregation):
//       1. Workers dynamically claim non-empty partitions 0..63 and stream all
//          workers' flat byte buffers sequentially into a pooled, pointer-free,
//          L2-resident 4-byte-bucket table (`dictEvalPhase2Table`) using
//          in-place overwrite for shorter MIN/MAX string replacements.
//       2. Evaluates HAVING and optional bounded Top-K (ORDER BY + LIMIT)
//          directly on borrowed values per partition so rejected groups allocate
//          zero bytes, then hands surviving owned tuples to finalizeGroupedTuples.

const (
	dictEvalDefaultParts        = 64                // default L2-resident partitions for <= 32 workers (64 L1d write streams)
	dictEvalMaxParts            = 1024              // upper partition cap for 256+ core hosts
	phase1ScatterMaxWorkers     = 48                // cap Phase-1 scatter concurrency so p1Workers*numParts stays L3-resident while Phase 2 uses all cores
	maxPhase2PartTiers          = 11                // power-of-2 pool tiers covering 1..1024 partitions
	dictEvalMaxGroupsPerTbl     = 1 << 24           // 24-bit group index in 4-byte packed bucket
	dictEvalStrUnset            = math.MaxUint32    // sentinel for NULL/unset string MIN/MAX
	dictEvalStrDictRefBit       = uint32(1 << 31)   // high bit of wire strLen: low 30 bits = dictRefID (1..2^30-1), payload = 4-byte uint32 LE dictCode
	dictEvalStrMaxInline        = uint32(1<<31) - 1 // max inline string length (< dictEvalStrDictRefBit)
	dictEvalChunkPfxValid       = uint32(1 << 31)   // high bit in Phase-2 strChunk: m.pfx has been lazily loaded
	dictEvalChunkDictRef        = uint32(1 << 30)   // bit 30 in Phase-2 strChunk: entry is a dictRef (low 30 bits = refID, m.off = code)
	dictEvalChunkIdxMask        = uint32((1 << 30) - 1)
	dictEvalLocalPfxValid       = int32(1 << 30)       // bit 30 in Phase-1 local strCodes: strPrefix has been lazily loaded
	dictEvalLocalCodeMask       = int32((1 << 30) - 1) // low 30 bits of Phase-1 local strCodes: dict code index
	dictEvalPartCompactMin      = 8192
	dictEvalPartCompactBytes    = 1 << 20
	maxPooledDictEvalWorkerB    = 8 << 20 // max retained primary-slab bytes per pooled workerParts
	dictEvalTopKMaxKeep         = 65536
	dictEvalMinSpillBudgetBytes = 8 << 10 // budgets below 8 KiB cannot fit even a minimal Phase-2 table + chunk frame
	dictEvalMaxRecursiveDepth   = 4
	dictEvalSpillIOBufBytes     = 64 << 10
	dictEvalMaxOpenSpillWriters = 64
	dictEvalSubSplitParts       = 16
	dictEvalSubSplitTightParts  = 8
)

// dictEvalSpillTestHooks provides optional test-only instrumentation for
// verifying disk spill activation, recursive sub-partitioning, and temp-dir cleanup.
type dictEvalSpillTestHooks struct {
	onSpillDir func(dir string)
	onComplete func(stats dictEvalSpillTelemetry)
}

type dictEvalSpillTelemetry struct {
	spilledBytes        int64
	spilledChunks       int64
	spilledDictRefReads int64
	recursiveSplits     int64
	highDictBatches     int64
}

var dictEvalSpillHooks atomic.Pointer[dictEvalSpillTestHooks]

func mixDictEvalHash(h uint64, depth int) uint64 {
	x := h ^ (uint64(depth) * 0x9e3779b97f4a7c15)
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

func dictEvalRecordByteSize(rec []byte, stride, numStr int) (int, error) {
	strLenOff := 12 + stride*8
	hdrSize := strLenOff + numStr*4
	if len(rec) < hdrSize {
		return 0, fmt.Errorf("query: corrupt dict-eval spill record header (%d < %d)", len(rec), hdrSize)
	}
	kl := uint64(binary.LittleEndian.Uint32(rec[8:12]))
	total := uint64(hdrSize) + kl
	for si := 0; si < numStr; si++ {
		sl := binary.LittleEndian.Uint32(rec[strLenOff+si*4 : strLenOff+si*4+4])
		if sl == dictEvalStrUnset {
			continue
		}
		if (sl & dictEvalStrDictRefBit) != 0 {
			total += 4
		} else {
			total += uint64(sl)
		}
	}
	if total > uint64(len(rec)) {
		return 0, fmt.Errorf("query: truncated dict-eval spill record (%d > %d)", total, len(rec))
	}
	return int(total), nil
}

type dictEvalSpillPart struct {
	busy          bool
	spilled       bool
	path          string
	file          *os.File
	bw            *bufio.Writer
	bufBytes      int64
	recs          int64
	diskBytes     int64
	maxChunkBytes int64
}

// dictEvalSpillStore manages external hash-partitioned disk spill files for
// tryExecColumnarDictEvalPartitioned. Each spilled chunk is framed on disk as
// [uint32 LE byteLen][uint32 LE recCount][packedRecords...]. All writer/reader
// buffers and read scratch allocations are strictly accounted in curMem/peakMem
// against maxMem, and the number of simultaneously open spill writers is capped
// at maxOpenWriters with LRU flush/close eviction and O_APPEND reopen.
type dictEvalSpillStore struct {
	numParts        int
	maxOpenWriters  int
	parts           []dictEvalSpillPart
	parentDir       string
	dirMu           sync.Mutex
	dir             string
	writerMu        sync.Mutex
	writerCond      *sync.Cond
	openQueue       []int // LRU order of open spill partition indices (front=oldest, back=MRU)
	openWriters     int
	peakOpenWriters int
	writerBufSize   int
	readerBufSize   int
	curMem          *atomic.Int64
	peakMem         *atomic.Int64
	maxMem          int64
	spilledBytes    atomic.Int64
	spilledChunks   atomic.Int64
	closed          atomic.Bool
}

func newDictEvalSpillStore(numParts int, maxMem int64, curMem, peakMem *atomic.Int64, parentDir string) *dictEvalSpillStore {
	return newDictEvalSpillStoreWithMaxOpen(numParts, dictEvalMaxOpenSpillWriters, maxMem, curMem, peakMem, parentDir)
}

func newDictEvalSpillStoreWithMaxOpen(numParts, maxOpenWriters int, maxMem int64, curMem, peakMem *atomic.Int64, parentDir string) *dictEvalSpillStore {
	if numParts < 1 {
		numParts = 1
	}
	if maxOpenWriters < 1 {
		maxOpenWriters = 1
	}
	if maxOpenWriters > numParts {
		maxOpenWriters = numParts
	}
	writerBuf := dictEvalSpillIOBufBytes
	readerBuf := dictEvalSpillIOBufBytes
	if maxMem > 0 {
		perPartWriter := int(maxMem / int64(maxOpenWriters*8))
		if perPartWriter < writerBuf {
			writerBuf = perPartWriter
		}
		if writerBuf < 1024 {
			writerBuf = 0
		}
		rCap := int(maxMem / 16)
		if rCap < readerBuf {
			readerBuf = rCap
		}
		if readerBuf < 1024 {
			readerBuf = 0
		}
	}
	s := &dictEvalSpillStore{
		numParts:       numParts,
		maxOpenWriters: maxOpenWriters,
		parts:          make([]dictEvalSpillPart, numParts),
		parentDir:      parentDir,
		openQueue:      make([]int, 0, maxOpenWriters),
		writerBufSize:  writerBuf,
		readerBufSize:  readerBuf,
		curMem:         curMem,
		peakMem:        peakMem,
		maxMem:         maxMem,
	}
	s.writerCond = sync.NewCond(&s.writerMu)
	return s
}

func (s *dictEvalSpillStore) OpenWriterCount() int {
	if s == nil {
		return 0
	}
	s.writerMu.Lock()
	n := s.openWriters
	s.writerMu.Unlock()
	return n
}

func (s *dictEvalSpillStore) PeakOpenWriterCount() int {
	if s == nil {
		return 0
	}
	s.writerMu.Lock()
	n := s.peakOpenWriters
	s.writerMu.Unlock()
	return n
}

func (s *dictEvalSpillStore) removeFromOpenQueueLocked(partIdx int) {
	for i, idx := range s.openQueue {
		if idx == partIdx {
			copy(s.openQueue[i:], s.openQueue[i+1:])
			s.openQueue = s.openQueue[:len(s.openQueue)-1]
			return
		}
	}
}

func (s *dictEvalSpillStore) touchOpenQueueLocked(partIdx int) {
	for i, idx := range s.openQueue {
		if idx == partIdx {
			if i != len(s.openQueue)-1 {
				copy(s.openQueue[i:], s.openQueue[i+1:])
				s.openQueue[len(s.openQueue)-1] = partIdx
			}
			return
		}
	}
	s.openQueue = append(s.openQueue, partIdx)
}

func (s *dictEvalSpillStore) Dir() string {
	if s == nil {
		return ""
	}
	s.dirMu.Lock()
	d := s.dir
	s.dirMu.Unlock()
	return d
}

func (s *dictEvalSpillStore) ensureDir() (string, error) {
	if s.closed.Load() {
		return "", errors.New("query: dict-eval spill store closed")
	}
	s.dirMu.Lock()
	defer s.dirMu.Unlock()
	if s.closed.Load() {
		return "", errors.New("query: dict-eval spill store closed")
	}
	if s.dir != "" {
		return s.dir, nil
	}
	var (
		dir string
		err error
	)
	if s.parentDir != "" {
		dir, err = os.MkdirTemp(s.parentDir, "sub-*")
	} else {
		dir, err = os.MkdirTemp("", "treedb-dicteval-spill-*")
	}
	if err != nil {
		return "", fmt.Errorf("query: create dict-eval spill dir: %w", err)
	}
	s.dir = dir
	if hooks := dictEvalSpillHooks.Load(); hooks != nil && hooks.onSpillDir != nil {
		hooks.onSpillDir(dir)
	}
	return dir, nil
}

func (s *dictEvalSpillStore) AppendChunk(partIdx int, data []byte, recs int) error {
	if len(data) == 0 || recs <= 0 {
		return nil
	}
	if s.closed.Load() {
		return errors.New("query: dict-eval spill store closed")
	}
	if uint64(len(data)) > math.MaxUint32 || uint64(recs) > math.MaxUint32 {
		return ErrMemoryLimitExceeded
	}
	dir, err := s.ensureDir()
	if err != nil {
		return err
	}
	p := &s.parts[partIdx]

	// Acquire exclusive write ownership of partition partIdx while capping
	// simultaneously open file descriptors at s.maxOpenWriters. All disk I/O
	// (open, write, eviction flush/close) executes outside s.writerMu.
	openedNew := false
	s.writerMu.Lock()
	for {
		if s.closed.Load() {
			s.writerMu.Unlock()
			return errors.New("query: dict-eval spill store closed")
		}
		if p.busy {
			s.writerCond.Wait()
			continue
		}
		if p.file != nil {
			p.busy = true
			s.writerMu.Unlock()
			break
		}
		if s.openWriters < s.maxOpenWriters {
			s.openWriters++
			if s.openWriters > s.peakOpenWriters {
				s.peakOpenWriters = s.openWriters
			}
			p.busy = true
			openedNew = true
			s.writerMu.Unlock()
			break
		}
		// At open-writer cap: find the oldest idle open writer to evict.
		victimIdx := -1
		for _, idx := range s.openQueue {
			if !s.parts[idx].busy && s.parts[idx].file != nil {
				victimIdx = idx
				break
			}
		}
		if victimIdx < 0 {
			// All open writers are currently mid-I/O; wait for any to finish.
			s.writerCond.Wait()
			continue
		}
		v := &s.parts[victimIdx]
		s.removeFromOpenQueueLocked(victimIdx)
		v.busy = true
		vf := v.file
		vbw := v.bw
		vBufBytes := v.bufBytes
		v.file = nil
		v.bw = nil
		v.bufBytes = 0
		s.writerMu.Unlock()

		var evictErr error
		if vbw != nil {
			if err := vbw.Flush(); err != nil {
				evictErr = fmt.Errorf("query: flush evicted dict-eval spill partition %d: %w", victimIdx, err)
			}
		}
		if vf != nil {
			if err := vf.Close(); err != nil && evictErr == nil {
				evictErr = fmt.Errorf("query: close evicted dict-eval spill partition %d: %w", victimIdx, err)
			}
		}
		if vBufBytes > 0 && s.curMem != nil {
			s.curMem.Add(-vBufBytes)
		}

		s.writerMu.Lock()
		s.openWriters--
		v.busy = false
		s.writerCond.Broadcast()
		if evictErr != nil {
			s.writerMu.Unlock()
			return evictErr
		}
	}

	if openedNew {
		if !p.spilled {
			path := filepath.Join(dir, fmt.Sprintf("part_%04d.bin", partIdx))
			f, cErr := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
			if cErr != nil {
				s.writerMu.Lock()
				s.openWriters--
				p.busy = false
				s.writerCond.Broadcast()
				s.writerMu.Unlock()
				return fmt.Errorf("query: create dict-eval spill partition %d: %w", partIdx, cErr)
			}
			p.path = path
			p.file = f
			p.spilled = true
		} else {
			f, oErr := os.OpenFile(p.path, os.O_WRONLY|os.O_APPEND, 0o600)
			if oErr != nil {
				s.writerMu.Lock()
				s.openWriters--
				p.busy = false
				s.writerCond.Broadcast()
				s.writerMu.Unlock()
				return fmt.Errorf("query: reopen dict-eval spill partition %d: %w", partIdx, oErr)
			}
			p.file = f
		}
	}
	if p.bw == nil && s.writerBufSize > 0 {
		if tryReserveAtomicMem(s.curMem, s.peakMem, int64(s.writerBufSize), s.maxMem) {
			p.bw = bufio.NewWriterSize(p.file, s.writerBufSize)
			p.bufBytes = int64(s.writerBufSize)
		}
	}
	var hdr [8]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(data)))
	binary.LittleEndian.PutUint32(hdr[4:8], uint32(recs))
	var wErr error
	if p.bw != nil {
		if _, wErr = p.bw.Write(hdr[:]); wErr == nil {
			_, wErr = p.bw.Write(data)
		}
	} else {
		if _, wErr = p.file.Write(hdr[:]); wErr == nil {
			_, wErr = p.file.Write(data)
		}
	}
	if wErr == nil {
		n := int64(len(data))
		p.recs += int64(recs)
		p.diskBytes += n
		if n > p.maxChunkBytes {
			p.maxChunkBytes = n
		}
		s.spilledBytes.Add(n)
		s.spilledChunks.Add(1)
	}

	s.writerMu.Lock()
	if p.file != nil {
		s.touchOpenQueueLocked(partIdx)
	}
	p.busy = false
	s.writerCond.Broadcast()
	s.writerMu.Unlock()

	if wErr != nil {
		return fmt.Errorf("query: write dict-eval spill partition %d: %w", partIdx, wErr)
	}
	return nil
}

// DropWriterBuffers flushes and frees buffered spill writers without closing
// underlying files so Phase-1 workers can reclaim writer-buffer RAM under tight budgets.
func (s *dictEvalSpillStore) DropWriterBuffers() error {
	if s == nil {
		return nil
	}
	s.writerMu.Lock()
	for i := range s.parts {
		p := &s.parts[i]
		for p.busy {
			s.writerCond.Wait()
		}
		if s.closed.Load() {
			s.writerMu.Unlock()
			return nil
		}
		if p.bw == nil {
			continue
		}
		p.busy = true
		bw := p.bw
		freed := p.bufBytes
		p.bw = nil
		p.bufBytes = 0
		s.writerMu.Unlock()

		err := bw.Flush()
		if freed > 0 && s.curMem != nil {
			s.curMem.Add(-freed)
		}

		s.writerMu.Lock()
		p.busy = false
		s.writerCond.Broadcast()
		if err != nil {
			s.writerMu.Unlock()
			return fmt.Errorf("query: flush dict-eval spill partition %d: %w", i, err)
		}
	}
	s.writerMu.Unlock()
	return nil
}

func (s *dictEvalSpillStore) SealForRead() error {
	if s == nil {
		return nil
	}
	s.writerMu.Lock()
	for i := range s.parts {
		p := &s.parts[i]
		for p.busy {
			s.writerCond.Wait()
		}
		if s.closed.Load() {
			s.writerMu.Unlock()
			return errors.New("query: dict-eval spill store closed")
		}
		if p.bw == nil && p.file == nil {
			continue
		}
		p.busy = true
		bw := p.bw
		freed := p.bufBytes
		f := p.file
		p.bw = nil
		p.bufBytes = 0
		p.file = nil
		if f != nil {
			s.removeFromOpenQueueLocked(i)
		}
		s.writerMu.Unlock()

		var flushErr, closeErr error
		if bw != nil {
			flushErr = bw.Flush()
		}
		if f != nil {
			closeErr = f.Close()
		}
		if freed > 0 && s.curMem != nil {
			s.curMem.Add(-freed)
		}

		s.writerMu.Lock()
		if f != nil {
			s.openWriters--
		}
		p.busy = false
		s.writerCond.Broadcast()
		if flushErr != nil {
			s.writerMu.Unlock()
			return fmt.Errorf("query: flush dict-eval spill partition %d: %w", i, flushErr)
		}
		if closeErr != nil {
			s.writerMu.Unlock()
			return fmt.Errorf("query: close dict-eval spill partition %d: %w", i, closeErr)
		}
	}
	s.writerMu.Unlock()
	return nil
}

func (s *dictEvalSpillStore) HasSpilled(partIdx int) bool {
	if s == nil || partIdx < 0 || partIdx >= len(s.parts) {
		return false
	}
	return s.parts[partIdx].spilled
}

func (s *dictEvalSpillStore) PartitionRecCount(partIdx int) int64 {
	if s == nil || partIdx < 0 || partIdx >= len(s.parts) {
		return 0
	}
	return s.parts[partIdx].recs
}

func (s *dictEvalSpillStore) PartitionDiskBytes(partIdx int) int64 {
	if s == nil || partIdx < 0 || partIdx >= len(s.parts) {
		return 0
	}
	return s.parts[partIdx].diskBytes
}

func (s *dictEvalSpillStore) ForEachChunk(
	ctx context.Context,
	partIdx int,
	scratch *[]byte,
	fn func(chunk []byte, recs int) error,
) error {
	p := &s.parts[partIdx]
	if !p.spilled || p.recs == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	// Drop any prior uncharged scratch before reserving exact transient read memory.
	*scratch = nil
	readerBufBytes := s.readerBufSize
	maxFrame := p.maxChunkBytes
	var reserved int64
	if s.maxMem > 0 && s.curMem != nil {
		candidates := [...]int{readerBufBytes, 4096, 1024, 0}
		acquired := false
		lastTried := -1
		for _, cand := range candidates {
			if cand > readerBufBytes || cand == lastTried {
				continue
			}
			lastTried = cand
			need := int64(cand) + maxFrame
			if tryReserveAtomicMem(s.curMem, s.peakMem, need, s.maxMem) {
				readerBufBytes = cand
				reserved = need
				acquired = true
				break
			}
		}
		if !acquired {
			return ErrMemoryLimitExceeded
		}
		defer func() {
			*scratch = nil
			if reserved > 0 {
				s.curMem.Add(-reserved)
			}
		}()
	} else {
		defer func() {
			*scratch = nil
		}()
	}

	f, err := os.Open(p.path)
	if err != nil {
		return fmt.Errorf("query: open dict-eval spill partition %d: %w", partIdx, err)
	}
	defer func() { _ = f.Close() }()

	var r io.Reader = f
	if readerBufBytes > 0 {
		r = bufio.NewReaderSize(f, readerBufBytes)
	}
	var (
		hdr         [8]byte
		readPayload int64
	)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		_, err := io.ReadFull(r, hdr[:])
		if errors.Is(err, io.EOF) {
			if readPayload != p.diskBytes {
				return fmt.Errorf("query: truncated dict-eval spill partition %d: read %d bytes, want %d: %w", partIdx, readPayload, p.diskBytes, io.ErrUnexpectedEOF)
			}
			return nil
		}
		if err != nil {
			return fmt.Errorf("query: read dict-eval spill header: %w", err)
		}
		rawLen := binary.LittleEndian.Uint32(hdr[0:4])
		rawRecs := binary.LittleEndian.Uint32(hdr[4:8])
		if uint64(rawLen) > uint64(math.MaxInt) || int64(rawLen) > maxFrame || p.diskBytes-readPayload < int64(rawLen) {
			return fmt.Errorf("query: corrupt dict-eval spill chunk length %d (max %d, rem %d)", rawLen, maxFrame, p.diskBytes-readPayload)
		}
		n := int(rawLen)
		if n == 0 {
			continue
		}
		buf := *scratch
		if cap(buf) < n {
			*scratch = nil
			buf = make([]byte, n)
			*scratch = buf
		} else {
			buf = buf[:n]
			*scratch = buf
		}
		if _, err := io.ReadFull(r, buf); err != nil {
			return fmt.Errorf("query: read dict-eval spill chunk body: %w", err)
		}
		readPayload += int64(n)
		if err := fn(buf, int(rawRecs)); err != nil {
			return err
		}
	}
}

func (s *dictEvalSpillStore) ReleasePartition(partIdx int) {
	if s == nil || partIdx < 0 || partIdx >= len(s.parts) {
		return
	}
	p := &s.parts[partIdx]
	s.writerMu.Lock()
	for p.busy {
		s.writerCond.Wait()
	}
	freed := p.bufBytes
	p.bufBytes = 0
	p.bw = nil
	f := p.file
	p.file = nil
	if f != nil {
		s.removeFromOpenQueueLocked(partIdx)
		s.openWriters--
	}
	path := p.path
	p.path = ""
	p.spilled = false
	p.recs = 0
	p.diskBytes = 0
	p.maxChunkBytes = 0
	s.writerCond.Broadcast()
	s.writerMu.Unlock()
	if f != nil {
		_ = f.Close()
	}
	if freed > 0 && s.curMem != nil {
		s.curMem.Add(-freed)
	}
	if path != "" {
		_ = os.Remove(path)
	}
}

func (s *dictEvalSpillStore) Close() {
	if s == nil || !s.closed.CompareAndSwap(false, true) {
		return
	}
	var (
		totalFreed   int64
		filesToClose []*os.File
	)
	s.writerMu.Lock()
	s.writerCond.Broadcast()
	for i := range s.parts {
		p := &s.parts[i]
		for p.busy {
			s.writerCond.Wait()
		}
		totalFreed += p.bufBytes
		p.bufBytes = 0
		p.bw = nil
		if p.file != nil {
			filesToClose = append(filesToClose, p.file)
			p.file = nil
		}
		p.path = ""
		p.spilled = false
	}
	s.openQueue = nil
	s.openWriters = 0
	s.writerCond.Broadcast()
	s.writerMu.Unlock()
	for _, f := range filesToClose {
		_ = f.Close()
	}
	if totalFreed > 0 && s.curMem != nil {
		s.curMem.Add(-totalFreed)
	}
	s.dirMu.Lock()
	dir := s.dir
	s.dir = ""
	s.dirMu.Unlock()
	if dir != "" {
		_ = os.RemoveAll(dir)
	}
}

// partTierIndex returns the power-of-2 pool tier index in [0, maxPhase2PartTiers)
// for a valid partition count in [1, 1024], or -1 otherwise.
func partTierIndex(numParts int) int {
	if numParts <= 0 || numParts > 1024 || numParts&(numParts-1) != 0 {
		return -1
	}
	return bits.TrailingZeros(uint(numParts))
}

// phase1ScatterWorkers caps Phase-1 scan/scatter concurrency on high-core hosts
// (e.g. 192 vCPU Graviton4) so the Phase-1 scatter matrix (p1Workers * numParts)
// stays L3/TLB-resident with larger zero-copy slabs and 4x smaller Phase-2
// fan-in, while Phase 2 still runs with up to min(workers, nonEmptyParts) cores.
func phase1ScatterWorkers(workers int) int {
	if workers < 1 {
		return 1
	}
	if workers > phase1ScatterMaxWorkers {
		return phase1ScatterMaxWorkers
	}
	return workers
}

// phase2TargetParts returns max(defaultParts, nextPow2(workers*2)) capped at
// maxParts, preserving defaultParts on <= 32-core hosts while providing >= 2
// partitions per Phase-2 core on 64–192+ core machines (e.g. 512 parts for
// 192 cores = 2.67 parts/core) without blowing out Phase-1 L1d/L3/TLB budgets.
func phase2TargetParts(workers, defaultParts, maxParts int) int {
	if workers < 1 {
		workers = 1
	}
	if workers >= maxParts/2 {
		return maxParts
	}
	target := workers * 2
	if target <= defaultParts {
		return defaultParts
	}
	return 1 << bits.Len(uint(target-1))
}

func chooseDictEvalParts(workers int, maxMem int64) (numParts int, partShift uint) {
	if workers < 1 {
		workers = 1
	}
	p1Workers := phase1ScatterWorkers(workers)
	numParts = phase2TargetParts(workers, dictEvalDefaultParts, dictEvalMaxParts)
	if maxMem > 0 {
		budget := maxMem / 4
		for numParts > 16 && int64(p1Workers)*int64(numParts) > budget/512 {
			numParts >>= 1
		}
		if int64(p1Workers)*int64(numParts) > budget/512 {
			numParts = 16
			if int64(p1Workers)*16 > budget/256 {
				numParts = 1
			}
		}
	}
	partShift = uint(64 - bits.TrailingZeros(uint(numParts)))
	return numParts, partShift
}

// ============================================================================
// Shared Tiered Pooled Fixed-Size Byte Slabs (Zero Growth Memmove, 0 GC Scan)
// ============================================================================
//
// Partition staging buffers across dict-eval, dict-distinct, and global string
// COUNT(DISTINCT) append records into progressive fixed-size slabs
// (4 KiB -> 16 KiB -> 64 KiB) backed by sync.Pool of pointer-free byte arrays.
// When a slab fills up, it is sealed into a chunk list and a fresh pooled slab
// is attached — eliminating doubling reallocations and memmove copies.

const (
	dictSlabTier0Size = 4 << 10  // 4 KiB initial pooled slab
	dictSlabTier1Size = 16 << 10 // 16 KiB ramp-up pooled slab
	dictSlabTier2Size = 64 << 10 // 64 KiB steady-state pooled slab
)

const (
	dictSlabKindNone uint8 = 0 // unpooled (tight-budget small or oversized > 64 KiB)
	dictSlabKind4K   uint8 = 1
	dictSlabKind16K  uint8 = 2
	dictSlabKind64K  uint8 = 3
)

type dictPooledSlab struct {
	data []byte // len = used bytes, cap = allocated capacity
	recs int    // number of records stored in this slab
	kind uint8  // dictSlabKind*
	raw  any    // *[4096]byte | *[16384]byte | *[65536]byte (nil if unpooled)
}

var (
	dictSlabPool4K  = sync.Pool{New: func() any { return new([dictSlabTier0Size]byte) }}
	dictSlabPool16K = sync.Pool{New: func() any { return new([dictSlabTier1Size]byte) }}
	dictSlabPool64K = sync.Pool{New: func() any { return new([dictSlabTier2Size]byte) }}
)

func acquireDictSlab(wantCap int) (data []byte, kind uint8, raw any) {
	switch wantCap {
	case dictSlabTier0Size:
		p := dictSlabPool4K.Get().(*[dictSlabTier0Size]byte)
		return p[:0], dictSlabKind4K, p
	case dictSlabTier1Size:
		p := dictSlabPool16K.Get().(*[dictSlabTier1Size]byte)
		return p[:0], dictSlabKind16K, p
	case dictSlabTier2Size:
		p := dictSlabPool64K.Get().(*[dictSlabTier2Size]byte)
		return p[:0], dictSlabKind64K, p
	default:
		return make([]byte, 0, wantCap), dictSlabKindNone, nil
	}
}

func releaseDictSlab(kind uint8, raw any) {
	if raw == nil {
		return
	}
	switch kind {
	case dictSlabKind4K:
		dictSlabPool4K.Put(raw)
	case dictSlabKind16K:
		dictSlabPool16K.Put(raw)
	case dictSlabKind64K:
		dictSlabPool64K.Put(raw)
	}
}

// chooseDictSlabBounds returns (minSlabCap, maxSlabCap) for partition buffers
// given the worker count, partition count, and MaxMemoryBytes budget.
func chooseDictSlabBounds(workers, numParts int, maxMem int64) (minCap, maxCap int) {
	if maxMem <= 0 {
		return dictSlabTier0Size, dictSlabTier2Size
	}
	streams := int64(workers) * int64(numParts)
	if streams < 1 {
		streams = 1
	}
	switch {
	case maxMem >= streams*dictSlabTier0Size*4:
		minCap, maxCap = dictSlabTier0Size, dictSlabTier2Size
	case maxMem >= streams*1024*2:
		minCap, maxCap = 1024, dictSlabTier1Size
	default:
		minCap, maxCap = 256, dictSlabTier0Size
	}
	if capLimit := int(maxMem / 16); capLimit < maxCap {
		maxCap = max(capLimit, 256)
		if minCap > maxCap {
			minCap = maxCap
		}
	}
	return minCap, maxCap
}

// chooseNextDictSlabCap selects the next slab capacity for a partition buffer
// without ever doubling/copying prior bytes, while stepping down gracefully
// under tight MaxMemoryBytes headroom.
func chooseNextDictSlabCap(numSealed, curCap, recSize, minCap, maxCap int, maxMem, curMemVal int64) int {
	var want int
	switch {
	case curCap == 0 && numSealed == 0:
		want = minCap
	case curCap < dictSlabTier0Size:
		want = min(max(curCap*2, minCap), dictSlabTier0Size)
	case curCap < dictSlabTier1Size:
		want = dictSlabTier1Size
	default:
		want = dictSlabTier2Size
	}
	if want > maxCap {
		want = maxCap
	}
	if maxMem > 0 {
		avail := maxMem - curMemVal
		if avail <= 0 {
			want = recSize
		} else if int64(want) > avail {
			switch {
			case avail >= dictSlabTier1Size && maxCap >= dictSlabTier1Size:
				want = dictSlabTier1Size
			case avail >= dictSlabTier0Size && maxCap >= dictSlabTier0Size:
				want = dictSlabTier0Size
			default:
				want = max(recSize, min(int(avail), minCap))
			}
		}
	}
	if want < recSize {
		want = recSize
		if maxMem <= 0 || int64(dictSlabTier0Size) <= maxMem-curMemVal {
			if want <= dictSlabTier0Size {
				want = dictSlabTier0Size
			} else if want <= dictSlabTier1Size && (maxMem <= 0 || int64(dictSlabTier1Size) <= maxMem-curMemVal) {
				want = dictSlabTier1Size
			} else if want <= dictSlabTier2Size && (maxMem <= 0 || int64(dictSlabTier2Size) <= maxMem-curMemVal) {
				want = dictSlabTier2Size
			}
		}
	}
	return want
}

// copyShortNonOverlapping copies src into non-overlapping dst, inlining
// common 0..32 byte key copies to avoid runtime.memmove call overhead while
// staying compact at call sites.
func copyShortNonOverlapping(dst, src []byte) int {
	n := len(src)
	if n <= 32 {
		if n >= 8 {
			_ = dst[n-1]
			if n <= 16 {
				binary.LittleEndian.PutUint64(dst[0:8], binary.LittleEndian.Uint64(src[0:8]))
				binary.LittleEndian.PutUint64(dst[n-8:n], binary.LittleEndian.Uint64(src[n-8:n]))
				return n
			}
			binary.LittleEndian.PutUint64(dst[0:8], binary.LittleEndian.Uint64(src[0:8]))
			binary.LittleEndian.PutUint64(dst[8:16], binary.LittleEndian.Uint64(src[8:16]))
			binary.LittleEndian.PutUint64(dst[n-16:n-8], binary.LittleEndian.Uint64(src[n-16:n-8]))
			binary.LittleEndian.PutUint64(dst[n-8:n], binary.LittleEndian.Uint64(src[n-8:n]))
			return n
		}
		if n >= 4 {
			_ = dst[n-1]
			binary.LittleEndian.PutUint32(dst[0:4], binary.LittleEndian.Uint32(src[0:4]))
			binary.LittleEndian.PutUint32(dst[n-4:n], binary.LittleEndian.Uint32(src[n-4:n]))
			return n
		}
		if n > 0 {
			_ = dst[n-1]
			dst[0] = src[0]
			dst[n>>1] = src[n>>1]
			dst[n-1] = src[n-1]
		}
		return n
	}
	return copy(dst, src)
}

type dictEvalScalarOp uint8

const (
	dictEvalScalarCount dictEvalScalarOp = iota // 1 int64 word: [count]
	dictEvalScalarSum                           // 3 int64 words: [count, sumLo, sumHi]
	dictEvalScalarAvg                           // 3 int64 words: [count, sumLo, sumHi]
	dictEvalScalarMin                           // 2 int64 words: [count, ext]
	dictEvalScalarMax                           // 2 int64 words: [count, ext]
)

type dictEvalScalarSpec struct {
	aggIdx  int
	op      dictEvalScalarOp
	wordOff int
	isStar  bool
}

type dictEvalStrExtSpec struct {
	aggIdx int
	strIdx int
	isMax  bool
}

type dictEvalLayoutFastKind uint8

const (
	dictEvalLayoutGeneric dictEvalLayoutFastKind = iota
	dictEvalLayoutCountOnly
	dictEvalLayoutSumAvgAndCount1Str
)

type dictEvalAggLayout struct {
	numAggs           int
	scalarStride      int
	numStrExt         int
	scalars           []dictEvalScalarSpec
	strExts           []dictEvalStrExtSpec
	sameKeyStrAggIdxs []int // for !isRegexp: MIN/MAX(keyCol) equals the group key itself
	fastKind          dictEvalLayoutFastKind
	fastSumOff        int  // word offset of [cnt, sumLo, sumHi] for dictEvalLayoutSumAvgAndCount1Str
	fastCntOff        int  // word offset of [cnt] for dictEvalLayoutSumAvgAndCount1Str
	fastStrIsMax      bool // isMax for strExts[0] in dictEvalLayoutSumAvgAndCount1Str
}

func buildDictEvalAggLayout(plan columnarDictEvalPlan) (dictEvalAggLayout, bool) {
	isDirectKey := plan.keyKind == dictEvalKeyField
	layout := dictEvalAggLayout{
		numAggs: len(plan.aggs),
		scalars: make([]dictEvalScalarSpec, 0, len(plan.aggs)),
		strExts: make([]dictEvalStrExtSpec, 0, 2),
	}
	wordOff := 0
	for ai, a := range plan.aggs {
		switch a.kind {
		case dictEvalAggCountStar:
			layout.scalars = append(layout.scalars, dictEvalScalarSpec{
				aggIdx:  ai,
				op:      dictEvalScalarCount,
				wordOff: wordOff,
				isStar:  true,
			})
			wordOff++
		case dictEvalAggSameDictField:
			switch a.op {
			case AggCount:
				layout.scalars = append(layout.scalars, dictEvalScalarSpec{
					aggIdx:  ai,
					op:      dictEvalScalarCount,
					wordOff: wordOff,
				})
				wordOff++
			case AggMin:
				if isDirectKey {
					layout.sameKeyStrAggIdxs = append(layout.sameKeyStrAggIdxs, ai)
				} else {
					layout.strExts = append(layout.strExts, dictEvalStrExtSpec{
						aggIdx: ai,
						strIdx: len(layout.strExts),
						isMax:  false,
					})
				}
			case AggMax:
				if isDirectKey {
					layout.sameKeyStrAggIdxs = append(layout.sameKeyStrAggIdxs, ai)
				} else {
					layout.strExts = append(layout.strExts, dictEvalStrExtSpec{
						aggIdx: ai,
						strIdx: len(layout.strExts),
						isMax:  true,
					})
				}
			default:
				return dictEvalAggLayout{}, false
			}
		case dictEvalAggLength:
			switch a.op {
			case AggCount:
				layout.scalars = append(layout.scalars, dictEvalScalarSpec{
					aggIdx:  ai,
					op:      dictEvalScalarCount,
					wordOff: wordOff,
				})
				wordOff++
			case AggSum:
				layout.scalars = append(layout.scalars, dictEvalScalarSpec{
					aggIdx:  ai,
					op:      dictEvalScalarSum,
					wordOff: wordOff,
				})
				wordOff += 3
			case AggAvg:
				layout.scalars = append(layout.scalars, dictEvalScalarSpec{
					aggIdx:  ai,
					op:      dictEvalScalarAvg,
					wordOff: wordOff,
				})
				wordOff += 3
			case AggMin:
				layout.scalars = append(layout.scalars, dictEvalScalarSpec{
					aggIdx:  ai,
					op:      dictEvalScalarMin,
					wordOff: wordOff,
				})
				wordOff += 2
			case AggMax:
				layout.scalars = append(layout.scalars, dictEvalScalarSpec{
					aggIdx:  ai,
					op:      dictEvalScalarMax,
					wordOff: wordOff,
				})
				wordOff += 2
			default:
				return dictEvalAggLayout{}, false
			}
		default:
			return dictEvalAggLayout{}, false
		}
	}
	layout.scalarStride = wordOff
	layout.numStrExt = len(layout.strExts)
	if len(layout.scalars) == 1 && layout.scalars[0].op == dictEvalScalarCount && layout.numStrExt == 0 {
		layout.fastKind = dictEvalLayoutCountOnly
	} else if len(layout.scalars) == 2 && layout.scalarStride == 4 && layout.numStrExt == 1 {
		s0, s1 := layout.scalars[0], layout.scalars[1]
		if (s0.op == dictEvalScalarAvg || s0.op == dictEvalScalarSum) && s1.op == dictEvalScalarCount {
			layout.fastKind = dictEvalLayoutSumAvgAndCount1Str
			layout.fastSumOff = s0.wordOff
			layout.fastCntOff = s1.wordOff
			layout.fastStrIsMax = layout.strExts[0].isMax
		} else if s0.op == dictEvalScalarCount && (s1.op == dictEvalScalarAvg || s1.op == dictEvalScalarSum) {
			layout.fastKind = dictEvalLayoutSumAvgAndCount1Str
			layout.fastCntOff = s0.wordOff
			layout.fastSumOff = s1.wordOff
			layout.fastStrIsMax = layout.strExts[0].isMax
		}
	}
	return layout, true
}

func addDictEvalScalars(dst []int64, layout *dictEvalAggLayout, cnt, runeLen int64, isNew bool) {
	for _, s := range layout.scalars {
		off := s.wordOff
		switch s.op {
		case dictEvalScalarCount:
			if isNew {
				dst[off] = cnt
			} else {
				dst[off] += cnt
			}
		case dictEvalScalarSum, dictEvalScalarAvg:
			hi, lo := bits.Mul64(uint64(runeLen), uint64(cnt))
			if isNew {
				dst[off] = cnt
				dst[off+1] = int64(lo)
				dst[off+2] = int64(hi)
			} else {
				dst[off] += cnt
				prev := uint64(dst[off+1])
				sumLo := prev + lo
				sumHi := dst[off+2] + int64(hi)
				if sumLo < prev {
					sumHi++
				}
				dst[off+1] = int64(sumLo)
				dst[off+2] = sumHi
			}
		case dictEvalScalarMin:
			if isNew || dst[off] == 0 || runeLen < dst[off+1] {
				dst[off+1] = runeLen
			}
			if isNew {
				dst[off] = cnt
			} else {
				dst[off] += cnt
			}
		case dictEvalScalarMax:
			if isNew || dst[off] == 0 || runeLen > dst[off+1] {
				dst[off+1] = runeLen
			}
			if isNew {
				dst[off] = cnt
			} else {
				dst[off] += cnt
			}
		}
	}
}

func mergeDictEvalScalars(dst, src []int64, layout *dictEvalAggLayout) {
	for _, s := range layout.scalars {
		off := s.wordOff
		sc := src[off]
		if sc == 0 {
			continue
		}
		switch s.op {
		case dictEvalScalarCount:
			dst[off] += sc
		case dictEvalScalarSum, dictEvalScalarAvg:
			dst[off] += sc
			prev := uint64(dst[off+1])
			sumLo := prev + uint64(src[off+1])
			sumHi := dst[off+2] + src[off+2]
			if sumLo < prev {
				sumHi++
			}
			dst[off+1] = int64(sumLo)
			dst[off+2] = sumHi
		case dictEvalScalarMin:
			if dst[off] == 0 || src[off+1] < dst[off+1] {
				dst[off+1] = src[off+1]
			}
			dst[off] += sc
		case dictEvalScalarMax:
			if dst[off] == 0 || src[off+1] > dst[off+1] {
				dst[off+1] = src[off+1]
			}
			dst[off] += sc
		}
	}
}

func mergeDictEvalScalarsBytes(dst []int64, srcBytes []byte, layout *dictEvalAggLayout) {
	for _, s := range layout.scalars {
		off := s.wordOff
		bo := off * 8
		sc := int64(binary.LittleEndian.Uint64(srcBytes[bo : bo+8]))
		if sc == 0 {
			continue
		}
		switch s.op {
		case dictEvalScalarCount:
			dst[off] += sc
		case dictEvalScalarSum, dictEvalScalarAvg:
			dst[off] += sc
			prev := uint64(dst[off+1])
			sLo := binary.LittleEndian.Uint64(srcBytes[bo+8 : bo+16])
			sHi := int64(binary.LittleEndian.Uint64(srcBytes[bo+16 : bo+24]))
			sumLo := prev + sLo
			sumHi := dst[off+2] + sHi
			if sumLo < prev {
				sumHi++
			}
			dst[off+1] = int64(sumLo)
			dst[off+2] = sumHi
		case dictEvalScalarMin:
			sv := int64(binary.LittleEndian.Uint64(srcBytes[bo+8 : bo+16]))
			if dst[off] == 0 || sv < dst[off+1] {
				dst[off+1] = sv
			}
			dst[off] += sc
		case dictEvalScalarMax:
			sv := int64(binary.LittleEndian.Uint64(srcBytes[bo+8 : bo+16]))
			if dst[off] == 0 || sv > dst[off+1] {
				dst[off+1] = sv
			}
			dst[off] += sc
		}
	}
}

func decodeDictEvalScalarsBytes(dst []int64, srcBytes []byte, stride int) {
	for i := 0; i < stride; i++ {
		dst[i] = int64(binary.LittleEndian.Uint64(srcBytes[i*8 : i*8+8]))
	}
}

func finalizeDictEvalScalar(words []int64, s dictEvalScalarSpec, semantics NullSemantics, exactIntSumString bool) Value {
	off := s.wordOff
	cnt := words[off]
	switch s.op {
	case dictEvalScalarCount:
		return Int64Value(cnt)
	case dictEvalScalarSum:
		if cnt == 0 {
			if semantics == NullSemanticsMongo {
				return Int64Value(0)
			}
			return NullValue()
		}
		lo := uint64(words[off+1])
		hi := words[off+2]
		loSigned := int64(lo)
		if (hi == 0 && loSigned >= 0) || (hi == -1 && loSigned < 0) {
			return Int64Value(loSigned)
		}
		sb := int128ToBigInt(lo, hi)
		if sb.IsInt64() {
			return Int64Value(sb.Int64())
		}
		if semantics != NullSemanticsMongo && sb.IsUint64() {
			return Uint64Value(sb.Uint64())
		}
		if exactIntSumString {
			return StringValue(sb.String())
		}
		f, _ := new(big.Float).SetInt(sb).Float64()
		return Float64Value(f)
	case dictEvalScalarAvg:
		if cnt == 0 {
			return NullValue()
		}
		lo := uint64(words[off+1])
		hi := words[off+2]
		loSigned := int64(lo)
		var sum float64
		if (hi == 0 && loSigned >= 0) || (hi == -1 && loSigned < 0) {
			sum = float64(loSigned)
		} else {
			sum, _ = new(big.Float).SetInt(int128ToBigInt(lo, hi)).Float64()
		}
		return Float64Value(sum / float64(cnt))
	case dictEvalScalarMin, dictEvalScalarMax:
		if cnt == 0 {
			return NullValue()
		}
		return Int64Value(words[off+1])
	default:
		return NullValue()
	}
}

func dictEvalBytesEqualSameLen(a, b []byte) bool {
	blen := len(b)
	if blen >= 8 {
		if binary.LittleEndian.Uint64(a[:8]) != binary.LittleEndian.Uint64(b[:8]) ||
			binary.LittleEndian.Uint64(a[blen-8:]) != binary.LittleEndian.Uint64(b[blen-8:]) {
			return false
		}
		if blen <= 16 {
			return true
		}
		if blen <= 24 {
			return binary.LittleEndian.Uint64(a[8:16]) == binary.LittleEndian.Uint64(b[8:16])
		}
		return bytes.Equal(a[8:blen-8], b[8:blen-8])
	}
	return fastBytesEqualSameLen(a, b)
}

// ============================================================================
// Phase-1 Local Per-Part Collapse Table (4-byte packed buckets, pooled)
// ============================================================================

type dictEvalLocalTable struct {
	buckets      []uint32 // 0 = empty; non-zero = (tag<<24) | idx
	keys         []sameDictKeyMeta
	keyArena     []byte
	scalars      []int64
	strCodes     []int32
	strPrefix    []uint64
	scalarStride int
	numStrExt    int
	limit        int
	localBudget  int64
	accounted    int64
}

var dictEvalLocalTablePool sync.Pool // *dictEvalLocalTable

func acquireDictEvalLocalTable(initCap, scalarStride, numStrExt int, maxBudget int64, externalKeyArena bool) *dictEvalLocalTable {
	if p := dictEvalLocalTablePool.Get(); p != nil {
		t := p.(*dictEvalLocalTable)
		if maxBudget <= 0 || t.approxBytes() <= maxBudget {
			t.scalarStride = scalarStride
			t.numStrExt = numStrExt
			t.localBudget = maxBudget
			t.accounted = 0
			t.reset()
			return t
		}
		dictEvalLocalTablePool.Put(t)
	}
	return newDictEvalLocalTableWithArenaOpt(initCap, scalarStride, numStrExt, maxBudget, externalKeyArena)
}

func releaseDictEvalLocalTable(t *dictEvalLocalTable) {
	if t == nil || t.approxBytes() > maxPooledColumnarSlabBytes {
		return
	}
	t.keys = t.keys[:0]
	t.keyArena = t.keyArena[:0]
	t.scalars = t.scalars[:0]
	t.strCodes = t.strCodes[:0]
	t.strPrefix = t.strPrefix[:0]
	t.accounted = 0
	dictEvalLocalTablePool.Put(t)
}

func newDictEvalLocalTable(initCap, scalarStride, numStrExt int, maxBudget int64) *dictEvalLocalTable {
	return newDictEvalLocalTableWithArenaOpt(initCap, scalarStride, numStrExt, maxBudget, false)
}

func newDictEvalLocalTableWithArenaOpt(initCap, scalarStride, numStrExt int, maxBudget int64, externalKeyArena bool) *dictEvalLocalTable {
	c := 64
	for c < initCap {
		c <<= 1
	}
	if maxBudget > 0 {
		for c > 64 && int64(c)*4 > maxBudget/2 {
			c >>= 1
		}
	}
	limit := (c * 7) / 10
	t := &dictEvalLocalTable{
		buckets:      make([]uint32, c),
		scalarStride: scalarStride,
		numStrExt:    numStrExt,
		limit:        limit,
		localBudget:  maxBudget,
	}
	entryCap := limit
	if maxBudget > 0 {
		perEntry := int64(16 + scalarStride*8 + numStrExt*12)
		if !externalKeyArena {
			perEntry += 16
		}
		rem := maxBudget - int64(c)*4
		if rem <= 0 {
			entryCap = 0
		} else if maxE := int((rem / 2) / perEntry); maxE < entryCap {
			entryCap = maxE
		}
	}
	if entryCap > 0 {
		t.keys = make([]sameDictKeyMeta, 0, entryCap)
		if !externalKeyArena {
			t.keyArena = make([]byte, 0, min(entryCap*16, 256<<10))
		}
		if scalarStride > 0 {
			t.scalars = make([]int64, 0, entryCap*scalarStride)
		}
		if numStrExt > 0 {
			t.strCodes = make([]int32, 0, entryCap*numStrExt)
			t.strPrefix = make([]uint64, 0, entryCap*numStrExt)
		}
	}
	return t
}

func (t *dictEvalLocalTable) approxBytes() int64 {
	return int64(len(t.buckets))*4 +
		int64(cap(t.keys))*16 +
		int64(cap(t.keyArena)) +
		int64(cap(t.scalars))*8 +
		int64(cap(t.strCodes))*4 +
		int64(cap(t.strPrefix))*8
}

func (t *dictEvalLocalTable) reset() {
	clear(t.buckets)
	t.keys = t.keys[:0]
	t.keyArena = t.keyArena[:0]
	t.scalars = t.scalars[:0]
	t.strCodes = t.strCodes[:0]
	t.strPrefix = t.strPrefix[:0]
}

func (t *dictEvalLocalTable) releaseMem(curMem *atomic.Int64) {
	if t == nil {
		return
	}
	if t.accounted > 0 && curMem != nil {
		curMem.Add(-t.accounted)
		t.accounted = 0
	}
}

func (t *dictEvalLocalTable) grow() {
	newCap := len(t.buckets) * 2
	newBuckets := make([]uint32, newCap)
	mask := uint64(newCap - 1)
	for i := range t.keys {
		h := t.keys[i].hash
		tagHi := uint32(h>>56) << 24
		if tagHi == 0 {
			tagHi = 1 << 24
		}
		pos := h & mask
		for newBuckets[pos] != 0 {
			pos = (pos + 1) & mask
		}
		newBuckets[pos] = tagHi | uint32(i)
	}
	t.buckets = newBuckets
	t.limit = (newCap * 7) / 10
}

func (t *dictEvalLocalTable) projectedBytesAfterInsert(addLen int) int64 {
	bucketsLen := int64(len(t.buckets))
	if len(t.keys) >= t.limit {
		bucketsLen *= 2
	}
	keysCap := int64(cap(t.keys))
	if len(t.keys)+1 > cap(t.keys) {
		keysCap = max(keysCap*2, int64(len(t.keys)+1))
	}
	arenaCap := int64(cap(t.keyArena))
	needArena := int64(len(t.keyArena)) + int64(addLen)
	if needArena > arenaCap {
		arenaCap = max(arenaCap*2, needArena)
	}
	scCap := int64(cap(t.scalars))
	if t.scalarStride > 0 && len(t.scalars)+t.scalarStride > cap(t.scalars) {
		scCap = max(scCap*2, int64(len(t.scalars)+t.scalarStride))
	}
	codeCap := int64(cap(t.strCodes))
	pfxCap := int64(cap(t.strPrefix))
	if t.numStrExt > 0 {
		if len(t.strCodes)+t.numStrExt > cap(t.strCodes) {
			codeCap = max(codeCap*2, int64(len(t.strCodes)+t.numStrExt))
		}
		if len(t.strPrefix)+t.numStrExt > cap(t.strPrefix) {
			pfxCap = max(pfxCap*2, int64(len(t.strPrefix)+t.numStrExt))
		}
	}
	return bucketsLen*4 + keysCap*16 + arenaCap + scCap*8 + codeCap*4 + pfxCap*8
}

// findOrInsert returns (groupIdx, isNew, fits, err).
// Fast path (hit or in-capacity insert) stays small enough to inline and
// performs zero atomic ops and zero memory-projection overhead.
func (t *dictEvalLocalTable) findOrInsert(
	b []byte,
	h uint64,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) (int, bool, bool, error) {
	tagHi := uint32(h>>56) << 24
	if tagHi == 0 {
		tagHi = 1 << 24
	}
	buckets := t.buckets
	keys := t.keys
	keyArena := t.keyArena
	blen := uint32(len(b))
	mask := uint64(len(buckets) - 1)
	pos := h & mask
	for {
		e := buckets[pos]
		if e == 0 {
			break
		}
		if d := e ^ tagHi; d < (1 << 24) {
			idx := int(d)
			km := keys[idx]
			if km.hash == h && km.length == blen {
				if dictEvalBytesEqualSameLen(keyArena[km.off:km.off+blen], b) {
					return idx, false, true, nil
				}
			}
		}
		pos = (pos + 1) & mask
	}

	idx := len(keys)
	if idx < t.limit &&
		idx < cap(keys) &&
		len(keyArena)+len(b) <= cap(keyArena) &&
		(t.scalarStride == 0 || len(t.scalars)+t.scalarStride <= cap(t.scalars)) &&
		(t.numStrExt == 0 || (len(t.strCodes)+t.numStrExt <= cap(t.strCodes) && len(t.strPrefix)+t.numStrExt <= cap(t.strPrefix))) &&
		idx < dictEvalMaxGroupsPerTbl &&
		uint64(len(keyArena))+uint64(len(b)) <= math.MaxUint32 {
		buckets[pos] = tagHi | uint32(idx)
		off := uint32(len(keyArena))
		t.keyArena = append(keyArena, b...)
		t.keys = append(keys, sameDictKeyMeta{hash: h, off: off, length: blen})
		if t.scalarStride > 0 {
			t.scalars = t.scalars[:len(t.scalars)+t.scalarStride]
		}
		if t.numStrExt > 0 {
			t.strCodes = t.strCodes[:len(t.strCodes)+t.numStrExt]
			t.strPrefix = t.strPrefix[:len(t.strPrefix)+t.numStrExt]
		}
		return idx, true, true, nil
	}

	return t.insertSlow(b, h, tagHi, pos, maxMem, curMem, peakMem)
}

//go:noinline
func (t *dictEvalLocalTable) insertSlow(
	b []byte,
	h uint64,
	tagHi uint32,
	pos uint64,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) (int, bool, bool, error) {
	keys := t.keys
	keyArena := t.keyArena
	blen := uint32(len(b))
	if len(keys) >= dictEvalMaxGroupsPerTbl || uint64(len(keyArena))+uint64(len(b)) > math.MaxUint32 {
		return -1, false, false, nil
	}

	willGrow := len(keys) >= t.limit ||
		len(keys) >= cap(keys) ||
		len(keyArena)+len(b) > cap(keyArena) ||
		(t.scalarStride > 0 && len(t.scalars)+t.scalarStride > cap(t.scalars)) ||
		(t.numStrExt > 0 && (len(t.strCodes)+t.numStrExt > cap(t.strCodes) || len(t.strPrefix)+t.numStrExt > cap(t.strPrefix)))

	var preReserved int64
	if willGrow {
		proj := t.projectedBytesAfterInsert(len(b))
		if t.localBudget > 0 && proj > t.localBudget {
			return -1, false, false, nil
		}
		if maxMem > 0 && curMem != nil && proj > t.accounted {
			delta := proj - t.accounted
			if !tryReserveAtomicMem(curMem, peakMem, delta, maxMem) {
				// Local table is a best-effort Phase-1 pre-aggregator; return
				// fits=false so the caller scatters directly (and spills if needed).
				return -1, false, false, nil
			}
			preReserved = delta
		}
	}

	buckets := t.buckets
	if len(t.keys) >= t.limit {
		t.grow()
		buckets = t.buckets
		mask := uint64(len(buckets) - 1)
		pos = h & mask
		for buckets[pos] != 0 {
			pos = (pos + 1) & mask
		}
	}

	idx := len(t.keys)
	buckets[pos] = tagHi | uint32(idx)
	off := uint32(len(t.keyArena))
	t.keyArena = append(t.keyArena, b...)
	t.keys = append(t.keys, sameDictKeyMeta{hash: h, off: off, length: blen})
	if t.scalarStride > 0 {
		oldLen := len(t.scalars)
		need := oldLen + t.scalarStride
		if cap(t.scalars) >= need {
			t.scalars = t.scalars[:need]
		} else {
			newCap := max(cap(t.scalars)*2, need)
			grown := make([]int64, need, newCap)
			copy(grown, t.scalars)
			t.scalars = grown
		}
	}
	if t.numStrExt > 0 {
		oldLen := len(t.strCodes)
		need := oldLen + t.numStrExt
		if cap(t.strCodes) >= need {
			t.strCodes = t.strCodes[:need]
		} else {
			newCap := max(cap(t.strCodes)*2, need)
			grown := make([]int32, need, newCap)
			copy(grown, t.strCodes)
			t.strCodes = grown
		}
		if cap(t.strPrefix) >= need {
			t.strPrefix = t.strPrefix[:need]
		} else {
			newCap := max(cap(t.strPrefix)*2, need)
			grown := make([]uint64, need, newCap)
			copy(grown, t.strPrefix)
			t.strPrefix = grown
		}
	}

	if willGrow && curMem != nil {
		actualAccounted := t.accounted + preReserved
		curBytes := t.approxBytes()
		if curBytes > actualAccounted {
			if tryReserveAtomicMem(curMem, peakMem, curBytes-actualAccounted, maxMem) {
				t.accounted = curBytes
			} else {
				t.accounted = actualAccounted
			}
		} else if curBytes < actualAccounted {
			curMem.Add(curBytes - actualAccounted)
			t.accounted = curBytes
		} else {
			t.accounted = curBytes
		}
	}
	return idx, true, true, nil
}

// findOrInsertInArena probes and inserts a key slice arena[off : off+blen]
// directly against an immutable caller-owned flat dictionary arena without
// copying key bytes into t.keyArena (zero memmove and zero keyArena growth).
// Callers must use either findOrInsertInArena or findOrInsert consistently for
// a given reset cycle.
func (t *dictEvalLocalTable) findOrInsertInArena(
	arena []byte,
	off, blen uint32,
	h uint64,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) (int, bool, bool, error) {
	tagHi := uint32(h>>56) << 24
	if tagHi == 0 {
		tagHi = 1 << 24
	}
	buckets := t.buckets
	keys := t.keys
	b := arena[off : off+blen]
	mask := uint64(len(buckets) - 1)
	pos := h & mask
	for {
		e := buckets[pos]
		if e == 0 {
			break
		}
		if d := e ^ tagHi; d < (1 << 24) {
			idx := int(d)
			km := keys[idx]
			if km.hash == h && km.length == blen {
				if dictEvalBytesEqualSameLen(arena[km.off:km.off+blen], b) {
					return idx, false, true, nil
				}
			}
		}
		pos = (pos + 1) & mask
	}

	idx := len(keys)
	if idx < t.limit &&
		idx < cap(keys) &&
		(t.scalarStride == 0 || len(t.scalars)+t.scalarStride <= cap(t.scalars)) &&
		(t.numStrExt == 0 || (len(t.strCodes)+t.numStrExt <= cap(t.strCodes) && len(t.strPrefix)+t.numStrExt <= cap(t.strPrefix))) &&
		idx < dictEvalMaxGroupsPerTbl {
		buckets[pos] = tagHi | uint32(idx)
		t.keys = append(keys, sameDictKeyMeta{hash: h, off: off, length: blen})
		if t.scalarStride > 0 {
			t.scalars = t.scalars[:len(t.scalars)+t.scalarStride]
		}
		if t.numStrExt > 0 {
			t.strCodes = t.strCodes[:len(t.strCodes)+t.numStrExt]
			t.strPrefix = t.strPrefix[:len(t.strPrefix)+t.numStrExt]
		}
		return idx, true, true, nil
	}

	return t.insertInArenaSlow(off, blen, h, tagHi, pos, maxMem, curMem, peakMem)
}

//go:noinline
func (t *dictEvalLocalTable) insertInArenaSlow(
	off, blen uint32,
	h uint64,
	tagHi uint32,
	pos uint64,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) (int, bool, bool, error) {
	keys := t.keys
	if len(keys) >= dictEvalMaxGroupsPerTbl {
		return -1, false, false, nil
	}

	willGrow := len(keys) >= t.limit ||
		len(keys) >= cap(keys) ||
		(t.scalarStride > 0 && len(t.scalars)+t.scalarStride > cap(t.scalars)) ||
		(t.numStrExt > 0 && (len(t.strCodes)+t.numStrExt > cap(t.strCodes) || len(t.strPrefix)+t.numStrExt > cap(t.strPrefix)))

	var preReserved int64
	if willGrow {
		proj := t.projectedBytesAfterInsert(0)
		if t.localBudget > 0 && proj > t.localBudget {
			return -1, false, false, nil
		}
		if maxMem > 0 && curMem != nil && proj > t.accounted {
			delta := proj - t.accounted
			if !tryReserveAtomicMem(curMem, peakMem, delta, maxMem) {
				return -1, false, false, nil
			}
			preReserved = delta
		}
	}

	buckets := t.buckets
	if len(t.keys) >= t.limit {
		t.grow()
		buckets = t.buckets
		mask := uint64(len(buckets) - 1)
		pos = h & mask
		for buckets[pos] != 0 {
			pos = (pos + 1) & mask
		}
	}

	idx := len(t.keys)
	buckets[pos] = tagHi | uint32(idx)
	t.keys = append(t.keys, sameDictKeyMeta{hash: h, off: off, length: blen})
	if t.scalarStride > 0 {
		oldLen := len(t.scalars)
		need := oldLen + t.scalarStride
		if cap(t.scalars) >= need {
			t.scalars = t.scalars[:need]
		} else {
			newCap := max(cap(t.scalars)*2, need)
			grown := make([]int64, need, newCap)
			copy(grown, t.scalars)
			t.scalars = grown
		}
	}
	if t.numStrExt > 0 {
		oldLen := len(t.strCodes)
		need := oldLen + t.numStrExt
		if cap(t.strCodes) >= need {
			t.strCodes = t.strCodes[:need]
		} else {
			newCap := max(cap(t.strCodes)*2, need)
			grown := make([]int32, need, newCap)
			copy(grown, t.strCodes)
			t.strCodes = grown
		}
		if cap(t.strPrefix) >= need {
			t.strPrefix = t.strPrefix[:need]
		} else {
			newCap := max(cap(t.strPrefix)*2, need)
			grown := make([]uint64, need, newCap)
			copy(grown, t.strPrefix)
			t.strPrefix = grown
		}
	}

	if willGrow && curMem != nil {
		actualAccounted := t.accounted + preReserved
		curBytes := t.approxBytes()
		if curBytes > actualAccounted {
			if tryReserveAtomicMem(curMem, peakMem, curBytes-actualAccounted, maxMem) {
				t.accounted = curBytes
			} else {
				t.accounted = actualAccounted
			}
		} else if curBytes < actualAccounted {
			curMem.Add(curBytes - actualAccounted)
			t.accounted = curBytes
		} else {
			t.accounted = curBytes
		}
	}
	return idx, true, true, nil
}

// ============================================================================
// Phase-1 Chunked Pooled Slab Partition Staging Buffers (Zero Growth Memmove)
// ============================================================================
//
// Record wire format in each dictEvalPartBuf slab (little-endian, packed):
//   [0..8)                           hash      uint64
//   [8..12)                          keyLen    uint32
//   [12 .. 12+stride*8)              scalars   [stride]int64
//   [12+stride*8 .. hdrSize)         strLens   [numStr]uint32 (dictEvalStrUnset=NULL)
//   [hdrSize .. hdrSize+keyLen)      keyBytes  []byte
//   [hdrSize+keyLen .. recEnd)       strBytes  concatenated non-unset strings

type dictEvalPartBuf struct {
	buf            []byte           // active write slab (len = used, cap = slab cap)
	curRecs        int              // records in active slab
	curKind        uint8            // pool tier of active slab
	curRaw         any              // pooled array pointer for active slab
	chunks         []dictPooledSlab // sealed completed slabs (never copied on growth)
	count          int              // total records across chunks + buf
	totalBytes     int              // total used bytes across chunks + buf
	capBytes       int64            // total allocated capacity across chunks + buf
	accounted      int64
	compactedCount int
	compactedBytes int
}

func (pb *dictEvalPartBuf) approxBytes() int64 {
	return pb.capBytes
}

func (pb *dictEvalPartBuf) projectedBytesAfterAppend(recSize, nextCap int) int64 {
	if len(pb.buf)+recSize <= cap(pb.buf) {
		return pb.capBytes
	}
	if len(pb.buf) == 0 && cap(pb.buf) > 0 {
		return pb.capBytes - int64(cap(pb.buf)) + int64(nextCap)
	}
	return pb.capBytes + int64(nextCap)
}

// sealAndAllocSlab seals the active slab (if non-empty) and attaches a fresh
// pooled slab of wantCap bytes with zero memmove of prior records.
//
//go:noinline
func (pb *dictEvalPartBuf) sealAndAllocSlab(wantCap int) {
	if len(pb.buf) > 0 {
		pb.chunks = append(pb.chunks, dictPooledSlab{
			data: pb.buf,
			recs: pb.curRecs,
			kind: pb.curKind,
			raw:  pb.curRaw,
		})
	} else if cap(pb.buf) > 0 {
		pb.capBytes -= int64(cap(pb.buf))
		releaseDictSlab(pb.curKind, pb.curRaw)
	}
	data, kind, raw := acquireDictSlab(wantCap)
	pb.buf = data
	pb.curRecs = 0
	pb.curKind = kind
	pb.curRaw = raw
	pb.capBytes += int64(cap(data))
}

func (pb *dictEvalPartBuf) releaseOverflow(curMem *atomic.Int64) {
	var freed int64
	for i := range pb.chunks {
		freed += int64(cap(pb.chunks[i].data))
		releaseDictSlab(pb.chunks[i].kind, pb.chunks[i].raw)
		pb.chunks[i] = dictPooledSlab{}
	}
	pb.chunks = pb.chunks[:0]
	if cap(pb.buf) > dictSlabTier2Size {
		freed += int64(cap(pb.buf))
		releaseDictSlab(pb.curKind, pb.curRaw)
		pb.buf = nil
		pb.curKind = dictSlabKindNone
		pb.curRaw = nil
	} else {
		pb.buf = pb.buf[:0]
	}
	pb.capBytes = int64(cap(pb.buf))
	if freed > 0 {
		if pb.accounted > pb.capBytes {
			diff := pb.accounted - pb.capBytes
			if curMem != nil {
				curMem.Add(-diff)
			}
			pb.accounted = pb.capBytes
		}
	}
	pb.curRecs = 0
	pb.count = 0
	pb.totalBytes = 0
	pb.compactedCount = 0
	pb.compactedBytes = 0
}

func (pb *dictEvalPartBuf) releaseAll(curMem *atomic.Int64) {
	for i := range pb.chunks {
		releaseDictSlab(pb.chunks[i].kind, pb.chunks[i].raw)
		pb.chunks[i] = dictPooledSlab{}
	}
	pb.chunks = pb.chunks[:0]
	if pb.curRaw != nil {
		releaseDictSlab(pb.curKind, pb.curRaw)
	}
	if pb.accounted > 0 && curMem != nil {
		curMem.Add(-pb.accounted)
	}
	pb.buf = nil
	pb.curRecs = 0
	pb.curKind = dictSlabKindNone
	pb.curRaw = nil
	pb.count = 0
	pb.totalBytes = 0
	pb.capBytes = 0
	pb.accounted = 0
	pb.compactedCount = 0
	pb.compactedBytes = 0
}

func (pb *dictEvalPartBuf) shrinkToFit() {
	if pb.count == 0 || pb.totalBytes == 0 {
		// Preserve pb.accounted so callers reconcile curMem via nb < pb.accounted.
		acc := pb.accounted
		pb.releaseAll(nil)
		pb.accounted = acc
		return
	}
	if len(pb.buf) == 0 && cap(pb.buf) > 0 {
		pb.capBytes -= int64(cap(pb.buf))
		releaseDictSlab(pb.curKind, pb.curRaw)
		pb.buf = nil
		pb.curRecs = 0
		pb.curKind = dictSlabKindNone
		pb.curRaw = nil
		return
	}
	if cap(pb.buf) > len(pb.buf)+64 {
		nb := make([]byte, len(pb.buf))
		copy(nb, pb.buf)
		pb.capBytes -= int64(cap(pb.buf))
		releaseDictSlab(pb.curKind, pb.curRaw)
		pb.buf = nb
		pb.curKind = dictSlabKindNone
		pb.curRaw = nil
		pb.capBytes += int64(cap(nb))
	}
}

// appendRecord1StrInline writes a single-string-ext record directly into pb.buf
// when the caller has already verified len(pb.buf)+recSize <= cap(pb.buf).
func (pb *dictEvalPartBuf) appendRecord1StrInline(
	h uint64,
	keyBytes []byte,
	recScalars []int64,
	stride int,
	sb []byte,
	recSize int,
) {
	oldLen := len(pb.buf)
	need := oldLen + recSize
	pb.buf = pb.buf[:need]
	dst := pb.buf[oldLen:need]
	_ = dst[recSize-1]
	binary.LittleEndian.PutUint64(dst[0:8], h)
	binary.LittleEndian.PutUint32(dst[8:12], uint32(len(keyBytes)))
	off := 12
	switch stride {
	case 0:
	case 1:
		binary.LittleEndian.PutUint64(dst[12:20], uint64(recScalars[0]))
		off = 20
	case 4:
		_ = recScalars[3]
		binary.LittleEndian.PutUint64(dst[12:20], uint64(recScalars[0]))
		binary.LittleEndian.PutUint64(dst[20:28], uint64(recScalars[1]))
		binary.LittleEndian.PutUint64(dst[28:36], uint64(recScalars[2]))
		binary.LittleEndian.PutUint64(dst[36:44], uint64(recScalars[3]))
		off = 44
	default:
		for i := 0; i < stride; i++ {
			binary.LittleEndian.PutUint64(dst[off:off+8], uint64(recScalars[i]))
			off += 8
		}
	}
	if sb == nil {
		binary.LittleEndian.PutUint32(dst[off:off+4], dictEvalStrUnset)
		off += 4
		copyShortNonOverlapping(dst[off:], keyBytes)
	} else {
		binary.LittleEndian.PutUint32(dst[off:off+4], uint32(len(sb)))
		off += 4
		off += copyShortNonOverlapping(dst[off:], keyBytes)
		if len(sb) > 0 {
			copy(dst[off:], sb)
		}
	}
	pb.curRecs++
	pb.count++
	pb.totalBytes += recSize
}

// appendRecord1StrDictRefInline writes a single-string-ext record whose string
// extreme is encoded as an 8-byte zero-copy dictionary reference (dictRefID in
// the existing 4-byte header strLen field + 4-byte uint32 LE dictCode payload)
// directly into pb.buf when the caller has verified len(pb.buf)+recSize <= cap(pb.buf).
func (pb *dictEvalPartBuf) appendRecord1StrDictRefInline(
	h uint64,
	keyBytes []byte,
	recScalars []int64,
	stride int,
	refID, code uint32,
	recSize int,
) {
	oldLen := len(pb.buf)
	need := oldLen + recSize
	pb.buf = pb.buf[:need]
	dst := pb.buf[oldLen:need]
	_ = dst[recSize-1]
	binary.LittleEndian.PutUint64(dst[0:8], h)
	binary.LittleEndian.PutUint32(dst[8:12], uint32(len(keyBytes)))
	off := 12
	switch stride {
	case 0:
	case 1:
		binary.LittleEndian.PutUint64(dst[12:20], uint64(recScalars[0]))
		off = 20
	case 4:
		_ = recScalars[3]
		binary.LittleEndian.PutUint64(dst[12:20], uint64(recScalars[0]))
		binary.LittleEndian.PutUint64(dst[20:28], uint64(recScalars[1]))
		binary.LittleEndian.PutUint64(dst[28:36], uint64(recScalars[2]))
		binary.LittleEndian.PutUint64(dst[36:44], uint64(recScalars[3]))
		off = 44
	default:
		for i := 0; i < stride; i++ {
			binary.LittleEndian.PutUint64(dst[off:off+8], uint64(recScalars[i]))
			off += 8
		}
	}
	binary.LittleEndian.PutUint32(dst[off:off+4], dictEvalStrDictRefBit|refID)
	off += 4
	off += copyShortNonOverlapping(dst[off:], keyBytes)
	binary.LittleEndian.PutUint32(dst[off:off+4], code)
	pb.curRecs++
	pb.count++
	pb.totalBytes += recSize
}

func (pb *dictEvalPartBuf) appendRecordFast(
	h uint64,
	keyBytes []byte,
	recScalars []int64,
	stride int,
	recStrs [][]byte,
	numStr int,
	recSize int,
	wantCap int,
) {
	pb.appendRecordWithRefs(h, keyBytes, recScalars, stride, recStrs, nil, numStr, recSize, wantCap)
}

func (pb *dictEvalPartBuf) appendRecordWithRefs(
	h uint64,
	keyBytes []byte,
	recScalars []int64,
	stride int,
	recStrs [][]byte,
	recStrRefs []uint64,
	numStr int,
	recSize int,
	wantCap int,
) {
	oldLen := len(pb.buf)
	need := oldLen + recSize
	if cap(pb.buf) < need {
		if wantCap < recSize {
			wantCap = recSize
		}
		pb.sealAndAllocSlab(wantCap)
		oldLen = 0
		need = recSize
	}
	pb.buf = pb.buf[:need]
	dst := pb.buf[oldLen:need]
	_ = dst[recSize-1]
	binary.LittleEndian.PutUint64(dst[0:8], h)
	binary.LittleEndian.PutUint32(dst[8:12], uint32(len(keyBytes)))
	off := 12
	switch stride {
	case 0:
	case 1:
		binary.LittleEndian.PutUint64(dst[12:20], uint64(recScalars[0]))
		off = 20
	case 4:
		_ = recScalars[3]
		binary.LittleEndian.PutUint64(dst[12:20], uint64(recScalars[0]))
		binary.LittleEndian.PutUint64(dst[20:28], uint64(recScalars[1]))
		binary.LittleEndian.PutUint64(dst[28:36], uint64(recScalars[2]))
		binary.LittleEndian.PutUint64(dst[36:44], uint64(recScalars[3]))
		off = 44
	default:
		for i := 0; i < stride; i++ {
			binary.LittleEndian.PutUint64(dst[off:off+8], uint64(recScalars[i]))
			off += 8
		}
	}
	if numStr == 0 {
		copyShortNonOverlapping(dst[off:], keyBytes)
	} else if numStr == 1 {
		if len(recStrRefs) > 0 && recStrRefs[0] != 0 {
			rc := recStrRefs[0]
			binary.LittleEndian.PutUint32(dst[off:off+4], dictEvalStrDictRefBit|uint32(rc>>32))
			off += 4
			off += copyShortNonOverlapping(dst[off:], keyBytes)
			binary.LittleEndian.PutUint32(dst[off:off+4], uint32(rc))
		} else {
			sb := recStrs[0]
			if sb == nil {
				binary.LittleEndian.PutUint32(dst[off:off+4], dictEvalStrUnset)
				off += 4
				copyShortNonOverlapping(dst[off:], keyBytes)
			} else {
				binary.LittleEndian.PutUint32(dst[off:off+4], uint32(len(sb)))
				off += 4
				off += copyShortNonOverlapping(dst[off:], keyBytes)
				if len(sb) > 0 {
					copy(dst[off:], sb)
				}
			}
		}
	} else {
		for si := 0; si < numStr; si++ {
			if len(recStrRefs) > si && recStrRefs[si] != 0 {
				binary.LittleEndian.PutUint32(dst[off:off+4], dictEvalStrDictRefBit|uint32(recStrRefs[si]>>32))
			} else if recStrs[si] == nil {
				binary.LittleEndian.PutUint32(dst[off:off+4], dictEvalStrUnset)
			} else {
				binary.LittleEndian.PutUint32(dst[off:off+4], uint32(len(recStrs[si])))
			}
			off += 4
		}
		off += copyShortNonOverlapping(dst[off:], keyBytes)
		for si := 0; si < numStr; si++ {
			if len(recStrRefs) > si && recStrRefs[si] != 0 {
				binary.LittleEndian.PutUint32(dst[off:off+4], uint32(recStrRefs[si]))
				off += 4
			} else if sb := recStrs[si]; len(sb) > 0 {
				off += copy(dst[off:], sb)
			}
		}
	}
	pb.curRecs++
	pb.count++
	pb.totalBytes += recSize
}

// compactInPlace deduplicates and aggregates duplicate keys inside pb using a
// worker-private dictEvalPhase2Table (reading existing chunks zero-copy), then
// serializes the compacted unique records into fresh pooled slabs and releases
// the old slabs so memory stays O(unique) under MaxMemoryBytes or many-part runs.
func (pb *dictEvalPartBuf) compactInPlace(
	layout *dictEvalAggLayout,
	compTbl *dictEvalPhase2Table,
	minSlabCap, maxSlabCap int,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) error {
	if pb.count <= 1 || pb.count <= pb.compactedCount {
		pb.compactedCount = pb.count
		pb.compactedBytes = pb.totalBytes
		return nil
	}
	compTbl.reset()
	for i := range pb.chunks {
		ch := &pb.chunks[i]
		if ch.recs == 0 {
			continue
		}
		cIdx := uint32(len(compTbl.zeroCopyChunks))
		compTbl.zeroCopyChunks = append(compTbl.zeroCopyChunks, ch.data)
		if err := compTbl.consumeChunkZeroCopy(cIdx, ch.data, ch.recs, layout, maxMem, curMem, peakMem); err != nil {
			clear(compTbl.zeroCopyChunks)
			compTbl.zeroCopyChunks = compTbl.zeroCopyChunks[:0]
			return err
		}
	}
	if pb.curRecs > 0 {
		cIdx := uint32(len(compTbl.zeroCopyChunks))
		compTbl.zeroCopyChunks = append(compTbl.zeroCopyChunks, pb.buf)
		if err := compTbl.consumeChunkZeroCopy(cIdx, pb.buf, pb.curRecs, layout, maxMem, curMem, peakMem); err != nil {
			clear(compTbl.zeroCopyChunks)
			compTbl.zeroCopyChunks = compTbl.zeroCopyChunks[:0]
			return err
		}
	}

	// Preserve old slabs until compacted records are serialized (since compTbl
	// holds zero-copy slices into them), then release all old slabs cleanly.
	oldChunks := pb.chunks
	oldBuf := pb.buf
	oldCurKind := pb.curKind
	oldCurRaw := pb.curRaw
	oldAccounted := pb.accounted

	var fresh dictEvalPartBuf
	var freshReserved int64
	rollbackFresh := func() {
		clear(compTbl.zeroCopyChunks)
		compTbl.zeroCopyChunks = compTbl.zeroCopyChunks[:0]
		fresh.releaseAll(nil)
		if freshReserved > 0 && curMem != nil {
			curMem.Add(-freshReserved)
		}
	}
	stride := layout.scalarStride
	numStr := layout.numStrExt
	hdrSize := 12 + stride*8 + numStr*4

	var strScratchBuf [4][]byte
	var strRefScratchBuf [4]uint64
	var recStrs [][]byte
	var recStrRefs []uint64
	if numStr <= len(strScratchBuf) {
		recStrs = strScratchBuf[:numStr]
		recStrRefs = strRefScratchBuf[:numStr]
	} else {
		recStrs = make([][]byte, numStr)
		recStrRefs = make([]uint64, numStr)
	}
	for gi := range compTbl.keys {
		km := compTbl.keys[gi]
		kb := compTbl.keyBytesAt(gi, km)
		recSize := hdrSize + len(kb)
		if numStr > 0 {
			base := gi * numStr
			for si := 0; si < numStr; si++ {
				m := compTbl.strMeta[base+si]
				if m.len == dictEvalStrUnset {
					recStrs[si] = nil
					recStrRefs[si] = 0
				} else if rawChunk := compTbl.strChunk[base+si]; (rawChunk & dictEvalChunkDictRef) != 0 {
					refID := rawChunk & dictEvalChunkIdxMask
					recStrRefs[si] = (uint64(refID) << 32) | uint64(m.off)
					recStrs[si] = nil
					recSize += 4
				} else if m.len == 0 {
					recStrs[si] = emptyNonNilBytes
					recStrRefs[si] = 0
				} else {
					recStrs[si] = compTbl.strBytesAt(base+si, m)
					recStrRefs[si] = 0
					recSize += int(m.len)
				}
			}
		}
		var sc []int64
		if stride > 0 {
			sc = compTbl.scalars[gi*stride : (gi+1)*stride]
		}
		wantCap := 0
		if len(fresh.buf)+recSize > cap(fresh.buf) {
			var curVal int64
			if curMem != nil {
				curVal = curMem.Load()
			}
			wantCap = chooseNextDictSlabCap(len(fresh.chunks), cap(fresh.buf), recSize, minSlabCap, maxSlabCap, maxMem, curVal)
			if curMem != nil {
				if !tryReserveAtomicMem(curMem, peakMem, int64(wantCap), maxMem) {
					rollbackFresh()
					return ErrMemoryLimitExceeded
				}
				freshReserved += int64(wantCap)
			}
		}
		fresh.appendRecordWithRefs(km.hash, kb, sc, stride, recStrs, recStrRefs, numStr, recSize, wantCap)
		if curMem != nil && fresh.capBytes != freshReserved {
			diff := fresh.capBytes - freshReserved
			if diff > 0 {
				if !tryReserveAtomicMem(curMem, peakMem, diff, maxMem) {
					rollbackFresh()
					return ErrMemoryLimitExceeded
				}
			} else {
				curMem.Add(diff)
			}
			freshReserved = fresh.capBytes
		}
	}
	clear(compTbl.zeroCopyChunks)
	compTbl.zeroCopyChunks = compTbl.zeroCopyChunks[:0]

	// Release old slabs now that compacted bytes are owned by fresh.
	for i := range oldChunks {
		releaseDictSlab(oldChunks[i].kind, oldChunks[i].raw)
		oldChunks[i] = dictPooledSlab{}
	}
	if oldCurRaw != nil {
		releaseDictSlab(oldCurKind, oldCurRaw)
	}
	_ = oldBuf

	fresh.compactedCount = fresh.count
	fresh.compactedBytes = fresh.totalBytes
	if curMem != nil {
		if oldAccounted > 0 {
			curMem.Add(-oldAccounted)
			fresh.accounted = freshReserved
		} else {
			if freshReserved > 0 {
				curMem.Add(-freshReserved)
			}
			fresh.accounted = 0
		}
	} else {
		fresh.accounted = oldAccounted
	}
	*pb = fresh
	return nil
}

type dictEvalWorkerParts struct {
	parts          []dictEvalPartBuf
	cachedCapBytes int64
}

var (
	dictEvalWorkerPartsPool      sync.Pool // *dictEvalWorkerParts (64-part default tier)
	dictEvalWorkerPartsTierPools [maxPhase2PartTiers]sync.Pool
)

func dictEvalWorkerPartsPoolFor(numParts int) *sync.Pool {
	if numParts == dictEvalDefaultParts {
		return &dictEvalWorkerPartsPool
	}
	if tier := partTierIndex(numParts); tier >= 0 {
		return &dictEvalWorkerPartsTierPools[tier]
	}
	return nil
}

func newDictEvalWorkerParts(numParts int) *dictEvalWorkerParts {
	return &dictEvalWorkerParts{
		parts: make([]dictEvalPartBuf, numParts),
	}
}

func acquireDictEvalWorkerParts(numParts, maxWarmSlabCap int, perWorkerMemCap int64) *dictEvalWorkerParts {
	if pool := dictEvalWorkerPartsPoolFor(numParts); pool != nil {
		if p := pool.Get(); p != nil {
			wp := p.(*dictEvalWorkerParts)
			if len(wp.parts) < numParts {
				for i := range wp.parts {
					wp.parts[i].releaseAll(nil)
				}
				wp.parts = make([]dictEvalPartBuf, numParts)
			} else if len(wp.parts) > numParts {
				for i := numParts; i < len(wp.parts); i++ {
					wp.parts[i].releaseAll(nil)
				}
				wp.parts = wp.parts[:numParts]
			}
			var sum int64
			for i := 0; i < numParts; i++ {
				pb := &wp.parts[i]
				pb.buf = pb.buf[:0]
				pb.curRecs = 0
				pb.count = 0
				pb.totalBytes = 0
				pb.compactedCount = 0
				pb.compactedBytes = 0
				pb.capBytes = int64(cap(pb.buf))
				if cap(pb.buf) > maxWarmSlabCap || (perWorkerMemCap > 0 && sum+pb.capBytes > perWorkerMemCap) {
					pb.releaseAll(nil)
					continue
				}
				pb.accounted = pb.capBytes
				sum += pb.capBytes
			}
			wp.cachedCapBytes = sum
			return wp
		}
	}
	return newDictEvalWorkerParts(numParts)
}

func releaseDictEvalWorkerParts(wp *dictEvalWorkerParts, curMem *atomic.Int64) {
	if wp == nil {
		return
	}
	var total int64
	for i := range wp.parts {
		pb := &wp.parts[i]
		if pb.accounted > 0 {
			if curMem != nil {
				curMem.Add(-pb.accounted)
			}
			pb.accounted = 0
		}
		pb.releaseOverflow(nil)
		if total+pb.capBytes > maxPooledDictEvalWorkerB {
			pb.releaseAll(nil)
			continue
		}
		total += pb.capBytes
	}
	wp.cachedCapBytes = total
	if pool := dictEvalWorkerPartsPoolFor(len(wp.parts)); pool != nil {
		pool.Put(wp)
	}
}

// ============================================================================
// Phase-2 L2-Resident Partition Aggregation Table (4-byte buckets, pooled)
// ============================================================================

type dictEvalStrMeta struct {
	off uint32
	len uint32 // dictEvalStrUnset when unset/NULL
	pfx uint64 // bePrefix8 of winning string
}

type dictEvalPhase2Table struct {
	buckets        []uint32 // 0 = empty; (tag<<24)|idx with tag = (h>>46)&0xFF (clamped 0->1)
	keys           []sameDictKeyMeta
	keyChunk       []uint32 // chunk index into zeroCopyChunks when zero-copy mode is active
	keyArena       []byte
	scalars        []int64
	strMeta        []dictEvalStrMeta
	strChunk       []uint32 // chunk index into zeroCopyChunks (or dictEvalChunkDictRef|refID) for each strMeta slot
	strArena       []byte
	strArenaDead   int64
	zeroCopyChunks [][]byte              // immutable Phase-1 slabs alive for current partition/compaction
	dictReg        *radixDictRefRegistry // non-nil only during Phase-1 compactInPlace (never pooled)
	dictRefs       []radixDictRef        // immutable lock-free Phase-2 snapshot (never pooled)
	scalarStride   int
	numStrExt      int
	limit          int
	accounted      int64
}

var dictEvalPhase2TablePool sync.Pool // *dictEvalPhase2Table

func acquireDictEvalPhase2Table(initCap, scalarStride, numStrExt int, maxBudget int64) *dictEvalPhase2Table {
	if p := dictEvalPhase2TablePool.Get(); p != nil {
		t := p.(*dictEvalPhase2Table)
		if maxBudget <= 0 || t.approxBytes() <= maxBudget {
			t.scalarStride = scalarStride
			t.numStrExt = numStrExt
			t.accounted = 0
			t.dictReg = nil
			t.dictRefs = nil
			t.reset()
			return t
		}
		dictEvalPhase2TablePool.Put(t)
	}
	return newDictEvalPhase2Table(initCap, scalarStride, numStrExt)
}

func releaseDictEvalPhase2Table(t *dictEvalPhase2Table) {
	if t == nil {
		return
	}
	t.dictReg = nil
	t.dictRefs = nil
	if t.approxBytes() > maxPooledColumnarSlabBytes {
		return
	}
	clear(t.zeroCopyChunks)
	t.zeroCopyChunks = t.zeroCopyChunks[:0]
	t.keys = t.keys[:0]
	t.keyChunk = t.keyChunk[:0]
	t.keyArena = t.keyArena[:0]
	t.scalars = t.scalars[:0]
	t.strMeta = t.strMeta[:0]
	t.strChunk = t.strChunk[:0]
	t.strArena = t.strArena[:0]
	t.strArenaDead = 0
	t.accounted = 0
	dictEvalPhase2TablePool.Put(t)
}

func newDictEvalPhase2Table(initCap, scalarStride, numStrExt int) *dictEvalPhase2Table {
	c := 64
	for c < initCap {
		c <<= 1
	}
	return &dictEvalPhase2Table{
		buckets:      make([]uint32, c),
		scalarStride: scalarStride,
		numStrExt:    numStrExt,
		limit:        (c * 7) / 10,
	}
}

func (t *dictEvalPhase2Table) approxBytes() int64 {
	return int64(len(t.buckets))*4 +
		int64(cap(t.keys))*16 +
		int64(cap(t.keyChunk))*4 +
		int64(cap(t.keyArena)) +
		int64(cap(t.scalars))*8 +
		int64(cap(t.strMeta))*16 +
		int64(cap(t.strChunk))*4 +
		int64(cap(t.strArena))
}

func (t *dictEvalPhase2Table) reset() {
	clear(t.buckets)
	clear(t.zeroCopyChunks)
	t.zeroCopyChunks = t.zeroCopyChunks[:0]
	t.keys = t.keys[:0]
	t.keyChunk = t.keyChunk[:0]
	t.keyArena = t.keyArena[:0]
	t.scalars = t.scalars[:0]
	t.strMeta = t.strMeta[:0]
	t.strChunk = t.strChunk[:0]
	t.strArena = t.strArena[:0]
	t.strArenaDead = 0
}

func (t *dictEvalPhase2Table) keyBytesAt(gi int, km sameDictKeyMeta) []byte {
	return t.keyArena[km.off : km.off+km.length]
}

// dictRefMaxMem reserves at least 50% of maxMem unpinned for Phase-1 slabs and
// Phase-2 merge/result tables so dictionary pins under tight bounded budgets
// (>= 4 MiB) never crowd out Phase 2 and trigger ErrMemoryLimitExceeded where
// forced-inline extrema would fit.
func dictRefMaxMem(maxMem int64) int64 {
	if maxMem <= 0 {
		return 0
	}
	return maxMem / 2
}

func (t *dictEvalPhase2Table) resolveDictRefBytes(refID, code uint32) []byte {
	var d radixDictRef
	if len(t.dictRefs) > 0 {
		d = t.dictRefs[refID]
	} else {
		t.dictReg.mu.Lock()
		d = t.dictReg.refs[refID]
		t.dictReg.mu.Unlock()
	}
	s := d.offsets[code]
	e := d.offsets[code+1]
	if s == e {
		return emptyNonNilBytes
	}
	return d.arena[s:e]
}

func (t *dictEvalPhase2Table) strBytesAt(idx int, m dictEvalStrMeta) []byte {
	if idx < len(t.strChunk) {
		if rawChunk := t.strChunk[idx]; (rawChunk & dictEvalChunkDictRef) != 0 {
			return t.resolveDictRefBytes(rawChunk&dictEvalChunkIdxMask, m.off)
		}
	}
	if len(t.zeroCopyChunks) > 0 {
		cIdx := t.strChunk[idx] & dictEvalChunkIdxMask
		return t.zeroCopyChunks[cIdx][m.off : m.off+m.len]
	}
	return t.strArena[m.off : m.off+m.len]
}

func (t *dictEvalPhase2Table) ensureEmptyCap(wantCap int) {
	if len(t.keys) != 0 || wantCap <= len(t.buckets) {
		return
	}
	c := len(t.buckets)
	if c < 64 {
		c = 64
	}
	for c < wantCap {
		c <<= 1
	}
	t.buckets = make([]uint32, c)
	t.limit = (c * 7) / 10
}

func (t *dictEvalPhase2Table) ensureEmptyEntryCap(wantEntries int) {
	if len(t.keys) != 0 || wantEntries <= 0 {
		return
	}
	if cap(t.keys) < wantEntries {
		t.keys = make([]sameDictKeyMeta, 0, wantEntries)
	}
	if wantArena := min(wantEntries*16, 1<<20); cap(t.keyArena) < wantArena {
		t.keyArena = make([]byte, 0, wantArena)
	}
	if t.scalarStride > 0 && cap(t.scalars) < wantEntries*t.scalarStride {
		t.scalars = make([]int64, 0, wantEntries*t.scalarStride)
	}
	if t.numStrExt > 0 {
		needStr := wantEntries * t.numStrExt
		if cap(t.strMeta) < needStr {
			t.strMeta = make([]dictEvalStrMeta, 0, needStr)
		}
		if cap(t.strChunk) < needStr {
			t.strChunk = make([]uint32, 0, needStr)
		}
	}
}

func (t *dictEvalPhase2Table) grow() {
	newCap := len(t.buckets) * 2
	newBuckets := make([]uint32, newCap)
	mask := uint64(newCap - 1)
	for i := range t.keys {
		h := t.keys[i].hash
		tagHi := uint32((h>>46)&0xFF) << 24
		if tagHi == 0 {
			tagHi = 1 << 24
		}
		pos := h & mask
		for newBuckets[pos] != 0 {
			pos = (pos + 1) & mask
		}
		newBuckets[pos] = tagHi | uint32(i)
	}
	t.buckets = newBuckets
	t.limit = (newCap * 7) / 10
}

func (t *dictEvalPhase2Table) projectedBytesAfterInsertZeroCopy(addKeyLen int) int64 {
	bLen := int64(len(t.buckets))
	if len(t.keys) >= t.limit {
		bLen *= 2
	}
	kCap := int64(cap(t.keys))
	if len(t.keys)+1 > cap(t.keys) {
		kCap = max(kCap*2, int64(len(t.keys)+1))
	}
	kaCap := int64(cap(t.keyArena))
	if need := int64(len(t.keyArena)) + int64(addKeyLen); need > kaCap {
		kaCap = max(kaCap*2, need)
	}
	scCap := int64(cap(t.scalars))
	if t.scalarStride > 0 && len(t.scalars)+t.scalarStride > cap(t.scalars) {
		scCap = max(scCap*2, int64(len(t.scalars)+t.scalarStride))
	}
	smCap := int64(cap(t.strMeta))
	stcCap := int64(cap(t.strChunk))
	if t.numStrExt > 0 {
		if len(t.strMeta)+t.numStrExt > cap(t.strMeta) {
			smCap = max(smCap*2, int64(len(t.strMeta)+t.numStrExt))
		}
		if len(t.strChunk)+t.numStrExt > cap(t.strChunk) {
			stcCap = max(stcCap*2, int64(len(t.strChunk)+t.numStrExt))
		}
	}
	return bLen*4 + kCap*16 + int64(cap(t.keyChunk))*4 + kaCap + scCap*8 + smCap*16 + stcCap*4 + int64(cap(t.strArena))
}

func (t *dictEvalPhase2Table) findOrInsertZeroCopy(
	_ uint32,
	kb []byte,
	_ uint32,
	h uint64,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) (int, bool, error) {
	tagHi := uint32((h>>46)&0xFF) << 24
	if tagHi == 0 {
		tagHi = 1 << 24
	}
	buckets := t.buckets
	keys := t.keys
	keyArena := t.keyArena
	blen := uint32(len(kb))
	mask := uint64(len(buckets) - 1)
	pos := h & mask
	for {
		e := buckets[pos]
		if e == 0 {
			break
		}
		if d := e ^ tagHi; d < (1 << 24) {
			idx := int(d)
			km := keys[idx]
			if km.hash == h && km.length == blen {
				if dictEvalBytesEqualSameLen(keyArena[km.off:km.off+blen], kb) {
					return idx, false, nil
				}
			}
		}
		pos = (pos + 1) & mask
	}

	idx := len(keys)
	if idx < t.limit &&
		idx < cap(keys) &&
		len(keyArena)+len(kb) <= cap(keyArena) &&
		(t.scalarStride == 0 || len(t.scalars)+t.scalarStride <= cap(t.scalars)) &&
		(t.numStrExt == 0 || (len(t.strMeta)+t.numStrExt <= cap(t.strMeta) && len(t.strChunk)+t.numStrExt <= cap(t.strChunk))) &&
		idx < dictEvalMaxGroupsPerTbl &&
		uint64(len(keyArena))+uint64(len(kb)) <= math.MaxUint32 {
		buckets[pos] = tagHi | uint32(idx)
		off := uint32(len(keyArena))
		newArena := keyArena[:len(keyArena)+len(kb)]
		copyShortNonOverlapping(newArena[off:], kb)
		t.keyArena = newArena
		t.keys = append(keys, sameDictKeyMeta{hash: h, off: off, length: blen})
		if t.scalarStride > 0 {
			t.scalars = t.scalars[:len(t.scalars)+t.scalarStride]
		}
		if t.numStrExt > 0 {
			oldLen := len(t.strMeta)
			need := oldLen + t.numStrExt
			t.strMeta = t.strMeta[:need]
			t.strChunk = t.strChunk[:need]
			for i := oldLen; i < need; i++ {
				t.strMeta[i].len = dictEvalStrUnset
				t.strChunk[i] = 0
			}
		}
		return idx, true, nil
	}

	return t.insertZeroCopySlow(kb, h, tagHi, pos, maxMem, curMem, peakMem)
}

//go:noinline
func (t *dictEvalPhase2Table) insertZeroCopySlow(
	kb []byte,
	h uint64,
	tagHi uint32,
	pos uint64,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) (int, bool, error) {
	keys := t.keys
	keyArena := t.keyArena
	blen := uint32(len(kb))
	if len(keys) >= dictEvalMaxGroupsPerTbl || uint64(len(keyArena))+uint64(len(kb)) > math.MaxUint32 {
		return -1, false, ErrMemoryLimitExceeded
	}
	willGrow := len(keys) >= t.limit ||
		len(keys) >= cap(keys) ||
		len(keyArena)+len(kb) > cap(keyArena) ||
		(t.scalarStride > 0 && len(t.scalars)+t.scalarStride > cap(t.scalars)) ||
		(t.numStrExt > 0 && (len(t.strMeta)+t.numStrExt > cap(t.strMeta) || len(t.strChunk)+t.numStrExt > cap(t.strChunk)))

	if willGrow && maxMem > 0 && curMem != nil {
		proj := t.projectedBytesAfterInsertZeroCopy(len(kb))
		if proj > t.accounted && curMem.Load()+(proj-t.accounted) > maxMem {
			return -1, false, ErrMemoryLimitExceeded
		}
	}

	buckets := t.buckets
	if len(t.keys) >= t.limit {
		t.grow()
		buckets = t.buckets
		mask := uint64(len(buckets) - 1)
		pos = h & mask
		for buckets[pos] != 0 {
			pos = (pos + 1) & mask
		}
	}

	idx := len(t.keys)
	buckets[pos] = tagHi | uint32(idx)
	off := uint32(len(t.keyArena))
	t.keyArena = append(t.keyArena, kb...)
	t.keys = append(t.keys, sameDictKeyMeta{hash: h, off: off, length: blen})
	if t.scalarStride > 0 {
		oldLen := len(t.scalars)
		need := oldLen + t.scalarStride
		if cap(t.scalars) >= need {
			t.scalars = t.scalars[:need]
		} else {
			newCap := max(cap(t.scalars)*2, need)
			grown := make([]int64, need, newCap)
			copy(grown, t.scalars)
			t.scalars = grown
		}
	}
	if t.numStrExt > 0 {
		oldLen := len(t.strMeta)
		need := oldLen + t.numStrExt
		if cap(t.strMeta) >= need {
			t.strMeta = t.strMeta[:need]
		} else {
			newCap := max(cap(t.strMeta)*2, need)
			grown := make([]dictEvalStrMeta, need, newCap)
			copy(grown, t.strMeta)
			t.strMeta = grown
		}
		if cap(t.strChunk) >= need {
			t.strChunk = t.strChunk[:need]
		} else {
			newCap := max(cap(t.strChunk)*2, need)
			grown := make([]uint32, need, newCap)
			copy(grown, t.strChunk)
			t.strChunk = grown
		}
		for i := oldLen; i < need; i++ {
			t.strMeta[i].len = dictEvalStrUnset
			t.strChunk[i] = 0
		}
	}
	if willGrow && curMem != nil {
		curBytes := t.approxBytes()
		if curBytes > t.accounted {
			if !tryReserveAtomicMem(curMem, peakMem, curBytes-t.accounted, maxMem) {
				return -1, false, ErrMemoryLimitExceeded
			}
			t.accounted = curBytes
		}
	}
	return idx, true, nil
}

func (t *dictEvalPhase2Table) updateStrExtZeroCopy(
	gi, si int,
	isMax bool,
	chunkIdx uint32,
	valOff uint32,
	val []byte,
) {
	slot := gi*t.numStrExt + si
	m := &t.strMeta[slot]
	if m.len == dictEvalStrUnset {
		// Lazy MIN/MAX: record chunk offset/length without dereferencing val's
		// payload bytes; prefix is loaded only if a second record hits this group.
		m.off = valOff
		m.len = uint32(len(val))
		t.strChunk[slot] = chunkIdx // dictEvalChunkPfxValid & dictEvalChunkDictRef clear
		return
	}

	rawChunk := t.strChunk[slot]
	cIdx := rawChunk & dictEvalChunkIdxMask
	isPrevRef := (rawChunk & dictEvalChunkDictRef) != 0
	var prevBytes []byte
	if (rawChunk & dictEvalChunkPfxValid) == 0 {
		if isPrevRef {
			prevBytes = t.resolveDictRefBytes(cIdx, m.off)
		} else {
			prevBytes = t.zeroCopyChunks[cIdx][m.off : m.off+m.len]
		}
		m.pfx = bePrefix8(prevBytes)
		t.strChunk[slot] = rawChunk | dictEvalChunkPfxValid
	}
	pfx := bePrefix8(val)

	var better bool
	if !isMax {
		if pfx < m.pfx {
			better = true
		} else if pfx == m.pfx {
			if prevBytes == nil {
				if isPrevRef {
					prevBytes = t.resolveDictRefBytes(cIdx, m.off)
				} else {
					prevBytes = t.zeroCopyChunks[cIdx][m.off : m.off+m.len]
				}
			}
			better = compareBytesAfterPrefix8(val, prevBytes) < 0
		}
	} else {
		if pfx > m.pfx {
			better = true
		} else if pfx == m.pfx {
			if prevBytes == nil {
				if isPrevRef {
					prevBytes = t.resolveDictRefBytes(cIdx, m.off)
				} else {
					prevBytes = t.zeroCopyChunks[cIdx][m.off : m.off+m.len]
				}
			}
			better = compareBytesAfterPrefix8(val, prevBytes) > 0
		}
	}
	if better {
		m.off = valOff
		m.len = uint32(len(val))
		m.pfx = pfx
		t.strChunk[slot] = chunkIdx | dictEvalChunkPfxValid
	}
}

func (t *dictEvalPhase2Table) updateStrExtDictRef(
	gi, si int,
	isMax bool,
	refID, code uint32,
) {
	slot := gi*t.numStrExt + si
	m := &t.strMeta[slot]
	if m.len == dictEvalStrUnset {
		// Lazy MIN/MAX: store (refID, code) without touching dictionary bytes.
		m.off = code
		m.len = 0
		t.strChunk[slot] = dictEvalChunkDictRef | refID
		return
	}

	rawChunk := t.strChunk[slot]
	cIdx := rawChunk & dictEvalChunkIdxMask
	isPrevRef := (rawChunk & dictEvalChunkDictRef) != 0
	if isPrevRef && cIdx == refID && m.off == code {
		return
	}
	var prevBytes []byte
	if (rawChunk & dictEvalChunkPfxValid) == 0 {
		if isPrevRef {
			prevBytes = t.resolveDictRefBytes(cIdx, m.off)
		} else {
			prevBytes = t.zeroCopyChunks[cIdx][m.off : m.off+m.len]
		}
		m.pfx = bePrefix8(prevBytes)
		t.strChunk[slot] = rawChunk | dictEvalChunkPfxValid
	}
	val := t.resolveDictRefBytes(refID, code)
	pfx := bePrefix8(val)

	var better bool
	if !isMax {
		if pfx < m.pfx {
			better = true
		} else if pfx == m.pfx {
			if prevBytes == nil {
				if isPrevRef {
					prevBytes = t.resolveDictRefBytes(cIdx, m.off)
				} else {
					prevBytes = t.zeroCopyChunks[cIdx][m.off : m.off+m.len]
				}
			}
			better = compareBytesAfterPrefix8(val, prevBytes) < 0
		}
	} else {
		if pfx > m.pfx {
			better = true
		} else if pfx == m.pfx {
			if prevBytes == nil {
				if isPrevRef {
					prevBytes = t.resolveDictRefBytes(cIdx, m.off)
				} else {
					prevBytes = t.zeroCopyChunks[cIdx][m.off : m.off+m.len]
				}
			}
			better = compareBytesAfterPrefix8(val, prevBytes) > 0
		}
	}
	if better {
		m.off = code
		m.len = 0
		m.pfx = pfx
		t.strChunk[slot] = dictEvalChunkDictRef | dictEvalChunkPfxValid | refID
	}
}

func (t *dictEvalPhase2Table) consumeChunkZeroCopy(
	chunkIdx uint32,
	buf []byte,
	count int,
	layout *dictEvalAggLayout,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) error {
	switch layout.fastKind {
	case dictEvalLayoutSumAvgAndCount1Str:
		// Specialized hot loop: stride==4 ([avg/sum(3), count(1)] in either order) + 1 string MIN/MAX.
		const (
			hdrSize = 12 + 4*8 + 4 // 48 bytes
		)
		sumOff := layout.fastSumOff
		cntOff := layout.fastCntOff
		sumByteOff := 12 + sumOff*8
		cntByteOff := 12 + cntOff*8
		isMax := layout.fastStrIsMax
		pos := 0
		for i := 0; i < count; i++ {
			rec := buf[pos:]
			h := binary.LittleEndian.Uint64(rec[0:8])
			kl := int(binary.LittleEndian.Uint32(rec[8:12]))
			sl := binary.LittleEndian.Uint32(rec[44:48])
			kStart := pos + hdrSize
			kb := buf[kStart : kStart+kl]
			sPos := kStart + kl

			gi, isNew, err := t.findOrInsertZeroCopy(chunkIdx, kb, uint32(kStart), h, maxMem, curMem, peakMem)
			if err != nil {
				return err
			}
			base := gi * 4
			dst := t.scalars[base : base+4]
			_ = dst[3]
			if isNew {
				dst[0] = int64(binary.LittleEndian.Uint64(rec[12:20]))
				dst[1] = int64(binary.LittleEndian.Uint64(rec[20:28]))
				dst[2] = int64(binary.LittleEndian.Uint64(rec[28:36]))
				dst[3] = int64(binary.LittleEndian.Uint64(rec[36:44]))
			} else {
				sc := int64(binary.LittleEndian.Uint64(rec[sumByteOff : sumByteOff+8]))
				if sc != 0 {
					dst[sumOff] += sc
					prev := uint64(dst[sumOff+1])
					sLo := binary.LittleEndian.Uint64(rec[sumByteOff+8 : sumByteOff+16])
					sHi := int64(binary.LittleEndian.Uint64(rec[sumByteOff+16 : sumByteOff+24]))
					sumLo := prev + sLo
					sumHi := dst[sumOff+2] + sHi
					if sumLo < prev {
						sumHi++
					}
					dst[sumOff+1] = int64(sumLo)
					dst[sumOff+2] = sumHi
				}
				dst[cntOff] += int64(binary.LittleEndian.Uint64(rec[cntByteOff : cntByteOff+8]))
			}
			if sl != dictEvalStrUnset {
				if (sl & dictEvalStrDictRefBit) != 0 {
					refID := sl & dictEvalChunkIdxMask
					code := binary.LittleEndian.Uint32(buf[sPos : sPos+4])
					if isNew {
						m := &t.strMeta[gi]
						m.off = code
						m.len = 0
						t.strChunk[gi] = dictEvalChunkDictRef | refID
					} else {
						t.updateStrExtDictRef(gi, 0, isMax, refID, code)
					}
					sPos += 4
				} else {
					if isNew {
						m := &t.strMeta[gi]
						m.off = uint32(sPos)
						m.len = sl
						t.strChunk[gi] = chunkIdx
					} else {
						sb := buf[sPos : sPos+int(sl)]
						t.updateStrExtZeroCopy(gi, 0, isMax, chunkIdx, uint32(sPos), sb)
					}
					sPos += int(sl)
				}
			}
			pos = sPos
		}
		return nil

	case dictEvalLayoutCountOnly:
		const hdrSize = 20
		pos := 0
		for i := 0; i < count; i++ {
			rec := buf[pos:]
			h := binary.LittleEndian.Uint64(rec[0:8])
			kl := int(binary.LittleEndian.Uint32(rec[8:12]))
			sc := int64(binary.LittleEndian.Uint64(rec[12:20]))
			kStart := pos + hdrSize
			kb := buf[kStart : kStart+kl]
			gi, isNew, err := t.findOrInsertZeroCopy(chunkIdx, kb, uint32(kStart), h, maxMem, curMem, peakMem)
			if err != nil {
				return err
			}
			if isNew {
				t.scalars[gi] = sc
			} else {
				t.scalars[gi] += sc
			}
			pos = kStart + kl
		}
		return nil
	}

	stride := layout.scalarStride
	numStr := layout.numStrExt
	scalarBytes := stride * 8
	strLenOff := 12 + scalarBytes
	hdrSize := strLenOff + numStr*4
	pos := 0
	for i := 0; i < count; i++ {
		h := binary.LittleEndian.Uint64(buf[pos : pos+8])
		kl := int(binary.LittleEndian.Uint32(buf[pos+8 : pos+12]))
		scSlice := buf[pos+12 : pos+strLenOff]
		slSlice := buf[pos+strLenOff : pos+hdrSize]
		kStart := pos + hdrSize
		kb := buf[kStart : kStart+kl]
		sPos := kStart + kl

		gi, isNew, err := t.findOrInsertZeroCopy(chunkIdx, kb, uint32(kStart), h, maxMem, curMem, peakMem)
		if err != nil {
			return err
		}
		if stride > 0 {
			dstSc := t.scalars[gi*stride : (gi+1)*stride]
			if isNew {
				decodeDictEvalScalarsBytes(dstSc, scSlice, stride)
			} else {
				mergeDictEvalScalarsBytes(dstSc, scSlice, layout)
			}
		}
		if numStr > 0 {
			for si, se := range layout.strExts {
				sl := binary.LittleEndian.Uint32(slSlice[si*4 : si*4+4])
				if sl == dictEvalStrUnset {
					continue
				}
				if (sl & dictEvalStrDictRefBit) != 0 {
					refID := sl & dictEvalChunkIdxMask
					code := binary.LittleEndian.Uint32(buf[sPos : sPos+4])
					t.updateStrExtDictRef(gi, si, se.isMax, refID, code)
					sPos += 4
				} else {
					sb := buf[sPos : sPos+int(sl)]
					t.updateStrExtZeroCopy(gi, si, se.isMax, chunkIdx, uint32(sPos), sb)
					sPos += int(sl)
				}
			}
		}
		pos = sPos
	}
	return nil
}

func (t *dictEvalPhase2Table) tryCompactStrArena(maxMem int64, curMem, peakMem *atomic.Int64) {
	if len(t.strArena) == 0 || t.numStrExt == 0 {
		t.strArenaDead = 0
		return
	}
	var liveBytes int64
	for i := range t.strMeta {
		if l := t.strMeta[i].len; l != dictEvalStrUnset {
			liveBytes += int64(l)
		}
	}
	if liveBytes == 0 {
		for i := range t.strMeta {
			if t.strMeta[i].len == 0 {
				t.strMeta[i].off = 0
			}
		}
		t.strArena = t.strArena[:0]
		t.strArenaDead = 0
		return
	}
	if liveBytes >= int64(len(t.strArena)) {
		t.strArenaDead = 0
		return
	}
	if curMem != nil && maxMem > 0 && !tryReserveAtomicMem(curMem, peakMem, liveBytes, maxMem) {
		return
	}
	compacted := make([]byte, 0, int(liveBytes))
	for i := range t.strMeta {
		m := &t.strMeta[i]
		if m.len == dictEvalStrUnset {
			continue
		}
		if m.len == 0 {
			m.off = 0
			continue
		}
		newOff := uint32(len(compacted))
		compacted = append(compacted, t.strArena[m.off:m.off+m.len]...)
		m.off = newOff
	}
	t.strArena = compacted
	t.strArenaDead = 0
	if curMem != nil {
		if maxMem > 0 {
			curMem.Add(-liveBytes)
		}
		curBytes := t.approxBytes()
		if curBytes < t.accounted {
			curMem.Add(curBytes - t.accounted)
			t.accounted = curBytes
		} else if curBytes > t.accounted {
			if tryReserveAtomicMem(curMem, peakMem, curBytes-t.accounted, maxMem) {
				t.accounted = curBytes
			}
		}
	}
}

func (t *dictEvalPhase2Table) ensureStrArenaCap(addLen int, maxMem int64, curMem, peakMem *atomic.Int64) error {
	if len(t.strArena)+addLen <= cap(t.strArena) {
		if uint64(len(t.strArena))+uint64(addLen) > math.MaxUint32 {
			return ErrMemoryLimitExceeded
		}
		return nil
	}
	if t.strArenaDead > int64(len(t.strArena))/2 {
		t.tryCompactStrArena(maxMem, curMem, peakMem)
		if len(t.strArena)+addLen <= cap(t.strArena) && uint64(len(t.strArena))+uint64(addLen) <= math.MaxUint32 {
			return nil
		}
	}
	need := len(t.strArena) + addLen
	if uint64(need) > math.MaxUint32 {
		return ErrMemoryLimitExceeded
	}
	oldCap := cap(t.strArena)
	newCap := max(oldCap*2, need)
	if newCap < 256 {
		newCap = max(256, need)
	}
	var preReserved int64
	if maxMem > 0 && curMem != nil {
		// Reserve the full replacement buffer capacity while both the old
		// arena (already charged in t.accounted) and grown slice coexist
		// during copy; oldCap is refunded immediately after swapping below.
		if curMem.Load()+int64(newCap) > maxMem {
			newCap = need
		}
		if !tryReserveAtomicMem(curMem, peakMem, int64(newCap), maxMem) {
			return ErrMemoryLimitExceeded
		}
		preReserved = int64(newCap)
	}
	grown := make([]byte, len(t.strArena), newCap)
	copy(grown, t.strArena)
	t.strArena = grown
	if curMem != nil {
		actualAccounted := t.accounted + preReserved
		curBytes := t.approxBytes()
		if curBytes > actualAccounted {
			if tryReserveAtomicMem(curMem, peakMem, curBytes-actualAccounted, maxMem) {
				t.accounted = curBytes
			} else {
				t.accounted = actualAccounted
			}
		} else if curBytes < actualAccounted {
			curMem.Add(curBytes - actualAccounted)
			t.accounted = curBytes
		} else {
			t.accounted = curBytes
		}
	}
	return nil
}

func (t *dictEvalPhase2Table) updateStrExtCopied(
	gi, si int,
	isMax bool,
	val []byte,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) error {
	slot := gi*t.numStrExt + si
	m := &t.strMeta[slot]
	pfx := bePrefix8(val)
	if m.len == dictEvalStrUnset {
		if len(val) == 0 {
			m.off = 0
			m.len = 0
			m.pfx = 0
			return nil
		}
		if err := t.ensureStrArenaCap(len(val), maxMem, curMem, peakMem); err != nil {
			return err
		}
		off := uint32(len(t.strArena))
		t.strArena = append(t.strArena, val...)
		m.off = off
		m.len = uint32(len(val))
		m.pfx = pfx
		return nil
	}

	var better bool
	if !isMax {
		if pfx < m.pfx {
			better = true
		} else if pfx == m.pfx {
			better = compareBytesAfterPrefix8(val, t.strArena[m.off:m.off+m.len]) < 0
		}
	} else {
		if pfx > m.pfx {
			better = true
		} else if pfx == m.pfx {
			better = compareBytesAfterPrefix8(val, t.strArena[m.off:m.off+m.len]) > 0
		}
	}
	if !better {
		return nil
	}
	if uint32(len(val)) <= m.len {
		if len(val) > 0 {
			copy(t.strArena[m.off:], val)
		} else {
			m.off = 0
		}
		t.strArenaDead += int64(m.len) - int64(len(val))
		m.len = uint32(len(val))
		m.pfx = pfx
		return nil
	}
	t.strArenaDead += int64(m.len)
	if err := t.ensureStrArenaCap(len(val), maxMem, curMem, peakMem); err != nil {
		return err
	}
	off := uint32(len(t.strArena))
	t.strArena = append(t.strArena, val...)
	m.off = off
	m.len = uint32(len(val))
	m.pfx = pfx
	return nil
}

// consumeChunkCopied streams packed records from a transient (spilled) chunk
// into t without retaining buf after returning. Winning MIN/MAX strings are
// copied into t.strArena (with in-place overwrite when shorter) so memory stays
// strictly O(unique groups) rather than O(input spilled bytes).
func (t *dictEvalPhase2Table) consumeChunkCopied(
	buf []byte,
	count int,
	layout *dictEvalAggLayout,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) error {
	return t.consumeChunkCopiedInternal(buf, count, layout, maxMem, curMem, peakMem, nil)
}

func (t *dictEvalPhase2Table) consumeChunkCopiedInternal(
	buf []byte,
	count int,
	layout *dictEvalAggLayout,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
	dictRefReads *int64,
) error {
	stride := layout.scalarStride
	numStr := layout.numStrExt
	scalarBytes := stride * 8
	strLenOff := 12 + scalarBytes
	hdrSize := strLenOff + numStr*4
	pos := 0
	for i := 0; i < count; i++ {
		if len(buf)-pos < hdrSize {
			return fmt.Errorf("query: truncated dict-eval spilled chunk header at rec %d/%d", i, count)
		}
		h := binary.LittleEndian.Uint64(buf[pos : pos+8])
		kl := int(binary.LittleEndian.Uint32(buf[pos+8 : pos+12]))
		scSlice := buf[pos+12 : pos+strLenOff]
		slSlice := buf[pos+strLenOff : pos+hdrSize]
		kStart := pos + hdrSize
		if kl < 0 || len(buf)-kStart < kl {
			return fmt.Errorf("query: truncated dict-eval spilled chunk key at rec %d/%d", i, count)
		}
		kb := buf[kStart : kStart+kl]
		sPos := kStart + kl

		gi, isNew, err := t.findOrInsertZeroCopy(0, kb, 0, h, maxMem, curMem, peakMem)
		if err != nil {
			return err
		}
		if stride > 0 {
			dstSc := t.scalars[gi*stride : (gi+1)*stride]
			if isNew {
				decodeDictEvalScalarsBytes(dstSc, scSlice, stride)
			} else {
				mergeDictEvalScalarsBytes(dstSc, scSlice, layout)
			}
		}
		if numStr > 0 {
			for si, se := range layout.strExts {
				sl := binary.LittleEndian.Uint32(slSlice[si*4 : si*4+4])
				if sl == dictEvalStrUnset {
					continue
				}
				var sb []byte
				if (sl & dictEvalStrDictRefBit) != 0 {
					if len(buf)-sPos < 4 {
						return fmt.Errorf("query: truncated dict-eval spilled chunk dict-ref at rec %d/%d", i, count)
					}
					refID := sl & dictEvalChunkIdxMask
					code := binary.LittleEndian.Uint32(buf[sPos : sPos+4])
					sPos += 4
					if refID == 0 || int(refID) >= len(t.dictRefs) {
						return fmt.Errorf("query: invalid dict-eval spilled dict-ref %d at rec %d/%d", refID, i, count)
					}
					d := t.dictRefs[refID]
					if int(code)+1 >= len(d.offsets) {
						return fmt.Errorf("query: out-of-range dict-eval spilled dict-code %d at rec %d/%d", code, i, count)
					}
					sb = d.arena[d.offsets[code]:d.offsets[code+1]]
					if dictRefReads != nil {
						*dictRefReads++
					}
				} else {
					if uint64(sl) > uint64(len(buf)-sPos) {
						return fmt.Errorf("query: truncated dict-eval spilled chunk string at rec %d/%d", i, count)
					}
					sb = buf[sPos : sPos+int(sl)]
					sPos += int(sl)
				}
				if err := t.updateStrExtCopied(gi, si, se.isMax, sb, maxMem, curMem, peakMem); err != nil {
					return err
				}
			}
		}
		pos = sPos
	}
	return nil
}

func (t *dictEvalPhase2Table) fillTupleBorrowed(
	gi int,
	layout *dictEvalAggLayout,
	semantics NullSemantics,
	exactIntSumString bool,
	dst []Value,
) {
	km := t.keys[gi]
	dst[0] = StringBytesValue(t.keyBytesAt(gi, km))
	if t.scalarStride > 0 {
		words := t.scalars[gi*t.scalarStride : (gi+1)*t.scalarStride]
		for _, s := range layout.scalars {
			dst[1+s.aggIdx] = finalizeDictEvalScalar(words, s, semantics, exactIntSumString)
		}
	}
	if t.numStrExt > 0 {
		base := gi * t.numStrExt
		for _, se := range layout.strExts {
			m := t.strMeta[base+se.strIdx]
			if m.len == dictEvalStrUnset {
				dst[1+se.aggIdx] = NullValue()
			} else {
				dst[1+se.aggIdx] = StringBytesValue(t.strBytesAt(base+se.strIdx, m))
			}
		}
	}
	for _, ai := range layout.sameKeyStrAggIdxs {
		dst[1+ai] = dst[0]
	}
}

func cloneTupleOwned(src []Value) []Value {
	out := make([]Value, len(src))
	for i, v := range src {
		out[i] = CloneValueOwned(v)
	}
	return out
}

func cloneTupleOwnedInto(dst, src []Value) {
	for i, v := range src {
		dst[i] = CloneValueOwned(v)
	}
}

type dictEvalTopKItem struct {
	seq   int
	keys  []Value
	tuple []Value
}

func tupleOwnedApproxBytes(tup []Value) int64 {
	var b int64
	for i := range tup {
		b += ValueApproxBytes(tup[i])
	}
	return b
}

// dictEvalPartForceDisable is an internal test-only switch used by A/B
// benchmarks and parity tests to compare the 2-phase partitioned executor
// against the legacy per-worker arenaGroupTable path.
var (
	dictEvalPartForceDisable    atomic.Bool
	dictEvalPartExecHits        atomic.Int64
	dictEvalPartLastNumParts    atomic.Int64
	dictEvalPartLastInitWorkers atomic.Int64
)

// tryExecColumnarDictEvalPartitioned executes same-column dictionary-eval
// GROUP BY queries (e.g., ClickBench Q28: REGEXP_REPLACE(Referer, ...) +
// AVG(LENGTH(Referer)) + COUNT(*) + MIN(Referer)) via lock-free 2-phase
// 64-way L2-partitioned parallel aggregation.
func (cp *CompiledPlan) tryExecColumnarDictEvalPartitioned(
	ctx context.Context,
	workers int,
	maxMem int64,
	maxScan int64,
	stats *ExecutionStats,
) ([]Row, bool, error) {
	var usedDictRef atomic.Bool
	rows, ok, err := cp.tryExecColumnarDictEvalPartitionedMode(ctx, workers, maxMem, maxScan, stats, true, &usedDictRef)
	if err != nil && errors.Is(err, ErrMemoryLimitExceeded) && usedDictRef.Load() && maxMem > 0 && !radixDictRefForceDisable.Load() {
		// All pinned dictionaries were released by tryExecColumnarDictEvalPartitionedMode's
		// defer; retry once with dictRef disabled so large Phase-2 result sets that
		// fit with inline extrema never fail solely due to pinned dictionaries.
		return cp.tryExecColumnarDictEvalPartitionedMode(ctx, workers, maxMem, maxScan, stats, false, nil)
	}
	return rows, ok, err
}

func (cp *CompiledPlan) tryExecColumnarDictEvalPartitionedMode(
	ctx context.Context,
	workers int,
	maxMem int64,
	maxScan int64,
	stats *ExecutionStats,
	allowDictRef bool,
	usedDictRef *atomic.Bool,
) ([]Row, bool, error) {
	if dictEvalPartForceDisable.Load() {
		return nil, false, nil
	}
	plan, ok := cp.compileColumnarDictEvalPlan()
	if !ok || !plan.sameColOnly {
		return nil, false, nil
	}
	for _, a := range plan.aggs {
		if a.kind == dictEvalAggLength && a.lenMode != dictEvalLenRunes {
			return nil, false, nil
		}
	}
	if plan.keyKind != dictEvalKeyRegexpReplace && plan.keyKind != dictEvalKeyStringExpr && plan.keyKind != dictEvalKeyField {
		return nil, false, nil
	}
	if plan.keySlot < 0 || plan.keySlot >= len(cp.columnarFields) {
		return nil, false, nil
	}
	layout, ok := buildDictEvalAggLayout(plan)
	if !ok {
		return nil, false, nil
	}

	var (
		fastFilter            []columnarFastPred
		hasFastFilter         bool
		sameColDictFilterOnly bool
		zonePreds             []collections.ColumnZonePredicate
	)
	if cp.filterExpr != nil {
		fastFilter, hasFastFilter = compileColumnarFastFilter(cp.filterExpr)
		if !hasFastFilter {
			return nil, false, nil
		}
		zonePreds = cp.extractColumnarZonePredicates()
		sameColDictFilterOnly = len(fastFilter) > 0
		for i := range fastFilter {
			if !isDictPredKind(fastFilter[i].kind) || fastFilter[i].slotIdx != plan.keySlot {
				sameColDictFilterOnly = false
				break
			}
		}
	}

	if workers < 1 {
		workers = 1
	}
	phase1Workers := phase1ScatterWorkers(workers)

	numParts, partShift := chooseDictEvalParts(workers, maxMem)
	isRegexp := plan.keyKind == dictEvalKeyRegexpReplace
	isStringExpr := plan.keyKind == dictEvalKeyStringExpr
	isTransformedKey := isRegexp || isStringExpr
	var fastCapture *anchoredPrefixCaptureRegexp
	if isRegexp && plan.keyExpr != nil {
		fastCapture = plan.keyExpr.fastAnchoredCapture
	}
	isFastCapture := fastCapture != nil
	stride := layout.scalarStride
	numStr := layout.numStrExt
	hdrSize := 12 + stride*8 + numStr*4

	// Memory pressure watermark: only run compaction/shrinking/spilling when
	// memory approaches maxMem (75% watermark) or under tiny budgets (< 1 MiB),
	// so steady-state pooled slabs stay warm with zero growth memmove.
	pressureWatermark := (maxMem * 3) / 4
	tinyBudget := maxMem > 0 && maxMem < 1<<20
	allowSpill := maxMem >= dictEvalMinSpillBudgetBytes
	minSlabCap, maxSlabCap := chooseDictSlabBounds(phase1Workers, numParts, maxMem)

	var dictReg *radixDictRefRegistry
	if allowDictRef && numStr > 0 && !tinyBudget && !radixDictRefForceDisable.Load() {
		if maxMem == 0 {
			dictReg = newRadixDictRefRegistry(0)
		} else if maxMem >= 4<<20 {
			dictReg = newRadixDictRefRegistry(maxMem / 4)
		}
	}
	var dictRefs []radixDictRef

	var (
		scanCount                 atomic.Int64
		curMem                    atomic.Int64
		peakMem                   atomic.Int64
		totalNullRows             atomic.Int64
		fallbackNeeded            atomic.Bool
		spillRequested            atomic.Bool
		activeCallbacks           atomic.Int32
		waitingWorkers            atomic.Int32
		recursiveSplits           atomic.Int64
		highDictBatches           atomic.Int64
		spilledDictRefReads       atomic.Int64
		spillStoreMu              sync.Mutex
		spillStorePtr             atomic.Pointer[dictEvalSpillStore]
		spillWaitMu               sync.Mutex
		spillWaitCond             = sync.NewCond(&spillWaitMu)
		workerStateMu             = make([]sync.Mutex, phase1Workers)
		workerInBatch             = make([]bool, phase1Workers)
		workerParts               = make([]*dictEvalWorkerParts, phase1Workers)
		workerCompTbls            = make([]*dictEvalPhase2Table, phase1Workers)
		workerLocals              = make([]*dictEvalLocalTable, phase1Workers)
		workerCodeCounts          = make([][]int64, phase1Workers)
		workerCodeCountsDirtyLen  = make([]int, phase1Workers)
		workerCodeCountsZeroedCap = make([]int, phase1Workers)
		workerActiveCodes         = make([][]uint32, phase1Workers)
		workerActiveCodesAcc      = make([]int64, phase1Workers)
		workerSelRows             = make([][]int, phase1Workers)
		workerSelRowsAcc          = make([]int64, phase1Workers)
		activeCodesBudget         int64
		selRowsBudget             int64
		workerPartLUTs            = make([]columnarPartLUTCache, phase1Workers)
		workerRowArenas           = make([]ByteArena, phase1Workers)
		workerEvalTuples          = make([][]Value, phase1Workers)
		workerLastDictRefID       = make([]uint32, phase1Workers)
		workerLastDictOffPtr      = make([]unsafe.Pointer, phase1Workers)
		workerLastDictOffLen      = make([]int, phase1Workers)
		workerLastDictArenaPtr    = make([]unsafe.Pointer, phase1Workers)
		workerLastDictArenaLen    = make([]int, phase1Workers)
	)

	getOrCreateSpillStore := func() *dictEvalSpillStore {
		if s := spillStorePtr.Load(); s != nil {
			return s
		}
		spillStoreMu.Lock()
		defer spillStoreMu.Unlock()
		if s := spillStorePtr.Load(); s != nil {
			return s
		}
		s := newDictEvalSpillStore(numParts, maxMem, &curMem, &peakMem, "")
		spillStorePtr.Store(s)
		return s
	}
	broadcastSpillWait := func() {
		spillWaitMu.Lock()
		spillWaitCond.Broadcast()
		spillWaitMu.Unlock()
	}
	stopCancelWake := context.AfterFunc(ctx, broadcastSpillWait)
	defer stopCancelWake()

	maxWarmSlabCap := dictSlabTier2Size
	if minSlabCap < dictSlabTier0Size {
		maxWarmSlabCap = minSlabCap
	}
	perWorkerPoolCap := int64(0)
	if maxMem > 0 {
		perWorkerPoolCap = max(maxMem/(int64(phase1Workers)*2), 1)
		activeCodesBudget = max(maxMem/int64(phase1Workers*8), 4096)
		selRowsBudget = max(maxMem/int64(phase1Workers*8), 4096)
	}
	for w := 0; w < phase1Workers; w++ {
		workerPartLUTs[w].setMemoryBudget(&curMem, maxMem)
	}
	getWorkerParts := func(workerID int) *dictEvalWorkerParts {
		if wp := workerParts[workerID]; wp != nil {
			return wp
		}
		var wp *dictEvalWorkerParts
		if tinyBudget {
			wp = newDictEvalWorkerParts(numParts)
		} else {
			wp = acquireDictEvalWorkerParts(numParts, maxWarmSlabCap, perWorkerPoolCap)
			if wp.cachedCapBytes > 0 {
				if !tryReserveAtomicMem(&curMem, &peakMem, wp.cachedCapBytes, maxMem) {
					releaseDictEvalWorkerParts(wp, nil)
					wp = newDictEvalWorkerParts(numParts)
				}
			}
		}
		workerParts[workerID] = wp
		return wp
	}
	defer func() {
		if s := spillStorePtr.Load(); s != nil {
			s.Close()
		}
		for w := range workerLocals {
			if workerLocals[w] != nil {
				workerLocals[w].releaseMem(&curMem)
				releaseDictEvalLocalTable(workerLocals[w])
				workerLocals[w] = nil
			}
		}
		for w := range workerCompTbls {
			if t := workerCompTbls[w]; t != nil {
				if t.accounted > 0 {
					curMem.Add(-t.accounted)
					t.accounted = 0
				}
				releaseDictEvalPhase2Table(t)
				workerCompTbls[w] = nil
			}
		}
		for w := range workerCodeCounts {
			if workerCodeCounts[w] != nil {
				releaseInt64Slab(workerCodeCounts[w])
				workerCodeCounts[w] = nil
			}
		}
		for w := range workerActiveCodes {
			if workerActiveCodesAcc[w] > 0 {
				curMem.Add(-workerActiveCodesAcc[w])
				workerActiveCodesAcc[w] = 0
			}
			if workerActiveCodes[w] != nil {
				releaseActiveCodesSlab(workerActiveCodes[w])
				workerActiveCodes[w] = nil
			}
		}
		for w := range workerSelRows {
			if workerSelRowsAcc[w] > 0 {
				curMem.Add(-workerSelRowsAcc[w])
				workerSelRowsAcc[w] = 0
			}
			if workerSelRows[w] != nil {
				releaseSelRowsSlab(workerSelRows[w])
				workerSelRows[w] = nil
			}
		}
		for w := range workerPartLUTs {
			workerPartLUTs[w].release()
		}
		for w := range workerParts {
			if wp := workerParts[w]; wp != nil {
				releaseDictEvalWorkerParts(wp, &curMem)
				workerParts[w] = nil
			}
		}
		for w := range workerRowArenas {
			workerRowArenas[w].Release()
		}
		if dictReg != nil {
			if pinned := dictReg.pinnedBytes(); pinned > 0 {
				curMem.Add(-pinned)
			}
		}
	}()

	notifySpillTelemetry := func() {
		if hooks := dictEvalSpillHooks.Load(); hooks != nil && hooks.onComplete != nil {
			var sb, sc int64
			if s := spillStorePtr.Load(); s != nil {
				sb = s.spilledBytes.Load()
				sc = s.spilledChunks.Load()
			}
			hooks.onComplete(dictEvalSpillTelemetry{
				spilledBytes:        sb,
				spilledChunks:       sc,
				spilledDictRefReads: spilledDictRefReads.Load(),
				recursiveSplits:     recursiveSplits.Load(),
				highDictBatches:     highDictBatches.Load(),
			})
		}
	}

	// spillWorkerPartBuf flushes all chunks + active buf of pb into spillStore
	// and immediately releases all slab RAM back to curMem.
	spillWorkerPartBuf := func(partIdx int, pb *dictEvalPartBuf) error {
		if pb.count == 0 {
			if pb.accounted > 0 || cap(pb.buf) > 0 || len(pb.chunks) > 0 {
				pb.releaseAll(&curMem)
			}
			return nil
		}
		store := getOrCreateSpillStore()
		for i := range pb.chunks {
			ch := &pb.chunks[i]
			if ch.recs > 0 && len(ch.data) > 0 {
				if err := store.AppendChunk(partIdx, ch.data, ch.recs); err != nil {
					return err
				}
			}
		}
		if pb.curRecs > 0 && len(pb.buf) > 0 {
			if err := store.AppendChunk(partIdx, pb.buf, pb.curRecs); err != nil {
				return err
			}
		}
		pb.releaseAll(&curMem)
		return nil
	}

	// spillWorkerParts spills partitions of wp (largest first, or all if
	// targetMem <= 0) to spillStore until curMem <= targetMem or wp is empty.
	spillWorkerParts := func(wp *dictEvalWorkerParts, targetMem int64) (int64, error) {
		if wp == nil {
			return 0, nil
		}
		var freedTotal int64
		if targetMem <= 0 {
			for pi := range wp.parts {
				pb := &wp.parts[pi]
				before := pb.accounted
				if pb.count == 0 && before == 0 && cap(pb.buf) == 0 && len(pb.chunks) == 0 {
					continue
				}
				if err := spillWorkerPartBuf(pi, pb); err != nil {
					return freedTotal, err
				}
				freedTotal += before
			}
			if freedTotal > 0 {
				broadcastSpillWait()
			}
			return freedTotal, nil
		}
		for curMem.Load() > targetMem {
			bestIdx := -1
			var bestBytes int64
			for pi := range wp.parts {
				if b := wp.parts[pi].accounted; b > bestBytes {
					bestBytes = b
					bestIdx = pi
				}
			}
			if bestIdx < 0 || bestBytes == 0 {
				break
			}
			if err := spillWorkerPartBuf(bestIdx, &wp.parts[bestIdx]); err != nil {
				return freedTotal, err
			}
			freedTotal += bestBytes
		}
		if freedTotal > 0 {
			broadcastSpillWait()
		}
		return freedTotal, nil
	}

	// evictIdleWorkers non-blockingly tries to spill buffered slabs (and release
	// idle local/compactor tables) held by workers currently between batches.
	evictIdleWorkers := func(selfWorkerID int) (int64, error) {
		var freed int64
		for w := 0; w < phase1Workers; w++ {
			if w == selfWorkerID {
				continue
			}
			if !workerStateMu[w].TryLock() {
				continue
			}
			var wErr error
			if !workerInBatch[w] {
				if workerLocals[w] != nil {
					freed += workerLocals[w].accounted
					workerLocals[w].releaseMem(&curMem)
					releaseDictEvalLocalTable(workerLocals[w])
					workerLocals[w] = nil
				}
				if t := workerCompTbls[w]; t != nil {
					freed += t.accounted
					if t.accounted > 0 {
						curMem.Add(-t.accounted)
						t.accounted = 0
					}
					releaseDictEvalPhase2Table(t)
					workerCompTbls[w] = nil
				}
				workerPartLUTs[w].release()
				if workerActiveCodesAcc[w] > 0 {
					freed += workerActiveCodesAcc[w]
					curMem.Add(-workerActiveCodesAcc[w])
					workerActiveCodesAcc[w] = 0
				}
				if workerActiveCodes[w] != nil {
					releaseActiveCodesSlab(workerActiveCodes[w])
					workerActiveCodes[w] = nil
				}
				if workerSelRowsAcc[w] > 0 {
					freed += workerSelRowsAcc[w]
					curMem.Add(-workerSelRowsAcc[w])
					workerSelRowsAcc[w] = 0
				}
				if workerSelRows[w] != nil {
					releaseSelRowsSlab(workerSelRows[w])
					workerSelRows[w] = nil
				}
				if wp := workerParts[w]; wp != nil {
					f, sErr := spillWorkerParts(wp, 0)
					freed += f
					wErr = sErr
				}
			}
			workerStateMu[w].Unlock()
			if wErr != nil {
				return freed, wErr
			}
		}
		if freed > 0 {
			broadcastSpillWait()
		}
		return freed, nil
	}

	// spillDirectRecord serializes a single record and appends it directly to
	// spillStore without allocating a partition slab. Strictly accounts recSize
	// against curMem/maxMem and cooperates with concurrent Phase-1 workers when
	// transient RAM is temporarily held by peer workers.
	spillDirectRecord := func(
		workerID int,
		wp *dictEvalWorkerParts,
		partIdx int,
		h uint64,
		keyBytes []byte,
		recScalars []int64,
		recStrs [][]byte,
		recStrRefs []uint64,
		recSize int,
	) error {
		if !allowSpill {
			return ErrMemoryLimitExceeded
		}
		if maxMem > 0 && int64(recSize) > maxMem {
			return ErrMemoryLimitExceeded
		}
		need := int64(recSize)
		reserved := tryReserveAtomicMem(&curMem, &peakMem, need, maxMem)
		for !reserved {
			if err := ctx.Err(); err != nil {
				return err
			}
			spillRequested.Store(true)
			if t := workerCompTbls[workerID]; t != nil {
				if t.accounted > 0 {
					curMem.Add(-t.accounted)
					t.accounted = 0
				}
				releaseDictEvalPhase2Table(t)
				workerCompTbls[workerID] = nil
			}
			if _, err := spillWorkerParts(wp, 0); err != nil {
				return err
			}
			if _, err := evictIdleWorkers(workerID); err != nil {
				return err
			}
			if s := spillStorePtr.Load(); s != nil {
				if err := s.DropWriterBuffers(); err != nil {
					return err
				}
			}
			if tryReserveAtomicMem(&curMem, &peakMem, need, maxMem) {
				reserved = true
				break
			}
			// Wait for another active worker to honor spillRequested and release RAM.
			// Unlock workerStateMu[workerID] while waiting (our own wp is empty and
			// workerInBatch[workerID] remains true so peers will not touch workerLocals).
			workerStateMu[workerID].Unlock()
			spillWaitMu.Lock()
			if err := ctx.Err(); err != nil {
				spillWaitMu.Unlock()
				workerStateMu[workerID].Lock()
				return err
			}
			w := waitingWorkers.Add(1)
			if tryReserveAtomicMem(&curMem, &peakMem, need, maxMem) {
				waitingWorkers.Add(-1)
				spillWaitMu.Unlock()
				workerStateMu[workerID].Lock()
				reserved = true
				break
			}
			if w >= activeCallbacks.Load() {
				// Dekker re-check: a peer may have just finished its batch and
				// unlocked workerStateMu before seeing spillRequested. Re-lock
				// and run one final idle-eviction pass before failing closed.
				waitingWorkers.Add(-1)
				spillWaitCond.Broadcast()
				spillWaitMu.Unlock()
				workerStateMu[workerID].Lock()
				freedIdle, evErr := evictIdleWorkers(workerID)
				if evErr != nil {
					return evErr
				}
				if s := spillStorePtr.Load(); s != nil {
					if dErr := s.DropWriterBuffers(); dErr != nil {
						return dErr
					}
				}
				if tryReserveAtomicMem(&curMem, &peakMem, need, maxMem) {
					reserved = true
					break
				}
				if freedIdle > 0 {
					continue
				}
				return ErrMemoryLimitExceeded
			}
			spillWaitCond.Wait()
			waitingWorkers.Add(-1)
			spillWaitMu.Unlock()
			workerStateMu[workerID].Lock()
			reserved = tryReserveAtomicMem(&curMem, &peakMem, need, maxMem)
		}
		defer func() {
			curMem.Add(-need)
			broadcastSpillWait()
		}()

		dst := make([]byte, recSize)
		_ = dst[recSize-1]
		binary.LittleEndian.PutUint64(dst[0:8], h)
		binary.LittleEndian.PutUint32(dst[8:12], uint32(len(keyBytes)))
		off := 12
		for i := 0; i < stride; i++ {
			binary.LittleEndian.PutUint64(dst[off:off+8], uint64(recScalars[i]))
			off += 8
		}
		for si := 0; si < numStr; si++ {
			if len(recStrRefs) > si && recStrRefs[si] != 0 {
				binary.LittleEndian.PutUint32(dst[off:off+4], dictEvalStrDictRefBit|uint32(recStrRefs[si]>>32))
			} else if recStrs[si] == nil {
				binary.LittleEndian.PutUint32(dst[off:off+4], dictEvalStrUnset)
			} else {
				binary.LittleEndian.PutUint32(dst[off:off+4], uint32(len(recStrs[si])))
			}
			off += 4
		}
		off += copyShortNonOverlapping(dst[off:], keyBytes)
		for si := 0; si < numStr; si++ {
			if len(recStrRefs) > si && recStrRefs[si] != 0 {
				binary.LittleEndian.PutUint32(dst[off:off+4], uint32(recStrRefs[si]))
				off += 4
			} else if sb := recStrs[si]; len(sb) > 0 {
				off += copy(dst[off:], sb)
			}
		}
		return getOrCreateSpillStore().AppendChunk(partIdx, dst, 1)
	}

	getCompTbl := func(workerID int) (*dictEvalPhase2Table, error) {
		if t := workerCompTbls[workerID]; t != nil {
			t.dictReg = dictReg
			t.dictRefs = dictRefs
			return t, nil
		}
		var capBudget int64
		if maxMem > 0 {
			capBudget = max(maxMem/int64(phase1Workers*4), 1)
		}
		t := acquireDictEvalPhase2Table(64, stride, numStr, capBudget)
		initBytes := t.approxBytes()
		if !tryReserveAtomicMem(&curMem, &peakMem, initBytes, maxMem) {
			if initBytes > 256 {
				releaseDictEvalPhase2Table(t)
				t = newDictEvalPhase2Table(64, stride, numStr)
				initBytes = t.approxBytes()
				if !tryReserveAtomicMem(&curMem, &peakMem, initBytes, maxMem) {
					return nil, ErrMemoryLimitExceeded
				}
			} else {
				return nil, ErrMemoryLimitExceeded
			}
		}
		t.accounted = initBytes
		t.dictReg = dictReg
		t.dictRefs = dictRefs
		workerCompTbls[workerID] = t
		return t, nil
	}

	releaseCompTbl := func(workerID int) {
		if t := workerCompTbls[workerID]; t != nil {
			if t.accounted > 0 {
				curMem.Add(-t.accounted)
				t.accounted = 0
			}
			releaseDictEvalPhase2Table(t)
			workerCompTbls[workerID] = nil
		}
	}

	compactAllWorkerParts := func(workerID int, wp *dictEvalWorkerParts, skipPart int) error {
		compTbl, err := getCompTbl(workerID)
		if err != nil {
			// Cannot allocate compactor: still shrink any over-provisioned tail slabs.
			for pi := range wp.parts {
				if pi == skipPart {
					continue
				}
				opb := &wp.parts[pi]
				opb.shrinkToFit()
				if nb := opb.approxBytes(); nb < opb.accounted {
					curMem.Add(nb - opb.accounted)
					opb.accounted = nb
				}
			}
			return nil
		}
		for pi := range wp.parts {
			if pi == skipPart {
				continue
			}
			opb := &wp.parts[pi]
			if opb.count > opb.compactedCount {
				_ = opb.compactInPlace(&layout, compTbl, minSlabCap, maxSlabCap, maxMem, &curMem, &peakMem)
			}
			opb.shrinkToFit()
			nb := opb.approxBytes()
			if nb < opb.accounted {
				curMem.Add(nb - opb.accounted)
				opb.accounted = nb
			} else if nb > opb.accounted {
				if !tryReserveAtomicMem(&curMem, &peakMem, nb-opb.accounted, maxMem) {
					releaseCompTbl(workerID)
					return ErrMemoryLimitExceeded
				}
				opb.accounted = nb
			}
		}
		if skipPart >= 0 {
			opb := &wp.parts[skipPart]
			if opb.count > opb.compactedCount {
				_ = opb.compactInPlace(&layout, compTbl, minSlabCap, maxSlabCap, maxMem, &curMem, &peakMem)
			}
			opb.shrinkToFit()
			nb := opb.approxBytes()
			if nb < opb.accounted {
				curMem.Add(nb - opb.accounted)
				opb.accounted = nb
			} else if nb > opb.accounted {
				if !tryReserveAtomicMem(&curMem, &peakMem, nb-opb.accounted, maxMem) {
					releaseCompTbl(workerID)
					return ErrMemoryLimitExceeded
				}
				opb.accounted = nb
			}
		}
		releaseCompTbl(workerID)
		return nil
	}

	scatterRecord := func(
		workerID int,
		wp *dictEvalWorkerParts,
		h uint64,
		keyBytes []byte,
		recScalars []int64,
		recStrs [][]byte,
		recStrRefs []uint64,
	) error {
		if uint64(len(keyBytes)) > math.MaxUint32 {
			return ErrMemoryLimitExceeded
		}
		recSize := hdrSize + len(keyBytes)
		for si := 0; si < numStr; si++ {
			if len(recStrRefs) > si && recStrRefs[si] != 0 {
				recSize += 4
			} else if sb := recStrs[si]; sb != nil {
				if uint64(len(sb)) > uint64(dictEvalStrMaxInline) {
					return ErrMemoryLimitExceeded
				}
				recSize += len(sb)
			}
		}
		partIdx := int(h >> partShift)
		pb := &wp.parts[partIdx]

		// Zero-alloc, zero-atomic fast path when active slab already has room.
		if len(pb.buf)+recSize <= cap(pb.buf) {
			pb.appendRecordWithRefs(h, keyBytes, recScalars, stride, recStrs, recStrRefs, numStr, recSize, 0)
			return nil
		}

		// Slow path: active slab is full. Compact first if large or under pressure.
		uncompItems := pb.count - pb.compactedCount
		uncompBytes := pb.totalBytes - pb.compactedBytes
		underPressure := maxMem > 0 && (tinyBudget || curMem.Load() >= pressureWatermark)
		if uncompItems >= max(dictEvalPartCompactMin, pb.compactedCount) ||
			uncompBytes >= max(dictEvalPartCompactBytes, pb.compactedBytes) ||
			(underPressure && uncompItems > 0) {
			if compTbl, err := getCompTbl(workerID); err == nil {
				_ = pb.compactInPlace(&layout, compTbl, minSlabCap, maxSlabCap, maxMem, &curMem, &peakMem)
				if underPressure {
					releaseCompTbl(workerID)
				}
			}
			if len(pb.buf)+recSize <= cap(pb.buf) {
				pb.appendRecordWithRefs(h, keyBytes, recScalars, stride, recStrs, recStrRefs, numStr, recSize, 0)
				return nil
			}
		}

		var curVal int64
		if maxMem > 0 {
			curVal = curMem.Load()
		}
		if allowSpill && (spillRequested.Load() || curVal >= pressureWatermark) {
			if _, sErr := spillWorkerParts(wp, pressureWatermark/2); sErr != nil {
				return sErr
			}
			curVal = curMem.Load()
		}
		wantCap := chooseNextDictSlabCap(len(pb.chunks), cap(pb.buf), recSize, minSlabCap, maxSlabCap, maxMem, curVal)

		if maxMem > 0 {
			proj := pb.projectedBytesAfterAppend(recSize, wantCap)
			if proj > pb.accounted && curVal+(proj-pb.accounted) > maxMem {
				compErr := compactAllWorkerParts(workerID, wp, partIdx)
				if compErr != nil && !allowSpill {
					return compErr
				}
				if len(pb.buf)+recSize <= cap(pb.buf) {
					pb.appendRecordWithRefs(h, keyBytes, recScalars, stride, recStrs, recStrRefs, numStr, recSize, 0)
					return nil
				}
				curVal = curMem.Load()
				wantCap = chooseNextDictSlabCap(len(pb.chunks), cap(pb.buf), recSize, minSlabCap, maxSlabCap, maxMem, curVal)
				proj = pb.projectedBytesAfterAppend(recSize, wantCap)
				if proj > pb.accounted && curVal+(proj-pb.accounted) > maxMem {
					if !allowSpill {
						return ErrMemoryLimitExceeded
					}
					spillRequested.Store(true)
					if _, sErr := spillWorkerParts(wp, 0); sErr != nil {
						return sErr
					}
					if _, sErr := evictIdleWorkers(workerID); sErr != nil {
						return sErr
					}
					curVal = curMem.Load()
					wantCap = chooseNextDictSlabCap(len(pb.chunks), cap(pb.buf), recSize, minSlabCap, maxSlabCap, maxMem, curVal)
					proj = pb.projectedBytesAfterAppend(recSize, wantCap)
					if proj > pb.accounted && curVal+(proj-pb.accounted) > maxMem {
						return spillDirectRecord(workerID, wp, partIdx, h, keyBytes, recScalars, recStrs, recStrRefs, recSize)
					}
				}
			}
		}

		// Reserve slab growth BEFORE allocating when maxMem > 0 so concurrent
		// workers never overshoot maxMem, falling back cleanly to disk spill.
		if maxMem > 0 {
			proj := pb.projectedBytesAfterAppend(recSize, wantCap)
			if proj > pb.accounted {
				need := proj - pb.accounted
				if !tryReserveAtomicMem(&curMem, &peakMem, need, maxMem) {
					if !allowSpill {
						if err := compactAllWorkerParts(workerID, wp, partIdx); err != nil {
							return err
						}
						if len(pb.buf)+recSize <= cap(pb.buf) {
							pb.appendRecordWithRefs(h, keyBytes, recScalars, stride, recStrs, recStrRefs, numStr, recSize, 0)
							return nil
						}
						return ErrMemoryLimitExceeded
					}
					spillRequested.Store(true)
					if _, sErr := spillWorkerParts(wp, 0); sErr != nil {
						return sErr
					}
					if _, sErr := evictIdleWorkers(workerID); sErr != nil {
						return sErr
					}
					return spillDirectRecord(workerID, wp, partIdx, h, keyBytes, recScalars, recStrs, recStrRefs, recSize)
				}
				pb.accounted += need
			}
		}
		pb.appendRecordWithRefs(h, keyBytes, recScalars, stride, recStrs, recStrRefs, numStr, recSize, wantCap)
		curBytes := pb.approxBytes()
		if curBytes > pb.accounted {
			delta := curBytes - pb.accounted
			if tryReserveAtomicMem(&curMem, &peakMem, delta, maxMem) {
				pb.accounted = curBytes
			} else if allowSpill {
				// Reconcile any rare size-class overshoot immediately by spilling pb.
				if sErr := spillWorkerPartBuf(partIdx, pb); sErr != nil {
					return sErr
				}
			} else {
				if err := compactAllWorkerParts(workerID, wp, partIdx); err != nil {
					return err
				}
			}
		} else if curBytes < pb.accounted {
			curMem.Add(curBytes - pb.accounted)
			pb.accounted = curBytes
		}
		return nil
	}

	// Phase 1: lock-free parallel columnar scan, local collapse & 64-way scatter.
	var dictReqs map[string]collections.ProjectedDictRequirement
	if hasFastFilter {
		dictReqs = cp.computeGroupByDictRequirements(fastFilter, nil, false)
		zonePreds, dictReqs = stripLightDictZonePreds(zonePreds, dictReqs, maxScan)
		bindColumnarFastPredsToZone(fastFilter, cp.columnarFields, zonePreds)
	}
	var filterOnlyCols []bool
	if hasFastFilter && len(zonePreds) > 0 {
		nonFilterSlots := map[int]bool{plan.keySlot: true}
		for _, a := range cp.groupAggs {
			collectCompiledExprSlots(a.expr, nonFilterSlots)
		}
		filterOnlyCols = computeColumnarFilterOnlyColumns(cp.col.MetaView(), cp.projectedFields, cp.columnarFields, fastFilter, zonePreds, cp.opts.NullSemantics, nonFilterSlots)
	}
	var preFilter *columnarPreFilterSpec
	preFilterIsSubset := false
	if hasFastFilter {
		preFilter = buildColumnarPreFilterSpec(cp.columnarFields, cp.filterExpr, fastFilter, cp.opts.NullSemantics, phase1Workers, false)
		// When fastFilter touches every projected column (e.g. WHERE intCol = X AND dictStr <> ''),
		// extract any non-dict (int64) conjuncts as a conservative PreFilterGranule so
		// filtered-out granules skip decoding the string payload and its dictionary.
		if preFilter == nil && !sameColDictFilterOnly && len(fastFilter) > 1 {
			intOnly := make([]columnarFastPred, 0, len(fastFilter))
			for _, p := range fastFilter {
				if !isDictPredKind(p.kind) {
					intOnly = append(intOnly, p)
				}
			}
			if len(intOnly) > 0 && len(intOnly) < len(fastFilter) {
				preFilter = buildColumnarPreFilterSpec(cp.columnarFields, cp.filterExpr, intOnly, cp.opts.NullSemantics, phase1Workers, false)
				if preFilter != nil {
					preFilterIsSubset = true
				}
			}
		}
	}
	if preFilter != nil {
		preFilter.setMemoryBudget(&curMem, maxMem)
		defer preFilter.release()
	}
	scanOpts := collections.ColumnarBatchScanOptions{
		EnforceRLS:                    true,
		Workers:                       phase1Workers,
		ZonePredicates:                zonePreds,
		FilterOnlyColumns:             filterOnlyCols,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
		PopulateDictRuneLens:          plan.hasLenAgg,
		PopulateDictHashes:            wantPopulateDictHashes(dictEvalPartWantPopulateDictHashes(isTransformedKey, plan.keySlot, fastFilter) && len(dictReqs) == 0),
		DictRequirements:              dictReqs,
		AcceptDictCodesU32:            wantAcceptDictCodesU32(),
		PreFilterColumns:              preFilter.preFilterColumns(),
	}
	if preFilter != nil {
		scanOpts.PreFilterGranule = preFilter.makePreFilterGranuleFn(ctx, &scanCount, maxScan, nil)
	}
	scanStats, err := cp.col.ScanProjectedColumnsParallel(ctx, cp.columnarFields, scanOpts, func(workerID int, batch *collections.ProjectedColumnBatch) (cbErr error) {
		if fallbackNeeded.Load() {
			return collections.ErrColumnQueryPlanUnsupported
		}
		if workerID < 0 || workerID >= phase1Workers {
			fallbackNeeded.Store(true)
			return collections.ErrColumnQueryPlanUnsupported
		}
		workerStateMu[workerID].Lock()
		workerInBatch[workerID] = true
		activeCallbacks.Add(1)
		defer func() {
			if cbErr == nil && allowSpill && workerParts[workerID] != nil && (spillRequested.Load() || curMem.Load() > pressureWatermark) {
				if _, sErr := spillWorkerParts(workerParts[workerID], 0); sErr != nil {
					cbErr = sErr
				}
			}
			workerInBatch[workerID] = false
			activeCallbacks.Add(-1)
			workerStateMu[workerID].Unlock()
			broadcastSpillWait()
		}()
		if preFilter == nil {
			visCount := columnarBatchVisibleRows(batch)
			if n := scanCount.Add(visCount); maxScan > 0 && n > maxScan {
				return ErrScanLimitExceeded
			}
		}
		if batch.Rows == 0 {
			return nil
		}
		if plan.keySlot >= len(batch.Columns) {
			fallbackNeeded.Store(true)
			return collections.ErrColumnQueryPlanUnsupported
		}
		keyCol := &batch.Columns[plan.keySlot]
		if !isDictStringColumn(keyCol, batch.Rows) {
			fallbackNeeded.Store(true)
			return collections.ErrColumnQueryPlanUnsupported
		}
		if keyCol.Missing != nil && cp.opts.NullSemantics != NullSemanticsSQL {
			fallbackNeeded.Store(true)
			return collections.ErrColumnQueryPlanUnsupported
		}
		dictLen := dictColumnLen(keyCol)
		if dictLen == 0 && !hasFastFilter {
			visCount := columnarBatchVisibleRows(batch)
			if visCount > 0 {
				totalNullRows.Add(visCount)
			}
			return nil
		}

		reclaimWorkerOptionalScratch := func(w int) bool {
			reclaimed := false
			if workerSelRowsAcc[w] > 0 || workerSelRows[w] != nil {
				if workerSelRowsAcc[w] > 0 {
					curMem.Add(-workerSelRowsAcc[w])
					workerSelRowsAcc[w] = 0
				}
				if workerSelRows[w] != nil {
					releaseSelRowsSlab(workerSelRows[w])
					workerSelRows[w] = nil
				}
				reclaimed = true
			}
			if workerActiveCodesAcc[w] > 0 || workerActiveCodes[w] != nil {
				if workerActiveCodesAcc[w] > 0 {
					curMem.Add(-workerActiveCodesAcc[w])
					workerActiveCodesAcc[w] = 0
				}
				if workerActiveCodes[w] != nil {
					releaseActiveCodesSlab(workerActiveCodes[w])
					workerActiveCodes[w] = nil
				}
				reclaimed = true
			}
			return reclaimed
		}

		// High-dictionary-cardinality streaming fallback under tight MaxMemoryBytes:
		// avoids allocating [dictLen]int64 codeCounts (and same-col [dictLen]uint8 LUT)
		// without falling back to the unspillable legacy arenaGroupTable path.
		if maxMem > 0 && int64(dictLen)*8 > maxMem/4 {
			if !allowSpill {
				fallbackNeeded.Store(true)
				return collections.ErrColumnQueryPlanUnsupported
			}
			var (
				hdFiltered bool
				hdMatched  []int
			)
			needDirectKeyPred := false
			if hasFastFilter && !allColumnarFastPredsAlwaysTrue(batch, fastFilter, cp.opts.NullSemantics) {
				if sameColDictFilterOnly {
					if (keyCol.Valid != nil || keyCol.Missing != nil) && cp.opts.NullSemantics != NullSemanticsSQL {
						fallbackNeeded.Store(true)
						return collections.ErrColumnQueryPlanUnsupported
					}
					if dictLen == 0 {
						return nil
					}
					needDirectKeyPred = true
				} else {
					if !preFilterIsSubset {
						if luts, order, cached := preFilter.consumeCachedActiveLUTs(workerID, batch); cached {
							if workerSelRows[workerID] == nil && !tinyBudget {
								if s := acquireSelRowsSlab(selRowsBudget); s != nil {
									sb := int64(cap(s)) * intElemBytes
									if tryReserveAtomicMem(&curMem, &peakMem, sb, maxMem) {
										workerSelRows[workerID] = s
										workerSelRowsAcc[workerID] = sb
									} else {
										releaseSelRowsSlab(s)
									}
								}
							}
							hdMatched = evalColumnarDictFilterMaskWithLUTs(batch, fastFilter, luts, order, workerSelRows[workerID][:0])
							goto hdHaveMatched
						}
					}
					{
						luts, order, allTrue, impossible, ok := workerPartLUTs[workerID].evalActiveLUTs(batch, fastFilter, cp.opts.NullSemantics)
						if budgetErr := workerPartLUTs[workerID].takeBudgetErr(); budgetErr != nil {
							// Reclaim optional retained scratch (selection rows & active codes)
							// and retry LUT evaluation once so warm runs never fail where cold runs fit.
							if reclaimWorkerOptionalScratch(workerID) {
								luts, order, allTrue, impossible, ok = workerPartLUTs[workerID].evalActiveLUTs(batch, fastFilter, cp.opts.NullSemantics)
								budgetErr = workerPartLUTs[workerID].takeBudgetErr()
							}
							if budgetErr != nil {
								return budgetErr
							}
						}
						if !ok {
							fallbackNeeded.Store(true)
							return collections.ErrColumnQueryPlanUnsupported
						}
						if impossible {
							return nil
						}
						if allTrue || len(order) == 0 {
							goto hdDoneFilter
						}
						if workerSelRows[workerID] == nil && !tinyBudget {
							if s := acquireSelRowsSlab(selRowsBudget); s != nil {
								sb := int64(cap(s)) * intElemBytes
								if tryReserveAtomicMem(&curMem, &peakMem, sb, maxMem) {
									workerSelRows[workerID] = s
									workerSelRowsAcc[workerID] = sb
								} else {
									releaseSelRowsSlab(s)
								}
							}
						}
						hdMatched = evalColumnarDictFilterMaskWithLUTs(batch, fastFilter, luts, order, workerSelRows[workerID][:0])
					}
				hdHaveMatched:
					workerSelRows[workerID] = hdMatched[:0]
					if sb := int64(cap(hdMatched)) * intElemBytes; sb > workerSelRowsAcc[workerID] {
						delta := sb - workerSelRowsAcc[workerID]
						if tryReserveAtomicMem(&curMem, &peakMem, delta, maxMem) {
							workerSelRowsAcc[workerID] = sb
						} else if maxMem > 0 {
							// Exceeded query budget after growth: do not retain oversized slab.
							if workerSelRowsAcc[workerID] > 0 {
								curMem.Add(-workerSelRowsAcc[workerID])
								workerSelRowsAcc[workerID] = 0
							}
							workerSelRows[workerID] = nil
						}
					}
					if len(hdMatched) == 0 {
						return nil
					}
					hdFiltered = true
				hdDoneFilter:
				}
			}
			highDictBatches.Add(1)
			wp := getWorkerParts(workerID)
			dictBytes := keyCol.DictBytes
			dictOffsets := keyCol.DictOffsets
			dictArena := keyCol.DictArena
			hasFlat := len(dictOffsets) > 1
			if hasFlat && len(dictOffsets) >= dictLen+1 {
				dictOffsets = dictOffsets[:dictLen+1]
			}
			dictRuneLens := keyCol.DictRuneLens
			hasRuneLens := plan.hasLenAgg && len(dictRuneLens) >= dictLen
			if hasRuneLens {
				dictRuneLens = dictRuneLens[:dictLen]
			}
			allASCII := plan.hasLenAgg && !hasRuneLens && keyCol.DictAllASCII
			validUTF8 := plan.hasLenAgg && !hasRuneLens && !allASCII && keyCol.DictValidUTF8
			dictNoNewline := false
			if isFastCapture {
				if fastCapture.dotMatchesNL {
					dictNoNewline = true
				} else if hasFlat && len(dictArena) > 0 && (!hdFiltered || len(hdMatched) >= batch.Rows/4) {
					dictNoNewline = keyCol.DictHasNoNewline()
				}
			}
			var strScratchBuf [4][]byte
			var recStrs [][]byte
			if numStr <= len(strScratchBuf) {
				recStrs = strScratchBuf[:numStr]
			} else {
				recStrs = make([][]byte, numStr)
			}
			var scalarScratchBuf [8]int64
			var recScalars []int64
			if stride <= len(scalarScratchBuf) {
				recScalars = scalarScratchBuf[:stride]
			} else {
				recScalars = make([]int64, stride)
			}
			rowArena := &workerRowArenas[workerID]
			var evalTuple []Value
			if isStringExpr {
				evalTuple = workerEvalTuples[workerID]
				if len(evalTuple) <= plan.keySlot {
					evalTuple = make([]Value, plan.keySlot+1)
					workerEvalTuples[workerID] = evalTuple
				}
			}
			uDict := uint64(dictLen)
			keyNullable := keyCol.Valid != nil || keyCol.Missing != nil
			vis := batch.Visible
			codesU32 := keyCol.DictCodesU32
			useU32 := len(codesU32) == batch.Rows
			codesI64 := keyCol.DictCodes
			var hdNullRows int64
			emitHighDictRow := func(r int) error {
				if keyNullable && columnarRowIsNullOrMissing(keyCol, r) {
					if !needDirectKeyPred {
						hdNullRows++
					}
					return nil
				}
				var ci int
				if useU32 {
					c := codesU32[r]
					if uint64(c) >= uDict {
						if !needDirectKeyPred {
							hdNullRows++
						}
						return nil
					}
					ci = int(c)
				} else {
					c := codesI64[r]
					if uint64(c) >= uDict {
						if !needDirectKeyPred {
							hdNullRows++
						}
						return nil
					}
					ci = int(c)
				}
				var rawBytes []byte
				if hasFlat {
					rawBytes = dictArena[dictOffsets[ci]:dictOffsets[ci+1]]
				} else if dictBytes != nil {
					rawBytes = dictBytes[ci]
				} else {
					rawBytes = stringAsReadOnlyBytes(keyCol.Dict[ci])
				}
				if needDirectKeyPred {
					for pi := range fastFilter {
						if !evalDictPredBytes(rawBytes, &fastFilter[pi]) {
							return nil
						}
					}
				}
				var keyBytes []byte
				if !isTransformedKey {
					keyBytes = rawBytes
				} else if isFastCapture {
					var capBytes []byte
					var ok bool
					if dictNoNewline {
						capBytes, ok = fastCapture.ExtractNoNewline(rawBytes)
					} else {
						capBytes, ok = fastCapture.Extract(rawBytes)
					}
					if ok {
						keyBytes = capBytes
					} else {
						keyBytes = rawBytes
					}
				} else if isRegexp {
					out, rErr := replaceAllRegexpBounded(plan.keyExpr.re, plan.keyExpr.reMode, rawBytes, plan.keyExpr.replBytes, rowArena)
					if rErr != nil {
						rowArena.Reset()
						return rErr
					}
					keyBytes = out
				} else {
					evalTuple[plan.keySlot] = StringBytesValue(rawBytes)
					v, eErr := plan.keyExpr.Eval(evalTuple, RowMeta{}, rowArena, cp.opts.NullSemantics)
					if eErr != nil {
						rowArena.Reset()
						return eErr
					}
					if v.IsNullOrMissing() {
						rowArena.Reset()
						hdNullRows++
						return nil
					}
					keyBytes = v.Bytes
				}
				var runeLen int64
				if plan.hasLenAgg {
					if hasRuneLens {
						runeLen = int64(dictRuneLens[ci])
					} else if allASCII {
						runeLen = int64(len(rawBytes))
					} else if validUTF8 {
						runeLen = int64(dictRuneCountValidUTF8Bytes(rawBytes))
					} else {
						runeLen = int64(dictRuneCountBytes(rawBytes))
					}
				}
				if stride > 0 {
					addDictEvalScalars(recScalars, &layout, 1, runeLen, true)
				}
				for si := 0; si < numStr; si++ {
					if len(rawBytes) == 0 {
						recStrs[si] = emptyNonNilBytes
					} else {
						recStrs[si] = rawBytes
					}
				}
				kh := xxh3.Hash(keyBytes)
				sErr := scatterRecord(workerID, wp, kh, keyBytes, recScalars, recStrs, nil)
				if isTransformedKey && !isFastCapture {
					rowArena.Reset()
				}
				return sErr
			}
			if hdFiltered {
				for idx, r := range hdMatched {
					if idx&255 == 0 {
						if err := ctx.Err(); err != nil {
							return err
						}
						if spillRequested.Load() {
							if _, sErr := spillWorkerParts(wp, 0); sErr != nil {
								return sErr
							}
						}
					}
					if err := emitHighDictRow(r); err != nil {
						return err
					}
				}
			} else {
				for r := 0; r < batch.Rows; r++ {
					if r&255 == 0 {
						if err := ctx.Err(); err != nil {
							return err
						}
						if spillRequested.Load() {
							if _, sErr := spillWorkerParts(wp, 0); sErr != nil {
								return sErr
							}
						}
					}
					if vis != nil && !vis[r] {
						continue
					}
					if err := emitHighDictRow(r); err != nil {
						return err
					}
				}
			}
			if hdNullRows > 0 {
				totalNullRows.Add(hdNullRows)
			}
			return nil
		}

		var (
			filtered     bool
			matched      []int
			keyFilterLUT []uint8
		)
		if hasFastFilter && !allColumnarFastPredsAlwaysTrue(batch, fastFilter, cp.opts.NullSemantics) {
			if sameColDictFilterOnly {
				if (keyCol.Valid != nil || keyCol.Missing != nil) && cp.opts.NullSemantics != NullSemanticsSQL {
					fallbackNeeded.Store(true)
					return collections.ErrColumnQueryPlanUnsupported
				}
				if dictLen == 0 {
					return nil
				}
				lut, lutErr := workerPartLUTs[workerID].ensureLUTBuf(0, dictLen)
				if lutErr != nil && errors.Is(lutErr, ErrMemoryLimitExceeded) && reclaimWorkerOptionalScratch(workerID) {
					lut, lutErr = workerPartLUTs[workerID].ensureLUTBuf(0, dictLen)
				}
				if lutErr != nil && allowSpill && errors.Is(lutErr, ErrMemoryLimitExceeded) {
					spillRequested.Store(true)
					releaseCompTbl(workerID)
					if _, sErr := spillWorkerParts(workerParts[workerID], 0); sErr != nil {
						return sErr
					}
					if _, sErr := evictIdleWorkers(workerID); sErr != nil {
						return sErr
					}
					if s := spillStorePtr.Load(); s != nil {
						if dErr := s.DropWriterBuffers(); dErr != nil {
							return dErr
						}
					}
					lut, lutErr = workerPartLUTs[workerID].ensureLUTBuf(0, dictLen)
				}
				if lutErr != nil {
					return lutErr
				}
				if buildDictPredLUTWithBudget(keyCol, &fastFilter[0], lut, workerPartLUTs[workerID].curMem, workerPartLUTs[workerID].maxMem) == 0 {
					return nil
				}
				if len(fastFilter) > 1 {
					tmp, tmpErr := workerPartLUTs[workerID].ensureLUTBuf(1, dictLen)
					if tmpErr != nil && errors.Is(tmpErr, ErrMemoryLimitExceeded) && reclaimWorkerOptionalScratch(workerID) {
						tmp, tmpErr = workerPartLUTs[workerID].ensureLUTBuf(1, dictLen)
					}
					if tmpErr != nil && allowSpill && errors.Is(tmpErr, ErrMemoryLimitExceeded) {
						spillRequested.Store(true)
						releaseCompTbl(workerID)
						if _, sErr := spillWorkerParts(workerParts[workerID], 0); sErr != nil {
							return sErr
						}
						if _, sErr := evictIdleWorkers(workerID); sErr != nil {
							return sErr
						}
						if s := spillStorePtr.Load(); s != nil {
							if dErr := s.DropWriterBuffers(); dErr != nil {
								return dErr
							}
						}
						tmp, tmpErr = workerPartLUTs[workerID].ensureLUTBuf(1, dictLen)
					}
					if tmpErr != nil {
						return tmpErr
					}
					for pi := 1; pi < len(fastFilter); pi++ {
						if buildDictPredLUTWithBudget(keyCol, &fastFilter[pi], tmp, workerPartLUTs[workerID].curMem, workerPartLUTs[workerID].maxMem) == 0 {
							return nil
						}
						anyHit := false
						for ci := 0; ci < dictLen; ci++ {
							v := lut[ci] & tmp[ci]
							lut[ci] = v
							if v != 0 {
								anyHit = true
							}
						}
						if !anyHit {
							return nil
						}
					}
				}
				keyFilterLUT = lut
			} else {
				if !preFilterIsSubset {
					if luts, order, cached := preFilter.consumeCachedActiveLUTs(workerID, batch); cached {
						if workerSelRows[workerID] == nil && !tinyBudget {
							if s := acquireSelRowsSlab(selRowsBudget); s != nil {
								sb := int64(cap(s)) * intElemBytes
								if tryReserveAtomicMem(&curMem, &peakMem, sb, maxMem) {
									workerSelRows[workerID] = s
									workerSelRowsAcc[workerID] = sb
								} else {
									releaseSelRowsSlab(s)
								}
							}
						}
						matched = evalColumnarDictFilterMaskWithLUTs(batch, fastFilter, luts, order, workerSelRows[workerID][:0])
						goto haveMatched
					}
				}
				{
					luts, order, allTrue, impossible, ok := workerPartLUTs[workerID].evalActiveLUTs(batch, fastFilter, cp.opts.NullSemantics)
					if budgetErr := workerPartLUTs[workerID].takeBudgetErr(); budgetErr != nil {
						if reclaimWorkerOptionalScratch(workerID) {
							luts, order, allTrue, impossible, ok = workerPartLUTs[workerID].evalActiveLUTs(batch, fastFilter, cp.opts.NullSemantics)
							budgetErr = workerPartLUTs[workerID].takeBudgetErr()
						}
						if budgetErr != nil {
							return budgetErr
						}
					}
					if !ok {
						fallbackNeeded.Store(true)
						return collections.ErrColumnQueryPlanUnsupported
					}
					if impossible {
						return nil
					}
					if allTrue || len(order) == 0 {
						goto doneFilter
					}
					if workerSelRows[workerID] == nil && !tinyBudget {
						if s := acquireSelRowsSlab(selRowsBudget); s != nil {
							sb := int64(cap(s)) * intElemBytes
							if tryReserveAtomicMem(&curMem, &peakMem, sb, maxMem) {
								workerSelRows[workerID] = s
								workerSelRowsAcc[workerID] = sb
							} else {
								releaseSelRowsSlab(s)
							}
						}
					}
					matched = evalColumnarDictFilterMaskWithLUTs(batch, fastFilter, luts, order, workerSelRows[workerID][:0])
				}
			haveMatched:
				workerSelRows[workerID] = matched[:0]
				if sb := int64(cap(matched)) * intElemBytes; sb > workerSelRowsAcc[workerID] {
					delta := sb - workerSelRowsAcc[workerID]
					if tryReserveAtomicMem(&curMem, &peakMem, delta, maxMem) {
						workerSelRowsAcc[workerID] = sb
					} else if maxMem > 0 {
						if workerSelRowsAcc[workerID] > 0 {
							curMem.Add(-workerSelRowsAcc[workerID])
							workerSelRowsAcc[workerID] = 0
						}
						workerSelRows[workerID] = nil
					}
				}
				if len(matched) == 0 {
					return nil
				}
				filtered = true
			doneFilter:
			}
		}

		// Count active dict codes into pooled worker-private int64 slice.
		// Maintain the strict invariant that workerCodeCounts[workerID][0:zeroedCap]
		// is zeroed whenever dirtyLen == 0:
		//  - If dirtyLen > 0, clear the FULL previously dirty extent [:dirtyLen]
		//    before shrinking or reusing the slab.
		//  - If dictLen > zeroedCap, clear the newly exposed tail [zeroedCap:dictLen].
		// On sparse granules (e.g. PreFilterGranule survivors or selective filters
		// where rowCount*4 < dictLen), track activeCodes so we iterate and clear
		// only touched codes in O(active) instead of O(dictLen).
		if cap(workerCodeCounts[workerID]) < dictLen {
			if workerCodeCounts[workerID] != nil {
				releaseInt64Slab(workerCodeCounts[workerID])
			}
			workerCodeCounts[workerID] = acquireInt64Slab(dictLen)
			workerCodeCountsDirtyLen[workerID] = 0
			workerCodeCountsZeroedCap[workerID] = dictLen
		} else {
			if dirtyLen := workerCodeCountsDirtyLen[workerID]; dirtyLen > 0 {
				clear(workerCodeCounts[workerID][:dirtyLen])
				workerCodeCountsDirtyLen[workerID] = 0
				if dirtyLen > workerCodeCountsZeroedCap[workerID] {
					workerCodeCountsZeroedCap[workerID] = dirtyLen
				}
			}
			workerCodeCounts[workerID] = workerCodeCounts[workerID][:dictLen]
			if zeroedCap := workerCodeCountsZeroedCap[workerID]; dictLen > zeroedCap {
				clear(workerCodeCounts[workerID][zeroedCap:dictLen])
				workerCodeCountsZeroedCap[workerID] = dictLen
			}
		}
		codeCounts := workerCodeCounts[workerID]
		rowCount := batch.Rows
		if filtered {
			rowCount = len(matched)
		}
		useSparse := dictLen >= 256 && rowCount*4 < dictLen
		var activeCodes []uint32
		if useSparse {
			if workerActiveCodes[workerID] == nil && !tinyBudget {
				wantCap := min(rowCount, dictLen)
				if wantCap < 64 {
					wantCap = 64
				}
				if s := acquireActiveCodesSlab(wantCap, activeCodesBudget); s != nil {
					sb := int64(cap(s)) * 4
					if tryReserveAtomicMem(&curMem, &peakMem, sb, maxMem) {
						workerActiveCodes[workerID] = s
						workerActiveCodesAcc[workerID] = sb
					} else {
						releaseActiveCodesSlab(s)
						// Sparse scratch cannot fit within remaining budget:
						// fall back to the already-allocated dense codeCounts scan.
						useSparse = false
					}
				}
			}
			if useSparse {
				activeCodes = workerActiveCodes[workerID][:0]
			}
		}

		var nullRows int64
		if codesU32 := keyCol.DictCodesU32; len(codesU32) == batch.Rows {
			activeCodes, nullRows = countDictKeyPartCodes(codesU32, keyCol, batch.Rows, batch.Visible, filtered, matched, keyFilterLUT, useSparse, codeCounts, activeCodes)
		} else {
			activeCodes, nullRows = countDictKeyPartCodes(keyCol.DictCodes, keyCol, batch.Rows, batch.Visible, filtered, matched, keyFilterLUT, useSparse, codeCounts, activeCodes)
		}
		if useSparse {
			workerActiveCodes[workerID] = activeCodes[:0]
			if sb := int64(cap(activeCodes)) * 4; sb > workerActiveCodesAcc[workerID] {
				delta := sb - workerActiveCodesAcc[workerID]
				if tryReserveAtomicMem(&curMem, &peakMem, delta, maxMem) {
					workerActiveCodesAcc[workerID] = sb
				} else if maxMem > 0 {
					if workerActiveCodesAcc[workerID] > 0 {
						curMem.Add(-workerActiveCodesAcc[workerID])
						workerActiveCodesAcc[workerID] = 0
					}
					workerActiveCodes[workerID] = nil
				}
			}
		}
		workerCodeCountsDirtyLen[workerID] = dictLen

		if nullRows > 0 {
			totalNullRows.Add(nullRows)
		}

		dictBytes := keyCol.DictBytes
		dictOffsets := keyCol.DictOffsets
		dictArena := keyCol.DictArena
		hasFlat := len(dictOffsets) > 1
		if hasFlat && len(dictOffsets) >= dictLen+1 {
			dictOffsets = dictOffsets[:dictLen+1]
		}
		dictRuneLens := keyCol.DictRuneLens
		hasRuneLens := plan.hasLenAgg && len(dictRuneLens) >= dictLen
		if hasRuneLens {
			dictRuneLens = dictRuneLens[:dictLen]
		}
		allASCII := plan.hasLenAgg && !hasRuneLens && keyCol.DictAllASCII
		validUTF8 := plan.hasLenAgg && !hasRuneLens && !allASCII && keyCol.DictValidUTF8

		wp := getWorkerParts(workerID)
		var strScratchBuf [4][]byte
		var strRefScratchBuf [4]uint64
		var recStrs [][]byte
		var recStrRefs []uint64
		if numStr <= len(strScratchBuf) {
			recStrs = strScratchBuf[:numStr]
			recStrRefs = strRefScratchBuf[:numStr]
		} else {
			recStrs = make([][]byte, numStr)
			recStrRefs = make([]uint64, numStr)
		}
		var scalarScratchBuf [8]int64
		var recScalars []int64
		if stride <= len(scalarScratchBuf) {
			recScalars = scalarScratchBuf[:stride]
		} else {
			recScalars = make([]int64, stride)
		}

		if !isTransformedKey {
			preHashes := keyCol.DictHashes
			hasPreHashes := len(preHashes) >= dictLen
			if hasPreHashes {
				preHashes = preHashes[:dictLen]
			}
			emitDirectCode := func(ci int, cnt int64) error {
				if cnt == 0 || (keyFilterLUT != nil && keyFilterLUT[ci] == 0) {
					return nil
				}
				var rawBytes []byte
				if hasFlat {
					rawBytes = dictArena[dictOffsets[ci]:dictOffsets[ci+1]]
				} else if dictBytes != nil {
					rawBytes = dictBytes[ci]
				} else {
					rawBytes = stringAsReadOnlyBytes(keyCol.Dict[ci])
				}
				var runeLen int64
				if plan.hasLenAgg {
					if hasRuneLens {
						runeLen = int64(dictRuneLens[ci])
					} else if allASCII {
						runeLen = int64(len(rawBytes))
					} else if validUTF8 {
						runeLen = int64(dictRuneCountValidUTF8Bytes(rawBytes))
					} else {
						runeLen = int64(dictRuneCountBytes(rawBytes))
					}
				}
				if stride > 0 {
					addDictEvalScalars(recScalars, &layout, cnt, runeLen, true)
				}
				for si := 0; si < numStr; si++ {
					if len(rawBytes) == 0 {
						recStrs[si] = emptyNonNilBytes
					} else {
						recStrs[si] = rawBytes
					}
				}
				var kh uint64
				if hasPreHashes {
					kh = preHashes[ci]
				} else {
					kh = xxh3.Hash(rawBytes)
				}
				return scatterRecord(workerID, wp, kh, rawBytes, recScalars, recStrs, nil)
			}
			if useSparse {
				for idx, ac := range activeCodes {
					ci := int(ac)
					cnt := codeCounts[ci]
					codeCounts[ci] = 0
					if idx&255 == 0 {
						if err := ctx.Err(); err != nil {
							return err
						}
						if allowSpill && spillRequested.Load() {
							if _, sErr := spillWorkerParts(wp, 0); sErr != nil {
								return sErr
							}
						}
					}
					if err := emitDirectCode(ci, cnt); err != nil {
						return err
					}
				}
				workerCodeCountsDirtyLen[workerID] = 0
			} else {
				for ci, cnt := range codeCounts {
					if cnt == 0 {
						continue
					}
					codeCounts[ci] = 0
					if ci&255 == 0 {
						if err := ctx.Err(); err != nil {
							return err
						}
						if allowSpill && spillRequested.Load() {
							if _, sErr := spillWorkerParts(wp, 0); sErr != nil {
								return sErr
							}
						}
					}
					if err := emitDirectCode(ci, cnt); err != nil {
						return err
					}
				}
				workerCodeCountsDirtyLen[workerID] = 0
			}
			return nil
		}

		// Register immutable flat dictionary once per part so MIN/MAX string
		// extremes can be scattered as 4-byte dict-code references instead of
		// copying full string payloads (~80-150 B) into Phase-1 partition slabs.
		var batchDictRefID uint32
		useBatchDictRef := false
		if numStr > 0 && dictReg != nil && hasFlat && keyCol.DictImmutable && len(dictOffsets) == dictLen+1 {
			offPtr := unsafe.Pointer(unsafe.SliceData(dictOffsets))
			arenaPtr := unsafe.Pointer(unsafe.SliceData(dictArena))
			if prevID := workerLastDictRefID[workerID]; prevID != 0 &&
				workerLastDictOffPtr[workerID] == offPtr && workerLastDictOffLen[workerID] == len(dictOffsets) &&
				workerLastDictArenaPtr[workerID] == arenaPtr && workerLastDictArenaLen[workerID] == len(dictArena) {
				batchDictRefID = prevID
				useBatchDictRef = true
			} else if refID, ok := registerDictRefCharged(dictReg, dictArena, dictOffsets, dictRefMaxMem(maxMem), &curMem, &peakMem); ok && refID > 0 && refID < (1<<30) {
				workerLastDictRefID[workerID] = refID
				workerLastDictOffPtr[workerID] = offPtr
				workerLastDictOffLen[workerID] = len(dictOffsets)
				workerLastDictArenaPtr[workerID] = arenaPtr
				workerLastDictArenaLen[workerID] = len(dictArena)
				batchDictRefID = refID
				useBatchDictRef = true
				if usedDictRef != nil && !usedDictRef.Load() {
					usedDictRef.Store(true)
				}
			}
		}

		// When anchored-capture extracts a subslice of a flat dictionary arena,
		// dictEvalLocalTable indexes (off, len) directly into dictArena with
		// zero keyArena memmove and zero keyArena allocations.
		useLocalExternalArena := isFastCapture && hasFlat
		dictSorted := keyCol.DictSorted

		// Transformed dict key (REGEXP_REPLACE / LOWER / UPPER / SUBSTRING):
		// collapse per-part dict entries in the worker's pooled 4-byte-bucket
		// local table, then scatter unique output keys + winning MIN/MAX strings
		// into the flat partition streams.
		local := workerLocals[workerID]
		if local == nil {
			initCap := min(dictLen, 16384)
			var localBudget int64
			if maxMem > 0 {
				localBudget = max(maxMem/int64(phase1Workers*4), 4096)
				if localBudget > maxMem/2 {
					localBudget = max(maxMem/2, 1)
				}
			}
			if tinyBudget {
				local = newDictEvalLocalTableWithArenaOpt(initCap, stride, numStr, localBudget, useLocalExternalArena)
			} else {
				local = acquireDictEvalLocalTable(initCap, stride, numStr, localBudget, useLocalExternalArena)
			}
			initBytes := local.approxBytes()
			if !tryReserveAtomicMem(&curMem, &peakMem, initBytes, maxMem) {
				releaseDictEvalLocalTable(local)
				if allowSpill {
					if _, sErr := spillWorkerParts(wp, 0); sErr != nil {
						return sErr
					}
					if _, sErr := evictIdleWorkers(workerID); sErr != nil {
						return sErr
					}
				}
				local = newDictEvalLocalTableWithArenaOpt(64, stride, numStr, localBudget, useLocalExternalArena)
				initBytes = local.approxBytes()
				if !tryReserveAtomicMem(&curMem, &peakMem, initBytes, maxMem) {
					if !allowSpill {
						return ErrMemoryLimitExceeded
					}
					// Bypass local pre-aggregation under extreme transient pressure;
					// entries scatter directly into spillable partition streams.
					local = nil
				}
			}
			if local != nil {
				local.accounted = initBytes
				workerLocals[workerID] = local
			}
		} else {
			local.reset()
		}

		// Single vectorized '\n' check across the part's flat dictionary arena:
		// when (?s) is active or no entry contains '\n', ExtractNoNewline skips
		// per-string tail scanning entirely. Even when a dictionary contains
		// sparse '\n' bytes, a monotonic arena cursor (nlValidFrom, nextNL)
		// proves '\n'-freedom per entry in O(1) without per-string IndexByte.
		dictNoNewline := false
		if isFastCapture {
			if fastCapture.dotMatchesNL {
				dictNoNewline = true
			} else if hasFlat && len(dictArena) > 0 && (!filtered || len(matched) >= batch.Rows/4) {
				dictNoNewline = keyCol.DictHasNoNewline()
			}
		}
		nlValidFrom := 0
		nextNL := -1
		if dictNoNewline {
			nextNL = len(dictArena)
		}

		rowArena := &workerRowArenas[workerID]
		var evalTuple []Value
		if isStringExpr {
			evalTuple = workerEvalTuples[workerID]
			if len(evalTuple) <= plan.keySlot {
				evalTuple = make([]Value, plan.keySlot+1)
				workerEvalTuples[workerID] = evalTuple
			}
		}
		processRegexpCode := func(ci int, cnt int64, ascending bool) error {
			if cnt == 0 || (keyFilterLUT != nil && keyFilterLUT[ci] == 0) {
				return nil
			}
			var (
				rawBytes []byte
				rawStart uint32
				rawEnd   uint32
			)
			if hasFlat {
				rawStart = dictOffsets[ci]
				rawEnd = dictOffsets[ci+1]
				rawBytes = dictArena[rawStart:rawEnd]
			} else if dictBytes != nil {
				rawBytes = dictBytes[ci]
			} else {
				rawBytes = stringAsReadOnlyBytes(keyCol.Dict[ci])
			}

			var (
				keyBytes []byte
				keyOff   uint32
				keyLen   uint32
			)
			if isFastCapture {
				entryHasNL := !dictNoNewline
				if hasFlat && ascending && !dictNoNewline {
					s := int(rawStart)
					e := int(rawEnd)
					if s < nlValidFrom {
						entryHasNL = true
					} else if e <= nextNL {
						entryHasNL = false
					} else if s > nextNL {
						nlValidFrom = s
						if rel := bytes.IndexByte(dictArena[s:], '\n'); rel >= 0 {
							nextNL = s + rel
						} else {
							nextNL = len(dictArena)
						}
						entryHasNL = nextNL < e
					} else {
						entryHasNL = true
					}
				}
				var (
					capStart int
					capEnd   int
					ok       bool
				)
				if !entryHasNL {
					capStart, capEnd, ok = fastCapture.ExtractNoNewlineRange(rawBytes)
				} else {
					capStart, capEnd, ok = fastCapture.ExtractRange(rawBytes)
				}
				if ok {
					keyBytes = rawBytes[capStart:capEnd]
					if useLocalExternalArena {
						keyOff = rawStart + uint32(capStart)
						keyLen = uint32(capEnd - capStart)
					}
				} else {
					keyBytes = rawBytes
					if useLocalExternalArena {
						keyOff = rawStart
						keyLen = rawEnd - rawStart
					}
				}
			} else if isRegexp {
				out, err := replaceAllRegexpBounded(plan.keyExpr.re, plan.keyExpr.reMode, rawBytes, plan.keyExpr.replBytes, rowArena)
				if err != nil {
					rowArena.Reset()
					return err
				}
				keyBytes = out
			} else {
				evalTuple[plan.keySlot] = StringBytesValue(rawBytes)
				v, err := plan.keyExpr.Eval(evalTuple, RowMeta{}, rowArena, cp.opts.NullSemantics)
				if err != nil {
					rowArena.Reset()
					return err
				}
				if v.IsNullOrMissing() {
					rowArena.Reset()
					totalNullRows.Add(cnt)
					return nil
				}
				keyBytes = v.Bytes
			}

			var runeLen int64
			if plan.hasLenAgg {
				if hasRuneLens {
					runeLen = int64(dictRuneLens[ci])
				} else if allASCII {
					runeLen = int64(len(rawBytes))
				} else if validUTF8 {
					runeLen = int64(dictRuneCountValidUTF8Bytes(rawBytes))
				} else {
					runeLen = int64(dictRuneCountBytes(rawBytes))
				}
			}

			kh := xxh3.Hash(keyBytes)
			var (
				gi    int
				isNew bool
				fits  bool
				err   error
			)
			if local != nil {
				if useLocalExternalArena {
					gi, isNew, fits, err = local.findOrInsertInArena(dictArena, keyOff, keyLen, kh, maxMem, &curMem, &peakMem)
				} else {
					gi, isNew, fits, err = local.findOrInsert(keyBytes, kh, maxMem, &curMem, &peakMem)
				}
				if err != nil {
					if !isFastCapture {
						rowArena.Reset()
					}
					return err
				}
			}
			if !fits {
				if stride > 0 {
					addDictEvalScalars(recScalars, &layout, cnt, runeLen, true)
				}
				var passRefs []uint64
				if useBatchDictRef {
					rc := (uint64(batchDictRefID) << 32) | uint64(ci)
					for si := 0; si < numStr; si++ {
						recStrRefs[si] = rc
						recStrs[si] = nil
					}
					passRefs = recStrRefs
				} else {
					for si := 0; si < numStr; si++ {
						if len(rawBytes) == 0 {
							recStrs[si] = emptyNonNilBytes
						} else {
							recStrs[si] = rawBytes
						}
					}
				}
				if err := scatterRecord(workerID, wp, kh, keyBytes, recScalars, recStrs, passRefs); err != nil {
					if !isFastCapture {
						rowArena.Reset()
					}
					return err
				}
				if !isFastCapture {
					rowArena.Reset()
				}
				return nil
			}

			if stride > 0 {
				dstSc := local.scalars[gi*stride : (gi+1)*stride]
				if layout.fastKind == dictEvalLayoutSumAvgAndCount1Str {
					_ = dstSc[3]
					hi, lo := bits.Mul64(uint64(runeLen), uint64(cnt))
					sOff := layout.fastSumOff
					cOff := layout.fastCntOff
					if isNew {
						dstSc[sOff] = cnt
						dstSc[sOff+1] = int64(lo)
						dstSc[sOff+2] = int64(hi)
						dstSc[cOff] = cnt
					} else {
						dstSc[sOff] += cnt
						prev := uint64(dstSc[sOff+1])
						sumLo := prev + lo
						sumHi := dstSc[sOff+2] + int64(hi)
						if sumLo < prev {
							sumHi++
						}
						dstSc[sOff+1] = int64(sumLo)
						dstSc[sOff+2] = sumHi
						dstSc[cOff] += cnt
					}
				} else {
					addDictEvalScalars(dstSc, &layout, cnt, runeLen, isNew)
				}
			}
			if numStr > 0 {
				sBase := gi * numStr
				if isNew {
					// Lazy MIN/MAX in Phase 1: record only dict code (bit 30 clear)
					// and defer bePrefix8 until a second code collides on this group.
					for si := 0; si < numStr; si++ {
						local.strCodes[sBase+si] = int32(ci)
					}
				} else if ascending && dictSorted {
					// Monotone dictionary fast path: entries are non-decreasing
					// and ci increases strictly, so the first hit is exact MIN
					// (zero work) and the latest hit is exact MAX (single store).
					for si, se := range layout.strExts {
						if se.isMax {
							local.strCodes[sBase+si] = int32(ci)
						}
					}
				} else {
					rawPfx := bePrefix8(rawBytes)
					for si, se := range layout.strExts {
						bestRaw := local.strCodes[sBase+si]
						best := bestRaw & dictEvalLocalCodeMask
						var bestPfx uint64
						var bestBytes []byte
						if (bestRaw & dictEvalLocalPfxValid) == 0 {
							if hasFlat {
								bestBytes = dictArena[dictOffsets[best]:dictOffsets[best+1]]
							} else if dictBytes != nil {
								bestBytes = dictBytes[best]
							} else {
								bestBytes = stringAsReadOnlyBytes(keyCol.Dict[best])
							}
							bestPfx = bePrefix8(bestBytes)
							local.strPrefix[sBase+si] = bestPfx
							local.strCodes[sBase+si] = best | dictEvalLocalPfxValid
						} else {
							bestPfx = local.strPrefix[sBase+si]
						}
						if !se.isMax {
							if rawPfx < bestPfx {
								local.strCodes[sBase+si] = int32(ci) | dictEvalLocalPfxValid
								local.strPrefix[sBase+si] = rawPfx
							} else if rawPfx == bestPfx {
								if bestBytes == nil {
									if hasFlat {
										bestBytes = dictArena[dictOffsets[best]:dictOffsets[best+1]]
									} else if dictBytes != nil {
										bestBytes = dictBytes[best]
									} else {
										bestBytes = stringAsReadOnlyBytes(keyCol.Dict[best])
									}
								}
								if compareBytesAfterPrefix8(rawBytes, bestBytes) < 0 {
									local.strCodes[sBase+si] = int32(ci) | dictEvalLocalPfxValid
								}
							}
						} else {
							if rawPfx > bestPfx {
								local.strCodes[sBase+si] = int32(ci) | dictEvalLocalPfxValid
								local.strPrefix[sBase+si] = rawPfx
							} else if rawPfx == bestPfx {
								if bestBytes == nil {
									if hasFlat {
										bestBytes = dictArena[dictOffsets[best]:dictOffsets[best+1]]
									} else if dictBytes != nil {
										bestBytes = dictBytes[best]
									} else {
										bestBytes = stringAsReadOnlyBytes(keyCol.Dict[best])
									}
								}
								if compareBytesAfterPrefix8(rawBytes, bestBytes) > 0 {
									local.strCodes[sBase+si] = int32(ci) | dictEvalLocalPfxValid
								}
							}
						}
					}
				}
			}
			if !isFastCapture {
				rowArena.Reset()
			}
			return nil
		}
		if useSparse {
			for idx, ac := range activeCodes {
				ci := int(ac)
				cnt := codeCounts[ci]
				codeCounts[ci] = 0
				if idx&255 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
					if allowSpill && spillRequested.Load() {
						if _, sErr := spillWorkerParts(wp, 0); sErr != nil {
							return sErr
						}
					}
				}
				if err := processRegexpCode(ci, cnt, false); err != nil {
					return err
				}
			}
			workerCodeCountsDirtyLen[workerID] = 0
		} else if local != nil && isFastCapture && hasFlat && numStr == 1 && layout.fastKind == dictEvalLayoutSumAvgAndCount1Str && (!plan.hasLenAgg || hasRuneLens || allASCII) {
			// Hoisted anchored-capture hot loop (both clean and sparse-newline
			// parts, sorted and unsorted dicts, rune-length-cached non-ASCII
			// and byte-length-exact ASCII dicts):
			//  - Zero-copy dictArena keys in local table (zero keyArena memmove)
			//  - Sparse-newline arena cursor (eliminates per-entry IndexByte)
			//  - DictSorted monotone MIN/MAX (zero string compares on hits)
			//  - 1-entry MRU key cache (skips xxh3 + local hash probe on runs)
			//  - Hot L1 clearing of codeCounts[ci] (eliminates next-part clear)
			sOff := layout.fastSumOff
			cOff := layout.fastCntOff
			isMax := layout.fastStrIsMax
			hasLen := plan.hasLenAgg
			hasLUT := keyFilterLUT != nil
			noNL := dictNoNewline
			sorted := dictSorted
			var lastKey []byte
			lastGI := -1
			for ci, cnt := range codeCounts {
				if cnt == 0 {
					continue
				}
				codeCounts[ci] = 0
				if hasLUT && keyFilterLUT[ci] == 0 {
					continue
				}
				if ci&1023 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
					if allowSpill && spillRequested.Load() {
						if _, sErr := spillWorkerParts(wp, 0); sErr != nil {
							return sErr
						}
					}
				}
				rawStart := dictOffsets[ci]
				rawEnd := dictOffsets[ci+1]
				rawBytes := dictArena[rawStart:rawEnd]
				entryHasNL := false
				if !noNL {
					s := int(rawStart)
					e := int(rawEnd)
					if s < nlValidFrom {
						entryHasNL = true
					} else if e > nextNL {
						if s > nextNL {
							nlValidFrom = s
							if rel := bytes.IndexByte(dictArena[s:], '\n'); rel >= 0 {
								nextNL = s + rel
							} else {
								nextNL = len(dictArena)
							}
							entryHasNL = nextNL < e
						} else {
							entryHasNL = true
						}
					}
				}
				var (
					capStart int
					capEnd   int
					ok       bool
				)
				if !entryHasNL {
					capStart, capEnd, ok = fastCapture.ExtractNoNewlineRange(rawBytes)
				} else {
					capStart, capEnd, ok = fastCapture.ExtractRange(rawBytes)
				}
				var (
					keyOff   uint32
					keyLen   uint32
					keyBytes []byte
				)
				if ok {
					keyOff = rawStart + uint32(capStart)
					keyLen = uint32(capEnd - capStart)
					keyBytes = rawBytes[capStart:capEnd]
				} else {
					keyOff = rawStart
					keyLen = rawEnd - rawStart
					keyBytes = rawBytes
				}
				var runeLen int64
				if hasLen {
					if hasRuneLens {
						runeLen = int64(dictRuneLens[ci])
					} else {
						runeLen = int64(len(rawBytes))
					}
				}
				var (
					gi    int
					isNew bool
				)
				if lastGI >= 0 && len(keyBytes) == len(lastKey) && dictEvalBytesEqualSameLen(keyBytes, lastKey) {
					gi = lastGI
				} else {
					kh := xxh3.Hash(keyBytes)
					var fits bool
					var err error
					gi, isNew, fits, err = local.findOrInsertInArena(dictArena, keyOff, keyLen, kh, maxMem, &curMem, &peakMem)
					if err != nil {
						return err
					}
					if !fits {
						addDictEvalScalars(recScalars, &layout, cnt, runeLen, true)
						var passRefs []uint64
						if useBatchDictRef {
							recStrRefs[0] = (uint64(batchDictRefID) << 32) | uint64(ci)
							recStrs[0] = nil
							passRefs = recStrRefs
						} else if len(rawBytes) == 0 {
							recStrs[0] = emptyNonNilBytes
						} else {
							recStrs[0] = rawBytes
						}
						if err := scatterRecord(workerID, wp, kh, keyBytes, recScalars, recStrs, passRefs); err != nil {
							return err
						}
						lastGI = -1
						continue
					}
					lastKey = keyBytes
					lastGI = gi
				}
				dstSc := local.scalars[gi*4 : gi*4+4]
				_ = dstSc[3]
				hi, lo := bits.Mul64(uint64(runeLen), uint64(cnt))
				if isNew {
					dstSc[sOff] = cnt
					dstSc[sOff+1] = int64(lo)
					dstSc[sOff+2] = int64(hi)
					dstSc[cOff] = cnt
					local.strCodes[gi] = int32(ci)
				} else {
					dstSc[sOff] += cnt
					prev := uint64(dstSc[sOff+1])
					sumLo := prev + lo
					sumHi := dstSc[sOff+2] + int64(hi)
					if sumLo < prev {
						sumHi++
					}
					dstSc[sOff+1] = int64(sumLo)
					dstSc[sOff+2] = sumHi
					dstSc[cOff] += cnt

					if sorted {
						if isMax {
							local.strCodes[gi] = int32(ci)
						}
					} else {
						rawPfx := bePrefix8(rawBytes)
						bestRaw := local.strCodes[gi]
						best := bestRaw & dictEvalLocalCodeMask
						var bestPfx uint64
						var bestBytes []byte
						if (bestRaw & dictEvalLocalPfxValid) == 0 {
							bestBytes = dictArena[dictOffsets[best]:dictOffsets[best+1]]
							bestPfx = bePrefix8(bestBytes)
							local.strPrefix[gi] = bestPfx
							local.strCodes[gi] = best | dictEvalLocalPfxValid
						} else {
							bestPfx = local.strPrefix[gi]
						}
						if !isMax {
							if rawPfx < bestPfx {
								local.strCodes[gi] = int32(ci) | dictEvalLocalPfxValid
								local.strPrefix[gi] = rawPfx
							} else if rawPfx == bestPfx {
								if bestBytes == nil {
									bestBytes = dictArena[dictOffsets[best]:dictOffsets[best+1]]
								}
								if compareBytesAfterPrefix8(rawBytes, bestBytes) < 0 {
									local.strCodes[gi] = int32(ci) | dictEvalLocalPfxValid
								}
							}
						} else {
							if rawPfx > bestPfx {
								local.strCodes[gi] = int32(ci) | dictEvalLocalPfxValid
								local.strPrefix[gi] = rawPfx
							} else if rawPfx == bestPfx {
								if bestBytes == nil {
									bestBytes = dictArena[dictOffsets[best]:dictOffsets[best+1]]
								}
								if compareBytesAfterPrefix8(rawBytes, bestBytes) > 0 {
									local.strCodes[gi] = int32(ci) | dictEvalLocalPfxValid
								}
							}
						}
					}
				}
			}
			workerCodeCountsDirtyLen[workerID] = 0
		} else {
			for ci, cnt := range codeCounts {
				if cnt == 0 {
					continue
				}
				codeCounts[ci] = 0
				if ci&255 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
					if allowSpill && spillRequested.Load() {
						if _, sErr := spillWorkerParts(wp, 0); sErr != nil {
							return sErr
						}
					}
				}
				if err := processRegexpCode(ci, cnt, true); err != nil {
					return err
				}
			}
			workerCodeCountsDirtyLen[workerID] = 0
		}

		if local == nil {
			return nil
		}

		// Scatter collapsed unique per-part keys into the worker's flat streams.
		lKeys := local.keys
		lArena := local.keyArena
		if useLocalExternalArena {
			lArena = dictArena
		}
		lScalars := local.scalars
		lStrCodes := local.strCodes
		for gi := range lKeys {
			if gi&255 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
				if allowSpill && spillRequested.Load() {
					if _, sErr := spillWorkerParts(wp, 0); sErr != nil {
						return sErr
					}
				}
			}
			km := lKeys[gi]
			kb := lArena[km.off : km.off+km.length]
			var sc []int64
			if stride > 0 {
				sc = lScalars[gi*stride : (gi+1)*stride]
			}
			var passRefs []uint64
			if numStr == 1 {
				bestRaw := lStrCodes[gi]
				if useBatchDictRef && bestRaw >= 0 {
					bestCode := uint32(bestRaw & dictEvalLocalCodeMask)
					recSize := hdrSize + len(kb) + 4
					pb := &wp.parts[km.hash>>partShift]
					if len(pb.buf)+recSize <= cap(pb.buf) && uint64(len(kb)) <= math.MaxUint32 {
						pb.appendRecord1StrDictRefInline(km.hash, kb, sc, stride, batchDictRefID, bestCode, recSize)
						continue
					}
					recStrRefs[0] = (uint64(batchDictRefID) << 32) | uint64(bestCode)
					recStrs[0] = nil
					passRefs = recStrRefs
				} else {
					var sb []byte
					if bestRaw >= 0 {
						best := bestRaw & dictEvalLocalCodeMask
						if hasFlat {
							sb = dictArena[dictOffsets[best]:dictOffsets[best+1]]
						} else if dictBytes != nil {
							sb = dictBytes[best]
						} else {
							sb = stringAsReadOnlyBytes(keyCol.Dict[best])
						}
						if len(sb) == 0 {
							sb = emptyNonNilBytes
						}
					}
					recSize := hdrSize + len(kb) + len(sb)
					pb := &wp.parts[km.hash>>partShift]
					if len(pb.buf)+recSize <= cap(pb.buf) && uint64(len(kb)) <= math.MaxUint32 && uint64(len(sb)) <= uint64(dictEvalStrMaxInline) {
						pb.appendRecord1StrInline(km.hash, kb, sc, stride, sb, recSize)
						continue
					}
					recStrs[0] = sb
				}
			} else if numStr > 0 {
				sBase := gi * numStr
				if useBatchDictRef {
					hasRef := false
					for si := 0; si < numStr; si++ {
						bestRaw := lStrCodes[sBase+si]
						if bestRaw < 0 {
							recStrs[si] = nil
							recStrRefs[si] = 0
							continue
						}
						recStrRefs[si] = (uint64(batchDictRefID) << 32) | uint64(bestRaw&dictEvalLocalCodeMask)
						recStrs[si] = nil
						hasRef = true
					}
					if hasRef {
						passRefs = recStrRefs
					}
				} else {
					for si := 0; si < numStr; si++ {
						bestRaw := lStrCodes[sBase+si]
						if bestRaw < 0 {
							recStrs[si] = nil
							continue
						}
						best := bestRaw & dictEvalLocalCodeMask
						var raw []byte
						if hasFlat {
							raw = dictArena[dictOffsets[best]:dictOffsets[best+1]]
						} else if dictBytes != nil {
							raw = dictBytes[best]
						} else {
							raw = stringAsReadOnlyBytes(keyCol.Dict[best])
						}
						if len(raw) == 0 {
							recStrs[si] = emptyNonNilBytes
						} else {
							recStrs[si] = raw
						}
					}
				}
			}
			if err := scatterRecord(workerID, wp, km.hash, kb, sc, recStrs, passRefs); err != nil {
				return err
			}
		}
		return nil
	})
	if dictReg != nil {
		dictRefs = dictReg.snapshot()
	}
	preFilter.release()
	for w := range workerPartLUTs {
		workerPartLUTs[w].release()
	}
	if err != nil {
		if errors.Is(err, collections.ErrColumnQueryPlanUnsupported) || fallbackNeeded.Load() {
			return nil, false, nil
		}
		return nil, true, err
	}

	// Free Phase-1 per-worker counting/selection slabs, local collapse tables &
	// compactors before Phase 2 starts.
	for w := range workerCodeCounts {
		if workerCodeCounts[w] != nil {
			releaseInt64Slab(workerCodeCounts[w])
			workerCodeCounts[w] = nil
		}
	}
	for w := range workerActiveCodes {
		if workerActiveCodesAcc[w] > 0 {
			curMem.Add(-workerActiveCodesAcc[w])
			workerActiveCodesAcc[w] = 0
		}
		if workerActiveCodes[w] != nil {
			releaseActiveCodesSlab(workerActiveCodes[w])
			workerActiveCodes[w] = nil
		}
	}
	for w := range workerSelRows {
		if workerSelRowsAcc[w] > 0 {
			curMem.Add(-workerSelRowsAcc[w])
			workerSelRowsAcc[w] = 0
		}
		if workerSelRows[w] != nil {
			releaseSelRowsSlab(workerSelRows[w])
			workerSelRows[w] = nil
		}
	}
	for w := range workerLocals {
		if workerLocals[w] != nil {
			workerLocals[w].releaseMem(&curMem)
			releaseDictEvalLocalTable(workerLocals[w])
			workerLocals[w] = nil
		}
	}
	for w := range workerCompTbls {
		releaseCompTbl(w)
	}
	// Only compact/shrink Phase-1 buffers when actually under memory pressure.
	if maxMem > 0 && (tinyBudget || curMem.Load() > pressureWatermark) {
		for w := 0; w < phase1Workers; w++ {
			if wp := workerParts[w]; wp != nil {
				_ = compactAllWorkerParts(w, wp, -1)
			}
		}
	}

	// Ensure Phase 2 starts with clean partition storage and adequate RAM headroom:
	//  1. Any partition that already spilled during Phase 1 flushes its remaining
	//     in-memory slabs into spillStore so every partition is 100% in-memory OR
	//     100% on-disk (never mixed).
	//  2. If live RAM still exceeds maxMem/2 (and spilling is allowed), spill the
	//     largest partitions across all workers until curMem <= maxMem/4.
	//  3. Seal spillStore (flushing writer buffers and closing writer FDs).
	if s := spillStorePtr.Load(); s != nil {
		for p := 0; p < numParts; p++ {
			if !s.HasSpilled(p) {
				continue
			}
			for w := 0; w < phase1Workers; w++ {
				if wp := workerParts[w]; wp != nil {
					if sErr := spillWorkerPartBuf(p, &wp.parts[p]); sErr != nil {
						return nil, true, sErr
					}
				}
			}
		}
	}
	if allowSpill && curMem.Load() > maxMem/2 {
		target := maxMem / 4
		for curMem.Load() > target {
			bestPart := -1
			var bestBytes int64
			for p := 0; p < numParts; p++ {
				var pBytes int64
				for w := 0; w < phase1Workers; w++ {
					if wp := workerParts[w]; wp != nil {
						pBytes += wp.parts[p].accounted
					}
				}
				if pBytes > bestBytes {
					bestBytes = pBytes
					bestPart = p
				}
			}
			if bestPart < 0 || bestBytes == 0 {
				break
			}
			for w := 0; w < phase1Workers; w++ {
				if wp := workerParts[w]; wp != nil {
					if sErr := spillWorkerPartBuf(bestPart, &wp.parts[bestPart]); sErr != nil {
						return nil, true, sErr
					}
				}
			}
		}
	}
	spillStore := spillStorePtr.Load()
	if spillStore != nil {
		if sErr := spillStore.SealForRead(); sErr != nil {
			return nil, true, sErr
		}
	}

	var initWorkers int64
	for w := 0; w < phase1Workers; w++ {
		if workerParts[w] != nil {
			initWorkers++
		}
	}

	// Identify non-empty partitions for Phase 2 and schedule largest-first to
	// avoid stragglers across worker cores.
	var (
		nonEmptyStack  [dictEvalDefaultParts]int
		itemCntStack   [dictEvalDefaultParts]int64
		byteSizeStack  [dictEvalDefaultParts]int64
		spilledStack   [dictEvalDefaultParts]bool
		nonEmptyParts  = nonEmptyStack[:]
		partItemCounts = itemCntStack[:]
		partByteSizes  = byteSizeStack[:]
		partIsSpilled  = spilledStack[:]
	)
	if numParts > dictEvalDefaultParts {
		nonEmptyParts = make([]int, numParts)
		partItemCounts = make([]int64, numParts)
		partByteSizes = make([]int64, numParts)
		partIsSpilled = make([]bool, numParts)
	}
	nonEmptyCount := 0
	for p := 0; p < numParts; p++ {
		if spillStore != nil && spillStore.HasSpilled(p) {
			cnt := spillStore.PartitionRecCount(p)
			bs := spillStore.PartitionDiskBytes(p)
			if cnt > 0 {
				nonEmptyParts[nonEmptyCount] = p
				partItemCounts[p] = cnt
				partByteSizes[p] = bs
				partIsSpilled[p] = true
				nonEmptyCount++
			}
			continue
		}
		var cnt, bs int64
		for w := 0; w < phase1Workers; w++ {
			wp := workerParts[w]
			if wp == nil {
				continue
			}
			pb := &wp.parts[p]
			cnt += int64(pb.count)
			bs += int64(pb.totalBytes)
		}
		if cnt > 0 {
			nonEmptyParts[nonEmptyCount] = p
			partItemCounts[p] = cnt
			partByteSizes[p] = bs
			nonEmptyCount++
		}
	}
	if nonEmptyCount <= dictEvalDefaultParts {
		for i := 1; i < nonEmptyCount; i++ {
			p := nonEmptyParts[i]
			bs := partByteSizes[p]
			j := i - 1
			for j >= 0 && partByteSizes[nonEmptyParts[j]] < bs {
				nonEmptyParts[j+1] = nonEmptyParts[j]
				j--
			}
			nonEmptyParts[j+1] = p
		}
	} else {
		sort.Slice(nonEmptyParts[:nonEmptyCount], func(i, j int) bool {
			return partByteSizes[nonEmptyParts[i]] > partByteSizes[nonEmptyParts[j]]
		})
	}

	// Fast HAVING pre-filter for simple `COUNT_agg <cmp> int64_const` predicates
	// (e.g. HAVING COUNT(*) > 10): rejects non-matching groups in 1 integer
	// comparison before materializing Value tuples or running EvalBool.
	var (
		hasFastHavingCount bool
		fastHavingWordOff  int
		fastHavingOp       BinaryOp
		fastHavingVal      int64
	)
	if cp.havingExpr != nil && cp.havingExpr.kind == ExprBinary && cp.havingExpr.left != nil && cp.havingExpr.right != nil {
		op := cp.havingExpr.binOp
		var fieldExpr, litExpr *CompiledExpr
		flipped := false
		if cp.havingExpr.left.kind == ExprFieldRef && len(cp.havingExpr.left.subPath) == 0 && cp.havingExpr.right.kind == ExprLiteral && cp.havingExpr.right.lit.Kind == KindInt64 {
			fieldExpr, litExpr = cp.havingExpr.left, cp.havingExpr.right
		} else if cp.havingExpr.right.kind == ExprFieldRef && len(cp.havingExpr.right.subPath) == 0 && cp.havingExpr.left.kind == ExprLiteral && cp.havingExpr.left.lit.Kind == KindInt64 {
			fieldExpr, litExpr = cp.havingExpr.right, cp.havingExpr.left
			flipped = true
		}
		if fieldExpr != nil && fieldExpr.slotIdx >= 1 {
			aggSlot := fieldExpr.slotIdx - 1
			for _, s := range layout.scalars {
				if s.aggIdx == aggSlot && s.op == dictEvalScalarCount {
					if flipped {
						switch op {
						case OpLt:
							op = OpGt
						case OpLte:
							op = OpGte
						case OpGt:
							op = OpLt
						case OpGte:
							op = OpLte
						}
					}
					switch op {
					case OpGt, OpGte, OpLt, OpLte, OpEq, OpNeq:
						hasFastHavingCount = true
						fastHavingWordOff = s.wordOff
						fastHavingOp = op
						fastHavingVal = litExpr.lit.I64
					}
					break
				}
			}
		}
	}

	nullCount := totalNullRows.Load()
	if nonEmptyCount == 0 && nullCount == 0 {
		dictEvalPartExecHits.Add(1)
		dictEvalPartLastNumParts.Store(int64(numParts))
		dictEvalPartLastInitWorkers.Store(initWorkers)
		stats.RowsExamined = scanCount.Load()
		stats.PrimaryDocsRead = 0
		stats.FullDocsMaterialized = 0
		recordColumnarScanStats(stats, scanStats)
		notifyColumnarPreFilterStatsHook(scanStats)
		stats.GroupsCreated = 0
		stats.MemoryBytesUsed = peakMem.Load()
		notifySpillTelemetry()
		return nil, true, nil
	}

	// Phase 2: lock-free parallel L2-resident per-partition aggregation + harvest.
	phase2Workers := workers
	if nonEmptyCount < phase2Workers {
		phase2Workers = nonEmptyCount
	}
	if phase2Workers < 0 {
		phase2Workers = 0
	}

	p2PoolBudget := int64(0)
	if maxMem > 0 && phase2Workers > 0 {
		rem := maxMem - curMem.Load()
		if rem > 0 {
			p2PoolBudget = max(rem/int64(phase2Workers*2), 1)
		} else {
			p2PoolBudget = 1
		}
	}

	useTopK := false
	keep := 0
	if len(cp.orderBy) > 0 && cp.plan.Limit > 0 && !cp.plan.Distinct {
		off := cp.plan.Offset
		if off < 0 {
			off = 0
		}
		if off <= math.MaxInt-cp.plan.Limit {
			k := off + cp.plan.Limit
			if k > 0 && k <= dictEvalTopKMaxKeep {
				useTopK = true
				keep = k
			}
		}
	}

	// On tight budgets with bounded Top-K, cap parallel Phase-2 workers so
	// per-worker Top-K heaps do not duplicate keep tuples across workers and
	// exhaust MaxMemoryBytes before hash tables can run.
	var estTopKHeapBytes int64
	if useTopK {
		perItem := int64(1+layout.numAggs+len(cp.orderBy))*valueElemSize + int64(1+numStr)*96
		estTopKHeapBytes = int64(keep) * perItem
		if maxMem > 0 && phase2Workers > 1 && int64(phase2Workers)*estTopKHeapBytes > maxMem/4 {
			allowed := int((maxMem / 4) / max(estTopKHeapBytes, 1))
			if allowed < 1 {
				allowed = 1
			}
			if allowed < phase2Workers {
				phase2Workers = allowed
			}
		}
	}

	// Reserve headroom for Top-K heap materialization across all active Phase-2
	// workers when spilling is enabled so tbl growth triggers deferral/recursive
	// sub-split before harvest mutates heapItems.
	tblMaxMem := maxMem
	if allowSpill && useTopK && maxMem > 0 {
		wantReserve := max(int64(phase2Workers)*estTopKHeapBytes, int64(16<<10))
		if wantReserve > 512<<10 {
			wantReserve = 512 << 10
		}
		if capReserve := maxMem / 2; wantReserve > capReserve {
			wantReserve = capReserve
		}
		if maxMem-wantReserve >= dictEvalMinSpillBudgetBytes/2 {
			tblMaxMem = maxMem - wantReserve
		}
	}

	var (
		nextIdx       atomic.Int64
		totalGroups   atomic.Int64
		cancelPhase2  atomic.Bool
		phase2ErrOnce sync.Once
		phase2Err     error
		deferredMu    sync.Mutex
		deferredParts []int
		workerResults = make([][][]Value, phase2Workers)
		workerHeaps   = make([][]dictEvalTopKItem, phase2Workers)
	)
	setPhase2Err := func(e error) {
		if e != nil {
			phase2ErrOnce.Do(func() {
				phase2Err = e
				cancelPhase2.Store(true)
			})
		}
	}
	deferPart := func(p int) {
		deferredMu.Lock()
		deferredParts = append(deferredParts, p)
		deferredMu.Unlock()
	}

	runPhase2Worker := func(pw int) {
		var (
			tbl          *dictEvalPhase2Table
			tupScratch   = make([]Value, 1+layout.numAggs)
			keyScratch   []Value
			rowArena     ByteArena
			heapItems    []dictEvalTopKItem
			outTuples    [][]Value
			outTuplesMem int64
			readScratch  []byte
			seqCounter   int
		)
		if useTopK {
			keyScratch = make([]Value, len(cp.orderBy))
			heapItems = make([]dictEvalTopKItem, 0, min(keep, 1024))
		}
		releaseTbl := func() {
			if tbl != nil {
				if tbl.accounted > 0 {
					curMem.Add(-tbl.accounted)
					tbl.accounted = 0
				}
				releaseDictEvalPhase2Table(tbl)
				tbl = nil
			}
		}
		defer func() {
			rowArena.Release()
			releaseTbl()
		}()

		worse := func(i, j int) bool {
			return cp.compareTopKGroup(heapItems[i].keys, heapItems[i].seq, heapItems[j].keys, heapItems[j].seq) > 0
		}
		siftUp := func(i int) {
			for i > 0 {
				p := (i - 1) / 2
				if !worse(i, p) {
					break
				}
				heapItems[i], heapItems[p] = heapItems[p], heapItems[i]
				i = p
			}
		}
		siftDown := func(i int) {
			hn := len(heapItems)
			for {
				l := 2*i + 1
				if l >= hn {
					break
				}
				best := l
				if r := l + 1; r < hn && worse(r, l) {
					best = r
				}
				if !worse(best, i) {
					break
				}
				heapItems[i], heapItems[best] = heapItems[best], heapItems[i]
				i = best
			}
		}

		for {
			if cancelPhase2.Load() {
				return
			}
			idx := int(nextIdx.Add(1) - 1)
			if idx >= nonEmptyCount {
				break
			}
			if err := ctx.Err(); err != nil {
				setPhase2Err(err)
				return
			}
			p := nonEmptyParts[idx]
			items64 := partItemCounts[p]
			items := int(min(items64, int64(math.MaxInt32)))
			isSpilled := partIsSpilled[p]

			if tbl == nil {
				if tinyBudget || isSpilled {
					tbl = newDictEvalPhase2Table(64, stride, numStr)
				} else {
					tbl = acquireDictEvalPhase2Table(64, stride, numStr, p2PoolBudget)
				}
				initBytes := tbl.approxBytes()
				if !tryReserveAtomicMem(&curMem, &peakMem, initBytes, tblMaxMem) {
					if initBytes > 256 {
						releaseDictEvalPhase2Table(tbl)
						tbl = newDictEvalPhase2Table(64, stride, numStr)
						initBytes = tbl.approxBytes()
						if !tryReserveAtomicMem(&curMem, &peakMem, initBytes, tblMaxMem) {
							tbl = nil
							if allowSpill {
								deferPart(p)
								continue
							}
							setPhase2Err(ErrMemoryLimitExceeded)
							return
						}
					} else {
						tbl = nil
						if allowSpill {
							deferPart(p)
							continue
						}
						setPhase2Err(ErrMemoryLimitExceeded)
						return
					}
				}
				tbl.accounted = initBytes
				tbl.dictRefs = dictRefs
			} else {
				tbl.reset()
				tbl.dictRefs = dictRefs
			}

			// Opportunistically pre-size buckets and entry slices for this partition
			// when budget permits to eliminate mid-partition rehashing & slice doubling.
			wantCap := pairHashCapForItems(items)
			if wantCap > 131072 {
				wantCap = 131072
			}
			wantEntries := min(items, (wantCap*7)/10)
			if wantCap > len(tbl.buckets) || wantEntries > cap(tbl.keys) {
				oldB := tbl.approxBytes()
				newBucketsLen := max(len(tbl.buckets), wantCap)
				newKeysCap := max(cap(tbl.keys), wantEntries)
				newKeyArenaCap := max(cap(tbl.keyArena), min(wantEntries*16, 1<<20))
				newScCap := cap(tbl.scalars)
				if stride > 0 {
					newScCap = max(newScCap, wantEntries*stride)
				}
				newSmCap := cap(tbl.strMeta)
				newStcCap := cap(tbl.strChunk)
				if numStr > 0 {
					newSmCap = max(newSmCap, wantEntries*numStr)
					newStcCap = max(newStcCap, wantEntries*numStr)
				}
				projB := int64(newBucketsLen)*4 + int64(newKeysCap)*16 + int64(cap(tbl.keyChunk))*4 +
					int64(newKeyArenaCap) + int64(newScCap)*8 + int64(newSmCap)*16 + int64(newStcCap)*4 + int64(cap(tbl.strArena))
				extra := projB - oldB
				if extra <= 0 || tblMaxMem == 0 || (curMem.Load()+extra <= pressureWatermark && tryReserveAtomicMem(&curMem, &peakMem, extra, tblMaxMem)) {
					if wantCap > len(tbl.buckets) {
						tbl.ensureEmptyCap(wantCap)
					}
					tbl.ensureEmptyEntryCap(wantEntries)
					newBytes := tbl.approxBytes()
					if tblMaxMem == 0 {
						if newBytes > tbl.accounted {
							tryReserveAtomicMem(&curMem, &peakMem, newBytes-tbl.accounted, 0)
							tbl.accounted = newBytes
						}
					} else {
						actual := tbl.accounted
						if extra > 0 {
							actual += extra
						}
						if newBytes > actual {
							if tryReserveAtomicMem(&curMem, &peakMem, newBytes-actual, tblMaxMem) {
								tbl.accounted = newBytes
							} else {
								tbl.accounted = actual
							}
						} else if newBytes < actual {
							curMem.Add(newBytes - actual)
							tbl.accounted = newBytes
						} else {
							tbl.accounted = newBytes
						}
					}
				}
			}

			var buildErr error
			if isSpilled {
				var countPtr *int64
				var localDictRefReads int64
				if hooks := dictEvalSpillHooks.Load(); hooks != nil && hooks.onComplete != nil {
					countPtr = &localDictRefReads
				}
				buildErr = spillStore.ForEachChunk(ctx, p, &readScratch, func(chunk []byte, recs int) error {
					return tbl.consumeChunkCopiedInternal(chunk, recs, &layout, tblMaxMem, &curMem, &peakMem, countPtr)
				})
				if localDictRefReads > 0 {
					spilledDictRefReads.Add(localDictRefReads)
				}
			} else {
				// Stream every worker's chunked slabs for partition p zero-copy into tbl.
				for w := 0; w < phase1Workers && buildErr == nil; w++ {
					wp := workerParts[w]
					if wp == nil {
						continue
					}
					pb := &wp.parts[p]
					if pb.count == 0 {
						continue
					}
					for ci := range pb.chunks {
						ch := &pb.chunks[ci]
						if ch.recs == 0 {
							continue
						}
						cIdx := uint32(len(tbl.zeroCopyChunks))
						tbl.zeroCopyChunks = append(tbl.zeroCopyChunks, ch.data)
						if err := tbl.consumeChunkZeroCopy(cIdx, ch.data, ch.recs, &layout, tblMaxMem, &curMem, &peakMem); err != nil {
							buildErr = err
							break
						}
					}
					if buildErr == nil && pb.curRecs > 0 {
						cIdx := uint32(len(tbl.zeroCopyChunks))
						tbl.zeroCopyChunks = append(tbl.zeroCopyChunks, pb.buf)
						if err := tbl.consumeChunkZeroCopy(cIdx, pb.buf, pb.curRecs, &layout, tblMaxMem, &curMem, &peakMem); err != nil {
							buildErr = err
						}
					}
				}
			}
			if buildErr != nil {
				if allowSpill && errors.Is(buildErr, ErrMemoryLimitExceeded) {
					releaseTbl()
					deferPart(p)
					continue
				}
				setPhase2Err(buildErr)
				return
			}

			// Harvest groups from this L2 partition immediately while zero-copy chunks are live.
			nGroups := len(tbl.keys)
			prevOutLen := len(outTuples)
			prevOutMem := outTuplesMem
			deferredHarvest := false
			for gi := 0; gi < nGroups; gi++ {
				if gi&1023 == 0 {
					if err := ctx.Err(); err != nil {
						setPhase2Err(err)
						return
					}
					if cancelPhase2.Load() {
						return
					}
				}
				if hasFastHavingCount {
					cnt := tbl.scalars[gi*stride+fastHavingWordOff]
					var pass bool
					switch fastHavingOp {
					case OpGt:
						pass = cnt > fastHavingVal
					case OpGte:
						pass = cnt >= fastHavingVal
					case OpLt:
						pass = cnt < fastHavingVal
					case OpLte:
						pass = cnt <= fastHavingVal
					case OpEq:
						pass = cnt == fastHavingVal
					case OpNeq:
						pass = cnt != fastHavingVal
					}
					if !pass {
						continue
					}
				}
				tbl.fillTupleBorrowed(gi, &layout, cp.opts.NullSemantics, cp.opts.ExactIntSumString, tupScratch)
				if cp.havingExpr != nil && !hasFastHavingCount {
					ok, err := cp.havingExpr.EvalBool(tupScratch, RowMeta{}, &rowArena, cp.opts.NullSemantics)
					if err != nil {
						setPhase2Err(err)
						return
					}
					rowArena.Reset()
					if !ok {
						continue
					}
				}

				if useTopK {
					for oi, ob := range cp.orderBy {
						v, err := ob.expr.Eval(tupScratch, RowMeta{}, &rowArena, cp.opts.NullSemantics)
						if err != nil {
							setPhase2Err(err)
							return
						}
						keyScratch[oi] = v
					}
					seqCounter++
					if len(heapItems) < keep {
						ownedKeys := cloneTupleOwned(keyScratch)
						ownedTup := cloneTupleOwned(tupScratch)
						rowArena.Reset()
						entryBytes := tupleOwnedApproxBytes(ownedKeys) + tupleOwnedApproxBytes(ownedTup)
						if !tryReserveAtomicMem(&curMem, &peakMem, entryBytes, maxMem) {
							setPhase2Err(ErrMemoryLimitExceeded)
							return
						}
						heapItems = append(heapItems, dictEvalTopKItem{
							seq:   seqCounter,
							keys:  ownedKeys,
							tuple: ownedTup,
						})
						siftUp(len(heapItems) - 1)
					} else if cp.compareTopKGroup(keyScratch, seqCounter, heapItems[0].keys, heapItems[0].seq) < 0 {
						oldBytes := tupleOwnedApproxBytes(heapItems[0].keys) + tupleOwnedApproxBytes(heapItems[0].tuple)
						cloneTupleOwnedInto(heapItems[0].keys, keyScratch)
						cloneTupleOwnedInto(heapItems[0].tuple, tupScratch)
						rowArena.Reset()
						newBytes := tupleOwnedApproxBytes(heapItems[0].keys) + tupleOwnedApproxBytes(heapItems[0].tuple)
						if delta := newBytes - oldBytes; delta > 0 {
							if !tryReserveAtomicMem(&curMem, &peakMem, delta, maxMem) {
								setPhase2Err(ErrMemoryLimitExceeded)
								return
							}
						} else if delta < 0 {
							curMem.Add(delta)
						}
						heapItems[0].seq = seqCounter
						siftDown(0)
					} else {
						rowArena.Reset()
					}
					continue
				}

				ownedTup := cloneTupleOwned(tupScratch)
				if maxMem > 0 {
					entryBytes := tupleOwnedApproxBytes(ownedTup)
					if !tryReserveAtomicMem(&curMem, &peakMem, entryBytes, maxMem) {
						if allowSpill {
							clear(outTuples[prevOutLen:])
							outTuples = outTuples[:prevOutLen]
							if refund := outTuplesMem - prevOutMem; refund > 0 {
								curMem.Add(-refund)
							}
							outTuplesMem = prevOutMem
							releaseTbl()
							deferPart(p)
							deferredHarvest = true
							break
						}
						setPhase2Err(ErrMemoryLimitExceeded)
						return
					}
					outTuplesMem += entryBytes
				}
				outTuples = append(outTuples, ownedTup)
			}
			if deferredHarvest {
				continue
			}
			totalGroups.Add(int64(nGroups))

			// Release partition data immediately.
			clear(tbl.zeroCopyChunks)
			tbl.zeroCopyChunks = tbl.zeroCopyChunks[:0]
			if isSpilled {
				spillStore.ReleasePartition(p)
				if maxMem > 0 && curMem.Load() > pressureWatermark {
					releaseTbl()
				}
			} else {
				underPressure := maxMem > 0 && curMem.Load() > pressureWatermark
				for w := 0; w < phase1Workers; w++ {
					wp := workerParts[w]
					if wp == nil {
						continue
					}
					pb := &wp.parts[p]
					if underPressure {
						pb.releaseAll(&curMem)
					} else if len(pb.chunks) > 0 || cap(pb.buf) > dictSlabTier2Size {
						pb.releaseOverflow(&curMem)
					}
				}
			}
		}

		if useTopK {
			workerHeaps[pw] = heapItems
			res := make([][]Value, len(heapItems))
			for i := range heapItems {
				res[i] = heapItems[i].tuple
			}
			workerResults[pw] = res
		} else {
			workerResults[pw] = outTuples
		}
	}

	if phase2Workers == 1 {
		runPhase2Worker(0)
	} else if phase2Workers > 1 {
		var wg sync.WaitGroup
		wg.Add(phase2Workers - 1)
		for pw := 1; pw < phase2Workers; pw++ {
			go func(id int) {
				defer wg.Done()
				runPhase2Worker(id)
			}(pw)
		}
		runPhase2Worker(0)
		wg.Wait()
	}

	if phase2Err != nil {
		return nil, true, phase2Err
	}

	// Serial recursive spill post-pass for any partitions that exceeded memory
	// during parallel Phase 2. All parallel Phase-2 tables are now freed, and we
	// flush any remaining in-memory slabs to disk first so the full budget is
	// available for each partition (or recursive hash sub-partitions).
	var serialResults [][]Value
	if len(deferredParts) > 0 {
		for _, p := range deferredParts {
			if partIsSpilled[p] {
				continue
			}
			for w := 0; w < phase1Workers; w++ {
				if wp := workerParts[w]; wp != nil {
					if sErr := spillWorkerPartBuf(p, &wp.parts[p]); sErr != nil {
						return nil, true, sErr
					}
				}
			}
			partIsSpilled[p] = true
		}
		for w := 0; w < phase1Workers; w++ {
			if wp := workerParts[w]; wp != nil {
				releaseDictEvalWorkerParts(wp, &curMem)
				workerParts[w] = nil
			}
		}
		spillStore = spillStorePtr.Load()
		if spillStore != nil {
			if sErr := spillStore.SealForRead(); sErr != nil {
				return nil, true, sErr
			}
		}

		var (
			tupScratch   = make([]Value, 1+layout.numAggs)
			keyScratch   []Value
			rowArena     ByteArena
			heapItems    []dictEvalTopKItem
			heapMem      int64
			outTuples    [][]Value
			outTuplesMem int64
			readScratch  []byte
			seqCounter   int
		)
		if useTopK {
			keyScratch = make([]Value, len(cp.orderBy))
			heapItems = make([]dictEvalTopKItem, 0, min(keep, 1024))
		}
		defer rowArena.Release()

		worse := func(i, j int) bool {
			return cp.compareTopKGroup(heapItems[i].keys, heapItems[i].seq, heapItems[j].keys, heapItems[j].seq) > 0
		}
		siftUp := func(i int) {
			for i > 0 {
				parent := (i - 1) / 2
				if !worse(i, parent) {
					break
				}
				heapItems[i], heapItems[parent] = heapItems[parent], heapItems[i]
				i = parent
			}
		}
		siftDown := func(i int) {
			hn := len(heapItems)
			for {
				l := 2*i + 1
				if l >= hn {
					break
				}
				best := l
				if r := l + 1; r < hn && worse(r, l) {
					best = r
				}
				if !worse(best, i) {
					break
				}
				heapItems[i], heapItems[best] = heapItems[best], heapItems[i]
				i = best
			}
		}

		// When useTopK is active, consolidate all parallel workers' heaps into
		// the single serial heapItems right away and refund evicted tuples back
		// to curMem so recursive spill passes never hold duplicate Top-K heaps.
		if useTopK {
			for pw := range workerHeaps {
				wh := workerHeaps[pw]
				workerHeaps[pw] = nil
				workerResults[pw] = nil
				for _, item := range wh {
					seqCounter++
					item.seq = seqCounter
					itemBytes := tupleOwnedApproxBytes(item.keys) + tupleOwnedApproxBytes(item.tuple)
					if len(heapItems) < keep {
						heapItems = append(heapItems, item)
						heapMem += itemBytes
						siftUp(len(heapItems) - 1)
					} else if cp.compareTopKGroup(item.keys, item.seq, heapItems[0].keys, heapItems[0].seq) < 0 {
						evictedBytes := tupleOwnedApproxBytes(heapItems[0].keys) + tupleOwnedApproxBytes(heapItems[0].tuple)
						heapItems[0] = item
						heapMem += itemBytes - evictedBytes
						siftDown(0)
						if evictedBytes > 0 {
							curMem.Add(-evictedBytes)
						}
					} else {
						if itemBytes > 0 {
							curMem.Add(-itemBytes)
						}
					}
				}
			}
		}

		harvestTableSerial := func(tbl *dictEvalPhase2Table) error {
			nGroups := len(tbl.keys)
			prevOutLen := len(outTuples)
			prevOutMem := outTuplesMem
			var (
				prevHeap    []dictEvalTopKItem
				prevHeapMem = heapMem
				prevSeq     = seqCounter
			)
			if useTopK && maxMem > 0 && len(heapItems) > 0 {
				prevHeap = append([]dictEvalTopKItem(nil), heapItems...)
			}
			rollbackSerialHarvest := func() {
				if useTopK {
					if maxMem > 0 {
						if len(prevHeap) > 0 {
							heapItems = prevHeap
						} else {
							clear(heapItems)
							heapItems = heapItems[:0]
						}
						if diff := prevHeapMem - heapMem; diff != 0 {
							curMem.Add(diff)
						}
						heapMem = prevHeapMem
						seqCounter = prevSeq
					}
					return
				}
				clear(outTuples[prevOutLen:])
				outTuples = outTuples[:prevOutLen]
				if refund := outTuplesMem - prevOutMem; refund > 0 {
					curMem.Add(-refund)
				}
				outTuplesMem = prevOutMem
			}
			for gi := 0; gi < nGroups; gi++ {
				if gi&1023 == 0 {
					if err := ctx.Err(); err != nil {
						rollbackSerialHarvest()
						return err
					}
				}
				if hasFastHavingCount {
					cnt := tbl.scalars[gi*stride+fastHavingWordOff]
					var pass bool
					switch fastHavingOp {
					case OpGt:
						pass = cnt > fastHavingVal
					case OpGte:
						pass = cnt >= fastHavingVal
					case OpLt:
						pass = cnt < fastHavingVal
					case OpLte:
						pass = cnt <= fastHavingVal
					case OpEq:
						pass = cnt == fastHavingVal
					case OpNeq:
						pass = cnt != fastHavingVal
					}
					if !pass {
						continue
					}
				}
				tbl.fillTupleBorrowed(gi, &layout, cp.opts.NullSemantics, cp.opts.ExactIntSumString, tupScratch)
				if cp.havingExpr != nil && !hasFastHavingCount {
					ok, err := cp.havingExpr.EvalBool(tupScratch, RowMeta{}, &rowArena, cp.opts.NullSemantics)
					if err != nil {
						rollbackSerialHarvest()
						return err
					}
					rowArena.Reset()
					if !ok {
						continue
					}
				}
				if useTopK {
					for oi, ob := range cp.orderBy {
						v, err := ob.expr.Eval(tupScratch, RowMeta{}, &rowArena, cp.opts.NullSemantics)
						if err != nil {
							rollbackSerialHarvest()
							return err
						}
						keyScratch[oi] = v
					}
					seqCounter++
					if len(heapItems) < keep {
						ownedKeys := cloneTupleOwned(keyScratch)
						ownedTup := cloneTupleOwned(tupScratch)
						rowArena.Reset()
						entryBytes := tupleOwnedApproxBytes(ownedKeys) + tupleOwnedApproxBytes(ownedTup)
						if !tryReserveAtomicMem(&curMem, &peakMem, entryBytes, maxMem) {
							rollbackSerialHarvest()
							return ErrMemoryLimitExceeded
						}
						heapItems = append(heapItems, dictEvalTopKItem{
							seq:   seqCounter,
							keys:  ownedKeys,
							tuple: ownedTup,
						})
						heapMem += entryBytes
						siftUp(len(heapItems) - 1)
					} else if cp.compareTopKGroup(keyScratch, seqCounter, heapItems[0].keys, heapItems[0].seq) < 0 {
						oldBytes := tupleOwnedApproxBytes(heapItems[0].keys) + tupleOwnedApproxBytes(heapItems[0].tuple)
						ownedKeys := cloneTupleOwned(keyScratch)
						ownedTup := cloneTupleOwned(tupScratch)
						rowArena.Reset()
						newBytes := tupleOwnedApproxBytes(ownedKeys) + tupleOwnedApproxBytes(ownedTup)
						delta := newBytes - oldBytes
						if delta > 0 {
							if !tryReserveAtomicMem(&curMem, &peakMem, delta, maxMem) {
								rollbackSerialHarvest()
								return ErrMemoryLimitExceeded
							}
						} else if delta < 0 {
							curMem.Add(delta)
						}
						heapMem += delta
						heapItems[0] = dictEvalTopKItem{
							seq:   seqCounter,
							keys:  ownedKeys,
							tuple: ownedTup,
						}
						siftDown(0)
					} else {
						rowArena.Reset()
					}
					continue
				}
				ownedTup := cloneTupleOwned(tupScratch)
				if maxMem > 0 {
					entryBytes := tupleOwnedApproxBytes(ownedTup)
					if !tryReserveAtomicMem(&curMem, &peakMem, entryBytes, maxMem) {
						rollbackSerialHarvest()
						return ErrMemoryLimitExceeded
					}
					outTuplesMem += entryBytes
				}
				outTuples = append(outTuples, ownedTup)
			}
			totalGroups.Add(int64(nGroups))
			return nil
		}

		var processSpilledPartitionRecursive func(store *dictEvalSpillStore, partIdx int, depth int) error
		processSpilledPartitionRecursive = func(store *dictEvalSpillStore, partIdx int, depth int) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if !store.HasSpilled(partIdx) || store.PartitionRecCount(partIdx) == 0 {
				return nil
			}
			partRecs := store.PartitionRecCount(partIdx)

			tbl := newDictEvalPhase2Table(64, stride, numStr)
			initBytes := tbl.approxBytes()
			releaseLocalTbl := func() {
				if tbl != nil {
					if tbl.accounted > 0 {
						curMem.Add(-tbl.accounted)
						tbl.accounted = 0
					}
					releaseDictEvalPhase2Table(tbl)
					tbl = nil
				}
			}
			var buildErr error
			partTblMaxMem := tblMaxMem
			if useTopK && maxMem > 0 {
				remSlots := keep - len(heapItems)
				perItem := int64(1+layout.numAggs+len(cp.orderBy))*valueElemSize + int64(1+numStr)*128
				remReserve := max(int64(remSlots)*perItem, 2048)
				if remReserve > maxMem/2 {
					remReserve = maxMem / 2
				}
				if dyn := maxMem - remReserve; dyn > partTblMaxMem {
					partTblMaxMem = dyn
				}
			}
			if !tryReserveAtomicMem(&curMem, &peakMem, initBytes, partTblMaxMem) {
				releaseDictEvalPhase2Table(tbl)
				tbl = nil
				buildErr = ErrMemoryLimitExceeded
			} else {
				tbl.accounted = initBytes
				tbl.dictRefs = dictRefs
				var countPtr *int64
				var localDictRefReads int64
				if hooks := dictEvalSpillHooks.Load(); hooks != nil && hooks.onComplete != nil {
					countPtr = &localDictRefReads
				}
				buildErr = store.ForEachChunk(ctx, partIdx, &readScratch, func(chunk []byte, recs int) error {
					return tbl.consumeChunkCopiedInternal(chunk, recs, &layout, partTblMaxMem, &curMem, &peakMem, countPtr)
				})
				if localDictRefReads > 0 {
					spilledDictRefReads.Add(localDictRefReads)
				}
			}

			if buildErr == nil {
				hErr := harvestTableSerial(tbl)
				releaseLocalTbl()
				if hErr == nil {
					store.ReleasePartition(partIdx)
					return nil
				}
				buildErr = hErr
			} else {
				releaseLocalTbl()
			}
			if !errors.Is(buildErr, ErrMemoryLimitExceeded) {
				return buildErr
			}
			if depth >= dictEvalMaxRecursiveDepth || partRecs <= 1 {
				return ErrMemoryLimitExceeded
			}

			// Recursively re-hash partition partIdx into subParts child spill files
			// using SplitMix64 on the stored 64-bit key hash (zero key re-hashing).
			subParts := dictEvalSubSplitParts
			if maxMem > 0 && maxMem < 64<<10 {
				subParts = dictEvalSubSplitTightParts
			}
			subShift := uint(64 - bits.TrailingZeros(uint(subParts)))
			subStore := newDictEvalSpillStore(subParts, maxMem, &curMem, &peakMem, store.Dir())
			defer subStore.Close()

			// Opportunistically stage records in tiny per-subPart buffers when RAM
			// permits so we coalesce frames instead of writing 1 frame per record.
			subBufCap := 0
			var subStageReserved int64
			if maxMem == 0 {
				subBufCap = 4096
			} else {
				readReserve := store.parts[partIdx].maxChunkBytes + int64(store.readerBufSize)
				avail := maxMem - curMem.Load() - readReserve
				if avail >= int64(subParts)*512 {
					cand := int(min(avail/int64(subParts*4), 4096))
					if cand >= 256 && tryReserveAtomicMem(&curMem, &peakMem, int64(subParts)*int64(cand), maxMem) {
						subBufCap = cand
						subStageReserved = int64(subParts) * int64(cand)
					}
				}
			}
			var subBufs [][]byte
			var subRecs []int
			if subBufCap > 0 {
				subBufs = make([][]byte, subParts)
				subRecs = make([]int, subParts)
				for sp := 0; sp < subParts; sp++ {
					subBufs[sp] = make([]byte, 0, subBufCap)
				}
			}
			releaseSubStage := func() {
				if subStageReserved > 0 {
					curMem.Add(-subStageReserved)
					subStageReserved = 0
				}
				subBufs = nil
				subRecs = nil
			}
			defer releaseSubStage()

			var (
				firstHash   uint64
				haveHash    bool
				allSameHash = true
			)
			splitErr := store.ForEachChunk(ctx, partIdx, &readScratch, func(chunk []byte, recs int) error {
				pos := 0
				for i := 0; i < recs; i++ {
					if i&1023 == 0 {
						if err := ctx.Err(); err != nil {
							return err
						}
					}
					recSize, rErr := dictEvalRecordByteSize(chunk[pos:], stride, numStr)
					if rErr != nil {
						return rErr
					}
					rec := chunk[pos : pos+recSize]
					h := binary.LittleEndian.Uint64(rec[0:8])
					if !haveHash {
						firstHash = h
						haveHash = true
					} else if h != firstHash {
						allSameHash = false
					}
					sp := int(mixDictEvalHash(h, depth+1) >> subShift)
					if subBufCap > 0 && recSize <= subBufCap {
						if len(subBufs[sp])+recSize > subBufCap {
							if err := subStore.AppendChunk(sp, subBufs[sp], subRecs[sp]); err != nil {
								return err
							}
							subBufs[sp] = subBufs[sp][:0]
							subRecs[sp] = 0
						}
						subBufs[sp] = append(subBufs[sp], rec...)
						subRecs[sp]++
					} else {
						if subBufCap > 0 && subRecs[sp] > 0 {
							if err := subStore.AppendChunk(sp, subBufs[sp], subRecs[sp]); err != nil {
								return err
							}
							subBufs[sp] = subBufs[sp][:0]
							subRecs[sp] = 0
						}
						if err := subStore.AppendChunk(sp, rec, 1); err != nil {
							return err
						}
					}
					pos += recSize
				}
				return nil
			})
			if splitErr == nil && subBufCap > 0 {
				for sp := 0; sp < subParts; sp++ {
					if subRecs[sp] > 0 {
						if err := subStore.AppendChunk(sp, subBufs[sp], subRecs[sp]); err != nil {
							splitErr = err
							break
						}
					}
				}
			}
			releaseSubStage()
			if splitErr != nil {
				return splitErr
			}
			if err := subStore.SealForRead(); err != nil {
				return err
			}
			// Reclaim parent partition's spill file before recursing into children.
			store.ReleasePartition(partIdx)

			nonEmptySub := 0
			var maxSubRecs int64
			for sp := 0; sp < subParts; sp++ {
				if rc := subStore.PartitionRecCount(sp); rc > 0 {
					nonEmptySub++
					if rc > maxSubRecs {
						maxSubRecs = rc
					}
				}
			}
			// Fail closed immediately only when every record shares the exact
			// same 64-bit group hash (so further hash-mixing depths cannot split
			// them). Distinct hashes that collided in one sub-bucket at this
			// depth are allowed to retry up to dictEvalMaxRecursiveDepth.
			if nonEmptySub <= 1 && maxSubRecs >= partRecs && allSameHash {
				return ErrMemoryLimitExceeded
			}
			recursiveSplits.Add(1)

			for sp := 0; sp < subParts; sp++ {
				if subStore.PartitionRecCount(sp) == 0 {
					continue
				}
				if err := processSpilledPartitionRecursive(subStore, sp, depth+1); err != nil {
					return err
				}
			}
			return nil
		}

		for _, p := range deferredParts {
			if err := processSpilledPartitionRecursive(spillStore, p, 0); err != nil {
				return nil, true, err
			}
		}
		if useTopK {
			serialResults = make([][]Value, len(heapItems))
			for i := range heapItems {
				serialResults[i] = heapItems[i].tuple
			}
		} else {
			serialResults = outTuples
		}
	}

	totalOut := len(serialResults)
	for pw := range workerResults {
		totalOut += len(workerResults[pw])
	}
	if nullCount > 0 {
		totalOut++
	}
	combined := make([][]Value, 0, totalOut)
	for pw := range workerResults {
		combined = append(combined, workerResults[pw]...)
	}
	combined = append(combined, serialResults...)

	if nullCount > 0 {
		totalGroups.Add(1)
		nullTup := make([]Value, 1+layout.numAggs)
		nullTup[0] = NullValue()
		for _, s := range layout.scalars {
			if s.isStar {
				nullTup[1+s.aggIdx] = Int64Value(nullCount)
			} else {
				var zeroWords [3]int64
				nullTup[1+s.aggIdx] = finalizeDictEvalScalar(zeroWords[:], dictEvalScalarSpec{
					aggIdx:  s.aggIdx,
					op:      s.op,
					wordOff: 0,
				}, cp.opts.NullSemantics, cp.opts.ExactIntSumString)
			}
		}
		for _, se := range layout.strExts {
			nullTup[1+se.aggIdx] = NullValue()
		}
		for _, ai := range layout.sameKeyStrAggIdxs {
			nullTup[1+ai] = NullValue()
		}
		combined = append(combined, nullTup)
	}

	dictEvalPartExecHits.Add(1)
	dictEvalPartLastNumParts.Store(int64(numParts))
	dictEvalPartLastInitWorkers.Store(initWorkers)
	stats.RowsExamined = scanCount.Load()
	stats.PrimaryDocsRead = 0
	stats.FullDocsMaterialized = 0
	recordColumnarScanStats(stats, scanStats)
	notifyColumnarPreFilterStatsHook(scanStats)
	stats.GroupsCreated = totalGroups.Load()
	stats.MemoryBytesUsed = peakMem.Load()
	notifySpillTelemetry()
	if len(combined) == 0 {
		return nil, true, nil
	}
	rows, err := cp.finalizeGroupedTuples(ctx, combined, stats)
	return rows, true, err
}

var emptyNonNilBytes = []byte{}

// dictEvalPartWantPopulateDictHashes reports whether scan-wide DictHashes
// should be populated for tryExecColumnarDictEvalPartitioned.
// ColumnarBatchScanOptions.PopulateDictHashes hashes every decoded dict column
// (including non-key LIKE/NOT LIKE filter columns such as URL/Title), so we
// disable it when keys are transformed (REGEXP_REPLACE / LOWER / UPPER /
// SUBSTRING), when any dict substring filter (LIKE / NOT LIKE) is present, or
// when any dict predicate targets a non-key column. Surviving key codes are
// hashed on demand via xxh3.Hash.
func dictEvalPartWantPopulateDictHashes(isTransformedKey bool, keySlot int, fastFilter []columnarFastPred) bool {
	if isTransformedKey {
		return false
	}
	for i := range fastFilter {
		k := fastFilter[i].kind
		if k == colPredDictLike || k == colPredDictMultiLike || (isDictPredKind(k) && fastFilter[i].slotIdx != keySlot) {
			return false
		}
	}
	return true
}

func countDictKeyPartCodes[C ~int64 | ~uint32](
	codes []C,
	keyCol *collections.ProjectedColumnSlice,
	batchRows int,
	vis []bool,
	filtered bool,
	matched []int,
	keyFilterLUT []uint8,
	useSparse bool,
	codeCounts []int64,
	activeCodes []uint32,
) ([]uint32, int64) {
	uDict := uint64(len(codeCounts))
	keyNullable := keyCol.Valid != nil || keyCol.Missing != nil
	var nullRows int64
	if filtered {
		if useSparse {
			if !keyNullable {
				for _, r := range matched {
					if c := codes[r]; uint64(c) < uDict {
						if codeCounts[c] == 0 {
							activeCodes = append(activeCodes, uint32(c))
						}
						codeCounts[c]++
					} else {
						nullRows++
					}
				}
			} else {
				for _, r := range matched {
					if columnarRowIsNullOrMissing(keyCol, r) {
						nullRows++
						continue
					}
					if c := codes[r]; uint64(c) < uDict {
						if codeCounts[c] == 0 {
							activeCodes = append(activeCodes, uint32(c))
						}
						codeCounts[c]++
					} else {
						nullRows++
					}
				}
			}
		} else if !keyNullable {
			for _, r := range matched {
				if c := codes[r]; uint64(c) < uDict {
					codeCounts[c]++
				} else {
					nullRows++
				}
			}
		} else {
			for _, r := range matched {
				if columnarRowIsNullOrMissing(keyCol, r) {
					nullRows++
					continue
				}
				if c := codes[r]; uint64(c) < uDict {
					codeCounts[c]++
				} else {
					nullRows++
				}
			}
		}
	} else if keyFilterLUT != nil {
		if useSparse && !keyNullable && vis == nil {
			for _, c := range codes {
				if uint64(c) < uDict {
					if codeCounts[c] == 0 {
						activeCodes = append(activeCodes, uint32(c))
					}
					codeCounts[c]++
				}
			}
		} else if !keyNullable && vis == nil {
			n := len(codes)
			i := 0
			for ; i+3 < n; i += 4 {
				c0 := uint64(codes[i])
				c1 := uint64(codes[i+1])
				c2 := uint64(codes[i+2])
				c3 := uint64(codes[i+3])
				if c0 == c1 && c0 == c2 && c0 == c3 {
					if c0 < uDict {
						codeCounts[c0] += 4
					}
					continue
				}
				if c0 < uDict {
					codeCounts[c0]++
				}
				if c1 < uDict {
					codeCounts[c1]++
				}
				if c2 < uDict {
					codeCounts[c2]++
				}
				if c3 < uDict {
					codeCounts[c3]++
				}
			}
			for ; i < n; i++ {
				if c := uint64(codes[i]); c < uDict {
					codeCounts[c]++
				}
			}
		} else if !keyNullable {
			for r := 0; r < batchRows; r++ {
				if !vis[r] {
					continue
				}
				if c := codes[r]; uint64(c) < uDict {
					if useSparse && codeCounts[c] == 0 {
						activeCodes = append(activeCodes, uint32(c))
					}
					codeCounts[c]++
				}
			}
		} else {
			for r := 0; r < batchRows; r++ {
				if (vis != nil && !vis[r]) || columnarRowIsNullOrMissing(keyCol, r) {
					continue
				}
				if c := codes[r]; uint64(c) < uDict {
					if useSparse && codeCounts[c] == 0 {
						activeCodes = append(activeCodes, uint32(c))
					}
					codeCounts[c]++
				}
			}
		}
	} else {
		if useSparse && !keyNullable && vis == nil {
			for _, c := range codes {
				if uint64(c) < uDict {
					if codeCounts[c] == 0 {
						activeCodes = append(activeCodes, uint32(c))
					}
					codeCounts[c]++
				} else {
					nullRows++
				}
			}
		} else if !keyNullable && vis == nil {
			n := len(codes)
			i := 0
			for ; i+3 < n; i += 4 {
				c0 := uint64(codes[i])
				c1 := uint64(codes[i+1])
				c2 := uint64(codes[i+2])
				c3 := uint64(codes[i+3])
				if c0 == c1 && c0 == c2 && c0 == c3 {
					if c0 < uDict {
						codeCounts[c0] += 4
					} else {
						nullRows += 4
					}
					continue
				}
				if c0 < uDict {
					codeCounts[c0]++
				} else {
					nullRows++
				}
				if c1 < uDict {
					codeCounts[c1]++
				} else {
					nullRows++
				}
				if c2 < uDict {
					codeCounts[c2]++
				} else {
					nullRows++
				}
				if c3 < uDict {
					codeCounts[c3]++
				} else {
					nullRows++
				}
			}
			for ; i < n; i++ {
				if c := uint64(codes[i]); c < uDict {
					codeCounts[c]++
				} else {
					nullRows++
				}
			}
		} else {
			for r := 0; r < batchRows; r++ {
				if vis != nil && !vis[r] {
					continue
				}
				if keyNullable && columnarRowIsNullOrMissing(keyCol, r) {
					nullRows++
					continue
				}
				if c := codes[r]; uint64(c) < uDict {
					if useSparse && codeCounts[c] == 0 {
						activeCodes = append(activeCodes, uint32(c))
					}
					codeCounts[c]++
				} else {
					nullRows++
				}
			}
		}
	}
	return activeCodes, nullRows
}
