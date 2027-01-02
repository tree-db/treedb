// Package queryspill provides a bounded-FD, memory-budgeted, hash-partitioned
// disk spill store shared by query/ and sql/ operators.
//
// Each spilled chunk is framed on disk as:
//
//	[uint32 LE byteLen][uint32 LE recCount][payload...]
//
// Simultaneously open spill writers are capped at maxOpenWriters with LRU
// flush/close eviction and O_APPEND reopen. Writer buffers and reader scratch
// allocations are atomically accounted in curMem/peakMem against maxMem.
package queryspill

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
)

const (
	// DefaultIOBufBytes is the default per-writer/reader bufio buffer size.
	DefaultIOBufBytes = 64 << 10
	// LargeBudgetThresholdBytes enables adaptive sequential I/O buffer sizing
	// (up to MaxAdaptiveIOBufBytes) for large production query budgets so
	// burst-depleted EBS/gp2 volumes see coalesced sequential syscalls.
	LargeBudgetThresholdBytes = 128 << 20
	// MaxAdaptiveIOBufBytes caps adaptive per-writer/reader buffer sizes.
	MaxAdaptiveIOBufBytes = 1 << 20
	// DefaultMaxOpenWriters is the default cap on simultaneously open spill writers.
	DefaultMaxOpenWriters = 64
)

// ErrMemoryLimitExceeded is the default error returned when a spill operation
// exceeds the configured memory budget or chunk framing bounds.
var ErrMemoryLimitExceeded = errors.New("queryspill: memory limit exceeded")

// Option configures optional Store behavior.
type Option func(*Store)

// WithErrMemoryLimit overrides the error returned on memory-limit or chunk-size overflow.
func WithErrMemoryLimit(err error) Option {
	return func(s *Store) {
		if err != nil {
			s.errMemoryLimit = err
		}
	}
}

// WithOnSpillDir registers a callback invoked once when the spill temp directory is created.
// The callback runs while holding the store's directory lock and must not call Dir, Close,
// or AppendChunk on the same Store.
func WithOnSpillDir(fn func(dir string)) Option {
	return func(s *Store) {
		s.onSpillDir = fn
	}
}

// WithTempDirPrefix overrides the os.MkdirTemp prefix used when parentDir is empty.
func WithTempDirPrefix(prefix string) Option {
	return func(s *Store) {
		if prefix != "" {
			s.tempDirPrefix = prefix
		}
	}
}

func updateAtomicPeakInt64(peak *atomic.Int64, v int64) {
	for {
		cur := peak.Load()
		if v <= cur {
			return
		}
		if peak.CompareAndSwap(cur, v) {
			return
		}
	}
}

// TryReserveAtomicMem atomically adds delta to curMem iff maxMem <= 0 or
// curMem+delta <= maxMem, updating peakMem on success. Because it uses CAS when
// maxMem > 0, curMem never transiently exceeds maxMem and sibling workers never
// observe spurious budget overshoots or poison peakMem.
func TryReserveAtomicMem(curMem, peakMem *atomic.Int64, delta, maxMem int64) bool {
	if delta <= 0 {
		return true
	}
	if curMem == nil {
		return true
	}
	if maxMem <= 0 {
		nv := curMem.Add(delta)
		if peakMem != nil {
			updateAtomicPeakInt64(peakMem, nv)
		}
		return true
	}
	for {
		cur := curMem.Load()
		if cur >= 0 {
			if cur > maxMem || delta > maxMem-cur {
				return false
			}
		} else if cur+delta > maxMem {
			return false
		}
		nv := cur + delta
		if curMem.CompareAndSwap(cur, nv) {
			if peakMem != nil {
				updateAtomicPeakInt64(peakMem, nv)
			}
			return true
		}
	}
}

type spillPart struct {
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

// Store manages external hash-partitioned disk spill files with bounded open
// writer file descriptors and strict atomic memory-budget accounting.
type Store struct {
	numParts        int
	maxOpenWriters  int
	parts           []spillPart
	parentDir       string
	tempDirPrefix   string
	errMemoryLimit  error
	onSpillDir      func(dir string)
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

// New creates a Store using DefaultMaxOpenWriters.
func New(numParts int, maxMem int64, curMem, peakMem *atomic.Int64, parentDir string, opts ...Option) *Store {
	return NewWithMaxOpen(numParts, DefaultMaxOpenWriters, maxMem, curMem, peakMem, parentDir, opts...)
}

// NewWithMaxOpen creates a Store capping simultaneously open spill writers at maxOpenWriters.
func NewWithMaxOpen(numParts, maxOpenWriters int, maxMem int64, curMem, peakMem *atomic.Int64, parentDir string, opts ...Option) *Store {
	if numParts < 1 {
		numParts = 1
	}
	if maxOpenWriters < 1 {
		maxOpenWriters = 1
	}
	if maxOpenWriters > numParts {
		maxOpenWriters = numParts
	}
	writerBuf := DefaultIOBufBytes
	readerBuf := DefaultIOBufBytes
	if maxMem >= LargeBudgetThresholdBytes {
		perPartWriter := maxMem / (int64(maxOpenWriters) * 16)
		if perPartWriter > MaxAdaptiveIOBufBytes {
			perPartWriter = MaxAdaptiveIOBufBytes
		}
		perPartWriter &^= 4095
		if perPartWriter >= int64(DefaultIOBufBytes) {
			writerBuf = int(perPartWriter)
		} else {
			fallback := maxMem / (int64(maxOpenWriters) * 8)
			if fallback < int64(writerBuf) {
				writerBuf = int(fallback)
			}
			if writerBuf < 1024 {
				writerBuf = 0
			}
		}
		readerBuf = MaxAdaptiveIOBufBytes
	} else if maxMem > 0 {
		perPartWriter := maxMem / (int64(maxOpenWriters) * 8)
		if perPartWriter < int64(writerBuf) {
			writerBuf = int(perPartWriter)
		}
		if writerBuf < 1024 {
			writerBuf = 0
		}
		rCap := maxMem / 16
		if rCap < int64(readerBuf) {
			readerBuf = int(rCap)
		}
		if readerBuf < 1024 {
			readerBuf = 0
		}
	}
	if maxMem > 0 && curMem == nil {
		curMem = &atomic.Int64{}
		if peakMem == nil {
			peakMem = &atomic.Int64{}
		}
	}
	s := &Store{
		numParts:       numParts,
		maxOpenWriters: maxOpenWriters,
		parts:          make([]spillPart, numParts),
		parentDir:      parentDir,
		tempDirPrefix:  "treedb-queryspill-*",
		errMemoryLimit: ErrMemoryLimitExceeded,
		openQueue:      make([]int, 0, maxOpenWriters),
		writerBufSize:  writerBuf,
		readerBufSize:  readerBuf,
		curMem:         curMem,
		peakMem:        peakMem,
		maxMem:         maxMem,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	s.writerCond = sync.NewCond(&s.writerMu)
	return s
}

func (s *Store) SpilledBytes() int64 {
	if s == nil {
		return 0
	}
	return s.spilledBytes.Load()
}

func (s *Store) SpilledChunks() int64 {
	if s == nil {
		return 0
	}
	return s.spilledChunks.Load()
}

// WriterBufSize returns the configured per-writer bufio buffer size in bytes.
func (s *Store) WriterBufSize() int {
	if s == nil {
		return 0
	}
	return s.writerBufSize
}

// ReaderBufSize returns the configured per-reader bufio buffer size in bytes.
func (s *Store) ReaderBufSize() int {
	if s == nil {
		return 0
	}
	return s.readerBufSize
}

func (s *Store) OpenWriterCount() int {
	if s == nil {
		return 0
	}
	s.writerMu.Lock()
	n := s.openWriters
	s.writerMu.Unlock()
	return n
}

func (s *Store) PeakOpenWriterCount() int {
	if s == nil {
		return 0
	}
	s.writerMu.Lock()
	n := s.peakOpenWriters
	s.writerMu.Unlock()
	return n
}

func (s *Store) removeFromOpenQueueLocked(partIdx int) {
	for i, idx := range s.openQueue {
		if idx == partIdx {
			copy(s.openQueue[i:], s.openQueue[i+1:])
			s.openQueue = s.openQueue[:len(s.openQueue)-1]
			return
		}
	}
}

func (s *Store) touchOpenQueueLocked(partIdx int) {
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

func (s *Store) Dir() string {
	if s == nil {
		return ""
	}
	s.dirMu.Lock()
	d := s.dir
	s.dirMu.Unlock()
	return d
}

func (s *Store) ensureDir() (string, error) {
	if s.closed.Load() {
		return "", errors.New("queryspill: spill store closed")
	}
	s.dirMu.Lock()
	defer s.dirMu.Unlock()
	if s.closed.Load() {
		return "", errors.New("queryspill: spill store closed")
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
		dir, err = os.MkdirTemp("", s.tempDirPrefix)
	}
	if err != nil {
		return "", fmt.Errorf("queryspill: create spill dir: %w", err)
	}
	s.dir = dir
	if s.onSpillDir != nil {
		s.onSpillDir(dir)
	}
	return dir, nil
}

// AppendChunk appends one framed chunk ([uint32 byteLen][uint32 recCount][data])
// to partition partIdx.
func (s *Store) AppendChunk(partIdx int, data []byte, recs int) error {
	if s == nil {
		return errors.New("queryspill: nil spill store")
	}
	if partIdx < 0 || partIdx >= len(s.parts) {
		return fmt.Errorf("queryspill: partition index %d out of range [0, %d)", partIdx, len(s.parts))
	}
	if len(data) == 0 || recs <= 0 {
		return nil
	}
	if s.closed.Load() {
		return errors.New("queryspill: spill store closed")
	}
	if uint64(len(data)) > math.MaxUint32 || uint64(recs) > math.MaxUint32 {
		return s.errMemoryLimit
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
			return errors.New("queryspill: spill store closed")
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
				evictErr = fmt.Errorf("queryspill: flush evicted spill partition %d: %w", victimIdx, err)
			}
		}
		if vf != nil {
			if err := vf.Close(); err != nil && evictErr == nil {
				evictErr = fmt.Errorf("queryspill: close evicted spill partition %d: %w", victimIdx, err)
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

	var newlySpilled bool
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
				return fmt.Errorf("queryspill: create spill partition %d: %w", partIdx, cErr)
			}
			p.path = path
			p.file = f
			newlySpilled = true
		} else {
			f, oErr := os.OpenFile(p.path, os.O_WRONLY|os.O_APPEND, 0o600)
			if oErr != nil {
				s.writerMu.Lock()
				s.openWriters--
				p.busy = false
				s.writerCond.Broadcast()
				s.writerMu.Unlock()
				return fmt.Errorf("queryspill: reopen spill partition %d: %w", partIdx, oErr)
			}
			p.file = f
		}
	}
	if p.bw == nil && s.writerBufSize > 0 {
		if TryReserveAtomicMem(s.curMem, s.peakMem, int64(s.writerBufSize), s.maxMem) {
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

	s.writerMu.Lock()
	if newlySpilled {
		p.spilled = true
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
	if p.file != nil {
		s.touchOpenQueueLocked(partIdx)
	}
	p.busy = false
	s.writerCond.Broadcast()
	s.writerMu.Unlock()

	if wErr != nil {
		return fmt.Errorf("queryspill: write spill partition %d: %w", partIdx, wErr)
	}
	return nil
}

// DropWriterBuffers flushes and frees buffered spill writers without closing
// underlying files so workers can reclaim writer-buffer RAM under tight budgets.
func (s *Store) DropWriterBuffers() error {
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
			return fmt.Errorf("queryspill: flush spill partition %d: %w", i, err)
		}
	}
	s.writerMu.Unlock()
	return nil
}

// SealForRead flushes all writer buffers and closes all open writer file descriptors.
func (s *Store) SealForRead() error {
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
			return errors.New("queryspill: spill store closed")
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
			return fmt.Errorf("queryspill: flush spill partition %d: %w", i, flushErr)
		}
		if closeErr != nil {
			s.writerMu.Unlock()
			return fmt.Errorf("queryspill: close spill partition %d: %w", i, closeErr)
		}
	}
	s.writerMu.Unlock()
	return nil
}

func (s *Store) HasSpilled(partIdx int) bool {
	if s == nil || partIdx < 0 || partIdx >= len(s.parts) {
		return false
	}
	s.writerMu.Lock()
	spilled := s.parts[partIdx].spilled
	s.writerMu.Unlock()
	return spilled
}

func (s *Store) PartitionRecCount(partIdx int) int64 {
	if s == nil || partIdx < 0 || partIdx >= len(s.parts) {
		return 0
	}
	s.writerMu.Lock()
	recs := s.parts[partIdx].recs
	s.writerMu.Unlock()
	return recs
}

func (s *Store) PartitionDiskBytes(partIdx int) int64 {
	if s == nil || partIdx < 0 || partIdx >= len(s.parts) {
		return 0
	}
	s.writerMu.Lock()
	b := s.parts[partIdx].diskBytes
	s.writerMu.Unlock()
	return b
}

func (s *Store) PartitionMaxChunkBytes(partIdx int) int64 {
	if s == nil || partIdx < 0 || partIdx >= len(s.parts) {
		return 0
	}
	s.writerMu.Lock()
	b := s.parts[partIdx].maxChunkBytes
	s.writerMu.Unlock()
	return b
}

// ForEachChunk streams all chunks written to partition partIdx after SealForRead,
// accounting transient reader buffer and scratch slice memory against maxMem.
func (s *Store) ForEachChunk(
	ctx context.Context,
	partIdx int,
	scratch *[]byte,
	fn func(chunk []byte, recs int) error,
) error {
	if s == nil {
		return nil
	}
	if partIdx < 0 || partIdx >= len(s.parts) {
		return fmt.Errorf("queryspill: partition index %d out of range [0, %d)", partIdx, len(s.parts))
	}
	if fn == nil {
		return errors.New("queryspill: nil chunk callback")
	}
	if scratch == nil {
		var local []byte
		scratch = &local
	}
	s.writerMu.Lock()
	p := s.parts[partIdx]
	s.writerMu.Unlock()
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
			if TryReserveAtomicMem(s.curMem, s.peakMem, need, s.maxMem) {
				readerBufBytes = cand
				reserved = need
				acquired = true
				break
			}
		}
		if !acquired {
			return s.errMemoryLimit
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
		return fmt.Errorf("queryspill: open spill partition %d: %w", partIdx, err)
	}
	defer func() { _ = f.Close() }()

	var r io.Reader = f
	if readerBufBytes > 0 {
		r = bufio.NewReaderSize(f, readerBufBytes)
	}
	var (
		hdr         [8]byte
		readPayload int64
		readRecs    int64
	)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		_, err := io.ReadFull(r, hdr[:])
		if errors.Is(err, io.EOF) {
			if readPayload != p.diskBytes {
				return fmt.Errorf("queryspill: truncated spill partition %d: read %d bytes, want %d: %w", partIdx, readPayload, p.diskBytes, io.ErrUnexpectedEOF)
			}
			if readRecs != p.recs {
				return fmt.Errorf("queryspill: spill partition %d record count mismatch: read %d, want %d: %w", partIdx, readRecs, p.recs, io.ErrUnexpectedEOF)
			}
			return nil
		}
		if err != nil {
			return fmt.Errorf("queryspill: read spill header: %w", err)
		}
		rawLen := binary.LittleEndian.Uint32(hdr[0:4])
		rawRecs := binary.LittleEndian.Uint32(hdr[4:8])
		if uint64(rawLen) > uint64(math.MaxInt) || int64(rawLen) > maxFrame || p.diskBytes-readPayload < int64(rawLen) {
			return fmt.Errorf("queryspill: corrupt spill chunk length %d (max %d, rem %d)", rawLen, maxFrame, p.diskBytes-readPayload)
		}
		if rawLen == 0 {
			if rawRecs != 0 {
				return fmt.Errorf("queryspill: corrupt zero-length spill chunk with %d records", rawRecs)
			}
			continue
		}
		if int64(rawRecs) > p.recs-readRecs {
			return fmt.Errorf("queryspill: corrupt spill chunk record count %d (rem %d)", rawRecs, p.recs-readRecs)
		}
		n := int(rawLen)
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
			return fmt.Errorf("queryspill: read spill chunk body: %w", err)
		}
		readPayload += int64(n)
		readRecs += int64(rawRecs)
		if err := fn(buf, int(rawRecs)); err != nil {
			return err
		}
	}
}

// ReleasePartition closes any open writer for partIdx, releases its writer-buffer
// memory reservation, and removes its backing file from disk. The writer slot and
// partition busy flag remain held until Close and Remove finish so openWriters never
// exceeds maxOpenWriters and concurrent AppendChunk calls cannot race with unlink.
func (s *Store) ReleasePartition(partIdx int) {
	if s == nil || partIdx < 0 || partIdx >= len(s.parts) {
		return
	}
	p := &s.parts[partIdx]
	s.writerMu.Lock()
	for p.busy {
		s.writerCond.Wait()
	}
	p.busy = true
	freed := p.bufBytes
	p.bufBytes = 0
	p.bw = nil
	f := p.file
	p.file = nil
	if f != nil {
		s.removeFromOpenQueueLocked(partIdx)
	}
	path := p.path
	p.path = ""
	p.spilled = false
	p.recs = 0
	p.diskBytes = 0
	p.maxChunkBytes = 0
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
	s.writerMu.Lock()
	if f != nil {
		s.openWriters--
	}
	p.busy = false
	s.writerCond.Broadcast()
	s.writerMu.Unlock()
}

// Close closes all open writer file descriptors (Windows-safe close-before-remove),
// releases all writer-buffer reservations, and removes the temporary spill directory.
func (s *Store) Close() {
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
		p.recs = 0
		p.diskBytes = 0
		p.maxChunkBytes = 0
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
