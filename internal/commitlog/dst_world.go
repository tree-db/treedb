//go:build !wasm

package commitlog

import (
	"errors"
	"io"
	"os"
	"path"
	"path/filepath"
	"time"

	"github.com/prince776/go-dst-kit/dst"
)

// dstWorld aliases dst.World on non-wasm targets. On wasm (js/wasm and
// wasip1/wasm), go-dst-kit/dst does not compile because syscall.EWOULDBLOCK
// is undefined; see dst_world_wasm.go.
type dstWorld = dst.World

type dstFile = dst.File

func worldDir(w *dstWorld, p string) string {
	if w != nil && dst.Simulated(w) {
		return path.Dir(path.Clean(p))
	}
	return filepath.Dir(p)
}

func openWorldLogFile(w *dstWorld, p string, flags int) (dstFile, bool, error) {
	fsys := w.FS()
	created, err := fsys.OpenFile(p, flags|os.O_CREATE|os.O_EXCL, 0o600)
	if err == nil {
		return created, true, nil
	}
	if !errors.Is(err, os.ErrExist) {
		return nil, false, err
	}
	existing, err := fsys.OpenFile(p, flags, 0o600)
	if err != nil {
		return nil, false, err
	}
	return existing, false, nil
}

func openWriterWithWorld(path string, opts Options) (*Writer, error) {
	f, _, err := openWorldLogFile(opts.World, path, os.O_RDWR)
	if err != nil {
		return nil, err
	}
	w := &Writer{
		world:          opts.World,
		dstFile:        f,
		dirSyncPending: true,
	}
	w.fileSink = writerFileSink{owner: w, dstFile: f}
	// Always sync the parent directory on initial open, even when reopening an
	// existing entry, so a retry after a failed dir-sync never drops durability.
	if err := syncWorldDir(w, worldDir(w.world, path)); err != nil {
		_ = f.Close()
		return nil, err
	}
	w.dirSyncPending = false
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if err := rejectWorldFixedWALMagic(f); err != nil {
		_ = f.Close()
		return nil, err
	}
	if _, err := f.Seek(info.Size(), io.SeekStart); err != nil {
		_ = f.Close()
		return nil, err
	}
	commandBufLimit := 0
	if opts.DeferredCommandBufferSize > 0 {
		commandBufLimit = opts.DeferredCommandBufferSize
	}
	configuredBufSize := normalizeBufferSize(opts.BufferSize)
	w.bwConfiguredSize = configuredBufSize
	w.bw, w.bwPooledSize = acquireWriterBufio(&w.fileSink, initialStreamBufioSizeFor(configuredBufSize))
	w.commandBufLimit = commandBufLimit
	w.commandBufRetain = normalizeCommandBufferRetainSize(opts.DeferredCommandBufferRetainSize, commandBufLimit)
	w.size = info.Size()
	w.maxSegmentSize = normalizeMaxSegmentSize(opts.MaxSegmentSize)
	w.compress = opts.Compress
	w.cipher = opts.Cipher
	w.laneID = opts.LaneID
	w.segmentID = opts.SegmentID
	w.storeID = opts.StoreID
	return w, nil
}

func openReaderWithWorld(path string, opts Options) (*Reader, error) {
	f, err := dst.Open(opts.World.FS(), path)
	if err != nil {
		return nil, err
	}
	if err := rejectWorldFixedWALMagic(f); err != nil {
		_ = f.Close()
		return nil, err
	}
	r := &Reader{
		input:          f,
		dstFile:        f,
		ownsFile:       true,
		maxSegmentSize: normalizeMaxSegmentSize(opts.MaxSegmentSize),
		cipher:         opts.Cipher,
		laneID:         opts.LaneID,
		segmentID:      opts.SegmentID,
	}
	if err := r.initStoreID(); err != nil {
		_ = r.Close()
		return nil, err
	}
	return r, nil
}

func writeWorldFile(f dstFile, p []byte) (int, error) {
	return f.Write(p)
}

func syncWorldFile(w *Writer) error {
	start := time.Now()
	err := w.dstFile.Sync()
	w.fileSyncCalls.Add(1)
	if ns := time.Since(start).Nanoseconds(); ns > 0 {
		w.fileSyncNs.Add(uint64(ns))
	}
	if err != nil {
		w.fileSyncErrors.Add(1)
	}
	return err
}

func syncWorldDir(w *Writer, path string) error {
	start := time.Now()
	err := dst.SyncDir(w.world.FS(), path)
	w.directorySyncCalls.Add(1)
	if ns := time.Since(start).Nanoseconds(); ns > 0 {
		w.directorySyncNs.Add(uint64(ns))
	}
	if err != nil {
		w.directorySyncErrors.Add(1)
	}
	return err
}

func truncateWorldFile(f dstFile, size int64) error {
	return f.Truncate(size)
}

func closeWorldFile(f dstFile) error {
	return f.Close()
}

func worldFileName(f dstFile) string {
	return f.Name()
}

func rejectWorldFixedWALMagic(f dstFile) error {
	var prefix [8]byte
	n, err := f.ReadAt(prefix[:], 0)
	if err != nil && err != io.EOF {
		return err
	}
	if n == len(prefix) && (prefix == fixedWALMagic || prefix == fixedWALMagicV4) {
		return errors.New("commitlog: fixed-container WAL segments are unsupported on dst.World")
	}
	return nil
}

func rotateWorldWriter(w *Writer, path string, syncCurrent bool) (writerRotationOutcome, error) {
	if w.dstFile == nil {
		return writerRotationOutcome{}, errors.New("commitlog: writer closed")
	}
	if err := w.Flush(); err != nil {
		return writerRotationOutcome{}, err
	}
	if w.dirSyncPending && w.ActiveBytes() > 0 {
		if err := syncWorldDir(w, worldDir(w.world, w.dstFile.Name())); err != nil {
			return writerRotationOutcome{}, err
		}
		w.dirSyncPending = false
	}
	if syncCurrent {
		if err := syncWorldFile(w); err != nil {
			return writerRotationOutcome{}, err
		}
	}
	successor, created, err := openWorldLogFile(w.world, path, os.O_RDWR)
	if err != nil {
		return writerRotationOutcome{SuccessorMayBeVisible: !created}, err
	}
	// On synchronous rotation, always sync the successor parent directory even
	// when reopening an existing entry (handles retries after failed dir-sync).
	// On relaxed rotation (!syncCurrent), defer the directory sync to the next
	// Sync/durable rotation via dirSyncPending.
	dirSyncPending := !syncCurrent
	if syncCurrent {
		if err := syncWorldDir(w, worldDir(w.world, path)); err != nil {
			_ = successor.Close()
			return writerRotationOutcome{SuccessorMayBeVisible: true}, err
		}
	}
	info, err := successor.Stat()
	if err != nil {
		_ = successor.Close()
		return writerRotationOutcome{SuccessorMayBeVisible: true}, err
	}
	if err := rejectWorldFixedWALMagic(successor); err != nil {
		_ = successor.Close()
		return writerRotationOutcome{SuccessorMayBeVisible: true}, err
	}
	if _, err := successor.Seek(info.Size(), io.SeekStart); err != nil {
		_ = successor.Close()
		return writerRotationOutcome{SuccessorMayBeVisible: true}, err
	}
	old := w.dstFile
	w.dstFile = successor
	w.fileSink.dstFile = successor
	w.size = info.Size()
	w.writtenFileBytes = 0
	w.dirSyncPending = dirSyncPending
	w.cleanEmptySynced = info.Size() == 0
	w.streamStoreIDWritten = false
	w.streamWrittenBytes = 0
	w.segmentSeq++
	if w.bw != nil {
		w.bw.Reset(&w.fileSink)
	}
	closeErr := old.Close()
	return writerRotationOutcome{
		Installed:             true,
		SuccessorMayBeVisible: true,
	}, closeErr
}
