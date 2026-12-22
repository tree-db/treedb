//go:build !wasm

package valuelog

import (
	"bufio"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"time"
	"unsafe"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/tree-db/compress/zstd"
	"treedb.dev/internal/crypto"
	"treedb.dev/internal/retainedalloc"
)

type worldClock struct {
	w *dst.World
}

func (c worldClock) Now() time.Time {
	if c.w != nil {
		return c.w.Now()
	}
	return time.Now()
}

func (w *Writer) hasFile() bool {
	return w.f != nil || w.simFile != nil
}

func (w *Writer) dstWorld() *dst.World {
	if w == nil || w.world == nil {
		return nil
	}
	dw, _ := w.world.(*dst.World)
	return dw
}

func (w *Writer) now() time.Time {
	if dw := w.dstWorld(); dw != nil {
		return dw.Now()
	}
	return time.Now()
}

func (r *Reader) fileName() string {
	if r == nil {
		return ""
	}
	if r.f != nil {
		return r.f.Name()
	}
	if r.simFile != nil {
		return r.simFile.Name()
	}
	return ""
}

func openLogFileWithWorld(world *dst.World, path string) (dst.File, bool, error) {
	fsys := dst.Or(world).FS()
	const flags = os.O_RDWR | os.O_APPEND
	created, err := fsys.OpenFile(path, flags|os.O_CREATE|os.O_EXCL, 0o600)
	if err == nil {
		return created, true, nil
	}
	if !errors.Is(err, os.ErrExist) {
		return nil, false, err
	}
	f, err := fsys.OpenFile(path, flags|os.O_CREATE, 0o600)
	return f, false, err
}

func syncDirWithWorldAny(world any, path string) error {
	dw, _ := world.(*dst.World)
	return syncDirWithWorld(dw, path)
}

func syncDirWithWorld(world *dst.World, path string) (err error) {
	if world == nil {
		return syncDirFn(path)
	}
	if runtime.GOOS == "windows" || path == "" {
		return nil
	}
	dir := filepath.Dir(path)
	if dir == "" || dir == "." {
		return nil
	}
	f, err := world.FS().OpenFile(dir, os.O_RDONLY, 0)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := f.Close(); err == nil {
			err = closeErr
		}
	}()
	return f.Sync()
}

func (w *Writer) rotateWithWorld(path string, fileID uint32, syncCurrent bool) error {
	dw := w.dstWorld()
	if dw == nil {
		return errors.New("valuelog: world-backed writer missing world")
	}
	if syncCurrent {
		if err := w.syncFile(); err != nil {
			return err
		}
		w.writebackBytes = w.writtenFileBytes
	}
	nextFile, created, err := openLogFileWithWorld(dw, path)
	if err != nil {
		return err
	}
	if created {
		if err := w.syncDirectory(path); err != nil {
			_ = nextFile.Close()
			return err
		}
	}
	info, err := nextFile.Stat()
	if err != nil {
		_ = nextFile.Close()
		return err
	}
	oldFile := w.simFile
	w.simFile = nextFile
	w.exclusivelyCreated = created
	w.fileID = fileID
	w.size = info.Size()
	w.writtenFileBytes = w.size
	w.writebackBytes = w.size
	w.appendBuf = w.appendBuf[:0]
	if oldFile != nil {
		if err := oldFile.Close(); err != nil {
			return rotationInstalledError{err: err}
		}
	}
	return nil
}

// NewWriterWithWorld opens or creates a value-log segment writer backed by
// world's filesystem (or the production os filesystem when world is nil).
// Passing a nil world preserves exact NewWriter behavior.
func NewWriterWithWorld(world *dst.World, path string, fileID uint32) (*Writer, error) {
	return newWriterWithWorld(world, path, fileID, true)
}

func newWriterWithWorld(world *dst.World, path string, fileID uint32, syncDirectory bool) (result *Writer, resultErr error) {
	if world == nil {
		return newFileWriter(path, fileID, syncDirectory, func(file *os.File) error { return file.Sync() }, nil)
	}
	const prefixCapacity = FrameHeaderSize + (MaxFrameK * 8) + ((MaxFrameK + 1) * 4)
	charge := retainedalloc.AllocationCharge(uint64(unsafe.Sizeof(Writer{}))) + retainedalloc.AllocationCharge(uint64(prefixCapacity))
	w := &Writer{
		world:          world,
		metadataCharge: charge,
		clock:          worldClock{w: world},
	}
	w.cleanupFailure.writer = w
	defer func() {
		if resultErr != nil {
			if cleanupErr := w.Close(); cleanupErr != nil {
				w.cleanupFailure.LinkPriorCleanupError(resultErr)
				resultErr = cleanupErr
			}
		}
	}()
	f, created, err := openLogFileWithWorld(world, path)
	w.simFile = f
	w.exclusivelyCreated = created && err == nil
	if err != nil {
		return nil, err
	}
	if created && syncDirectory {
		if err := w.syncDirectory(path); err != nil {
			return nil, err
		}
	}
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	w.size = info.Size()
	w.writtenFileBytes = w.size
	w.writebackBytes = w.size
	w.fileID = fileID
	w.appendMax = defaultBufferSize
	w.rawWritevMinAvgBytes = defaultRawWritevMinAvgBytes
	w.rawWritevMinBatchRecs = defaultRawWritevMinBatchRecords
	w.prefixBuf = make([]byte, 0, prefixCapacity)
	w.dictFrameEncodeLevel = zstd.SpeedFastest
	w.blockCodec = BlockCodecSnappy
	w.blockZSTDLevel = zstd.SpeedFastest
	w.keepSafetyMargin = DefaultKeepSafetyMargin
	return w, nil
}

// NewReaderWithWorld opens a value-log segment reader backed by world's
// filesystem (or the production os filesystem when world is nil).
func NewReaderWithWorld(world *dst.World, path string, fileID uint32) (*Reader, error) {
	return NewReaderWithWorldAndBufferSize(world, path, fileID, defaultBufferSize)
}

// NewReaderWithWorldAndBufferSize opens a value-log segment reader with an
// explicit bufio buffer size backed by world's filesystem (or the production os
// filesystem when world is nil).
func NewReaderWithWorldAndBufferSize(world *dst.World, path string, fileID uint32, bufferSize int) (*Reader, error) {
	if world == nil {
		return NewReaderWithBufferSize(path, fileID, bufferSize)
	}
	if bufferSize <= 0 {
		bufferSize = defaultBufferSize
	}
	f, err := world.FS().OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		return nil, err
	}
	return &Reader{
		simFile:      f,
		closeFn:      f.Close,
		r:            bufio.NewReaderSize(f, bufferSize),
		fileID:       fileID,
		verifies:     true,
		decodeValues: true,
	}, nil
}

// ScanSegmentCompressionIDsWithWorld scans a value-log segment using world's
// filesystem (or the production os filesystem when world is nil).
func ScanSegmentCompressionIDsWithWorld(world *dst.World, path string, fileID uint32, scanTemplates bool, dictLookup DictLookup, fc *crypto.FrameCipher) (SegmentCompressionIDs, error) {
	if world == nil {
		return ScanSegmentCompressionIDsWithCipher(path, fileID, scanTemplates, dictLookup, fc)
	}
	var res SegmentCompressionIDs
	if path == "" {
		return res, errors.New("valuelog: empty segment path")
	}
	f, err := world.FS().OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		return res, err
	}
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil {
		return res, err
	}
	if info.Size() == 0 {
		return res, nil
	}
	if !scanTemplates {
		return scanSegmentDictIDs(f)
	}
	return scanSegmentDictAndTemplateIDs(f, fileID, dictLookup, fc)
}
