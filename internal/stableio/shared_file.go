package stableio

import (
	"os"
	"sync/atomic"
)

// SharedReadFile wraps an already-open read-only *os.File with atomic
// reference counting so multiple independent owners can share a single OS file
// descriptor without premature close or double-close.
//
// Callers must only perform position-independent read/metadata/sync operations
// (ReadAt, Stat, Sync, Mmap) on File() and must never call File().Close()
// directly; call Release() instead.
type SharedReadFile struct {
	file   *os.File
	refs   atomic.Int64
	onZero func(*SharedReadFile)
}

// NewSharedReadFile wraps file with an initial reference count of 1.
// onZero, if non-nil, is invoked once when the reference count reaches 0,
// immediately before file.Close().
func NewSharedReadFile(file *os.File, onZero func(*SharedReadFile)) *SharedReadFile {
	if file == nil {
		return nil
	}
	s := &SharedReadFile{
		file:   file,
		onZero: onZero,
	}
	s.refs.Store(1)
	return s
}

// File returns the underlying *os.File. Valid while the caller holds a live
// reference.
func (s *SharedReadFile) File() *os.File {
	if s == nil {
		return nil
	}
	return s.file
}

// Refs returns the current reference count. Intended for diagnostics and tests.
func (s *SharedReadFile) Refs() int64 {
	if s == nil {
		return 0
	}
	return s.refs.Load()
}

// Retain increments the reference count if the handle is still live (refs > 0).
// Returns false once the last reference has been released.
func (s *SharedReadFile) Retain() bool {
	if s == nil {
		return false
	}
	for {
		cur := s.refs.Load()
		if cur <= 0 {
			return false
		}
		if s.refs.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

// Release decrements the reference count and closes the underlying *os.File
// once the final reference drops to 0.
func (s *SharedReadFile) Release() error {
	if s == nil {
		return nil
	}
	rem := s.refs.Add(-1)
	if rem < 0 {
		panic("stableio: unbalanced SharedReadFile release")
	}
	if rem > 0 {
		return nil
	}
	if s.onZero != nil {
		s.onZero(s)
	}
	return s.file.Close()
}
