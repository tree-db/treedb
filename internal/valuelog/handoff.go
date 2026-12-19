package valuelog

import (
	"os"

	"treedb.dev/internal/rootpublication"
)

// HandoffToken identifies a flushed current file for the next exclusive open.
func (w *Writer) HandoffToken() string {
	if w == nil || w.PendingBytes() != 0 {
		return ""
	}
	return writerToken(w.f, w.fileID, w.Size())
}

// ResumeWriter never creates a file. An unverifiable hint is a cache miss.
func ResumeWriter(path string, id uint32, entry RIDWatermarkEntry, pins *rootpublication.IdentityPinRegistry) *Writer {
	if entry.WriterToken == "" || entry.RelPath != RIDWatermarkSegmentRelPath(path) {
		return nil
	}
	fi, err := os.Lstat(path)
	if err != nil || !fi.Mode().IsRegular() || fi.Size() != entry.Size || fi.ModTime().UnixNano() != entry.ModTimeUnixNano {
		return nil
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_APPEND, 0)
	if err != nil {
		return nil
	}
	defer func() {
		if f != nil {
			_ = f.Close()
		}
	}()
	info, err := f.Stat()
	if err != nil || !os.SameFile(fi, info) || writerToken(f, id, entry.Size) != entry.WriterToken {
		return nil
	}
	identity, err := rootpublication.StableIdentityFromFile(f)
	if err != nil || pins == nil {
		return nil
	}
	// Durable roots protect prefixes, including the bytes in the current writer.
	// Require the same admission as keeping all existing bytes. No truncate runs.
	guard, err := pins.BeginTruncateAt(identity, path, uint64(entry.Size))
	if err != nil {
		return nil
	}
	defer guard.Abort()
	w, err := newFileWriterWithPreopened(path, f, id, true, func(f *os.File) error { return f.Sync() }, nil, pins.MetadataOwner())
	if err != nil {
		return nil
	}
	f = nil
	return w
}
