package valuelog

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
)

// ReaderAtHasBlockCodecFrames scans a value-log segment reader for any
// compressed grouped frame encoded with target. It walks record headers
// sequentially and returns true on the first matching frame. EOF, truncated
// tails, unknown versions, or read errors terminate the scan and return false.
func ReaderAtHasBlockCodecFrames(r io.ReaderAt, size int64, target BlockCodec) bool {
	has, _, _ := ReaderAtHasAnyBlockCodecFramesContext(context.Background(), r, size, target)
	return has
}

// ReaderAtHasAnyBlockCodecFrames scans a value-log segment reader for any
// compressed grouped frame encoded with any codec in targets.
func ReaderAtHasAnyBlockCodecFrames(r io.ReaderAt, size int64, targets ...BlockCodec) bool {
	has, _, _ := ReaderAtHasAnyBlockCodecFramesContext(context.Background(), r, size, targets...)
	return has
}

// ReaderAtHasBlockCodecFramesContext scans a value-log segment reader for any
// compressed grouped frame encoded with target while honoring ctx cancellation
// and distinguishing complete scans (including EOF/torn tail) from transient
// I/O errors or cancellation.
//
// Callers must only cache a negative result when complete == true and err == nil.
func ReaderAtHasBlockCodecFramesContext(ctx context.Context, r io.ReaderAt, size int64, target BlockCodec) (has bool, complete bool, err error) {
	return ReaderAtHasAnyBlockCodecFramesContext(ctx, r, size, target)
}

// ReaderAtHasAnyBlockCodecFramesContext scans a value-log segment reader in a
// single pass for any compressed grouped frame encoded with any codec in
// targets while honoring ctx cancellation and distinguishing complete scans
// (including EOF/torn tail) from transient I/O errors or cancellation.
//
// Callers must only cache a negative result when complete == true and err == nil.
func ReaderAtHasAnyBlockCodecFramesContext(ctx context.Context, r io.ReaderAt, size int64, targets ...BlockCodec) (has bool, complete bool, err error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return false, false, err
		}
	}
	if len(targets) == 0 || r == nil || size < int64(HeaderSize+FrameHeaderSize) {
		return false, true, nil
	}
	var targetMask uint64
	hasHighTarget := false
	for _, target := range targets {
		if target < 64 {
			targetMask |= 1 << uint(target)
		} else {
			hasHighTarget = true
		}
	}
	matchesTarget := func(codec BlockCodec) bool {
		if codec < 64 {
			return targetMask&(1<<uint(codec)) != 0
		}
		if !hasHighTarget {
			return false
		}
		for _, target := range targets {
			if codec == target {
				return true
			}
		}
		return false
	}
	const (
		headerAndFrameSize = HeaderSize + FrameHeaderSize
		maxScanBufBytes    = 256 << 10
	)
	bufSize := size
	if bufSize > maxScanBufBytes {
		bufSize = maxScanBufBytes
	}
	if bufSize < headerAndFrameSize {
		bufSize = headerAndFrameSize
	}
	buf := make([]byte, int(bufSize))
	var (
		bufStart int64
		bufEnd   int64
		off      int64
		steps    int
		prevSpan int64
	)
	for size-off >= int64(headerAndFrameSize) {
		if ctx != nil && steps&255 == 0 {
			if err := ctx.Err(); err != nil {
				return false, false, err
			}
		}
		steps++
		if off < bufStart || off+int64(headerAndFrameSize) > bufEnd {
			want := int64(len(buf))
			// When consecutive records are >= 256 KiB apart (large-value segments),
			// avoid reading 256 KiB of payload that would immediately be skipped;
			// read only the 32-byte header+frame prefix instead.
			if prevSpan >= maxScanBufBytes {
				want = headerAndFrameSize
			}
			if rem := size - off; rem < want {
				want = rem
			}
			n, err := r.ReadAt(buf[:want], off)
			if n < headerAndFrameSize {
				if err == nil || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
					return false, true, nil
				}
				return false, false, err
			}
			bufStart = off
			bufEnd = off + int64(n)
		}
		hdr := buf[off-bufStart : off-bufStart+int64(headerAndFrameSize)]
		if hdr[4] != Version {
			return false, true, nil
		}
		bodyLen := int64(binary.LittleEndian.Uint32(hdr[16:20]))
		if bodyLen < 0 || bodyLen > size-off-int64(HeaderSize) {
			return false, true, nil
		}
		if hdr[5]&recordFlagGrouped != 0 && bodyLen >= int64(FrameHeaderSize) {
			frameHeader := hdr[HeaderSize:]
			if frameHeader[0] == FrameVersion &&
				frameHeader[1]&FrameFlagCompressed != 0 &&
				matchesTarget(BlockCodec(frameHeader[3])) {
				return true, true, nil
			}
		}
		prevSpan = int64(HeaderSize) + bodyLen
		off += prevSpan
	}
	return false, true, nil
}
