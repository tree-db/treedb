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
	has, _, _ := ReaderAtHasBlockCodecFramesContext(context.Background(), r, size, target)
	return has
}

// ReaderAtHasBlockCodecFramesContext scans a value-log segment reader for any
// compressed grouped frame encoded with target while honoring ctx cancellation
// and distinguishing complete scans (including EOF/torn tail) from transient
// I/O errors or cancellation.
//
// Callers must only cache a negative result when complete == true and err == nil.
func ReaderAtHasBlockCodecFramesContext(ctx context.Context, r io.ReaderAt, size int64, target BlockCodec) (has bool, complete bool, err error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return false, false, err
		}
	}
	if r == nil || size < int64(HeaderSize+FrameHeaderSize) {
		return false, true, nil
	}
	var (
		recordHeader [HeaderSize]byte
		frameHeader  [FrameHeaderSize]byte
		off          int64
	)
	for size-off >= int64(HeaderSize+FrameHeaderSize) {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return false, false, err
			}
		}
		if _, err := r.ReadAt(recordHeader[:], off); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return false, true, nil
			}
			return false, false, err
		}
		if recordHeader[4] != Version {
			return false, true, nil
		}
		bodyLen := int64(binary.LittleEndian.Uint32(recordHeader[16:20]))
		if bodyLen < 0 || bodyLen > size-off-int64(HeaderSize) {
			return false, true, nil
		}
		if recordHeader[5]&recordFlagGrouped != 0 && bodyLen >= int64(FrameHeaderSize) {
			if _, err := r.ReadAt(frameHeader[:], off+int64(HeaderSize)); err != nil {
				if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
					return false, true, nil
				}
				return false, false, err
			}
			if frameHeader[0] == FrameVersion &&
				frameHeader[1]&FrameFlagCompressed != 0 &&
				BlockCodec(frameHeader[3]) == target {
				return true, true, nil
			}
		}
		off += int64(HeaderSize) + bodyLen
	}
	return false, true, nil
}
