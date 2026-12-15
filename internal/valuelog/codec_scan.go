package valuelog

import (
	"encoding/binary"
	"errors"
	"io"
)

// ReaderAtHasBlockCodecFrames scans a value-log segment reader for any
// compressed grouped frame encoded with target. It walks record headers
// sequentially and returns true on the first matching frame. EOF, truncated
// tails, unknown versions, or read errors terminate the scan and return false.
func ReaderAtHasBlockCodecFrames(r io.ReaderAt, size int64, target BlockCodec) bool {
	if r == nil || size < int64(HeaderSize+FrameHeaderSize) {
		return false
	}
	var (
		recordHeader [HeaderSize]byte
		frameHeader  [FrameHeaderSize]byte
		off          int64
	)
	for off+int64(HeaderSize+FrameHeaderSize) <= size {
		if _, err := r.ReadAt(recordHeader[:], off); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return false
			}
			return false
		}
		if recordHeader[4] != Version {
			return false
		}
		bodyLen := int64(binary.LittleEndian.Uint32(recordHeader[16:20]))
		if bodyLen < 0 || off+int64(HeaderSize)+bodyLen > size {
			return false
		}
		if recordHeader[5]&recordFlagGrouped != 0 && bodyLen >= int64(FrameHeaderSize) {
			if _, err := r.ReadAt(frameHeader[:], off+int64(HeaderSize)); err != nil {
				return false
			}
			if frameHeader[0] == FrameVersion &&
				frameHeader[1]&FrameFlagCompressed != 0 &&
				BlockCodec(frameHeader[3]) == target {
				return true
			}
		}
		off += int64(HeaderSize) + bodyLen
	}
	return false
}
