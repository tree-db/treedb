//go:build !treedb_safe

package cowbtree

import (
	"cmp"
	"encoding/binary"
	"unsafe"
)

func compareStringBytes(s string, b []byte) int {
	return cmp.Compare(s, unsafe.String(unsafe.SliceData(b), len(b)))
}

// stringPrefix8At returns the 8 bytes of s starting at off as a big-endian uint64.
// Callers must guarantee off >= 0 && len(s)-off >= 8.
func stringPrefix8At(s string, off int) uint64 {
	return binary.BigEndian.Uint64(unsafe.Slice((*byte)(unsafe.Add(unsafe.Pointer(unsafe.StringData(s)), off)), 8))
}

// stringPrefix4At returns the 4 bytes of s starting at off as a big-endian uint32.
// Callers must guarantee off >= 0 && len(s)-off >= 4.
func stringPrefix4At(s string, off int) uint32 {
	return binary.BigEndian.Uint32(unsafe.Slice((*byte)(unsafe.Add(unsafe.Pointer(unsafe.StringData(s)), off)), 4))
}
