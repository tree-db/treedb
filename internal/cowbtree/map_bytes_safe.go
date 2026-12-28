//go:build treedb_safe

package cowbtree

func compareStringBytes(s string, b []byte) int {
	n := len(s)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		if s[i] != b[i] {
			if s[i] < b[i] {
				return -1
			}
			return 1
		}
	}
	if len(s) < len(b) {
		return -1
	}
	if len(s) > len(b) {
		return 1
	}
	return 0
}

// stringPrefix8At returns the 8 bytes of s starting at off as a big-endian uint64.
// Callers must guarantee off >= 0 && len(s)-off >= 8.
func stringPrefix8At(s string, off int) uint64 {
	b := s[off:]
	_ = b[7]
	return uint64(b[0])<<56 | uint64(b[1])<<48 | uint64(b[2])<<40 | uint64(b[3])<<32 |
		uint64(b[4])<<24 | uint64(b[5])<<16 | uint64(b[6])<<8 | uint64(b[7])
}

// stringPrefix4At returns the 4 bytes of s starting at off as a big-endian uint32.
// Callers must guarantee off >= 0 && len(s)-off >= 4.
func stringPrefix4At(s string, off int) uint32 {
	b := s[off:]
	_ = b[3]
	return uint32(b[0])<<24 | uint32(b[1])<<16 | uint32(b[2])<<8 | uint32(b[3])
}
