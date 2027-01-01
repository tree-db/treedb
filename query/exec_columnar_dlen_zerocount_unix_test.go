//go:build darwin || linux || freebsd || netbsd || openbsd

package query

// columnPartSectionCorruptionSupported mirrors the Unix build tags of
// collections/column_asset_mmap_unix.go, where section-scoped mmap avoids
// whole-file CRC32 verification on cold reads.
const columnPartSectionCorruptionSupported = true
