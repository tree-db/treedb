//go:build !(darwin || linux || freebsd || netbsd || openbsd)

package query

// columnPartSectionCorruptionSupported mirrors the fallback build tags of
// collections/column_asset_mmap_fallback.go, where full segment files are
// verified without Unix mmap.
const columnPartSectionCorruptionSupported = false
