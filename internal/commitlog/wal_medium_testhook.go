package commitlog

import (
	"path/filepath"
	"runtime"
	"sync"
)

var fixedWALOnAPFSForTest sync.Map

// UseFixedWALOnAPFSForTest scopes fixed-container selection to opens of one
// fixture directory on macOS. The opened journal retains that policy for its
// successor segments. Restore the directory override when open returns.
func UseFixedWALOnAPFSForTest(walDir string) (restore func()) {
	if runtime.GOOS != "darwin" {
		return func() {}
	}
	key := filepath.Clean(walDir)
	fixedWALOnAPFSForTest.Store(key, struct{}{})
	return func() { fixedWALOnAPFSForTest.Delete(key) }
}
