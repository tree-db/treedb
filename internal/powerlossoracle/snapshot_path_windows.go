package powerlossoracle

import (
	"os"
	"path/filepath"
)

func openSnapshotPath(path string) (_ *os.File, err error) {
	defer func() {
		if pathErr, ok := err.(*os.PathError); ok {
			err = &os.PathError{Op: "open", Path: path, Err: pathErr.Err}
		}
	}()
	dir := filepath.Dir(path)
	name, err := filepath.Rel(dir, path)
	if err != nil {
		return nil, err
	}
	parent, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	defer parent.Close()
	// Root.Open shares delete access on Windows, so observation can coexist
	// with a publisher's rename handle. Snapshot bytes and identity are both
	// taken from the returned handle, even if the name is subsequently rebound.
	return parent.Open(name)
}
