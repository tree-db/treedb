//go:build js && wasm

package pager

import "treedb.dev/internal/browserfs"

func mmapAvailable() error {
	if !browserfs.Mounted() {
		return browserfs.ErrMountRequired
	}
	return nil
}
