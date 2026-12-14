//go:build wasip1 && wasm

package pager

import "treedb.dev/internal/wasiport"

func mmapAvailable() error {
	if !wasiport.Held() {
		return wasiport.ErrHostLease
	}
	return nil
}
