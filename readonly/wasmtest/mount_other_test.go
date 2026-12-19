//go:build !(js && wasm)

package wasmtest

import "testing"

func mountNodeTestFS(t *testing.T) {
	t.Helper()
}
