//go:build js && wasm

package wasmtest

import (
	"syscall/js"
	"testing"
)

// mountNodeTestFS lets go test -exec=go_js_wasm_exec run readonly.Open over
// Node's stock fs when no browser OPFS worker mount is installed. It restores
// the global fs object on cleanup and is compiled only into wasmtest tests.
func mountNodeTestFS(t *testing.T) {
	t.Helper()
	fs := js.Global().Get("fs")
	if fs.Type() != js.TypeObject {
		t.Fatal("global fs object is unavailable")
	}
	if v := fs.Get("treedbOPFS"); v.Type() == js.TypeNumber && v.Int() == 1 {
		return
	}
	prevOPFS := fs.Get("treedbOPFS")
	prevLock := fs.Get("treedbLock")
	prevUnlock := fs.Get("treedbUnlock")
	lockFn := js.FuncOf(func(js.Value, []js.Value) any { return "" })
	unlockFn := js.FuncOf(func(js.Value, []js.Value) any { return "" })
	fs.Set("treedbOPFS", 1)
	fs.Set("treedbLock", lockFn)
	fs.Set("treedbUnlock", unlockFn)
	t.Cleanup(func() {
		fs.Set("treedbOPFS", prevOPFS)
		fs.Set("treedbLock", prevLock)
		fs.Set("treedbUnlock", prevUnlock)
		lockFn.Release()
		unlockFn.Release()
	})
}
