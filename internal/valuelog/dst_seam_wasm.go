//go:build wasm

package valuelog

import (
	"errors"
	"time"
)

func (w *Writer) hasFile() bool {
	return w.f != nil || w.simFile != nil
}

func (w *Writer) now() time.Time {
	return time.Now()
}

func (r *Reader) fileName() string {
	if r == nil {
		return ""
	}
	if r.f != nil {
		return r.f.Name()
	}
	if r.simFile != nil {
		return r.simFile.Name()
	}
	return ""
}

func syncDirWithWorldAny(_ any, path string) error {
	return syncDirFn(path)
}

func (w *Writer) rotateWithWorld(_ string, _ uint32, _ bool) error {
	return errors.New("valuelog: world-backed rotation is not supported on js/wasm")
}
