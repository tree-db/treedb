package valuelog

import (
	"io"
	"os"
)

// simFileHandle is the minimal subset of dst.File used by Writer and Reader so
// non-DST builds (including GOOS=js GOARCH=wasm) do not import go-dst-kit/dst.
type simFileHandle interface {
	io.Reader
	io.Writer
	io.ReaderAt
	io.Seeker
	io.Closer
	Name() string
	Stat() (os.FileInfo, error)
	Sync() error
}
