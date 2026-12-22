//go:build wasm

package commitlog

import "errors"

// dstWorld and dstFile are opaque placeholders on wasm (js/wasm and
// wasip1/wasm) where go-dst-kit/dst does not compile (syscall.EWOULDBLOCK is
// undefined). All callers check for nil, preserving zero-overhead stdlib paths.
type dstWorld struct{}

type dstFile interface{}

var errDSTUnsupportedWasm = errors.New("commitlog: dst.World unsupported on wasm")

func openWriterWithWorld(string, Options) (*Writer, error) {
	return nil, errDSTUnsupportedWasm
}

func openReaderWithWorld(string, Options) (*Reader, error) {
	return nil, errDSTUnsupportedWasm
}

func writeWorldFile(dstFile, []byte) (int, error) {
	return 0, errDSTUnsupportedWasm
}

func syncWorldFile(*Writer) error {
	return errDSTUnsupportedWasm
}

func syncWorldDir(*Writer, string) error {
	return errDSTUnsupportedWasm
}

func truncateWorldFile(dstFile, int64) error {
	return errDSTUnsupportedWasm
}

func closeWorldFile(dstFile) error {
	return errDSTUnsupportedWasm
}

func worldFileName(dstFile) string {
	return ""
}

func worldDir(*dstWorld, string) string {
	return ""
}

func rotateWorldWriter(*Writer, string, bool) (writerRotationOutcome, error) {
	return writerRotationOutcome{}, errDSTUnsupportedWasm
}
