package compression

import (
	"errors"
	"sync"

	"github.com/tree-db/compress/zstd"
)

const (
	DefaultMinBytes   = 256
	DefaultMinSavings = 16
	// HeaderSize is the legacy per-value compression header size (bytes).
	// Value-log frame accounting uses valuelog.HeaderSize and valuelog.FrameHeaderSize.
	HeaderSize = 4
)

var ErrCorrupt = errors.New("compression: invalid compressed value")

type Config struct {
	Kind       Kind
	MinBytes   int
	MinSavings int
	Level      zstd.EncoderLevel
	ZstdEncs   *sync.Pool
	ZstdDecs   *sync.Pool
	BufferPool *sync.Pool
}
