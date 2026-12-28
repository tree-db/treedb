//go:build unix

package objstore

import (
	"errors"
	"syscall"
)

func isHardlinkFallbackErr(err error) bool {
	return errors.Is(err, syscall.EXDEV) ||
		errors.Is(err, syscall.EMLINK) ||
		errors.Is(err, errors.ErrUnsupported)
}
