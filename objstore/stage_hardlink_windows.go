//go:build windows

package objstore

import (
	"errors"

	"golang.org/x/sys/windows"
)

func isHardlinkFallbackErr(err error) bool {
	return errors.Is(err, windows.ERROR_NOT_SAME_DEVICE) ||
		errors.Is(err, windows.ERROR_TOO_MANY_LINKS) ||
		errors.Is(err, windows.ERROR_INVALID_FUNCTION) ||
		errors.Is(err, errors.ErrUnsupported)
}
