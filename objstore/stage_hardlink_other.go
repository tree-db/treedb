//go:build !unix && !windows

package objstore

import "errors"

func isHardlinkFallbackErr(err error) bool {
	return errors.Is(err, errors.ErrUnsupported)
}
