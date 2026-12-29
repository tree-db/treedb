//go:build unix && !linux && !darwin && !aix && !solaris

package objstore

import "errors"

func renameatNoReplace(int, string, int, string) error {
	return errors.ErrUnsupported
}
