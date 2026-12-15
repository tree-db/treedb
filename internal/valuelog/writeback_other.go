//go:build !linux

package valuelog

import "os"

func hintAsyncWritebackRange(*os.File, int64, int64) error {
	return nil
}
