//go:build !linux && !darwin

package valuelog

import "os"

func writerToken(*os.File, uint32, int64) string { return "" }
