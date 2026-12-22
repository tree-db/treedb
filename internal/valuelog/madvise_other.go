//go:build windows || js || wasip1

package valuelog

func madviseReleaseFilePages(_ []byte) bool { return false }
