//go:build !darwin

package main

func detectPlatformHostRAMBytes() int64 {
	return 0
}
