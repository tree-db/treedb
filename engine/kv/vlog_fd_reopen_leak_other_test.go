//go:build !unix

package kv

import "testing"

type segmentInode struct {
	dev uint64
	ino uint64
}

func statSegmentInode(string) (segmentInode, bool) {
	return segmentInode{}, false
}

func countOpenDeletedSegmentFDs(*testing.T, string, map[segmentInode]string) (int, int, bool) {
	return 0, 0, false
}
