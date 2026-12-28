//go:build unix

package objstore

import (
	"errors"
	"os"
	"syscall"
	"testing"
)

func TestHardlinkFallbackErr_Unix(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{name: "nil", err: nil, want: false},
		{name: "EXDEV", err: syscall.EXDEV, want: true},
		{name: "wrapped LinkError EXDEV", err: &os.LinkError{Op: "link", Old: "a", New: "b", Err: syscall.EXDEV}, want: true},
		{name: "EMLINK", err: syscall.EMLINK, want: true},
		{name: "ErrUnsupported", err: errors.ErrUnsupported, want: true},
		{name: "EACCES", err: syscall.EACCES, want: false},
		{name: "ErrPermission", err: os.ErrPermission, want: false},
	} {
		if got := isHardlinkFallbackErr(tc.err); got != tc.want {
			t.Errorf("%s: isHardlinkFallbackErr(%v) = %t, want %t", tc.name, tc.err, got, tc.want)
		}
	}
}
