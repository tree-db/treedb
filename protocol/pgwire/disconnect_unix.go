//go:build unix && !linux && !darwin && !freebsd && !openbsd && !netbsd && !dragonfly

package pgwire

import (
	"errors"
	"net"
	"syscall"
)

func connDisconnected(nc net.Conn) bool {
	sc, ok := nc.(syscall.Conn)
	if !ok {
		return false
	}
	rc, err := sc.SyscallConn()
	if err != nil {
		return false
	}
	disconnected := false
	_ = rc.Read(func(fd uintptr) bool {
		var buf [1]byte
		n, _, recvErr := syscall.Recvfrom(int(fd), buf[:], syscall.MSG_PEEK|syscall.MSG_DONTWAIT)
		if n == 0 && recvErr == nil {
			disconnected = true
		} else if recvErr != nil && !errors.Is(recvErr, syscall.EAGAIN) && !errors.Is(recvErr, syscall.EWOULDBLOCK) && !errors.Is(recvErr, syscall.EINTR) {
			disconnected = true
		}
		return true
	})
	return disconnected
}
