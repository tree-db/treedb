//go:build linux

package pgwire

import (
	"errors"
	"net"
	"syscall"

	"golang.org/x/sys/unix"
)

// connDisconnected reports whether the peer has closed or reset nc without
// consuming any unread bytes from the socket. POLLRDHUP detects peer FIN even
// when unread bytes (such as a queued Terminate message) remain buffered.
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
		fds := []unix.PollFd{{
			Fd:     int32(fd),
			Events: unix.POLLIN | unix.POLLRDHUP,
		}}
		n, perr := unix.Poll(fds, 0)
		if perr != nil {
			if !errors.Is(perr, syscall.EINTR) {
				disconnected = true
			}
			return true
		}
		if n > 0 {
			re := fds[0].Revents
			if re&(unix.POLLRDHUP|unix.POLLHUP|unix.POLLERR|unix.POLLNVAL) != 0 {
				disconnected = true
				return true
			}
			if re&unix.POLLIN != 0 {
				var buf [1]byte
				nr, _, recvErr := syscall.Recvfrom(int(fd), buf[:], syscall.MSG_PEEK|syscall.MSG_DONTWAIT)
				if nr == 0 && recvErr == nil {
					disconnected = true
				} else if recvErr != nil && !errors.Is(recvErr, syscall.EAGAIN) && !errors.Is(recvErr, syscall.EWOULDBLOCK) && !errors.Is(recvErr, syscall.EINTR) {
					disconnected = true
				}
			}
		}
		return true
	})
	return disconnected
}
