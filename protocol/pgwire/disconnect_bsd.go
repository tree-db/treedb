//go:build darwin || freebsd || openbsd || netbsd || dragonfly

package pgwire

import (
	"errors"
	"net"
	"syscall"
)

// connDisconnected reports whether the peer has closed or reset nc without
// consuming any unread bytes from the socket. kqueue EV_EOF detects peer FIN
// even when unread bytes (such as a queued Terminate message) remain buffered.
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
		kq, kqErr := syscall.Kqueue()
		if kqErr == nil {
			defer func() { _ = syscall.Close(kq) }()
			ev := []syscall.Kevent_t{{
				Ident:  uint64(fd),
				Filter: syscall.EVFILT_READ,
				Flags:  syscall.EV_ADD | syscall.EV_ONESHOT,
			}}
			var out [1]syscall.Kevent_t
			ts := syscall.Timespec{}
			n, kerr := syscall.Kevent(kq, ev, out[:], &ts)
			if kerr == nil && n > 0 && out[0].Flags&syscall.EV_EOF != 0 {
				disconnected = true
				return true
			}
		}
		var buf [1]byte
		nr, _, recvErr := syscall.Recvfrom(int(fd), buf[:], syscall.MSG_PEEK|syscall.MSG_DONTWAIT)
		if nr == 0 && recvErr == nil {
			disconnected = true
		} else if recvErr != nil && !errors.Is(recvErr, syscall.EAGAIN) && !errors.Is(recvErr, syscall.EWOULDBLOCK) && !errors.Is(recvErr, syscall.EINTR) {
			disconnected = true
		}
		return true
	})
	return disconnected
}
