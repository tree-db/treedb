//go:build windows

package pgwire

import (
	"net"
	"syscall"
	"unsafe"
)

var (
	modws2_32           = syscall.NewLazyDLL("ws2_32.dll")
	procWSAPoll         = modws2_32.NewProc("WSAPoll")
	procRecv            = modws2_32.NewProc("recv")
	procWSAGetLastError = modws2_32.NewProc("WSAGetLastError")
)

const (
	wsaPollRDNorm  = 0x0100
	wsaPollErr     = 0x0001
	wsaPollHup     = 0x0002
	wsaPollNVal    = 0x0004
	wsaMsgPeek     = 0x2
	wsaEIntr       = 10004
	wsaEWouldBlock = 10035
	wsaEMsgSize    = 10040
)

type wsaPollFD struct {
	fd      uintptr
	events  int16
	revents int16
}

// connDisconnected reports whether the peer has closed or reset nc without
// consuming any unread bytes from the socket.
func connDisconnected(nc net.Conn) bool {
	sc, ok := nc.(syscall.Conn)
	if !ok {
		return false
	}
	rc, err := sc.SyscallConn()
	if err != nil {
		return false
	}
	if procWSAPoll.Find() != nil || procRecv.Find() != nil || procWSAGetLastError.Find() != nil {
		return false
	}
	disconnected := false
	_ = rc.Read(func(fd uintptr) bool {
		pfd := wsaPollFD{fd: fd, events: wsaPollRDNorm}
		r, _, _ := procWSAPoll.Call(uintptr(unsafe.Pointer(&pfd)), 1, 0)
		if int32(r) > 0 {
			if pfd.revents&(wsaPollHup|wsaPollErr|wsaPollNVal) != 0 {
				disconnected = true
				return true
			}
			if pfd.revents&wsaPollRDNorm != 0 {
				var buf [1]byte
				nr, _, _ := procRecv.Call(fd, uintptr(unsafe.Pointer(&buf[0])), 1, wsaMsgPeek)
				if int32(nr) == 0 {
					disconnected = true
				} else if int32(nr) < 0 {
					wsaErr, _, _ := procWSAGetLastError.Call()
					if wsaErr != wsaEWouldBlock && wsaErr != wsaEIntr && wsaErr != wsaEMsgSize {
						disconnected = true
					}
				}
			}
		}
		return true
	})
	return disconnected
}
