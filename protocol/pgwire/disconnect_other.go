//go:build !unix && !windows

package pgwire

import "net"

func connDisconnected(net.Conn) bool {
	return false
}
