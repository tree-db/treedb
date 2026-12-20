//go:build !unix

package pgwire

import "net"

func connDisconnected(net.Conn) bool {
	return false
}
