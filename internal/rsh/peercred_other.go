//go:build !linux && !darwin

package rsh

import "net"

func peerUID(net.Conn) (int, error) { return -1, errUnsupported }
