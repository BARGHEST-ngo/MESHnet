// Copyright (c) BARGHEST
// SPDX-License-Identifier: AGPL-3.0-or-later

package meshnetmobile

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"sync"

	meshnet "github.com/BARGHEST-ngo/MESHnet"
)

// localDialer opens forwarded flows directly from the device
// the app must keep its own sockets out of the VPN or these conections loop back to the TUN
type localDialer struct{}

func (localDialer) DialTCP(ctx context.Context, dst netip.AddrPort) (net.Conn, error) {
	var d net.Dialer
	return d.DialContext(ctx, "tcp", dst.String())
}

func (localDialer) DialUDP(ctx context.Context, dst netip.AddrPort) (meshnet.PacketConn, error) {
	var d net.Dialer
	c, err := d.DialContext(ctx, "udp", dst.String())
	if err != nil {
		return nil, err
	}
	pc, ok := c.(meshnet.PacketConn)
	if !ok {
		c.Close()
		return nil, fmt.Errorf("meshnetmobile: udp dial returned %T", c)
	}
	return pc, nil
}

type LocalForwarder struct {
	fwd      *forwarder
	capture  *captureWriter // nil when not capturing
	stopOnce sync.Once
}

func StartLocalForwarding(tunFd, captureFd int) (*LocalForwarder, error) {
	var cw *captureWriter
	var capture io.Writer
	if captureFd >= 0 {
		cw = newCaptureWriter(os.NewFile(uintptr(captureFd), "capture"))
		capture = cw
	}

	f, err := newForwarder(tunFd, forwardMTU, localDialer{}, capture)
	if err != nil {
		if cw != nil {
			cw.Close()
		}
		return nil, err
	}
	return &LocalForwarder{fwd: f, capture: cw}, nil
}

func (l *LocalForwarder) Stop() {
	l.stopOnce.Do(func() {
		l.fwd.stop()
		if l.capture != nil {
			l.capture.Close()
		}
	})
}

func (l *LocalForwarder) CaptureErr() string {
	if l.capture == nil {
		return ""
	}
	return errString(l.capture.Err())
}
