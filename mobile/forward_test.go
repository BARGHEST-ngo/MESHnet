// Copyright (c) BARGHEST
// SPDX-License-Identifier: AGPL-3.0-or-later

package meshnetmobile

import (
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"os"
	"syscall"
	"testing"
	"time"

	meshnet "github.com/BARGHEST-ngo/MESHnet"
	"github.com/tailscale/tailcat"
	"gvisor.dev/gvisor/pkg/tcpip"
	"gvisor.dev/gvisor/pkg/tcpip/adapters/gonet"
	"gvisor.dev/gvisor/pkg/tcpip/header"
	"gvisor.dev/gvisor/pkg/tcpip/link/fdbased"
	"gvisor.dev/gvisor/pkg/tcpip/network/ipv4"
	"gvisor.dev/gvisor/pkg/tcpip/stack"
	"gvisor.dev/gvisor/pkg/tcpip/transport/tcp"
	"gvisor.dev/gvisor/pkg/tcpip/transport/udp"
)

// tunPair stands in for the VPN: fd goes to the forwarder, peer is the other end
func tunPair(t *testing.T) (fd int, peer *os.File) {
	t.Helper()
	fds, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_DGRAM, 0)
	if err != nil {
		t.Fatalf("socketpair: %v", err)
	}
	peer = os.NewFile(uintptr(fds[1]), "peer")
	t.Cleanup(func() { peer.Close() })
	return fds[0], peer
}

// fakeDialer is a dialer that is never reached in these tests
type fakeDialer struct{}

func (fakeDialer) DialTCP(context.Context, netip.AddrPort) (net.Conn, error) {
	return nil, errors.New("not used")
}

func (fakeDialer) DialUDP(context.Context, netip.AddrPort) (meshnet.PacketConn, error) {
	return nil, errors.New("not used")
}

// udpPair returns two loopback UDP sockets, a connected to b
func udpPair(t *testing.T) (a, b *net.UDPConn) {
	t.Helper()
	b, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	a, err = net.DialUDP("udp", nil, b.LocalAddr().(*net.UDPAddr))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { a.Close(); b.Close() })
	return a, b
}

func TestStartForwardingNotConnected(t *testing.T) {
	c := NewClient("addr", "123456", "test", nil)
	fd, peer := tunPair(t)

	if err := c.StartForwarding(fd); !errors.Is(err, meshnet.ErrNotConnected) {
		t.Fatalf("err = %v, want ErrNotConnected", err)
	}
	if _, err := peer.Write([]byte{0}); err == nil {
		t.Fatal("fd still open, want closed")
	}
}

func TestStopForwardingWhenNotForwarding(t *testing.T) {
	c := NewClient("addr", "123456", "test", nil)
	c.StopForwarding()
	c.StopForwarding()
}

func TestForwarderStop(t *testing.T) {
	fd, peer := tunPair(t)
	f, err := newForwarder(fd, forwardMTU, fakeDialer{}, nil)
	if err != nil {
		t.Fatalf("newForwarder: %v", err)
	}

	tracked, other := net.Pipe()
	defer other.Close()
	if !f.track(tracked) {
		t.Fatal("track before stop refused")
	}

	f.stop()

	if _, err := peer.Write([]byte{0}); err == nil {
		t.Fatal("fd still open, want closed")
	}
	select {
	case <-f.ctx.Done():
	default:
		t.Fatal("dial context not cancelled")
	}
	other.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := other.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("tracked conn: read %v, want EOF", err)
	}

	late, lateOther := net.Pipe()
	defer lateOther.Close()
	if f.track(late) {
		t.Fatal("track after stop accepted")
	}
	lateOther.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := lateOther.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("late conn: read %v, want EOF", err)
	}
}

func TestIdleConnTimesOut(t *testing.T) {
	a, _ := udpPair(t)
	c := idleConn{a, 50 * time.Millisecond}

	start := time.Now()
	_, err := c.Read(make([]byte, 1))
	var ne net.Error
	if !errors.As(err, &ne) || !ne.Timeout() {
		t.Fatalf("read err %v, want a timeout", err)
	}
	if time.Since(start) < 50*time.Millisecond {
		t.Fatal("timed out early")
	}
}

func TestIdleConnTrafficKeepsAlive(t *testing.T) {
	a, b := udpPair(t)
	timeout := 100 * time.Millisecond
	c := idleConn{a, timeout}

	go func() {
		for range 6 {
			time.Sleep(timeout / 2)
			b.WriteToUDP([]byte{1}, a.LocalAddr().(*net.UDPAddr))
		}
	}()
	for i := range 6 {
		if _, err := c.Read(make([]byte, 1)); err != nil {
			t.Fatalf("read %d: %v", i, err)
		}
	}
}

func TestDropOversize(t *testing.T) {
	a, b := udpPair(t)
	c := dropOversize{a}
	buf := make([]byte, 2048)

	big := make([]byte, tailcat.MaxUDPPayload+1)
	if n, err := c.Write(big); err != nil || n != len(big) {
		t.Fatalf("oversize write: %d, %v; want %d, nil", n, err, len(big))
	}
	b.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
	if _, err := b.Read(buf); err == nil {
		t.Fatal("oversize datagram was sent")
	}

	fits := make([]byte, tailcat.MaxUDPPayload)
	if _, err := c.Write(fits); err != nil {
		t.Fatalf("write: %v", err)
	}
	b.SetReadDeadline(time.Now().Add(time.Second))
	n, err := b.Read(buf)
	if err != nil || n != len(fits) {
		t.Fatalf("read %d, %v; want %d", n, err, len(fits))
	}
}

// pipeDialer hands the far end of each TCP flow to the test
type pipeDialer struct {
	dsts  chan netip.AddrPort
	conns chan net.Conn
}

func newPipeDialer() *pipeDialer {
	return &pipeDialer{dsts: make(chan netip.AddrPort, 1), conns: make(chan net.Conn, 1)}
}

func (d *pipeDialer) DialTCP(_ context.Context, dst netip.AddrPort) (net.Conn, error) {
	device, remote := net.Pipe()
	d.dsts <- dst
	d.conns <- remote
	return device, nil
}

func (d *pipeDialer) DialUDP(context.Context, netip.AddrPort) (meshnet.PacketConn, error) {
	return nil, errors.New("not used")
}

// startDevice runs a forwarder with d, and returns a stack that plays an app
// on the phone, sending through the forwarder's TUN
func startDevice(t *testing.T, d dialer) *stack.Stack {
	t.Helper()
	fd, peer := tunPair(t)
	f, err := newForwarder(fd, forwardMTU, d, nil)
	if err != nil {
		t.Fatalf("newForwarder: %v", err)
	}
	t.Cleanup(f.stop)

	ep, err := fdbased.New(&fdbased.Options{FDs: []int{int(peer.Fd())}, MTU: forwardMTU})
	if err != nil {
		t.Fatalf("device endpoint: %v", err)
	}
	s := stack.New(stack.Options{
		NetworkProtocols:   []stack.NetworkProtocolFactory{ipv4.NewProtocol},
		TransportProtocols: []stack.TransportProtocolFactory{tcp.NewProtocol, udp.NewProtocol},
	})
	t.Cleanup(func() { s.RemoveNIC(1); s.Close() })
	s.CreateNIC(1, ep)
	s.AddProtocolAddress(1, tcpip.ProtocolAddress{
		Protocol:          ipv4.ProtocolNumber,
		AddressWithPrefix: tcpip.AddrFrom4([4]byte{10, 0, 0, 2}).WithPrefix(),
	}, stack.AddressProperties{})
	s.SetRouteTable([]tcpip.Route{{Destination: header.IPv4EmptySubnet, NIC: 1}})
	return s
}

func TestForwarderTCP(t *testing.T) {
	d := newPipeDialer()
	dev := startDevice(t, d)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	dst := tcpip.FullAddress{NIC: 1, Addr: tcpip.AddrFrom4([4]byte{192, 0, 2, 1}), Port: 80}
	app, err := gonet.DialContextTCP(ctx, dev, dst, ipv4.ProtocolNumber)
	if err != nil {
		t.Fatalf("device dial: %v", err)
	}
	defer app.Close()

	if got := <-d.dsts; got != netip.MustParseAddrPort("192.0.2.1:80") {
		t.Fatalf("dialed %v, want 192.0.2.1:80", got)
	}
	remote := <-d.conns
	defer remote.Close()

	app.Write([]byte("ping"))
	buf := make([]byte, 4)
	if _, err := io.ReadFull(remote, buf); err != nil || string(buf) != "ping" {
		t.Fatalf("remote got %q, %v", buf, err)
	}
	remote.Write([]byte("pong"))
	if _, err := io.ReadFull(app, buf); err != nil || string(buf) != "pong" {
		t.Fatalf("app got %q, %v", buf, err)
	}
}
