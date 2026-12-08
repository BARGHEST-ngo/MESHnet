// Copyright (c) BARGHEST
// SPDX-License-Identifier: AGPL-3.0-or-later

package meshnetmobile

import (
	"bytes"
	"context"
	"encoding/binary"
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

type pipeDialer struct {
	dsts  chan netip.AddrPort
	conns chan net.Conn
	udp   meshnet.PacketConn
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

func (d *pipeDialer) DialUDP(_ context.Context, dst netip.AddrPort) (meshnet.PacketConn, error) {
	d.dsts <- dst
	return d.udp, nil
}

// startDevice runs a forwarder with d, returns a stack that plays an app on the phone
func startDevice(t *testing.T, d dialer, capture io.Writer) (*forwarder, *stack.Stack) {
	t.Helper()
	fd, peer := tunPair(t)
	f, err := newForwarder(fd, forwardMTU, d, capture)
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
	return f, s
}

func TestForwarderTCP(t *testing.T) {
	d := newPipeDialer()
	_, dev := startDevice(t, d, nil)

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

func TestForwarderUDP(t *testing.T) {
	out, remote := udpPair(t)
	d := newPipeDialer()
	d.udp = out
	_, dev := startDevice(t, d, nil)

	dst := tcpip.FullAddress{NIC: 1, Addr: tcpip.AddrFrom4([4]byte{192, 0, 2, 1}), Port: 53}
	app, err := gonet.DialUDP(dev, nil, &dst, ipv4.ProtocolNumber)
	if err != nil {
		t.Fatalf("device dial: %v", err)
	}
	defer app.Close()
	app.SetDeadline(time.Now().Add(5 * time.Second))
	remote.SetDeadline(time.Now().Add(5 * time.Second))

	app.Write([]byte("ping"))
	buf := make([]byte, 16)
	n, from, err := remote.ReadFrom(buf)
	if err != nil || string(buf[:n]) != "ping" {
		t.Fatalf("remote got %q, %v", buf[:n], err)
	}
	if got := <-d.dsts; got != netip.MustParseAddrPort("192.0.2.1:53") {
		t.Fatalf("dialed %v, want 192.0.2.1:53", got)
	}

	remote.WriteTo([]byte("pong"), from)
	n, err = app.Read(buf)
	if err != nil || string(buf[:n]) != "pong" {
		t.Fatalf("app got %q, %v", buf[:n], err)
	}
}

// failDialer refuses every flow, recording the destination
type failDialer struct{ dsts chan netip.AddrPort }

func (d failDialer) DialTCP(_ context.Context, dst netip.AddrPort) (net.Conn, error) {
	d.dsts <- dst
	return nil, errors.New("dial failed")
}

func (d failDialer) DialUDP(_ context.Context, dst netip.AddrPort) (meshnet.PacketConn, error) {
	d.dsts <- dst
	return nil, errors.New("dial failed")
}

func TestForwarderTCPDialFails(t *testing.T) {
	d := failDialer{dsts: make(chan netip.AddrPort, 1)}
	_, dev := startDevice(t, d, nil)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	dst := tcpip.FullAddress{NIC: 1, Addr: tcpip.AddrFrom4([4]byte{192, 0, 2, 1}), Port: 80}
	_, err := gonet.DialContextTCP(ctx, dev, dst, ipv4.ProtocolNumber)
	if err == nil || ctx.Err() != nil {
		t.Fatalf("device dial err = %v, want refused (ctx %v)", err, ctx.Err())
	}
	<-d.dsts
}

func TestForwarderUDPDialFails(t *testing.T) {
	d := failDialer{dsts: make(chan netip.AddrPort, 1)}
	_, dev := startDevice(t, d, nil)

	dst := tcpip.FullAddress{NIC: 1, Addr: tcpip.AddrFrom4([4]byte{192, 0, 2, 1}), Port: 53}
	app, err := gonet.DialUDP(dev, nil, &dst, ipv4.ProtocolNumber)
	if err != nil {
		t.Fatalf("device dial: %v", err)
	}
	defer app.Close()

	app.Write([]byte("ping"))
	select {
	case <-d.dsts:
	case <-time.After(5 * time.Second):
		t.Fatal("forwarder never dialed")
	}
}

func TestForwarderStopClosesFlows(t *testing.T) {
	out, _ := udpPair(t)
	udpClosed := make(chan struct{})
	d := newPipeDialer()
	d.udp = notifyClose{out, udpClosed}
	f, dev := startDevice(t, d, nil)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tcpDst := tcpip.FullAddress{NIC: 1, Addr: tcpip.AddrFrom4([4]byte{192, 0, 2, 1}), Port: 80}
	app, err := gonet.DialContextTCP(ctx, dev, tcpDst, ipv4.ProtocolNumber)
	if err != nil {
		t.Fatalf("device dial tcp: %v", err)
	}
	defer app.Close()
	<-d.dsts
	remote := <-d.conns
	defer remote.Close()

	udpDst := tcpip.FullAddress{NIC: 1, Addr: tcpip.AddrFrom4([4]byte{192, 0, 2, 1}), Port: 53}
	appUDP, err := gonet.DialUDP(dev, nil, &udpDst, ipv4.ProtocolNumber)
	if err != nil {
		t.Fatalf("device dial udp: %v", err)
	}
	defer appUDP.Close()
	appUDP.Write([]byte("ping"))
	<-d.dsts

	f.stop()

	remote.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := remote.Read(make([]byte, 1)); err != io.EOF {
		t.Errorf("tcp flow after stop: read err = %v, want EOF", err)
	}
	select {
	case <-udpClosed:
	case <-time.After(5 * time.Second):
		t.Error("udp flow not closed after stop")
	}
}

// notifyClose closes ch when the conn is closed
type notifyClose struct {
	meshnet.PacketConn
	ch chan struct{}
}

func (c notifyClose) Close() error {
	close(c.ch)
	return c.PacketConn.Close()
}

type bufferCloser struct{ bytes.Buffer }

func (*bufferCloser) Close() error { return nil }

func TestForwarderCapture(t *testing.T) {
	file := &bufferCloser{}
	cw := newCaptureWriter(file)
	d := newPipeDialer()
	f, dev := startDevice(t, d, cw)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	dst := tcpip.FullAddress{NIC: 1, Addr: tcpip.AddrFrom4([4]byte{192, 0, 2, 1}), Port: 80}
	app, err := gonet.DialContextTCP(ctx, dev, dst, ipv4.ProtocolNumber)
	if err != nil {
		t.Fatalf("device dial: %v", err)
	}
	defer app.Close()
	<-d.dsts
	remote := <-d.conns
	defer remote.Close()

	buf := make([]byte, 4)
	app.Write([]byte("ping"))
	io.ReadFull(remote, buf)
	remote.Write([]byte("pong"))
	io.ReadFull(app, buf)

	f.stop()
	if err := cw.Close(); err != nil {
		t.Fatalf("capture close: %v", err)
	}

	b := file.Bytes()
	if len(b) < 24 {
		t.Fatalf("capture is %d bytes, want a pcap header", len(b))
	}

	const pcapSignature = 0xa1b2c3d4
	if sig := binary.LittleEndian.Uint32(b[0:4]); sig != pcapSignature {
		t.Fatalf("magic = %#x, want 0xa1b2c3d4", sig)
	}

	if link := binary.LittleEndian.Uint32(b[20:24]); link != 101 {
		t.Fatalf("link type = %d, want 101 (LINKTYPE_RAW)", link)
	}

	var sawPing, sawPong bool
	for rest := b[24:]; len(rest) > 0; {
		if len(rest) < 16 {
			t.Fatalf("truncated record header: %d bytes left", len(rest))
		}
		n := int(binary.LittleEndian.Uint32(rest[8:12]))
		if len(rest) < 16+n {
			t.Fatalf("record wants %d bytes, %d left", n, len(rest)-16)
		}
		pkt := rest[16 : 16+n]
		sawPing = sawPing || bytes.Contains(pkt, []byte("ping"))
		sawPong = sawPong || bytes.Contains(pkt, []byte("pong"))
		rest = rest[16+n:]
	}

	if !sawPing || !sawPong {
		t.Errorf("capture has ping=%v pong=%v, want both directions", sawPing, sawPong)
	}
}
