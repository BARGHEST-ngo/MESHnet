// Copyright (c) BARGHEST
// SPDX-License-Identifier: AGPL-3.0-or-later

package meshnetmobile

import (
	"context"
	"encoding/binary"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func TestLocalForwarderNoCapture(t *testing.T) {
	fd, _ := tunPair(t)
	l, err := StartLocalForwarding(fd, -1)
	if err != nil {
		t.Fatalf("StartLocalForwarding: %v", err)
	}
	l.Stop()
	l.Stop()

	if got := l.CaptureErr(); got != "" {
		t.Errorf("CaptureErr = %q, want nil when not capturing", got)
	}
}

func TestLocalForwarderCaptureFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "capture.pcap")
	captureFd, err := syscall.Open(path, syscall.O_WRONLY|syscall.O_CREAT, 0o600)
	if err != nil {
		t.Fatalf("open capture file: %v", err)
	}

	fd, _ := tunPair(t)
	l, err := StartLocalForwarding(fd, captureFd)
	if err != nil {
		t.Fatalf("StartLocalForwarding: %v", err)
	}
	l.Stop()

	if got := l.CaptureErr(); got != "" {
		t.Errorf("CaptureErr = %q, want \"\"", got)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read capture file: %v", err)
	}
	if len(b) < 24 || binary.LittleEndian.Uint32(b[0:4]) != pcapSignature {
		t.Fatalf("capture file has no pcap header (%d bytes)", len(b))
	}
}

func TestLocalDialerTCP(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := localDialer{}.DialTCP(ctx, netip.MustParseAddrPort(ln.Addr().String()))
	if err != nil {
		t.Fatalf("DialTCP: %v", err)
	}
	defer c.Close()

	s, err := ln.Accept()
	if err != nil {
		t.Fatalf("accept: %v", err)
	}
	defer s.Close()
	if s.RemoteAddr().String() != c.LocalAddr().String() {
		t.Errorf("listener accepted %v, want %v", s.RemoteAddr(), c.LocalAddr())
	}
}

func TestLocalDialerUDP(t *testing.T) {
	remote, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer remote.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := localDialer{}.DialUDP(ctx, netip.MustParseAddrPort(remote.LocalAddr().String()))
	if err != nil {
		t.Fatalf("DialUDP: %v", err)
	}
	defer c.Close()
	remote.SetDeadline(time.Now().Add(5 * time.Second))

	c.Write([]byte("ping"))
	buf := make([]byte, 4)
	if n, _, err := remote.ReadFrom(buf); err != nil || string(buf[:n]) != "ping" {
		t.Fatalf("remote got %q, %v", buf[:n], err)
	}
}

func TestLocalDialerRefused(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := netip.MustParseAddrPort(ln.Addr().String())
	ln.Close() // nothing listening now

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if c, err := (localDialer{}).DialTCP(ctx, addr); err == nil {
		c.Close()
		t.Fatal("DialTCP to a closed port succeeded")
	}
}
