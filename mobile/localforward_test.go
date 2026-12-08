// Copyright (c) BARGHEST
// SPDX-License-Identifier: AGPL-3.0-or-later

package meshnetmobile

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"syscall"
	"testing"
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
