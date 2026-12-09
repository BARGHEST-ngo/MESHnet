// Copyright (c) BARGHEST
// SPDX-License-Identifier: AGPL-3.0-or-later

package meshnetmobile

import (
	"bufio"
	"io"
	"sync"
)

const captureBufferSize = 64 * 1024

type captureWriter struct {
	mu     sync.Mutex
	w      io.WriteCloser
	buf    *bufio.Writer
	err    error
	closed bool
}

func newCaptureWriter(w io.WriteCloser) *captureWriter {
	return &captureWriter{
		w:   w,
		buf: bufio.NewWriterSize(w, captureBufferSize),
	}
}

// Do not return errors here, the sniffer panics on error.
// First error is stored in the writer and later packets are dropped but never stops forwarding
// a returned error will crash the app
func (c *captureWriter) Write(b []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil || c.closed {
		return len(b), nil
	}

	if _, err := c.buf.Write(b); err != nil {
		c.err = err
	}

	return len(b), nil
}

func (c *captureWriter) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return c.err
	}

	c.closed = true
	if c.err == nil {
		c.err = c.buf.Flush()
	}

	if err := c.w.Close(); err != nil && c.err == nil {
		c.err = err
	}

	return c.err
}

func (c *captureWriter) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}
