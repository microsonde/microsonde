package process

import (
	"bytes"
	"sync"
)

const DefaultMaxOutputBytes = 4096

type TailBuffer struct {
	mu   sync.Mutex
	buf  []byte
	pos  int
	full bool
}

func NewTailBuffer(maxBytes int) *TailBuffer {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxOutputBytes
	}

	return &TailBuffer{
		buf: make([]byte, maxBytes),
	}
}

func (b *TailBuffer) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	if len(p) >= len(b.buf) {
		copy(b.buf, p[len(p)-len(b.buf):])
		b.pos = 0
		b.full = true

		return len(p), nil
	}

	n := copy(b.buf[b.pos:], p)
	copy(b.buf, p[n:])

	if b.pos+len(p) >= len(b.buf) {
		b.full = true
	}
	b.pos = (b.pos + len(p)) % len(b.buf)

	return len(p), nil
}

func (b *TailBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	var raw []byte
	if !b.full {
		raw = b.buf[:b.pos]
	} else {
		raw = make([]byte, 0, len(b.buf))
		raw = append(raw, b.buf[b.pos:]...)
		raw = append(raw, b.buf[:b.pos]...)
	}

	return string(bytes.ToValidUTF8(raw, nil))
}
