package callback

import (
	"sync"
	"sync/atomic"

	"github.com/metacubex/mihomo/common/buf"
	N "github.com/metacubex/mihomo/common/net"
	C "github.com/metacubex/mihomo/constant"
)

type firstWriteCallBackConn struct {
	C.Conn
	callback func(error)
	written  atomic.Bool

	closeOnce sync.Once
	closeErr  error
}

func (c *firstWriteCallBackConn) onWrite(err error) {
	if c.written.CompareAndSwap(false, true) && c.callback != nil {
		c.callback(err)
	}
}

func (c *firstWriteCallBackConn) Write(b []byte) (int, error) {
	n, err := c.Conn.Write(b)
	c.onWrite(err)
	return n, err
}

func (c *firstWriteCallBackConn) WriteBuffer(buffer *buf.Buffer) error {
	err := c.Conn.WriteBuffer(buffer)
	c.onWrite(err)
	return err
}

// Close forwards once: chained layers may close the same conn several times.
func (c *firstWriteCallBackConn) Close() error {
	c.closeOnce.Do(func() { c.closeErr = c.Conn.Close() })
	return c.closeErr
}

func (c *firstWriteCallBackConn) Upstream() any {
	return c.Conn
}

func (c *firstWriteCallBackConn) WriterReplaceable() bool {
	return c.written.Load()
}

func (c *firstWriteCallBackConn) ReaderReplaceable() bool {
	return true
}

func (c *firstWriteCallBackConn) WriterPossiblyReplaceable() bool {
	return !c.written.Load()
}

var _ N.ExtendedConn = (*firstWriteCallBackConn)(nil)

func NewFirstWriteCallBackConn(c C.Conn, callback func(error)) C.Conn {
	return &firstWriteCallBackConn{
		Conn:     c,
		callback: callback,
	}
}

type firstPayloadCallBackConn struct {
	C.Conn
	callback func()
	written  atomic.Bool
}

func (c *firstPayloadCallBackConn) onWrite(n int) {
	if n > 0 && c.written.CompareAndSwap(false, true) {
		c.callback()
	}
}

func (c *firstPayloadCallBackConn) Write(b []byte) (int, error) {
	c.onWrite(len(b))
	return c.Conn.Write(b)
}

func (c *firstPayloadCallBackConn) WriteBuffer(buffer *buf.Buffer) error {
	c.onWrite(buffer.Len())
	return c.Conn.WriteBuffer(buffer)
}

func (c *firstPayloadCallBackConn) Upstream() any {
	return c.Conn
}

func (c *firstPayloadCallBackConn) WriterReplaceable() bool {
	return c.written.Load()
}

func (c *firstPayloadCallBackConn) ReaderReplaceable() bool {
	return true
}

func (c *firstPayloadCallBackConn) WriterPossiblyReplaceable() bool {
	return !c.written.Load()
}

var _ N.ExtendedConn = (*firstPayloadCallBackConn)(nil)

// NewFirstPayloadCallBackConn reports the first write that carries data, before it
// is passed on since it may block. The empty write that only triggers a lazy
// handshake does not count.
func NewFirstPayloadCallBackConn(c C.Conn, callback func()) C.Conn {
	return &firstPayloadCallBackConn{
		Conn:     c,
		callback: callback,
	}
}
