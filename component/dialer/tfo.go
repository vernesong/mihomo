package dialer

import (
	"context"
	"io"
	"net"
	"sync"
	"time"

	"github.com/metacubex/tfo-go"
)

var DisableTFO = false

type tfoConn struct {
	mu       sync.Mutex
	conn     net.Conn
	closed   bool
	dialOnce sync.Once
	dialErr  error
	dialed   chan struct{}
	cancel   context.CancelFunc
	ctx      context.Context
	dialFn   func(ctx context.Context, earlyData []byte) (net.Conn, error)
}

func (c *tfoConn) current() net.Conn {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.conn
}

func (c *tfoConn) Read(b []byte) (int, error) {
	if conn := c.current(); conn != nil {
		return conn.Read(b)
	}
	select {
	case <-c.ctx.Done():
	case <-c.dialed:
	}
	c.mu.Lock()
	conn, closed, err := c.conn, c.closed, c.dialErr
	c.mu.Unlock()
	switch {
	case closed:
		return 0, io.ErrClosedPipe
	case err != nil:
		return 0, err
	case conn == nil:
		return 0, io.ErrUnexpectedEOF
	}
	return conn.Read(b)
}

func (c *tfoConn) Write(b []byte) (int, error) {
	first := false
	c.dialOnce.Do(func() {
		first = true
		defer close(c.dialed)
		if c.ctx.Err() != nil {
			return
		}

		// Close must be able to cancel a blocked dial. A connection
		// returned after cancellation still belongs to this goroutine.
		conn, err := c.dialFn(c.ctx, b)
		c.mu.Lock()
		closed := c.closed
		c.dialErr = err
		if !closed && err == nil {
			c.conn = conn
		}
		c.mu.Unlock()
		if (closed || err != nil) && conn != nil {
			_ = conn.Close()
		}
	})

	c.mu.Lock()
	conn, closed, err := c.conn, c.closed, c.dialErr
	c.mu.Unlock()
	switch {
	case closed:
		return 0, io.ErrClosedPipe
	case err != nil:
		return 0, err
	case conn == nil:
		return 0, c.ctx.Err()
	case first:
		return len(b), nil
	}
	return conn.Write(b)
}

func (c *tfoConn) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	conn := c.conn
	c.mu.Unlock()
	c.cancel()
	if conn != nil {
		return conn.Close()
	}
	return nil
}

func (c *tfoConn) LocalAddr() net.Addr {
	if conn := c.current(); conn != nil {
		return conn.LocalAddr()
	}
	return &net.TCPAddr{}
}

func (c *tfoConn) RemoteAddr() net.Addr {
	if conn := c.current(); conn != nil {
		return conn.RemoteAddr()
	}
	return &net.TCPAddr{}
}

func (c *tfoConn) SetDeadline(t time.Time) error {
	if conn := c.current(); conn != nil {
		return conn.SetDeadline(t)
	}
	return nil
}

func (c *tfoConn) SetReadDeadline(t time.Time) error {
	if conn := c.current(); conn != nil {
		return conn.SetReadDeadline(t)
	}
	return nil
}

func (c *tfoConn) SetWriteDeadline(t time.Time) error {
	if conn := c.current(); conn != nil {
		return conn.SetWriteDeadline(t)
	}
	return nil
}

func (c *tfoConn) Upstream() any {
	return c.current()
}

func (c *tfoConn) NeedAdditionalReadDeadline() bool {
	return c.current() == nil
}

func (c *tfoConn) NeedHandshake() bool {
	return c.current() == nil
}

func (c *tfoConn) ReaderReplaceable() bool {
	return c.current() != nil
}

func (c *tfoConn) WriterReplaceable() bool {
	return c.current() != nil
}

func dialTFO(ctx context.Context, netDialer net.Dialer, network, address string) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), DefaultTCPTimeout)
	dialer := tfo.Dialer{Dialer: netDialer, DisableTFO: false}
	return &tfoConn{
		dialed: make(chan struct{}),
		cancel: cancel,
		ctx:    ctx,
		dialFn: func(ctx context.Context, earlyData []byte) (net.Conn, error) {
			return dialer.DialContext(ctx, network, address, earlyData)
		},
	}, nil
}
