package deadline

import (
	"net"
	"os"
	"time"

	"github.com/metacubex/sing/common/buf"
	"github.com/metacubex/sing/common/bufio"
	"github.com/metacubex/sing/common/network"
)

type connReadResult struct {
	buffer []byte
	err    error
}

type Conn struct {
	network.ExtendedConn
	readDeadline
	resultCh chan *connReadResult
}

func IsConn(conn any) bool {
	_, ok := conn.(*Conn)
	return ok
}

func NewConn(conn net.Conn) *Conn {
	c := &Conn{
		ExtendedConn: bufio.NewExtendedConn(conn),
		readDeadline: readDeadline{timer: MakePipeDeadline()},
		resultCh:     make(chan *connReadResult, 1),
	}
	c.resultCh <- nil
	return c
}

func (c *Conn) Read(p []byte) (n int, err error) {
	select {
	case result := <-c.resultCh:
		if result != nil {
			n = copy(p, result.buffer)
			if n >= len(result.buffer) {
				err = result.err
				c.resultCh <- nil // finish cache read
			} else {
				result.buffer = result.buffer[n:]
				c.resultCh <- result // push back for next call
			}
			return
		}
		// Keep the slot until the pending read publishes its result. Reacquiring
		// it here could consume another reader's bytes as an empty slot.
		if c.beginRead() {
			go c.pipeRead(len(p))
			return c.Read(p)
		}
		c.resultCh <- nil
	case <-c.timer.Wait():
		return 0, os.ErrDeadlineExceeded
	}

	defer c.endRead()
	return c.ExtendedConn.Read(p)
}

func (c *Conn) pipeRead(size int) {
	buffer := make([]byte, size)
	n, err := c.ExtendedConn.Read(buffer)
	buffer = buffer[:n]
	c.resultCh <- &connReadResult{
		buffer: buffer,
		err:    err,
	}
}

func (c *Conn) ReadBuffer(buffer *buf.Buffer) (err error) {
	select {
	case result := <-c.resultCh:
		if result != nil {
			n, writeErr := buffer.Write(result.buffer)
			result.buffer = result.buffer[n:]
			// The relay discards a buffer returned with an error. Deliver the
			// terminal error on the next read, after all cached bytes are used.
			if len(result.buffer) != 0 || (n > 0 && result.err != nil) {
				c.resultCh <- result
				return writeErr
			}
			c.resultCh <- nil
			return result.err
		}
		if c.beginRead() {
			go c.pipeRead(buffer.FreeLen())
			return c.ReadBuffer(buffer)
		}
		c.resultCh <- nil
	case <-c.timer.Wait():
		return os.ErrDeadlineExceeded
	}

	defer c.endRead()
	return c.ExtendedConn.ReadBuffer(buffer)
}

func (c *Conn) SetDeadline(t time.Time) error {
	if c.set(t) {
		return c.ExtendedConn.SetDeadline(t)
	}
	return c.ExtendedConn.SetWriteDeadline(t)
}

func (c *Conn) SetReadDeadline(t time.Time) error {
	if c.set(t) {
		return c.ExtendedConn.SetReadDeadline(t)
	}
	return nil
}

func (c *Conn) ReaderReplaceable() bool {
	select {
	case result := <-c.resultCh:
		c.resultCh <- result
		if result != nil {
			return false // cache reading
		} else {
			break
		}
	default:
		return false // pipe reading
	}
	return c.replaceable()
}

func (c *Conn) WriterReplaceable() bool {
	return true
}

func (c *Conn) Upstream() any {
	return c.ExtendedConn
}
