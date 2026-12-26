package deadline

import (
	"net"
	"os"
	"time"

	"github.com/metacubex/mihomo/common/net/packet"

	"github.com/metacubex/sing/common/buf"
)

type readResult struct {
	data       []byte
	put        func()
	addr       net.Addr
	err        error
	waitBuffer *buf.Buffer
}

type NetPacketConn struct {
	net.PacketConn
	readDeadline
	resultCh chan *readResult
}

func NewNetPacketConn(pc net.PacketConn) net.PacketConn {
	npc := &NetPacketConn{
		PacketConn:   pc,
		readDeadline: readDeadline{timer: MakePipeDeadline()},
		resultCh:     make(chan *readResult, 1),
	}
	npc.resultCh <- nil
	if enhancePC, isEnhance := pc.(packet.EnhancePacketConn); isEnhance {
		epc := &EnhancePacketConn{
			NetPacketConn: npc,
			enhancePacketConn: enhancePacketConn{
				netPacketConn:     npc,
				enhancePacketConn: enhancePC,
			},
		}
		if singPC, isSingPC := pc.(packet.SingPacketConn); isSingPC {
			return &EnhanceSingPacketConn{
				EnhancePacketConn: epc,
				singPacketConn: singPacketConn{
					netPacketConn:  npc,
					singPacketConn: singPC,
				},
			}
		}
		return epc
	}
	if singPC, isSingPC := pc.(packet.SingPacketConn); isSingPC {
		return &SingPacketConn{
			NetPacketConn: npc,
			singPacketConn: singPacketConn{
				netPacketConn:  npc,
				singPacketConn: singPC,
			},
		}
	}
	return npc
}

// All packet APIs share one pending datagram. A timed-out reader can be
// replaced by a different API before the underlying read completes.
func (c *NetPacketConn) nextRead() (result *readResult, start bool) {
	select {
	case result = <-c.resultCh:
	case <-c.timer.Wait():
		return &readResult{err: os.ErrDeadlineExceeded}, false
	}
	if result != nil {
		c.resultCh <- nil
		return result, false
	}

	if c.beginRead() {
		// Keep the slot until the background reader publishes its result.
		return nil, true
	}
	c.resultCh <- nil
	return nil, false
}

func (c *NetPacketConn) ReadFrom(p []byte) (n int, addr net.Addr, err error) {
	for {
		result, start := c.nextRead()
		if start {
			go c.pipeReadFrom(len(p))
			continue
		}
		if result == nil {
			defer c.endRead()
			return c.PacketConn.ReadFrom(p)
		}
		n = copy(p, result.data)
		if result.put != nil {
			result.put()
		}
		return n, result.addr, result.err
	}
}

func (c *NetPacketConn) pipeReadFrom(size int) {
	buffer := make([]byte, size)
	n, addr, err := c.PacketConn.ReadFrom(buffer)
	c.resultCh <- &readResult{data: buffer[:n], addr: addr, err: err}
}

func (c *NetPacketConn) SetDeadline(t time.Time) error {
	if c.set(t) {
		return c.PacketConn.SetDeadline(t)
	}
	return c.PacketConn.SetWriteDeadline(t)
}

func (c *NetPacketConn) SetReadDeadline(t time.Time) error {
	if c.set(t) {
		return c.PacketConn.SetReadDeadline(t)
	}
	return nil
}

func (c *NetPacketConn) ReaderReplaceable() bool {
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

func (c *NetPacketConn) WriterReplaceable() bool {
	return true
}

func (c *NetPacketConn) Upstream() any {
	return c.PacketConn
}

func (c *NetPacketConn) NeedAdditionalReadDeadline() bool {
	return false
}
