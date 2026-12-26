package deadline

import (
	"io"

	"github.com/metacubex/mihomo/common/net/packet"

	"github.com/metacubex/sing/common/buf"
	"github.com/metacubex/sing/common/bufio"
	M "github.com/metacubex/sing/common/metadata"
	N "github.com/metacubex/sing/common/network"
)

type SingPacketConn struct {
	*NetPacketConn
	singPacketConn
}

var _ packet.SingPacketConn = (*SingPacketConn)(nil)

func NewSingPacketConn(pc packet.SingPacketConn) packet.SingPacketConn {
	return NewNetPacketConn(pc).(packet.SingPacketConn)
}

type EnhanceSingPacketConn struct {
	*EnhancePacketConn
	singPacketConn
}

func NewEnhanceSingPacketConn(pc packet.EnhanceSingPacketConn) packet.EnhanceSingPacketConn {
	return NewNetPacketConn(pc).(packet.EnhanceSingPacketConn)
}

var _ packet.EnhanceSingPacketConn = (*EnhanceSingPacketConn)(nil)

type singPacketConn struct {
	netPacketConn  *NetPacketConn
	singPacketConn packet.SingPacketConn
}

func (c *singPacketConn) ReadPacket(buffer *buf.Buffer) (destination M.Socksaddr, err error) {
	for {
		result, start := c.netPacketConn.nextRead()
		if start {
			go c.pipeReadPacket(buffer.FreeLen())
			continue
		}
		if result == nil {
			defer c.netPacketConn.endRead()
			return c.singPacketConn.ReadPacket(buffer)
		}
		return result.copyPacket(buffer)
	}
}

func (r *readResult) copyPacket(buffer *buf.Buffer) (M.Socksaddr, error) {
	if r.put != nil {
		defer r.put()
	}
	n, err := buffer.Write(r.data)
	if r.err != nil {
		err = r.err
	} else if n != len(r.data) {
		err = io.ErrShortBuffer
	}
	return M.SocksaddrFromNet(r.addr), err
}

func (c *singPacketConn) pipeReadPacket(pLen int) {
	buffer := buf.NewSize(pLen)
	destination, err := c.singPacketConn.ReadPacket(buffer)
	c.netPacketConn.resultCh <- &readResult{data: buffer.Bytes(), put: buffer.Release, addr: destination, err: err}
}

func (c *singPacketConn) WritePacket(buffer *buf.Buffer, destination M.Socksaddr) error {
	return c.singPacketConn.WritePacket(buffer, destination)
}

func (c *singPacketConn) CreateReadWaiter() (N.PacketReadWaiter, bool) {
	prw, isReadWaiter := bufio.CreatePacketReadWaiter(c.singPacketConn)
	if isReadWaiter {
		return &singPacketReadWaiter{
			netPacketConn:    c.netPacketConn,
			packetReadWaiter: prw,
		}, true
	}
	return nil, false
}

var _ N.PacketReadWaiter = (*singPacketReadWaiter)(nil)

type singPacketReadWaiter struct {
	netPacketConn    *NetPacketConn
	packetReadWaiter N.PacketReadWaiter
	options          N.ReadWaitOptions
}

func (c *singPacketReadWaiter) InitializeReadWaiter(options N.ReadWaitOptions) (needCopy bool) {
	c.options = options
	return c.packetReadWaiter.InitializeReadWaiter(options)
}

func (c *singPacketReadWaiter) WaitReadPacket() (buffer *buf.Buffer, destination M.Socksaddr, err error) {
	for {
		result, start := c.netPacketConn.nextRead()
		if start {
			go c.pipeWaitReadPacket()
			continue
		}
		if result == nil {
			defer c.netPacketConn.endRead()
			return c.packetReadWaiter.WaitReadPacket()
		}
		if result.waitBuffer != nil {
			return result.waitBuffer, M.SocksaddrFromNet(result.addr), result.err
		}
		if result.err != nil && len(result.data) == 0 {
			if result.put != nil {
				result.put()
			}
			return nil, M.SocksaddrFromNet(result.addr), result.err
		}
		buffer = c.options.NewPacketBuffer()
		destination, err = result.copyPacket(buffer)
		c.options.PostReturn(buffer)
		return
	}
}

func (c *singPacketReadWaiter) pipeWaitReadPacket() {
	buffer, destination, err := c.packetReadWaiter.WaitReadPacket()
	result := &readResult{waitBuffer: buffer, addr: destination, err: err}
	if buffer != nil {
		result.data = buffer.Bytes()
		result.put = buffer.Release
	}
	c.netPacketConn.resultCh <- result
}

func (c *singPacketReadWaiter) Upstream() any {
	return c.packetReadWaiter
}
