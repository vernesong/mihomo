package deadline

import (
	"net"

	"github.com/metacubex/mihomo/common/net/packet"
)

type EnhancePacketConn struct {
	*NetPacketConn
	enhancePacketConn
}

var _ packet.EnhancePacketConn = (*EnhancePacketConn)(nil)

func NewEnhancePacketConn(pc packet.EnhancePacketConn) packet.EnhancePacketConn {
	return NewNetPacketConn(pc).(packet.EnhancePacketConn)
}

type enhancePacketConn struct {
	netPacketConn     *NetPacketConn
	enhancePacketConn packet.EnhancePacketConn
}

func (c *enhancePacketConn) WaitReadFrom() (data []byte, put func(), addr net.Addr, err error) {
	for {
		result, start := c.netPacketConn.nextRead()
		if start {
			go c.pipeWaitReadFrom()
			continue
		}
		if result == nil {
			defer c.netPacketConn.endRead()
			return c.enhancePacketConn.WaitReadFrom()
		}
		return result.data, result.put, result.addr, result.err
	}
}

func (c *enhancePacketConn) pipeWaitReadFrom() {
	data, put, addr, err := c.enhancePacketConn.WaitReadFrom()
	c.netPacketConn.resultCh <- &readResult{data: data, put: put, addr: addr, err: err}
}
