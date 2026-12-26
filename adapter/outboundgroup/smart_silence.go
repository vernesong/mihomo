package outboundgroup

import (
	"context"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/metacubex/mihomo/common/atomic"
	"github.com/metacubex/mihomo/common/callback"
	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
)

// Outbounds without a handshake of their own report a successful dial as soon as
// the server accepts the connection. A node that then drops the data can only be
// noticed by the missing answer, and neither end may close such a connection.
const (
	silenceGrace         = stalledConnectionGrace + time.Second // unanswered for this long is suspicious
	silenceMinEvidence   = 2 * time.Second                      // a client that gave up earlier proves nothing
	silenceCheckInterval = 30 * time.Second                     // between two checks of one node
	silenceRecheckMin    = 15 * time.Second
	silenceRecheckMax    = 5 * time.Minute

	// A client that keeps its port also keeps its UDP session, however long it
	// gets no answer. One-way traffic is legal, so only persistent senders count.
	silenceUDPNodeDown = 10 * time.Second
	silenceUDPLimit    = 3 * time.Minute
	silenceUDPPackets  = 30
)

type silentNode struct {
	answered atomic.Int64 // unix nano of the last first answer over TCP

	mu         sync.Mutex
	checkedAt  time.Time
	dead       bool
	rechecking bool
}

func (s *Smart) silenceState(proxy C.Proxy) *silentNode {
	node, _ := s.silentNodes.LoadOrStoreFn(proxy.Name(), func() *silentNode { return &silentNode{} })
	return node
}

func (s *Smart) watchesSilence(proxy C.Proxy, metadata *C.Metadata) bool {
	switch proxy.Type() {
	case C.Direct, C.Compatible, C.Reject, C.RejectDrop, C.Pass, C.Dns:
		return false
	}
	return s.testUrl != "" && (s.testUrlHost == "" || !strings.EqualFold(metadata.Host, s.testUrlHost))
}

// checkSilentNode health checks a node that left a connection unanswered since the
// given time, and reports whether that took the node out of service. The missing
// answer alone is no proof: the destination may be slow, down or one-way.
func (s *Smart) checkSilentNode(proxy C.Proxy, since time.Time) bool {
	node := s.silenceState(proxy)
	node.mu.Lock()
	defer node.mu.Unlock()

	if s.pinClosed.Load() || node.answered.Load() > since.UnixNano() {
		return false
	}
	if !node.checkedAt.IsZero() && time.Since(node.checkedAt) < silenceCheckInterval {
		return node.dead && !proxy.AliveForTestUrl(s.testUrl)
	}
	// An earlier check may only have failed because of the test URL.
	if !proxy.AliveForTestUrl(s.testUrl) || !s.containsMember(proxy) {
		return false
	}
	node.dead = !s.testNode(proxy)
	node.checkedAt = time.Now()
	if node.dead {
		log.Warnln("[Smart] Group: [%s] - Node: [%s] accepts connections but does not answer, avoided until it passes the health check", s.Name(), proxy.Name())
		if !node.rechecking && s.ctx != nil {
			node.rechecking = true
			go s.recheckSilentNode(proxy, node)
		}
	}
	return node.dead
}

func (s *Smart) testNode(proxy C.Proxy) bool {
	expected, _ := utils.NewUnsignedRanges[uint16](s.expectedStatus)
	// Not bound to the group: a reload would cancel the test, which counts as failed.
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(s.testTimeout)*time.Millisecond)
	defer cancel()
	_, _ = proxy.URLTest(ctx, s.testUrl, expected)
	return proxy.AliveForTestUrl(s.testUrl)
}

// recheckSilentNode brings the node back. The next regular health check can be
// minutes away, and there is none at all without an interval.
func (s *Smart) recheckSilentNode(proxy C.Proxy, node *silentNode) {
	defer func() {
		node.mu.Lock()
		node.rechecking = false
		node.mu.Unlock()
	}()
	delay := silenceRecheckMin
	timer := time.NewTimer(delay)
	defer timer.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-timer.C:
		}
		if !s.containsMember(proxy) || proxy.AliveForTestUrl(s.testUrl) || s.testNode(proxy) {
			return
		}
		if delay *= 2; delay > silenceRecheckMax {
			delay = silenceRecheckMax
		}
		timer.Reset(delay)
	}
}

// markSilentTarget avoids the node for this target, like a connection that was
// closed without an answer does. A TLS server always answers at once.
func (s *Smart) markSilentTarget(metadata *C.Metadata, proxy C.Proxy) {
	release, current := s.holdMemberFeedback(proxy)
	if !current {
		return
	}
	defer release()
	if s.manualSelection.Load().name != "" {
		return
	}
	state := s.readTargetState(metadata, proxy.Name())
	if state.blocked || state.failNodes[proxy.Name()] != 0 {
		return
	}
	s.markNodeFailure(metadata, proxy.Name(), true, true, blockCodeStalled, stalledProbeTTL)
	log.Debugln("[Smart] Connection Group: [%s] - Node: [%s] - Host: [%s] avoided for [%s]: [no response]", s.Name(), proxy.Name(), metadata.Host, stalledProbeTTL)
}

// silenceWatch follows one TCP connection from its first payload to its first answer.
type silenceWatch struct {
	s      *Smart
	proxy  C.Proxy
	conn   C.Conn
	node   *silentNode
	target *C.Metadata // set if a missing answer also counts against the target

	mu    sync.Mutex
	start time.Time
	timer *time.Timer
	done  bool
}

func (s *Smart) watchSilence(c C.Conn, proxy C.Proxy, metadata *C.Metadata) (C.Conn, func(err error)) {
	if !s.watchesSilence(proxy, metadata) {
		return c, func(error) {}
	}
	w := &silenceWatch{s: s, proxy: proxy, conn: c, node: s.silenceState(proxy)}
	// The tunnel hides a host that comes from the hosts file while dialing.
	ipOnly := metadata.Host == "" && metadata.DNSMode != C.DNSHosts
	if metadata.WildcardTarget != "" && (metadata.DstPort == 443 || ipOnly) {
		w.target = metadata.Clone()
	}
	c = callback.NewFirstPayloadCallBackConn(c, w.sent)
	return callback.NewCloseCallbackConn(c, w.closed), w.read
}

func (w *silenceWatch) sent() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.done {
		w.start = time.Now()
		w.timer = time.AfterFunc(silenceGrace, w.expired)
	}
}

// finish ends the watch and reports since when it had been waiting.
func (w *silenceWatch) finish() (since time.Time, waiting bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	waiting = !w.done && w.timer != nil
	w.done = true
	if w.timer != nil {
		w.timer.Stop()
	}
	return w.start, waiting
}

func (w *silenceWatch) read(err error) {
	if err == nil {
		w.node.answered.Store(time.Now().UnixNano())
	}
	w.finish()
}

func (w *silenceWatch) closed() {
	if since, waiting := w.finish(); waiting && time.Since(since) >= silenceMinEvidence {
		go w.s.checkSilentNode(w.proxy, since)
	}
}

func (w *silenceWatch) expired() {
	w.mu.Lock()
	since, done := w.start, w.done
	w.mu.Unlock()
	if done {
		return
	}
	if w.target != nil {
		w.s.markSilentTarget(w.target, w.proxy)
	}
	if w.s.checkSilentNode(w.proxy, since) {
		if _, waiting := w.finish(); waiting {
			// The client can retry at once instead of waiting for its own timeout.
			_ = w.conn.Close()
		}
	}
}

// silencePacketConn ends a UDP session that can't get an answer any more. The next
// packet of the client then opens a new one through the current selection.
type silencePacketConn struct {
	C.PacketConn
	s       *Smart
	proxy   C.Proxy
	alive   bool   // the node was usable when the session started
	noReply func() // lets later sessions try another member, may be nil

	start    atomic.Int64
	answered atomic.Int64
	sent     atomic.Int64 // since the last answer
	checked  atomic.Int64 // when the silence last had the node checked
	writing  atomic.Int64 // when the pending write began, 0 without one

	armed  bool // only used by the writer
	mu     sync.Mutex
	timer  *time.Timer
	closed bool

	closeOnce sync.Once
	closeErr  error
}

func (s *Smart) watchPacketSilence(pc C.PacketConn, proxy C.Proxy, metadata *C.Metadata, noReply func()) C.PacketConn {
	if !s.watchesSilence(proxy, metadata) {
		return pc
	}
	return &silencePacketConn{PacketConn: pc, s: s, proxy: proxy, alive: proxy.AliveForTestUrl(s.testUrl), noReply: noReply}
}

func (c *silencePacketConn) WriteTo(b []byte, addr net.Addr) (int, error) {
	now := time.Now()
	c.arm()
	c.writing.Store(now.UnixNano())
	n, err := c.PacketConn.WriteTo(b, addr)
	c.writing.Store(0)
	if err == nil {
		c.onSent(now)
	}
	return n, err
}

func (c *silencePacketConn) onSent(now time.Time) {
	sent := c.sent.Add(1)
	if c.start.CompareAndSwap(0, now.UnixNano()) {
		return
	}
	last := c.answered.Load()
	if last == 0 {
		last = c.start.Load()
	}
	silent := time.Duration(now.UnixNano() - last)
	switch {
	case silent < silenceUDPNodeDown:
	case silent >= silenceUDPLimit && sent >= silenceUDPPackets:
		if c.noReply != nil {
			c.noReply()
		}
		_ = c.Close()
	case !c.proxy.AliveForTestUrl(c.s.testUrl):
		if c.alive {
			_ = c.Close()
		}
	case sent >= 3:
		// The session worked before, so its first answer says nothing any more. Only
		// recent TCP answers clear the node: one just before it failed must not.
		checked := c.checked.Load()
		if now.UnixNano()-checked >= int64(silenceUDPNodeDown) && c.checked.CompareAndSwap(checked, now.UnixNano()) {
			go c.s.checkSilentNode(c.proxy, now.Add(-silenceUDPNodeDown))
		}
	}
}

// arm starts the timer with the first packet.
func (c *silencePacketConn) arm() {
	if c.armed {
		return
	}
	c.armed = true
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.closed {
		c.timer = time.AfterFunc(silenceGrace, func() {
			c.unanswered()
			c.watchWrite()
		})
	}
}

// watchWrite covers outbounds that send in step with the server, like xhttp
// packet-up. Their write hangs when the node drops the data, so that no further
// packet gets counted.
func (c *silencePacketConn) watchWrite() {
	now := time.Now()
	if began := c.writing.Load(); began != 0 {
		pending := time.Duration(now.UnixNano() - began)
		if pending >= silenceUDPLimit || pending >= silenceUDPNodeDown &&
			(c.alive && !c.proxy.AliveForTestUrl(c.s.testUrl) || c.s.checkSilentNode(c.proxy, now.Add(-silenceUDPNodeDown))) {
			_ = c.Close()
			return
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.closed {
		c.timer = time.AfterFunc(silenceUDPNodeDown/2, c.watchWrite)
	}
}

func (c *silencePacketConn) unanswered() {
	if c.answered.Load() != 0 || c.sent.Load() < 2 {
		return
	}
	if c.s.checkSilentNode(c.proxy, time.Unix(0, c.start.Load())) {
		if c.answered.Load() == 0 {
			_ = c.Close()
		}
	} else if c.noReply != nil && c.answered.Load() == 0 && c.sent.Load() >= 3 {
		c.noReply()
	}
}

func (c *silencePacketConn) onAnswer() {
	c.answered.Store(time.Now().UnixNano())
	c.sent.Store(0)
}

func (c *silencePacketConn) ReadFrom(b []byte) (n int, addr net.Addr, err error) {
	n, addr, err = c.PacketConn.ReadFrom(b)
	if err == nil {
		c.onAnswer()
	}
	return
}

func (c *silencePacketConn) WaitReadFrom() (data []byte, put func(), addr net.Addr, err error) {
	data, put, addr, err = c.PacketConn.WaitReadFrom()
	if err == nil {
		c.onAnswer()
	}
	return
}

func (c *silencePacketConn) Close() error {
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		if c.timer != nil {
			c.timer.Stop()
		}
		c.mu.Unlock()
		c.closeErr = c.PacketConn.Close()
	})
	return c.closeErr
}

func (c *silencePacketConn) Upstream() any {
	return c.PacketConn
}
