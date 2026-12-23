package outboundgroup

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/smart"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
	"github.com/stretchr/testify/require"
)

const pendingSourcePort = 55800

type pinDialGate struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
	err     error
}

func newPinDialGate(err error) *pinDialGate {
	return &pinDialGate{entered: make(chan struct{}), release: make(chan struct{}), err: err}
}

type pinTestProxy struct {
	*lifecycleProxy
	gate      *pinDialGate
	available atomic.Bool
	delay     atomic.Uint32
	lazy      bool
}

func newPinTestProxy(name byte) *pinTestProxy {
	proxy := &pinTestProxy{lifecycleProxy: newLifecycleProxy(name)}
	proxy.available.Store(true)
	return proxy
}

func (p *pinTestProxy) AliveForTestUrl(string) bool { return p.available.Load() }

func (p *pinTestProxy) LastDelayForTestUrl(string) uint16 { return uint16(p.delay.Load()) }

func (p *pinTestProxy) DialContext(ctx context.Context, metadata *C.Metadata) (C.Conn, error) {
	if p.gate != nil && metadata.SrcPort == pendingSourcePort {
		p.gate.once.Do(func() { close(p.gate.entered) })
		select {
		case <-p.gate.release:
			if p.gate.err != nil {
				return nil, p.gate.err
			}
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	conn, err := p.lifecycleProxy.DialContext(ctx, metadata)
	if p.lazy && err == nil {
		return &pinTestLazyConn{Conn: conn}, nil
	}
	return conn, err
}

type pinTestLazyConn struct {
	C.Conn
	written bool
}

func (c *pinTestLazyConn) NeedHandshake() bool { return !c.written }

func (c *pinTestLazyConn) Write(data []byte) (int, error) {
	c.written = true
	return c.Conn.Write(data)
}

type pinDialResult struct {
	conn C.Conn
	err  error
}

func startPendingPinDial(t *testing.T, group *Smart, gate *pinDialGate) <-chan pinDialResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), lifecycleTimeout)
	t.Cleanup(cancel)
	results := make(chan pinDialResult, 1)
	meta := lifecycleDestination(8443)
	meta.SrcPort = pendingSourcePort
	go func() {
		conn, err := group.DialContext(ctx, meta)
		results <- pinDialResult{conn, err}
	}()
	select {
	case <-gate.entered:
	case <-ctx.Done():
		t.Fatal("old dial never entered the node")
	}
	return results
}

func finishPendingPinDial(t *testing.T, gate *pinDialGate, results <-chan pinDialResult) pinDialResult {
	t.Helper()
	close(gate.release)
	select {
	case result := <-results:
		if result.conn != nil {
			t.Cleanup(func() { _ = result.conn.Close() })
		}
		return result
	case <-time.After(lifecycleTimeout):
		t.Fatal("old dial did not return after release")
		return pinDialResult{}
	}
}

func expectPinTCPRoute(t *testing.T, group *Smart, port uint16, route byte) {
	t.Helper()
	expectPinTCPWithMetadata(t, group, lifecycleDestination(port), route)
}

func expectPinTCPWithMetadata(t *testing.T, group *Smart, metadata *C.Metadata, route byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), lifecycleTimeout)
	defer cancel()
	conn, err := group.DialContext(ctx, metadata)
	require.NoError(t, err, "new physical connection must open while other dials are pending")
	defer conn.Close()
	require.NoError(t, conn.SetDeadline(time.Now().Add(lifecycleTimeout)))
	requireLifecycleTCP(t, conn, route, 1)
}

func TestSmartPinDelayedSuccessReturnsItsConnWithoutReplacingPin(t *testing.T) {
	a, b := newPinTestProxy('A'), newPinTestProxy('B')
	a.gate = newPinDialGate(nil)
	group := newLifecycleSmart(t, a, b)

	older := startPendingPinDial(t, group, a.gate)
	a.available.Store(false)
	expectPinTCPRoute(t, group, 8443, 'B')
	a.available.Store(true)

	result := finishPendingPinDial(t, a.gate, older)
	require.NoError(t, result.err)
	require.NotNil(t, result.conn)
	require.NoError(t, result.conn.SetDeadline(time.Now().Add(lifecycleTimeout)))
	requireLifecycleTCP(t, result.conn, 'A', 1)
	expectPinTCPRoute(t, group, 8443, 'B')
	requireLifecycleTCP(t, result.conn, 'A', 2)
}

func TestSmartPinDelayedFailureDoesNotRemoveNewWinner(t *testing.T) {
	a, b := newPinTestProxy('A'), newPinTestProxy('B')
	a.gate = newPinDialGate(lifecycleDialError)
	group := newLifecycleSmart(t, a, b)
	expectPinTCPRoute(t, group, 8443, 'A')

	older := startPendingPinDial(t, group, a.gate)
	a.available.Store(false)
	expectPinTCPRoute(t, group, 8443, 'B')
	a.available.Store(true)

	result := finishPendingPinDial(t, a.gate, older)
	require.ErrorIs(t, result.err, lifecycleDialError)
	expectPinTCPRoute(t, group, 8443, 'B')
}

type pinTestProvider struct {
	P.ProxyProvider
	mu        sync.RWMutex
	proxies   []C.Proxy
	version   uint32
	afterRead func()
}

func (p *pinTestProvider) Proxies() []C.Proxy {
	p.mu.RLock()
	proxies := p.proxies
	p.mu.RUnlock()
	if p.afterRead != nil {
		p.afterRead()
	}
	return proxies
}

func (p *pinTestProvider) Version() uint32 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.version
}

func (p *pinTestProvider) replace(proxies ...C.Proxy) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.proxies = proxies
	p.version++
}

func TestSmartPinSameNameReplacementRejectsOldFailure(t *testing.T) {
	old := newPinTestProxy('A')
	old.gate = newPinDialGate(lifecycleDialError)
	group := newLifecycleSmart(t, old)
	provider := &pinTestProvider{ProxyProvider: group.GroupBase.providers[0]}
	provider.replace(old)
	group.GroupBase.providers = []P.ProxyProvider{provider}
	expectPinTCPRoute(t, group, 8443, 'A')
	pending := startPendingPinDial(t, group, old.gate)

	b, replacement := newPinTestProxy('B'), newPinTestProxy('A')
	replacement.route = 'N'
	b.available.Store(false)
	provider.replace(b, replacement)
	expectPinTCPRoute(t, group, 8443, 'N')
	b.available.Store(true)

	result := finishPendingPinDial(t, old.gate, pending)
	require.ErrorIs(t, result.err, lifecycleDialError)
	expectPinTCPRoute(t, group, 8443, 'N')
}

func TestSmartPinMembershipRetriesWhenProviderChangesDuringSnapshot(t *testing.T) {
	first, next := newPinTestProxy('A'), newPinTestProxy('A')
	group := newLifecycleSmart(t, first)
	gate := newPinDialGate(nil)
	provider := &pinTestProvider{ProxyProvider: group.GroupBase.providers[0], afterRead: func() {
		gate.once.Do(func() {
			close(gate.entered)
			<-gate.release
		})
	}}
	group.GroupBase.providers = []P.ProxyProvider{provider}
	provider.replace(first)

	result := make(chan []C.Proxy, 1)
	go func() { result <- group.GetProxies(false) }()
	select {
	case <-gate.entered:
	case <-time.After(lifecycleTimeout):
		close(gate.release)
		t.Fatal("provider snapshot did not start")
	}
	provider.replace(next)
	close(gate.release)
	select {
	case proxies := <-result:
		require.Len(t, proxies, 1)
		require.Same(t, next, proxies[0])
	case <-time.After(lifecycleTimeout):
		t.Fatal("provider snapshot did not finish")
	}
}

func TestSmartPinSeparatesPortsWithinOneTarget(t *testing.T) {
	a, b := newPinTestProxy('A'), newPinTestProxy('B')
	group := newLifecycleSmart(t, a, b)

	expectPinTCPRoute(t, group, 8443, 'A')
	a.available.Store(false)
	expectPinTCPRoute(t, group, 9443, 'B')
	a.available.Store(true)

	expectPinTCPRoute(t, group, 8443, 'A')
	expectPinTCPRoute(t, group, 9443, 'B')
}

func TestSmartPinSeparatesTCPAndUDPForSameEndpoint(t *testing.T) {
	a, b := newPinTestProxy('A'), newPinTestProxy('B')
	group := newLifecycleSmart(t, a, b)
	expectPinTCPRoute(t, group, 8443, 'A')
	a.available.Store(false)

	meta := lifecycleDestination(8443)
	meta.NetWork = C.UDP
	ctx, cancel := context.WithTimeout(context.Background(), lifecycleTimeout)
	defer cancel()
	packet, err := group.ListenPacketContext(ctx, meta)
	require.NoError(t, err)
	defer packet.Close()
	require.Equal(t, C.Chain{b.Name(), group.Name()}, packet.Chains())

	a.available.Store(true)
	expectPinTCPRoute(t, group, 8443, 'A')
	nextMeta := lifecycleDestination(8443)
	nextMeta.NetWork = C.UDP
	next, err := group.ListenPacketContext(ctx, nextMeta)
	require.NoError(t, err)
	defer next.Close()
	require.Equal(t, C.Chain{b.Name(), group.Name()}, next.Chains())
}

func TestSmartPinLazyTCPConfirmsOnlyAfterFirstWrite(t *testing.T) {
	a, b := newPinTestProxy('A'), newPinTestProxy('B')
	a.lazy = true
	group := newLifecycleSmart(t, a, b)

	ctx, cancel := context.WithTimeout(context.Background(), lifecycleTimeout)
	defer cancel()
	conn, err := group.DialContext(ctx, lifecycleDestination(8443))
	require.NoError(t, err)
	defer conn.Close()
	require.NoError(t, conn.SetDeadline(time.Now().Add(lifecycleTimeout)))
	// Change the ranking while the still-healthy A handle has not handshaken.
	// An early confirmation of A would prevent the next dial from using B.
	a.delay.Store(20)
	b.delay.Store(1)
	expectPinTCPRoute(t, group, 8443, 'B')
	a.delay.Store(1)
	b.delay.Store(20)
	requireLifecycleTCP(t, conn, 'A', 1)
	expectPinTCPRoute(t, group, 8443, 'B')
}

func TestSmartPinPreservesRuleIdentityThroughASNPreview(t *testing.T) {
	a, b := newPinTestProxy('A'), newPinTestProxy('B')
	group := newLifecycleSmart(t, a, b)
	group.preferASN = true
	group.ruleCountCache.Store("collection-a", smart.BroadRuleCount)
	group.ruleCountCache.Store("collection-b", smart.BroadRuleCount)

	target := func(rule string) *C.Metadata {
		meta := lifecycleDestination(8443)
		meta.SmartTarget = rule
		meta.DstIPASN = "64496 Documentation"
		return meta
	}
	first := target("RuleSet [collection-a]")
	require.Same(t, a, group.Unwrap(first, false))
	require.Equal(t, "64496", first.SmartTarget)
	expectPinTCPWithMetadata(t, group, first, 'A')

	a.delay.Store(20)
	b.delay.Store(1)
	second := target("RuleSet [collection-b]")
	require.Same(t, b, group.Unwrap(second, false))
	require.Equal(t, "64496", second.SmartTarget)
	expectPinTCPWithMetadata(t, group, second, 'B')

	firstAgain := target("RuleSet [collection-a]")
	require.Same(t, a, group.Unwrap(firstAgain, false))
	expectPinTCPWithMetadata(t, group, firstAgain, 'A')
}
