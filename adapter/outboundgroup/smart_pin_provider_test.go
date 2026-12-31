package outboundgroup

import (
	"context"
	"io"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter/outbound"
	"github.com/metacubex/mihomo/adapter/provider"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/tunnel/statistic"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newSameNameProviderSmart(t *testing.T, first, second C.Proxy) *Smart {
	t.Helper()
	require.NotSame(t, first, second)
	require.Equal(t, first.Name(), second.Name())
	group := newLifecycleSmart(t, first)
	proxies := []C.Proxy{second}
	health := provider.NewHealthCheck(proxies, "", 0, 0, false, nil)
	other, err := provider.NewCompatibleProvider(t.Name()+"-other", proxies, health)
	require.NoError(t, err)
	t.Cleanup(func() { _ = other.Close() })
	group.providers = append(group.providers, other)
	return group
}

func TestSmartPinKeepsSameNameProviderTCP(t *testing.T) {
	a, b := newLifecycleProxy('N'), newLifecycleProxy('N')
	a.route, b.route = 'A', 'B'
	group := newSameNameProviderSmart(t, a, b)
	destination := func() *C.Metadata { return lifecycleDestination(8443) }

	old := dialLifecycleTCP(t, group, destination(), a.Name())
	id := old.ID()
	requireLifecycleTCP(t, old, 'A', 1)

	assert.Same(t, a, group.Unwrap(destination(), false))
	next := dialLifecycleTCP(t, group, destination(), a.Name())
	require.NotEqual(t, id, next.ID())
	requireLifecycleTCP(t, next, 'A', 1)
	assertLifecycleTCPContinues(t, old, id, 'A', 2)
}

type sameNameUDPProxy struct {
	*lifecycleProxy
	relay   *net.UDPAddr
	enabled atomic.Bool
}

type sameNameUDPConn struct {
	*net.UDPConn
	relay *net.UDPAddr
}

func (c *sameNameUDPConn) WriteTo(p []byte, _ net.Addr) (int, error) {
	return c.UDPConn.WriteToUDP(p, c.relay)
}

func newSameNameUDPProxy(t *testing.T, marker byte) *sameNameUDPProxy {
	t.Helper()
	relay, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	done := make(chan struct{})
	go func() {
		defer close(done)
		var data [1]byte
		for {
			n, client, err := relay.ReadFromUDP(data[:])
			if err != nil {
				return
			}
			if n == 1 {
				_, _ = relay.WriteToUDP([]byte{marker, data[0]}, client)
			}
		}
	}()
	t.Cleanup(func() {
		_ = relay.Close()
		<-done
	})
	p := &sameNameUDPProxy{lifecycleProxy: newLifecycleProxy('N'), relay: relay.LocalAddr().(*net.UDPAddr)}
	p.enabled.Store(true)
	return p
}

func (p *sameNameUDPProxy) SupportUDP() bool { return p.enabled.Load() }

func (p *sameNameUDPProxy) ListenPacketContext(context.Context, *C.Metadata) (C.PacketConn, error) {
	socket, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		return nil, err
	}
	return outbound.NewPacketConn(&sameNameUDPConn{UDPConn: socket, relay: p.relay}, p.base), nil
}

func TestSmartPinKeepsSameNameProviderUDP(t *testing.T) {
	a, b := newSameNameUDPProxy(t, 'A'), newSameNameUDPProxy(t, 'B')
	group := newSameNameProviderSmart(t, a, b)
	destination := func() *C.Metadata {
		m := lifecycleDestination(8443)
		m.NetWork = C.UDP
		m.DstIP = netip.MustParseAddr("127.0.0.1")
		return m
	}
	open := func() interface {
		net.PacketConn
		statistic.Tracker
	} {
		m := destination()
		ctx, cancel := context.WithTimeout(context.Background(), lifecycleTimeout)
		defer cancel()
		packet, err := group.ListenPacketContext(ctx, m)
		require.NoError(t, err)
		tracker := statistic.NewUDPTracker(packet, statistic.DefaultManager, m, nil, 0, 0, false)
		t.Cleanup(func() { _ = tracker.Close() })
		require.NoError(t, tracker.SetDeadline(time.Now().Add(lifecycleTimeout)))
		require.Equal(t, C.Chain{a.Name(), group.Name()}, tracker.Chains())
		return tracker
	}
	exchange := func(conn net.PacketConn, marker, seq byte) {
		_, err := conn.WriteTo([]byte{seq}, destination().UDPAddr())
		require.NoError(t, err)
		var reply [2]byte
		n, _, err := conn.ReadFrom(reply[:])
		require.NoError(t, err)
		require.Equal(t, len(reply), n)
		require.Equal(t, [2]byte{marker, seq}, reply)
	}

	old := open()
	id := old.ID()
	exchange(old, 'A', 1)
	assert.Same(t, a, group.Unwrap(destination(), false))
	next := open()
	require.NotEqual(t, id, next.ID())
	exchange(next, 'A', 2)

	// A is still a member, but is no longer suitable for a new UDP association.
	a.enabled.Store(false)
	require.Same(t, b, group.Unwrap(destination(), false))
	fallback := open()
	exchange(fallback, 'B', 3)
	require.Same(t, old, statistic.DefaultManager.Get(id))
	exchange(old, 'A', 4)
}

type sameNameTCPProxy struct {
	*lifecycleProxy
	listener *net.TCPListener
}

func newSameNameTCPProxy(t *testing.T, marker byte) *sameNameTCPProxy {
	t.Helper()
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	done := make(chan struct{})
	var handlers sync.WaitGroup
	go func() {
		defer close(done)
		for {
			peer, err := listener.AcceptTCP()
			if err != nil {
				return
			}
			handlers.Add(1)
			go func() {
				defer handlers.Done()
				defer peer.Close()
				var request [1]byte
				for seq := byte(1); ; seq++ {
					if _, err := io.ReadFull(peer, request[:]); err != nil || request[0] != seq {
						return
					}
					if _, err := peer.Write([]byte{marker, seq}); err != nil {
						return
					}
				}
			}()
		}
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		<-done
		handlers.Wait()
	})
	return &sameNameTCPProxy{lifecycleProxy: newLifecycleProxy('N'), listener: listener}
}

func (p *sameNameTCPProxy) DialContext(ctx context.Context, _ *C.Metadata) (C.Conn, error) {
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp4", p.listener.Addr().String())
	if err != nil {
		p.failCount.Add(1)
		return nil, err
	}
	return outbound.NewConn(conn, p), nil
}

func TestSmartPinSameNameProviderDialFailure(t *testing.T) {
	a, b := newSameNameTCPProxy(t, 'A'), newSameNameTCPProxy(t, 'B')
	group := newSameNameProviderSmart(t, a, b)
	group.maxFailedTimes = 8
	destination := func() *C.Metadata { return lifecycleDestination(8443) }

	old := dialLifecycleTCP(t, group, destination(), a.Name())
	id := old.ID()
	requireLifecycleTCP(t, old, 'A', 1)
	// Refuse new dials to A at the TCP listener. Its accepted socket stays open.
	require.NoError(t, a.listener.Close())
	ctx, cancel := context.WithTimeout(context.Background(), lifecycleTimeout)
	defer cancel()
	conn, err := group.DialContext(ctx, destination())
	if conn != nil {
		_ = conn.Close()
	}
	var dialErr *net.OpError
	require.ErrorAs(t, err, &dialErr)
	require.Positive(t, a.failCount.Load(), "the pinned outbound must actually attempt the dial")
	require.Nil(t, group.planProxies(destination(), false, false).pinnedProxy(), "the refused dial invalidates its pin")

	next := dialLifecycleTCP(t, group, destination(), b.Name())
	require.NotEqual(t, id, next.ID())
	requireLifecycleTCP(t, next, 'B', 1)
	require.Same(t, b, group.planProxies(destination(), false, false).pinnedProxy())
	assertLifecycleTCPContinues(t, old, id, 'A', 2)
}
