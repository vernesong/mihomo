package outboundgroup

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter"
	"github.com/metacubex/mihomo/adapter/outbound"
	"github.com/metacubex/mihomo/adapter/provider"
	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/component/smart"
	"github.com/metacubex/mihomo/component/smart/tcpstats"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
	"github.com/metacubex/mihomo/log"
	"github.com/metacubex/mihomo/tunnel/statistic"

	"github.com/metacubex/bbolt"
	"github.com/metacubex/http"
	"github.com/metacubex/http/httptest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	lifecycleTimeout = 5 * time.Second
	lifecycleRule    = "Match [lifecycle]"
)

var (
	lifecycleGroupID   atomic.Uint64
	lifecycleStore     *smart.Store
	lifecycleDialError = errors.New("scripted outbound connection refusal")
)

func TestMain(m *testing.M) {
	os.Exit(runLifecycleTests(m))
}

func runLifecycleTests(m *testing.M) int {
	dir, err := os.MkdirTemp("", "mihomo-smart-test-")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(dir)
	db, err := bbolt.Open(filepath.Join(dir, "smart.db"), 0600, nil)
	if err != nil {
		panic(err)
	}
	defer db.Close()
	lifecycleStore = smart.NewStore(db)
	return m.Run()
}

type lifecycleProxy struct {
	C.Proxy
	base      *outbound.Base
	route     byte
	unhealthy bool
	failPort  uint16
	failCount atomic.Int64
	probe     func(context.Context, string) (*smart.ProbeResult, error)
}

func newLifecycleProxy(route byte) *lifecycleProxy {
	base := outbound.NewBase(outbound.BaseOption{Name: string(route), Type: C.Vmess, UDP: true})
	return &lifecycleProxy{
		Proxy: adapter.NewProxy(base),
		base:  base,
		route: route,
	}
}

func (p *lifecycleProxy) AliveForTestUrl(string) bool { return !p.unhealthy }

func (p *lifecycleProxy) StatusProbe(ctx context.Context, url string) (*smart.ProbeResult, error) {
	if p.probe == nil {
		return nil, errors.New("unexpected status probe")
	}
	return p.probe(ctx, url)
}

func (p *lifecycleProxy) DialContext(ctx context.Context, metadata *C.Metadata) (C.Conn, error) {
	if metadata.DstPort == p.failPort {
		p.failCount.Add(1)
		return nil, lifecycleDialError
	}

	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		return nil, err
	}
	defer listener.Close()
	if err = listener.SetDeadline(time.Now().Add(lifecycleTimeout)); err != nil {
		return nil, err
	}
	dialer := net.Dialer{}
	client, err := dialer.DialContext(ctx, "tcp4", listener.Addr().String())
	if err != nil {
		return nil, err
	}
	peer, err := listener.AcceptTCP()
	if err != nil {
		client.Close()
		return nil, err
	}

	go func() {
		defer peer.Close()
		var request [1]byte
		for seq := byte(1); ; seq++ {
			// A byte of zero ends the stream normally. A different sequence would
			// also expose a reconnect, since each accepted socket starts at one.
			if _, err := io.ReadFull(peer, request[:]); err != nil || request[0] == 0 || request[0] != seq {
				return
			}
			if _, err := peer.Write([]byte{p.route, seq}); err != nil {
				return
			}
		}
	}()
	return outbound.NewConn(client, p), nil
}

func (p *lifecycleProxy) ListenPacketContext(context.Context, *C.Metadata) (C.PacketConn, error) {
	socket, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		return nil, err
	}
	return outbound.NewPacketConn(socket, p.base), nil
}

func newLifecycleSmart(t *testing.T, proxies ...C.Proxy) *Smart {
	t.Helper()
	// Store caches are process-wide. Use one store and a unique
	// group for each test, including repeated runs in the same process.
	check := provider.NewHealthCheck(proxies, "", 0, 0, false, nil)
	members, err := provider.NewCompatibleProvider(t.Name(), proxies, check)
	require.NoError(t, err)
	t.Cleanup(func() { _ = members.Close() })

	name := fmt.Sprintf("%s-%d", strings.ReplaceAll(t.Name(), "/", "-"), lifecycleGroupID.Add(1))
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	group := &Smart{
		GroupBase: NewGroupBase(GroupBaseOption{
			Name:           name,
			Type:           C.Smart,
			Providers:      []P.ProxyProvider{members},
			EmptyFallback:  adapter.NewProxy(outbound.NewCompatible()),
			MaxFailedTimes: 2,
		}),
		store:       lifecycleStore,
		ctx:         ctx,
		configName:  "smart-lifecycle-test",
		testUrl:     C.DefaultTestURL,
		lossSampler: tcpstats.NewLossSampler(),
	}
	group.hostFailLimit.Store(2)
	group.exitWatch = smart.NewExitWatcher(smart.ExitWatcherOptions{
		Name: name, Config: group.configName, Store: group.store,
	})
	return group
}

func lifecycleDestination(port uint16) *C.Metadata {
	// INNER prevents close callbacks from issuing unrelated HTTP probes.
	return &C.Metadata{
		NetWork: C.TCP, Type: C.INNER, Host: "echo.example.test", DstPort: port, SmartTarget: lifecycleRule,
	}
}

type lifecycleTCP interface {
	net.Conn
	statistic.Tracker
}

func dialLifecycleTCP(t *testing.T, group *Smart, destination *C.Metadata, node string) lifecycleTCP {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), lifecycleTimeout)
	defer cancel()
	conn, err := group.DialContext(ctx, destination)
	require.NoError(t, err)
	tracker := statistic.NewTCPTracker(conn, statistic.DefaultManager, destination, nil, 0, 0, false)
	t.Cleanup(func() { _ = tracker.Close() })
	require.NoError(t, tracker.SetDeadline(time.Now().Add(lifecycleTimeout)))
	require.Equal(t, C.Chain{node, group.Name()}, tracker.Chains())
	require.Same(t, tracker, statistic.DefaultManager.Get(tracker.ID()))
	return tracker
}

func exchangeLifecycleTCP(conn net.Conn, seq byte) ([2]byte, error) {
	var reply [2]byte
	if _, err := conn.Write([]byte{seq}); err != nil {
		return reply, err
	}
	_, err := io.ReadFull(conn, reply[:])
	return reply, err
}

func requireLifecycleTCP(t *testing.T, conn net.Conn, node, seq byte) {
	t.Helper()
	reply, err := exchangeLifecycleTCP(conn, seq)
	require.NoError(t, err)
	require.Equal(t, [2]byte{node, seq}, reply)
}

func assertLifecycleTCPContinues(t *testing.T, tracker lifecycleTCP, id string, node, seq byte) {
	t.Helper()
	assert.True(t, statistic.DefaultManager.Get(id) == tracker, "existing TCP tracker %s was removed", id)
	reply, err := exchangeLifecycleTCP(tracker, seq)
	if assert.NoError(t, err, "existing TCP stream %s stopped before frame %d", id, seq) {
		assert.Equal(t, [2]byte{node, seq}, reply)
	}
}

func lifecycleUDPEcho(t *testing.T) *net.UDPAddr {
	t.Helper()
	server, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	done := make(chan struct{})
	go func() {
		defer close(done)
		var packet [1]byte
		for {
			n, client, err := server.ReadFromUDP(packet[:])
			if err != nil {
				return
			}
			if n == len(packet) {
				_, _ = server.WriteToUDP(packet[:], client)
			}
		}
	}()
	t.Cleanup(func() {
		_ = server.Close()
		<-done
	})
	return server.LocalAddr().(*net.UDPAddr)
}

func exchangeLifecycleUDP(conn net.PacketConn, peer *net.UDPAddr, seq byte) error {
	if _, err := conn.WriteTo([]byte{seq}, peer); err != nil {
		return err
	}
	var reply [2]byte
	n, source, err := conn.ReadFrom(reply[:])
	if err == nil && (n != 1 || reply[0] != seq || source.String() != peer.String()) {
		return fmt.Errorf("datagram %d: unexpected reply %v from %v", seq, reply[:n], source)
	}
	return err
}

func TestSmartConnectionLifecycleSwitchKeepsTCPAndUDP(t *testing.T) {
	a, b := newLifecycleProxy('A'), newLifecycleProxy('B')
	group := newLifecycleSmart(t, a, b)

	destination := lifecycleDestination(8443)
	tcp := dialLifecycleTCP(t, group, destination, a.Name())
	tcpID := tcp.ID()
	requireLifecycleTCP(t, tcp, 'A', 1)

	peer := lifecycleUDPEcho(t)
	udpDestination := lifecycleDestination(uint16(peer.Port))
	udpDestination.NetWork = C.UDP
	ctx, cancel := context.WithTimeout(context.Background(), lifecycleTimeout)
	defer cancel()
	packet, err := group.ListenPacketContext(ctx, udpDestination)
	require.NoError(t, err)
	udp := statistic.NewUDPTracker(packet, statistic.DefaultManager, udpDestination, nil, 0, 0, false)
	t.Cleanup(func() { _ = udp.Close() })
	require.NoError(t, udp.SetDeadline(time.Now().Add(lifecycleTimeout)))
	require.Equal(t, C.Chain{a.Name(), group.Name()}, udp.Chains())
	udpID := udp.ID()
	requireLifecycleTCP(t, tcp, 'A', 2)
	require.NoError(t, exchangeLifecycleUDP(udp, peer, 1))

	// Only the node's health changes. Its existing TCP and UDP sockets can
	// both still carry data when Smart chooses the next node.
	a.unhealthy = true
	next := dialLifecycleTCP(t, group, lifecycleDestination(destination.DstPort), b.Name())
	require.NotEqual(t, tcpID, next.ID())
	requireLifecycleTCP(t, next, 'B', 1)

	assertLifecycleTCPContinues(t, tcp, tcpID, 'A', 3)
	assert.True(t, statistic.DefaultManager.Get(udpID) == udp, "existing UDP tracker %s was removed", udpID)
	assert.NoError(t, exchangeLifecycleUDP(udp, peer, 2), "existing UDP association %s stopped carrying datagrams", udpID)
}

func TestSmartConnectionLifecycleNeighborPortFailure(t *testing.T) {
	a, b := newLifecycleProxy('A'), newLifecycleProxy('B')
	a.failPort = 9443
	group := newLifecycleSmart(t, a, b)
	group.maxFailedTimes = 1
	tracker := dialLifecycleTCP(t, group, lifecycleDestination(8443), a.Name())
	id := tracker.ID()
	requireLifecycleTCP(t, tracker, 'A', 1)

	failed := lifecycleDestination(a.failPort)
	group.selectProxies(failed, false)
	require.Equal(t, tracker.Info().Metadata.SmartTarget, failed.SmartTarget)
	require.Equal(t, tracker.Info().Metadata.Host, failed.Host)
	require.NotEqual(t, tracker.Info().Metadata.DstPort, failed.DstPort)

	// Drive the stats consumer synchronously to separate the failure-triggered
	// close from the effects of any later successful dial.
	_, dialErr := a.DialContext(group.ctx, failed)
	require.ErrorIs(t, dialErr, lifecycleDialError)
	group.recordConnectionStats(failed, a, 30, 0, 0, 0, 0, 0, 0, nil, nil, dialErr)
	excluded, _ := group.store.GetHostStatus(group.Name(), group.configName, failed.WildcardTarget, int(group.hostFailLimit.Load()))
	require.Equal(t, blockCodeError, excluded[a.Name()], "errors must reach the exclusion threshold")
	assertLifecycleTCPContinues(t, tracker, id, 'A', 2)

	fallback := dialLifecycleTCP(t, group, lifecycleDestination(a.failPort), b.Name())
	requireLifecycleTCP(t, fallback, 'B', 1)
}

func TestSmartConnectionLifecycleHTTPProbeKeepsTCP(t *testing.T) {
	a := newLifecycleProxy('A')
	group := newLifecycleSmart(t, a)
	tracker := dialLifecycleTCP(t, group, lifecycleDestination(8443), a.Name())
	id := tracker.ID()
	requireLifecycleTCP(t, tracker, 'A', 1)

	failed := lifecycleDestination(443)
	failed.Host = "limited.example.org"
	failed.Type = C.HTTP
	group.selectProxies(failed, false)
	group.store.UpdateHostStatus(group.Name(), group.configName, failed.SmartTarget, failed, a.Name(),
		group.maxFailedTimes, int(group.hostFailLimit.Load()), true, true, blockCodeAnswer, 5*time.Minute)
	excluded, _ := group.store.GetHostStatus(group.Name(), group.configName, failed.SmartTarget, int(group.hostFailLimit.Load()))
	require.Contains(t, excluded, a.Name(), "probe must start with an exclusion for the shared rule")

	arrived, release := make(chan struct{}), make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(arrived)
		select {
		case <-release:
			w.WriteHeader(http.StatusTooManyRequests)
		case <-r.Context().Done():
		}
	}))
	defer server.Close()
	a.probe = func(ctx context.Context, address string) (*smart.ProbeResult, error) {
		if address != smart.ProbeURL(failed.Host) {
			return nil, fmt.Errorf("unexpected probe URL %s", address)
		}
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL, nil)
		if err != nil {
			return nil, err
		}
		response, err := server.Client().Do(request)
		if err != nil {
			return nil, err
		}
		defer response.Body.Close()
		return &smart.ProbeResult{StatusCode: response.StatusCode, Header: response.Header}, nil
	}
	events := log.Subscribe()
	defer log.UnSubscribe(events)
	group.probeAfterClose(failed, a, true)

	ctx, cancel := context.WithTimeout(context.Background(), lifecycleTimeout)
	defer cancel()
	select {
	case <-arrived:
	case <-ctx.Done():
		t.Fatal("HTTP probe did not reach the loopback server")
	}
	close(release)
	// The production event is published after the refusal has been processed.
	prefix := fmt.Sprintf("[Smart] Probe Group: [%s] - Node: [%s] - Host: [%s] avoided", group.Name(), a.Name(), failed.Host)
	for {
		select {
		case event := <-events:
			if strings.HasPrefix(event.Payload, prefix) {
				assertLifecycleTCPContinues(t, tracker, id, 'A', 2)
				return
			}
		case <-ctx.Done():
			t.Fatal("HTTP probe did not finish processing the refusal")
		}
	}
}

func TestSmartConnectionLifecyclePreferASNRekeyKeepsTCP(t *testing.T) {
	a := newLifecycleProxy('A')
	group := newLifecycleSmart(t, a)
	group.preferASN = true
	first := lifecycleDestination(8443)
	first.SmartTarget = ""
	first.DstIPASN = "64496 Documentation"
	tracker := dialLifecycleTCP(t, group, first, a.Name())
	id := tracker.ID()
	require.Equal(t, "64496", first.SmartTarget)
	requireLifecycleTCP(t, tracker, 'A', 1)

	next := lifecycleDestination(first.DstPort)
	next.SmartTarget = ""
	next.DstIPASN = "unknown"
	group.selectProxies(next, false)
	require.Equal(t, first.WildcardTarget, next.SmartTarget)
	require.Equal(t, "64496", tracker.Info().Metadata.SmartTarget)
	assertLifecycleTCPContinues(t, tracker, id, 'A', 2)
}

func TestSmartConnectionLifecycleAutomaticFailover(t *testing.T) {
	a, b := newLifecycleProxy('A'), newLifecycleProxy('B')
	a.failPort = 8443
	group := newLifecycleSmart(t, a, b)
	tracker := dialLifecycleTCP(t, group, lifecycleDestination(a.failPort), b.Name())
	require.Positive(t, a.failCount.Load(), "A must actually refuse the new dial")
	requireLifecycleTCP(t, tracker, 'B', 1)

	next := dialLifecycleTCP(t, group, lifecycleDestination(a.failPort), b.Name())
	require.NotEqual(t, tracker.ID(), next.ID())
	requireLifecycleTCP(t, next, 'B', 1)
}

func TestSmartConnectionLifecycleRelayRemovesFinishedTracker(t *testing.T) {
	a := newLifecycleProxy('A')
	group := newLifecycleSmart(t, a)
	tracker := dialLifecycleTCP(t, group, lifecycleDestination(8443), a.Name())
	driver, inbound := net.Pipe()
	defer driver.Close()
	require.NoError(t, driver.SetDeadline(time.Now().Add(lifecycleTimeout)))
	done := make(chan struct{})
	go func() {
		defer close(done)
		N.Relay(inbound, tracker)
	}()
	requireLifecycleTCP(t, driver, 'A', 1)
	_, err := driver.Write([]byte{0})
	require.NoError(t, err)
	var reply [1]byte
	_, err = driver.Read(reply[:])
	require.ErrorIs(t, err, io.EOF)
	ctx, cancel := context.WithTimeout(context.Background(), lifecycleTimeout)
	defer cancel()
	select {
	case <-done:
		require.Nil(t, statistic.DefaultManager.Get(tracker.ID()))
	case <-ctx.Done():
		t.Fatal("relay did not finish after remote EOF")
	}
}
