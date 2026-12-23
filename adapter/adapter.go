package adapter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"strings"
	"time"

	"github.com/metacubex/mihomo/common/atomic"
	"github.com/metacubex/mihomo/common/convert"
	"github.com/metacubex/mihomo/common/queue"
	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/common/xsync"
	"github.com/metacubex/mihomo/component/ca"
	"github.com/metacubex/mihomo/component/mmdb"
	"github.com/metacubex/mihomo/component/smart"
	"github.com/metacubex/mihomo/component/tls"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"

	"github.com/metacubex/http"
)

var UnifiedDelay = atomic.NewBool(false)

var (
	banStatus = map[int]bool{
		http.StatusForbidden:          true, // 403
		http.StatusMethodNotAllowed:   true, // 405
		http.StatusMisdirectedRequest: true, // 421
		http.StatusNotImplemented:     true, // 501
		http.StatusServiceUnavailable: true, // 503
		520:                           true, // Cloudflare 520
		599:                           true, // timeout
	}
)

const (
	defaultHistoriesNum = 10
)

type internalProxyState struct {
	alive   atomic.Bool
	history *queue.Queue[C.DelayHistory]
}

type Proxy struct {
	C.ProxyAdapter
	alive   atomic.Bool
	history *queue.Queue[C.DelayHistory]
	extra   xsync.Map[string, *internalProxyState]
}

// Adapter implements C.Proxy
func (p *Proxy) Adapter() C.ProxyAdapter {
	return p.ProxyAdapter
}

// AliveForTestUrl implements C.Proxy
func (p *Proxy) AliveForTestUrl(url string) bool {
	if state, ok := p.extra.Load(url); ok {
		return state.alive.Load()
	}

	return p.alive.Load()
}

// DialContext implements C.ProxyAdapter
func (p *Proxy) DialContext(ctx context.Context, metadata *C.Metadata) (C.Conn, error) {
	conn, err := p.ProxyAdapter.DialContext(ctx, metadata)
	return conn, err
}

// ListenPacketContext implements C.ProxyAdapter
func (p *Proxy) ListenPacketContext(ctx context.Context, metadata *C.Metadata) (C.PacketConn, error) {
	pc, err := p.ProxyAdapter.ListenPacketContext(ctx, metadata)
	return pc, err
}

// DelayHistory implements C.Proxy
func (p *Proxy) DelayHistory() []C.DelayHistory {
	queueM := p.history.Copy()
	histories := []C.DelayHistory{}
	for _, item := range queueM {
		histories = append(histories, item)
	}
	return histories
}

// DelayHistoryForTestUrl implements C.Proxy
func (p *Proxy) DelayHistoryForTestUrl(url string) []C.DelayHistory {
	var queueM []C.DelayHistory

	if state, ok := p.extra.Load(url); ok {
		queueM = state.history.Copy()
	}
	histories := []C.DelayHistory{}
	for _, item := range queueM {
		histories = append(histories, item)
	}
	return histories
}

// ExtraDelayHistories return all delay histories for each test URL
// implements C.Proxy
func (p *Proxy) ExtraDelayHistories() map[string]C.ProxyState {
	histories := map[string]C.ProxyState{}

	p.extra.Range(func(k string, v *internalProxyState) bool {
		testUrl := k
		state := v

		queueM := state.history.Copy()
		var history []C.DelayHistory

		for _, item := range queueM {
			history = append(history, item)
		}

		histories[testUrl] = C.ProxyState{
			Alive:   state.alive.Load(),
			History: history,
		}
		return true
	})
	return histories
}

// LastDelayForTestUrl return last history record of the specified URL. if proxy is not alive, return the max value of uint16.
// implements C.Proxy
func (p *Proxy) LastDelayForTestUrl(url string) (delay uint16) {
	var maxDelay uint16 = 0xffff

	alive := false
	var history C.DelayHistory

	if state, ok := p.extra.Load(url); ok {
		alive = state.alive.Load()
		history = state.history.Last()
	}

	if !alive || history.Delay == 0 {
		return maxDelay
	}
	return history.Delay
}

// MarshalJSON implements C.ProxyAdapter
func (p *Proxy) MarshalJSON() ([]byte, error) {
	inner, err := p.ProxyAdapter.MarshalJSON()
	if err != nil {
		return inner, err
	}

	mapping := map[string]any{}
	_ = json.Unmarshal(inner, &mapping)
	mapping["history"] = p.DelayHistory()
	mapping["extra"] = p.ExtraDelayHistories()
	mapping["alive"] = p.alive.Load()
	mapping["name"] = p.Name()
	mapping["udp"] = p.SupportUDP()
	mapping["uot"] = p.SupportUOT()

	proxyInfo := p.ProxyInfo()
	mapping["xudp"] = proxyInfo.XUDP
	mapping["tfo"] = proxyInfo.TFO
	mapping["mptcp"] = proxyInfo.MPTCP
	mapping["smux"] = proxyInfo.SMUX
	mapping["interface"] = proxyInfo.Interface
	mapping["routing-mark"] = proxyInfo.RoutingMark
	mapping["provider-name"] = proxyInfo.ProviderName
	mapping["dialer-proxy"] = proxyInfo.DialerProxy

	return json.Marshal(mapping)
}

// URLTest get the delay for the specified URL
// implements C.Proxy
func (p *Proxy) URLTest(ctx context.Context, url string, expectedStatus utils.IntRanges[uint16]) (t uint16, err error) {
	var satisfied bool

	defer func() {
		alive := err == nil
		record := C.DelayHistory{Time: time.Now()}
		if alive {
			record.Delay = t
		}

		p.alive.Store(alive)
		p.history.Put(record)
		if p.history.Len() > defaultHistoriesNum {
			p.history.Pop()
		}

		state, _ := p.extra.LoadOrStoreFn(url, func() *internalProxyState {
			return &internalProxyState{
				history: queue.New[C.DelayHistory](defaultHistoriesNum),
				alive:   atomic.NewBool(true),
			}
		})

		if !satisfied {
			record.Delay = 0
			alive = false
		}

		state.alive.Store(alive)
		state.history.Put(record)
		if state.history.Len() > defaultHistoriesNum {
			state.history.Pop()
		}

	}()

	unifiedDelay := UnifiedDelay.Load()

	addr, err := urlToMetadata(url)
	if err != nil {
		return
	}

	start := time.Now()
	instance, err := p.DialContext(ctx, &addr)
	if err != nil {
		return
	}
	defer func() {
		_ = instance.Close()
	}()

	req, err := http.NewRequest(http.MethodHead, url, nil)
	if err != nil {
		return
	}
	req = req.WithContext(ctx)

	tlsConfig, err := ca.GetTLSConfig(ca.Option{})
	if err != nil {
		return
	}

	transport := &http.Transport{
		DialContext: func(context.Context, string, string) (net.Conn, error) {
			return instance, nil
		},
		// from http.DefaultTransport
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		TLSClientConfig:       tlsConfig,
	}

	client := http.Client{
		Timeout:   30 * time.Second,
		Transport: transport,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	defer client.CloseIdleConnections()

	resp, err := client.Do(req)

	if err != nil {
		return
	}

	_ = resp.Body.Close()

	if unifiedDelay {
		second := time.Now()
		var ignoredErr error
		var secondResp *http.Response
		secondResp, ignoredErr = client.Do(req)
		if ignoredErr == nil {
			resp = secondResp
			_ = resp.Body.Close()
			start = second
		} else {
			if strings.HasPrefix(url, "http://") {
				log.Errorln("%s failed to get the second response from %s: %v", p.Name(), url, ignoredErr)
				log.Warnln("It is recommended to use HTTPS for provider.health-check.url and group.url to ensure better reliability. Due to some proxy providers hijacking test addresses and not being compatible with repeated HEAD requests, using HTTP may result in failed tests.")
			}
		}
	}

	satisfied = resp != nil && (expectedStatus == nil || expectedStatus.Check(uint16(resp.StatusCode)))
	t = uint16(time.Since(start) / time.Millisecond)
	if t == 0 {
		// a zero delay means a failed test to callers, so report a test
		// that completed in under a millisecond as 1 ms
		t = 1
	}
	return
}

func NewProxy(adapter C.ProxyAdapter) *Proxy {
	return &Proxy{
		ProxyAdapter: adapter,
		history:      queue.New[C.DelayHistory](defaultHistoriesNum),
		alive:        atomic.NewBool(true),
	}
}

func urlToMetadata(rawURL string) (addr C.Metadata, err error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return
	}

	port := u.Port()
	if port == "" {
		switch u.Scheme {
		case "https":
			port = "443"
		case "http":
			port = "80"
		default:
			err = fmt.Errorf("%s scheme not Support", rawURL)
			return
		}
	}

	err = addr.SetRemoteAddress(net.JoinHostPort(u.Hostname(), port))
	return
}

func (p *Proxy) StatusTest(ctx context.Context, rawURL string) (status uint16, ok bool, err error) {
	resp, transport, err := p.statusRequest(ctx, rawURL, nil, nil)
	if transport != nil {
		defer transport.CloseIdleConnections()
	}

	var statusCode int
	if err != nil {
		if netErr, okNet := err.(net.Error); okNet && netErr.Timeout() {
			statusCode = 599
		} else if err == context.Canceled || err == context.DeadlineExceeded {
			statusCode = 599
		} else {
			return 1, false, err
		}
	} else {
		statusCode = resp.StatusCode
		ok = !banStatus[statusCode]
		if !ok {
			if statusCode == http.StatusForbidden {
				if resp.Header.Get("Server") == "cloudflare" {
					ok = true
				}
			}
			if statusCode == 520 {
				if resp.Header.Get("Server") != "cloudflare" {
					ok = true
				}
			}
		}
		_ = resp.Body.Close()
	}

	return uint16(statusCode), ok, nil
}

// StatusProbe fetches rawURL through the proxy for the smart group's answer checks and,
// unlike StatusTest, leaves cross-host redirects unfollowed for the caller to classify.
func (p *Proxy) StatusProbe(ctx context.Context, rawURL string) (*smart.ProbeResult, error) {
	header := http.Header{}
	header.Set("Accept-Encoding", "identity")

	checkRedirect := func(req *http.Request, via []*http.Request) error {
		// only an identical host[:port] keeps following; another host would test another site
		if !sameHostPort(req.URL, via[0].URL) {
			return http.ErrUseLastResponse
		}
		return nil
	}

	resp, transport, err := p.statusRequest(ctx, rawURL, header, checkRedirect)
	if transport != nil {
		defer transport.CloseIdleConnections()
	}
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	return &smart.ProbeResult{
		StatusCode: resp.StatusCode,
		Header:     resp.Header,
		Body:       readBodySnippet(resp.Body, smart.ProbeBodyLimit, smart.ProbeBodyWait),
	}, nil
}

// readBodySnippet never drains a streaming body; the caller closing it releases the read.
func readBodySnippet(body io.Reader, limit int, wait time.Duration) []byte {
	snippet := make(chan []byte, 1)
	go func() {
		data, _ := io.ReadAll(io.LimitReader(body, int64(limit)))
		snippet <- data
	}()
	select {
	case data := <-snippet:
		return data
	case <-time.After(wait):
		return nil
	}
}

// ExitProbe asks the trace endpoints through this node where its traffic lands, trying
// the fallbacks until one answers; the address serves the ASN lookup and is never returned.
func (p *Proxy) ExitProbe(ctx context.Context, wantASN bool) (*smart.ExitProbeResult, error) {
	var lastErr error
	for _, rawURL := range smart.ExitTraceURLs {
		if ctx.Err() != nil {
			break
		}
		result, err := p.exitProbe(ctx, rawURL, wantASN, false)
		if err != nil {
			lastErr = fmt.Errorf("%s: %w", rawURL, err)
			continue
		}
		return result, nil
	}
	if lastErr == nil {
		lastErr = ctx.Err()
	}
	return nil, lastErr
}

func (p *Proxy) TargetExitProbe(ctx context.Context, host string, wantASN bool) (*smart.ExitProbeResult, error) {
	if host == "" {
		return nil, errors.New("empty target host")
	}
	return p.exitProbe(ctx, "https://"+host+"/cdn-cgi/trace", wantASN, true)
}

func (p *Proxy) exitProbe(ctx context.Context, rawURL string, wantASN bool, followOffHost bool) (*smart.ExitProbeResult, error) {
	header := http.Header{}
	header.Set("Accept-Encoding", "identity")

	checkRedirect := func(req *http.Request, via []*http.Request) error {
		if sameHostPort(req.URL, via[len(via)-1].URL) {
			return nil
		}
		if followOffHost && len(via) == 1 {
			return nil
		}
		return http.ErrUseLastResponse
	}

	resp, transport, err := p.statusRequest(ctx, rawURL, header, checkRedirect)
	if transport != nil {
		defer transport.CloseIdleConnections()
	}
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, &smart.TraceUnanswerableError{Reason: fmt.Sprintf("exit trace answered %d", resp.StatusCode)}
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, smart.ExitProbeBodyLimit))
	if err != nil {
		return nil, err
	}
	region, ip := smart.ParseExitAnswer(body)
	if region == "" {
		return nil, &smart.TraceUnanswerableError{Reason: "exit trace has no region"}
	}
	result := &smart.ExitProbeResult{Region: region}
	if ip.IsValid() {
		result.Key = smart.ExitKey(ip)
	}
	if wantASN && ip.IsValid() {
		// ASNInstance stops the process without a loadable database, so Verify guards it
		if path := C.Path.ASN(); path != "" && mmdb.Verify(path) {
			asn, _ := mmdb.ASNInstance().LookupASN(ip.AsSlice())
			result.ASN = asn
		}
	}
	return result, nil
}

// sameHostPort ignores an explicit default port, so a redirect that only spells out :443
// keeps being followed.
func sameHostPort(a, b *url.URL) bool {
	normalize := func(u *url.URL) string {
		port := u.Port()
		if port == "" || (u.Scheme == "https" && port == "443") || (u.Scheme == "http" && port == "80") {
			return u.Hostname()
		}
		return net.JoinHostPort(u.Hostname(), port)
	}
	return strings.EqualFold(normalize(a), normalize(b))
}

// statusRequest sends a GET through the proxy with a browser preset; the transport it
// returns (nil when the request could not be built) holds connections the caller must close.
// extraHeader overrides preset headers; checkRedirect runs after the 3-redirect limit.
func (p *Proxy) statusRequest(ctx context.Context, rawURL string, extraHeader http.Header, checkRedirect func(req *http.Request, via []*http.Request) error) (*http.Response, *http.Transport, error) {
	if _, err := urlToMetadata(rawURL); err != nil {
		return nil, nil, err
	}

	tlsConfig, err := ca.GetTLSConfig(ca.Option{})
	if err != nil {
		return nil, nil, err
	}

	preset := convert.RandBrowserPreset()
	fingerprint, ok2 := tls.GetFingerprint(preset.FingerprintName)
	if !ok2 {
		return nil, nil, fmt.Errorf("failed to get TLS fingerprint: %s", preset.FingerprintName)
	}

	// Resolve the target per hop instead of pinning the one from rawURL: redirects
	// may point at another host, and every hop has to be dialed through the proxy.
	dialProxy := func(dialCtx context.Context, targetAddr string) (net.Conn, error) {
		var metadata C.Metadata
		if err := metadata.SetRemoteAddress(targetAddr); err != nil {
			return nil, err
		}
		return p.DialContext(dialCtx, &metadata)
	}

	// force ForceAttemptHTTP2 to false and use BuildWebsocketHandshakeState to custom http1.1 type for clear status code detection
	transport := &http.Transport{
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		ForceAttemptHTTP2:     false,
		// DialContext is required even though the probe URL is https: on a redirect to
		// a plain-http URL the Transport uses this hook, and when it is nil it silently
		// falls back to its package-level zeroDialer, which resolves through
		// net.DefaultResolver and trips the guard installed in main().
		DialContext: func(dialCtx context.Context, network, targetAddr string) (net.Conn, error) {
			return dialProxy(dialCtx, targetAddr)
		},
		DialTLSContext: func(dialCtx context.Context, network, targetAddr string) (net.Conn, error) {
			serverName, _, splitErr := net.SplitHostPort(targetAddr)
			if splitErr != nil {
				return nil, splitErr
			}
			rawConn, err := dialProxy(dialCtx, targetAddr)
			if err != nil {
				return nil, err
			}
			uCfg := tls.UConfig(tlsConfig)
			uCfg.ServerName = serverName
			uConn := tls.UClient(rawConn, uCfg, fingerprint)
			if err := tls.BuildWebsocketHandshakeState(uConn, uCfg); err != nil {
				_ = rawConn.Close()
				return nil, err
			}
			if err := uConn.HandshakeContext(dialCtx); err != nil {
				_ = rawConn.Close()
				return nil, err
			}
			return uConn, nil
		},
	}

	client := http.Client{
		Timeout:   10 * time.Second,
		Transport: transport,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 3 {
				return http.ErrUseLastResponse
			}
			if checkRedirect != nil {
				return checkRedirect(req, via)
			}
			return nil
		},
	}

	req, err := http.NewRequest(http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, transport, err
	}
	req = req.WithContext(ctx)
	req.Header = preset.Headers.Clone()
	for key, values := range extraHeader {
		req.Header[key] = values
	}

	resp, err := client.Do(req)
	return resp, transport, err
}
