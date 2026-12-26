package dns

import (
	"context"
	"net"

	"github.com/metacubex/mihomo/common/atomic"
	"github.com/metacubex/mihomo/common/sockopt"
	"github.com/metacubex/mihomo/component/resolver"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"

	D "github.com/miekg/dns"
)

var (
	address string
	server  = &Server{}

	dnsDefaultTTL uint32 = 600
)

type Server struct {
	service   atomic.TypedValue[resolver.Service]
	tcpServer *D.Server
	udpServer *D.Server
	failed    bool // couldn't listen, so the next reload has to try again
}

type serverHandler struct {
	*Server
	isUDP bool
}

// ServeDNS implement D.Handler ServeDNS
func (s serverHandler) ServeDNS(w D.ResponseWriter, r *D.Msg) {
	msg, err := s.service.Load().ServeMsg(context.Background(), r)
	if err != nil {
		m := new(D.Msg)
		m.SetRcode(r, D.RcodeServerFailure)
		// does not matter if this write fails
		w.WriteMsg(m)
		return
	}
	if s.isUDP {
		// RFC 6891: fit the reply into the client's advertised buffer size,
		// setting the TC bit if records must be dropped; 512 when no OPT present
		msg.Truncate(resolver.RequestUDPSize(r))
	}
	msg.Compress = true
	w.WriteMsg(msg)
}

func (s *Server) UDPHandler() D.Handler {
	return serverHandler{Server: s, isUDP: true}
}

func (s *Server) TCPHandler() D.Handler {
	return serverHandler{Server: s, isUDP: false}
}

func (s *Server) SetService(service resolver.Service) {
	s.service.Store(service)
}

func (s *Server) close() {
	// Shutdown refuses a server whose goroutine is still about to start, and
	// leaves its socket open.
	if s.tcpServer != nil && s.tcpServer.Shutdown() != nil {
		_ = s.tcpServer.Listener.Close()
	}
	if s.udpServer != nil && s.udpServer.Shutdown() != nil {
		_ = s.udpServer.PacketConn.Close()
	}
}

func ReCreateServer(addr string, lc C.InboundListenConfig, service resolver.Service) {
	if addr == address && service != nil && !server.failed {
		server.SetService(service)
		return
	}

	server.close()
	server = &Server{}
	address = ""

	if addr == "" || lc == nil || service == nil {
		return
	}

	var err error
	defer func() {
		if err != nil {
			log.Errorln("Start DNS server error: %s", err.Error())
		}
	}()

	_, port, err := net.SplitHostPort(addr)
	if port == "0" || port == "" || err != nil {
		return
	}

	address = addr
	server = &Server{}
	server.SetService(service)

	// Listen here and not in the goroutines, or a reload that comes before they
	// did can't close what they open.
	p, err := lc.ListenPacket(context.Background(), "udp", addr)
	if err != nil {
		log.Errorln("Start DNS server(UDP) error: %s", err.Error())
		server.failed = true
	} else {
		if err := sockopt.UDPReuseaddr(p); err != nil {
			log.Warnln("Failed to Reuse UDP Address: %s", err)
		}

		log.Infoln("DNS server(UDP) listening at: %s", p.LocalAddr().String())
		server.udpServer = &D.Server{Addr: addr, PacketConn: p, Handler: server.UDPHandler()}
		go server.udpServer.ActivateAndServe()
	}

	l, err := lc.Listen(context.Background(), "tcp", addr)
	if err != nil {
		log.Errorln("Start DNS server(TCP) error: %s", err.Error())
		server.failed = true
	} else {
		log.Infoln("DNS server(TCP) listening at: %s", l.Addr().String())
		server.tcpServer = &D.Server{Addr: addr, Listener: l, Handler: server.TCPHandler()}
		go server.tcpServer.ActivateAndServe()
	}
}
