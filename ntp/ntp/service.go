package ntp

import (
	"context"
	"sync"
	"time"

	"github.com/metacubex/mihomo/component/dialer"
	"github.com/metacubex/mihomo/component/proxydialer"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
	mihomoNtp "github.com/metacubex/mihomo/ntp"

	M "github.com/metacubex/sing/common/metadata"
	"github.com/metacubex/sing/common/ntp"
)

const (
	minRetryDelay = 5 * time.Second
	maxRetryDelay = time.Minute
)

var globalSrv *Service
var globalMu sync.Mutex

type Service struct {
	server         M.Socksaddr
	dialer         proxydialer.SingDialer
	ticker         *time.Ticker
	ctx            context.Context
	cancel         context.CancelFunc
	syncSystemTime bool
}

func ReCreateNTPService(server string, interval time.Duration, dialerProxy string, tunnel C.Tunnel, syncSystemTime bool) {
	globalMu.Lock()
	defer globalMu.Unlock()
	if globalSrv != nil {
		globalSrv.Stop()
		globalSrv = nil
	}
	if server == "" || interval <= 0 {
		mihomoNtp.SetOffset(0)
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	var cDialer C.Dialer = dialer.NewDialer()
	if dialerProxy != "" {
		cDialer = proxydialer.NewByName(dialerProxy, tunnel)
	}
	globalSrv = &Service{
		server:         M.ParseSocksaddr(server),
		dialer:         proxydialer.NewSingDialer(cDialer),
		ticker:         time.NewTicker(interval * time.Minute),
		ctx:            ctx,
		cancel:         cancel,
		syncSystemTime: syncSystemTime,
	}
	globalSrv.Start()
}

func (srv *Service) Start() {
	log.Infoln("NTP service start, sync system time is %t", srv.syncSystemTime)
	go srv.loopUpdate()
}

func (srv *Service) Stop() {
	log.Infoln("NTP service stop")
	srv.cancel()
}

// setOffset ignores a service that was replaced: its last update may end after
// the first one of the new service.
func (srv *Service) setOffset(offset time.Duration) {
	globalMu.Lock()
	defer globalMu.Unlock()
	if globalSrv == srv {
		mihomoNtp.SetOffset(offset)
	}
}

func (srv *Service) update() error {
	var response *ntp.Response
	var err error
	for i := 0; i < 3; i++ {
		response, err = ntp.Exchange(srv.ctx, srv.dialer, srv.server)
		if err != nil {
			if srv.ctx.Err() != nil {
				return nil
			}
			continue
		}
		offset := response.ClockOffset
		if offset > time.Duration(0) {
			log.Infoln("System clock is ahead of NTP time by %s", offset)
		} else if offset < time.Duration(0) {
			log.Infoln("System clock is behind NTP time by %s", -offset)
		}
		if srv.syncSystemTime {
			timeNow := response.Time
			syncErr := setSystemTime(timeNow)
			if syncErr == nil {
				offset = 0 // the system clock is right now, don't correct it twice
				log.Infoln("Sync system time success: %s", timeNow.Local().Format(ntp.TimeLayout))
			} else {
				log.Errorln("Write time to system: %s", syncErr)
				srv.syncSystemTime = false
			}
		}
		srv.setOffset(offset)
		return nil
	}
	return err
}

func (srv *Service) loopUpdate() {
	defer srv.ticker.Stop()
	retryDelay := minRetryDelay
	for {
		// The network is often not up yet when the service starts, and TLS fails
		// as long as the clock is wrong, so don't wait a whole interval to retry.
		var retry <-chan time.Time
		if err := srv.update(); err != nil {
			log.Warnln("Sync time failed: %s", err)
			retry = time.After(retryDelay)
			if retryDelay *= 2; retryDelay > maxRetryDelay {
				retryDelay = maxRetryDelay
			}
		} else {
			retryDelay = minRetryDelay
		}
		select {
		case <-srv.ctx.Done():
			return
		case <-srv.ticker.C:
		case <-retry:
		}
	}
}
