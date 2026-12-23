package route

import (
	"io"
	"net"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter/outbound"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/tunnel/statistic"

	"github.com/metacubex/http"
	"github.com/metacubex/http/httptest"
	"github.com/stretchr/testify/require"
)

func TestSmartConnectionLifecycleAdministrativeClose(t *testing.T) {
	for _, mode := range []struct {
		name, prefix string
		all, block   bool
	}{
		{name: "one", prefix: "/"},
		{name: "block", prefix: "/smart/", block: true},
		{name: "all", prefix: "/", all: true},
	} {
		t.Run(mode.name, func(t *testing.T) {
			manager := statistic.DefaultManager
			base := outbound.NewBase(outbound.BaseOption{Name: "A", Type: C.Vmess})
			newTracker := func() (statistic.Tracker, net.Conn) {
				socket, peer := net.Pipe()
				meta := &C.Metadata{NetWork: C.TCP, SmartTarget: "Match [lifecycle]"}
				conn := outbound.NewConn(socket, base)
				tracker := statistic.NewTCPTracker(conn, manager, meta, nil, 0, 0, false)
				t.Cleanup(func() {
					_ = tracker.Close()
					_ = peer.Close()
				})
				require.NoError(t, peer.SetDeadline(time.Now().Add(5*time.Second)))
				return tracker, peer
			}
			target, targetPeer := newTracker()
			other, otherPeer := newTracker()
			path := mode.prefix
			if !mode.all {
				path += target.ID()
			}
			res := httptest.NewRecorder()
			connectionRouter().ServeHTTP(res, httptest.NewRequest(http.MethodDelete, path, nil))
			require.Equal(t, http.StatusNoContent, res.Code)
			require.Nil(t, manager.Get(target.ID()))
			var data [1]byte
			_, err := targetPeer.Read(data[:])
			require.ErrorIs(t, err, io.EOF)
			if mode.block {
				require.Equal(t, "blocked", target.Info().Metadata.SmartBlock)
			}
			if mode.all {
				require.Nil(t, manager.Get(other.ID()))
				_, err = otherPeer.Read(data[:])
				require.ErrorIs(t, err, io.EOF)
				return
			}
			require.Same(t, other, manager.Get(other.ID()))
			otherConn := other.(net.Conn)
			require.NoError(t, otherConn.SetReadDeadline(time.Now().Add(5*time.Second)))
			written := make(chan error, 1)
			go func() {
				_, err := otherPeer.Write([]byte{42})
				written <- err
			}()
			_, err = io.ReadFull(otherConn, data[:])
			require.NoError(t, err)
			require.Equal(t, byte(42), data[0])
			require.NoError(t, <-written)
		})
	}
}
