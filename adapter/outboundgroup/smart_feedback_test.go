package outboundgroup

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/smart"
	P "github.com/metacubex/mihomo/constant/provider"
	"github.com/metacubex/mihomo/tunnel/statistic"
	"github.com/stretchr/testify/require"
)

func storeExitEvidenceLabels(group *Smart, target string) {
	now := time.Now()
	group.exitWatch.StoreTarget(target, "A", smart.ExitInfo{Region: "US", Key: "exit-a"}, now)
	group.exitWatch.StoreTarget(target, "witness", smart.ExitInfo{Region: "US", Key: "exit-witness"}, now)
	group.exitWatch.StoreTarget(target, "B", smart.ExitInfo{Region: "DE", Key: "exit-b"}, now)
	group.exitWatch.StoreTarget(target, "C", smart.ExitInfo{Region: "DE", Key: "exit-c"}, now)
}

func TestSmartExitPinReturnsToWeightedRank(t *testing.T) {
	for _, confirmation := range []string{"control last", "refusal last"} {
		t.Run(confirmation, func(t *testing.T) {
			a, b, c := newPinTestProxy('A'), newPinTestProxy('B'), newPinTestProxy('C')
			a.delay.Store(10)
			b.delay.Store(20)
			c.delay.Store(100)
			group := newLifecycleSmart(t, a, b, c)
			destination := lifecycleDestination(8443)
			b.available.Store(false)
			c.available.Store(false)
			require.NoError(t, group.store.BatchSave([]smart.StoreOperation{{
				Type: smart.OpSavePrefetch, Group: group.Name(), Config: group.configName, Target: lifecycleRule,
				Data: []byte(`{"tcp":{"nodes":["C","B","A"],"weights":[1,0.5,0.4]}}`),
			}}))
			old := dialLifecycleTCP(t, group, destination, "A")
			b.available.Store(true)
			c.available.Store(true)
			id := old.ID()
			requireLifecycleTCP(t, old, 'A', 1)
			storeExitEvidenceLabels(group, destination.WildcardTarget)
			names, weights := group.rankedProxies(destination.SmartTarget, false)
			require.Equal(t, []string{"C", "B", "A"}, names)
			require.Equal(t, []float64{1, 0.5, 0.4}, weights)
			oldPlan := group.selectProxies(lifecycleDestination(8443), false)
			require.Same(t, a, oldPlan.pinnedProxy())

			target := destination.WildcardTarget
			require.False(t, group.exitWatch.Note(target, "A"))
			if confirmation == "control last" {
				require.False(t, group.exitWatch.Note(target, "witness"))
			} else {
				require.False(t, group.exitWatch.NoteSuccess(target, "B"))
			}
			require.False(t, group.exitWatch.Suspected(target, "A"))
			expectPinTCPRoute(t, group, 8443, 'A')
			if confirmation == "control last" {
				require.True(t, group.exitWatch.NoteSuccess(target, "B"))
			} else {
				require.True(t, group.exitWatch.Note(target, "witness"))
			}
			require.True(t, group.exitWatch.Suspected(target, "A"))
			assertLifecycleTCPContinues(t, old, id, 'A', 2)
			expectPinTCPRoute(t, group, 8443, 'C')
			require.Same(t, c, group.selectProxies(lifecycleDestination(8443), false).pinnedProxy())

			require.False(t, group.exitWatch.Note(target, "A"))
			group.invalidatePin(oldPlan.pin, oldPlan.generation)
			expectPinTCPRoute(t, group, 8443, 'C')
			require.Same(t, c, group.selectProxies(lifecycleDestination(8443), false).pinnedProxy())
			assertLifecycleTCPContinues(t, old, id, 'A', 3)
		})
	}
}

func TestSmartExitPinHalfOpenFallbackAndRecovery(t *testing.T) {
	a := newPinTestProxy('A')
	group := newLifecycleSmart(t, a)
	destination := lifecycleDestination(8443)
	old := dialLifecycleTCP(t, group, destination, "A")
	id := old.ID()
	requireLifecycleTCP(t, old, 'A', 1)
	target := destination.WildcardTarget
	storeExitEvidenceLabels(group, target)
	require.False(t, group.exitWatch.Note(target, "A"))
	require.False(t, group.exitWatch.Note(target, "witness"))
	require.True(t, group.exitWatch.NoteSuccess(target, "B"))

	expectPinTCPRoute(t, group, 8443, 'A')
	require.Nil(t, group.selectProxies(lifecycleDestination(8443), false).pinnedProxy())
	require.False(t, group.exitWatch.AllowFallback(target, "witness", time.Now(), smart.ProbeTimeout))
	assertLifecycleTCPContinues(t, old, id, 'A', 2)

	group.exitWatch.Clear(target, "A")
	expectPinTCPRoute(t, group, 8443, 'A')
	require.Same(t, a, group.selectProxies(lifecycleDestination(8443), false).pinnedProxy())
	assertLifecycleTCPContinues(t, old, id, 'A', 3)
}

type smartFeedbackProxy struct {
	*pinTestProxy
	nameGate atomic.Pointer[pinDialGate]
}

func (p *smartFeedbackProxy) Name() string {
	if gate := p.nameGate.Swap(nil); gate != nil {
		close(gate.entered)
		<-gate.release
	}
	return p.pinTestProxy.Name()
}

func TestSmartFeedbackDiscardsRetiredSameNameSample(t *testing.T) {
	old := &smartFeedbackProxy{pinTestProxy: newPinTestProxy('N')}
	old.route = 'O'
	next := newPinTestProxy('N')
	group := newLifecycleSmart(t, old)
	provider := &pinTestProvider{ProxyProvider: group.GroupBase.providers[0]}
	provider.replace(old)
	group.GroupBase.providers = []P.ProxyProvider{provider}
	firstMeta, secondMeta := lifecycleDestination(8443), lifecycleDestination(8443)
	first := dialLifecycleTCP(t, group, firstMeta, "N")
	second := dialLifecycleTCP(t, group, secondMeta, "N")
	id := second.ID()
	requireLifecycleTCP(t, first, 'O', 1)
	requireLifecycleTCP(t, second, 'O', 1)

	key := smart.FormatDBKey(smart.KeyTypeStats, group.configName, group.Name(), firstMeta.SmartTarget, "N")
	record := group.store.GetOrCreateAtomicRecord(key, group.Name(), group.configName, firstMeta.SmartTarget, "N")
	require.Zero(t, record.Success())
	// Invoke the same feedback entry point as the close goroutine, with an explicit
	// completion signal so that the test can prove absence of a discarded sample.
	closeTracker := func(tracker lifecycleTCP) {
		statistic.DefaultManager.Leave(tracker)
		require.NoError(t, tracker.Close())
	}
	closeTracker(first)
	gate := newPinDialGate(nil)
	t.Cleanup(func() { gate.once.Do(func() { close(gate.release) }) })
	old.nameGate.Store(gate)
	done := make(chan struct{})
	go func() {
		defer close(done)
		group.recordConnectionStats(firstMeta, old, 100, 0, 0, 0, 0, 0, 0, nil, nil, nil)
	}()
	select {
	case <-gate.entered:
	case <-time.After(lifecycleTimeout):
		t.Fatal("old sample did not reach the name barrier")
	}

	provider.replace(next)
	nextMeta := lifecycleDestination(8443)
	current := dialLifecycleTCP(t, group, nextMeta, "N")
	requireLifecycleTCP(t, current, 'N', 1)
	assertLifecycleTCPContinues(t, second, id, 'O', 2)
	require.Zero(t, record.Success())
	gate.once.Do(func() { close(gate.release) })
	select {
	case <-done:
	case <-time.After(lifecycleTimeout):
		t.Fatal("old sample did not finish")
	}
	require.Zero(t, record.Success(), "sample admitted before replacement contaminated the current node")
	closeTracker(second)
	group.recordConnectionStats(secondMeta, old, 100, 0, 0, 0, 0, 0, 0, nil, nil, nil)
	require.Zero(t, record.Success())
	closeTracker(current)
	group.recordConnectionStats(nextMeta, next, 20, 0, 0, 0, 0, 0, 0, nil, nil, nil)
	require.EqualValues(t, 1, record.Success())
	require.EqualValues(t, 20, record.ConnectTime())
}
