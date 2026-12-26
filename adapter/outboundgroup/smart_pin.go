package outboundgroup

import (
	"context"
	"strings"
	"time"

	"github.com/metacubex/mihomo/adapter/provider"
	"github.com/metacubex/mihomo/component/smart"
	C "github.com/metacubex/mihomo/constant"

	"github.com/samber/lo"
)

// The epoch distinguishes a new manual choice even when the name is reused.
type smartManualSelection struct {
	name  string
	epoch uint64
}

type smartDialPlan struct {
	proxies    []C.Proxy
	members    []C.Proxy
	generation smart.PinGeneration
	pin        smart.PinAttempt
	pinned     bool
	keepPin    bool
	refresh    bool
}

func (p smartDialPlan) pinnedProxy() C.Proxy {
	if p.pin.Winner == 0 || p.pin.Winner > uint32(len(p.members)) {
		return nil
	}
	return p.members[p.pin.Winner-1]
}

func (p smartDialPlan) memberID(proxy C.Proxy) uint32 {
	for i, member := range p.members {
		if member == proxy {
			return uint32(i + 1)
		}
	}
	return 0
}

func (s *Smart) pinInstance() uint64 {
	instance := s.pinID.Load()
	if instance == 0 {
		s.pinID.CompareAndSwap(0, smartPinInstances.Add(1))
		instance = s.pinID.Load()
	}
	return instance
}

func (s *Smart) planProxies(ctx context.Context, metadata *C.Metadata, touch, reserve bool) smartDialPlan {
	var order uint64
	if reserve {
		order = s.pinOrder.Add(1)
	}
	if metadata.SmartRuleTarget == "" && smart.IsRuleTarget(metadata.SmartTarget) {
		metadata.SmartRuleTarget = metadata.SmartTarget
	}
	s.classifyTarget(ctx, metadata)

	members, membership := s.proxySnapshot(touch)
	policy := s.manualSelection.Load()
	plan := smartDialPlan{
		members: members,
		generation: smart.PinGeneration{
			Policy: policy.epoch, Membership: membership, Target: metadata.SmartTarget,
		},
	}
	if policy.name != "" {
		for _, proxy := range members {
			if proxy.Name() == policy.name {
				if metadata.NetWork == C.UDP && !proxy.SupportUDP() {
					return plan
				}
				plan.proxies = []C.Proxy{proxy}
				plan.pinned = true
				return plan
			}
		}
	}
	isUDP := metadata.NetWork == C.UDP
	destination := metadata.Pure()
	key := smart.PinKey{
		Instance: s.pinInstance(), Config: s.configName, Group: s.Name(),
		Rule: metadata.SmartRuleTarget, Network: metadata.NetWork, Host: strings.TrimSuffix(strings.ToLower(destination.Host), "."),
		Port: destination.DstPort,
	}
	if key.Host == "" {
		key.Address = destination.DstIP.Unmap()
	}
	cache := s.store.Pins()
	now := time.Now()
	if !s.pinClosed.Load() {
		if reserve {
			plan.pin = cache.Begin(key, plan.generation, order, now)
		} else {
			plan.pin = cache.Peek(key, plan.generation, now)
		}
	}

	var names []string
	var weights []float64
	var pinned C.Proxy
	winner := plan.pinnedProxy()
	// Decide from the winner's current exit state. Confirmation can come from
	// another node's control answer or from deferred exit evidence being replayed.
	for retries := 0; winner != nil && s.exitWatch.Defer(metadata.WildcardTarget, winner.Name(), now, smart.ProbeTimeout); retries++ {
		if !reserve || retries >= 2 {
			plan.keepPin = true
			winner = nil
			break
		}
		if attempt, ok := cache.Reconsider(plan.pin, now); ok {
			plan.pin = attempt
			winner = nil
			break
		}
		// A dial or another reconsideration changed this revision. Judge its
		// current winner independently before changing anything else.
		plan.pin = cache.Begin(key, plan.generation, order, now)
		winner = plan.pinnedProxy()
	}
	if winner != nil && (!isUDP || winner.SupportUDP()) {
		plan.pinned = true
		pinned = winner
		if plan.pin.Expired {
			if len(plan.pin.Candidates) != 0 {
				pinned = nil
				names = plan.pin.Candidates
				if name := winner.Name(); !lo.Contains(names, name) {
					// The list is dialed as is. Keep the member that works now as
					// the last resort, the ranking may only know unreachable ones.
					names = append(append(make([]string, 0, len(names)+1), names...), name)
				}
				plan.refresh = true
			} else if reserve && cache.StartRefresh(plan.pin) {
				target := metadata.SmartTarget
				go func(attempt smart.PinAttempt) {
					ranked, _ := s.rankedProxies(target, isUDP)
					cache.FinishRefresh(attempt, ranked)
				}(plan.pin)
			}
		}
	} else {
		names, weights = s.rankedProxies(metadata.SmartTarget, isUDP)
	}

	proxies, softSkipped := s.filterProxies(metadata, metadata.WildcardTarget, pinned, names, weights, members, maxSelected, isUDP)
	if id := plan.pin.Deprioritize; id > 0 && id <= uint32(len(members)) && len(proxies) > 1 && proxies[0] == members[id-1] {
		proxies[0], proxies[1] = proxies[1], proxies[0]
	}
	plan.proxies = proxies
	plan.keepPin = plan.keepPin || (plan.pinned && softSkipped)
	return plan
}

// Leave a third of the caller's remaining time for failover. Manual
// selections and groups with no usable alternative keep the full budget.
func (p *smartDialPlan) attemptTimeout(ctx context.Context, timeout time.Duration, end int, udp bool, testURL string) time.Duration {
	deadline, ok := ctx.Deadline()
	if !ok {
		return timeout
	}
	budget := time.Until(deadline) * 2 / 3
	if timeout <= budget || budget <= 0 {
		return timeout
	}
	if end < len(p.proxies) {
		return budget
	}
	if winner := p.pinnedProxy(); winner != nil && len(p.proxies) == 1 && p.proxies[0] == winner {
		for _, other := range p.members {
			if other != winner && (!udp || other.SupportUDP()) && other.AliveForTestUrl(testURL) {
				return budget
			}
		}
	}
	return timeout
}

// A healthy pin deliberately has no padded candidates. Only after a real
// failure, release that revision and rank the other members of this snapshot.
func (s *Smart) retryPinned(plan *smartDialPlan, metadata *C.Metadata, failed C.Proxy) {
	if len(plan.proxies) != 1 || failed != plan.pinnedProxy() || len(plan.members) < 2 || plan.keepPin {
		return
	}
	if !s.pinPlanCurrent(plan.generation) {
		return
	}
	attempt, ok := s.store.Pins().Reconsider(plan.pin, time.Now())
	if !ok {
		return
	}
	plan.pin = attempt
	udp := metadata.NetWork == C.UDP
	names, weights := s.rankedProxies(metadata.SmartTarget, udp)
	others, _ := s.filterProxies(metadata, metadata.WildcardTarget, nil, names, weights, plan.members, maxSelected, udp)
	for _, other := range others {
		if other != failed {
			plan.proxies = append(plan.proxies, other)
		}
	}
}

func (s *Smart) rankedProxies(target string, udp bool) ([]string, []float64) {
	suffix := "|t"
	if udp {
		suffix = "|u"
	}
	result, _, _ := s.freshNodesGroup.Do(target+suffix, func() (nodeResult, error) {
		if names, weights := s.store.GetPrefetchResult(s.Name(), s.configName, target, udp); len(names) != 0 {
			return nodeResult{names, weights}, nil
		}
		if names, weights, err := s.store.GetBestProxyForTarget(s.Name(), s.configName, target, udp); err == nil && len(names) != 0 {
			return nodeResult{names, weights}, nil
		}
		return nodeResult{}, nil
	})
	return result.names, result.weights
}

func (s *Smart) pinPlanCurrent(generation smart.PinGeneration) bool {
	if s.pinClosed.Load() || generation.Policy != s.manualSelection.Load().epoch {
		return false
	}
	_, current := s.proxySnapshot(false)
	return generation.Membership == current
}

func (s *Smart) publishPin(pin smart.PinAttempt, generation smart.PinGeneration, member uint32, proxy C.Proxy, network C.NetWork, wildcardTarget string) {
	if member == 0 || (network == C.UDP && !proxy.SupportUDP()) {
		return
	}
	s.lastWorking.Store(proxy.Name())
	// While no member passes the health check, one that just worked is the best choice.
	if !proxy.AliveForTestUrl(s.testUrl) && lo.ContainsBy(s.GetProxies(false), func(p C.Proxy) bool {
		return p.AliveForTestUrl(s.testUrl)
	}) {
		return
	}
	// A half-open dial may carry traffic. Its transport success does not prove
	// the exit recovered, and an older dial may finish after confirmation.
	if s.pinPlanCurrent(generation) && !s.exitWatch.Suspected(wildcardTarget, proxy.Name()) {
		s.store.Pins().Publish(pin, member, time.Now())
	}
}

func (s *Smart) invalidatePin(pin smart.PinAttempt, generation smart.PinGeneration) {
	if pin.Winner != 0 && s.pinPlanCurrent(generation) {
		s.store.Pins().Fail(pin, pin.Winner)
	}
}

func (s *Smart) containsMember(proxy C.Proxy) bool {
	for _, current := range s.GetProxies(false) {
		if current == proxy {
			return true
		}
	}
	return false
}

// holdMemberFeedback checks object identity while holding the same barrier that
// publishes provider replacements. The caller must release it after committing
// feedback, and must do network work outside the barrier.
func (s *Smart) holdMemberFeedback(proxy C.Proxy) (release func(), ok bool) {
	if s.pinClosed.Load() {
		return nil, false
	}
	return s.holdMemberSample(proxy)
}

// Connections can outlive a reload. Drain their statistics without publishing
// any new route or probe decision for the retired group.
func (s *Smart) holdMemberSample(proxy C.Proxy) (release func(), ok bool) {
	release = provider.HoldProxyMembership()
	if !s.containsMember(proxy) {
		release()
		return nil, false
	}
	return release, true
}

func (s *Smart) applyExitFeedback(proxy C.Proxy, apply func()) {
	if release, ok := s.holdMemberFeedback(proxy); ok {
		defer release()
		apply()
	}
}
