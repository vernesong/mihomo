package smart

import (
	"net/netip"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"
	"github.com/stretchr/testify/require"
)

func TestPinConcurrentResults(t *testing.T) {
	now := time.Unix(1000, 0)
	key := PinKey{Instance: 1, Host: "flow.example.test", Port: 443, Network: C.TCP}
	generation := PinGeneration{Membership: 1, Target: "Match [test]"}
	for _, tc := range []struct {
		name   string
		winner uint32
	}{
		{"older dial completes first", 1},
		{"newer dial completes first", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache := NewPinCache(8, time.Minute)
			attempts := [2]PinAttempt{cache.Begin(key, generation, 1, now), cache.Begin(key, generation, 2, now)}
			loser := 3 - tc.winner
			require.True(t, cache.Publish(attempts[tc.winner-1], tc.winner, now))
			require.False(t, cache.Publish(attempts[loser-1], loser, now.Add(time.Second)))
			require.False(t, cache.Fail(attempts[loser-1], tc.winner))
			require.Equal(t, tc.winner, cache.Begin(key, generation, 3, now).Winner)
		})
	}
}

func TestPinFailureChecksVersionAndWinner(t *testing.T) {
	now := time.Unix(1000, 0)
	key := PinKey{Instance: 1, Host: "flow.example.test", Port: 443, Network: C.TCP}
	generation := PinGeneration{Membership: 1, Target: "Match [test]"}
	cache := NewPinCache(8, time.Minute)

	require.True(t, cache.Publish(cache.Begin(key, generation, 1, now), 1, now))
	oldA := cache.Begin(key, generation, 2, now)
	require.False(t, cache.Fail(oldA, 2))
	require.True(t, cache.Publish(cache.Begin(key, generation, 3, now), 2, now))
	require.True(t, cache.Publish(cache.Begin(key, generation, 4, now), 1, now))
	require.False(t, cache.Fail(oldA, 1))
	currentA := cache.Begin(key, generation, 5, now)
	require.EqualValues(t, 1, currentA.Winner)
	require.True(t, cache.Fail(currentA, 1))
	require.Zero(t, cache.Begin(key, generation, 6, now).Winner)
}

func TestPinEvictionCannotBeRecreatedByOldAttempt(t *testing.T) {
	now := time.Unix(1000, 0)
	key := PinKey{Instance: 1, Address: netip.MustParseAddr("192.0.2.1"), Port: 443, Network: C.TCP}
	generation := PinGeneration{Membership: 1, Target: "test"}
	cache := NewPinCache(1, time.Minute)
	require.True(t, cache.Publish(cache.Begin(key, generation, 1, now), 1, now))
	old := cache.Begin(key, generation, 2, now)

	other := key
	other.Port++
	cache.Begin(other, generation, 3, now)
	require.False(t, cache.Publish(old, 1, now))
	require.False(t, cache.Fail(old, 1))

	recreated := cache.Begin(key, generation, 4, now)
	require.Zero(t, recreated.Winner)
	require.True(t, cache.Publish(recreated, 1, now))
	require.False(t, cache.Fail(old, 1))
	require.False(t, cache.Publish(old, 2, now))
	require.EqualValues(t, 1, cache.Begin(key, generation, 5, now).Winner)
}

func TestPinGenerationRejectsOldMembershipAndPolicy(t *testing.T) {
	now := time.Unix(1000, 0)
	key := PinKey{Instance: 1, Host: "flow.example.test", Port: 443, Network: C.TCP}
	first := PinGeneration{Membership: 1, Policy: 1, Target: "Match [test]"}
	cache := NewPinCache(8, time.Minute)
	require.True(t, cache.Publish(cache.Begin(key, first, 1, now), 1, now))
	old := cache.Begin(key, first, 2, now)

	replaced := first
	replaced.Membership++
	next := cache.Begin(key, replaced, 3, now)
	require.Zero(t, next.Winner)
	// Member 1 now identifies a different outbound under the same name.
	require.True(t, cache.Publish(next, 1, now))
	require.False(t, cache.Fail(old, 1))
	require.False(t, cache.Publish(cache.Begin(key, first, 4, now), 2, now))
	require.EqualValues(t, 1, cache.Begin(key, replaced, 5, now).Winner)

	noLongerManual := replaced
	noLongerManual.Policy++
	pending := cache.Begin(key, replaced, 6, now)
	require.Zero(t, cache.Begin(key, noLongerManual, 7, now).Winner)
	require.False(t, cache.Publish(pending, 1, now))
}

func TestPinRekeyInvalidatesOnlyTheBoundEndpoint(t *testing.T) {
	now := time.Unix(1000, 0)
	key := PinKey{Instance: 1, Host: "flow.example.test", Port: 443, Network: C.TCP}
	other := key
	other.Port++
	group := PinGeneration{Membership: 1, Target: "64496"}
	cache := NewPinCache(8, time.Minute)
	require.True(t, cache.Publish(cache.Begin(key, group, 1, now), 1, now))
	require.True(t, cache.Publish(cache.Begin(other, group, 2, now), 2, now))
	pending := cache.Begin(key, group, 3, now)
	rekeyed := group
	rekeyed.Target = "flow.example.test"
	require.Zero(t, cache.Begin(key, rekeyed, 4, now).Winner)
	require.False(t, cache.Publish(pending, 1, now))
	require.False(t, cache.Publish(cache.Begin(key, group, 2, now), 1, now))
	require.EqualValues(t, 2, cache.Begin(other, group, 5, now).Winner)
}

func TestPinRefreshIsNotAConfirmation(t *testing.T) {
	now := time.Unix(1000, 0)
	key := PinKey{Instance: 1, Host: "flow.example.test", Port: 443, Network: C.TCP}
	generation := PinGeneration{Membership: 1, Target: "test"}
	cache := NewPinCache(8, time.Minute)
	require.True(t, cache.Publish(cache.Begin(key, generation, 1, now), 1, now))

	later := now.Add(time.Minute)
	stale := cache.Begin(key, generation, 2, later)
	require.True(t, stale.Expired)
	require.True(t, cache.StartRefresh(stale))
	require.False(t, cache.StartRefresh(stale))
	require.True(t, cache.FinishRefresh(stale, []string{"B", "A"}))
	refreshed := cache.Begin(key, generation, 3, later)
	require.EqualValues(t, 1, refreshed.Winner)
	require.True(t, refreshed.Expired)
	require.Equal(t, []string{"B", "A"}, refreshed.Candidates)

	require.True(t, cache.Publish(refreshed, 2, later))
	require.False(t, cache.FinishRefresh(stale, []string{"A"}))
	current := cache.Begin(key, generation, 4, later)
	require.EqualValues(t, 2, current.Winner)
	require.False(t, current.Expired)
	require.Empty(t, current.Candidates)
}
