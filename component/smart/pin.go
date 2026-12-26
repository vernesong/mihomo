package smart

import (
	"net/netip"
	"sync"
	"time"

	"github.com/metacubex/mihomo/common/lru"
	C "github.com/metacubex/mihomo/constant"
)

// PinKey scopes a selection to a physical destination and its original rule.
// The effective target (for example an ASN) is a versioned binding of this key.
type PinKey struct {
	Instance uint64
	Config   string
	Group    string
	Rule     string
	Network  C.NetWork
	Host     string
	Address  netip.Addr
	Port     uint16
}

type PinGeneration struct {
	Policy     uint64
	Membership uint64
	Target     string
}

// PinAttempt captures a version of the entry before any network operation.
// Winner is an index in the captured membership plus one. Zero is unpinned.
type PinAttempt struct {
	Winner       uint32
	Deprioritize uint32
	Expired      bool
	Candidates   []string
	key          PinKey
	cell         *pinCell
	revision     uint64
}

func (p PinAttempt) Empty() bool { return p.cell == nil }

type pinCell struct {
	generation PinGeneration
	order      uint64
	revision   uint64
	winner     uint32
	unanswered uint32
	expires    time.Time
	candidates []string
	refreshing bool
}

// PinCache uses the LRU for capacity and protects entry identity and revisions
// with the same mutex as eviction, resize, and administrative clearing.
type PinCache struct {
	mu      sync.Mutex
	entries *lru.LruCache[PinKey, *pinCell]
	ttl     time.Duration
}

func NewPinCache(limit int, ttl time.Duration) *PinCache {
	return &PinCache{
		entries: lru.New(lru.WithSize[PinKey, *pinCell](limit)),
		ttl:     ttl,
	}
}

func (c *PinCache) Begin(key PinKey, generation PinGeneration, order uint64, now time.Time) PinAttempt {
	c.mu.Lock()
	defer c.mu.Unlock()

	cell, _ := c.entries.Get(key)
	if cell != nil && cell.generation != generation {
		if generation.Policy < cell.generation.Policy ||
			generation.Membership < cell.generation.Membership ||
			(generation.Policy == cell.generation.Policy &&
				generation.Membership == cell.generation.Membership && order < cell.order) {
			return PinAttempt{}
		}
		cell = nil
	}
	if cell == nil {
		cell = &pinCell{generation: generation}
		c.entries.Set(key, cell)
	}
	if order > cell.order {
		cell.order = order
	}
	return pinAttempt(key, cell, now)
}

func (c *PinCache) Peek(key PinKey, generation PinGeneration, now time.Time) PinAttempt {
	c.mu.Lock()
	defer c.mu.Unlock()

	cell, _ := c.entries.Get(key)
	if cell == nil || cell.generation != generation {
		return PinAttempt{}
	}
	return pinAttempt(key, cell, now)
}

// Latest returns the attempt with the state its own publication left behind.
func (c *PinCache) Latest(attempt PinAttempt, now time.Time) PinAttempt {
	c.mu.Lock()
	defer c.mu.Unlock()

	if attempt.cell == nil {
		return PinAttempt{}
	}
	if cell, _ := c.entries.Get(attempt.key); cell != attempt.cell {
		return PinAttempt{}
	}
	return pinAttempt(attempt.key, attempt.cell, now)
}

func pinAttempt(key PinKey, cell *pinCell, now time.Time) PinAttempt {
	var deprioritize uint32
	if now.Before(cell.expires) {
		deprioritize = cell.unanswered
	}
	return PinAttempt{
		Deprioritize: deprioritize,
		Winner:       cell.winner,
		Expired:      cell.winner != 0 && !now.Before(cell.expires),
		Candidates:   cell.candidates,
		key:          key,
		cell:         cell,
		revision:     cell.revision,
	}
}

func (c *PinCache) current(attempt PinAttempt) *pinCell {
	if attempt.cell == nil {
		return nil
	}
	cell, _ := c.entries.Get(attempt.key)
	if cell != attempt.cell || cell.revision != attempt.revision {
		return nil
	}
	return cell
}

// Publish accepts the first successful result for a revision. Begin order
// arbitrates target bindings and does not give a later dial publication priority.
func (c *PinCache) Publish(attempt PinAttempt, winner uint32, now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	cell := c.current(attempt)
	if cell == nil || winner == 0 {
		return false
	}
	cell.revision++
	if cell.winner != winner || attempt.Expired {
		cell.expires = now.Add(c.ttl)
	}
	cell.winner = winner
	cell.unanswered = 0
	cell.candidates = nil
	cell.refreshing = false
	return true
}

// NoReply gives another member a chance on the next request to this UDP
// endpoint. Never penalize the whole node, or undo a newer reply.
func (c *PinCache) NoReply(attempt PinAttempt, member uint32, now time.Time) {
	if attempt.key.Network == C.UDP {
		c.deprioritize(attempt, member, now)
	}
}

// A blocked first write can exhaust the entire tunnel deadline, leaving
// no opportunity to try a different member until the next TCP connection.
func (c *PinCache) HandshakeFailed(attempt PinAttempt, member uint32, now time.Time) {
	if attempt.key.Network == C.TCP {
		c.deprioritize(attempt, member, now)
	}
}

func (c *PinCache) deprioritize(attempt PinAttempt, member uint32, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()

	cell := c.current(attempt)
	if cell == nil || member == 0 {
		return
	}
	if cell.winner != 0 && cell.winner != member {
		// The failed member came from the refreshed candidates of an expired pin.
		// Return to the previous winner instead of trying it again on every request.
		if attempt.Expired {
			cell.revision++
			cell.unanswered = 0
			cell.expires = now.Add(c.ttl)
			cell.candidates = nil
			cell.refreshing = false
		}
		return
	}
	cell.revision++
	cell.winner = 0
	cell.unanswered = member
	cell.expires = now.Add(30 * time.Second)
	cell.candidates = nil
	cell.refreshing = false
}

// Reconsider revokes the observed winner and its outstanding refreshes/results
// while keeping the key and generation reserved for a new selection.
func (c *PinCache) Reconsider(attempt PinAttempt, now time.Time) (PinAttempt, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	cell := c.current(attempt)
	if cell == nil || attempt.Winner == 0 {
		return PinAttempt{}, false
	}
	cell.revision++
	cell.winner = 0
	cell.expires = time.Time{}
	cell.candidates = nil
	cell.refreshing = false
	return pinAttempt(attempt.key, cell, now), true
}

func (c *PinCache) Fail(attempt PinAttempt, failed uint32) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	cell := c.current(attempt)
	if cell == nil || failed == 0 || cell.winner != failed {
		return false
	}
	c.entries.Delete(attempt.key)
	return true
}

func (c *PinCache) StartRefresh(attempt PinAttempt) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	cell := c.current(attempt)
	if cell == nil || !attempt.Expired || cell.refreshing || len(cell.candidates) != 0 {
		return false
	}
	cell.refreshing = true
	return true
}

func (c *PinCache) FinishRefresh(attempt PinAttempt, candidates []string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	cell := c.current(attempt)
	if cell == nil || !cell.refreshing {
		return false
	}
	cell.refreshing = false
	cell.candidates = append([]string(nil), candidates...)
	return true
}

func (c *PinCache) resize(limit int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries.SetMaxSize(limit)
}

func (c *PinCache) clear() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries.Clear()
}

func (c *PinCache) clearScope(config, group string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries.RemoveIf(func(key PinKey) bool {
		return key.Config == config && (group == "" || key.Group == group)
	})
}

func (c *PinCache) ClearInstance(instance uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries.RemoveIf(func(key PinKey) bool { return key.Instance == instance })
}
