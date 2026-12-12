package stream

import (
	"sync"
	"time"
)

// placeholderCooldownTTL is the initial cooldown window after a URL first
// returns a finite black placeholder. Repeated consecutive placeholder
// verdicts escalate along placeholderBackoffSchedule (up to 30m) so persistently
// dead primaries do not download multi-megabyte placeholders every minute, and
// clear resets the state immediately if the URL returns live media.
const (
	placeholderCooldownTTL       = time.Minute
	placeholderCooldownMaxTTL    = 30 * time.Minute
	placeholderCooldownMemoryTTL = 2 * placeholderCooldownMaxTTL
)

var placeholderBackoffSchedule = [...]time.Duration{
	placeholderCooldownTTL,
	4 * time.Minute,
	15 * time.Minute,
	placeholderCooldownMaxTTL,
}

type placeholderEntry struct {
	until    time.Time
	lastSeen time.Time
	strikes  int
}

// placeholderCooldown remembers upstream URLs whose last answer was the
// provider's black placeholder. A nil *placeholderCooldown remembers nothing,
// so streamers built outside a Pool keep asking the provider every time.
type placeholderCooldown struct {
	mu      sync.Mutex
	entries map[string]placeholderEntry
}

func newPlaceholderCooldown() *placeholderCooldown {
	return &placeholderCooldown{entries: make(map[string]placeholderEntry)}
}

// active reports whether rawURL is currently inside its black-placeholder
// cooldown window.
func (c *placeholderCooldown) active(rawURL string, now time.Time) bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[rawURL]
	return ok && now.Before(entry.until)
}

// mark records a fresh black-placeholder verdict for rawURL, escalates the
// backoff window on consecutive hits within placeholderCooldownMemoryTTL, and
// prunes expired entries so the map stays bounded.
func (c *placeholderCooldown) mark(rawURL string, now time.Time) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for u, e := range c.entries {
		if !now.Before(e.until) && now.Sub(e.lastSeen) >= placeholderCooldownMemoryTTL {
			delete(c.entries, u)
		}
	}
	strikes := 1
	if prev, ok := c.entries[rawURL]; ok && now.Sub(prev.lastSeen) < placeholderCooldownMemoryTTL {
		strikes = prev.strikes + 1
	}
	idx := strikes - 1
	if idx >= len(placeholderBackoffSchedule) {
		idx = len(placeholderBackoffSchedule) - 1
	}
	c.entries[rawURL] = placeholderEntry{
		until:    now.Add(placeholderBackoffSchedule[idx]),
		lastSeen: now,
		strikes:  strikes,
	}
}

// clear forgets any prior black-placeholder strikes for rawURL after it
// succeeds as a real stream.
func (c *placeholderCooldown) clear(rawURL string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.entries, rawURL)
}
