package fault

import (
	"sync"
	"time"
)

// Webhooks makes rush's receiver of settle's webhooks fail, one sale's
// session at a time: settle sends them again later, and the sagas learn
// the payments' outcomes by asking settle meanwhile.
type Webhooks struct {
	// For is how long the receiver stays broken; Cooldown how long after
	// that it may be broken again.
	For, Cooldown time.Duration
	now           func() time.Time

	mu      sync.Mutex
	session string
	until   time.Time
}

// NewWebhooks returns a breaker of the receiver.
func NewWebhooks(breakFor, cooldown time.Duration) *Webhooks {
	return &Webhooks{For: breakFor, Cooldown: cooldown, now: time.Now}
}

// Break breaks the receiver for the session, now until the time it
// returns. While it is broken, or cooling down after, it returns a
// *CooldownError.
func (w *Webhooks) Break(session string) (time.Time, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	now := w.now()
	if wait := w.until.Add(w.Cooldown).Sub(now); !w.until.IsZero() && wait > 0 {
		return time.Time{}, &CooldownError{Wait: wait}
	}
	w.session, w.until = session, now.Add(w.For)
	return w.until, nil
}

// Broken reports whether the receiver fails the session's webhooks now.
func (w *Webhooks) Broken(session string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return session == w.session && w.now().Before(w.until)
}

// State tells until when the session's receiver is broken, zero if it is
// not, and when it may be broken next, zero if now.
func (w *Webhooks) State(session string) (until, readyAt time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()
	now := w.now()
	if session == w.session && now.Before(w.until) {
		until = w.until
	}
	if ready := w.until.Add(w.Cooldown); !w.until.IsZero() && now.Before(ready) {
		readyAt = ready
	}
	return until, readyAt
}
