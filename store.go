package pollmux

import (
	"sort"
	"sync"
	"time"
)

// SessionStore holds live sessions by id. Applications normally do not add to
// it directly — ConnectHandler does that — but they read from it to answer
// status queries and to close everything during shutdown.
type SessionStore struct {
	mu       sync.RWMutex
	sessions map[string]*Session

	// maxDetachedResumable caps how many resumable sessions may sit
	// detached at once; the sweeper evicts the longest-detached beyond it.
	// Zero means no cap. Set by StartSweeper from ServerConfig.
	maxDetachedResumable int
}

// NewSessionStore creates an empty store.
func NewSessionStore() *SessionStore {
	return &SessionStore{sessions: make(map[string]*Session)}
}

// add registers a session. Called by ConnectHandler before Hooks.OnConnect, so
// that a poll racing ahead of the application's own bookkeeping still finds the
// session.
func (st *SessionStore) add(s *Session) {
	st.mu.Lock()
	defer st.mu.Unlock()
	st.sessions[s.ID] = s
}

// Get returns the session with the given id.
func (st *SessionStore) Get(id string) (*Session, bool) {
	st.mu.RLock()
	defer st.mu.RUnlock()
	s, ok := st.sessions[id]
	return s, ok
}

// Remove drops a session from the store. It does not close the session.
func (st *SessionStore) Remove(id string) {
	st.mu.Lock()
	defer st.mu.Unlock()
	delete(st.sessions, id)
}

// All returns a snapshot of the live sessions.
func (st *SessionStore) All() []*Session {
	st.mu.RLock()
	defer st.mu.RUnlock()
	out := make([]*Session, 0, len(st.sessions))
	for _, s := range st.sessions {
		out = append(out, s)
	}
	return out
}

// Len returns the number of live sessions.
func (st *SessionStore) Len() int {
	st.mu.RLock()
	defer st.mu.RUnlock()
	return len(st.sessions)
}

// StartSweeper scans every interval and evicts sessions idle longer than
// timeout. Each evicted session is removed from the store, closed, and then
// passed to onEvict (which may be nil).
//
// A session with a poll in flight is never evicted regardless of how old its
// last activity is: a parked poll means the client is holding a TCP connection
// open right now. Combined with a session timeout of twice the poll timeout,
// this is what brings worst-case detection down from minutes to roughly one
// poll cycle (A3).
//
// The returned stop function is idempotent and waits for the sweeper goroutine
// to exit, so a caller can rely on no further onEvict calls after it returns.
func (st *SessionStore) StartSweeper(interval, timeout time.Duration, onEvict func(*Session)) (stop func()) {
	if interval <= 0 {
		interval = DefaultSweepInterval
	}
	if timeout <= 0 {
		timeout = DefaultSessionTimeout
	}

	done := make(chan struct{})
	var wg sync.WaitGroup

	wg.Go(func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				st.sweep(timeout, onEvict)
			}
		}
	})

	var once sync.Once
	return func() {
		once.Do(func() { close(done) })
		wg.Wait()
	}
}

// removeAndMarkClosed removes s only if it is still the store's current object.
// Lock order throughout lifecycle operations is SessionStore.mu -> Session.mu
// (-> reliable.mu, for the resumable checks).
//
// With requireIdle, a resumable session that is merely detached and still
// inside its grace period counts as busy: its client may be about to resume
// it, and closing it now would turn a recoverable blip into a dropped
// session.
func (st *SessionStore) removeAndMarkClosed(s *Session, requireIdle bool) bool {
	st.mu.Lock()
	defer st.mu.Unlock()
	if current, ok := st.sessions[s.ID]; !ok || current != s {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || (requireIdle && (s.pollInFlight != 0 || s.inResumeGraceLocked(time.Now()))) {
		return false
	}
	s.closed = true
	delete(st.sessions, s.ID)
	return true
}

// sweep evicts every session that has gone quiet past timeout with no poll
// parked on it. The final expiry and transport checks happen while holding both
// lifecycle locks, so a poll cannot attach between checking and removal.
//
// A resumable session is judged differently: while it is still resumable
// (its reliable layer is not broken), what matters is how long it has been
// detached, measured against its own resumeGrace rather than timeout — a
// resumable session that lost its transport is exactly the case the grace
// exists for. Beyond that, maxDetachedResumable bounds how many such
// sessions may wait at once; the longest-detached are evicted first. A
// pure-batch session is only counted once it has been detached longer than
// its normal gap between polls, so healthy clients are never the excess.
//
// A session the application closed with Session.Close stays in the store,
// answering 410, for timeout after it closed; it is then forgotten without
// onEvict, which only covers sessions the server ends, even if a request is
// still attached (an upload stream can outlive the close).
func (st *SessionStore) sweep(timeout time.Duration, onEvict func(*Session)) {
	now := time.Now()
	var expired []*Session
	var detached []*Session

	st.mu.Lock()
	for id, s := range st.sessions {
		s.mu.Lock()
		if s.closed && now.Sub(s.closedAt) > timeout {
			delete(st.sessions, id)
		}
		if !s.closed && s.pollInFlight == 0 {
			switch {
			case s.rs != nil && !s.rs.isBroken():
				if now.Sub(s.detachedAt) > s.resumeGrace {
					s.closed = true
					delete(st.sessions, id)
					expired = append(expired, s)
				} else if s.detachedBeyondPollGapLocked(now) {
					detached = append(detached, s)
				}
			case now.Sub(s.lastActive) > timeout:
				s.closed = true
				delete(st.sessions, id)
				expired = append(expired, s)
			}
		}
		s.mu.Unlock()
	}
	if max := st.maxDetachedResumable; max > 0 && len(detached) > max {
		// detachedAt was read under s.mu above and only changes when a
		// transport attaches or detaches, which needs s.mu; a stale value
		// here just means a slightly unfair pick, never a wrong eviction —
		// the recheck below is what decides.
		sort.Slice(detached, func(i, j int) bool { return detached[i].detachedAt.Before(detached[j].detachedAt) })
		for _, s := range detached[:len(detached)-max] {
			s.mu.Lock()
			if !s.closed && s.detachedBeyondPollGapLocked(now) {
				s.closed = true
				delete(st.sessions, s.ID)
				expired = append(expired, s)
			}
			s.mu.Unlock()
		}
	}
	st.mu.Unlock()

	// Pipe closing and application callbacks always happen outside locks.
	for _, s := range expired {
		s.closePipes()
		if onEvict != nil {
			onEvict(s)
		}
	}
}
