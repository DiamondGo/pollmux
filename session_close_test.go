package pollmux

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

// TestSweeperForgetsClosedSessions covers a session the application closed
// itself through Session.Close, as closing a yamux session over it does. It
// answers 410 while the server still knows it, and the sweeper forgets it
// once it has been idle past session_timeout, silently: OnDisconnect is only
// for sessions the server ends. Before, the sweeper skipped closed sessions,
// so they stayed in the store for good.
func TestSweeperForgetsClosedSessions(t *testing.T) {
	for _, tc := range []struct {
		name    string
		cfg     ServerConfig
		connect func(*testing.T, *httptest.Server) ConnectResponse
	}{
		{"batch", testServerConfig(), connectOK},
		{"resumable stream", testResumeServerConfig(), connectResumableStream},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var disconnects atomic.Int32
			ts, st := newTestServer(t, tc.cfg, Hooks{
				OnDisconnect: func(*Session, DisconnectReason) { disconnects.Add(1) },
			})
			stop := StartSweeper(st, tc.cfg, Hooks{
				OnDisconnect: func(*Session, DisconnectReason) { disconnects.Add(1) },
			})
			t.Cleanup(stop)
			cr := tc.connect(t, ts)
			s, ok := st.Get(cr.SessionID)
			if !ok {
				t.Fatal("session not in the store after connect")
			}

			s.Close()
			resp := poll(t, ts, cr.SessionID, nil, map[string]string{"X-Send-Only": "true"})
			resp.Body.Close()
			if resp.StatusCode != http.StatusGone {
				t.Fatalf("poll right after close = %d, want 410", resp.StatusCode)
			}

			time.Sleep(tc.cfg.SessionTimeout / 2)
			if _, ok := st.Get(cr.SessionID); !ok {
				t.Fatal("closed session forgotten before SessionTimeout")
			}
			waitFor(t, 5*tc.cfg.SessionTimeout, func() bool { return st.Len() == 0 })
			resp = poll(t, ts, cr.SessionID, nil, map[string]string{"X-Send-Only": "true"})
			resp.Body.Close()
			if resp.StatusCode != http.StatusNotFound {
				t.Fatalf("poll once forgotten = %d, want 404", resp.StatusCode)
			}
			if n := disconnects.Load(); n != 0 {
				t.Fatalf("OnDisconnect ran %d times for an application-closed session, want 0", n)
			}
		})
	}
}
