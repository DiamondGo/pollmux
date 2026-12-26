package main

import (
	"context"
	"io"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/DiamondGo/pollmux"
)

// closeMarker closes a raw-mode session (-close-on).
const closeMarker = "<<close>>"

func startServer(t *testing.T, mode string, cfg pollmux.ServerConfig) string {
	t.Helper()
	serve, err := sessionServer(mode, "hello\n", closeMarker)
	if err != nil {
		t.Fatal(err)
	}
	hooks := pollmux.Hooks{OnConnect: func(s *pollmux.Session, _ map[string]string) error {
		go serve(s)
		return nil
	}}
	store := pollmux.NewSessionStore()
	ts := httptest.NewServer(routes(store, cfg, hooks, "/tunnel"))
	t.Cleanup(func() {
		for _, s := range store.All() {
			s.Close()
		}
		ts.Close()
	})
	return ts.URL
}

func connect(t *testing.T, c *pollmux.Connector) pollmux.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := c.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

func roundTrip(t *testing.T, rw io.ReadWriter, msg string) {
	t.Helper()
	if _, err := io.WriteString(rw, msg); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(msg))
	if _, err := io.ReadFull(rw, got); err != nil {
		t.Fatal(err)
	}
	if string(got) != msg {
		t.Fatalf("echo = %q, want %q", got, msg)
	}
}

func TestRawEcho(t *testing.T) {
	url := startServer(t, "raw", pollmux.ServerConfig{})
	roundTrip(t, connect(t, &pollmux.Connector{BaseURL: url}), "raw bytes")
}

func TestRawCloseOn(t *testing.T) {
	url := startServer(t, "raw", pollmux.ServerConfig{})
	conn := connect(t, &pollmux.Connector{BaseURL: url})
	roundTrip(t, conn, "before")
	if _, err := io.WriteString(conn, "x"+closeMarker); err != nil {
		t.Fatal(err)
	}
	if n, err := conn.Read(make([]byte, 16)); err == nil {
		t.Fatalf("read %d bytes after the close marker, want the session to end", n)
	}
}

func TestYamuxEcho(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  pollmux.ServerConfig
		c    func(url string) *pollmux.Connector
	}{
		{"batch", pollmux.ServerConfig{}, func(url string) *pollmux.Connector {
			return &pollmux.Connector{BaseURL: url}
		}},
		{"stream", pollmux.ServerConfig{PollMode: pollmux.PollModeStream}, func(url string) *pollmux.Connector {
			return &pollmux.Connector{BaseURL: url, PreferStream: true, UploadStreamPreference: pollmux.PollModeStream}
		}},
		{"websocket", pollmux.ServerConfig{EnableWebSocket: true}, func(url string) *pollmux.Connector {
			return &pollmux.Connector{BaseURL: url, PreferWebSocket: true}
		}},
		{"resume", pollmux.ServerConfig{EnableWebSocket: true, EnableResume: true}, func(url string) *pollmux.Connector {
			return &pollmux.Connector{BaseURL: url, PreferWebSocket: true, PreferResume: true}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sess, err := pollmux.ClientSession(connect(t, tc.c(startServer(t, "yamux-echo", tc.cfg))))
			if err != nil {
				t.Fatal(err)
			}
			defer sess.Close()
			for range 3 {
				st, err := sess.OpenStream()
				if err != nil {
					t.Fatal(err)
				}
				roundTrip(t, st, "over yamux")
				st.Close()
			}
		})
	}
}

func TestYamuxOpen(t *testing.T) {
	url := startServer(t, "yamux-open", pollmux.ServerConfig{})
	sess, err := pollmux.ServerSession(connect(t, &pollmux.Connector{BaseURL: url}))
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	st, err := sess.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}
	greeting := make([]byte, len("hello\n"))
	if _, err := io.ReadFull(st, greeting); err != nil || string(greeting) != "hello\n" {
		t.Fatalf("greeting = %q, %v", greeting, err)
	}
	roundTrip(t, st, "back")
}
