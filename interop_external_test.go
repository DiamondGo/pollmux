package pollmux_test

import (
	"bytes"
	"context"
	"io"
	"math/rand"
	"net"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/DiamondGo/pollmux"
)

// The reference client against an external server (POLLMUX_CONFORMANCE_SERVER,
// see conformance_test.go), over every transport combination the server can
// negotiate, WebSocket and resume included when POLLMUX_CONFORMANCE_OFFERS
// lists "websocket" and "resume".

func externalServer(t *testing.T, args ...string) string {
	t.Helper()
	command := os.Getenv("POLLMUX_CONFORMANCE_SERVER")
	if command == "" {
		t.Skip("set POLLMUX_CONFORMANCE_SERVER to test the client against another server")
	}
	return startExternal(t, append(strings.Fields(command), args...)...)
}

// group runs functions concurrently and keeps the first error.
type group struct {
	wg   sync.WaitGroup
	once sync.Once
	err  error
}

func (g *group) Go(f func() error) {
	g.wg.Add(1)
	go func() {
		defer g.wg.Done()
		if err := f(); err != nil {
			g.once.Do(func() { g.err = err })
		}
	}()
}

func (g *group) Wait() error {
	g.wg.Wait()
	return g.err
}

var externalTransports = []struct {
	name   string
	stream bool
	upload string
}{
	{"batch", false, pollmux.PollModeBatch},
	{"stream_download", true, pollmux.PollModeBatch},
	{"stream_both", true, pollmux.PollModeStream},
	{"stream_probed", true, ""},
}

func externalConnect(t *testing.T, url string, c *pollmux.Connector) pollmux.Conn {
	t.Helper()
	c.BaseURL = url
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	conn, err := c.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

func echoCheck(t *testing.T, rw io.ReadWriter, total, piece int) {
	t.Helper()
	data := make([]byte, total)
	rand.New(rand.NewSource(int64(total))).Read(data)
	var g group
	g.Go(func() error {
		for i := 0; i < total; i += piece {
			if _, err := rw.Write(data[i:min(i+piece, total)]); err != nil {
				return err
			}
		}
		return nil
	})
	got := make([]byte, total)
	g.Go(func() error {
		_, err := io.ReadFull(rw, got)
		return err
	})
	if err := g.Wait(); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("echoed bytes differ")
	}
}

func TestExternalRawEcho(t *testing.T) {
	url := externalServer(t, "-mode", "raw", "-poll-mode", "stream", "-max-send", "65536", "-poll-buffer", "32768")
	for _, tc := range externalTransports {
		t.Run(tc.name, func(t *testing.T) {
			echoCheck(t, externalConnect(t, url, &pollmux.Connector{PreferStream: tc.stream, UploadStreamPreference: tc.upload}), 1<<20, 10000)
		})
	}
}

func TestExternalYamuxEcho(t *testing.T) {
	url := externalServer(t, "-mode", "yamux-echo", "-poll-mode", "stream")
	for _, tc := range externalTransports {
		t.Run(tc.name, func(t *testing.T) {
			sess, err := pollmux.ClientSession(externalConnect(t, url, &pollmux.Connector{PreferStream: tc.stream, UploadStreamPreference: tc.upload}))
			if err != nil {
				t.Fatal(err)
			}
			defer sess.Close()
			var g group
			for i := range 8 {
				g.Go(func() error {
					st, err := sess.OpenStream()
					if err != nil {
						return err
					}
					defer st.Close()
					echoCheck(t, st, 256<<10+i, 7000)
					return nil
				})
			}
			if err := g.Wait(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestExternalYamuxOpen(t *testing.T) {
	url := externalServer(t, "-mode", "yamux-open", "-greeting", "hi there\n")
	sess, err := pollmux.ServerSession(externalConnect(t, url, &pollmux.Connector{}))
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	st, err := sess.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}
	greeting := make([]byte, len("hi there\n"))
	if _, err := io.ReadFull(st, greeting); err != nil || string(greeting) != "hi there\n" {
		t.Fatalf("greeting = %q, %v", greeting, err)
	}
	echoCheck(t, st, 100000, 3000)
}

func TestExternalAuth(t *testing.T) {
	url := externalServer(t, "-mode", "raw", "-token", "s3cret")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := (&pollmux.Connector{BaseURL: url, AuthToken: "wrong"}).Connect(ctx); err == nil {
		t.Fatal("connect with a wrong token succeeded")
	}
	echoCheck(t, externalConnect(t, url, &pollmux.Connector{AuthToken: "s3cret"}), 1000, 100)
}

func TestExternalServerCloseEndsConn(t *testing.T) {
	url := externalServer(t, "-mode", "raw", "-close-on", "<<bye>>", "-poll-mode", "stream")
	for _, tc := range externalTransports {
		t.Run(tc.name, func(t *testing.T) {
			conn := externalConnect(t, url, &pollmux.Connector{PreferStream: tc.stream, UploadStreamPreference: tc.upload})
			echoCheck(t, conn, 1000, 1000)
			if _, err := conn.Write([]byte("<<bye>>")); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() {
				_, err := conn.Read(make([]byte, 10))
				done <- err
			}()
			select {
			case err := <-done:
				if err == nil {
					t.Fatal("read data after the server closed the session")
				}
			case <-time.After(15 * time.Second):
				t.Fatal("conn still open after the server closed the session")
			}
		})
	}
}

// externalOffers skips unless POLLMUX_CONFORMANCE_OFFERS lists every name.
func externalOffers(t *testing.T, names ...string) {
	t.Helper()
	offers := strings.Split(os.Getenv("POLLMUX_CONFORMANCE_OFFERS"), ",")
	for _, n := range names {
		if !slices.Contains(offers, n) {
			t.Skipf("external server does not offer %s", n)
		}
	}
}

// externalResumeArgs are short timings so that a killed transport is
// noticed, and resumed, within a test's patience.
var externalResumeArgs = []string{
	"-poll-mode", "stream", "-websocket", "-resume",
	"-poll-timeout", "500ms", "-session-timeout", "1s", "-heartbeat", "200ms",
	"-stream-max-duration", "2s", "-resume-grace", "3s", "-poll-buffer", "65536", "-max-send", "262144",
}

var externalResumableTransports = []struct {
	name   string
	stream bool
	upload string
	ws     bool
	resume bool
}{
	{"websocket", false, "", true, false},
	{"websocket_resume", false, "", true, true},
	{"stream_both_resume", true, pollmux.PollModeStream, false, true},
	{"stream_probed_resume", true, "", false, true},
	{"batch_resume", false, pollmux.PollModeBatch, false, true},
	{"stream_download_resume", true, pollmux.PollModeBatch, false, true},
	{"stream_upload_resume", false, pollmux.PollModeStream, false, true},
}

func externalResumeConnector(tc int) *pollmux.Connector {
	t := externalResumableTransports[tc]
	return &pollmux.Connector{
		PollGrace:              300 * time.Millisecond,
		SendTimeout:            time.Second,
		DialTimeout:            time.Second,
		PreferStream:           t.stream,
		UploadStreamPreference: t.upload,
		PreferWebSocket:        t.ws,
		PreferResume:           t.resume,
	}
}

// killProxy relays TCP to the external server and can drop every relayed
// connection at once, as a CDN's connection-age cutoff does.
type killProxy struct {
	ln      net.Listener
	backend string
	mu      sync.Mutex
	conns   map[net.Conn]struct{}
}

func newKillProxy(t *testing.T, backendURL string) *killProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &killProxy{ln: ln, backend: strings.TrimPrefix(backendURL, "http://"), conns: map[net.Conn]struct{}{}}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go p.relay(c)
		}
	}()
	t.Cleanup(func() { ln.Close(); p.killAll() })
	return p
}

func (p *killProxy) url() string { return "http://" + p.ln.Addr().String() }

func (p *killProxy) relay(client net.Conn) {
	backend, err := net.Dial("tcp", p.backend)
	if err != nil {
		client.Close()
		return
	}
	p.mu.Lock()
	p.conns[client], p.conns[backend] = struct{}{}, struct{}{}
	p.mu.Unlock()
	done := make(chan struct{}, 2)
	go func() { io.Copy(backend, client); done <- struct{}{} }()
	go func() { io.Copy(client, backend); done <- struct{}{} }()
	<-done
	p.mu.Lock()
	delete(p.conns, client)
	delete(p.conns, backend)
	p.mu.Unlock()
	client.Close()
	backend.Close()
}

func (p *killProxy) killAll() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for c := range p.conns {
		c.Close()
	}
}

func TestExternalResumableRawEcho(t *testing.T) {
	externalOffers(t, "websocket", "resume")
	url := externalServer(t, append([]string{"-mode", "raw"}, externalResumeArgs...)...)
	for i, tc := range externalResumableTransports {
		t.Run(tc.name, func(t *testing.T) {
			echoCheck(t, externalConnect(t, url, externalResumeConnector(i)), 1<<20, 10000)
		})
	}
}

func TestExternalServerCloseEndsResumableConn(t *testing.T) {
	externalOffers(t, "websocket", "resume")
	url := externalServer(t, append([]string{"-mode", "raw", "-close-on", "<<bye>>"}, externalResumeArgs...)...)
	for i, tc := range externalResumableTransports {
		t.Run(tc.name, func(t *testing.T) {
			conn := externalConnect(t, url, externalResumeConnector(i))
			echoCheck(t, conn, 1000, 1000)
			if _, err := conn.Write([]byte("<<bye>>")); err != nil {
				t.Fatal(err)
			}
			select {
			case <-conn.TransportFailed():
			case <-time.After(15 * time.Second):
				t.Fatal("conn still open after the server closed the session")
			}
		})
	}
}

// The transport is killed repeatedly during a bulk yamux echo; a resumable
// session keeps every byte, its stream and its id.
func TestExternalResumeSurvivesKills(t *testing.T) {
	externalOffers(t, "websocket", "resume")
	url := externalServer(t, append([]string{"-mode", "yamux-echo"}, externalResumeArgs...)...)
	for i, tc := range externalResumableTransports {
		if !tc.resume {
			continue
		}
		t.Run(tc.name, func(t *testing.T) {
			proxy := newKillProxy(t, url)
			conn := externalConnect(t, proxy.url(), externalResumeConnector(i))
			id := conn.SessionID()
			sess, err := pollmux.ClientSession(conn)
			if err != nil {
				t.Fatal(err)
			}
			defer sess.Close()
			st, err := sess.OpenStream()
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()

			const chunk = 32 << 10
			data := make([]byte, 64*chunk)
			rand.New(rand.NewSource(int64(i))).Read(data)
			got := make(chan []byte, 1)
			go func() {
				b := make([]byte, len(data))
				if _, err := io.ReadFull(st, b); err != nil {
					b = nil
				}
				got <- b
			}()
			kills := 0
			for off := 0; off < len(data); off += chunk {
				if _, err := st.Write(data[off : off+chunk]); err != nil {
					t.Fatalf("write at %d: %v", off, err)
				}
				if off > 0 && (off/chunk)%12 == 0 {
					proxy.killAll()
					kills++
				}
			}
			select {
			case b := <-got:
				if !bytes.Equal(b, data) {
					t.Fatalf("echo differs after %d kills", kills)
				}
			case <-time.After(60 * time.Second):
				t.Fatalf("echo did not complete across %d kills", kills)
			}
			select {
			case <-conn.TransportFailed():
				t.Fatal("the session was not kept across the kills")
			default:
			}
			if conn.SessionID() != id {
				t.Fatal("session id changed")
			}
			second, err := sess.OpenStream()
			if err != nil {
				t.Fatal(err)
			}
			defer second.Close()
			echoCheck(t, second, 1000, 100)
		})
	}
}
