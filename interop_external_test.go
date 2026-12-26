package pollmux_test

import (
	"bytes"
	"context"
	"io"
	"math/rand"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/DiamondGo/pollmux"
)

// The reference client against an external server (POLLMUX_CONFORMANCE_SERVER,
// see conformance_test.go), over every transport combination the server can
// negotiate without WebSocket or resume.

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
