// Command pollmux-testserver is the reference pollmux server packaged for
// testing other implementations against it.
//
// It prints one line, "LISTEN http://host:port", on stdout once it accepts
// connections, then serves until killed. What it does with a session depends
// on -mode:
//
//   - raw: echo every byte of the session back. With -close-on, a read that
//     contains the marker closes the session instead (how black-box tests
//     close a session server-side).
//   - yamux-echo: run a yamux server session and echo every stream.
//   - yamux-open: run a yamux client session, open one stream, write
//     -greeting on it, then echo it. This is the role an application server
//     plays towards a client that accepts streams.
package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/DiamondGo/pollmux"
	"github.com/hashicorp/yamux"
)

func main() {
	var (
		listen     = flag.String("listen", "127.0.0.1:0", "address to listen on")
		prefix     = flag.String("prefix", "/tunnel", "path prefix of the endpoints")
		mode       = flag.String("mode", "yamux-echo", "raw, yamux-echo or yamux-open")
		greeting   = flag.String("greeting", "hello\n", "first bytes written on the stream opened by -mode yamux-open")
		closeOn    = flag.String("close-on", "", "-mode raw: close the session when the upstream bytes contain this marker")
		pollMode   = flag.String("poll-mode", pollmux.PollModeBatch, "batch, or stream to offer streamed directions")
		websocket  = flag.Bool("websocket", false, "offer WebSocket transport")
		resume     = flag.Bool("resume", false, "offer resumable sessions")
		token      = flag.String("token", "", "require Authorization: Bearer <token> on connect (default $POLLMUX_TOKEN)")
		pollTO     = flag.Duration("poll-timeout", 0, "long-poll timeout (0: default)")
		sessionTO  = flag.Duration("session-timeout", 0, "idle session timeout (0: default)")
		pollBuffer = flag.Int("poll-buffer", 0, "poll buffer bytes (0: default)")
		maxSend    = flag.Int("max-send", 0, "max request body bytes (0: default)")
		heartbeat  = flag.Duration("heartbeat", 0, "stream heartbeat interval (0: default)")
		streamMax  = flag.Duration("stream-max-duration", 0, "stream response max duration (0: default)")
		grace      = flag.Duration("resume-grace", 0, "resume grace (0: default)")
		verbose    = flag.Bool("v", false, "log diagnostics to stderr")
	)
	flag.Parse()
	if *token == "" {
		*token = os.Getenv("POLLMUX_TOKEN")
	}

	var logger *slog.Logger
	if *verbose {
		logger = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	cfg := pollmux.ServerConfig{
		PollTimeout:       *pollTO,
		SessionTimeout:    *sessionTO,
		PollBufferSize:    *pollBuffer,
		MaxSendBytes:      *maxSend,
		PollMode:          *pollMode,
		HeartbeatInterval: *heartbeat,
		StreamMaxDuration: *streamMax,
		EnableWebSocket:   *websocket,
		EnableResume:      *resume,
		ResumeGrace:       *grace,
		Logger:            logger,
	}

	serve, err := sessionServer(*mode, *greeting, *closeOn)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	hooks := pollmux.Hooks{
		OnConnect: func(s *pollmux.Session, _ map[string]string) error {
			go serve(s)
			return nil
		},
	}
	if *token != "" {
		want := "Bearer " + *token
		hooks.Authenticate = func(r *http.Request, _ pollmux.ConnectRequest) (map[string]string, error) {
			if r.Header.Get("Authorization") != want {
				return nil, errors.New("bad token")
			}
			return nil, nil
		}
	}

	store := pollmux.NewSessionStore()
	mux := routes(store, cfg, hooks, *prefix)
	stopSweeper := pollmux.StartSweeper(store, cfg, hooks)
	defer stopSweeper()

	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Printf("LISTEN http://%s\n", ln.Addr())

	srv := &http.Server{Handler: mux}
	shutdown := make(chan struct{})
	go func() {
		defer close(shutdown)
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
		<-sig
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		srv.Shutdown(ctx)
	}()
	if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	<-shutdown
}

func routes(store *pollmux.SessionStore, cfg pollmux.ServerConfig, hooks pollmux.Hooks, prefix string) *http.ServeMux {
	p := "/" + strings.Trim(prefix, "/")
	if p == "/" {
		p = ""
	}
	mux := http.NewServeMux()
	mux.Handle("POST "+p+"/connect", pollmux.ConnectHandler(store, cfg, hooks))
	mux.Handle("POST "+p+"/{id}/poll", pollmux.PollHandler(store, cfg, hooks))
	mux.Handle("DELETE "+p+"/{id}", pollmux.DeleteHandler(store, cfg, hooks))
	mux.Handle("GET "+p+"/{id}/ws", pollmux.WebSocketHandler(store, cfg, hooks))
	mux.Handle("POST "+p+"/{id}/resume", pollmux.ResumeHandler(store, cfg, hooks))
	return mux
}

func sessionServer(mode, greeting, closeOn string) (func(*pollmux.Session), error) {
	switch mode {
	case "raw":
		return func(s *pollmux.Session) {
			defer s.Close()
			buf := make([]byte, 64<<10)
			for {
				n, err := s.Read(buf)
				if n > 0 {
					if closeOn != "" && bytes.Contains(buf[:n], []byte(closeOn)) {
						return
					}
					if _, werr := s.Write(buf[:n]); werr != nil {
						return
					}
				}
				if err != nil {
					return
				}
			}
		}, nil
	case "yamux-echo":
		return func(s *pollmux.Session) {
			sess, err := pollmux.ServerSession(s)
			if err != nil {
				s.Close()
				return
			}
			defer sess.Close()
			for {
				st, err := sess.AcceptStream()
				if err != nil {
					return
				}
				go echo(st)
			}
		}, nil
	case "yamux-open":
		return func(s *pollmux.Session) {
			sess, err := pollmux.ClientSession(s)
			if err != nil {
				s.Close()
				return
			}
			defer sess.Close()
			st, err := sess.OpenStream()
			if err != nil {
				return
			}
			if _, err := io.WriteString(st, greeting); err != nil {
				st.Close()
				return
			}
			echo(st)
			<-sess.CloseChan()
		}, nil
	}
	return nil, fmt.Errorf("unknown -mode %q", mode)
}

func echo(st *yamux.Stream) {
	io.Copy(st, st)
	st.Close()
}
