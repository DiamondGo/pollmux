package pollmux_test

// Black-box conformance tests: the reference server, exercised only through
// HTTP and WebSocket as PROTOCOL.md in pollmux-spec describes it. Each test
// is named after the section it checks. Nothing here uses unexported code,
// so the tests double as worked examples for implementers.
//
// With POLLMUX_CONFORMANCE_SERVER set, the same tests run against another
// implementation's server instead. It is a command line (split on spaces)
// that accepts pollmux-testserver's flags; each test starts it with -mode raw
// and the settings it needs. Tests that need WebSocket or resumable sessions
// are skipped unless POLLMUX_CONFORMANCE_OFFERS lists "websocket" or
// "resume" (comma-separated).

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/DiamondGo/pollmux"
	"github.com/coder/websocket"
)

const (
	fData      = 0x01
	fHeartbeat = 0x02
	fEnd       = 0x03
	fGone      = 0x04
	fAck       = 0x05
	fSeqData   = 0x06
)

// client bounds every request, body included, so a server that stops
// producing bytes fails a test instead of hanging it.
var client = &http.Client{Timeout: 10 * time.Second}

// maxFrame bounds the frames these tests accept, far above anything they
// provoke.
const maxFrame = 1 << 20

type cServer struct {
	url   string
	store *pollmux.SessionStore // nil for an external server
}

// closeMarker, sent upstream, makes an external server's raw echo close the
// session (pollmux-testserver -close-on).
const closeMarker = "<<pollmux-conformance-close>>"

// newConformanceServer runs the reference server with an application that
// echoes every session byte back.
func newConformanceServer(t *testing.T, cfg pollmux.ServerConfig) *cServer {
	t.Helper()
	if cmd := os.Getenv("POLLMUX_CONFORMANCE_SERVER"); cmd != "" {
		return newExternalServer(t, cmd, cfg)
	}
	store := pollmux.NewSessionStore()
	hooks := pollmux.Hooks{OnConnect: func(s *pollmux.Session, _ map[string]string) error {
		go func() { io.Copy(s, s); s.Close() }()
		return nil
	}}
	mux := http.NewServeMux()
	mux.Handle("POST /tunnel/connect", pollmux.ConnectHandler(store, cfg, hooks))
	mux.Handle("POST /tunnel/{id}/poll", pollmux.PollHandler(store, cfg, hooks))
	mux.Handle("DELETE /tunnel/{id}", pollmux.DeleteHandler(store, cfg, hooks))
	mux.Handle("GET /tunnel/{id}/ws", pollmux.WebSocketHandler(store, cfg, hooks))
	mux.Handle("POST /tunnel/{id}/resume", pollmux.ResumeHandler(store, cfg, hooks))
	ts := httptest.NewServer(mux)
	t.Cleanup(func() {
		for _, s := range store.All() {
			s.Close()
		}
		ts.CloseClientConnections()
		ts.Close()
	})
	return &cServer{url: ts.URL, store: store}
}

func newExternalServer(t *testing.T, command string, cfg pollmux.ServerConfig) *cServer {
	t.Helper()
	offers := strings.Split(os.Getenv("POLLMUX_CONFORMANCE_OFFERS"), ",")
	if cfg.EnableWebSocket && !slices.Contains(offers, "websocket") {
		t.Skip("external server does not offer WebSocket")
	}
	if cfg.EnableResume && !slices.Contains(offers, "resume") {
		t.Skip("external server does not offer resumable sessions")
	}
	args := strings.Fields(command)
	args = append(args, "-mode", "raw", "-close-on", closeMarker)
	if cfg.PollMode != "" {
		args = append(args, "-poll-mode", cfg.PollMode)
	}
	if cfg.EnableWebSocket {
		args = append(args, "-websocket")
	}
	if cfg.EnableResume {
		args = append(args, "-resume")
	}
	for _, d := range []struct {
		flag string
		v    time.Duration
	}{
		{"-poll-timeout", cfg.PollTimeout},
		{"-session-timeout", cfg.SessionTimeout},
		{"-heartbeat", cfg.HeartbeatInterval},
		{"-stream-max-duration", cfg.StreamMaxDuration},
	} {
		if d.v > 0 {
			args = append(args, d.flag, d.v.String())
		}
	}
	for _, n := range []struct {
		flag string
		v    int
	}{{"-poll-buffer", cfg.PollBufferSize}, {"-max-send", cfg.MaxSendBytes}} {
		if n.v > 0 {
			args = append(args, n.flag, strconv.Itoa(n.v))
		}
	}

	return &cServer{url: startExternal(t, args...)}
}

// startExternal runs an external server command line and returns the URL it
// announces.
func startExternal(t *testing.T, args ...string) string {
	t.Helper()
	cmd := exec.Command(args[0], args[1:]...)
	cmd.Stderr = os.Stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cmd.Process.Kill()
		cmd.Wait()
	})
	line, err := bufio.NewReader(stdout).ReadString('\n')
	url, ok := strings.CutPrefix(strings.TrimSpace(line), "LISTEN ")
	if err != nil || !ok {
		t.Fatalf("%v: first line %q, %v; want LISTEN <url>", args, line, err)
	}
	return url
}

// closeSession closes a session server-side.
func (cs *cServer) closeSession(t *testing.T, id string) {
	t.Helper()
	if cs.store != nil {
		s, _ := cs.store.Get(id)
		s.Close()
		return
	}
	if status := cs.send(t, id, []byte(closeMarker)); status != http.StatusOK {
		t.Fatalf("sending the close marker = %d", status)
	}
}

// waitParked waits until a download request is parked on the session.
func (cs *cServer) waitParked(t *testing.T, id string) {
	t.Helper()
	if cs.store == nil {
		time.Sleep(300 * time.Millisecond)
		return
	}
	s, _ := cs.store.Get(id)
	for deadline := time.Now().Add(5 * time.Second); s.PollInFlight() == 0; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("poll never parked")
		}
	}
}

func (cs *cServer) connect(t *testing.T, req map[string]any) pollmux.ConnectResponse {
	t.Helper()
	req["protocol_version"] = pollmux.ProtocolVersion
	body, _ := json.Marshal(req)
	resp, err := client.Post(cs.url+"/tunnel/connect", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("connect = %d", resp.StatusCode)
	}
	var cr pollmux.ConnectResponse
	if err := json.NewDecoder(resp.Body).Decode(&cr); err != nil {
		t.Fatal(err)
	}
	return cr
}

// do sends a request on the session and returns the response with its body
// fully read.
func (cs *cServer) do(t *testing.T, method, path string, hdr map[string]string, body io.Reader) (*http.Response, []byte) {
	t.Helper()
	req, _ := http.NewRequest(method, cs.url+"/tunnel/"+path, body)
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp, b
}

func (cs *cServer) send(t *testing.T, id string, data []byte) int {
	t.Helper()
	resp, _ := cs.do(t, "POST", id+"/poll", map[string]string{pollmux.HeaderSendOnly: "true"}, bytes.NewReader(data))
	return resp.StatusCode
}

func (cs *cServer) poll(t *testing.T, id string) (int, []byte) {
	t.Helper()
	resp, b := cs.do(t, "POST", id+"/poll", map[string]string{pollmux.HeaderReceiveOnly: "true"}, nil)
	return resp.StatusCode, b
}

// receive polls until n downstream bytes have arrived.
func (cs *cServer) receive(t *testing.T, id string, n int) []byte {
	t.Helper()
	var got []byte
	deadline := time.Now().Add(10 * time.Second)
	for len(got) < n {
		if time.Now().After(deadline) {
			t.Fatalf("received %d of %d bytes before the deadline", len(got), n)
		}
		status, b := cs.poll(t, id)
		if status != http.StatusOK && status != http.StatusNoContent {
			t.Fatalf("poll = %d", status)
		}
		got = append(got, b...)
	}
	return got
}

func frame(typ byte, payload []byte) []byte {
	b := []byte{typ, 0, 0, 0, 0}
	binary.BigEndian.PutUint32(b[1:], uint32(len(payload)))
	return append(b, payload...)
}

type cFrame struct {
	typ     byte
	payload []byte
}

func readFrame(r io.Reader) (cFrame, error) {
	var h [5]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return cFrame{}, err
	}
	n := binary.BigEndian.Uint32(h[1:])
	if n > maxFrame {
		return cFrame{}, fmt.Errorf("frame length %d exceeds %d", n, maxFrame)
	}
	p := make([]byte, n)
	if _, err := io.ReadFull(r, p); err != nil {
		return cFrame{}, err
	}
	return cFrame{h[0], p}, nil
}

func TestConformance9_1BatchDownload(t *testing.T) {
	cs := newConformanceServer(t, pollmux.ServerConfig{PollTimeout: 200 * time.Millisecond, PollBufferSize: 1000})
	cr := cs.connect(t, map[string]any{})

	start := time.Now()
	if status, b := cs.poll(t, cr.SessionID); status != http.StatusNoContent || len(b) != 0 {
		t.Fatalf("idle poll = %d with %d bytes, want 204 and no body", status, len(b))
	}
	if d := time.Since(start); d < 150*time.Millisecond {
		t.Fatalf("idle poll answered after %v, want about poll_timeout", d)
	}

	data := bytes.Repeat([]byte("0123456789"), 350)
	if status := cs.send(t, cr.SessionID, data); status != http.StatusOK {
		t.Fatalf("send = %d", status)
	}
	var got []byte
	for len(got) < len(data) {
		resp, b := cs.do(t, "POST", cr.SessionID+"/poll", map[string]string{pollmux.HeaderReceiveOnly: "true"}, nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("poll = %d", resp.StatusCode)
		}
		if ct := resp.Header.Get("Content-Type"); ct != "application/octet-stream" {
			t.Fatalf("Content-Type = %q", ct)
		}
		if len(b) == 0 || len(b) > 1000 {
			t.Fatalf("poll body = %d bytes, want 1..poll_buffer_bytes", len(b))
		}
		got = append(got, b...)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("downstream bytes differ from upstream bytes")
	}
}

func TestConformance9_1PollOnClosedSession(t *testing.T) {
	cs := newConformanceServer(t, pollmux.ServerConfig{})
	cr := cs.connect(t, map[string]any{})
	done := make(chan int, 1)
	go func() {
		status, _ := cs.poll(t, cr.SessionID)
		done <- status
	}()
	cs.waitParked(t, cr.SessionID)
	cs.closeSession(t, cr.SessionID)
	select {
	case status := <-done:
		if status != http.StatusGone {
			t.Fatalf("parked poll on closed session = %d, want 410", status)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("parked poll not answered after close")
	}
	if status, _ := cs.poll(t, cr.SessionID); status != http.StatusGone && status != http.StatusNotFound {
		t.Fatalf("poll after close = %d, want 410 or 404", status)
	}
}

func TestConformance9_2BatchUploadReturnsImmediately(t *testing.T) {
	cs := newConformanceServer(t, pollmux.ServerConfig{PollTimeout: 5 * time.Second})
	cr := cs.connect(t, map[string]any{})
	start := time.Now()
	resp, b := cs.do(t, "POST", cr.SessionID+"/poll", map[string]string{pollmux.HeaderSendOnly: "true"}, strings.NewReader("hello"))
	if resp.StatusCode != http.StatusOK || len(b) != 0 {
		t.Fatalf("send = %d with %d bytes, want 200 and no body", resp.StatusCode, len(b))
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("send took %v; it must not wait for downstream data", d)
	}
	if got := cs.receive(t, cr.SessionID, 5); string(got) != "hello" {
		t.Fatalf("echo = %q", got)
	}
}

func TestConformance9_3OversizedUpload(t *testing.T) {
	cs := newConformanceServer(t, pollmux.ServerConfig{MaxSendBytes: 100})
	cr := cs.connect(t, map[string]any{})
	if cr.Limits.MaxSendBytes != 100 {
		t.Fatalf("max_send_bytes = %d", cr.Limits.MaxSendBytes)
	}
	if status := cs.send(t, cr.SessionID, make([]byte, 100)); status != http.StatusOK {
		t.Fatalf("send of exactly max_send_bytes = %d, want 200", status)
	}
	if status := cs.send(t, cr.SessionID, make([]byte, 101)); status != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized send = %d, want 413", status)
	}
	if status, _ := cs.poll(t, cr.SessionID); status != http.StatusGone && status != http.StatusNotFound {
		t.Fatalf("poll after 413 = %d, want the session gone", status)
	}
}

func TestConformance9_5LegacyCombinedRequest(t *testing.T) {
	cs := newConformanceServer(t, pollmux.ServerConfig{})
	cr := cs.connect(t, map[string]any{})
	resp, b := cs.do(t, "POST", cr.SessionID+"/poll", nil, strings.NewReader("both"))
	if resp.StatusCode != http.StatusOK || string(b) != "both" {
		t.Fatalf("combined request = %d %q, want 200 with the echo", resp.StatusCode, b)
	}
}

func TestConformance11StreamDownload(t *testing.T) {
	cs := newConformanceServer(t, pollmux.ServerConfig{
		PollMode:          pollmux.PollModeStream,
		HeartbeatInterval: 200 * time.Millisecond,
		StreamMaxDuration: 800 * time.Millisecond,
	})
	cr := cs.connect(t, map[string]any{"prefer_stream_mode": true})
	if cr.PollMode != pollmux.PollModeStream {
		t.Fatalf("poll_mode = %q", cr.PollMode)
	}

	req, _ := http.NewRequest("POST", cs.url+"/tunnel/"+cr.SessionID+"/poll", nil)
	req.Header.Set(pollmux.HeaderReceiveOnly, "true")
	start := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if d := time.Since(start); d > 150*time.Millisecond {
		t.Fatalf("response headers after %v; they must be flushed before any frame", d)
	}
	if resp.StatusCode != http.StatusOK ||
		resp.Header.Get("Content-Type") != "application/octet-stream" ||
		resp.Header.Get("X-Accel-Buffering") != "no" {
		t.Fatalf("stream leg = %d %v", resp.StatusCode, resp.Header)
	}

	f, err := readFrame(resp.Body)
	if err != nil || f.typ != fHeartbeat || len(f.payload) != 0 {
		t.Fatalf("idle frame = %v %v, want an empty Heartbeat", f, err)
	}
	if status := cs.send(t, cr.SessionID, []byte("down")); status != http.StatusOK {
		t.Fatalf("send = %d", status)
	}
	var got []byte
	for {
		f, err := readFrame(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		if f.typ == fData {
			got = append(got, f.payload...)
			continue
		}
		if f.typ == fEnd {
			break
		}
		if f.typ != fHeartbeat {
			t.Fatalf("unexpected frame type %#x", f.typ)
		}
	}
	if string(got) != "down" {
		t.Fatalf("data = %q", got)
	}
	if d := time.Since(start); d < 800*time.Millisecond {
		t.Fatalf("End after %v, before stream_max_duration", d)
	}
	if _, err := readFrame(resp.Body); !errors.Is(err, io.EOF) {
		t.Fatalf("after End: %v, want end of body", err)
	}
}

func TestConformance11StreamDownloadGone(t *testing.T) {
	cs := newConformanceServer(t, pollmux.ServerConfig{PollMode: pollmux.PollModeStream})
	cr := cs.connect(t, map[string]any{"prefer_stream_mode": true})
	req, _ := http.NewRequest("POST", cs.url+"/tunnel/"+cr.SessionID+"/poll", nil)
	req.Header.Set(pollmux.HeaderReceiveOnly, "true")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp, _ := cs.do(t, "DELETE", cr.SessionID, nil, nil); resp.StatusCode != http.StatusOK {
		t.Fatalf("DELETE = %d", resp.StatusCode)
	}
	for {
		f, err := readFrame(resp.Body)
		if err != nil {
			t.Fatalf("leg ended without Gone: %v", err)
		}
		if f.typ == fGone {
			break
		}
	}
	if _, err := readFrame(resp.Body); !errors.Is(err, io.EOF) {
		t.Fatalf("after Gone: %v, want end of body", err)
	}
}

func streamServer(t *testing.T) (*cServer, pollmux.ConnectResponse) {
	cs := newConformanceServer(t, pollmux.ServerConfig{PollMode: pollmux.PollModeStream})
	return cs, cs.connect(t, map[string]any{"prefer_stream_upload": true})
}

func upload(t *testing.T, cs *cServer, id string, hdr map[string]string, body []byte) (int, error) {
	t.Helper()
	// Hiding the length makes net/http send a chunked body, as §12.1 requires.
	req, _ := http.NewRequest("POST", cs.url+"/tunnel/"+id+"/poll", io.MultiReader(bytes.NewReader(body)))
	req.Header.Set(pollmux.HeaderSendStream, "true")
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	resp.Body.Close()
	return resp.StatusCode, nil
}

func TestConformance12_3StreamUpload(t *testing.T) {
	cs, cr := streamServer(t)
	if cr.UploadStreamMode != pollmux.PollModeStream {
		t.Fatalf("upload_stream_mode = %q", cr.UploadStreamMode)
	}
	body := concat(frame(fData, []byte("up")), frame(fHeartbeat, nil), frame(fData, []byte("load")), frame(fEnd, nil))
	if status, err := upload(t, cs, cr.SessionID, nil, body); err != nil || status != http.StatusOK {
		t.Fatalf("upload leg = %d %v, want 200", status, err)
	}
	body = frame(fData, []byte("!"))
	if status, err := upload(t, cs, cr.SessionID, nil, body); err != nil || status != http.StatusOK {
		t.Fatalf("leg ending at a frame boundary without End = %d %v, want 200", status, err)
	}
	if got := cs.receive(t, cr.SessionID, 7); string(got) != "upload!" {
		t.Fatalf("echo = %q", got)
	}
}

func TestConformance12_3DisallowedFrames(t *testing.T) {
	for _, tc := range []struct {
		name  string
		frame []byte
	}{
		{"gone", frame(fGone, nil)},
		{"ack_on_non_resumable", frame(fAck, make([]byte, 8))},
		{"seqdata_on_non_resumable", frame(fSeqData, make([]byte, 9))},
		{"unknown_type", frame(0x7f, nil)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cs, cr := streamServer(t)
			if status, err := upload(t, cs, cr.SessionID, nil, tc.frame); err != nil || status != http.StatusBadRequest {
				t.Fatalf("leg = %d %v, want 400", status, err)
			}
		})
	}
}

func TestConformance12_3UndecodableFrame(t *testing.T) {
	cs, cr := streamServer(t)
	body := concat(frame(fData, []byte("kept")), []byte{fData, 0, 0, 0, 9, 'x'})
	upload(t, cs, cr.SessionID, nil, body) // the response is unspecified
	if got := cs.receive(t, cr.SessionID, 4); string(got) != "kept" {
		t.Fatalf("echo = %q, want the frames decoded before the bad one", got)
	}
}

func TestConformance12_3ClosedSession(t *testing.T) {
	cs, cr := streamServer(t)
	cs.closeSession(t, cr.SessionID)
	// An external server closes the session asynchronously after reading
	// the marker; a leg that still finds it open just echoes "x".
	var status int
	var err error
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		status, err = upload(t, cs, cr.SessionID, nil, frame(fData, []byte("x")))
		if err != nil || status != http.StatusOK {
			break
		}
	}
	if err != nil || (status != http.StatusGone && status != http.StatusNotFound) {
		t.Fatalf("leg on closed session = %d %v, want 410 or 404", status, err)
	}
}

func TestConformance12_4Probe(t *testing.T) {
	cs, cr := streamServer(t)
	var body []byte
	for n := 0; n < 266240; n += 32 << 10 {
		body = append(body, frame(fData, make([]byte, 32<<10))...)
	}
	body = append(body, frame(fEnd, nil)...)
	hdr := map[string]string{pollmux.HeaderSendStreamProbe: "true"}
	if status, err := upload(t, cs, cr.SessionID, hdr, body); err != nil || status != http.StatusOK {
		t.Fatalf("probe = %d %v, want 200", status, err)
	}
	if status := cs.send(t, cr.SessionID, []byte("after")); status != http.StatusOK {
		t.Fatalf("batch upload after probe = %d", status)
	}
	if got := cs.receive(t, cr.SessionID, 5); string(got) != "after" {
		t.Fatalf("downstream = %q; probe data must be discarded", got)
	}
}

func dialWS(t *testing.T, cs *cServer, id string) (*websocket.Conn, *http.Response, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return websocket.Dial(ctx, "ws"+strings.TrimPrefix(cs.url, "http")+"/tunnel/"+id+"/ws", nil)
}

func TestConformance13WebSocket(t *testing.T) {
	cs := newConformanceServer(t, pollmux.ServerConfig{EnableWebSocket: true})
	cr := cs.connect(t, map[string]any{"prefer_websocket": true})
	if cr.Transport != pollmux.TransportWebSocket {
		t.Fatalf("transport = %q", cr.Transport)
	}
	c, resp, err := dialWS(t, cs, cr.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseNow()
	if ext := resp.Header.Get("Sec-WebSocket-Extensions"); ext != "" {
		t.Fatalf("extensions negotiated: %q", ext)
	}
	if _, resp, err := dialWS(t, cs, cr.SessionID); err == nil || resp == nil || resp.StatusCode != http.StatusConflict {
		t.Fatalf("second attach = %v %v, want 409", resp, err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.Write(ctx, websocket.MessageText, []byte("ignored")); err != nil {
		t.Fatal(err)
	}
	if err := c.Write(ctx, websocket.MessageBinary, append([]byte{fData}, "ws"...)); err != nil {
		t.Fatal(err)
	}
	typ, msg, err := c.Read(ctx)
	if err != nil || typ != websocket.MessageBinary || !bytes.Equal(msg, append([]byte{fData}, "ws"...)) {
		t.Fatalf("echo = %v %q %v", typ, msg, err)
	}

	if err := c.Write(ctx, websocket.MessageBinary, nil); err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.Read(ctx); err == nil {
		t.Fatal("empty binary message did not end the WebSocket")
	}
}

func TestConformance13_1AttachErrors(t *testing.T) {
	cs := newConformanceServer(t, pollmux.ServerConfig{EnableWebSocket: true})
	if _, resp, err := dialWS(t, cs, "no-such-session"); err == nil || resp == nil || resp.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown session = %v %v, want 404", resp, err)
	}
	cr := cs.connect(t, map[string]any{})
	if _, resp, err := dialWS(t, cs, cr.SessionID); err == nil || resp == nil || resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("session without WebSocket = %v %v, want 400", resp, err)
	}
}

func TestConformance14_8ResumableRouting(t *testing.T) {
	cs := newConformanceServer(t, pollmux.ServerConfig{PollMode: pollmux.PollModeStream, EnableResume: true})
	cr := cs.connect(t, map[string]any{"prefer_stream_mode": true, "prefer_stream_upload": true, "prefer_resume": true})
	if !cr.Resumable {
		t.Fatal("session not resumable")
	}
	if status := cs.send(t, cr.SessionID, []byte("x")); status != http.StatusBadRequest {
		t.Fatalf("batch upload on a streamed resumable session = %d, want 400", status)
	}
}

func TestConformance14Resume(t *testing.T) {
	cs := newConformanceServer(t, pollmux.ServerConfig{EnableWebSocket: true, EnableResume: true})
	resume := func(id, body string) int {
		resp, _ := cs.do(t, "POST", id+"/resume", map[string]string{"Content-Type": "application/json"}, strings.NewReader(body))
		return resp.StatusCode
	}
	if status := resume("no-such-session", `{"protocol_version":1,"recv_offset":0}`); status != http.StatusNotFound {
		t.Fatalf("unknown session = %d, want 404", status)
	}
	cr := cs.connect(t, map[string]any{"prefer_websocket": true, "prefer_resume": true})
	if !cr.Resumable {
		t.Fatal("session not resumable")
	}
	if status := resume(cr.SessionID, `{`); status != http.StatusBadRequest {
		t.Fatalf("malformed body = %d, want 400", status)
	}
	if status := resume(cr.SessionID, `{"protocol_version":2,"recv_offset":0}`); status != http.StatusUpgradeRequired {
		t.Fatalf("wrong version = %d, want 426", status)
	}
	if status := resume(cr.SessionID, `{"protocol_version":1,"recv_offset":1}`); status != http.StatusConflict {
		t.Fatalf("offset beyond what was sent = %d, want 409", status)
	}
	if status := resume(cr.SessionID, `{"protocol_version":1,"recv_offset":0}`); status != http.StatusConflict {
		t.Fatalf("resume after a rejected one = %d, want 409 (no longer resumable)", status)
	}
}

func TestConformance15_1Delete(t *testing.T) {
	cs := newConformanceServer(t, pollmux.ServerConfig{})
	cr := cs.connect(t, map[string]any{})
	if resp, _ := cs.do(t, "DELETE", cr.SessionID, nil, nil); resp.StatusCode != http.StatusOK {
		t.Fatalf("DELETE = %d, want 200", resp.StatusCode)
	}
	if resp, _ := cs.do(t, "DELETE", cr.SessionID, nil, nil); resp.StatusCode != http.StatusNotFound {
		t.Fatalf("second DELETE = %d, want 404", resp.StatusCode)
	}
	if status, _ := cs.poll(t, cr.SessionID); status != http.StatusNotFound && status != http.StatusGone {
		t.Fatalf("poll after DELETE = %d, want 404 or 410", status)
	}
}

func TestConformance16UnknownSession(t *testing.T) {
	cs := newConformanceServer(t, pollmux.ServerConfig{})
	if status, _ := cs.poll(t, "no-such-session"); status != http.StatusNotFound {
		t.Fatalf("poll on unknown session = %d, want 404", status)
	}
}

func concat(parts ...[]byte) []byte {
	return bytes.Join(parts, nil)
}
