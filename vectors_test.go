package pollmux

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/hashicorp/yamux"
)

// The files under spec/vectors are a pinned copy of the pollmux-spec
// repository's normative test vectors (see spec/SPEC_VERSION). The tests in
// this file check the reference implementation against them. Run with
// -update-vectors to regenerate them from this implementation when drafting a
// specification change; the result belongs in pollmux-spec, not here.
var updateVectors = flag.Bool("update-vectors", false, "regenerate spec/vectors from the reference implementation")

const vectorsDir = "spec/vectors"

func vectorPath(name string) string { return filepath.Join(vectorsDir, name) }

func loadVectors(t *testing.T, name string, v any) {
	t.Helper()
	if *updateVectors {
		writeVectors(t, name, generators[name](t))
	}
	data, err := os.ReadFile(vectorPath(name))
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		t.Fatalf("decode %s: %v", name, err)
	}
}

func writeVectors(t *testing.T, name string, v any) {
	t.Helper()
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(vectorsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(vectorPath(name), append(data, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
}

var generators = map[string]func(*testing.T) any{
	"frames.json":      genFrames,
	"ws_messages.json": genWSMessages,
	"connect.json":     genConnect,
	"reliable.json":    genReliable,
	"yamux.json":       genYamux,
}

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatalf("bad hex %q: %v", s, err)
	}
	return b
}

func u64p(v uint64) *uint64 { return &v }

// ---- frames.json ----

type frameCase struct {
	Name    string  `json:"name,omitempty"`
	Type    uint8   `json:"type"`
	Offset  *uint64 `json:"offset,omitempty"`
	DataHex string  `json:"data_hex"`
	Hex     string  `json:"hex,omitempty"`
}

type frameDecodeCase struct {
	Name        string      `json:"name"`
	Description string      `json:"description"`
	MaxPayload  int         `json:"max_payload"`
	Hex         string      `json:"hex"`
	Frames      []frameCase `json:"frames"`
	End         string      `json:"end"`
}

type framesFile struct {
	Description string            `json:"description"`
	Spec        string            `json:"spec"`
	Encode      []frameCase       `json:"encode"`
	Decode      []frameDecodeCase `json:"decode"`
}

func encodeFrameCase(c frameCase) []byte {
	var buf bytes.Buffer
	data, _ := hex.DecodeString(c.DataHex)
	switch frameType(c.Type) {
	case frameSeqData:
		writeSeqFrame(&buf, *c.Offset, data)
	case frameAck:
		writeFrame(&buf, frameAck, encodeOffset(*c.Offset))
	default:
		writeFrame(&buf, frameType(c.Type), data)
	}
	return buf.Bytes()
}

func genFrames(t *testing.T) any {
	encode := []frameCase{
		{Name: "data", Type: 0x01, DataHex: hex.EncodeToString([]byte("hello"))},
		{Name: "data_single_byte", Type: 0x01, DataHex: "00"},
		{Name: "heartbeat", Type: 0x02},
		{Name: "end", Type: 0x03},
		{Name: "gone", Type: 0x04},
		{Name: "ack_zero", Type: 0x05, Offset: u64p(0)},
		{Name: "ack", Type: 0x05, Offset: u64p(0x0102030405060708)},
		{Name: "ack_max", Type: 0x05, Offset: u64p(^uint64(0))},
		{Name: "seqdata", Type: 0x06, Offset: u64p(1000), DataHex: hex.EncodeToString([]byte("abc"))},
		{Name: "seqdata_offset_zero", Type: 0x06, Offset: u64p(0), DataHex: "ff"},
	}
	for i := range encode {
		encode[i].Hex = hex.EncodeToString(encodeFrameCase(encode[i]))
	}
	cat := func(cs ...frameCase) string {
		var b []byte
		for _, c := range cs {
			b = append(b, encodeFrameCase(c)...)
		}
		return hex.EncodeToString(b)
	}
	strip := func(cs ...frameCase) []frameCase {
		out := make([]frameCase, len(cs))
		for i, c := range cs {
			out[i] = frameCase{Type: c.Type, Offset: c.Offset, DataHex: c.DataHex}
		}
		return out
	}
	d1 := frameCase{Type: 0x01, DataHex: hex.EncodeToString([]byte("hello"))}
	hb := frameCase{Type: 0x02}
	end := frameCase{Type: 0x03}
	gone := frameCase{Type: 0x04}
	ack := frameCase{Type: 0x05, Offset: u64p(42)}
	seq := frameCase{Type: 0x06, Offset: u64p(7), DataHex: hex.EncodeToString([]byte("xyz"))}
	full := cat(d1)
	decode := []frameDecodeCase{
		{Name: "empty_body", Description: "a body with no bytes ends cleanly", MaxPayload: 262144, Hex: "", Frames: []frameCase{}, End: "eof"},
		{Name: "sequence_then_eof", Description: "clean EOF at a frame boundary is equivalent to End", MaxPayload: 262144, Hex: cat(d1, hb, d1), Frames: strip(d1, hb, d1), End: "eof"},
		{Name: "explicit_end", Description: "End is the last frame of a leg", MaxPayload: 262144, Hex: cat(hb, end), Frames: strip(hb, end), End: "eof"},
		{Name: "gone", MaxPayload: 262144, Hex: cat(d1, gone), Frames: strip(d1, gone), End: "eof"},
		{Name: "resumable_sequence", MaxPayload: 262144, Hex: cat(ack, seq, hb), Frames: strip(ack, seq, hb), End: "eof"},
		{Name: "truncated_header", Description: "EOF inside a header is a transport failure", MaxPayload: 262144, Hex: cat(hb) + "0100", Frames: strip(hb), End: "truncated"},
		{Name: "truncated_payload", Description: "EOF inside a payload is a transport failure", MaxPayload: 262144, Hex: full[:len(full)-2], Frames: []frameCase{}, End: "truncated"},
		{Name: "data_too_large", Description: "Data length above the bound is rejected before reading the payload", MaxPayload: 4, Hex: cat(d1), Frames: []frameCase{}, End: "too_large"},
		{Name: "data_at_bound", MaxPayload: 5, Hex: cat(d1), Frames: strip(d1), End: "eof"},
		{Name: "seqdata_bound_includes_offset", Description: "SeqData may carry max_payload data bytes plus its 8-byte offset", MaxPayload: 3, Hex: cat(seq), Frames: strip(seq), End: "eof"},
		{Name: "seqdata_too_large", MaxPayload: 2, Hex: cat(seq), Frames: []frameCase{}, End: "too_large"},
		{Name: "ack_too_large", Description: "an Ack payload longer than 8 bytes is rejected regardless of max_payload", MaxPayload: 262144, Hex: "05000000090000000000000000ff", Frames: []frameCase{}, End: "too_large"},
	}
	return framesFile{
		Description: "Stream frame encoding (type u8, length u32 BE, payload). 'encode' cases give a frame and its exact bytes. 'decode' cases give a body, the bound on Data payload length, the frames a decoder must yield in order, and how the body ends: eof (clean), truncated (transport failure), too_large (length bound violated).",
		Spec:        "PROTOCOL.md §10",
		Encode:      encode,
		Decode:      decode,
	}
}

func decodedFrameCase(typ frameType, payload []byte) (frameCase, error) {
	c := frameCase{Type: uint8(typ)}
	switch typ {
	case frameAck:
		n, err := decodeAck(payload)
		if err != nil {
			return c, err
		}
		c.Offset = u64p(n)
	case frameSeqData:
		off, data, err := splitSeq(payload)
		if err != nil {
			return c, err
		}
		c.Offset = u64p(off)
		c.DataHex = hex.EncodeToString(data)
	default:
		c.DataHex = hex.EncodeToString(payload)
	}
	return c, nil
}

func TestSpecVectorsFrames(t *testing.T) {
	var f framesFile
	loadVectors(t, "frames.json", &f)
	for _, c := range f.Encode {
		t.Run("encode/"+c.Name, func(t *testing.T) {
			if got := hex.EncodeToString(encodeFrameCase(c)); got != c.Hex {
				t.Fatalf("encode: got %s, want %s", got, c.Hex)
			}
			typ, payload, err := newFrameReader(bytes.NewReader(mustHex(t, c.Hex)), 1<<20).next()
			if err != nil {
				t.Fatal(err)
			}
			got, err := decodedFrameCase(typ, payload)
			if err != nil {
				t.Fatal(err)
			}
			want := frameCase{Type: c.Type, Offset: c.Offset, DataHex: c.DataHex}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("decode: got %+v, want %+v", got, want)
			}
		})
	}
	for _, c := range f.Decode {
		t.Run("decode/"+c.Name, func(t *testing.T) {
			// One byte at a time: frame boundaries must not depend on read
			// boundaries.
			fr := newFrameReader(iotest.OneByteReader(bytes.NewReader(mustHex(t, c.Hex))), c.MaxPayload)
			got := []frameCase{}
			var end string
			for {
				typ, payload, err := fr.next()
				if err != nil {
					switch {
					case errors.Is(err, io.EOF):
						end = "eof"
					case errors.Is(err, io.ErrUnexpectedEOF):
						end = "truncated"
					case strings.Contains(err.Error(), "exceeds max"):
						end = "too_large"
					default:
						t.Fatalf("unexpected error: %v", err)
					}
					break
				}
				fc, err := decodedFrameCase(typ, payload)
				if err != nil {
					t.Fatal(err)
				}
				got = append(got, fc)
				if typ == frameEnd || typ == frameGone {
					if _, _, err := fr.next(); !errors.Is(err, io.EOF) {
						t.Fatalf("vector continues after End/Gone")
					}
					end = "eof"
					break
				}
			}
			if !reflect.DeepEqual(got, c.Frames) {
				t.Fatalf("frames: got %+v, want %+v", got, c.Frames)
			}
			if end != c.End {
				t.Fatalf("end: got %s, want %s", end, c.End)
			}
		})
	}
}

// ---- ws_messages.json ----

type wsCase struct {
	Name    string  `json:"name"`
	Valid   bool    `json:"valid"`
	Type    uint8   `json:"type,omitempty"`
	Offset  *uint64 `json:"offset,omitempty"`
	DataHex string  `json:"data_hex,omitempty"`
	Hex     string  `json:"hex"`
}

type wsFile struct {
	Description string   `json:"description"`
	Spec        string   `json:"spec"`
	Cases       []wsCase `json:"cases"`
}

func encodeWSCase(c wsCase) []byte {
	data, _ := hex.DecodeString(c.DataHex)
	switch frameType(c.Type) {
	case frameSeqData:
		return wsEncodeSeq(*c.Offset, data)
	case frameAck:
		return wsEncode(frameAck, encodeOffset(*c.Offset))
	default:
		return wsEncode(frameType(c.Type), data)
	}
}

func genWSMessages(t *testing.T) any {
	cases := []wsCase{
		{Name: "data", Valid: true, Type: 0x01, DataHex: hex.EncodeToString([]byte("hello"))},
		{Name: "heartbeat", Valid: true, Type: 0x02},
		{Name: "ack", Valid: true, Type: 0x05, Offset: u64p(131072)},
		{Name: "seqdata", Valid: true, Type: 0x06, Offset: u64p(5), DataHex: hex.EncodeToString([]byte("abc"))},
	}
	for i := range cases {
		cases[i].Hex = hex.EncodeToString(encodeWSCase(cases[i]))
	}
	cases = append(cases, wsCase{Name: "empty_message", Valid: false, Hex: ""})
	return wsFile{
		Description: "Binary WebSocket message encoding: one type byte followed by the payload, no length field. Invalid cases must be rejected as a protocol error.",
		Spec:        "PROTOCOL.md §13.2",
		Cases:       cases,
	}
}

func TestSpecVectorsWSMessages(t *testing.T) {
	var f wsFile
	loadVectors(t, "ws_messages.json", &f)
	for _, c := range f.Cases {
		t.Run(c.Name, func(t *testing.T) {
			msg := mustHex(t, c.Hex)
			typ, payload, err := wsDecode(msg)
			if !c.Valid {
				if err == nil {
					t.Fatalf("decoded an invalid message")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := hex.EncodeToString(encodeWSCase(c)); got != c.Hex {
				t.Fatalf("encode: got %s, want %s", got, c.Hex)
			}
			fc, err := decodedFrameCase(typ, payload)
			if err != nil {
				t.Fatal(err)
			}
			want := frameCase{Type: c.Type, Offset: c.Offset, DataHex: c.DataHex}
			if !reflect.DeepEqual(fc, want) {
				t.Fatalf("decode: got %+v, want %+v", fc, want)
			}
		})
	}
}

// ---- connect.json ----

type connectServer struct {
	PollMode        string `json:"poll_mode"`
	EnableWebSocket bool   `json:"enable_websocket"`
	EnableResume    bool   `json:"enable_resume"`
}

type connectExpect struct {
	Status           int               `json:"status"`
	PollMode         string            `json:"poll_mode,omitempty"`
	UploadStreamMode string            `json:"upload_stream_mode,omitempty"`
	Transport        string            `json:"transport,omitempty"`
	Resumable        bool              `json:"resumable,omitempty"`
	BatchResume      bool              `json:"batch_resume,omitempty"`
	Limits           *Limits           `json:"limits,omitempty"`
	Meta             map[string]string `json:"meta,omitempty"`
}

type connectCase struct {
	Name        string        `json:"name"`
	Server      connectServer `json:"server"`
	RequestBody string        `json:"request_body"`
	Response    connectExpect `json:"response"`
}

type connectFile struct {
	Description string        `json:"description"`
	Spec        string        `json:"spec"`
	Cases       []connectCase `json:"cases"`
}

func (s connectServer) config() ServerConfig {
	return ServerConfig{PollMode: s.PollMode, EnableWebSocket: s.EnableWebSocket, EnableResume: s.EnableResume}
}

var sessionIDPattern = regexp.MustCompile(`^[0-9a-f]{32}$`)

// doVectorConnect runs one connect request against the reference handler and
// reduces the answer to the fields a vector pins.
func doVectorConnect(t *testing.T, srv connectServer, body string) connectExpect {
	t.Helper()
	h := ConnectHandler(NewSessionStore(), srv.config(), Hooks{})
	req := httptest.NewRequest(http.MethodPost, "/tunnel/connect", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	got := connectExpect{Status: rec.Code}
	if rec.Code != http.StatusOK {
		return got
	}
	var cr ConnectResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &cr); err != nil {
		t.Fatalf("connect response: %v", err)
	}
	if cr.ProtocolVersion != ProtocolVersion {
		t.Fatalf("protocol_version %d", cr.ProtocolVersion)
	}
	if !sessionIDPattern.MatchString(cr.SessionID) {
		t.Fatalf("session_id %q", cr.SessionID)
	}
	got.PollMode = cr.PollMode
	got.UploadStreamMode = cr.UploadStreamMode
	got.Transport = cr.Transport
	got.Resumable = cr.Resumable
	got.BatchResume = cr.BatchResume
	got.Limits = &cr.Limits
	if len(cr.Meta) > 0 {
		got.Meta = cr.Meta
	}
	return got
}

func genConnect(t *testing.T) any {
	var cases []connectCase
	add := func(name string, srv connectServer, body string) {
		cases = append(cases, connectCase{Name: name, Server: srv, RequestBody: body, Response: doVectorConnect(t, srv, body)})
	}
	for _, pm := range []string{PollModeBatch, PollModeStream} {
		for _, ws := range []bool{false, true} {
			for _, resume := range []bool{false, true} {
				srv := connectServer{PollMode: pm, EnableWebSocket: ws, EnableResume: resume}
				for mask := 0; mask < 32; mask++ {
					req := ConnectRequest{
						ProtocolVersion:    ProtocolVersion,
						PreferStreamMode:   mask&1 != 0,
						PreferStreamUpload: mask&2 != 0,
						PreferWebSocket:    mask&4 != 0,
						PreferResume:       mask&8 != 0,
						BatchResume:        mask&16 != 0,
					}
					body, _ := json.Marshal(req)
					var flags []string
					for i, n := range []string{"stream", "upload", "ws", "resume", "batch_resume"} {
						if mask&(1<<i) != 0 {
							flags = append(flags, n)
						}
					}
					name := fmt.Sprintf("negotiate/server=%s,ws=%v,resume=%v/request=%s", pm, ws, resume, strings.Join(flags, "+"))
					if len(flags) == 0 {
						name += "none"
					}
					add(name, srv, string(body))
				}
			}
		}
	}
	batch := connectServer{PollMode: PollModeBatch}
	add("meta_is_echoed", batch, `{"protocol_version":1,"meta":{"role":"consumer","endpoint":"e1"}}`)
	add("unknown_fields_are_ignored", batch, `{"protocol_version":1,"future_field":{"x":1},"prefer_something_new":true}`)
	add("poll_interval_ms_accepted", batch, `{"protocol_version":1,"prefer_resume":true,"batch_resume":true,"poll_interval_ms":500}`)
	add("error/version_missing", batch, `{}`)
	add("error/empty_body", batch, ``)
	add("error/version_2", batch, `{"protocol_version":2}`)
	add("error/version_0", batch, `{"protocol_version":0}`)
	add("error/malformed_json", batch, `{"protocol_version":`)
	return connectFile{
		Description: "Connect negotiation. Each case gives the server's offer (poll_mode 'stream' offers streamed directions; reference defaults for every limit), the exact request body, and the expected answer: status, negotiated fields, limits, and meta. session_id is random and not pinned; it must be non-empty.",
		Spec:        "PROTOCOL.md §5–§7",
		Cases:       cases,
	}
}

func TestSpecVectorsConnect(t *testing.T) {
	var f connectFile
	loadVectors(t, "connect.json", &f)
	if len(f.Cases) == 0 {
		t.Fatal("no cases")
	}
	for _, c := range f.Cases {
		t.Run(c.Name, func(t *testing.T) {
			got := doVectorConnect(t, c.Server, c.RequestBody)
			if !reflect.DeepEqual(got, c.Response) {
				g, _ := json.Marshal(got)
				w, _ := json.Marshal(c.Response)
				t.Fatalf("got %s\nwant %s", g, w)
			}
		})
	}
}

// ---- reliable.json ----

type recvCase struct {
	Name          string `json:"name"`
	RecvOffset    uint64 `json:"recv_offset"`
	Off           uint64 `json:"off"`
	DataHex       string `json:"data_hex"`
	Result        string `json:"result"`
	DeliveredHex  string `json:"delivered_hex"`
	NewRecvOffset uint64 `json:"new_recv_offset"`
}

type ackCase struct {
	Name           string `json:"name"`
	AckedOffset    uint64 `json:"acked_offset"`
	SendOffset     uint64 `json:"send_offset"`
	Ack            uint64 `json:"ack"`
	Result         string `json:"result"`
	NewAckedOffset uint64 `json:"new_acked_offset"`
}

type resumeRangeCase struct {
	Name        string `json:"name"`
	AckedOffset uint64 `json:"acked_offset"`
	SendOffset  uint64 `json:"send_offset"`
	PeerRecv    uint64 `json:"peer_recv"`
	Accept      bool   `json:"accept"`
}

type offsetHeaderCase struct {
	Name   string   `json:"name"`
	Values []string `json:"values"`
	Valid  bool     `json:"valid"`
	Value  uint64   `json:"value,omitempty"`
}

type resumeMessageCase struct {
	Name string          `json:"name"`
	Kind string          `json:"kind"`
	JSON json.RawMessage `json:"json"`
}

type reliableFile struct {
	Description    string              `json:"description"`
	Spec           string              `json:"spec"`
	Recv           []recvCase          `json:"recv"`
	Ack            []ackCase           `json:"ack"`
	ResumeRange    []resumeRangeCase   `json:"resume_range"`
	OffsetHeader   []offsetHeaderCase  `json:"offset_header"`
	ResumeMessages []resumeMessageCase `json:"resume_messages"`
}

func runRecvCase(t *testing.T, c recvCase) recvCase {
	t.Helper()
	r := newReliable(NewBufferedPipe(), NewBufferedPipe(), 0)
	r.recvOffset = c.RecvOffset
	data, _ := hex.DecodeString(c.DataHex)
	err := r.recvIn(c.Off, data)
	got := c
	switch {
	case errors.Is(err, errReplayGap):
		got.Result = "gap"
	case err != nil:
		t.Fatalf("recvIn: %v", err)
	default:
		buf := make([]byte, 1024)
		n, _ := r.in.ReadAvailable(buf, time.Millisecond, 0)
		got.DeliveredHex = hex.EncodeToString(buf[:n])
		if n == 0 {
			got.Result = "duplicate"
		} else {
			got.Result = "deliver"
		}
	}
	if got.Result == "gap" {
		got.DeliveredHex = ""
	}
	got.NewRecvOffset = r.recvOffsetNow()
	return got
}

func reliableWithSendState(acked, sent uint64) *reliable {
	r := newReliable(NewBufferedPipe(), NewBufferedPipe(), 0)
	r.ackedOffset, r.sendOffset, r.sentCursor = acked, sent, sent
	r.replay = make([]byte, sent-acked)
	return r
}

func runAckCase(t *testing.T, c ackCase) ackCase {
	t.Helper()
	r := reliableWithSendState(c.AckedOffset, c.SendOffset)
	err := r.ack(c.Ack)
	got := c
	switch {
	case errors.Is(err, errBadAck):
		got.Result = "bad_ack"
	case err != nil:
		t.Fatalf("ack: %v", err)
	case r.ackedOffset == c.AckedOffset:
		got.Result = "ignore"
	default:
		got.Result = "advance"
	}
	if got.Result != "bad_ack" {
		got.NewAckedOffset = r.ackedOffset
		if uint64(len(r.replay)) != r.sendOffset-r.ackedOffset {
			t.Fatalf("replay holds %d bytes, want %d", len(r.replay), r.sendOffset-r.ackedOffset)
		}
	} else {
		got.NewAckedOffset = 0
	}
	return got
}

func genReliable(t *testing.T) any {
	h := func(s string) string { return hex.EncodeToString([]byte(s)) }
	recv := []recvCase{
		{Name: "in_order", RecvOffset: 10, Off: 10, DataHex: h("abc")},
		{Name: "from_zero", RecvOffset: 0, Off: 0, DataHex: h("a")},
		{Name: "full_duplicate", RecvOffset: 10, Off: 5, DataHex: h("abcde")},
		{Name: "duplicate_before", RecvOffset: 10, Off: 2, DataHex: h("ab")},
		{Name: "partial_overlap", RecvOffset: 10, Off: 8, DataHex: h("abcde")},
		{Name: "gap", RecvOffset: 10, Off: 11, DataHex: h("a")},
	}
	for i := range recv {
		recv[i] = runRecvCase(t, recv[i])
	}
	ack := []ackCase{
		{Name: "advance", AckedOffset: 100, SendOffset: 200, Ack: 150},
		{Name: "advance_to_send_offset", AckedOffset: 100, SendOffset: 200, Ack: 200},
		{Name: "equal_is_ignored", AckedOffset: 100, SendOffset: 200, Ack: 100},
		{Name: "older_is_ignored", AckedOffset: 100, SendOffset: 200, Ack: 50},
		{Name: "beyond_send_offset", AckedOffset: 100, SendOffset: 200, Ack: 201},
	}
	for i := range ack {
		ack[i] = runAckCase(t, ack[i])
	}
	rr := []resumeRangeCase{
		{Name: "at_acked", AckedOffset: 100, SendOffset: 200, PeerRecv: 100},
		{Name: "inside", AckedOffset: 100, SendOffset: 200, PeerRecv: 150},
		{Name: "at_send_offset", AckedOffset: 100, SendOffset: 200, PeerRecv: 200},
		{Name: "below_acked", AckedOffset: 100, SendOffset: 200, PeerRecv: 99},
		{Name: "above_send_offset", AckedOffset: 100, SendOffset: 200, PeerRecv: 201},
	}
	for i := range rr {
		rr[i].Accept = reliableWithSendState(rr[i].AckedOffset, rr[i].SendOffset).resumeOut(rr[i].PeerRecv)
	}
	oh := []offsetHeaderCase{
		{Name: "zero", Values: []string{"0"}},
		{Name: "decimal", Values: []string{"123456"}},
		{Name: "max_u64", Values: []string{"18446744073709551615"}},
		{Name: "overflow", Values: []string{"18446744073709551616"}},
		{Name: "missing", Values: []string{}},
		{Name: "empty", Values: []string{""}},
		{Name: "negative", Values: []string{"-1"}},
		{Name: "plus_sign", Values: []string{"+1"}},
		{Name: "hex", Values: []string{"0x10"}},
		{Name: "whitespace", Values: []string{" 1"}},
		{Name: "duplicated", Values: []string{"1", "1"}},
	}
	for i := range oh {
		v, err := batchOffset(http.Header{HeaderSendOffset: oh[i].Values}, HeaderSendOffset)
		oh[i].Valid = err == nil
		oh[i].Value = v
	}
	rq, _ := json.Marshal(ResumeRequest{ProtocolVersion: ProtocolVersion, RecvOffset: 4096})
	rs, _ := json.Marshal(ResumeResponse{Resumed: true, RecvOffset: 8192})
	return reliableFile{
		Description:  "Resumable byte layer. 'recv': receiving offset+data against a contiguous receive offset (deliver, duplicate, gap). 'ack': applying a cumulative ack to send state (advance, ignore, bad_ack). 'resume_range': whether a peer's recv_offset in a resume handshake is acceptable given [acked_offset, send_offset]. 'offset_header': parsing X-Send-Offset / X-Recv-Offset header values. 'resume_messages': resume request/response bodies.",
		Spec:         "PROTOCOL.md §14",
		Recv:         recv,
		Ack:          ack,
		ResumeRange:  rr,
		OffsetHeader: oh,
		ResumeMessages: []resumeMessageCase{
			{Name: "request", Kind: "resume_request", JSON: rq},
			{Name: "response", Kind: "resume_response", JSON: rs},
		},
	}
}

func TestSpecVectorsReliable(t *testing.T) {
	var f reliableFile
	loadVectors(t, "reliable.json", &f)
	for _, c := range f.Recv {
		t.Run("recv/"+c.Name, func(t *testing.T) {
			if got := runRecvCase(t, c); got != c {
				t.Fatalf("got %+v, want %+v", got, c)
			}
		})
	}
	for _, c := range f.Ack {
		t.Run("ack/"+c.Name, func(t *testing.T) {
			if got := runAckCase(t, c); got != c {
				t.Fatalf("got %+v, want %+v", got, c)
			}
		})
	}
	for _, c := range f.ResumeRange {
		t.Run("resume_range/"+c.Name, func(t *testing.T) {
			if got := reliableWithSendState(c.AckedOffset, c.SendOffset).resumeOut(c.PeerRecv); got != c.Accept {
				t.Fatalf("got %v, want %v", got, c.Accept)
			}
		})
	}
	for _, c := range f.OffsetHeader {
		t.Run("offset_header/"+c.Name, func(t *testing.T) {
			v, err := batchOffset(http.Header{HeaderSendOffset: c.Values}, HeaderSendOffset)
			if (err == nil) != c.Valid || v != c.Value {
				t.Fatalf("got (%d, %v), want valid=%v value=%d", v, err, c.Valid, c.Value)
			}
		})
	}
	for _, c := range f.ResumeMessages {
		t.Run("resume_messages/"+c.Name, func(t *testing.T) {
			var v any
			switch c.Kind {
			case "resume_request":
				v = &ResumeRequest{}
			case "resume_response":
				v = &ResumeResponse{}
			default:
				t.Fatalf("unknown kind %q", c.Kind)
			}
			if err := json.Unmarshal(c.JSON, v); err != nil {
				t.Fatal(err)
			}
			again, _ := json.Marshal(v)
			var want bytes.Buffer
			if err := json.Compact(&want, c.JSON); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(again, want.Bytes()) {
				t.Fatalf("round trip: got %s, want %s", again, c.JSON)
			}
		})
	}
}

// ---- yamux.json ----

const (
	yTypeData   = 0
	yTypeWindow = 1
	yTypePing   = 2
	yTypeGoAway = 3
	yFlagSYN    = 1
	yFlagACK    = 2
	yFlagFIN    = 4
	yFlagRST    = 8
)

func yHeader(version, typ uint8, flags uint16, id, length uint32) []byte {
	b := make([]byte, 12)
	b[0], b[1] = version, typ
	binary.BigEndian.PutUint16(b[2:], flags)
	binary.BigEndian.PutUint32(b[4:], id)
	binary.BigEndian.PutUint32(b[8:], length)
	return b
}

func yFrame(typ uint8, flags uint16, id uint32, length uint32, payload []byte) string {
	return hex.EncodeToString(append(yHeader(0, typ, flags, id, length), payload...))
}

func yData(flags uint16, id uint32, payload string) string {
	return yFrame(yTypeData, flags, id, uint32(len(payload)), []byte(payload))
}

type yamuxFrameCase struct {
	Name       string `json:"name"`
	Version    uint8  `json:"version"`
	Type       uint8  `json:"type"`
	Flags      uint16 `json:"flags"`
	StreamID   uint32 `json:"stream_id"`
	Length     uint32 `json:"length"`
	PayloadHex string `json:"payload_hex"`
	Hex        string `json:"hex"`
}

type yamuxStep struct {
	Op          string `json:"op"`
	Hex         string `json:"hex,omitempty"`
	FillerZeros int    `json:"filler_zeros,omitempty"`
	Count       int    `json:"count,omitempty"`
}

type yamuxScenario struct {
	Name          string      `json:"name"`
	Description   string      `json:"description"`
	ReferenceRole string      `json:"reference_role"`
	Steps         []yamuxStep `json:"steps"`
}

type yamuxFile struct {
	Description string            `json:"description"`
	Spec        string            `json:"spec"`
	Ops         map[string]string `json:"ops"`
	Frames      []yamuxFrameCase  `json:"frames"`
	Scenarios   []yamuxScenario   `json:"scenarios"`
}

func genYamux(t *testing.T) any {
	fr := func(name string, typ uint8, flags uint16, id, length uint32, payload string) yamuxFrameCase {
		return yamuxFrameCase{Name: name, Type: typ, Flags: flags, StreamID: id, Length: length,
			PayloadHex: hex.EncodeToString([]byte(payload)), Hex: yFrame(typ, flags, id, length, []byte(payload))}
	}
	frames := []yamuxFrameCase{
		fr("open_stream_window_update_syn", yTypeWindow, yFlagSYN, 1, 0, ""),
		fr("accept_stream_window_update_ack", yTypeWindow, yFlagACK, 1, 0, ""),
		fr("data", yTypeData, 0, 1, 5, "hello"),
		fr("data_with_syn", yTypeData, yFlagSYN, 3, 2, "hi"),
		fr("window_update_delta", yTypeWindow, 0, 1, 131072, ""),
		fr("half_close_fin", yTypeWindow, yFlagFIN, 1, 0, ""),
		fr("reset_rst", yTypeWindow, yFlagRST, 1, 0, ""),
		fr("ping_request", yTypePing, yFlagSYN, 0, 0x01020304, ""),
		fr("ping_reply", yTypePing, yFlagACK, 0, 0x01020304, ""),
		fr("go_away_normal", yTypeGoAway, 0, 0, 0, ""),
		fr("go_away_protocol_error", yTypeGoAway, 0, 0, 1, ""),
		fr("go_away_internal_error", yTypeGoAway, 0, 0, 2, ""),
	}
	syn1 := yFrame(yTypeWindow, yFlagSYN, 1, 0, nil)
	ack1 := yFrame(yTypeWindow, yFlagACK, 1, 0, nil)
	fin1 := yFrame(yTypeWindow, yFlagFIN, 1, 0, nil)
	ping := yFrame(yTypePing, yFlagSYN, 0, 0x01020304, nil)
	pong := yFrame(yTypePing, yFlagACK, 0, 0x01020304, nil)
	open := []yamuxStep{{Op: "send", Hex: syn1}, {Op: "ref_accept"}, {Op: "expect", Hex: ack1}}
	steps := func(groups ...[]yamuxStep) []yamuxStep {
		var out []yamuxStep
		for _, g := range groups {
			out = append(out, g...)
		}
		return out
	}
	scenarios := []yamuxScenario{
		{Name: "ping_is_answered", ReferenceRole: "server",
			Description: "A Ping request is answered with a Ping reply carrying the same opaque value.",
			Steps:       []yamuxStep{{Op: "send", Hex: ping}, {Op: "expect", Hex: pong}}},
		{Name: "accept_exchange_half_close", ReferenceRole: "server",
			Description: "Peer opens stream 1; reference accepts with ACK; data both ways; peer half-closes with FIN; reference still writes; reference closes with FIN.",
			Steps: steps(open, []yamuxStep{
				{Op: "send", Hex: yData(0, 1, "hello")},
				{Op: "ref_read", Hex: hex.EncodeToString([]byte("hello"))},
				{Op: "ref_write", Hex: hex.EncodeToString([]byte("world"))},
				{Op: "expect", Hex: yData(0, 1, "world")},
				{Op: "send", Hex: fin1},
				{Op: "ref_read_eof"},
				{Op: "ref_write", Hex: hex.EncodeToString([]byte("late"))},
				{Op: "expect", Hex: yData(0, 1, "late")},
				{Op: "ref_close"},
				{Op: "expect", Hex: fin1},
				{Op: "send", Hex: ping},
				{Op: "expect", Hex: pong},
			})},
		{Name: "data_with_syn_before_ack", ReferenceRole: "server",
			Description: "The opener may send data together with SYN, before receiving the ACK.",
			Steps: []yamuxStep{
				{Op: "send", Hex: yData(yFlagSYN, 1, "hi")},
				{Op: "ref_accept"},
				{Op: "expect", Hex: ack1},
				{Op: "ref_read", Hex: hex.EncodeToString([]byte("hi"))},
			}},
		{Name: "reference_opens_stream", ReferenceRole: "client",
			Description: "The reference, as yamux client, opens stream 1 with WindowUpdate+SYN; peer accepts with ACK; data both ways.",
			Steps: []yamuxStep{
				{Op: "ref_open"},
				{Op: "expect", Hex: syn1},
				{Op: "send", Hex: ack1},
				{Op: "ref_write", Hex: hex.EncodeToString([]byte("x"))},
				{Op: "expect", Hex: yData(0, 1, "x")},
				{Op: "send", Hex: yData(0, 1, "y")},
				{Op: "ref_read", Hex: hex.EncodeToString([]byte("y"))},
			}},
		{Name: "window_is_returned", ReferenceRole: "server",
			Description: "After the application consumes half the 256 KiB window, the reference returns it with a WindowUpdate.",
			Steps: steps(open, []yamuxStep{
				{Op: "send", Hex: yFrame(yTypeData, 0, 1, 131072, nil), FillerZeros: 131072},
				{Op: "ref_read_zeros", Count: 131072},
				{Op: "expect", Hex: yFrame(yTypeWindow, 0, 1, 131072, nil)},
			})},
		{Name: "full_window_is_allowed", ReferenceRole: "server",
			Description: "Exactly 262144 bytes of data may be sent before any WindowUpdate.",
			Steps: steps(open, []yamuxStep{
				{Op: "send", Hex: yFrame(yTypeData, 0, 1, 262144, nil), FillerZeros: 262144},
				{Op: "send", Hex: ping},
				{Op: "expect", Hex: pong},
			})},
		{Name: "window_exceeded_ends_session", ReferenceRole: "server",
			Description: "Sending more than the window ends the whole session; the reference may send GoAway(protocol error) before closing.",
			Steps: steps(open, []yamuxStep{
				{Op: "send", Hex: yFrame(yTypeData, 0, 1, 262145, nil), FillerZeros: 262145},
				{Op: "expect_closed", Hex: yFrame(yTypeGoAway, 0, 0, 1, nil)},
			})},
		{Name: "reset_aborts_stream", ReferenceRole: "server",
			Description: "RST aborts the stream: the application's read fails with an error, not EOF. The session continues.",
			Steps: steps(open, []yamuxStep{
				{Op: "send", Hex: yFrame(yTypeWindow, yFlagRST, 1, 0, nil)},
				{Op: "ref_read_reset"},
				{Op: "send", Hex: ping},
				{Op: "expect", Hex: pong},
			})},
		{Name: "unknown_stream_data_is_discarded", ReferenceRole: "server",
			Description: "Data for a stream that does not exist is discarded without ending the session.",
			Steps: []yamuxStep{
				{Op: "send", Hex: yData(0, 99, "abc")},
				{Op: "send", Hex: ping},
				{Op: "expect", Hex: pong},
			}},
		{Name: "invalid_version_ends_session", ReferenceRole: "server",
			Description: "A header with version other than 0 ends the session.",
			Steps: []yamuxStep{
				{Op: "send", Hex: hex.EncodeToString(yHeader(1, yTypePing, yFlagSYN, 0, 1))},
				{Op: "expect_closed"},
			}},
		{Name: "go_away_stops_new_streams", ReferenceRole: "client",
			Description: "After receiving GoAway(normal), the reference refuses to open new streams.",
			Steps: []yamuxStep{
				{Op: "send", Hex: yFrame(yTypeGoAway, 0, 0, 0, nil)},
				{Op: "send", Hex: ping},
				{Op: "expect", Hex: pong},
				{Op: "ref_open_fails"},
			}},
	}
	return yamuxFile{
		Description: "yamux frames and scenarios against the reference peer (hashicorp/yamux v0.1.2 with pollmux's configuration). In a scenario, 'peer' is the implementation under test talking to the reference over a byte stream, and the reference application performs the ref_* operations on the single stream in play.",
		Spec:        "YAMUX_PROFILE.md",
		Ops: map[string]string{
			"send":           "peer writes hex, followed by filler_zeros zero bytes if set",
			"expect":         "peer reads exactly the bytes in hex",
			"expect_closed":  "peer reads until the connection closes; the bytes read must be empty or exactly hex",
			"ref_accept":     "reference application accepts the next incoming stream",
			"ref_open":       "reference application opens a stream",
			"ref_open_fails": "reference application's attempt to open a stream fails",
			"ref_write":      "reference application writes hex on the stream",
			"ref_read":       "reference application reads exactly the bytes in hex",
			"ref_read_zeros": "reference application reads count zero bytes",
			"ref_read_eof":   "reference application's read reports end of stream",
			"ref_read_reset": "reference application's read fails with an error other than end of stream",
			"ref_close":      "reference application closes the stream",
		},
		Frames:    frames,
		Scenarios: scenarios,
	}
}

func TestSpecVectorsYamuxFrames(t *testing.T) {
	var f yamuxFile
	loadVectors(t, "yamux.json", &f)
	for _, c := range f.Frames {
		t.Run(c.Name, func(t *testing.T) {
			got := hex.EncodeToString(append(yHeader(c.Version, c.Type, c.Flags, c.StreamID, c.Length), mustHex(t, c.PayloadHex)...))
			if got != c.Hex {
				t.Fatalf("got %s, want %s", got, c.Hex)
			}
		})
	}
}

func TestSpecVectorsYamuxScenarios(t *testing.T) {
	var f yamuxFile
	loadVectors(t, "yamux.json", &f)
	for _, sc := range f.Scenarios {
		t.Run(sc.Name, func(t *testing.T) { runYamuxScenario(t, sc) })
	}
}

func runYamuxScenario(t *testing.T, sc yamuxScenario) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	peer, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	refConn, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	var sess *yamux.Session
	switch sc.ReferenceRole {
	case "server":
		sess, err = ServerSession(refConn)
	case "client":
		sess, err = ClientSession(refConn)
	default:
		t.Fatalf("reference_role %q", sc.ReferenceRole)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	// Writes go through one goroutine so a large send cannot deadlock against
	// the reference writing back.
	sendCh := make(chan []byte, len(sc.Steps))
	go func() {
		for b := range sendCh {
			peer.Write(b)
		}
	}()
	defer close(sendCh)

	within := func(what string, f func() error) {
		t.Helper()
		done := make(chan error, 1)
		go func() { done <- f() }()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("%s: %v", what, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("%s: timed out", what)
		}
	}

	var stream *yamux.Stream
	for i, st := range sc.Steps {
		what := fmt.Sprintf("step %d (%s)", i, st.Op)
		want, _ := hex.DecodeString(st.Hex)
		switch st.Op {
		case "send":
			sendCh <- append(want, make([]byte, st.FillerZeros)...)
		case "expect":
			peer.SetReadDeadline(time.Now().Add(5 * time.Second))
			got := make([]byte, len(want))
			if _, err := io.ReadFull(peer, got); err != nil {
				t.Fatalf("%s: %v", what, err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("%s: got %x, want %x", what, got, want)
			}
		case "expect_closed":
			peer.SetReadDeadline(time.Now().Add(5 * time.Second))
			got, err := io.ReadAll(peer)
			if err != nil && !errors.Is(err, net.ErrClosed) && !strings.Contains(err.Error(), "reset by peer") {
				t.Fatalf("%s: %v", what, err)
			}
			if len(got) != 0 && !bytes.Equal(got, want) {
				t.Fatalf("%s: got %x before close, want nothing or %x", what, got, want)
			}
		case "ref_accept":
			within(what, func() (err error) { stream, err = sess.AcceptStream(); return })
		case "ref_open":
			within(what, func() (err error) { stream, err = sess.OpenStream(); return })
		case "ref_open_fails":
			within(what, func() error {
				if _, err := sess.OpenStream(); err == nil {
					return errors.New("open succeeded")
				}
				return nil
			})
		case "ref_write":
			within(what, func() error { _, err := stream.Write(want); return err })
		case "ref_read":
			within(what, func() error {
				got := make([]byte, len(want))
				if _, err := io.ReadFull(stream, got); err != nil {
					return err
				}
				if !bytes.Equal(got, want) {
					return fmt.Errorf("got %x, want %x", got, want)
				}
				return nil
			})
		case "ref_read_zeros":
			within(what, func() error {
				got := make([]byte, st.Count)
				if _, err := io.ReadFull(stream, got); err != nil {
					return err
				}
				if !bytes.Equal(got, make([]byte, st.Count)) {
					return errors.New("non-zero bytes")
				}
				return nil
			})
		case "ref_read_eof":
			within(what, func() error {
				if n, err := stream.Read(make([]byte, 1)); n != 0 || err != io.EOF {
					return fmt.Errorf("got (%d, %v), want EOF", n, err)
				}
				return nil
			})
		case "ref_read_reset":
			within(what, func() error {
				if _, err := stream.Read(make([]byte, 1)); err == nil || err == io.EOF {
					return fmt.Errorf("got %v, want a reset error", err)
				}
				return nil
			})
		case "ref_close":
			within(what, stream.Close)
		default:
			t.Fatalf("%s: unknown op", what)
		}
	}
}
