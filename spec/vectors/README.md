# Test vectors

The vectors are normative (see [GOVERNANCE.md](../GOVERNANCE.md)). They are
generated from the reference implementation (`go test -update-vectors` in
pollmux) and checked against the specification text by
[`tools/check_vectors.py`](../tools/check_vectors.py).

All files are UTF-8 JSON. Every file has `description` and `spec` (the
section it tests). Byte strings are lowercase hex in fields ending `_hex` or
named `hex`. Fields that are zero, empty or false may be omitted; treat a
missing field as that value. Consumers SHOULD reject unknown fields so that a
format change is noticed.

## `frames.json` — PROTOCOL.md §10

- `encode[]`: `type`, `offset` (Ack and SeqData only), `data_hex`; `hex` is
  the exact encoding.
- `decode[]`: a body `hex` and `max_payload` (the bound on a Data payload).
  A decoder MUST yield exactly `frames[]` in order and then report `end`:
  - `eof`: the body ended cleanly at a frame boundary;
  - `truncated`: the body ended inside a frame header or payload;
  - `too_large`: a length field exceeded the bound, rejected before reading
    the payload.

## `ws_messages.json` — PROTOCOL.md §13.2

`cases[]`: a binary message `hex`. If `valid`, it decodes to `type`,
`offset`, `data_hex`, and encoding those gives `hex` back. If not, receiving
it is a protocol error.

## `connect.json` — PROTOCOL.md §5–§7

`cases[]`:

- `server`: the server's offer. `poll_mode: "stream"` offers streamed
  directions; `enable_websocket`, `enable_resume`. Every limit is the
  reference default.
- `request_body`: the exact `POST {prefix}/connect` body.
- `response`: `status`, and on 200 the decoded fields that matter:
  `poll_mode`, `upload_stream_mode`, `transport`, `resumable`,
  `batch_resume`, `limits`, `meta`. The `session_id` is random and not
  listed.

A server implementation runs each case. A client implementation can use
the cases to check that it interprets the response correctly.

## `reliable.json` — PROTOCOL.md §14

- `recv[]`: data at offset `off` arrives with receive offset `recv_offset`.
  `result` is `deliver` (with `delivered_hex`, the new suffix only),
  `duplicate`, or `gap` (fatal); `new_recv_offset` follows.
- `ack[]`: a cumulative `ack` against `acked_offset` and `send_offset`.
  `result` is `advance`, `ignore`, or `bad_ack` (fatal).
- `resume_range[]`: whether a resume with peer receive offset `peer_recv` is
  accepted given `acked_offset` and `send_offset`.
- `offset_header[]`: the values of an `X-Send-Offset` / `X-Recv-Offset`
  header (`values` has one entry per header line); `valid` and `value`.
- `resume_messages[]`: exact `json` of a `resume_request` or
  `resume_response` body.

## `yamux.json` — YAMUX_PROFILE.md

- `frames[]`: a 12-byte header (`version`, `type`, `flags`, `stream_id`,
  `length`) and `payload_hex`; `hex` is the exact encoding.
- `scenarios[]`: a byte-level conversation between the **reference** (yamux
  v0.1.2 with pollmux's configuration, acting as `reference_role`) and a
  **peer** (the implementation being described). `ops` defines each step.
  `send` and `expect` are wire bytes; `ref_*` steps are actions or
  observations of the reference's application.

The scenarios record how the reference behaves, so they can be used two
ways:

1. **As a scripted peer.** Play `send`/`expect` from a test harness against
   the reference (this is what pollmux's own test does).
2. **As a specification of your own yamux.** Put your implementation in the
   reference's place: drive it with the `send` bytes, map each `ref_*` step to
   your API, and check that it writes the `expect` bytes. An implementation
   that matches every scenario behaves like the reference on these paths.
   Where a scenario shows the reference ending the session (for example
   `window_exceeded_ends_session`), your implementation MAY differ only as
   [YAMUX_PROFILE.md](../YAMUX_PROFILE.md) allows.
