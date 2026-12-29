# Recording media independently of its transport

Core accepts a source plugin's resolved media. A source plugin handles platform
discovery, account interaction, representation selection and signaling. Core
owns admission limits, recording identity, the canonical writer, integrity,
snapshots and export. Neither a platform ID nor a filename selects the storage
model.

## Direct input

In **New recording → Direct source (HLS and streams)** enter a media URL
and choose the source format. The bundled adapter keeps the ID `hls` and
input key `manifest_url`. Omitting `format` selects HLS, including for
existing schedules. A direct URL must be an HTTP(S) source allowed by Core's
network policy. A platform watch page, MPD, signaling URL or local path is
not a direct media URL. Use a source plugin for these protocols.

| Resolved type / direct format | What the adapter supplies | Canonical unit | Available result |
| --- | --- | --- | --- |
| `hls` | A media or master playlist | Existing media segments and init maps | Original HLS archive and timed playback |
| `stream` | Any ordered byte stream, including an unfamiliar container | `byte_extent`, up to 1 MiB per unit | Exact original download, one file per track |
| `packet_stream` | Successive records with a two-byte, big-endian length | `packet_batch`, up to 256 KiB of whole records | Original framed data, including length prefixes and null records |
| `mpegts` | A clear, single-program 188-byte MPEG transport stream with repeated program tables and a PCR clock | `mpegts_extent`, bounded by 8 MiB | Original TS download and a timed HLS projection for compatible codecs |

For example, the normal `POST /api/recordings` route can receive this body
from an authenticated client with recording permission. The URL is an
illustration. The title is optional.

```json
{"adapter_id":"hls","input":{"manifest_url":"https://media.example/continuous","format":"stream"}}
```

The stream modes consume the HTTP response body directly, including chunked
responses. Invalid status, range or content encoding, known playlist responses
and HTML/JSON error pages are rejected. Core uses the existing public-address
and redirect checks and enforces per-origin header forwarding. There is no
automatic retry from byte zero after a partially consumed stream.

Choose `stream` to preserve unfamiliar formats without parsing them. A
`packet_stream` follows the [RFC 4571 framing convention](https://www.rfc-editor.org/rfc/rfc4571#section-2).
The adapter retains any packet timing and stream identifiers it needs inside
the packets. A WebRTC source can send received RTP/RTCP packets in this form.
It owns peer negotiation, transport security and track selection. Recording
starts at the adapter output. Core cannot recover packets lost upstream.

The timed `mpegts` path validates packet structure, program tables and clock
progression. Extents begin at validated program boundaries. The projected
timeline measures PCR intervals, accounts for wrap and signaled discontinuity
and excludes unmeasured time after the final clock sample. It does not assume
that every boundary starts with a keyframe. A source outside this profile
should choose `stream` before recording. An invalid TS or incomplete packet
terminates capture with the verified prefix retained. Core never silently
switches the format of a running recording.

## Plugin-produced media

For a transport that requires its own client, see
[Adapter Protocol v1](ADAPTER_PROTOCOL_V1.md#media-refresh-watch-and-metadata)
and `examples/media-stream` in `adapter-sdk-go`. Add the optional
`media_stream` capability, declare the output types and return a short-lived
opaque `stream_ref` instead of `manifest_url`. Resolve runs in the control
process. The recording engine checks the plugin identity and opens each
reference in a dedicated instance of that adapter. The reference must be
usable independently of the resolving process. Do not embed secrets, paths or
commands in it. Only after verifying the fresh adapter does the engine
compose its scoped configuration, secrets and state for `media.open`.
The adapter is trusted executable code under the
[plugin trust model](PLUGIN_TRUST_MODEL.md).

1. A fresh process answers `describe` and then `media.open` once.
2. Core pulls `media.read` with a monotonically increasing absolute byte
   offset and a maximum of 262144 decoded bytes per reply. The response
   echoes that offset and includes standard base64 data and an explicit EOF
   flag. A blocked pull times out after 25 seconds. A bad offset, oversized
   reply or adapter error interrupts the recording.
3. A valid final reply may contain bytes and EOF together. For a valid prefix
   followed by an error, return the bytes first and fail the next pull.
   On stop the process releases the reader. A blocked producer does not hold
   the shared control process.

A plugin can produce multiple independent representations such as video
and audio from an adaptive presentation. For example, return the following
resolved media object from a producer-capable plugin.

```json
{
  "type": "stream",
  "stream_ref": "video-1080",
  "additional_streams": [
    {"track_id": "audio", "stream_ref": "audio-original"}
  ]
}
```

Alternatively use an HTTP `manifest_url` for the primary track and `url` for
each additional track. Core allows one primary `main` and up to seven distinct
additional tracks. Each has a separate byte offset. The requests run
concurrently, share a single owner and serialize canonical commits. Secondary
requests never inherit primary headers. If one fails, siblings stop and
already accepted content remains available. A plugin following a dynamic
manifest must resolve and refresh the representation itself, emit initialization
bytes and fragments in order, and avoid duplication. Core does not derive
synchronization, titles, media types or timestamps from inter-track arrival
order.

## Storage, playback and recovery

- Existing HLS objects omit `unit_kind` and `stream_offset`. Their wire
  representation, identifiers, init-map semantics, gaps and timeline remain
  intact. The historical `Segment` API name and `segment_count` fields
  remain for compatibility. Counts for a continuous recording describe
  archive units.
- On disk, a segment recording retains its `sharded_archive` summary.
  A stream recording uses the separate mandatory `stream_archive` summary
  in the same sharded v2 layout. Readers that require `sharded_archive`
  reject the stream root before recovery can rewrite it as HLS. Leave these
  roots in place on rollback. A compatible reader is required to use them.
- Each stream starts at byte offset zero and sequence one per track.
  Subsequent offsets are the sum of committed original payload sizes.
  A unit binds its identity, track, byte position, length and digest. The
  storage writer checks the expected prefix and serializes commits under
  the owner fence. No network read holds the canonical write lock.
- Core keeps input buffers and pending writes bounded. A crash can lose the
  uncommitted tail. Recovery keeps committed data and handles outstanding
  intents without inventing missing time, replaying an arbitrary source,
  or joining two sessions. A non-resumable active input refuses hot
  handover. Finish or stop that recording before moving it to another
  engine generation.
- Original downloads use `GET /api/recordings/{id}/original` and
  `GET /api/restored-archives/{recordingID}/original` with recording export
  permission. Wait until capture stops. A single primary track yields a
  `.bin`, `.packets` or `.ts` attachment. Multi-track downloads are streaming
  ZIP archives with uncompressed entries such as `main.bin` and `audio.bin`.
  The ZIP is built only for download. Each unit is verified before sending.
  A corrupt unit aborts the transfer. Interrupted local originals are
  labeled `.partial`.
- Snapshot v2 and encrypted object bindings include the stream unit kind
  and offset. Offsets in encryption metadata use decimal strings. Verified
  replicas can be explicitly restored on a trusted node under the existing
  permissions. A raw byte or packet archive has no invented playback
  duration, preview, seek index or HLS player. Upgrade participating
  engines, readers and UI together before sharing new unit types.
  Legacy readers have no guarantee of understanding these new coordinates.

## Reproduction

Run in the Core worktree with Go, FFmpeg (including x264, AAC, VP8 and
Opus), Node, the web dependencies and Chrome installed.
Before building a local Control Plane, run `(cd web && npm run build)`
to embed the updated UI.

```sh
IR_MPEGTS_FFMPEG_TEST=1 go test -count=1 ./internal/acquire ./internal/recorderengine \
  -run 'TestDirectStreamArchiveLifecycle|TestIndependentStreamRepresentations|TestProducerMediaLifecycle|TestManagedStream'
go test ./internal/capture ./internal/mpegts ./internal/storage ./internal/archivesnapshot ./internal/replication
(cd web && IR_MPEGTS_FFMPEG_TEST=1 npm run test:e2e -- direct-stream.spec.ts)
```

To verify a separately built SDK producer, set `SDK_DIR` to the matching
SDK checkout and run in the Core worktree.

```sh
fixture_dir=$(mktemp -d)
(cd "$SDK_DIR" && go build -o "$fixture_dir/producer" ./examples/media-stream)
IR_EXTERNAL_STREAM_ADAPTER_BINARY="$fixture_dir/producer" go test -count=1 ./internal/acquire -run '^TestExternalSDKStreamArchive$'
IR_EXTERNAL_STREAM_ADAPTER_BINARY="$fixture_dir/producer" go test -count=1 -timeout=15m ./internal/runtimehost/bootstrap \
  -run '^TestProductionBundledHLSReferenceRecordingE2E$'
```

The last test builds and launches a separate Runtime Host, Control Plane
and Recorder Engine. Only this isolated test instance opts in to the
operator-provided SDK binary. Omit the environment variable to test the
default bundled adapter path alone.

For an independent muxer, set `IR_E2E_MPEGTS_FIXTURE` to a local TS sample
before running the browser test. Use generated 320×180 H.264/AAC media
longer than six seconds, at most 16 MiB. The test serves it on loopback,
seeks in the recorded projection and compares the download with the input.

These tests exercise synthetic HTTP inputs, FFmpeg media, a separate adapter
process and loopback WebRTC. They do not log in to a platform, test public
live ingest, resolve arbitrary YouTube watch URLs or verify a SOOP Grid
session.
