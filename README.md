# persona

A small Go prototype for real-time voice conversation with the OpenAI Realtime API.
The point is not the conversation itself but measuring it: where latency comes from,
how fast barge-in (interrupting the AI while it speaks) takes effect, and which
responsibilities belong in the relay versus the browser or the API.

## Quick start

```sh
echo 'sk-...' > .API_KEY_PERSONA    # or set OPENAI_API_KEY; the file wins
go build -o persona .
./persona                           # http://127.0.0.1:8080
```

Open the page in Chrome, **wear headphones** (otherwise the AI's own voice is detected
as barge-in), pick a transport, press **Start** and just talk. **Stop & save** appends the browser's
measurements to `results.jsonl`; the server appends its own when the session ends.

| Flag | Default | Meaning |
|---|---|---|
| `-vad` | `server` | Turn detection in relay mode: `server` (API) or `local` (Go) |
| `-vad-threshold` | `0.02` | Local VAD RMS threshold (0..1) |
| `-vad-silence` | `500ms` | Silence that ends a turn (both VAD modes) |
| `-model` | `gpt-realtime` | Realtime model |
| `-keyfile` | `.API_KEY_PERSONA` | API key file |
| `-addr` | `127.0.0.1:8080` | Listen address |
| `-out` | `results.jsonl` | Where measurements are appended |

The VAD mode is fixed at startup; restart the server to switch. The page's
**Meter threshold** only affects browser-side measurement, not turn-taking.

## Architecture

```
relay:   Browser ──WS (PCM16 binary + JSON)──▶ Go ──WS (base64 JSON)──▶ OpenAI Realtime
direct:  Browser ──WS (ephemeral key)──────────────────────────────▶ OpenAI Realtime
```

- **relay** is the system under test. Go owns barge-in arbitration.
- **direct** is the baseline. The browser runs the same barge-in logic itself, so the
  difference between the two is the cost of the relay. Go only mints the ephemeral key
  (`POST /token`). Direct mode always uses server VAD.

Per session, Go runs four goroutines, one reader and one writer per WebSocket:

| Goroutine | Does |
|---|---|
| `clientRead` | Mic frames → (local VAD) → `upCh`; `truncate` requests → `upCtrl` |
| `upWrite` | `upCtrl` first, then `upCh` → OpenAI |
| `upRead` | OpenAI events → gen-tagged audio into `downCh`; VAD events → `interrupt()` |
| `clientWrite` | `clientCtrl` first, then `downCh` → browser, dropping stale gens |

Backpressure differs by direction. Mic audio waits up to 100 ms before being dropped
(ASR is sensitive to gaps). Downstream never blocks `upRead`, so a barge-in event is
never stuck behind queued audio; a full queue is counted as `down_full`.

## Barge-in: what we own today

Barge-in has five stages. With `-vad=local` everything except stopping generation
happens on our side.

| Stage | `-vad=server` | `-vad=local` |
|---|---|---|
| Detect that the user started speaking | API (`speech_started`) | **Go** (`vad.go`) |
| Decide to interrupt | Go (always interrupts on detection) | Go (same) |
| Discard audio already generated | **Go** (gen) + **browser** (flush) | same |
| Stop generation | API (`response.cancel`, sent by Go) | same |
| Make history match what was heard | **Browser** measures, Go sends `conversation.item.truncate` | same |

`interrupt_response` is set to `false`, so the API never cancels on its own: the
decision is always ours.

### Flow

```
user speaks over the AI
  │
  ├─ detect: server speech_started (upRead) or local vadStart (clientRead)
  │
  └─ interrupt()
       1. gen++                         nothing older than this gen reaches the browser
       2. → browser {"t":"clear",gen}   player worklet empties its queue
       3. → API response.cancel         only if a response is in flight
                │
browser: worklet reports {item, samples played}
       4. → Go {"t":"truncate"} → API conversation.item.truncate(audio_end_ms)
```

### How stale audio is discarded

- Each response is tagged with the gen of **the user turn it answers** (`turnGen`, set
  when the turn ends), not the gen when the response was created. A barge-in right after
  `response.create`, before `response.created` arrives, still marks that response stale.
- Stale audio is dropped in three places: `upRead` (arrived after barge-in, before the
  cancel took effect), `clientWrite` (queued before barge-in), and the browser (gen
  check on binary frames). The first two are counted as `stale_dropped`.
- Binary frames to the browser are `uint32 LE gen` + PCM16 mono 24 kHz.
- Control events (`clear`, `response.cancel`) go on priority channels and overtake
  queued audio.

### Local VAD (`-vad=local`)

Energy-based and deliberately simple (`vad.go`):

- **Onset**: 3 consecutive 20 ms frames above the RMS threshold (60 ms) → `vadStart` →
  `interrupt()`.
- **End**: `-vad-silence` of frames below the threshold → `vadEnd` →
  `input_audio_buffer.commit` + `response.create`.
- **Preroll**: while idle, the last 300 ms is kept and sent at onset so the start of
  speech isn't clipped. Idle silence is not sent upstream at all.
- `commit` / `response.create` go through `upCh`, behind the audio, so a commit always
  covers every frame sent before it (the priority channel would overtake them).

## Measurements

Each interval is measured with a single clock, since browser and server clocks aren't
synchronized.

| Metric | Clock | From → to |
|---|---|---|
| `e2e_ms` | browser | local energy says speech ended → first AI sample played |
| `interrupt_ms` | browser | voice detected while AI is playing → playback flushed |
| `relay_ms` | Go | upstream message received → written to browser |
| `api_first_ms` | Go | turn end (`speech_stopped` or local commit) → first audio delta |

`e2e_ms` includes the `-vad-silence` wait.

### First results (2026-10-18)

Synthetic TTS speech streamed from a test client on localhost, with a barge-in during
the reply. One run per mode.

| | `-vad=local` | `-vad=server` |
|---|---|---|
| Barge-in → `clear` | **40 ms** | 170 ms |
| Speech end → first audio | **330 ms** | 470 ms |
| `api_first_ms` p50 | 557 ms | 388 ms |
| `relay_ms` p50 / p99 | 0.38 / 0.75 ms | 0.34 / 0.89 ms |

Reading them:

- Local VAD reacts about 130 ms faster to barge-in because it skips the round trip to
  the API.
- `api_first_ms` is **not** comparable across modes. In server mode the clock starts
  when the API *reports* `speech_stopped`, after its own detection. Compare
  "speech end → first audio" instead.
- After a local commit the API takes about 170 ms longer to start audio. Server VAD may
  let the API start preparing earlier; two samples can't tell.
- The relay adds under 1 ms. That is localhost only; the cross-network cost is what
  direct mode is for.

## Not yet built or verified

- [ ] Real microphone use in the browser, including the browser-side metrics
- [ ] Direct mode: key minting works, but no browser has connected with it yet
- [ ] Truncate: implemented, not exercised by the test client
- [ ] Backchannels ("うん", "はい") falsely triggering barge-in under local VAD
- [ ] Echo when not using headphones (only browser AEC is relied on)
- [ ] Reconnect: a dropped connection ends the session and conversation context is lost
- [ ] Direct mode over WebRTC, the transport OpenAI recommends for browsers
- [ ] A long (10 min) run to see latency drift

Next: talk to it for real with `-vad=local` and look at false barge-ins, then add the
WebRTC direct baseline.
