package main

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"log"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

// frame is one message queued for the browser: gen-tagged PCM, or a JSON marker.
type frame struct {
	gen  uint32
	data []byte // binary: 4-byte LE gen + PCM16; or JSON text when text is true
	text bool
	recv time.Time
}

// upMsg is mic PCM to append, or an event that must stay ordered after that audio.
type upMsg struct {
	pcm []byte
	ev  any
}

// session relays one browser connection to one upstream realtime session.
// Each websocket has exactly one reader and one writer goroutine.
type session struct {
	client, up *websocket.Conn
	vad        *vad          // nil: the API's server VAD drives turns
	gen        atomic.Uint32 // bumped on every barge-in; older audio is discarded
	turnGen    atomic.Uint32 // gen when the last user turn ended; its response is tagged with it
	turnEnd    atomic.Int64  // unix nanos of the last turn end, for api_first
	inflight   atomic.Bool   // a response was requested and is not done yet
	upCh       chan upMsg    // mic PCM and turn events -> upstream
	upCtrl     chan any      // control events -> upstream (sent before audio)
	downCh     chan frame    // audio and item markers -> browser
	clientCtrl chan []byte   // clear -> browser (sent before audio)
	m          *metrics
}

var upgrader = websocket.Upgrader{}

func serveSession(w http.ResponseWriter, r *http.Request, cfg upstreamConfig, rec *recorder) {
	client, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer client.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	up, err := dialUpstream(ctx, cfg)
	if err != nil {
		log.Print(err)
		client.WriteJSON(map[string]string{"t": "error", "msg": err.Error()})
		return
	}
	defer up.Close()

	s := &session{
		client:     client,
		up:         up,
		upCh:       make(chan upMsg, 50), // 1s of 20ms frames
		upCtrl:     make(chan any, 8),
		downCh:     make(chan frame, 512),
		clientCtrl: make(chan []byte, 8),
		m:          &metrics{start: time.Now(), vad: cfg.VAD},
	}
	if cfg.VAD == "local" {
		s.vad = newVAD(cfg.VADThreshold, cfg.VADSilence)
	}
	log.Printf("session start %s (vad=%s)", r.RemoteAddr, cfg.VAD)
	client.WriteJSON(map[string]string{"t": "hello", "vad": cfg.VAD}) // before any writer goroutine starts

	var wg sync.WaitGroup
	for name, f := range map[string]func(context.Context) error{
		"clientRead": s.clientRead, "clientWrite": s.clientWrite,
		"upRead": s.upRead, "upWrite": s.upWrite,
	} {
		wg.Go(func() {
			defer cancel() // one side failing ends the whole session
			if err := f(ctx); err != nil && ctx.Err() == nil {
				log.Printf("%s: %v", name, err)
			}
		})
	}
	<-ctx.Done()
	client.Close() // unblock the readers
	up.Close()
	wg.Wait()

	sum := s.m.summary()
	log.Printf("session end %s: %v", r.RemoteAddr, sum)
	rec.write("server", sum)
}

// interrupt is the barge-in path for both VAD modes. Bump gen first so nothing
// old reaches the browser from here on, then flush the browser's playback
// queue and stop generation upstream.
func (s *session) interrupt(ctx context.Context) {
	g := s.gen.Add(1)
	s.sendClient(ctx, map[string]any{"t": "clear", "gen": g})
	if s.inflight.Load() {
		s.sendUp(ctx, map[string]string{"type": "response.cancel"})
	}
}

func (s *session) endTurn(t time.Time) {
	s.turnGen.Store(s.gen.Load())
	s.turnEnd.Store(t.UnixNano())
	s.inflight.Store(true)
}

func (s *session) clientRead(ctx context.Context) error {
	for {
		typ, data, err := s.client.ReadMessage()
		if err != nil {
			return err
		}
		if typ == websocket.BinaryMessage {
			if err := s.onMic(ctx, data); err != nil {
				return err
			}
			continue
		}
		var msg struct {
			T    string `json:"t"`
			Item string `json:"item"`
			MS   int    `json:"ms"`
		}
		if json.Unmarshal(data, &msg) == nil && msg.T == "truncate" {
			// The browser knows how much was actually heard; drop the rest from the conversation.
			s.sendUp(ctx, map[string]any{
				"type": "conversation.item.truncate", "item_id": msg.Item,
				"content_index": 0, "audio_end_ms": msg.MS,
			})
		}
	}
}

func (s *session) onMic(ctx context.Context, pcm []byte) error {
	if s.vad == nil {
		s.sendAudio(ctx, pcm)
		return ctx.Err()
	}
	ev, frames := s.vad.push(pcm)
	if ev == vadStart {
		s.m.localOnsets.Add(1)
		s.interrupt(ctx)
	}
	for _, f := range frames {
		s.sendAudio(ctx, f)
	}
	if ev == vadEnd {
		// Queued behind the audio so the commit covers everything sent so far.
		s.endTurn(time.Now())
		for _, t := range []string{"input_audio_buffer.commit", "response.create"} {
			select {
			case s.upCh <- upMsg{ev: map[string]string{"type": t}}:
			case <-ctx.Done():
			}
		}
	}
	return ctx.Err()
}

// sendAudio doesn't drop mic audio lightly (ASR suffers), but never queues unboundedly either.
func (s *session) sendAudio(ctx context.Context, pcm []byte) {
	select {
	case s.upCh <- upMsg{pcm: pcm}:
	case <-time.After(100 * time.Millisecond):
		s.m.upDropped.Add(1)
	case <-ctx.Done():
	}
}

func (s *session) upWrite(ctx context.Context) error {
	for {
		var ev any
		select {
		case ev = <-s.upCtrl:
		default:
			select {
			case ev = <-s.upCtrl:
			case m := <-s.upCh:
				ev = m.ev
				if m.pcm != nil {
					ev = map[string]string{"type": "input_audio_buffer.append", "audio": base64.StdEncoding.EncodeToString(m.pcm)}
				}
			case <-ctx.Done():
				return nil
			}
		}
		if err := s.up.WriteJSON(ev); err != nil {
			return err
		}
	}
}

func (s *session) upRead(ctx context.Context) error {
	respGen := map[string]uint32{} // response id -> gen of the turn it answers
	var item string
	for {
		_, data, err := s.up.ReadMessage()
		if err != nil {
			return err
		}
		recv := time.Now()
		var ev serverEvent
		if err := json.Unmarshal(data, &ev); err != nil {
			return err
		}
		switch ev.Type {
		case "input_audio_buffer.speech_started": // server VAD only
			s.interrupt(ctx)
		case "input_audio_buffer.speech_stopped": // server VAD only
			s.endTurn(recv)
		case "response.created":
			respGen[ev.Response.ID] = s.turnGen.Load()
		case "response.done":
			delete(respGen, ev.Response.ID)
			s.inflight.Store(false)
		case "response.output_audio.delta":
			g, ok := respGen[ev.ResponseID]
			if !ok || g != s.gen.Load() {
				s.m.staleFrame.Add(1) // arrived after barge-in, before cancel took effect
				continue
			}
			if t := s.turnEnd.Swap(0); t != 0 {
				s.m.apiFirst.add(recv.Sub(time.Unix(0, t)))
			}
			if ev.ItemID != item {
				item = ev.ItemID
				b, _ := json.Marshal(map[string]any{"t": "item", "id": item, "gen": g})
				s.pushDown(frame{gen: g, data: b, text: true})
			}
			buf := make([]byte, 4+base64.StdEncoding.DecodedLen(len(ev.Delta)))
			n, err := base64.StdEncoding.Decode(buf[4:], []byte(ev.Delta))
			if err != nil {
				return err
			}
			binary.LittleEndian.PutUint32(buf, g)
			s.pushDown(frame{gen: g, data: buf[:4+n], recv: recv})
		case "error":
			log.Printf("upstream error: %s", data)
		}
	}
}

func (s *session) clientWrite(ctx context.Context) error {
	write := func(typ int, b []byte) error { return s.client.WriteMessage(typ, b) }
	for {
		select {
		case b := <-s.clientCtrl:
			if err := write(websocket.TextMessage, b); err != nil {
				return err
			}
			continue
		default:
		}
		select {
		case b := <-s.clientCtrl:
			if err := write(websocket.TextMessage, b); err != nil {
				return err
			}
		case f := <-s.downCh:
			if f.gen != s.gen.Load() {
				s.m.staleFrame.Add(1) // queued before barge-in
				continue
			}
			if f.text {
				if err := write(websocket.TextMessage, f.data); err != nil {
					return err
				}
				continue
			}
			if err := write(websocket.BinaryMessage, f.data); err != nil {
				return err
			}
			s.m.relay.add(time.Since(f.recv))
		case <-ctx.Done():
			return nil
		}
	}
}

// pushDown never blocks: upRead must keep reading so speech_started is seen promptly.
func (s *session) pushDown(f frame) {
	select {
	case s.downCh <- f:
	default:
		s.m.downFull.Add(1)
	}
}

func (s *session) sendUp(ctx context.Context, ev any) {
	select {
	case s.upCtrl <- ev:
	case <-ctx.Done():
	}
}

func (s *session) sendClient(ctx context.Context, msg any) {
	b, _ := json.Marshal(msg)
	select {
	case s.clientCtrl <- b:
	case <-ctx.Done():
	}
}
