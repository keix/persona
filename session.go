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

// session relays one browser connection to one upstream realtime session.
// Each websocket has exactly one reader and one writer goroutine.
type session struct {
	client, up *websocket.Conn
	gen        atomic.Uint32 // bumped on every barge-in; older audio is discarded
	upCh       chan []byte   // mic PCM -> upstream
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
		upCh:       make(chan []byte, 50), // 1s of 20ms frames
		upCtrl:     make(chan any, 8),
		downCh:     make(chan frame, 512),
		clientCtrl: make(chan []byte, 8),
		m:          &metrics{start: time.Now()},
	}
	log.Printf("session start %s", r.RemoteAddr)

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

func (s *session) clientRead(ctx context.Context) error {
	for {
		typ, data, err := s.client.ReadMessage()
		if err != nil {
			return err
		}
		if typ == websocket.BinaryMessage {
			// Don't drop mic audio lightly (ASR suffers), but never queue unboundedly either.
			select {
			case s.upCh <- data:
			case <-time.After(100 * time.Millisecond):
				s.m.upDropped.Add(1)
			case <-ctx.Done():
				return nil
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

func (s *session) upWrite(ctx context.Context) error {
	for {
		var ev any
		select {
		case ev = <-s.upCtrl:
		default:
			select {
			case ev = <-s.upCtrl:
			case pcm := <-s.upCh:
				ev = map[string]string{"type": "input_audio_buffer.append", "audio": base64.StdEncoding.EncodeToString(pcm)}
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
	respGen := map[string]uint32{} // response id -> gen at creation
	active := false
	var item string
	var speechStopped time.Time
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
		case "input_audio_buffer.speech_started":
			// Barge-in. Bump gen first so nothing old reaches the browser from here on,
			// then flush the browser's playback queue and stop generation upstream.
			g := s.gen.Add(1)
			s.sendClient(ctx, map[string]any{"t": "clear", "gen": g})
			if active {
				s.sendUp(ctx, map[string]string{"type": "response.cancel"})
			}
		case "input_audio_buffer.speech_stopped":
			speechStopped = recv
		case "response.created":
			respGen[ev.Response.ID] = s.gen.Load()
			active = true
		case "response.done":
			delete(respGen, ev.Response.ID)
			active = false
		case "response.output_audio.delta":
			g, ok := respGen[ev.ResponseID]
			if !ok || g != s.gen.Load() {
				s.m.staleFrame.Add(1) // arrived after barge-in, before cancel took effect
				continue
			}
			if !speechStopped.IsZero() {
				s.m.apiFirst.add(recv.Sub(speechStopped))
				speechStopped = time.Time{}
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
