package main

import (
	"encoding/json"
	"log"
	"math"
	"net/http"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

type hist struct {
	mu sync.Mutex
	v  []time.Duration
}

func (h *hist) add(d time.Duration) {
	h.mu.Lock()
	h.v = append(h.v, d)
	h.mu.Unlock()
}

func (h *hist) summary() map[string]any {
	h.mu.Lock()
	v := slices.Clone(h.v)
	h.mu.Unlock()
	if len(v) == 0 {
		return map[string]any{"n": 0}
	}
	slices.Sort(v)
	ms := func(q float64) float64 {
		d := v[int(math.Ceil(q*float64(len(v))))-1]
		return math.Round(float64(d.Microseconds())) / 1000
	}
	return map[string]any{"n": len(v), "p50": ms(0.5), "p95": ms(0.95), "p99": ms(0.99), "max": ms(1)}
}

type metrics struct {
	start       time.Time
	vad         string
	relay       hist // upstream message received -> written to browser
	apiFirst    hist // turn end (speech_stopped or local commit) -> first audio delta
	upDropped   atomic.Int64
	downFull    atomic.Int64
	staleFrame  atomic.Int64
	localOnsets atomic.Int64
}

func (m *metrics) summary() map[string]any {
	return map[string]any{
		"mode":          "relay",
		"vad":           m.vad,
		"local_onsets":  m.localOnsets.Load(),
		"duration_s":    int(time.Since(m.start).Seconds()),
		"relay_ms":      m.relay.summary(),
		"api_first_ms":  m.apiFirst.summary(),
		"up_dropped":    m.upDropped.Load(),
		"down_full":     m.downFull.Load(),
		"stale_dropped": m.staleFrame.Load(),
	}
}

// recorder appends one JSON line per result so relay and direct runs can be compared later.
type recorder struct {
	mu   sync.Mutex
	path string
}

func (r *recorder) write(source string, data any) {
	line, err := json.Marshal(map[string]any{"at": time.Now().Format(time.RFC3339), "source": source, "data": data})
	if err != nil {
		log.Printf("record: %v", err)
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	f, err := os.OpenFile(r.path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		log.Printf("record: %v", err)
		return
	}
	defer f.Close()
	f.Write(append(line, '\n'))
}

func (r *recorder) handle(w http.ResponseWriter, req *http.Request) {
	var data json.RawMessage
	if err := json.NewDecoder(http.MaxBytesReader(w, req.Body, 1<<20)).Decode(&data); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	r.write("browser", data)
	w.WriteHeader(http.StatusNoContent)
}
