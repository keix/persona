package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/gorilla/websocket"
)

const (
	apiBase    = "https://api.openai.com/v1"
	sampleRate = 24000
)

type upstreamConfig struct {
	Key          string
	Model        string
	VAD          string // "server" or "local"
	VADThreshold float64
	VADSilence   time.Duration
}

// sessionConfig is shared by relay mode (session.update) and direct mode
// (client_secrets) so both modes run with identical audio and VAD settings.
// With serverVAD false, turn detection is off and the relay commits turns itself.
func sessionConfig(model string, serverVAD bool, silence time.Duration) map[string]any {
	pcm := map[string]any{"type": "audio/pcm", "rate": sampleRate}
	var turn any // JSON null disables turn detection
	if serverVAD {
		turn = map[string]any{
			"type":                "server_vad",
			"silence_duration_ms": silence.Milliseconds(),
			// Interruption is decided by our side (Go or the browser), not the API.
			"interrupt_response": false,
		}
	}
	s := map[string]any{
		"type":         "realtime",
		"instructions": "あなたは日本語で話す音声アシスタントです。返答は短く、1〜2文で答えてください。",
		"audio": map[string]any{
			"input": map[string]any{
				"format":         pcm,
				"turn_detection": turn,
			},
			"output": map[string]any{"format": pcm, "voice": "marin"},
		},
	}
	if model != "" {
		s["model"] = model
	}
	return s
}

func dialUpstream(ctx context.Context, cfg upstreamConfig) (*websocket.Conn, error) {
	u := "wss://api.openai.com/v1/realtime?model=" + url.QueryEscape(cfg.Model)
	h := http.Header{"Authorization": {"Bearer " + cfg.Key}}
	c, _, err := websocket.DefaultDialer.DialContext(ctx, u, h)
	if err != nil {
		return nil, fmt.Errorf("dial upstream: %w", err)
	}
	if err := c.WriteJSON(map[string]any{"type": "session.update", "session": sessionConfig("", cfg.VAD == "server", cfg.VADSilence)}); err != nil {
		c.Close()
		return nil, err
	}
	return c, nil
}

func mintClientSecret(ctx context.Context, cfg upstreamConfig) (string, error) {
	body, _ := json.Marshal(map[string]any{
		"expires_after": map[string]any{"anchor": "created_at", "seconds": 600},
		"session":       sessionConfig(cfg.Model, true, cfg.VADSilence), // direct mode is the server-VAD baseline
	})
	req, err := http.NewRequestWithContext(ctx, "POST", apiBase+"/realtime/client_secrets", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("Authorization", "Bearer "+cfg.Key)
	req.Header.Set("Content-Type", "application/json")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(res.Body, 4096))
		return "", fmt.Errorf("client_secrets: %s: %s", res.Status, b)
	}
	var out struct {
		Value string `json:"value"`
	}
	if err := json.NewDecoder(res.Body).Decode(&out); err != nil {
		return "", err
	}
	return out.Value, nil
}

// serverEvent holds the fields we read from any realtime server event.
type serverEvent struct {
	Type       string `json:"type"`
	Delta      string `json:"delta"`
	ItemID     string `json:"item_id"`
	ResponseID string `json:"response_id"`
	Response   struct {
		ID string `json:"id"`
	} `json:"response"`
}
