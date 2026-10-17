package main

import (
	"embed"
	"encoding/json"
	"flag"
	"io/fs"
	"log"
	"net/http"
	"os"
	"strings"
)

//go:embed web
var webFS embed.FS

func main() {
	addr := flag.String("addr", "127.0.0.1:8080", "listen address")
	model := flag.String("model", "gpt-realtime", "OpenAI realtime model")
	out := flag.String("out", "results.jsonl", "file to append measurement results to")
	keyFile := flag.String("keyfile", ".API_KEY_PERSONA", "file holding the OpenAI API key (overrides OPENAI_API_KEY)")
	flag.Parse()

	key := os.Getenv("OPENAI_API_KEY")
	if b, err := os.ReadFile(*keyFile); err == nil {
		key = strings.TrimSpace(string(b))
	}
	if key == "" {
		log.Fatalf("no API key: put it in %s or set OPENAI_API_KEY", *keyFile)
	}
	cfg := upstreamConfig{Key: key, Model: *model}
	rec := &recorder{path: *out}

	web, err := fs.Sub(webFS, "web")
	if err != nil {
		log.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle("/", http.FileServerFS(web))
	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		serveSession(w, r, cfg, rec)
	})
	// direct mode: the browser talks to OpenAI itself using a short-lived key.
	mux.HandleFunc("POST /token", func(w http.ResponseWriter, r *http.Request) {
		v, err := mintClientSecret(r.Context(), cfg)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"value": v, "model": cfg.Model})
	})
	mux.HandleFunc("POST /report", rec.handle)

	log.Printf("listening on http://%s (model=%s)", *addr, *model)
	log.Fatal(http.ListenAndServe(*addr, mux))
}
