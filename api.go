package main

import (
	"context"
	"crypto/subtle"
	"embed"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"strings"
	"time"
)

//go:embed web/*
var webFS embed.FS

func respond(w http.ResponseWriter, code int, body any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(body)
}
func readJSON(w http.ResponseWriter, r *http.Request, v any) error {
	r.Body = http.MaxBytesReader(w, r.Body, 64<<10)
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()
	if e := d.Decode(v); e != nil {
		return fmt.Errorf("invalid JSON: %w", e)
	}
	var extra any
	if e := d.Decode(&extra); e != io.EOF {
		return fmt.Errorf("expected one JSON value")
	}
	return nil
}
func NewHandler(g *Gateway, token string) http.Handler {
	mux := http.NewServeMux()
	static, _ := fs.Sub(webFS, "web")
	mux.Handle("/", http.FileServer(http.FS(static)))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { respond(w, 200, map[string]string{"status": "ok"}) })
	auth := func(h http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Cache-Control", "no-store")
			given := r.Header.Get("Authorization")
			if token == "" || subtle.ConstantTimeCompare([]byte(given), []byte("Bearer "+token)) != 1 {
				respond(w, 401, map[string]string{"error": "Admin token required"})
				return
			}
			h(w, r)
		}
	}
	finish := func(w http.ResponseWriter, e error) {
		if e != nil {
			respond(w, 400, map[string]string{"error": e.Error()})
			return
		}
		respond(w, 200, map[string]bool{"ok": true})
	}
	mux.HandleFunc("GET /api/state", auth(func(w http.ResponseWriter, r *http.Request) { respond(w, 200, g.State()) }))
	mux.HandleFunc("PUT /api/upstreams", auth(func(w http.ResponseWriter, r *http.Request) {
		var u Upstream
		if e := readJSON(w, r, &u); e != nil {
			finish(w, e)
			return
		}
		finish(w, g.PutUpstream(u))
	}))
	mux.HandleFunc("DELETE /api/upstreams/{id}", auth(func(w http.ResponseWriter, r *http.Request) { finish(w, g.DeleteUpstream(r.PathValue("id"))) }))
	mux.HandleFunc("POST /api/upstreams/{id}/probe", auth(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		finish(w, g.probe(ctx, r.PathValue("id")))
	}))
	mux.HandleFunc("PUT /api/routes", auth(func(w http.ResponseWriter, r *http.Request) {
		var route Route
		if e := readJSON(w, r, &route); e != nil {
			finish(w, e)
			return
		}
		finish(w, g.PutRoute(route))
	}))
	mux.HandleFunc("DELETE /api/routes/{id}", auth(func(w http.ResponseWriter, r *http.Request) { finish(w, g.DeleteRoute(r.PathValue("id"))) }))
	mux.HandleFunc("POST /api/switch", auth(func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			Group       string `json:"group"`
			Environment string `json:"environment"`
			TimeoutMS   int64  `json:"timeout_ms"`
			Force       bool   `json:"force"`
		}
		if e := readJSON(w, r, &in); e != nil {
			finish(w, e)
			return
		}
		if in.TimeoutMS == 0 {
			in.TimeoutMS = 15000
		}
		if in.TimeoutMS < 10 || in.TimeoutMS > 120000 {
			finish(w, fmt.Errorf("timeout_ms outside range 10..120000"))
			return
		}
		finish(w, g.Switch(r.Context(), in.Group, in.Environment, time.Duration(in.TimeoutMS)*time.Millisecond, in.Force))
	}))
	mux.HandleFunc("GET /metrics", auth(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		for _, v := range g.State().Routes {
			l := fmt.Sprintf("{route=%q,group=%q,kind=%q}", v.ID, v.Group, v.Kind)
			fmt.Fprintf(w, "db_gateway_connections%s %d\ndb_gateway_pending_connections%s %d\ndb_gateway_rejected_total%s %d\ndb_gateway_accepted_total%s %d\ndb_gateway_dial_errors_total%s %d\ndb_gateway_bytes_in_total%s %d\ndb_gateway_bytes_out_total%s %d\n", l, v.Connections, l, v.Pending, l, v.Rejected, l, v.Accepted, l, v.Errors, l, v.BytesIn, l, v.BytesOut)
		}
	}))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("X-Frame-Options", "DENY")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; object-src 'none'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'")
		if strings.HasPrefix(r.URL.Path, "/api/") && r.Method != "GET" && r.Method != "POST" && r.Method != "PUT" && r.Method != "DELETE" {
			respond(w, 405, map[string]string{"error": "method not allowed"})
			return
		}
		mux.ServeHTTP(w, r)
	})
}
