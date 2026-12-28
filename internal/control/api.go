package control

import (
	"context"
	"crypto/subtle"
	"embed"
	"encoding/json"
	"fmt"
	"github.com/nguyen-vti/db-gateway/internal/gateway"
	"io"
	"io/fs"
	"net/http"
	"strconv"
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
func NewHandler(g *gateway.Gateway, token string) http.Handler {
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
		var in struct {
			gateway.Upstream
			Password *string `json:"password"`
		}
		if e := readJSON(w, r, &in); e != nil {
			finish(w, e)
			return
		}
		finish(w, g.PutUpstreamWithPassword(in.Upstream, in.Password))
	}))
	mux.HandleFunc("DELETE /api/upstreams/{id}", auth(func(w http.ResponseWriter, r *http.Request) { finish(w, g.DeleteUpstream(r.PathValue("id"))) }))
	mux.HandleFunc("POST /api/upstreams/{id}/probe", auth(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		finish(w, g.ProbeUpstream(ctx, r.PathValue("id")))
	}))
	mux.HandleFunc("PUT /api/routes", auth(func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			gateway.Route
			Password *string `json:"managed_password"`
		}
		if e := readJSON(w, r, &in); e != nil {
			finish(w, e)
			return
		}
		finish(w, g.PutRouteWithPassword(in.Route, in.Password))
	}))
	mux.HandleFunc("POST /api/routes/{id}/write-policy", auth(func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			Environment  string `json:"environment"`
			AllowWrite   *bool  `json:"allow_write"`
			Confirmation string `json:"confirmation"`
		}
		if e := readJSON(w, r, &in); e != nil {
			finish(w, e)
			return
		}
		if in.AllowWrite == nil {
			finish(w, fmt.Errorf("allow_write required"))
			return
		}
		finish(w, g.SetWritePolicy(r.PathValue("id"), in.Environment, *in.AllowWrite, in.Confirmation))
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
	mux.HandleFunc("GET /api/analytics", auth(func(w http.ResponseWriter, r *http.Request) {
		hours, limit := 24, 100
		var e error
		if raw := r.URL.Query().Get("hours"); raw != "" {
			hours, e = strconv.Atoi(raw)
			if e != nil {
				finish(w, fmt.Errorf("invalid hours"))
				return
			}
		}
		if raw := r.URL.Query().Get("limit"); raw != "" {
			limit, e = strconv.Atoi(raw)
			if e != nil {
				finish(w, fmt.Errorf("invalid limit"))
				return
			}
		}
		if hours < 1 || hours > 168 {
			finish(w, fmt.Errorf("hours must be 1–168"))
			return
		}
		report, e := g.Queries.ReportSorted(r.Context(), r.URL.Query().Get("upstream"), time.Duration(hours)*time.Hour, limit, r.URL.Query().Get("sort"))
		if e != nil {
			finish(w, e)
			return
		}
		respond(w, 200, report)
	}))
	mux.HandleFunc("POST /api/capture/{id}/start", auth(func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			Database        string `json:"database"`
			IntervalSeconds int    `json:"interval_seconds"`
		}
		if e := readJSON(w, r, &in); e != nil {
			finish(w, e)
			return
		}
		if in.IntervalSeconds == 0 {
			in.IntervalSeconds = 30
		}
		if in.IntervalSeconds < 5 || in.IntervalSeconds > 300 {
			finish(w, fmt.Errorf("capture interval must be 5–300 seconds"))
			return
		}
		finish(w, g.StartCapture(r.PathValue("id"), in.Database, time.Duration(in.IntervalSeconds)*time.Second))
	}))
	mux.HandleFunc("POST /api/capture/{id}/stop", auth(func(w http.ResponseWriter, r *http.Request) { finish(w, g.StopCapture(r.PathValue("id"))) }))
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
