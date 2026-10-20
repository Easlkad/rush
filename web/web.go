// Package web is rush's panel: one page whose script is a client of the
// public API under /v1/, like the virtual buyers are. It shows the sale
// under way, lets the visitor buy against the virtual buyers, and break
// things on the way.
package web

import (
	"bytes"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"html/template"
	"io/fs"
	"log/slog"
	"net/http"
	"strconv"
	"time"
)

//go:embed templates/index.html
var templateFS embed.FS

//go:embed static
var staticFS embed.FS

// Notice is what every page says, at the top and at the bottom.
const Notice = "Sandbox: made-up events and play money. No real tickets or payments; nothing you do here is kept for long."

// Options are what the page says about rush.
type Options struct {
	// Seats, Price (in cents), PerBuyer, Buyers and Reservation describe a
	// visitor's sale: its venue's seats, what a seat costs, how many a
	// buyer may have, how many virtual buyers come and how long a hold
	// lasts unpaid.
	Seats, PerBuyer, Buyers int
	Price                   int64
	Reservation, SaleFor    time.Duration
	// Faults and Webhooks tell whether the leader can be killed and the
	// webhook receiver broken.
	Faults, Webhooks bool
	// BreakFor is how long the receiver stays broken.
	BreakFor time.Duration
	// SiteURL, when set, is linked from the page (the showcase site).
	SiteURL string
}

type page struct {
	Options
	Notice string
}

// New returns the panel's handler: the page at / and its files under
// /static/. Every response carries a strict Content-Security-Policy; the
// script talks to the same origin only.
func New(logger *slog.Logger, o Options) http.Handler {
	static, _ := fs.Sub(staticFS, "static")
	funcs := template.FuncMap{
		"asset": assetVersions(static),
		"money": func(cents int64) string {
			return strconv.FormatInt(cents/100, 10) + "." + strconv.FormatInt(cents%100+100, 10)[1:]
		},
		"minutes": func(d time.Duration) string { return strconv.FormatFloat(d.Minutes(), 'f', -1, 64) },
		"seconds": func(d time.Duration) int { return int(d.Seconds()) },
	}
	tmpl := template.Must(template.New("").Funcs(funcs).ParseFS(templateFS, "templates/index.html"))
	data := page{Options: o, Notice: Notice}

	mux := http.NewServeMux()
	mux.Handle("GET /static/", http.StripPrefix("/static/", cacheFor(365*24*time.Hour, http.FileServerFS(static))))
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		var buf bytes.Buffer
		if err := tmpl.ExecuteTemplate(&buf, "index.html", data); err != nil {
			logger.Error("panel", "err", err)
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache")
		buf.WriteTo(w)
	})
	return secure(mux)
}

// assetVersions returns the asset template function: a static file's path
// with a content hash, so a changed file is never served from a stale cache.
func assetVersions(static fs.FS) func(string) string {
	versions := map[string]string{}
	_ = fs.WalkDir(static, ".", func(path string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			if b, err := fs.ReadFile(static, path); err == nil {
				sum := sha256.Sum256(b)
				versions[path] = hex.EncodeToString(sum[:4])
			}
		}
		return nil
	})
	return func(name string) string { return "/static/" + name + "?v=" + versions[name] }
}

// CSP is the panel's Content-Security-Policy: nothing but its own files,
// and requests to its own origin.
const CSP = "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self'; connect-src 'self'; " +
	"frame-ancestors 'none'; base-uri 'none'; form-action 'none'"

func secure(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Content-Security-Policy", CSP)
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Referrer-Policy", "no-referrer")
		next.ServeHTTP(w, r)
	})
}

func cacheFor(d time.Duration, next http.Handler) http.Handler {
	value := "public, max-age=" + strconv.Itoa(int(d.Seconds()))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", value)
		next.ServeHTTP(w, r)
	})
}
