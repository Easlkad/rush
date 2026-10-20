// Command rush-load sends virtual buyers at a sale of rush's, through its
// public API. With -sale it runs once and prints what the buyers did; with
// -serve it waits for runs on an internal address, one at a time:
//
//	POST /runs {"sale": "...", "buyers": 2000}   202, or 409 while one runs
//	GET  /runs/latest                            the latest run, so far
//
// Environment: RUSH_LOAD_TOKEN, required with -serve, is the bearer token
// the runs are asked for with. The buyers send it too when they are made,
// so that rush's limit on making buyers per client spares them.
package main

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/Easlkad/rush/load"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "rush-load:", err)
		os.Exit(1)
	}
}

func run() error {
	var (
		url       = flag.String("url", "http://127.0.0.1:8090", "rush's API")
		sale      = flag.String("sale", "", "the sale to run at once")
		buyers    = flag.Int("buyers", 2000, "virtual buyers of a run")
		maxBuyers = flag.Int("max-buyers", 2000, "the most buyers a run may have")
		arrive    = flag.Duration("arrive", 5*time.Second, "buyers arrive over this long")
		patience  = flag.Duration("patience", 3*time.Minute, "how long a buyer waits in line at most")
		lifetime  = flag.Duration("max-run", 10*time.Minute, "how long a run may last")
		serve     = flag.String("serve", "", "the address to take runs on")
	)
	flag.Parse()
	if *maxBuyers < 1 || *maxBuyers > load.MaxBuyers {
		return fmt.Errorf("-max-buyers: 1 to %d", load.MaxBuyers)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	cfg := load.Config{URL: *url, Arrive: *arrive, Patience: *patience, Token: os.Getenv("RUSH_LOAD_TOKEN")}

	if *serve == "" {
		if *sale == "" {
			return errors.New("-sale or -serve is required")
		}
		if *buyers > *maxBuyers {
			return fmt.Errorf("-buyers: at most %d", *maxBuyers)
		}
		cfg.Sale, cfg.Buyers, cfg.Seed = *sale, *buyers, rand.Uint64()
		ctx, cancel := context.WithTimeout(ctx, *lifetime)
		defer cancel()
		r, err := load.Start(ctx, cfg)
		if err != nil {
			return err
		}
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(r.Wait())
	}

	token := os.Getenv("RUSH_LOAD_TOKEN")
	if token == "" {
		return errors.New("RUSH_LOAD_TOKEN is required with -serve")
	}
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	s := &server{cfg: cfg, token: token, maxBuyers: *maxBuyers, lifetime: *lifetime, ctx: ctx, logger: logger}
	srv := &http.Server{Addr: *serve, Handler: s.routes(), ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		srv.Shutdown(sctx)
	}()
	logger.Info("rush-load serving", "addr", *serve, "rush", *url)
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// server takes runs, one at a time.
type server struct {
	cfg       load.Config
	token     string
	maxBuyers int
	lifetime  time.Duration
	ctx       context.Context
	logger    *slog.Logger

	mu     sync.Mutex
	latest *load.Run
}

func (s *server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("ok\n")) })
	mux.HandleFunc("POST /runs", s.auth(s.start))
	mux.HandleFunc("GET /runs/latest", s.auth(s.show))
	return mux
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]any{"error": map[string]string{"code": code, "message": message}})
}

func (s *server) auth(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		got, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if subtle.ConstantTimeCompare([]byte(got), []byte(s.token)) != 1 {
			writeError(w, http.StatusUnauthorized, "unauthorized", "a run takes the load token")
			return
		}
		h(w, r)
	}
}

func (s *server) start(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Sale   string `json:"sale"`
		Buyers int    `json:"buyers"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<10))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&in); err != nil || in.Sale == "" || in.Buyers < 1 || in.Buyers > s.maxBuyers {
		writeError(w, http.StatusBadRequest, "invalid_request", fmt.Sprintf("want {\"sale\", \"buyers\": 1 to %d}", s.maxBuyers))
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.latest != nil {
		select {
		case <-s.latest.Done():
		default:
			writeError(w, http.StatusConflict, "run_under_way", "a run is under way; one at a time")
			return
		}
	}
	cfg := s.cfg
	cfg.Sale, cfg.Buyers, cfg.Seed = in.Sale, in.Buyers, rand.Uint64()
	ctx, cancel := context.WithTimeout(s.ctx, s.lifetime)
	run, err := load.Start(ctx, cfg)
	if err != nil {
		cancel()
		writeError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	go func() {
		rep := run.Wait()
		cancel()
		s.logger.Info("run done", "sale", rep.Sale, "buyers", rep.Buyers, "seats", rep.Seats, "counts", rep.Counts,
			"errors", len(rep.Errors), "elapsed", rep.Elapsed)
	}()
	s.latest = run
	writeJSON(w, http.StatusAccepted, run.Snapshot())
}

func (s *server) show(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	run := s.latest
	s.mu.Unlock()
	if run == nil {
		writeError(w, http.StatusNotFound, "no_run", "no run yet")
		return
	}
	done := false
	select {
	case <-run.Done():
		done = true
	default:
	}
	writeJSON(w, http.StatusOK, map[string]any{"done": done, "report": run.Snapshot()})
}
