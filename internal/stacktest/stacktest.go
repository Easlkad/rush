// Package stacktest runs rush whole inside a test: a ledger cluster, the
// real settle delivering its webhooks to rush, Postgres, conveyor's
// workers and rush's API. It is skipped like any Postgres test when
// DATABASE_URL is not set.
package stacktest

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Easlkad/conveyor"

	"github.com/Easlkad/rush/api"
	"github.com/Easlkad/rush/fault"
	"github.com/Easlkad/rush/internal/ledgertest"
	"github.com/Easlkad/rush/internal/settletest"
	"github.com/Easlkad/rush/internal/testdb"
	"github.com/Easlkad/rush/inventory"
	"github.com/Easlkad/rush/ledger"
	"github.com/Easlkad/rush/order"
	"github.com/Easlkad/rush/queue"
	"github.com/Easlkad/rush/settleclient"
	"github.com/Easlkad/rush/ticket"
	"github.com/jackc/pgx/v5/pgxpool"
)

// AdminToken opens sales.
const AdminToken = "stacktest-admin"

// Config is what tests start with: short waits, many attempts.
var Config = order.Config{Reservation: 30 * time.Second, PerBuyer: 4, BuyerTTL: time.Hour,
	LedgerTimeout: 5 * time.Second, SettleTimeout: 5 * time.Second, AwaitFor: 3 * time.Second,
	PollEvery: 300 * time.Millisecond, MaxAttempts: 1000}

// QueueConfig is the waiting room tests start with: it lets everyone in
// at once.
var QueueConfig = queue.Config{Rate: 1000, Burst: 1000, EntryTTL: time.Minute, AdvanceEvery: 10 * time.Millisecond}

// Stack is rush running.
type Stack struct {
	Ledger       *ledgertest.Cluster
	Settle       *settletest.Settle
	Pool         *pgxpool.Pool
	Inv          *inventory.Inventory
	Svc          *order.Service
	Room         *queue.Room
	SettleClient *settleclient.Client
	// Faults kills the ledger's leader through stand-in supervisors, which
	// start it again after a second.
	Faults *fault.Ledger
	// URL is rush's API.
	URL string
	// DropHook, if set, is asked about every webhook delivery: true
	// answers it 503 unread, so settle sends it again later.
	DropHook func() bool

	t       testing.TB
	workers *conveyor.Workers
	ccfg    conveyor.Config
	mu      sync.Mutex
	stop    func()
	handler http.Handler
}

// Start runs rush with cfg and QueueConfig.
func Start(t testing.TB, cfg order.Config) *Stack {
	return StartWith(t, cfg, QueueConfig, api.Options{})
}

// StartWith runs rush with cfg, a waiting room of qcfg and the API's
// options o, besides AdminToken.
func StartWith(t testing.TB, cfg order.Config, qcfg queue.Config, o api.Options) *Stack {
	t.Helper()
	s := &Stack{t: t}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	if testing.Verbose() {
		logger = slog.New(slog.NewTextHandler(testWriter{t}, &slog.HandlerOptions{Level: slog.LevelWarn}))
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		drop, handler := s.DropHook, s.handler
		s.mu.Unlock()
		if handler == nil {
			http.Error(w, "starting", http.StatusServiceUnavailable)
			return
		}
		if strings.HasPrefix(r.URL.Path, api.HooksPath) && drop != nil && drop() {
			http.Error(w, "dropped", http.StatusServiceUnavailable)
			return
		}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	s.URL = srv.URL

	s.Ledger = ledgertest.Start(t, 3)
	// settle removes an ended session a minute after: tests run many sales.
	s.Settle = settletest.Start(t, settletest.Options{Ledger: s.Ledger.Nodes, Token: ledgertest.Token, Receiver: srv.URL + api.HooksPath,
		Flags: []string{"-platform-sessions", "20"}})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var err error
	if s.Pool, err = pgxpool.New(ctx, testdb.URL(t)+"&pool_max_conns=24"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Pool.Close)
	if err = order.Migrate(ctx, s.Pool); err != nil {
		t.Fatal(err)
	}
	if err = queue.Migrate(ctx, s.Pool); err != nil {
		t.Fatal(err)
	}
	s.ccfg = conveyor.Config{Queues: map[string]int{order.Queue: 16}, Logger: logger, PollInterval: 20 * time.Millisecond,
		RetryBase: 20 * time.Millisecond, RetryMax: 500 * time.Millisecond, LeaseDuration: 3 * time.Second,
		ShutdownTimeout: time.Second, RescueInterval: 100 * time.Millisecond}
	producer, err := conveyor.NewClient(s.Pool, nil, s.ccfg)
	if err != nil {
		t.Fatal(err)
	}
	inv := inventory.New(ledger.New(s.Ledger.Nodes, ledgertest.Token, 8))
	inv.Backoff, inv.MaxBackoff = 5*time.Millisecond, 100*time.Millisecond
	s.Inv = inv
	s.SettleClient = settleclient.New(s.Settle.URL, s.Settle.Key, nil)
	s.SettleClient.Backoff = [2]time.Duration{10 * time.Millisecond, 200 * time.Millisecond}
	signer, _ := ticket.New(strings.Repeat("stacktest", 4))
	if s.Room, err = queue.New(s.Pool, signer, qcfg); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Room.Close() })
	cfg.Gate = s.Room
	s.Svc = order.New(s.Pool, producer, inv, s.SettleClient, signer, cfg, logger)
	s.workers = &conveyor.Workers{}
	if err = s.Svc.Register(s.workers); err != nil {
		t.Fatal(err)
	}
	if err = s.Svc.Schedule(ctx); err != nil {
		t.Fatal(err)
	}
	lc := ledger.New(s.Ledger.Nodes, ledgertest.Token, 2)
	s.Faults = fault.New(lc, s.Ledger.Supervisors(time.Second), ledgertest.Token, 2*time.Second)
	if o.Faults == nil {
		o.Faults = s.Faults
	}
	s.mu.Lock()
	o.AdminToken = AdminToken
	s.handler = api.New(s.Svc, s.Room, logger, o)
	s.mu.Unlock()
	s.StartWorkers()
	t.Cleanup(s.StopWorkers)
	return s
}

type testWriter struct{ t testing.TB }

func (w testWriter) Write(p []byte) (int, error) {
	w.t.Log(strings.TrimSpace(string(p)))
	return len(p), nil
}

// SetDropHook sets DropHook while deliveries come.
func (s *Stack) SetDropHook(f func() bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.DropHook = f
}

// StartWorkers runs conveyor's workers, as a new rush process would.
func (s *Stack) StartWorkers() {
	runner, err := conveyor.NewClient(s.Pool, s.workers, s.ccfg)
	if err != nil {
		s.t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { runner.Run(ctx); close(done) }()
	s.mu.Lock()
	s.stop = func() { cancel(); <-done }
	s.mu.Unlock()
}

// StopWorkers stops them; a step under way is cut off.
func (s *Stack) StopWorkers() {
	s.mu.Lock()
	stop := s.stop
	s.stop = nil
	s.mu.Unlock()
	if stop != nil {
		stop()
	}
}

// Do calls rush's API and decodes the answer into out, if not nil. It
// returns the status.
func (s *Stack) Do(method, path, token, key string, body, out any) int {
	s.t.Helper()
	h := map[string]string{}
	if key != "" {
		h["Idempotency-Key"] = key
	}
	return s.DoWith(method, path, token, h, body, out)
}

// DoWith is Do with the headers h.
func (s *Stack) DoWith(method, path, token string, h map[string]string, body, out any) int {
	s.t.Helper()
	var r io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		r = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(method, s.URL+path, r)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range h {
		req.Header.Set(k, v)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		s.t.Errorf("%s %s: %v", method, path, err)
		return 0
	}
	defer res.Body.Close()
	raw, _ := io.ReadAll(res.Body)
	if out != nil {
		if err = json.Unmarshal(raw, out); err != nil {
			s.t.Errorf("%s %s: %d %s: %v", method, path, res.StatusCode, raw, err)
		}
	}
	return res.StatusCode
}

// Enter joins the sale's waiting room as the buyer whose token it is and
// waits to be let in; it returns the entry.
func (s *Stack) Enter(token, sale string) string {
	s.t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	method := "POST"
	for time.Now().Before(deadline) {
		var p struct {
			Status, Entry string
			PollAfterMS   int64 `json:"poll_after_ms"`
		}
		st := s.Do(method, "/v1/sales/"+sale+"/queue", token, "", nil, &p)
		if st == http.StatusTooManyRequests {
			time.Sleep(200 * time.Millisecond)
			continue
		}
		if st != 200 && st != 201 {
			s.t.Fatalf("waiting room of %s: %d", sale, st)
		}
		switch p.Status {
		case queue.Admitted:
			return p.Entry
		case queue.Expired:
			s.t.Fatalf("waiting room of %s: the entry expired", sale)
		}
		method = "GET"
		time.Sleep(min(time.Duration(p.PollAfterMS)*time.Millisecond, 50*time.Millisecond))
	}
	s.t.Fatalf("waiting room of %s: not let in", sale)
	return ""
}
