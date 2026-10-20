// Package load is rush's virtual buyers. Each comes to a sale as a person
// does, through rush's public API and under the same rules: it makes a
// buyer, joins the sale's waiting room, waits its turn, picks seats from
// the seat map, holds them and pays. Some give up waiting, some leave
// their hold to expire, some pay with a card that fails and try again, and
// some send a request twice, as a client whose answer was lost does.
package load

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Config is a run of virtual buyers at one sale.
type Config struct {
	// URL is rush's API.
	URL  string
	Sale string
	// Buyers come over Arrive, and wait in line Patience at most.
	Buyers           int
	Arrive, Patience time.Duration
	// Poll is how often a buyer asks about an order being paid.
	Poll time.Duration
	Seed uint64
	// Client, if set, makes the requests.
	Client *http.Client
	// Token, if set, is rush's load token, sent when making buyers so that
	// rush's limit on making them per client spares the run.
	Token string
}

// MaxBuyers bounds a run.
const MaxBuyers = 5000

// GiveUp is how long a buyer asks again for an answer.
const GiveUp = 30 * time.Second

// Report is what a run's buyers did and got.
type Report struct {
	Sale    string         `json:"sale"`
	Buyers  int            `json:"buyers"`
	Done    int            `json:"done"`
	Seats   int            `json:"seats_bought"`
	Counts  map[string]int `json:"counts"`
	Errors  []string       `json:"errors,omitempty"`
	Elapsed time.Duration  `json:"elapsed_ns"`
}

// What the counts count.
const (
	Joined       = "joined"        // joined the waiting room
	LetIn        = "let_in"        // let in from it
	GaveUp       = "gave_up"       // waited Patience and left
	SoldOut      = "sold_out"      // saw no seat free nor held, and left
	EntryExpired = "entry_expired" // let in, but too late to order
	Held         = "held"          // orders that held their seats
	Taken        = "seat_taken"    // orders whose seats someone else had
	Limit        = "seat_limit"    // orders past the buyer's limit
	Abandoned    = "abandoned"     // holds left to expire
	Twice        = "sent_twice"    // requests sent twice at once
	Retried      = "retried"       // answers to ask again: 202, 429, 5xx, no answer
	Failed       = "error"         // what went wrong unexpectedly
)

// Run is a run under way.
type Run struct {
	Config
	client *http.Client
	start  time.Time
	wg     sync.WaitGroup
	done   chan struct{}

	mu     sync.Mutex
	report Report
}

// Start starts cfg's buyers; they stop when ctx ends.
func Start(ctx context.Context, cfg Config) (*Run, error) {
	switch {
	case cfg.URL == "" || cfg.Sale == "":
		return nil, errors.New("load: URL and Sale are required")
	case cfg.Buyers < 1 || cfg.Buyers > MaxBuyers:
		return nil, fmt.Errorf("load: 1 to %d buyers", MaxBuyers)
	}
	if cfg.Poll <= 0 {
		cfg.Poll = time.Second
	}
	if cfg.Patience <= 0 {
		cfg.Patience = 3 * time.Minute
	}
	r := &Run{Config: cfg, client: cfg.Client, start: time.Now(), done: make(chan struct{}),
		report: Report{Sale: cfg.Sale, Buyers: cfg.Buyers, Counts: map[string]int{}}}
	if r.client == nil {
		r.client = &http.Client{Timeout: 30 * time.Second, Transport: &http.Transport{
			MaxIdleConnsPerHost: 256, MaxConnsPerHost: 256, IdleConnTimeout: 30 * time.Second}}
	}
	r.URL = strings.TrimSuffix(r.URL, "/")
	for i := range cfg.Buyers {
		r.wg.Go(func() { r.buyer(ctx, i) })
	}
	go func() { r.wg.Wait(); close(r.done) }()
	return r, nil
}

// Wait waits for the run's buyers to finish and reports what they did.
func (r *Run) Wait() Report {
	<-r.done
	return r.Snapshot()
}

// Done is closed when the run's buyers have finished.
func (r *Run) Done() <-chan struct{} { return r.done }

// Snapshot reports what the buyers did so far.
func (r *Run) Snapshot() Report {
	r.mu.Lock()
	defer r.mu.Unlock()
	rep := r.report
	rep.Counts = make(map[string]int, len(r.report.Counts))
	for k, v := range r.report.Counts {
		rep.Counts[k] = v
	}
	rep.Errors = slices.Clone(r.report.Errors)
	rep.Elapsed = time.Since(r.start)
	return rep
}

func (r *Run) count(what string, n int) {
	r.mu.Lock()
	r.report.Counts[what] += n
	r.mu.Unlock()
}

func (r *Run) fail(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.report.Counts[Failed]++
	if len(r.report.Errors) < 20 {
		r.report.Errors = append(r.report.Errors, err.Error())
	}
}

func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// answer is rush's answer to a request.
type answer struct {
	status int
	header http.Header
	body   []byte
}

// code is the error code of an answer that is an error.
func (a answer) code() string {
	var e struct{ Error struct{ Code string } }
	json.Unmarshal(a.body, &e)
	return e.Error.Code
}

// again says whether the same request is worth sending again, and after
// how long.
func (a answer) again() (time.Duration, bool) {
	switch {
	case a.status == http.StatusTooManyRequests:
		s, _ := strconv.Atoi(a.header.Get("Retry-After"))
		return max(time.Duration(s)*time.Second, 200*time.Millisecond), true
	case a.status == http.StatusAccepted, a.status >= 500:
		return 200 * time.Millisecond, true
	}
	return 0, false
}

func (r *Run) call(ctx context.Context, method, path, token string, h map[string]string, in any) (answer, error) {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return answer{}, err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, r.URL+path, body)
	if err != nil {
		return answer{}, err
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range h {
		req.Header.Set(k, v)
	}
	res, err := r.client.Do(req)
	if err != nil {
		return answer{}, err
	}
	defer res.Body.Close()
	b, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	return answer{status: res.StatusCode, header: res.Header, body: b}, err
}

// send sends a request until rush gives an answer that is not to ask
// again, for GiveUp at most, or ctx ends. retry202 says whether 202 means
// to ask again.
func (r *Run) send(ctx context.Context, method, path, token string, h map[string]string, in any, retry202 bool) (answer, error) {
	for start := time.Now(); ; {
		a, err := r.call(ctx, method, path, token, h, in)
		wait, again := a.again()
		if a.status == http.StatusAccepted && !retry202 {
			again = false
		}
		if err == nil && !again {
			return a, nil
		}
		if ctx.Err() != nil {
			return a, ctx.Err()
		}
		if time.Since(start) > GiveUp {
			if err == nil {
				err = unexpected(method+" "+path, a)
			}
			return a, fmt.Errorf("no answer for %v: %w", GiveUp, err)
		}
		r.count(Retried, 1)
		if err != nil {
			wait = 200 * time.Millisecond
		}
		if !sleep(ctx, wait) {
			return a, ctx.Err()
		}
	}
}

// Statuses an order ends in.
var final = []string{"confirmed", "failed", "refunded", "expired", "cancelled", "rejected"}

type order struct {
	ID     string   `json:"id"`
	Status string   `json:"status"`
	Reason string   `json:"reason"`
	Seats  []string `json:"seats"`
}

type place struct {
	Status      string `json:"status"`
	Entry       string `json:"entry"`
	PollAfterMS int64  `json:"poll_after_ms"`
	Free        *int   `json:"free"`
	Held        *int   `json:"held"`
}

type sale struct {
	Status  string            `json:"status"`
	Free    int               `json:"free"`
	Held    int               `json:"held"`
	SeatMap map[string]string `json:"seat_map"`
}

// A buyer wants 1 to 4 seats, two most often.
var wants = []int{1, 2, 2, 2, 2, 3, 3, 4, 4}

// Scenarios a buyer pays with: mostly a card that works.
var scenarios = []string{"ok", "ok", "ok", "ok", "ok", "ok", "ok", "ok", "ok", "ok", "ok", "ok", "ok", "ok",
	"bank_slow", "declined", "insufficient_funds", "bank_timeout"}

type buyer struct {
	*Run
	n     int
	rng   *rand.Rand
	token string
	entry string
}

func (r *Run) buyer(ctx context.Context, n int) {
	b := &buyer{Run: r, n: n, rng: rand.New(rand.NewPCG(r.Seed, uint64(n)))}
	if sleep(ctx, time.Duration(b.rng.Int64N(int64(r.Arrive)+1))) {
		if err := b.run(ctx); err != nil && ctx.Err() == nil {
			r.fail(fmt.Errorf("buyer %d: %w", n, err))
		}
	}
	r.mu.Lock()
	r.report.Done++
	r.mu.Unlock()
}

func unexpected(what string, a answer) error {
	return fmt.Errorf("%s: %d %s", what, a.status, bytes.TrimSpace(a.body))
}

func (b *buyer) run(ctx context.Context) error {
	a, err := b.send(ctx, "POST", "/v1/buyers", b.Token, nil, nil, false)
	if err != nil {
		return err
	}
	var me struct{ Token string }
	if a.status != http.StatusCreated || json.Unmarshal(a.body, &me) != nil {
		return unexpected("making a buyer", a)
	}
	b.token = me.Token
	if ok, err := b.wait(ctx); !ok || err != nil {
		return err
	}
	return b.buy(ctx)
}

// wait waits in the sale's line until the buyer is let in, or leaves.
func (b *buyer) wait(ctx context.Context) (bool, error) {
	path := "/v1/sales/" + b.Sale + "/queue"
	a, err := b.send(ctx, "POST", path, b.token, nil, nil, false)
	if err != nil {
		return false, err
	}
	if a.status != http.StatusCreated && a.status != http.StatusOK {
		return false, unexpected("joining the line", a)
	}
	b.count(Joined, 1)
	deadline := time.Now().Add(b.Patience)
	for {
		var p place
		if err = json.Unmarshal(a.body, &p); err != nil {
			return false, unexpected("the line", a)
		}
		switch {
		case p.Status == "admitted":
			b.entry = p.Entry
			b.count(LetIn, 1)
			return true, nil
		case p.Status == "expired":
			b.count(EntryExpired, 1)
			return false, nil
		case p.Free != nil && p.Held != nil && *p.Free == 0 && *p.Held == 0:
			b.count(SoldOut, 1)
			return false, nil
		case time.Now().After(deadline):
			b.count(GaveUp, 1)
			return false, nil
		}
		if !sleep(ctx, max(time.Duration(p.PollAfterMS)*time.Millisecond, 500*time.Millisecond)) {
			return false, ctx.Err()
		}
		if a, err = b.send(ctx, "GET", path, b.token, nil, nil, false); err != nil {
			return false, err
		}
		if a.status != http.StatusOK {
			return false, unexpected("asking about the line", a)
		}
	}
}

// buy holds seats and pays for them. A payment that fails is tried once
// more, with seats held anew.
func (b *buyer) buy(ctx context.Context) error {
	want := wants[b.rng.IntN(len(wants))]
	retried := false
	for tries, waits := 0, 0; tries < 5 && waits < 30; {
		// Seats someone else took send the buyer back to the map, a moment later.
		if tries > 0 && !sleep(ctx, b.think()) {
			return ctx.Err()
		}
		a, err := b.send(ctx, "GET", "/v1/sales/"+b.Sale, "", nil, nil, false)
		if err != nil {
			return err
		}
		var s sale
		if a.status != http.StatusOK || json.Unmarshal(a.body, &s) != nil {
			return unexpected("the seat map", a)
		}
		seats := pick(b.rng, s.SeatMap, want)
		if len(seats) == 0 {
			if s.Held == 0 {
				b.count(SoldOut, 1)
				return nil
			}
			// Holds that expire come back.
			waits++
			if !sleep(ctx, time.Second+time.Duration(b.rng.Int64N(int64(time.Second)))) {
				return ctx.Err()
			}
			continue
		}
		o, code, err := b.order(ctx, fmt.Sprintf("load-%d-%d", b.n, tries), seats)
		tries++
		switch {
		case err != nil:
			return err
		case code == Taken:
			b.count(Taken, 1)
			continue
		case code == Limit:
			b.count(Limit, 1)
			return nil
		case code == "entry_expired":
			b.count(EntryExpired, 1)
			return nil
		case code != "":
			return fmt.Errorf("ordering %v: %s", seats, code)
		}
		b.count(Held, 1)
		if b.rng.Float64() < 0.08 {
			b.count(Abandoned, 1)
			return nil
		}
		scenario := scenarios[b.rng.IntN(len(scenarios))]
		if retried {
			scenario = "ok"
		}
		if o, err = b.pay(ctx, o, scenario); err != nil {
			return err
		}
		b.count(o.Status, 1)
		if o.Status == "confirmed" {
			b.mu.Lock()
			b.report.Seats += len(o.Seats)
			b.mu.Unlock()
			return nil
		}
		if o.Status != "failed" || retried {
			return nil
		}
		retried = true
	}
	return nil
}

// think is how long a buyer takes to pick seats again.
func (b *buyer) think() time.Duration {
	return 500*time.Millisecond + time.Duration(b.rng.Int64N(int64(1500*time.Millisecond)))
}

// order holds seats under key; code is the error code of an order that
// did not.
func (b *buyer) order(ctx context.Context, key string, seats []string) (order, string, error) {
	h := map[string]string{"Idempotency-Key": key, "Rush-Entry": b.entry}
	in := map[string]any{"sale": b.Sale, "seats": seats}
	if b.rng.Float64() < 0.1 {
		b.count(Twice, 1)
		b.wg.Go(func() { b.call(ctx, "POST", "/v1/orders", b.token, h, in) })
	}
	a, err := b.send(ctx, "POST", "/v1/orders", b.token, h, in, true)
	if err != nil {
		return order{}, "", err
	}
	var o order
	switch a.status {
	case http.StatusCreated, http.StatusOK:
		if err = json.Unmarshal(a.body, &o); err != nil {
			return o, "", unexpected("an order", a)
		}
		return o, "", nil
	case http.StatusConflict, http.StatusForbidden:
		return o, a.code(), nil
	}
	return o, "", unexpected("ordering", a)
}

// pay pays for a held order and waits until it ends.
func (b *buyer) pay(ctx context.Context, o order, scenario string) (order, error) {
	a, err := b.send(ctx, "POST", "/v1/orders/"+o.ID+"/pay", b.token, nil, map[string]string{"scenario": scenario}, false)
	if err != nil {
		return o, err
	}
	switch {
	case a.code() == "reservation_expired":
		b.count("late", 1)
	case a.status != http.StatusAccepted:
		return o, unexpected("paying", a)
	}
	for deadline := time.Now().Add(3 * time.Minute); time.Now().Before(deadline); {
		if !sleep(ctx, b.Poll) {
			return o, ctx.Err()
		}
		a, err = b.send(ctx, "GET", "/v1/orders/"+o.ID, b.token, nil, nil, false)
		if err != nil {
			return o, err
		}
		if a.status != http.StatusOK || json.Unmarshal(a.body, &o) != nil {
			return o, unexpected("the order", a)
		}
		if slices.Contains(final, o.Status) {
			return o, nil
		}
	}
	return o, fmt.Errorf("order %s still %s after 3 minutes", o.ID, o.Status)
}

// seat is a seat's row and number, "C12" being row 2 (from 0), number 12.
type seat struct {
	name     string
	row, num int
}

func parseSeat(name string) (seat, bool) {
	if len(name) < 2 || name[0] < 'A' || name[0] > 'Z' {
		return seat{}, false
	}
	num, err := strconv.Atoi(name[1:])
	return seat{name: name, row: int(name[0] - 'A'), num: num}, err == nil
}

// pick picks up to want free seats: next to each other in a row, near
// the front as most would like, where it can.
func pick(rng *rand.Rand, seatMap map[string]string, want int) []string {
	var free []seat
	for name, state := range seatMap {
		if s, ok := parseSeat(name); ok && state == "free" {
			free = append(free, s)
		}
	}
	if len(free) == 0 {
		return nil
	}
	score := make(map[string]float64, len(free))
	for _, s := range free {
		score[s.name] = float64(s.row) + 10*rng.Float64()
	}
	slices.SortFunc(free, func(a, b seat) int {
		switch {
		case score[a.name] < score[b.name]:
			return -1
		case score[a.name] > score[b.name]:
			return 1
		}
		return strings.Compare(a.name, b.name)
	})
	isFree := map[[2]int]bool{}
	for _, s := range free {
		isFree[[2]int{s.row, s.num}] = true
	}
	first := free[0]
	got := []string{first.name}
	chosen := map[string]bool{first.name: true}
	// Then the seats beside it, one way and the other.
	for d := 1; len(got) < want && d <= want; d++ {
		for _, num := range []int{first.num + d, first.num - d} {
			name := seatName(first.row, num)
			if len(got) < want && isFree[[2]int{first.row, num}] && !chosen[name] {
				got = append(got, name)
				chosen[name] = true
			}
		}
	}
	for _, s := range free {
		if len(got) == want {
			break
		}
		if !chosen[s.name] {
			got = append(got, s.name)
			chosen[s.name] = true
		}
	}
	return got
}

func seatName(row, num int) string { return string(rune('A'+row)) + strconv.Itoa(num) }
