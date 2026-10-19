package settleclient_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Easlkad/rush/internal/ledgertest"
	"github.com/Easlkad/rush/internal/settletest"
	"github.com/Easlkad/rush/settleclient"
)

// receiver is rush's webhook receiver in these tests: it knows the secrets
// of the sessions opened, and acts on each event once.
type receiver struct {
	mu         sync.Mutex
	secrets    map[string]string
	events     map[string]settleclient.Event // by webhook ID
	duplicates int
	rejected   []error
	url        string
}

func newReceiver(t *testing.T) *receiver {
	rc := &receiver{secrets: map[string]string{}, events: map[string]settleclient.Event{}}
	h := &settleclient.Receiver{
		Secret: func(ctx context.Context, session string) (string, error) {
			rc.mu.Lock()
			defer rc.mu.Unlock()
			if s, ok := rc.secrets[session]; ok {
				return s, nil
			}
			return "", settleclient.ErrUnknownSession
		},
		Handle: func(ctx context.Context, session string, ev settleclient.Event) error {
			rc.mu.Lock()
			defer rc.mu.Unlock()
			if _, seen := rc.events[ev.WebhookID]; seen {
				rc.duplicates++
			} else {
				rc.events[ev.WebhookID] = ev
			}
			return nil
		},
		Rejected: func(session string, err error) {
			rc.mu.Lock()
			defer rc.mu.Unlock()
			rc.rejected = append(rc.rejected, err)
		},
	}
	srv := httptest.NewServer(h.Handler("/hooks/settle"))
	t.Cleanup(srv.Close)
	rc.url = srv.URL + "/hooks/settle"
	return rc
}

func (rc *receiver) know(s settleclient.Session) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	rc.secrets[s.ID] = s.Webhook.Secret
}

// waitEvents waits until the receiver has acted on exactly want, a set of
// "type payment" strings.
func (rc *receiver) waitEvents(t *testing.T, want map[string]bool) {
	t.Helper()
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		rc.mu.Lock()
		got := map[string]bool{}
		for _, ev := range rc.events {
			got[ev.Type+" "+ev.Payment.ID] = true
		}
		n, rejected := len(rc.events), len(rc.rejected)
		rc.mu.Unlock()
		if n == len(want) && fmt.Sprint(got) == fmt.Sprint(want) && rejected == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("received %v (%d rejected), want %v", got, rejected, want)
		}
	}
}

type env struct {
	t      *testing.T
	ledger *ledgertest.Cluster
	settle *settletest.Settle
	rc     *receiver
	c      *settleclient.Client
}

// setup runs settle on a ledger cluster of rush's, as the showcase will.
func setup(t *testing.T) *env {
	e := &env{t: t, ledger: ledgertest.Start(t, 3), rc: newReceiver(t)}
	e.settle = settletest.Start(t, settletest.Options{Ledger: e.ledger.Nodes, Token: ledgertest.Token, Receiver: e.rc.url})
	e.c = settleclient.New(e.settle.URL, e.settle.Key, nil)
	return e
}

func (e *env) open(ref string) settleclient.Session {
	e.t.Helper()
	s, err := e.c.OpenSession(context.Background(), ref)
	if err != nil {
		e.t.Fatal(err)
	}
	e.rc.know(s)
	return s
}

// settled reads a payment until nothing is under way. A payment settle was
// carrying when it died waits for its step's lease, 30 seconds, to run out.
func (e *env) settled(session, id string) settleclient.Payment {
	e.t.Helper()
	for deadline := time.Now().Add(60 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		p, err := e.c.Payment(context.Background(), session, id)
		if err != nil {
			e.t.Fatal(err)
		}
		if p.Settled() {
			return p
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("payment %s did not settle: %+v", id, p)
		}
	}
}

func code(err error) string {
	var e *settleclient.Error
	if errors.As(err, &e) {
		return e.Code
	}
	return ""
}

// rush pays, refunds and hears about it from the real settle: payments
// with every outcome, idempotent repeats, and every event verified with
// the session's secret and acted on once.
func TestPayWithSettle(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	s := e.open("sale-1")
	if again := e.open("sale-1"); again.ID != s.ID || again.Webhook != s.Webhook || s.Webhook.URL != e.rc.url+"/"+s.ID ||
		s.Reference != "sale-1" || s.PaymentsLimit != 1000 {
		t.Fatalf("sessions: %+v, %+v", s, again)
	}

	newPayment := func(order, scenario string) settleclient.NewPayment {
		return settleclient.NewPayment{Amount: 7500, Scenario: scenario, Description: "order " + order, Confirm: true}
	}
	pay := func(order, scenario string) settleclient.Payment {
		p, err := e.c.CreatePayment(ctx, s.ID, order, newPayment(order, scenario))
		if err != nil || p.Status != settleclient.Processing {
			t.Fatalf("pay %s: %+v %v", order, p, err)
		}
		return p
	}
	ok, declined, timeout, slow := pay("o1", settleclient.ScenarioOK), pay("o2", settleclient.ScenarioDeclined),
		pay("o3", settleclient.ScenarioBankTimeout), pay("o4", settleclient.ScenarioBankSlow)

	// The same key with the same request is the same payment; with any
	// other, even one that means the same, it is refused, for good.
	if p, err := e.c.CreatePayment(ctx, s.ID, "o1", newPayment("o1", settleclient.ScenarioOK)); err != nil || p.ID != ok.ID {
		t.Fatalf("repeat: %+v %v", p, err)
	}
	_, err := e.c.CreatePayment(ctx, s.ID, "o1", settleclient.NewPayment{Amount: 7500, Description: "order o1", Confirm: true})
	if code(err) != "idempotency_key_reused" || settleclient.Uncertain(err) {
		t.Fatalf("reused key: %v", err)
	}
	var wg sync.WaitGroup
	ids := make([]string, 10)
	for i := range ids {
		wg.Go(func() {
			p, err := e.c.CreatePayment(ctx, s.ID, "o5", settleclient.NewPayment{Amount: 100, Scenario: settleclient.ScenarioDeclined, Confirm: true})
			if err != nil {
				t.Error(err)
			}
			ids[i] = p.ID
		})
	}
	wg.Wait()
	for _, id := range ids {
		if id != ids[0] {
			t.Fatalf("concurrent repeats made different payments: %v", ids)
		}
	}

	for _, c := range []struct {
		p       settleclient.Payment
		status  string
		failure string
	}{{ok, settleclient.Succeeded, ""}, {declined, settleclient.Failed, "card_declined"}, {timeout, settleclient.Succeeded, ""},
		{slow, settleclient.Succeeded, ""}} {
		p := e.settled(s.ID, c.p.ID)
		if p.Status != c.status || c.failure != "" && (p.FailureCode == nil || *p.FailureCode != c.failure) || len(p.Timeline) < 2 {
			t.Errorf("%s (%s): %+v", p.ID, p.Scenario, p)
		}
	}
	if p, err := e.c.Refund(ctx, s.ID, ok.ID, "refund-o1"); err != nil || p.RefundRequestedAt == nil {
		t.Fatalf("refund: %+v %v", p, err)
	}
	if p := e.settled(s.ID, ok.ID); p.Status != settleclient.Refunded {
		t.Fatalf("refunded: %+v", p)
	}
	if _, err = e.c.Refund(ctx, s.ID, ok.ID, "refund-o1-again"); code(err) != "already_refunded" {
		t.Fatalf("second refund: %v", err)
	}
	if _, err = e.c.Refund(ctx, s.ID, declined.ID, "refund-o2"); code(err) != "invalid_status" {
		t.Fatalf("refund of a failed payment: %v", err)
	}
	e.rc.waitEvents(t, map[string]bool{
		"payment.succeeded " + ok.ID: true, "payment.refunded " + ok.ID: true, "payment.failed " + declined.ID: true,
		"payment.succeeded " + timeout.ID: true, "payment.succeeded " + slow.ID: true, "payment.failed " + ids[0]: true,
	})
	if got, err := e.c.Session(ctx, s.ID); err != nil || got.PaymentsUsed != 5 {
		t.Fatalf("session: %+v %v", got, err)
	}

	// Another sale is another session, with its own keys; a wrong key is
	// refused for good.
	s2 := e.open("sale-2")
	if p, err := e.c.CreatePayment(ctx, s2.ID, "o1", settleclient.NewPayment{Amount: 50}); err != nil || p.ID == ok.ID {
		t.Fatalf("other sale, same key: %+v %v", p, err)
	}
	wrong := settleclient.New(e.settle.URL, "settle_platform_"+fmt.Sprintf("%032d", 7), nil)
	if _, err = wrong.OpenSession(ctx, "sale-3"); code(err) != "invalid_platform_key" || settleclient.Uncertain(err) {
		t.Fatalf("wrong key: %v", err)
	}
}

// lossy sits between rush and settle and loses requests and answers: some
// requests never reach settle, and some answers never come back although
// settle did the work.
type lossy struct {
	proxy           *httputil.ReverseProxy
	mu              sync.Mutex
	rng             *rand.Rand
	before, after   atomic.Int64
	dropBefore, cut float64
}

func (l *lossy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	l.mu.Lock()
	x := l.rng.Float64()
	l.mu.Unlock()
	switch {
	case x < l.dropBefore:
		l.before.Add(1)
		panic(http.ErrAbortHandler)
	case x < l.dropBefore+l.cut:
		l.after.Add(1)
		l.proxy.ServeHTTP(httptest.NewRecorder(), r)
		panic(http.ErrAbortHandler)
	}
	l.proxy.ServeHTTP(w, r)
}

// When answers are lost, rush asks again with the same key and learns what
// settle did: every order is paid once, however many tries it took.
func TestLostAnswers(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	s := e.open("sale-1")
	target, _ := url.Parse(e.settle.URL)
	l := &lossy{proxy: httputil.NewSingleHostReverseProxy(target), rng: rand.New(rand.NewPCG(1, 2)), dropBefore: 0.2, cut: 0.3}
	l.proxy.ErrorLog = nil
	srv := httptest.NewServer(l)
	defer srv.Close()
	c := settleclient.New(srv.URL, e.settle.Key, nil)
	c.Backoff = [2]time.Duration{5 * time.Millisecond, 50 * time.Millisecond}

	const orders = 40
	paid := make([]string, orders)
	var wg sync.WaitGroup
	for i := range orders {
		wg.Go(func() {
			order := fmt.Sprintf("order-%d", i)
			p, err := c.CreatePayment(ctx, s.ID, order, settleclient.NewPayment{Amount: int64(100 + i), Description: order, Confirm: true})
			if err != nil || p.Amount != int64(100+i) {
				t.Errorf("%s: %+v %v", order, p, err)
			}
			paid[i] = p.ID
		})
	}
	wg.Wait()
	if l.before.Load() == 0 || l.after.Load() == 0 {
		t.Fatalf("lost %d requests and %d answers: the test lost nothing", l.before.Load(), l.after.Load())
	}
	got, err := e.c.Session(ctx, s.ID)
	if err != nil || got.PaymentsUsed != orders {
		t.Fatalf("settle made %d payments for %d orders (%v)", got.PaymentsUsed, orders, err)
	}
	want := map[string]bool{}
	for _, id := range paid {
		if want["payment.succeeded "+id] {
			t.Fatalf("two orders got payment %s", id)
		}
		want["payment.succeeded "+id] = true
	}
	e.rc.waitEvents(t, want)
	t.Logf("%d requests and %d answers lost", l.before.Load(), l.after.Load())
}

// A settle that is down leaves an outcome unknown; once it is back the same
// request learns it, and a payment it was carrying when it died finishes
// and is heard of.
func TestSettleDown(t *testing.T) {
	if testing.Short() {
		t.Skip("waits half a minute for settle to take up a payment again")
	}
	e := setup(t)
	ctx := context.Background()
	s := e.open("sale-1")
	slow, err := e.c.CreatePayment(ctx, s.ID, "o1", settleclient.NewPayment{Amount: 900, Scenario: settleclient.ScenarioBankSlow, Confirm: true})
	if err != nil {
		t.Fatal(err)
	}
	e.settle.Stop()
	short, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	np := settleclient.NewPayment{Amount: 500, Confirm: true}
	if _, err = e.c.CreatePayment(short, s.ID, "o2", np); !errors.Is(err, settleclient.ErrUnknown) {
		t.Fatalf("settle down: %v", err)
	}
	e.settle.Start()
	p, err := e.c.CreatePayment(ctx, s.ID, "o2", np)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{slow.ID, p.ID} {
		if got := e.settled(s.ID, id); got.Status != settleclient.Succeeded {
			t.Errorf("%s: %+v", id, got)
		}
	}
	e.rc.waitEvents(t, map[string]bool{"payment.succeeded " + slow.ID: true, "payment.succeeded " + p.ID: true})
	if got, err := e.c.Session(ctx, s.ID); err != nil || got.PaymentsUsed != 2 {
		t.Fatalf("session: %+v %v", got, err)
	}
}
