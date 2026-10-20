package settleclient

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// fake answers each request with the next of its answers, recording what
// it was sent.
type fake struct {
	mu      sync.Mutex
	answers []func(w http.ResponseWriter)
	got     []*http.Request
	bodies  []string
}

func (f *fake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	b, _ := io.ReadAll(r.Body)
	f.mu.Lock()
	f.got, f.bodies = append(f.got, r), append(f.bodies, string(b))
	answer := f.answers[0]
	if len(f.answers) > 1 {
		f.answers = f.answers[1:]
	}
	f.mu.Unlock()
	answer(w)
}

func status(code int, body string, header ...string) func(w http.ResponseWriter) {
	return func(w http.ResponseWriter) {
		for i := 0; i+1 < len(header); i += 2 {
			w.Header().Set(header[i], header[i+1])
		}
		w.WriteHeader(code)
		io.WriteString(w, body)
	}
}

// hangUp drops the connection without an answer, as a settle that died
// after doing the work would.
func hangUp(w http.ResponseWriter) { panic(http.ErrAbortHandler) }

const paymentBody = `{"id":"pay_1","amount":500,"status":"processing","scenario":"ok"}`

func setup(t *testing.T, answers ...func(w http.ResponseWriter)) (*Client, *fake) {
	f := &fake{answers: answers}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	c := New(srv.URL+"/", "settle_platform_key", nil)
	c.Backoff = [2]time.Duration{time.Millisecond, 4 * time.Millisecond}
	return c, f
}

// An unknown outcome is repeated with the same key and body until settle
// answers; a refusal is not.
func TestRepeatsUnknownOutcomes(t *testing.T) {
	c, f := setup(t, hangUp, status(503, `{"error":{"type":"unavailable","code":"ledger_unavailable","message":"retry"}}`),
		status(409, `{"error":{"code":"idempotency_in_progress"}}`), status(500, `oops`), status(201, paymentBody))
	p, err := c.CreatePayment(context.Background(), "ses_1", "order-1", NewPayment{Amount: 500, Confirm: true})
	if err != nil || p.ID != "pay_1" || p.Status != Processing {
		t.Fatalf("%+v %v", p, err)
	}
	if len(f.got) != 5 {
		t.Fatalf("%d tries, want 5", len(f.got))
	}
	for i, r := range f.got {
		if r.Header.Get("Idempotency-Key") != "order-1" || r.Header.Get(SessionHeader) != "ses_1" ||
			r.Header.Get("Authorization") != "Bearer settle_platform_key" || r.URL.Path != "/v1/payments" ||
			f.bodies[i] != `{"amount":500,"confirm":true}` {
			t.Fatalf("try %d: %v %q", i, r.Header, f.bodies[i])
		}
	}

	c, f = setup(t, status(422, `{"error":{"type":"idempotency","code":"idempotency_key_reused","message":"no"}}`))
	_, err = c.CreatePayment(context.Background(), "ses_1", "order-1", NewPayment{Amount: 600})
	var e *Error
	if !errors.As(err, &e) || e.Code != "idempotency_key_reused" || e.Status != 422 || Uncertain(err) || len(f.got) != 1 {
		t.Fatalf("%v, %d tries", err, len(f.got))
	}
}

// Without an idempotency key a change is tried once; a read is repeated.
func TestRepeatsOnlyWhatIsSafe(t *testing.T) {
	unavailable := status(503, `{"error":{"code":"ledger_unavailable"}}`)
	c, f := setup(t, unavailable, unavailable, status(200, paymentBody))
	if _, err := c.CreatePayment(context.Background(), "ses_1", "", NewPayment{Amount: 500}); !Uncertain(err) || len(f.got) != 1 {
		t.Fatalf("%v, %d tries", err, len(f.got))
	}
	if p, err := c.Payment(context.Background(), "ses_1", "pay_1"); err != nil || p.ID != "pay_1" || len(f.got) != 3 {
		t.Fatalf("%+v %v, %d tries", p, err, len(f.got))
	}
}

// When the context ends first, the outcome stays unknown.
func TestGivesUpWithUnknown(t *testing.T) {
	c, f := setup(t, status(429, `{"error":{"code":"rate_limited"}}`, "Retry-After", "1"))
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err := c.Refund(ctx, "ses_1", "pay_1", "refund-1")
	var e *Error
	if !errors.Is(err, ErrUnknown) || !errors.As(err, &e) || e.RetryAfter != time.Second || !strings.Contains(err.Error(), "deadline") {
		t.Fatalf("%v", err)
	}
	// It waited as asked rather than hammering.
	if len(f.got) != 1 || f.got[0].URL.Path != "/v1/payments/pay_1/refund" {
		t.Fatalf("%d tries", len(f.got))
	}
}

func TestAllPayments(t *testing.T) {
	c, f := setup(t, status(200, `{"data":[{"id":"pay_3"},{"id":"pay_2"}],"has_more":true}`), status(503, ``),
		status(200, `{"data":[{"id":"pay_1"}],"has_more":false}`))
	ps, err := c.AllPayments(context.Background(), "ses_1")
	if err != nil || len(ps) != 3 || ps[0].ID != "pay_3" || ps[2].ID != "pay_1" {
		t.Fatalf("%+v %v", ps, err)
	}
	if q := f.got[0].URL.RawQuery; q != "limit=50" {
		t.Fatalf("first page: %s", q)
	}
	if q := f.got[2].URL.RawQuery; q != "limit=50&starting_after=pay_2" {
		t.Fatalf("second page, asked again after a 503: %s", q)
	}
}
