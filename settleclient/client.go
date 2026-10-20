// Package settleclient is rush's client of settle, the sandbox payment
// provider, used as any merchant would use it: over settle's public HTTP
// API and its signed webhooks, with no code of settle's.
//
// rush is one of settle's platforms. Its key does not expire; it opens a
// settle session per sale, by the sale's ID, and acts on that session with
// its key and the Settle-Session header. Every request that changes
// something carries an Idempotency-Key, so an outcome left unknown, by a
// lost answer or a settle that did not answer in time, is learned by
// sending the same request again: settle answers with what it did the
// first time, or does it now. The client does that itself until its
// context ends.
package settleclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// SessionHeader names the session a platform's request acts on.
const SessionHeader = "Settle-Session"

// Payment statuses.
const (
	RequiresConfirmation = "requires_confirmation"
	Processing           = "processing"
	Succeeded            = "succeeded"
	Failed               = "failed"
	Refunded             = "refunded"
)

// Scenarios tell settle's sandbox bank how to answer a payment.
const (
	ScenarioOK                = "ok"
	ScenarioDeclined          = "declined"
	ScenarioInsufficientFunds = "insufficient_funds"
	ScenarioBankTimeout       = "bank_timeout"
	ScenarioBankSlow          = "bank_slow"
)

// Session is one of rush's settle sessions, one per sale.
type Session struct {
	ID            string    `json:"id"`
	Reference     string    `json:"reference"`
	ExpiresAt     time.Time `json:"expires_at"`
	PaymentsUsed  int       `json:"payments_used"`
	PaymentsLimit int       `json:"payments_limit"`
	StartingFunds int64     `json:"starting_funds"`
	Webhook       Endpoint  `json:"webhook"`
}

// Endpoint is where settle sends a session's events, and the secret they
// are signed with.
type Endpoint struct {
	URL    string `json:"url"`
	Secret string `json:"secret"`
}

// Payment is a settle payment, with its timeline when read by ID.
type Payment struct {
	ID                string     `json:"id"`
	Amount            int64      `json:"amount"`
	Scenario          string     `json:"scenario"`
	Description       *string    `json:"description"`
	Status            string     `json:"status"`
	FailureCode       *string    `json:"failure_code"`
	RefundRequestedAt *time.Time `json:"refund_requested_at"`
	RefundFailureCode *string    `json:"refund_failure_code"`
	CreatedAt         time.Time  `json:"created_at"`
	UpdatedAt         time.Time  `json:"updated_at"`
	Timeline          []Step     `json:"timeline,omitempty"`
}

// Settled reports whether nothing is under way: the payment has an
// outcome and no refund is being made.
func (p Payment) Settled() bool {
	switch p.Status {
	case Succeeded:
		return p.RefundRequestedAt == nil
	case Failed, Refunded:
		return true
	}
	return false
}

type Step struct {
	Status string    `json:"status"`
	Step   string    `json:"step"`
	Detail string    `json:"detail,omitempty"`
	At     time.Time `json:"at"`
}

// NewPayment is a payment to make. Confirm makes it at once rather than
// waiting for a confirmation.
type NewPayment struct {
	Amount      int64  `json:"amount"`
	Scenario    string `json:"scenario,omitempty"`
	Description string `json:"description,omitempty"`
	Confirm     bool   `json:"confirm,omitempty"`
}

// Error is settle refusing a request: it did nothing, and the same request
// will be refused again unless Retryable.
type Error struct {
	Status  int
	Type    string `json:"type"`
	Code    string `json:"code"`
	Message string `json:"message"`
	// RetryAfter is how long settle asked to wait, if it did.
	RetryAfter time.Duration
}

func (e *Error) Error() string {
	return fmt.Sprintf("settle: %d %s: %s", e.Status, e.Code, e.Message)
}

// Retryable reports whether the same request may yet succeed: settle had
// a passing trouble (5xx), asked to slow down (429), or is still running
// the request's first copy.
func (e *Error) Retryable() bool {
	return e.Status >= 500 || e.Status == http.StatusTooManyRequests || e.Code == "idempotency_in_progress"
}

// ErrUnknown reports a request whose outcome is not known: it may or may
// not have had its effect. Sending it again with the same Idempotency-Key
// finds out.
var ErrUnknown = errors.New("settle: outcome unknown")

// Uncertain reports whether err leaves a request's outcome unknown, so
// that it must be repeated, rather than refused.
func Uncertain(err error) bool {
	var e *Error
	return errors.Is(err, ErrUnknown) || errors.As(err, &e) && e.Retryable()
}

type Client struct {
	base string
	key  string
	http *http.Client
	// Backoff bounds the waits between tries of a request whose outcome
	// was unknown; each wait doubles from the first.
	Backoff [2]time.Duration
	// Attempt, if set, is told of every try's error, for tests and logs.
	Attempt func(method, path string, err error)
}

// New returns a client of the settle at baseURL acting with platformKey.
// hc should have a timeout; nil uses one of 10 seconds.
func New(baseURL, platformKey string, hc *http.Client) *Client {
	if hc == nil {
		hc = &http.Client{Timeout: 10 * time.Second}
	}
	return &Client{base: strings.TrimSuffix(baseURL, "/"), key: platformKey, http: hc,
		Backoff: [2]time.Duration{50 * time.Millisecond, 2 * time.Second}}
}

// OpenSession opens rush's session for reference, or returns the one it
// has: calling it again is safe, and finishes an opening left half done.
func (c *Client) OpenSession(ctx context.Context, reference string) (Session, error) {
	var s Session
	err := c.do(ctx, "POST", "/v1/platform/sessions", "", "", map[string]string{"reference": reference}, &s)
	return s, err
}

// Session reads one of rush's sessions.
func (c *Client) Session(ctx context.Context, session string) (Session, error) {
	var s Session
	err := c.do(ctx, "GET", "/v1/session", session, "", nil, &s)
	return s, err
}

// EndSession ends one of rush's sessions, once its sale is over: settle
// takes no more requests for it and closes it when its payments are done.
// A session that has ended already, or is gone, is no error.
func (c *Client) EndSession(ctx context.Context, session string) error {
	err := c.do(ctx, "POST", "/v1/session/end", session, "", nil, nil)
	var e *Error
	if errors.As(err, &e) && (e.Code == "session_expired" || e.Code == "session_not_found") {
		return nil
	}
	return err
}

// CreatePayment makes a payment in a session. The same key always means
// the same payment: repeated, it returns the payment the first call made.
func (c *Client) CreatePayment(ctx context.Context, session, idempotencyKey string, np NewPayment) (Payment, error) {
	var p Payment
	err := c.do(ctx, "POST", "/v1/payments", session, idempotencyKey, np, &p)
	return p, err
}

// Payment reads a payment with its timeline.
func (c *Client) Payment(ctx context.Context, session, id string) (Payment, error) {
	var p Payment
	err := c.do(ctx, "GET", "/v1/payments/"+id, session, "", nil, &p)
	return p, err
}

// Payments lists a session's latest payments, up to limit (settle allows
// 50), the latest first.
func (c *Client) Payments(ctx context.Context, session string, limit int) ([]Payment, error) {
	ps, _, err := c.page(ctx, session, limit, "")
	return ps, err
}

// AllPayments lists all of a session's payments, the latest first, a page
// at a time.
func (c *Client) AllPayments(ctx context.Context, session string) ([]Payment, error) {
	var all []Payment
	after := ""
	for {
		ps, more, err := c.page(ctx, session, 50, after)
		if err != nil {
			return nil, err
		}
		all = append(all, ps...)
		if !more || len(ps) == 0 {
			return all, nil
		}
		after = ps[len(ps)-1].ID
	}
}

func (c *Client) page(ctx context.Context, session string, limit int, after string) ([]Payment, bool, error) {
	var out struct {
		Data    []Payment
		HasMore bool `json:"has_more"`
	}
	path := "/v1/payments?limit=" + strconv.Itoa(limit)
	if after != "" {
		path += "&starting_after=" + url.QueryEscape(after)
	}
	err := c.do(ctx, "GET", path, session, "", nil, &out)
	return out.Data, out.HasMore, err
}

// Refund asks settle to refund a succeeded payment. Its outcome comes
// later, as a payment.refunded or payment.refund_failed event.
func (c *Client) Refund(ctx context.Context, session, id, idempotencyKey string) (Payment, error) {
	var p Payment
	err := c.do(ctx, "POST", "/v1/payments/"+id+"/refund", session, idempotencyKey, nil, &p)
	return p, err
}

// do sends a request until its outcome is known or ctx ends. A request
// that changes something is only repeated with an idempotency key; one
// without is tried once.
func (c *Client) do(ctx context.Context, method, path, session, key string, in, out any) error {
	var body []byte
	if in != nil {
		var err error
		if body, err = json.Marshal(in); err != nil {
			return err
		}
	}
	// Opening and ending a session are the same request each time.
	repeatable := method == "GET" || key != "" || path == "/v1/platform/sessions" || path == "/v1/session/end"
	wait := c.Backoff[0]
	for {
		err := c.try(ctx, method, path, session, key, body, out)
		if c.Attempt != nil {
			c.Attempt(method, path, err)
		}
		if err == nil || !Uncertain(err) || !repeatable {
			return err
		}
		if e := (*Error)(nil); errors.As(err, &e) && e.RetryAfter > wait {
			wait = e.RetryAfter
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w: %w (gave up: %w)", ErrUnknown, err, ctx.Err())
		case <-time.After(wait):
		}
		wait = min(2*wait, c.Backoff[1])
	}
}

func (c *Client) try(ctx context.Context, method, path, session, key string, body []byte, out any) error {
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.key)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if session != "" {
		req.Header.Set(SessionHeader, session)
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	res, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrUnknown, err)
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	if err != nil {
		return fmt.Errorf("%w: reading the answer: %w", ErrUnknown, err)
	}
	if res.StatusCode >= 300 {
		e := &Error{Status: res.StatusCode}
		var wrapped struct{ Error *Error }
		if json.Unmarshal(raw, &wrapped) == nil && wrapped.Error != nil {
			e.Type, e.Code, e.Message = wrapped.Error.Type, wrapped.Error.Code, wrapped.Error.Message
		} else {
			e.Code, e.Message = "unexpected_answer", strings.TrimSpace(string(raw))
		}
		if s, err := strconv.Atoi(res.Header.Get("Retry-After")); err == nil && s > 0 {
			e.RetryAfter = time.Duration(s) * time.Second
		}
		return e
	}
	if out == nil {
		return nil
	}
	if err = json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("%w: unreadable answer: %w", ErrUnknown, err)
	}
	return nil
}
