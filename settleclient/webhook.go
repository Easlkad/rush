package settleclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/Easlkad/relay/verify"
)

// Event types settle sends.
const (
	EventSucceeded    = "payment.succeeded"
	EventFailed       = "payment.failed"
	EventRefunded     = "payment.refunded"
	EventRefundFailed = "payment.refund_failed"
)

// Event is a settle event as its webhook delivers it.
type Event struct {
	// WebhookID is the same on every delivery of the event: act on it
	// once.
	WebhookID string
	ID        string
	Type      string
	// Payment is the payment as it was when the event happened.
	Payment   Payment
	CreatedAt time.Time
}

// ErrMalformed reports a delivery that verified but is not a settle event.
var ErrMalformed = errors.New("settle webhook: not a settle event")

// Verify checks a delivery's signature with its session's secret, and its
// timestamp against replays, before reading the event in it.
func Verify(secret string, h http.Header, body []byte) (Event, error) {
	v, err := verify.New(secret)
	if err != nil {
		return Event{}, err
	}
	webhookID, err := v.Verify(h, body)
	if err != nil {
		return Event{}, err
	}
	var envelope struct {
		Type string `json:"type"`
		Data struct {
			ID        string    `json:"id"`
			Type      string    `json:"type"`
			PaymentID string    `json:"payment_id"`
			Data      Payment   `json:"data"`
			CreatedAt time.Time `json:"created_at"`
		} `json:"data"`
	}
	if err = json.Unmarshal(body, &envelope); err != nil {
		return Event{}, fmt.Errorf("%w: %w", ErrMalformed, err)
	}
	d := envelope.Data
	if d.ID == "" || d.Type != envelope.Type || d.PaymentID == "" || d.PaymentID != d.Data.ID {
		return Event{}, ErrMalformed
	}
	return Event{WebhookID: webhookID, ID: d.ID, Type: d.Type, Payment: d.Data, CreatedAt: d.CreatedAt}, nil
}

// ErrUnknownSession is what Receiver.Secret returns for a session rush does
// not have: settle is told to give up on it.
var ErrUnknownSession = errors.New("settle webhook: no such session")

// Receiver is rush's webhook receiver: settle delivers each session's
// events to its URL followed by the session's ID.
type Receiver struct {
	// Secret returns the signing secret of a session's endpoint.
	Secret func(ctx context.Context, session string) (string, error)
	// Handle acts on a verified event. It may get one event more than
	// once and must act on it once. An error answers 500, and settle
	// tries again later.
	Handle func(ctx context.Context, session string, ev Event) error
	// Rejected, if set, is told of every delivery that did not verify.
	Rejected func(session string, err error)
}

const maxBody = 64 << 10

// Handler serves deliveries at prefix + "/{session}", prefix being the
// path of the URL settle was configured with.
func (rc *Receiver) Handler(prefix string) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+prefix+"/{session}", rc.receive)
	return mux
}

func (rc *Receiver) receive(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	if err != nil {
		http.Error(w, "body too large", http.StatusRequestEntityTooLarge)
		return
	}
	session := r.PathValue("session")
	secret, err := rc.Secret(r.Context(), session)
	if errors.Is(err, ErrUnknownSession) {
		// A 4xx other than 408 and 429 makes settle give up at once.
		http.Error(w, "no such session", http.StatusGone)
		return
	}
	if err != nil {
		http.Error(w, "receiver error", http.StatusInternalServerError)
		return
	}
	ev, err := Verify(secret, r.Header, body)
	if err != nil {
		if rc.Rejected != nil {
			rc.Rejected(session, err)
		}
		http.Error(w, "signature does not verify", http.StatusUnauthorized)
		return
	}
	if err = rc.Handle(r.Context(), session, ev); err != nil {
		http.Error(w, "receiver error", http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
