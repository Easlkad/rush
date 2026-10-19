package settleclient

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Easlkad/relay/signing"
	"github.com/Easlkad/relay/verify"
)

const eventBody = `{"type":"payment.succeeded","timestamp":"2026-10-19T12:00:00Z","data":{"id":"evt_1","type":"payment.succeeded",
"payment_id":"pay_1","data":{"id":"pay_1","amount":500,"status":"succeeded","scenario":"ok"},"created_at":"2026-10-19T12:00:00Z"}}`

func signed(t *testing.T, secret, id string, ts time.Time, body string) http.Header {
	t.Helper()
	key, err := signing.ParseSecret(secret)
	if err != nil {
		t.Fatal(err)
	}
	h := http.Header{}
	signing.SetHeaders(h, [][]byte{key}, id, ts, []byte(body))
	return h
}

func TestVerify(t *testing.T) {
	secret, _ := signing.GenerateSecret()
	other, _ := signing.GenerateSecret()
	now := time.Now()
	ev, err := Verify(secret, signed(t, secret, "msg_1", now, eventBody), []byte(eventBody))
	if err != nil || ev.WebhookID != "msg_1" || ev.ID != "evt_1" || ev.Type != EventSucceeded || ev.Payment.ID != "pay_1" ||
		ev.Payment.Status != Succeeded || ev.Payment.Amount != 500 {
		t.Fatalf("%+v %v", ev, err)
	}
	for name, c := range map[string]struct {
		h    http.Header
		body string
		want error
	}{
		"other secret":     {signed(t, other, "msg_1", now, eventBody), eventBody, verify.ErrNoMatch},
		"changed body":     {signed(t, secret, "msg_1", now, eventBody), strings.Replace(eventBody, "500", "5", 1), verify.ErrNoMatch},
		"replayed":         {signed(t, secret, "msg_1", now.Add(-10*time.Minute), eventBody), eventBody, verify.ErrTooOld},
		"unsigned":         {http.Header{}, eventBody, verify.ErrMissingHeaders},
		"not an event":     {signed(t, secret, "msg_1", now, `{"type":"x"}`), `{"type":"x"}`, ErrMalformed},
		"type mismatch":    {signed(t, secret, "msg_1", now, strings.Replace(eventBody, `"payment.succeeded","t`, `"payment.failed","t`, 1)), strings.Replace(eventBody, `"payment.succeeded","t`, `"payment.failed","t`, 1), ErrMalformed},
		"payment mismatch": {signed(t, secret, "msg_1", now, strings.Replace(eventBody, `"payment_id":"pay_1"`, `"payment_id":"pay_2"`, 1)), strings.Replace(eventBody, `"payment_id":"pay_1"`, `"payment_id":"pay_2"`, 1), ErrMalformed},
	} {
		if _, err := Verify(secret, c.h, []byte(c.body)); !errors.Is(err, c.want) {
			t.Errorf("%s: %v, want %v", name, err, c.want)
		}
	}
}

func TestReceiver(t *testing.T) {
	secret, _ := signing.GenerateSecret()
	var handled []string
	var rejected []error
	fail := false
	rc := &Receiver{
		Secret: func(ctx context.Context, session string) (string, error) {
			if session != "ses_1" {
				return "", ErrUnknownSession
			}
			return secret, nil
		},
		Handle: func(ctx context.Context, session string, ev Event) error {
			if fail {
				return errors.New("store down")
			}
			handled = append(handled, session+" "+ev.WebhookID)
			return nil
		},
		Rejected: func(session string, err error) { rejected = append(rejected, err) },
	}
	srv := httptest.NewServer(rc.Handler("/hooks/settle"))
	defer srv.Close()
	post := func(session string, h http.Header) int {
		req, _ := http.NewRequest("POST", srv.URL+"/hooks/settle/"+session, strings.NewReader(eventBody))
		for k, v := range h {
			req.Header[k] = v
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		return res.StatusCode
	}
	good := signed(t, secret, "msg_1", time.Now(), eventBody)
	if s := post("ses_1", good); s != http.StatusNoContent {
		t.Fatalf("good: %d", s)
	}
	if s := post("ses_2", good); s != http.StatusGone {
		t.Fatalf("unknown session: %d", s)
	}
	forged, _ := signing.GenerateSecret()
	if s := post("ses_1", signed(t, forged, "msg_2", time.Now(), eventBody)); s != http.StatusUnauthorized {
		t.Fatalf("forged: %d", s)
	}
	fail = true
	if s := post("ses_1", good); s != http.StatusInternalServerError {
		t.Fatalf("failing handler: %d", s)
	}
	if len(handled) != 1 || handled[0] != "ses_1 msg_1" || len(rejected) != 1 || !errors.Is(rejected[0], verify.ErrNoMatch) {
		t.Fatalf("handled %v, rejected %v", handled, rejected)
	}
}
