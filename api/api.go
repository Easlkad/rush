// Package api is rush's public HTTP API, and the receiver of settle's
// webhooks. Buyers authenticate with the bearer token POST /v1/buyers
// gives them, and each is held to a request rate. A buyer joins a sale's
// waiting room and, let in, makes orders with the entry it gives, in the
// Rush-Entry header; making an order also takes an Idempotency-Key.
package api

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Easlkad/rush/fault"
	"github.com/Easlkad/rush/inventory"
	"github.com/Easlkad/rush/load"
	"github.com/Easlkad/rush/order"
	"github.com/Easlkad/rush/queue"
	"github.com/Easlkad/throttle"
	"github.com/Easlkad/throttle/throttlehttp"
)

// HooksPath is where settle delivers its webhooks, followed by the
// session's ID.
const HooksPath = "/hooks/settle"

// EntryHeader carries the entry the waiting room gave.
const EntryHeader = "Rush-Entry"

type Options struct {
	// AdminToken, if set, lets its bearer open sales.
	AdminToken string
	// PerBuyer, if set, limits each buyer's requests; it is kept in the
	// process.
	PerBuyer *throttle.TokenBucket
	// Faults, if set, lets buyers kill the ledger's leader.
	Faults *fault.Ledger
	// Webhooks, if set, lets buyers break the receiver of settle's webhooks
	// for a while.
	Webhooks *fault.Webhooks
	// Load, if set, tells how the virtual buyers are doing.
	Load *load.Client
	// ReconcileCooldown is how long after one reconciliation a buyer may
	// ask for the next.
	ReconcileCooldown time.Duration
	// BuyerLimit, if set, limits making buyers per client, keyed by
	// ClientKey (the peer's address if nil). Requests bearing LoadToken,
	// the virtual buyers', are not held to it.
	BuyerLimit throttle.Limiter
	ClientKey  throttlehttp.KeyFunc
	LoadToken  string
}

type server struct {
	Options
	svc     *order.Service
	room    *queue.Room
	limiter throttle.Limiter
	logger  *slog.Logger

	mu             sync.Mutex
	reconcileReady time.Time
}

// New returns rush's handler.
func New(svc *order.Service, room *queue.Room, logger *slog.Logger, o Options) http.Handler {
	s := &server{Options: o, svc: svc, room: room, logger: logger}
	if o.PerBuyer != nil {
		s.limiter = throttle.NewMemory(*o.PerBuyer)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("ok\n")) })
	mux.HandleFunc("POST /v1/buyers", s.newBuyer)
	mux.HandleFunc("POST /v1/sales", s.openSale)
	mux.HandleFunc("GET /v1/sales/current", s.currentSale)
	mux.HandleFunc("GET /v1/sales/{id}", s.sale)
	mux.HandleFunc("POST /v1/sales/{id}/close", s.closeSale)
	mux.HandleFunc("GET /v1/sales/{id}/reconciliation", s.reconciliation)
	mux.HandleFunc("POST /v1/sales/{id}/reconciliation", s.auth(s.reconcile))
	mux.HandleFunc("GET /v1/sales/{id}/webhooks", s.webhooks)
	mux.HandleFunc("GET /v1/sales/{id}/buyers", s.virtualBuyers)
	mux.HandleFunc("GET /v1/ledger", s.ledger)
	mux.HandleFunc("POST /v1/faults/ledger-leader", s.auth(s.killLeader))
	mux.HandleFunc("POST /v1/faults/webhooks", s.auth(s.breakWebhooks))
	mux.HandleFunc("POST /v1/sales/{id}/queue", s.auth(s.join))
	mux.HandleFunc("GET /v1/sales/{id}/queue", s.auth(s.where))
	mux.HandleFunc("POST /v1/orders", s.auth(s.createOrder))
	mux.HandleFunc("GET /v1/orders", s.auth(s.orders))
	mux.HandleFunc("GET /v1/orders/{id}", s.auth(s.order))
	mux.HandleFunc("GET /v1/orders/{id}/payment", s.auth(s.payment))
	mux.HandleFunc("POST /v1/orders/{id}/pay", s.auth(s.pay))
	mux.HandleFunc("POST /v1/orders/{id}/cancel", s.auth(s.cancel))
	mux.HandleFunc("POST /v1/orders/{id}/refund", s.auth(s.refund))
	mux.HandleFunc("POST /v1/tickets/admit", s.admit)
	mux.Handle("POST "+HooksPath+"/{session}", s.receiver(svc.Receiver().Handler(HooksPath)))
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		writeError(w, http.StatusNotFound, "not_found", "no such route", nil)
	})
	return mux
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, code, message string, extra map[string]any) {
	e := map[string]any{"code": code, "message": message}
	for k, v := range extra {
		e[k] = v
	}
	writeJSON(w, status, map[string]any{"error": e})
}

// fail answers an error of the service.
func (s *server) fail(w http.ResponseWriter, r *http.Request, err error) {
	var (
		invalid *order.InvalidError
		limit   *order.LimitError
		state   *order.StateError
		used    *order.UsedError
		taken   *order.TakenError
	)
	switch {
	case errors.As(err, &invalid):
		writeError(w, http.StatusBadRequest, "invalid_request", err.Error(), nil)
	case errors.Is(err, order.ErrUnauthorized):
		writeError(w, http.StatusUnauthorized, "unauthorized", err.Error(), nil)
	case errors.Is(err, order.ErrNotFound):
		writeError(w, http.StatusNotFound, "not_found", err.Error(), nil)
	case errors.Is(err, order.ErrKeyReused):
		writeError(w, http.StatusUnprocessableEntity, "idempotency_key_reused", err.Error(), nil)
	case errors.Is(err, order.ErrSaleNotOpen):
		writeError(w, http.StatusConflict, "sale_not_open", err.Error(), nil)
	case errors.As(err, &taken):
		writeError(w, http.StatusConflict, order.ReasonSeatTaken, "the order did not get its seats", map[string]any{"seat": taken.Seat})
	case errors.As(err, &limit):
		writeError(w, http.StatusConflict, "seat_limit", err.Error(), map[string]any{"limit": limit.Max, "have": limit.Have})
	case errors.As(err, &state):
		writeError(w, http.StatusConflict, "invalid_state", err.Error(), nil)
	case errors.Is(err, order.ErrExpired):
		writeError(w, http.StatusConflict, "reservation_expired", err.Error(), nil)
	case errors.Is(err, order.ErrTicketUsed):
		writeError(w, http.StatusConflict, "ticket_used", err.Error(), nil)
	case errors.Is(err, order.ErrForged):
		writeError(w, http.StatusNotFound, "not_a_ticket", err.Error(), nil)
	case errors.Is(err, order.ErrRevoked):
		writeError(w, http.StatusConflict, "ticket_revoked", err.Error(), nil)
	case errors.As(err, &used):
		writeError(w, http.StatusConflict, "ticket_already_used", err.Error(), map[string]any{"used_at": used.At})
	case errors.Is(err, order.ErrNoEntry):
		writeError(w, http.StatusForbidden, "entry_required", err.Error(), nil)
	case errors.Is(err, order.ErrEntryExpired):
		writeError(w, http.StatusForbidden, "entry_expired", err.Error(), nil)
	case errors.Is(err, queue.ErrNotInLine):
		writeError(w, http.StatusNotFound, "not_in_line", err.Error(), nil)
	case errors.Is(err, context.DeadlineExceeded):
		writeError(w, http.StatusServiceUnavailable, "unavailable", "rush did not finish in time; try again", nil)
	default:
		s.logger.Error("request failed", "method", r.Method, "path", r.URL.Path, "err", err)
		writeError(w, http.StatusInternalServerError, "internal", "something went wrong", nil)
	}
}

// decode reads a JSON body of a known shape.
func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", "the body is not the JSON wanted: "+err.Error(), nil)
		return false
	}
	return true
}

func bearer(r *http.Request) string {
	token, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	return token
}

type buyerKey struct{}

func (s *server) auth(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		b, err := s.svc.Authenticate(r.Context(), bearer(r))
		if err != nil {
			s.fail(w, r, err)
			return
		}
		if s.limiter != nil {
			// Memory does not fail.
			res, _ := s.limiter.Allow(r.Context(), b.ID)
			if !res.Allowed {
				w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(res.RetryAfter.Seconds()))))
				writeError(w, http.StatusTooManyRequests, "rate_limited", "too many requests from this buyer; slow down", nil)
				return
			}
		}
		h(w, r.WithContext(context.WithValue(r.Context(), buyerKey{}, b)))
	}
}

func buyer(r *http.Request) order.Buyer { return r.Context().Value(buyerKey{}).(order.Buyer) }

func (s *server) newBuyer(w http.ResponseWriter, r *http.Request) {
	if s.BuyerLimit != nil && (s.LoadToken == "" || subtle.ConstantTimeCompare([]byte(bearer(r)), []byte(s.LoadToken)) != 1) {
		key := s.ClientKey
		if key == nil {
			key = throttlehttp.RemoteIP
		}
		res, err := s.BuyerLimit.Allow(r.Context(), key(r))
		if err != nil {
			s.fail(w, r, err)
			return
		}
		if !res.Allowed {
			w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(res.RetryAfter.Seconds()))))
			writeError(w, http.StatusTooManyRequests, "rate_limited", "too many buyers made from here; try again later", nil)
			return
		}
	}
	b, token, err := s.svc.NewBuyer(r.Context())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"id": b.ID, "token": token, "expires_at": b.ExpiresAt})
}

// openSale opens a sale: as asked, with the admin token; otherwise a
// buyer starts the visitors' sale, one at a time.
func (s *server) openSale(w http.ResponseWriter, r *http.Request) {
	if s.AdminToken == "" || bearer(r) != s.AdminToken {
		s.auth(s.startSale)(w, r)
		return
	}
	var in struct {
		Title  string `json:"title"`
		Venue  string `json:"venue"`
		Rows   int    `json:"rows"`
		PerRow int    `json:"per_row"`
		Price  int64  `json:"price"`
	}
	if !decode(w, r, &in) {
		return
	}
	sale, err := s.svc.OpenSale(r.Context(), order.NewSale{Title: in.Title, Venue: in.Venue, Rows: in.Rows, PerRow: in.PerRow, Price: in.Price})
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, sale)
}

func (s *server) startSale(w http.ResponseWriter, r *http.Request) {
	sale, err := s.svc.StartSale(r.Context())
	var (
		busy *order.BusyError
		cool *order.CooldownError
	)
	switch {
	case errors.As(err, &busy):
		writeError(w, http.StatusConflict, "sale_under_way", err.Error(), map[string]any{"sale": busy.Sale.ID})
	case errors.As(err, &cool):
		retryAfter(w, time.Until(cool.ReadyAt))
		writeError(w, http.StatusTooManyRequests, "sale_cooldown", err.Error(), map[string]any{"ready_at": cool.ReadyAt})
	case err != nil:
		s.fail(w, r, err)
	default:
		writeJSON(w, http.StatusCreated, sale)
	}
}

func retryAfter(w http.ResponseWriter, d time.Duration) {
	w.Header().Set("Retry-After", strconv.Itoa(max(1, int(math.Ceil(d.Seconds())))))
}

// saleView is a sale with its seats as the inventory counts them; a
// closed sale's, as its tickets have them.
type saleView struct {
	order.Sale
	Capacity int                            `json:"capacity"`
	Free     int                            `json:"free"`
	Held     int                            `json:"held"`
	Sold     int                            `json:"sold"`
	SeatMap  map[string]inventory.SeatState `json:"seat_map"`
}

func (s *server) viewSale(ctx context.Context, sale order.Sale) (saleView, error) {
	v := saleView{Sale: sale, Capacity: len(sale.Seats)}
	switch sale.Status {
	case order.SaleOpen, order.SaleClosing:
		t, err := s.svc.Seats(ctx, sale.ID)
		if err != nil {
			return v, err
		}
		if !t.Closing {
			v.Capacity, v.Free, v.Held, v.Sold, v.SeatMap = t.Capacity, t.Free, t.Held, t.Sold, t.Seats
			return v, nil
		}
		fallthrough
	case order.SaleClosed:
		sold, err := s.svc.SoldSeats(ctx, sale.ID)
		if err != nil {
			return v, err
		}
		v.SeatMap = map[string]inventory.SeatState{}
		for _, seat := range sale.Seats {
			v.SeatMap[seat] = inventory.Free
		}
		for _, seat := range sold {
			v.SeatMap[seat] = inventory.Sold
		}
		v.Sold, v.Free = len(sold), v.Capacity-len(sold)
	}
	return v, nil
}

func (s *server) sale(w http.ResponseWriter, r *http.Request) {
	sale, err := s.svc.Sale(r.Context(), r.PathValue("id"))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	v, err := s.viewSale(r.Context(), sale)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, v)
}

// placeView is a place in a sale's line, with the sale's seats as they
// were counted lately, if the ledger answered: a buyer who sees none free
// nor held may stop waiting.
type placeView struct {
	queue.Place
	PollAfterMS int64 `json:"poll_after_ms,omitempty"`
	Free        *int  `json:"free,omitempty"`
	Held        *int  `json:"held,omitempty"`
}

func (s *server) place(w http.ResponseWriter, r *http.Request, status int, p queue.Place, err error) {
	if err != nil {
		s.fail(w, r, err)
		return
	}
	v := placeView{Place: p, PollAfterMS: p.PollAfter.Milliseconds()}
	// The line does not wait long for the ledger.
	ctx, cancel := context.WithTimeout(r.Context(), time.Second)
	defer cancel()
	if t, err := s.svc.Seats(ctx, p.Sale); err == nil {
		v.Free, v.Held = &t.Free, &t.Held
	} else {
		s.logger.Debug("counting seats for the waiting room", "sale", p.Sale, "err", err)
	}
	writeJSON(w, status, v)
}

func (s *server) join(w http.ResponseWriter, r *http.Request) {
	p, created, err := s.room.Join(r.Context(), buyer(r), r.PathValue("id"))
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	s.place(w, r, status, p, err)
}

func (s *server) where(w http.ResponseWriter, r *http.Request) {
	p, err := s.room.Where(r.Context(), buyer(r), r.PathValue("id"))
	s.place(w, r, http.StatusOK, p, err)
}

// orderView is an order with its timeline and its tickets.
type orderView struct {
	order.Order
	Timeline []order.Event  `json:"timeline"`
	Tickets  []order.Ticket `json:"tickets"`
}

func (s *server) view(ctx context.Context, o order.Order) (orderView, error) {
	v := orderView{Order: o}
	var err error
	if v.Timeline, err = s.svc.Timeline(ctx, o.ID); err != nil {
		return v, err
	}
	v.Tickets, err = s.svc.Tickets(ctx, o.ID)
	return v, err
}

func (s *server) answer(w http.ResponseWriter, r *http.Request, status int, o order.Order, err error) {
	if err != nil {
		s.fail(w, r, err)
		return
	}
	v, err := s.view(r.Context(), o)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, status, v)
}

func (s *server) createOrder(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Sale  string   `json:"sale"`
		Seats []string `json:"seats"`
	}
	if !decode(w, r, &in) {
		return
	}
	o, created, err := s.svc.CreateOrder(r.Context(), buyer(r), r.Header.Get("Idempotency-Key"),
		order.NewOrder{Sale: in.Sale, Seats: in.Seats, Entry: r.Header.Get(EntryHeader)})
	if err != nil {
		s.fail(w, r, err)
		return
	}
	switch {
	case o.Status == order.Rejected:
		code, seat, _ := strings.Cut(o.Reason, ":")
		v, err := s.view(r.Context(), o)
		if err != nil {
			s.fail(w, r, err)
			return
		}
		extra := map[string]any{"order": v}
		if seat != "" {
			extra["seat"] = seat
		}
		writeError(w, http.StatusConflict, code, "the order did not get its seats", extra)
	case o.Status == order.Holding:
		// The inventory did not answer: the same request again finds out.
		s.answer(w, r, http.StatusAccepted, o, nil)
	case created:
		s.answer(w, r, http.StatusCreated, o, nil)
	default:
		s.answer(w, r, http.StatusOK, o, nil)
	}
}

func (s *server) orders(w http.ResponseWriter, r *http.Request) {
	os, err := s.svc.Orders(r.Context(), buyer(r))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": os})
}

func (s *server) order(w http.ResponseWriter, r *http.Request) {
	o, err := s.svc.Order(r.Context(), buyer(r), r.PathValue("id"))
	s.answer(w, r, http.StatusOK, o, err)
}

func (s *server) pay(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Scenario string `json:"scenario"`
	}
	if r.ContentLength != 0 && !decode(w, r, &in) {
		return
	}
	o, err := s.svc.Pay(r.Context(), buyer(r), r.PathValue("id"), in.Scenario)
	s.answer(w, r, http.StatusAccepted, o, err)
}

func (s *server) cancel(w http.ResponseWriter, r *http.Request) {
	o, err := s.svc.Cancel(r.Context(), buyer(r), r.PathValue("id"))
	s.answer(w, r, http.StatusOK, o, err)
}

func (s *server) refund(w http.ResponseWriter, r *http.Request) {
	o, err := s.svc.Refund(r.Context(), buyer(r), r.PathValue("id"))
	s.answer(w, r, http.StatusAccepted, o, err)
}

func (s *server) admit(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Code string `json:"code"`
	}
	if !decode(w, r, &in) {
		return
	}
	t, err := s.svc.Admit(r.Context(), in.Code)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"admitted": true, "ticket": t, "at": time.Now().UTC()})
}
