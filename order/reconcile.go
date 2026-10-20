package order

// Reconciliation holds a sale's three records against one another: the
// orders and tickets in Postgres, the seats in the ledger and the payments
// in settle. What it finds that is safe to fix, it fixes:
//
//	leaked_hold          an order that is over still holds seats: released
//	hold_without_order   seats held for no order rush has: released
//	ticket_missing       a confirmed order lacks a ticket: issued
//	ticket_not_bought    a valid ticket of an order that did not buy its
//	                     seats, or was refunded: revoked
//	seats_not_returned   a refunded order's seats are still sold: put back
//	payment_unrecorded   settle has a payment its order never recorded (a
//	                     saga that gave up): recorded, then judged
//	payment_kept         an order that did not buy its seats has a payment
//	                     that was taken: refunded
//	extra_payment        a payment taken for no order, or a second one
//	                     for an order: refunded
//
// The rest it reports, for a person: confirmed_not_sold, confirmed_unpaid,
// refund_not_made, sold_without_payment, sold_without_order,
// seat_sold_twice, ledger_broken, saga_failed and stuck_order.
//
// An order is judged SettledFor after it last changed, and a payment once
// settle has its outcome, so that a saga in the middle of a step is not
// taken for a fault; the last reconciliation, as the sale closes, judges
// everything.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Easlkad/rush/inventory"
	"github.com/Easlkad/rush/settleclient"
	"github.com/jackc/pgx/v5"
)

// Finding is something the records disagree on.
type Finding struct {
	Kind    string `json:"kind"`
	Order   string `json:"order,omitempty"`
	Payment string `json:"payment,omitempty"`
	Seat    string `json:"seat,omitempty"`
	Detail  string `json:"detail"`
	// Fixed says what was done about it, if anything.
	Fixed string `json:"fixed,omitempty"`
}

// Report is what a reconciliation found.
type Report struct {
	Sale   string    `json:"sale"`
	At     time.Time `json:"at"`
	TookMS int64     `json:"took_ms"`
	// Final: the sale was closing, and everything was judged.
	Final bool `json:"final,omitempty"`

	Orders int `json:"orders"`
	// Judged orders; the rest were under way.
	Judged   int `json:"judged"`
	UnderWay int `json:"under_way"`
	// Seats as the ledger has them.
	Capacity int `json:"capacity"`
	Free     int `json:"free"`
	Held     int `json:"held"`
	Sold     int `json:"sold"`
	// Valid tickets, and the seats of confirmed orders.
	Tickets   int `json:"tickets"`
	Confirmed int `json:"confirmed_seats"`
	// Confirmed orders: each keeps exactly one payment.
	ConfirmedOrders int `json:"confirmed_orders"`
	// Payments in settle: taken and kept, failed, refunded, under way.
	Payments      int   `json:"payments"`
	Kept          int   `json:"payments_kept"`
	KeptAmount    int64 `json:"payments_kept_amount"`
	PaidFailed    int   `json:"payments_failed"`
	PaidRefunded  int   `json:"payments_refunded"`
	PaidUnderWay  int   `json:"payments_under_way"`
	Oversold      int   `json:"oversold"`
	DoubleCharged int   `json:"double_charged"`
	LeakedHolds   int   `json:"leaked_holds"`

	Findings []Finding `json:"findings"`
	Clean    bool      `json:"clean"`
}

// Fixed counts the findings that were fixed.
func (r Report) Fixed() int {
	n := 0
	for _, f := range r.Findings {
		if f.Fixed != "" {
			n++
		}
	}
	return n
}

// reconciling runs one reconciliation at a time in the process.
var reconciling sync.Mutex

// Reconcile reconciles an open or closing sale, fixing what is safe to
// fix if fix is set, and keeps the report. A closed sale's is the one made
// as it closed.
func (s *Service) Reconcile(ctx context.Context, id string, fix bool) (Report, error) {
	sale, err := loadSale(ctx, s.pool, id)
	switch {
	case err != nil:
		return Report{}, err
	case sale.Status == SaleClosed && sale.Summary != nil:
		return *sale.Summary, nil
	case sale.Status != SaleOpen && sale.Status != SaleClosing:
		return Report{}, ErrSaleNotOpen
	}
	return s.reconcile(ctx, sale, fix, false)
}

// LatestReport returns the latest reconciliation of a sale, if any.
func (s *Service) LatestReport(ctx context.Context, sale string) (*Report, error) {
	var r Report
	err := s.pool.QueryRow(ctx, `SELECT report FROM reconciliations WHERE sale_id = $1 ORDER BY id DESC LIMIT 1`, sale).Scan(&r)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return &r, err
}

// reconcileOpen reconciles every open sale.
func (s *Service) reconcileOpen(ctx context.Context) error {
	rows, err := s.pool.Query(ctx, `SELECT id FROM sales WHERE status = $1`, SaleOpen)
	if err != nil {
		return err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	var errs []error
	for _, id := range ids {
		_, err := s.Reconcile(ctx, id, true)
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// orderOf reads the order a payment is for from its description.
func orderOf(p settleclient.Payment) string {
	if p.Description == nil {
		return ""
	}
	_, rest, ok := strings.Cut(*p.Description, " order ")
	if !ok {
		return ""
	}
	id, _, _ := strings.Cut(rest, ":")
	return id
}

func kept(p settleclient.Payment) bool {
	return p.Status == settleclient.Succeeded && p.RefundRequestedAt == nil
}

func (s *Service) reconcile(ctx context.Context, sale Sale, fix, final bool) (Report, error) {
	reconciling.Lock()
	defer reconciling.Unlock()
	start := s.now()
	r := Report{Sale: sale.ID, At: start.UTC(), Final: final, Capacity: len(sale.Seats), Findings: []Finding{}}
	find := func(f Finding) { r.Findings = append(r.Findings, f) }

	rows, err := s.pool.Query(ctx, `SELECT `+orderColumns+` FROM orders WHERE sale_id = $1 ORDER BY created_at`, sale.ID)
	if err != nil {
		return Report{}, err
	}
	orders, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Order, error) { return scanOrder(row) })
	if err != nil {
		return Report{}, err
	}
	byID := map[string]*Order{}
	for i := range orders {
		byID[orders[i].ID] = &orders[i]
	}
	tickets := map[string][]string{} // valid tickets' seats by order
	trows, err := s.pool.Query(ctx, `SELECT order_id, seat FROM tickets WHERE sale_id = $1 AND revoked_at IS NULL`, sale.ID)
	if err != nil {
		return Report{}, err
	}
	for trows.Next() {
		var order, seat string
		if err = trows.Scan(&order, &seat); err != nil {
			trows.Close()
			return Report{}, err
		}
		tickets[order] = append(tickets[order], seat)
		r.Tickets++
	}
	if err = trows.Err(); err != nil {
		return Report{}, err
	}

	lctx, cancel := context.WithTimeout(ctx, s.LedgerTimeout)
	defer cancel()
	transfers, err := s.inv.Transfers(lctx, sale.ID)
	if err != nil {
		return Report{}, err
	}
	book, err := inventory.BookOf(sale.ID, transfers)
	ledgerOK := err == nil
	if !ledgerOK {
		find(Finding{Kind: "ledger_broken", Detail: err.Error()})
		book = inventory.Book{Orders: map[string]inventory.OrderHold{}, Seats: map[string]inventory.SeatState{}}
	}
	r.Free, r.Held, r.Sold = book.Count(r.Capacity)
	if final && ledgerOK {
		// Nothing writes to a closing sale: its accounts must agree.
		if t, err := s.inv.Tally(lctx, sale.ID); err != nil {
			find(Finding{Kind: "ledger_broken", Detail: err.Error()})
		} else if !t.Closing {
			for seat, st := range t.Seats {
				want, ok := book.Seats[seat]
				if !ok {
					want = inventory.Free
				}
				if st != want {
					find(Finding{Kind: "ledger_broken", Seat: seat, Detail: fmt.Sprintf("the seat's account says %s, its transfers %s", st, want)})
				}
			}
		}
	}

	sctx, cancel := context.WithTimeout(ctx, s.SettleTimeout)
	defer cancel()
	payments, err := s.settle.AllPayments(sctx, sale.SettleSession)
	if err != nil {
		return Report{}, err
	}
	payment := map[string]settleclient.Payment{}
	keptBy := map[string]int{}
	for _, p := range payments {
		payment[p.ID] = p
		r.Payments++
		switch {
		case kept(p):
			r.Kept++
			r.KeptAmount += p.Amount
			keptBy[orderOf(p)]++
		case p.Status == settleclient.Failed:
			r.PaidFailed++
		case p.Status == settleclient.Refunded:
			r.PaidRefunded++
		default:
			r.PaidUnderWay++
		}
	}
	for _, n := range keptBy {
		if n > 1 {
			r.DoubleCharged++
		}
	}

	// Payments no order has.
	recorded := map[string]bool{}
	for _, o := range orders {
		if o.PaymentID != "" {
			recorded[o.PaymentID] = true
		}
	}
	for _, p := range payments {
		if recorded[p.ID] || p.Status == settleclient.Processing || p.Status == settleclient.RequiresConfirmation {
			continue
		}
		o := byID[orderOf(p)]
		if o != nil && o.PaymentID == "" {
			f := Finding{Kind: "payment_unrecorded", Order: o.ID, Payment: p.ID, Detail: "settle has a payment the order never recorded"}
			if fix {
				if err := s.recordPayment(ctx, o.ID, p.ID); err != nil {
					return Report{}, err
				}
				o.PaymentID, f.Fixed = p.ID, "recorded"
			}
			find(f)
			continue
		}
		if !kept(p) {
			continue // failed or given back: no harm done
		}
		f := Finding{Kind: "extra_payment", Payment: p.ID, Detail: "a payment for no order rush has"}
		if o != nil {
			f.Order, f.Detail = o.ID, "a second payment for the order, besides "+o.PaymentID
		}
		if fix {
			if f.Fixed, err = s.refundExtra(ctx, sale, p.ID); err != nil {
				return Report{}, err
			}
		}
		find(f)
	}

	// Orders.
	settled := start.Add(-s.SettledFor)
	owner := map[string]string{}
	for i := range orders {
		o := &orders[i]
		p, paid := payment[o.PaymentID]
		if slices.Contains(underWay, o.Status) || paid && !p.Settled() || !final && o.UpdatedAt.After(settled) {
			r.UnderWay++
			if slices.Contains(underWay, o.Status) && start.Sub(o.Deadline) > s.closeWait() {
				find(Finding{Kind: "stuck_order", Order: o.ID, Detail: "still " + o.Status + " long past its deadline"})
			}
			continue
		}
		r.Judged++
		h, inBook := book.Orders[o.ID]
		if paid && orderOf(p) != o.ID {
			find(Finding{Kind: "extra_payment", Order: o.ID, Payment: p.ID, Detail: "the order has another order's payment"})
		}
		switch o.Status {
		case Confirmed:
			r.Confirmed += len(o.Seats)
			r.ConfirmedOrders++
			for _, seat := range o.Seats {
				if other, ok := owner[seat]; ok {
					r.Oversold++
					find(Finding{Kind: "seat_sold_twice", Order: o.ID, Seat: seat, Detail: "confirmed for " + other + " too"})
				}
				owner[seat] = o.ID
			}
			if ledgerOK && (!inBook || h.State != inventory.OrderSold) {
				find(Finding{Kind: "confirmed_not_sold", Order: o.ID, Detail: fmt.Sprintf("the ledger has the order's seats %s", h.State)})
			}
			if !paid || !kept(p) {
				find(Finding{Kind: "confirmed_unpaid", Order: o.ID, Payment: o.PaymentID, Detail: "the order's payment is " + p.Status})
			}
			if missing := missingTickets(o, tickets[o.ID]); len(missing) > 0 {
				f := Finding{Kind: "ticket_missing", Order: o.ID, Seat: strings.Join(missing, " "), Detail: "a confirmed order without its tickets"}
				if fix {
					if f.Fixed, err = s.issueMissing(ctx, *o); err != nil {
						return Report{}, err
					}
				}
				find(f)
			}
			continue
		case Refunded:
			if !paid || p.Status != settleclient.Refunded {
				find(Finding{Kind: "refund_not_made", Order: o.ID, Payment: o.PaymentID, Detail: "the order is refunded, its payment " + p.Status})
			}
			if inBook && h.State == inventory.OrderSold && ledgerOK {
				f := Finding{Kind: "seats_not_returned", Order: o.ID, Detail: "a refunded order's seats are still sold"}
				if fix {
					if f.Fixed, err = s.returnFound(ctx, sale.ID, *o, h); err != nil {
						return Report{}, err
					}
				}
				find(f)
			}
		default:
			if inBook && h.State == inventory.OrderSold {
				find(Finding{Kind: "sold_without_payment", Order: o.ID, Detail: "the ledger sold the seats of an order that is " + o.Status})
			}
			if paid && kept(p) {
				f := Finding{Kind: "payment_kept", Order: o.ID, Payment: p.ID, Detail: "the payment of an order that is " + o.Status + " was taken"}
				if fix {
					if f.Fixed, err = s.refundKept(ctx, *o); err != nil {
						return Report{}, err
					}
				}
				find(f)
			}
		}
		// Neither confirmed nor holding seats any more.
		if inBook && h.State == inventory.OrderHeld {
			r.LeakedHolds++
			f := Finding{Kind: "leaked_hold", Order: o.ID, Detail: "an order that is " + o.Status + " still holds its seats"}
			if fix {
				if f.Fixed, err = s.releaseFound(ctx, sale.ID, h); err != nil {
					return Report{}, err
				}
			}
			find(f)
		}
		if seats := tickets[o.ID]; len(seats) > 0 {
			f := Finding{Kind: "ticket_not_bought", Order: o.ID, Seat: strings.Join(seats, " "), Detail: "valid tickets of an order that is " + o.Status}
			if fix {
				if _, err := s.pool.Exec(ctx, `UPDATE tickets SET revoked_at = now() WHERE order_id = $1 AND revoked_at IS NULL`, o.ID); err != nil {
					return Report{}, err
				}
				if err := s.noteNow(ctx, o.ID, o.Status, "reconciliation revoked its tickets"); err != nil {
					return Report{}, err
				}
				f.Fixed = "revoked"
			}
			find(f)
		}
	}

	// Seats held or sold for orders rush does not have.
	for id, h := range book.Orders {
		if byID[id] != nil {
			continue
		}
		switch h.State {
		case inventory.OrderSold:
			find(Finding{Kind: "sold_without_order", Order: id, Seat: strings.Join(h.Seats, " "), Detail: "the ledger sold seats for no order rush has"})
		case inventory.OrderHeld:
			if !final && start.Before(h.Deadline.Add(s.SettledFor)) {
				continue // an order still being made
			}
			r.LeakedHolds++
			f := Finding{Kind: "hold_without_order", Order: id, Seat: strings.Join(h.Seats, " "), Detail: "seats held for no order rush has"}
			if fix {
				if f.Fixed, err = s.releaseFound(ctx, sale.ID, h); err != nil {
					return Report{}, err
				}
			}
			find(f)
		}
	}

	var failed []string
	frows, err := s.pool.Query(ctx, `SELECT w.name FROM conveyor_workflows w JOIN orders o ON w.name IN ('pay ' || o.id, 'refund ' || o.id)
		WHERE o.sale_id = $1 AND w.state = 'compensation_failed'`, sale.ID)
	if err == nil {
		failed, err = pgx.CollectRows(frows, pgx.RowTo[string])
	}
	if err != nil {
		return Report{}, err
	}
	for _, name := range failed {
		_, id, _ := strings.Cut(name, " ")
		find(Finding{Kind: "saga_failed", Order: id, Detail: "the saga " + name + " failed to undo itself"})
	}

	r.Orders = len(orders)
	r.Clean = len(r.Findings) == 0
	r.TookMS = s.now().Sub(start).Milliseconds()
	err = s.tx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO reconciliations (sale_id, at, clean, report) VALUES ($1, $2, $3, $4)`,
			sale.ID, r.At, r.Clean, r); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `DELETE FROM reconciliations WHERE sale_id = $1 AND id NOT IN
			(SELECT id FROM reconciliations WHERE sale_id = $1 ORDER BY id DESC LIMIT 20)`, sale.ID)
		return err
	})
	return r, err
}

func missingTickets(o *Order, have []string) []string {
	var missing []string
	for _, seat := range o.Seats {
		if !slices.Contains(have, seat) {
			missing = append(missing, seat)
		}
	}
	return missing
}

// recordPayment gives an order the payment settle made for it.
func (s *Service) recordPayment(ctx context.Context, order, payment string) error {
	return s.tx(ctx, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE orders SET payment_id = $2 WHERE id = $1 AND payment_id IS NULL`, order, payment)
		if err != nil || tag.RowsAffected() == 0 {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO order_events (order_id, status, detail)
			SELECT id, status, $2 FROM orders WHERE id = $1`, order, "reconciliation found payment "+payment+" in settle")
		return err
	})
}

// The fixes return what they did: nothing, if what they were to fix
// changed meanwhile, for the next reconciliation to judge again.

// refundExtra refunds a payment no order keeps.
func (s *Service) refundExtra(ctx context.Context, sale Sale, payment string) (string, error) {
	sctx, cancel := context.WithTimeout(ctx, s.SettleTimeout)
	defer cancel()
	_, err := s.settle.Refund(sctx, sale.SettleSession, payment, "rush-refund-extra-"+payment)
	var refused *settleclient.Error
	if errors.As(err, &refused) && refused.Code == "already_refunded" {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return "refund requested", nil
}

// refundKept refunds the payment of an order that did not buy its seats,
// as a late payment is.
func (s *Service) refundKept(ctx context.Context, o Order) (string, error) {
	done := ""
	err := s.tx(ctx, func(tx pgx.Tx) error {
		_, moved, err := transition(ctx, tx, o.ID, []string{Failed, Expired, Cancelled, Rejected}, Refunding, ReasonLatePayment)
		if err != nil || !moved {
			return err
		}
		if err = note(ctx, tx, o.ID, Refunding, "reconciliation found its payment taken"); err != nil {
			return err
		}
		opts := s.options()
		opts.UniqueKey = "refund late " + o.ID
		_, err = s.conveyor.EnqueueTx(ctx, tx, lateRefund{ref{o.ID}}, opts)
		done = "refund started"
		return err
	})
	return done, err
}

// issueMissing issues a confirmed order's missing tickets, unless another
// order has a valid ticket for the seat.
func (s *Service) issueMissing(ctx context.Context, o Order) (string, error) {
	done := ""
	err := s.tx(ctx, func(tx pgx.Tx) error {
		var issued int64
		for _, seat := range o.Seats {
			tag, err := tx.Exec(ctx, `INSERT INTO tickets (id, order_id, sale_id, seat) VALUES ($1, $2, $3, $4)
				ON CONFLICT DO NOTHING`, o.ID+"."+seat, o.ID, o.Sale, seat)
			if err != nil {
				return err
			}
			issued += tag.RowsAffected()
		}
		if issued == 0 {
			return nil
		}
		done = "issued"
		return note(ctx, tx, o.ID, o.Status, "reconciliation issued its missing tickets")
	})
	return done, err
}

// releaseFound releases a hold reconciliation found left over.
func (s *Service) releaseFound(ctx context.Context, sale string, h inventory.OrderHold) (string, error) {
	hold, err := h.Hold(sale)
	if err != nil {
		return "", err
	}
	lctx, cancel := context.WithTimeout(ctx, s.LedgerTimeout)
	defer cancel()
	switch err = s.inv.Release(lctx, hold); {
	case errors.Is(err, inventory.ErrReleased), errors.Is(err, inventory.ErrNotHeld), errors.Is(err, inventory.ErrSold):
		return "", nil
	case err != nil:
		return "", err
	}
	_, err = s.pool.Exec(ctx, `INSERT INTO order_events (order_id, status, detail)
		SELECT id, status, 'reconciliation released its seats' FROM orders WHERE id = $1`, h.Order)
	return "released", err
}

// returnFound puts a refunded order's seats back on sale.
func (s *Service) returnFound(ctx context.Context, sale string, o Order, h inventory.OrderHold) (string, error) {
	hold, err := h.Hold(sale)
	if err != nil {
		return "", err
	}
	lctx, cancel := context.WithTimeout(ctx, s.LedgerTimeout)
	defer cancel()
	switch err = s.inv.Return(lctx, hold); {
	case errors.Is(err, inventory.ErrNotSold):
		return "", nil
	case err != nil:
		return "", err
	}
	return "returned", s.noteNow(ctx, o.ID, o.Status, "reconciliation put its seats back on sale")
}

// MarshalJSON keeps the findings a list, empty or not.
func (r Report) MarshalJSON() ([]byte, error) {
	type plain Report
	if r.Findings == nil {
		r.Findings = []Finding{}
	}
	return json.Marshal(plain(r))
}
