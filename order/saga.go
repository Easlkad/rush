package order

// A paid order is a conveyor workflow, each step with what undoes it:
//
//	open    the order is paying            ← abort: release the seats; if
//	                                         the payment was taken, refund it
//	charge  make and confirm the payment in settle
//	await   learn its outcome: settle's webhook, or asking settle
//	sell    sell the held seats            (lost to the expiry: abort)
//	issue   issue the tickets; confirmed
//
// A refund is the same shape:
//
//	open    the order is refunding         ← restore: tickets valid again
//	settle  refund the payment and learn the outcome
//	return  put the seats back on sale
//	finish  refunded
//
// conveyor runs each step at least once, so each one is idempotent: settle
// is called with keys derived from the order and always the same request,
// ledger writes are named by the order, and status changes check the
// status they start from. An outcome no retry changes ends the step with
// conveyor.Permanent, and the compensations run.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/Easlkad/conveyor"

	"github.com/Easlkad/rush/inventory"
	"github.com/Easlkad/rush/settleclient"
	"github.com/jackc/pgx/v5"
)

// ref is what every job of an order is given.
type ref struct {
	Order string `json:"order"`
}

func (r ref) order() string { return r.Order }

// Job kinds.
type (
	payOpen       struct{ ref }
	payCharge     struct{ ref }
	payAwait      struct{ ref }
	paySell       struct{ ref }
	payIssue      struct{ ref }
	payAbort      struct{ ref }
	refundOpen    struct{ ref }
	refundSettle  struct{ ref }
	refundReturn  struct{ ref }
	refundFinish  struct{ ref }
	refundRestore struct{ ref }
	expireOrder   struct{ ref }
	saleOpen      struct {
		Sale string `json:"sale"`
	}
	saleClose struct {
		Sale string `json:"sale"`
	}
	salePurge struct {
		Sale string `json:"sale"`
	}
	saleLoad struct {
		Sale string `json:"sale"`
	}
	lateRefund     struct{ ref }
	sweepHolds     struct{}
	watchSales     struct{}
	reconcileSales struct{}
	orderArgs      interface {
		conveyor.Args
		order() string
	}
)

func (payOpen) Kind() string        { return "rush.pay.open" }
func (payCharge) Kind() string      { return "rush.pay.charge" }
func (payAwait) Kind() string       { return "rush.pay.await" }
func (paySell) Kind() string        { return "rush.pay.sell" }
func (payIssue) Kind() string       { return "rush.pay.issue" }
func (payAbort) Kind() string       { return "rush.pay.abort" }
func (refundOpen) Kind() string     { return "rush.refund.open" }
func (refundSettle) Kind() string   { return "rush.refund.settle" }
func (refundReturn) Kind() string   { return "rush.refund.return" }
func (refundFinish) Kind() string   { return "rush.refund.finish" }
func (refundRestore) Kind() string  { return "rush.refund.restore" }
func (expireOrder) Kind() string    { return "rush.order.expire" }
func (saleOpen) Kind() string       { return "rush.sale.open" }
func (sweepHolds) Kind() string     { return "rush.holds.sweep" }
func (saleClose) Kind() string      { return "rush.sale.close" }
func (salePurge) Kind() string      { return "rush.sale.purge" }
func (saleLoad) Kind() string       { return "rush.sale.load" }
func (lateRefund) Kind() string     { return "rush.order.refund_late" }
func (watchSales) Kind() string     { return "rush.sales.watch" }
func (reconcileSales) Kind() string { return "rush.sales.reconcile" }

func (s *Service) startPayment(ctx context.Context, tx pgx.Tx, o Order) error {
	r, opt := ref{o.ID}, s.options()
	_, err := s.conveyor.StartWorkflowTx(ctx, tx, "pay "+o.ID, conveyor.Sequence(
		conveyor.WorkflowStep{Name: "open", Args: payOpen{r}, Compensation: payAbort{r}, Options: opt},
		conveyor.WorkflowStep{Name: "charge", Args: payCharge{r}, Options: opt},
		conveyor.WorkflowStep{Name: "await", Args: payAwait{r}, Options: opt},
		conveyor.WorkflowStep{Name: "sell", Args: paySell{r}, Options: opt},
		conveyor.WorkflowStep{Name: "issue", Args: payIssue{r}, Options: opt},
	))
	return err
}

func (s *Service) startRefund(ctx context.Context, tx pgx.Tx, o Order) error {
	r, opt := ref{o.ID}, s.options()
	_, err := s.conveyor.StartWorkflowTx(ctx, tx, "refund "+o.ID, conveyor.Sequence(
		conveyor.WorkflowStep{Name: "open", Args: refundOpen{r}, Compensation: refundRestore{r}, Options: opt},
		conveyor.WorkflowStep{Name: "settle", Args: refundSettle{r}, Options: opt},
		conveyor.WorkflowStep{Name: "return", Args: refundReturn{r}, Options: opt},
		conveyor.WorkflowStep{Name: "finish", Args: refundFinish{r}, Options: opt},
	))
	return err
}

// SweepEvery is how often holds past their deadline are released, besides
// each order's own expiry: a hold that landed late is caught by this.
const SweepEvery = "@every 30s"

// Register registers every job on workers.
func (s *Service) Register(workers *conveyor.Workers) error {
	return errors.Join(
		register(s, workers, func(ctx context.Context, o Order) error { return nil }, payOpen{}),
		register(s, workers, s.charge, payCharge{}),
		register(s, workers, s.await, payAwait{}),
		register(s, workers, s.sell, paySell{}),
		register(s, workers, s.issue, payIssue{}),
		register(s, workers, s.abort, payAbort{}),
		register(s, workers, func(ctx context.Context, o Order) error { return nil }, refundOpen{}),
		register(s, workers, s.refundPayment, refundSettle{}),
		register(s, workers, s.returnSeats, refundReturn{}),
		register(s, workers, s.finishRefund, refundFinish{}),
		register(s, workers, s.restore, refundRestore{}),
		register(s, workers, s.expire, expireOrder{}),
		conveyor.Register(workers, func(ctx context.Context, j *conveyor.TypedJob[saleOpen]) error {
			return s.finishOpen(ctx, j.Args.Sale)
		}),
		conveyor.Register(workers, func(ctx context.Context, j *conveyor.TypedJob[sweepHolds]) error {
			ctx, cancel := context.WithTimeout(ctx, s.LedgerTimeout)
			defer cancel()
			_, err := s.inv.Expire(ctx, s.now())
			return err
		}),
		register(s, workers, s.refundLateAgain, lateRefund{}),
		conveyor.Register(workers, func(ctx context.Context, j *conveyor.TypedJob[saleClose]) error {
			return s.closeSale(ctx, j.Args.Sale)
		}),
		conveyor.Register(workers, func(ctx context.Context, j *conveyor.TypedJob[salePurge]) error {
			return s.purgeSale(ctx, j.Args.Sale)
		}),
		conveyor.Register(workers, func(ctx context.Context, j *conveyor.TypedJob[saleLoad]) error {
			return s.startLoad(ctx, j.Args.Sale)
		}),
		conveyor.Register(workers, func(ctx context.Context, j *conveyor.TypedJob[watchSales]) error {
			return s.watch(ctx)
		}),
		conveyor.Register(workers, func(ctx context.Context, j *conveyor.TypedJob[reconcileSales]) error {
			return s.reconcileOpen(ctx)
		}),
	)
}

// Schedule makes the periodic jobs.
func (s *Service) Schedule(ctx context.Context) error {
	once := conveyor.EnqueueOptions{Queue: Queue, MaxAttempts: 1}
	every := func(name string, d time.Duration, args conveyor.Args) error {
		if d <= 0 {
			return s.conveyor.RemovePeriodic(ctx, name)
		}
		return s.conveyor.UpsertPeriodic(ctx, conveyor.PeriodicJob{Name: name, Spec: "@every " + d.String(), Args: args, Options: once})
	}
	return errors.Join(
		s.conveyor.UpsertPeriodic(ctx, conveyor.PeriodicJob{Name: "rush sweep holds", Spec: SweepEvery,
			Args: sweepHolds{}, Options: conveyor.EnqueueOptions{Queue: Queue, MaxAttempts: 3}}),
		every("rush watch sales", s.WatchEvery, watchSales{}),
		every("rush reconcile", s.ReconcileEvery, reconcileSales{}),
	)
}

// jobOptions are the options of a job that is not an order's, tried up to
// attempts times and made once for key.
func (s *Service) jobOptions(attempts int, key string) conveyor.EnqueueOptions {
	return conveyor.EnqueueOptions{Queue: Queue, MaxAttempts: attempts, UniqueKey: key}
}

// register runs fn on the job's order, with the crash points around it.
func register[T orderArgs](s *Service, workers *conveyor.Workers, fn func(context.Context, Order) error, _ T) error {
	return conveyor.Register(workers, func(ctx context.Context, j *conveyor.TypedJob[T]) error {
		id, kind := j.Args.order(), j.Args.Kind()
		if err := s.crash(kind+":before", id); err != nil {
			return err
		}
		o, err := loadOrder(ctx, s.pool, id, false)
		if err != nil {
			return err
		}
		if err = fn(ctx, o); err != nil {
			return err
		}
		return s.crash(kind+":after", id)
	})
}

func (s *Service) crash(point, order string) error {
	if s.Crash == nil {
		return nil
	}
	return s.Crash(point, order)
}

func (s *Service) noteNow(ctx context.Context, id, status, detail string) error {
	return note(ctx, s.pool, id, status, detail)
}

func (s *Service) session(ctx context.Context, o Order) (string, error) {
	sale, err := loadSale(ctx, s.pool, o.Sale)
	if err == nil && sale.SettleSession == "" {
		err = fmt.Errorf("sale %s has no settle session", o.Sale)
	}
	return sale.SettleSession, err
}

// Keys and requests to settle are derived from the order alone, so every
// try sends the very same request: settle takes a key back with another
// body as a different request.
func payKey(o Order) string    { return "rush-pay-" + o.ID }
func refundKey(o Order) string { return "rush-refund-" + o.ID }

func newPayment(o Order) settleclient.NewPayment {
	return settleclient.NewPayment{Amount: o.Amount, Scenario: o.Scenario, Confirm: true,
		Description: fmt.Sprintf("rush %s order %s: %s", o.Sale, o.ID, strings.Join(o.Seats, " "))}
}

// charge makes and confirms the order's payment.
func (s *Service) charge(ctx context.Context, o Order) error {
	if o.PaymentID != "" {
		return nil
	}
	session, err := s.session(ctx, o)
	if err != nil {
		return err
	}
	sctx, cancel := context.WithTimeout(ctx, s.SettleTimeout)
	defer cancel()
	p, err := s.settle.CreatePayment(sctx, session, payKey(o), newPayment(o))
	var refused *settleclient.Error
	if errors.As(err, &refused) && !settleclient.Uncertain(err) {
		reason := ReasonPaymentRefused + ":" + refused.Code
		if _, err := s.pool.Exec(ctx, `UPDATE orders SET reason = $2 WHERE id = $1`, o.ID, reason); err != nil {
			return err
		}
		return conveyor.Permanent(fmt.Errorf("settle refused the payment: %w", err))
	}
	if err != nil {
		return err
	}
	if err = s.crash(payCharge{}.Kind()+":paid", o.ID); err != nil {
		return err
	}
	return s.tx(ctx, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE orders SET payment_id = $2 WHERE id = $1 AND payment_id IS NULL`, o.ID, p.ID)

		if err != nil || tag.RowsAffected() == 0 {
			return err
		}
		return note(ctx, tx, o.ID, Paying, "payment "+p.ID+" made, "+o.Scenario)
	})
}

func outcome(p settleclient.Payment) bool {
	return p.Status == settleclient.Succeeded || p.Status == settleclient.Failed || p.Status == settleclient.Refunded
}

// await waits for the payment's outcome.
func (s *Service) await(ctx context.Context, o Order) error {
	p, via, err := s.waitPayment(ctx, o, outcome)
	if err != nil {
		return err
	}
	if p.Status == settleclient.Failed {
		return conveyor.Permanent(fmt.Errorf("payment %s failed: %s", p.ID, deref(p.FailureCode)))
	}
	return s.noteNow(ctx, o.ID, Paying, "payment "+p.ID+" succeeded, learned "+via)
}

// sell sells the held seats; a hold released by the expiry first is lost.
func (s *Service) sell(ctx context.Context, o Order) error {
	h, err := o.hold()
	if err != nil {
		return err
	}
	lctx, cancel := context.WithTimeout(ctx, s.LedgerTimeout)
	defer cancel()
	switch err = s.inv.Sell(lctx, h); {
	case err == nil, errors.Is(err, inventory.ErrSold):
		return s.noteNow(ctx, o.ID, Paying, "seats sold")
	case errors.Is(err, inventory.ErrReleased), errors.Is(err, inventory.ErrNotHeld):
		if err := s.noteNow(ctx, o.ID, Paying, "the hold was released before the payment came"); err != nil {
			return err
		}
		return conveyor.Permanent(err)
	}
	return err
}

// issue issues a ticket per seat; the order is confirmed.
func (s *Service) issue(ctx context.Context, o Order) error {
	return s.tx(ctx, func(tx pgx.Tx) error {
		for _, seat := range o.Seats {
			if _, err := tx.Exec(ctx, `INSERT INTO tickets (id, order_id, sale_id, seat) VALUES ($1, $2, $3, $4)
				ON CONFLICT (id) DO NOTHING`, o.ID+"."+seat, o.ID, o.Sale, seat); err != nil {
				return err
			}
		}
		_, _, err := transition(ctx, tx, o.ID, []string{Paying}, Confirmed, "")
		return err
	})
}

// abort undoes a payment that did not end in a sale: the seats are
// released, and the order fails, or, if its payment was taken, refunded.
func (s *Service) abort(ctx context.Context, o Order) error {
	switch {
	case o.Status == Refunding && o.Reason == ReasonLatePayment:
		return s.refundLate(ctx, o)
	case o.Status != Paying:
		return nil
	}
	if err := s.release(ctx, o); errors.Is(err, inventory.ErrSold) {
		return conveyor.Permanent(fmt.Errorf("order %s is sold, yet its payment saga failed", o.ID))
	} else if err != nil {
		return err
	}
	reason := o.Reason
	if o.PaymentID != "" {
		p, _, err := s.waitPayment(ctx, o, outcome)
		if err != nil {
			return err
		}
		if p.Status != settleclient.Failed {
			err := s.tx(ctx, func(tx pgx.Tx) error {
				o, _, err = transition(ctx, tx, o.ID, []string{Paying}, Refunding, ReasonLatePayment)
				return err
			})
			if err != nil {
				return err
			}
			return s.refundLate(ctx, o)
		}
		reason = deref(p.FailureCode)
	}
	if reason == "" {
		reason = ReasonPaymentRefused
	}
	return s.tx(ctx, func(tx pgx.Tx) error {
		_, _, err := transition(ctx, tx, o.ID, []string{Paying}, Failed, reason)
		return err
	})
}

// refundLateAgain refunds a payment reconciliation found kept by an order
// that did not buy its seats.
func (s *Service) refundLateAgain(ctx context.Context, o Order) error {
	if o.Status != Refunding || o.Reason != ReasonLatePayment {
		return nil
	}
	return s.refundLate(ctx, o)
}

func (s *Service) refundLate(ctx context.Context, o Order) error {
	if err := s.refundPayment(ctx, o); err != nil {
		return err
	}
	return s.tx(ctx, func(tx pgx.Tx) error {
		_, _, err := transition(ctx, tx, o.ID, []string{Refunding}, Refunded, ReasonLatePayment)
		return err
	})
}

func refundOutcome(p settleclient.Payment) bool {
	return p.Status == settleclient.Refunded || p.Status == settleclient.Succeeded && p.RefundRequestedAt == nil && p.RefundFailureCode != nil
}

// refundPayment refunds the order's payment and waits until it is.
func (s *Service) refundPayment(ctx context.Context, o Order) error {
	session, err := s.session(ctx, o)
	if err != nil {
		return err
	}
	sctx, cancel := context.WithTimeout(ctx, s.SettleTimeout)
	defer cancel()
	_, err = s.settle.Refund(sctx, session, o.PaymentID, refundKey(o))
	var refused *settleclient.Error
	switch {
	case errors.As(err, &refused) && refused.Code == "already_refunded":
	case errors.As(err, &refused) && !settleclient.Uncertain(err):
		return conveyor.Permanent(fmt.Errorf("settle refused the refund: %w", err))
	case err != nil:
		return err
	}
	p, _, err := s.waitPayment(ctx, o, refundOutcome)
	if err != nil {
		return err
	}
	if p.Status != settleclient.Refunded {
		return conveyor.Permanent(fmt.Errorf("refund of %s failed: %s", p.ID, deref(p.RefundFailureCode)))
	}
	return s.noteNow(ctx, o.ID, Refunding, "payment "+p.ID+" refunded")
}

// returnSeats puts a refunded order's seats back on sale.
func (s *Service) returnSeats(ctx context.Context, o Order) error {
	h, err := o.hold()
	if err != nil {
		return err
	}
	lctx, cancel := context.WithTimeout(ctx, s.LedgerTimeout)
	defer cancel()
	switch err = s.inv.Return(lctx, h); {
	case errors.Is(err, inventory.ErrNotSold):
		// The sale is closed: there is nothing to put them back on.
		return s.noteNow(ctx, o.ID, Refunding, "seats not returned: the sale has closed")
	case err != nil:
		return err
	}
	return s.noteNow(ctx, o.ID, Refunding, "seats back on sale")
}

func (s *Service) finishRefund(ctx context.Context, o Order) error {
	return s.tx(ctx, func(tx pgx.Tx) error {
		_, _, err := transition(ctx, tx, o.ID, []string{Refunding}, Refunded, ReasonRequested)
		return err
	})
}

// restore undoes a refund that settle did not make: the tickets are valid
// again and the order confirmed.
func (s *Service) restore(ctx context.Context, o Order) error {
	return s.tx(ctx, func(tx pgx.Tx) error {
		_, moved, err := transition(ctx, tx, o.ID, []string{Refunding}, Confirmed, ReasonRefundFailed)
		if err != nil || !moved {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE tickets SET revoked_at = NULL WHERE order_id = $1`, o.ID)
		return err
	})
}

// expire runs at an order's deadline: its hold is released unless it was
// sold, and an order still unpaid expires. A paying one finds out when it
// tries to sell.
func (s *Service) expire(ctx context.Context, o Order) error {
	switch o.Status {
	case Holding, Held, Paying, Cancelled:
	default:
		return nil
	}
	if err := s.release(ctx, o); err != nil && !errors.Is(err, inventory.ErrSold) {
		return err
	}
	return s.tx(ctx, func(tx pgx.Tx) error {
		_, _, err := transition(ctx, tx, o.ID, []string{Holding, Held}, Expired, ReasonExpired)
		return err
	})
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

// Payment outcomes

var errStillProcessing = errors.New("the payment has no outcome yet")

// waitPayment waits, up to AwaitFor, until the order's payment is as done
// wants it. settle's events are looked at as they come, and settle itself
// is asked every PollEvery: an event may be late or lost. It tells which
// way it learned: "by webhook" or "by asking settle".
func (s *Service) waitPayment(ctx context.Context, o Order, done func(settleclient.Payment) bool) (settleclient.Payment, string, error) {
	session, err := s.session(ctx, o)
	if err != nil {
		return settleclient.Payment{}, "", err
	}
	give := time.NewTimer(s.AwaitFor)
	defer give.Stop()
	poll := time.Now().Add(s.PollEvery / 4)
	for {
		wake := s.waiters.wait(o.PaymentID)
		p, ok, err := s.eventPayment(ctx, o.PaymentID, done)
		if err != nil || ok {
			return p, "by webhook", err
		}
		if now := time.Now(); !now.Before(poll) {
			poll = now.Add(s.PollEvery)
			pctx, cancel := context.WithTimeout(ctx, min(s.SettleTimeout, s.PollEvery))
			p, err := s.settle.Payment(pctx, session, o.PaymentID)
			cancel()
			if err == nil && done(p) {
				return p, "by asking settle", nil
			}
		}
		t := time.NewTimer(time.Until(poll))
		select {
		case <-ctx.Done():
			t.Stop()
			return settleclient.Payment{}, "", ctx.Err()
		case <-give.C:
			t.Stop()
			return settleclient.Payment{}, "", fmt.Errorf("%w: %s", errStillProcessing, o.PaymentID)
		case <-wake:
		case <-t.C:
		}
		t.Stop()
	}
}

// eventPayment returns the payment as the latest of its events that done
// takes says.
func (s *Service) eventPayment(ctx context.Context, payment string, done func(settleclient.Payment) bool) (settleclient.Payment, bool, error) {
	rows, err := s.pool.Query(ctx, `SELECT payment FROM settle_events WHERE payment_id = $1 ORDER BY created_at DESC`, payment)
	if err != nil {
		return settleclient.Payment{}, false, err
	}
	payments, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
	if err != nil {
		return settleclient.Payment{}, false, err
	}
	for _, raw := range payments {
		var p settleclient.Payment
		if err := json.Unmarshal(raw, &p); err == nil && done(p) {
			return p, true, nil
		}
	}
	return settleclient.Payment{}, false, nil
}

// waiters wakes those waiting for a payment when one of its events comes.
type waiters struct {
	mu sync.Mutex
	m  map[string]chan struct{}
}

func (w *waiters) wait(payment string) <-chan struct{} {
	w.mu.Lock()
	defer w.mu.Unlock()
	ch, ok := w.m[payment]
	if !ok {
		ch = make(chan struct{})
		w.m[payment] = ch
	}
	return ch
}

func (w *waiters) wake(payment string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if ch, ok := w.m[payment]; ok {
		close(ch)
		delete(w.m, payment)
	}
}

// Receiver is rush's receiver of settle's webhooks: it keeps each event
// once and wakes whoever waits for it.
func (s *Service) Receiver() *settleclient.Receiver {
	return &settleclient.Receiver{
		Secret: func(ctx context.Context, session string) (string, error) {
			var secret string
			err := s.pool.QueryRow(ctx, `SELECT webhook_secret FROM sales WHERE settle_session = $1`, session).Scan(&secret)
			if errors.Is(err, pgx.ErrNoRows) {
				return "", settleclient.ErrUnknownSession
			}
			return secret, err
		},
		Handle: func(ctx context.Context, session string, ev settleclient.Event) error {
			payment, err := json.Marshal(ev.Payment)
			if err != nil {
				return err
			}
			err = s.tx(ctx, func(tx pgx.Tx) error {
				tag, err := tx.Exec(ctx, `INSERT INTO settle_events (webhook_id, event_id, type, session, payment_id,
					payment_status, payment, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT DO NOTHING`,
					ev.WebhookID, ev.ID, ev.Type, session, ev.Payment.ID, ev.Payment.Status, payment, ev.CreatedAt)
				if err != nil || tag.RowsAffected() == 0 {
					return err
				}
				_, err = tx.Exec(ctx, `INSERT INTO order_events (order_id, status, detail)
					SELECT id, status, $2 FROM orders WHERE payment_id = $1`, ev.Payment.ID, "webhook "+ev.Type+", signature verified")
				return err
			})
			if err == nil {
				s.waiters.wake(ev.Payment.ID)
			}
			return err
		},
		Rejected: func(session string, err error) {
			s.logger.Warn("a settle webhook did not verify", "session", session, "err", err)
		},
	}
}
