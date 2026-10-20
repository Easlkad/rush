package order

// A sale's life. A visitor starts one, when no other is under way and the
// last closed Cooldown ago; virtual buyers are sent at it. It closes when
// it is sold out, when nobody has come for IdleFor, or after SaleFor:
//
//	open     buyers queue, order and pay
//	closing  no new orders; those under way end (an unpaid hold at its
//	         deadline), then a last reconciliation, the seats leave the
//	         ledger and settle's session ends
//	closed   what it came to stays; after KeepFor its orders, tickets and
//	         waiting room are deleted

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"
)

// Loader sends virtual buyers at a sale.
type Loader interface {
	// Load starts buyers at the sale. It fails while they are busy with
	// another one, and is tried again.
	Load(ctx context.Context, sale string, buyers int) error
}

// BusyError is a sale started while another is under way.
type BusyError struct{ Sale Sale }

func (e *BusyError) Error() string { return "sale " + e.Sale.ID + " is under way; one at a time" }

// CooldownError is a sale started too soon after the last one closed.
type CooldownError struct{ ReadyAt time.Time }

func (e *CooldownError) Error() string {
	return "the last sale closed just now; the next may start at " + e.ReadyAt.UTC().Format(time.RFC3339)
}

// underWay are the statuses of orders that have not ended.
var underWay = []string{Holding, Held, Paying, Refunding}

// events are the made-up events a visitor's sale is for.
var events = []struct{ title, venue string }{
	{"Static Orchard: Night Shift Tour", "Copperline Hall"},
	{"The Velvet Signal Live", "Fernway Theatre"},
	{"Northbound Echo, One Night Only", "Saltmarsh Arena"},
	{"The Quiet Engines: Last Call", "Old Mill Stage"},
	{"Paper Lantern Orchestra", "Larkspur Pavilion"},
}

// StartSale starts a visitor's sale of one of the made-up events, at the
// Venue. Only one sale is under way at a time: while one is, it returns a
// *BusyError with that sale; within Cooldown of the last closing, a
// *CooldownError.
func (s *Service) StartSale(ctx context.Context) (Sale, error) {
	ev := events[rand.IntN(len(events))]
	ns := s.Venue
	ns.Title, ns.Venue = ev.title, ev.venue
	if err := ns.validate(); err != nil {
		return Sale{}, err
	}
	id := newID("s", 10)
	err := s.tx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(58201377414)`); err != nil {
			return err
		}
		cur, err := scanSale(tx.QueryRow(ctx, `SELECT `+saleColumns+` FROM sales WHERE status <> $1 ORDER BY created_at DESC LIMIT 1`, SaleClosed))
		if err == nil {
			return &BusyError{Sale: cur}
		}
		if !errors.Is(err, ErrNotFound) {
			return err
		}
		var last *time.Time
		if err = tx.QueryRow(ctx, `SELECT max(closed_at) FROM sales`).Scan(&last); err != nil {
			return err
		}
		if last != nil && s.now().Before(last.Add(s.Cooldown)) {
			return &CooldownError{ReadyAt: last.Add(s.Cooldown)}
		}
		if err = s.insertSale(ctx, tx, id, ns, true); err != nil {
			return err
		}
		if s.Loader == nil || s.LoadBuyers <= 0 {
			return nil
		}
		o := s.jobOptions(30, "load "+id)
		_, err = s.conveyor.EnqueueTx(ctx, tx, saleLoad{Sale: id}, o)
		return err
	})
	if err != nil {
		return Sale{}, err
	}
	return s.finishOpening(ctx, id)
}

// CurrentSale returns the latest sale, under way or not, and when a
// visitor may start the next one: zero if now.
func (s *Service) CurrentSale(ctx context.Context) (Sale, time.Time, error) {
	sale, err := scanSale(s.pool.QueryRow(ctx, `SELECT `+saleColumns+` FROM sales ORDER BY created_at DESC LIMIT 1`))
	if err != nil {
		return Sale{}, time.Time{}, err
	}
	var ready time.Time
	if sale.Status != SaleClosed {
		return sale, ready, nil
	}
	var last *time.Time
	if err = s.pool.QueryRow(ctx, `SELECT max(closed_at) FROM sales`).Scan(&last); err != nil {
		return Sale{}, time.Time{}, err
	}
	if last != nil && s.now().Before(last.Add(s.Cooldown)) {
		ready = last.Add(s.Cooldown)
	}
	return sale, ready, nil
}

// CloseSale starts closing an open sale now.
func (s *Service) CloseSale(ctx context.Context, id string) (Sale, error) {
	sale, err := loadSale(ctx, s.pool, id)
	if err != nil {
		return Sale{}, err
	}
	switch sale.Status {
	case SaleOpening:
		return Sale{}, ErrSaleNotOpen
	case SaleOpen:
		if err = s.beginClose(ctx, id, ClosedByAdmin); err != nil {
			return Sale{}, err
		}
	}
	return loadSale(ctx, s.pool, id)
}

// beginClose stops an open sale taking orders, and starts the job that
// closes it.
func (s *Service) beginClose(ctx context.Context, id, reason string) error {
	return s.tx(ctx, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE sales SET status = $2, closing_at = now(), close_reason = $3
			WHERE id = $1 AND status = $4`, id, SaleClosing, reason, SaleOpen)
		if err != nil || tag.RowsAffected() == 0 {
			return err
		}
		_, err = s.conveyor.EnqueueTx(ctx, tx, saleClose{Sale: id}, s.jobOptions(1000, "close "+id))
		return err
	})
}

// watch closes the open sales whose time is up, that are sold out or that
// nobody has come to for IdleFor.
func (s *Service) watch(ctx context.Context) error {
	rows, err := s.pool.Query(ctx, `SELECT s.id, s.ends_at,
		greatest(s.created_at, (SELECT max(created_at) FROM orders o WHERE o.sale_id = s.id),
			(SELECT max(joined_at) FROM queue_entries q WHERE q.sale_id = s.id)),
		(SELECT count(*) FROM orders o WHERE o.sale_id = s.id AND o.status = ANY($2))
		FROM sales s WHERE s.status = $1`, SaleOpen, underWay)
	if err != nil {
		return err
	}
	type open struct {
		id       string
		ends     *time.Time
		active   time.Time
		underWay int
	}
	sales, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (open, error) {
		var o open
		return o, r.Scan(&o.id, &o.ends, &o.active, &o.underWay)
	})
	if err != nil {
		return err
	}
	now := s.now()
	var errs []error
	for _, o := range sales {
		reason := ""
		switch {
		case o.ends != nil && !now.Before(*o.ends):
			reason = ClosedTime
		case s.IdleFor <= 0 || o.underWay > 0:
		default:
			t, err := s.Seats(ctx, o.id)
			if err == nil && t.Ready && !t.Closing && t.Capacity > 0 && t.Free == 0 && t.Held == 0 {
				reason = ClosedSoldOut
			} else if now.Sub(o.active) >= s.IdleFor {
				reason = ClosedIdle
			}
		}
		if reason != "" {
			errs = append(errs, s.beginClose(ctx, o.id, reason))
		}
	}
	return errors.Join(errs...)
}

var errUnderWay = errors.New("orders of the sale are under way")

// closeWait is how long a closing sale waits for its orders to end: an
// order still under way after it is stuck, and is reported.
func (s *Service) closeWait() time.Duration { return 3*s.Reservation + time.Minute }

// closeSale closes a closing sale once no order is under way: a last
// reconciliation, until it fixes nothing more; the seats out of the
// ledger; settle's session ended.
func (s *Service) closeSale(ctx context.Context, id string) error {
	sale, err := loadSale(ctx, s.pool, id)
	if err != nil || sale.Status != SaleClosing {
		return err
	}
	var n int
	if err = s.pool.QueryRow(ctx, `SELECT count(*) FROM orders WHERE sale_id = $1 AND status = ANY($2)`, id, underWay).Scan(&n); err != nil {
		return err
	}
	if n > 0 && sale.ClosingAt != nil && s.now().Sub(*sale.ClosingAt) < s.closeWait() {
		return fmt.Errorf("%w: %d", errUnderWay, n)
	}
	rep, err := s.reconcile(ctx, sale, true, true)
	if err != nil {
		return err
	}
	if rep.Fixed() > 0 {
		return fmt.Errorf("the reconciliation fixed %d things; looking again", rep.Fixed())
	}
	lctx, cancel := context.WithTimeout(ctx, s.LedgerTimeout)
	defer cancel()
	if err = s.inv.Close(lctx, id); err != nil {
		return err
	}
	if sale.SettleSession != "" {
		sctx, cancel := context.WithTimeout(ctx, s.SettleTimeout)
		defer cancel()
		if err = s.settle.EndSession(sctx, sale.SettleSession); err != nil {
			return err
		}
	}
	return s.tx(ctx, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE sales SET status = $2, closed_at = now(), summary = $3 WHERE id = $1 AND status = $4`,
			id, SaleClosed, rep, SaleClosing)
		if err != nil || tag.RowsAffected() == 0 {
			return err
		}
		o := s.jobOptions(20, "purge "+id)
		o.RunAt = s.now().Add(s.KeepFor)
		_, err = s.conveyor.EnqueueTx(ctx, tx, salePurge{Sale: id}, o)
		return err
	})
}

// purgeSale deletes a closed sale's orders, tickets, settle's events and
// waiting room, and the buyers left with nothing: the sale and what it
// came to stay.
func (s *Service) purgeSale(ctx context.Context, id string) error {
	return s.tx(ctx, func(tx pgx.Tx) error {
		var throttle *string
		if err := tx.QueryRow(ctx, `SELECT to_regclass('rush_throttle')::text`).Scan(&throttle); err != nil {
			return err
		}
		stmts := []string{
			`DELETE FROM order_events WHERE order_id IN (SELECT id FROM orders WHERE sale_id = $1)`,
			`DELETE FROM tickets WHERE sale_id = $1`,
			`DELETE FROM settle_events WHERE session = (SELECT settle_session FROM sales WHERE id = $1)`,
			`DELETE FROM orders WHERE sale_id = $1`,
			`DELETE FROM queue_entries WHERE sale_id = $1`,
			`DELETE FROM queues WHERE sale_id = $1`,
			`DELETE FROM reconciliations WHERE sale_id = $1`,
			`UPDATE sales SET purged_at = now() WHERE id = $1`,
		}
		if throttle != nil {
			stmts = append(stmts, `DELETE FROM rush_throttle WHERE key = 'admit:' || $1`)
		}
		for _, q := range stmts {
			if _, err := tx.Exec(ctx, q, id); err != nil {
				return err
			}
		}
		_, err := tx.Exec(ctx, `DELETE FROM buyers b WHERE expires_at < now()
			AND NOT EXISTS (SELECT 1 FROM orders o WHERE o.buyer_id = b.id)
			AND NOT EXISTS (SELECT 1 FROM queue_entries q WHERE q.buyer_id = b.id)`)
		return err
	})
}

// startLoad sends the virtual buyers at a sale once it is open.
func (s *Service) startLoad(ctx context.Context, id string) error {
	sale, err := loadSale(ctx, s.pool, id)
	switch {
	case err != nil:
		return err
	case sale.Status == SaleOpening:
		return errors.New("the sale is still opening")
	case sale.Status != SaleOpen || s.Loader == nil:
		return nil
	}
	return s.Loader.Load(ctx, id, s.LoadBuyers)
}
