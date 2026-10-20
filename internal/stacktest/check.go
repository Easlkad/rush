package stacktest

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/Easlkad/rush/inventory"
	"github.com/Easlkad/rush/order"
	"github.com/Easlkad/rush/settleclient"
)

// Done are the statuses an order ends in.
var Done = []string{order.Confirmed, order.Refunded, order.Rejected, order.Expired, order.Cancelled, order.Failed}

// Settle waits until every order of the sale has ended and no workflow
// is under way.
func (s *Stack) WaitSettled(sale string, timeout time.Duration) {
	s.t.Helper()
	ctx := context.Background()
	for deadline := time.Now().Add(timeout); ; time.Sleep(100 * time.Millisecond) {
		var open, running int
		err := s.Pool.QueryRow(ctx, `SELECT count(*) FROM orders WHERE sale_id = $1 AND NOT status = ANY($2)`, sale, Done).Scan(&open)
		if err == nil {
			err = s.Pool.QueryRow(ctx, `SELECT count(*) FROM conveyor_workflows WHERE state IN ('running', 'compensating')`).Scan(&running)
		}
		if err != nil {
			s.t.Fatal(err)
		}
		if open == 0 && running == 0 {
			return
		}
		if time.Now().After(deadline) {
			s.t.Fatalf("after %s, %d orders still under way and %d workflows running:\n%s", timeout, open, running, s.dump(sale))
		}
	}
}

func (s *Stack) dump(sale string) string {
	rows, err := s.Pool.Query(context.Background(), `SELECT o.id, o.status, o.reason, coalesce(o.payment_id, ''),
		coalesce((SELECT string_agg(e.status || ' ' || e.detail, '; ' ORDER BY e.id) FROM order_events e WHERE e.order_id = o.id), '')
		FROM orders o WHERE sale_id = $1 AND NOT status = ANY($2)`, sale, Done)
	if err != nil {
		return err.Error()
	}
	defer rows.Close()
	var b strings.Builder
	for rows.Next() {
		var id, status, reason, payment, events string
		rows.Scan(&id, &status, &reason, &payment, &events)
		fmt.Fprintf(&b, "  %s %s %s %s: %s\n", id, status, reason, payment, events)
	}
	return b.String()
}

// Summary counts a sale's orders by status.
type Summary map[string]int

// Check checks that the orders, the inventory, the tickets and settle's
// payments of a settled sale agree: the seats sold are exactly those of
// confirmed orders, each with a valid ticket and a payment kept; every
// other payment failed or was refunded; no seat is held; and no payment
// was made twice.
func (s *Stack) Check(saleID string) Summary {
	s.t.Helper()
	ctx := context.Background()
	sale, err := s.Svc.Sale(ctx, saleID)
	if err != nil {
		s.t.Fatal(err)
	}
	tally, err := s.Inv.Tally(ctx, saleID)
	if err != nil {
		s.t.Fatal(err)
	}
	transfers, err := s.Inv.Transfers(ctx, saleID)
	if err != nil {
		s.t.Fatal(err)
	}
	if err = inventory.CheckHolds(saleID, transfers); err != nil {
		s.t.Fatal(err)
	}
	if tally.Held != 0 {
		s.t.Errorf("%d seats still held", tally.Held)
	}

	type row struct {
		id, status, reason, payment string
		seats                       []string
	}
	rows, err := s.Pool.Query(ctx, `SELECT id, status, reason, coalesce(payment_id, ''), seats FROM orders WHERE sale_id = $1`, saleID)
	if err != nil {
		s.t.Fatal(err)
	}
	var orders []row
	for rows.Next() {
		var r row
		if err = rows.Scan(&r.id, &r.status, &r.reason, &r.payment, &r.seats); err != nil {
			s.t.Fatal(err)
		}
		orders = append(orders, r)
	}
	if err = rows.Err(); err != nil {
		s.t.Fatal(err)
	}
	payments, err := s.SettleClient.AllPayments(ctx, sale.SettleSession)
	if err != nil {
		s.t.Fatal(err)
	}
	byID := map[string]settleclient.Payment{}
	for _, p := range payments {
		byID[p.ID] = p
	}

	summary := Summary{}
	owner := map[string]string{}
	paid := 0
	for _, o := range orders {
		summary[o.status]++
		if !slices.Contains(Done, o.status) {
			s.t.Errorf("order %s is %s", o.id, o.status)
		}
		if o.status == order.Confirmed {
			for _, seat := range o.seats {
				if other, ok := owner[seat]; ok {
					s.t.Errorf("seat %s bought by %s and %s", seat, other, o.id)
				}
				owner[seat] = o.id
				if tally.Seats[seat] != inventory.Sold {
					s.t.Errorf("seat %s of confirmed order %s is %s", seat, o.id, tally.Seats[seat])
				}
			}
		}
		if o.payment == "" {
			if o.status == order.Confirmed || o.status == order.Refunded {
				s.t.Errorf("order %s is %s without a payment", o.id, o.status)
			}
			continue
		}
		paid++
		p, ok := byID[o.payment]
		if !ok {
			s.t.Errorf("order %s's payment %s is not in settle", o.id, o.payment)
			continue
		}
		if p.Description == nil || !strings.Contains(*p.Description, o.id) {
			s.t.Errorf("payment %s is not order %s's: %v", p.ID, o.id, p.Description)
		}
		want := map[string]string{order.Confirmed: settleclient.Succeeded, order.Refunded: settleclient.Refunded,
			order.Failed: settleclient.Failed}[o.status]
		if p.Status != want || want == settleclient.Succeeded && p.RefundRequestedAt != nil {
			s.t.Errorf("order %s is %s (%s), its payment %s (refund requested %v)", o.id, o.status, o.reason, p.Status, p.RefundRequestedAt)
		}
	}
	if paid != len(payments) {
		s.t.Errorf("%d orders have a payment, settle has %d", paid, len(payments))
	}
	if tally.Sold != len(owner) {
		s.t.Errorf("the inventory sold %d seats, confirmed orders have %d", tally.Sold, len(owner))
	}

	trows, err := s.Pool.Query(ctx, `SELECT seat, order_id FROM tickets WHERE sale_id = $1 AND revoked_at IS NULL`, saleID)
	if err != nil {
		s.t.Fatal(err)
	}
	tickets := map[string]string{}
	for trows.Next() {
		var seat, id string
		if err = trows.Scan(&seat, &id); err != nil {
			s.t.Fatal(err)
		}
		tickets[seat] = id
	}
	if fmt.Sprint(tickets) != fmt.Sprint(owner) {
		s.t.Errorf("valid tickets %v, seats bought %v", tickets, owner)
	}

	var failedFlows, discarded int
	if err = s.Pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM conveyor_workflows WHERE state = 'compensation_failed'),
		(SELECT count(*) FROM conveyor_jobs WHERE state = 'discarded' AND workflow_id IS NULL AND kind <> 'rush.holds.sweep')`).
		Scan(&failedFlows, &discarded); err != nil {

		s.t.Fatal(err)
	}
	if failedFlows+discarded > 0 {
		s.t.Errorf("%d workflows failed to compensate, %d jobs discarded", failedFlows, discarded)
	}

	// Reconciliation finds what these checks find, and nothing else.
	rep, err := s.Svc.Reconcile(ctx, saleID, false)
	if err != nil {
		s.t.Fatal(err)
	}
	if !rep.Clean || rep.UnderWay != 0 || rep.Sold != tally.Sold || rep.Held != 0 || rep.Confirmed != len(owner) ||
		rep.Tickets != len(tickets) || rep.Payments != len(payments) || rep.Kept != summary[order.Confirmed] || rep.ConfirmedOrders != summary[order.Confirmed] ||
		rep.Oversold+rep.DoubleCharged+rep.LeakedHolds != 0 {
		s.t.Errorf("reconciliation: %+v", rep)
	}
	return summary
}

// PayTimes tells how long the sale's paid orders took: from paying to
// the payment made in settle, to its outcome learned, and to the order's
// end, as the 50th and 95th percentiles and the most.
func (s *Stack) PayTimes(sale string) string {
	s.t.Helper()
	rows, err := s.Pool.Query(context.Background(), `WITH t AS (
		SELECT o.id,
			min(e.at) FILTER (WHERE e.status = 'paying') AS paying,
			min(e.at) FILTER (WHERE e.detail LIKE 'payment % made, %') AS made,
			min(e.at) FILTER (WHERE e.detail LIKE 'payment % succeeded%' OR e.status IN ('failed', 'refunding')) AS known,
			max(e.at) FILTER (WHERE e.status IN ('confirmed', 'failed', 'refunded')) AS ended
		FROM orders o JOIN order_events e ON e.order_id = o.id WHERE o.sale_id = $1 AND o.scenario IS NOT NULL GROUP BY o.id)
		SELECT what, count(d), coalesce(percentile_cont(0.5) WITHIN GROUP (ORDER BY d), 0),
			coalesce(percentile_cont(0.95) WITHIN GROUP (ORDER BY d), 0), coalesce(max(d), 0)
		FROM t, LATERAL (VALUES (1, 'made', extract(epoch FROM made - paying)), (2, 'known', extract(epoch FROM known - paying)),
			(3, 'ended', extract(epoch FROM ended - paying))) v(n, what, d)
		GROUP BY n, what ORDER BY n`, sale)
	if err != nil {
		s.t.Fatal(err)
	}
	defer rows.Close()
	var b strings.Builder
	for rows.Next() {
		var what string
		var n int
		var p50, p95, most float64
		if err = rows.Scan(&what, &n, &p50, &p95, &most); err != nil {
			s.t.Fatal(err)
		}
		fmt.Fprintf(&b, "%s %.2fs/%.2fs/%.2fs (%d); ", what, p50, p95, most, n)
	}
	return strings.TrimSuffix(b.String(), "; ")
}

// JobTimes tells, for each kind of job, how many ran, how long they
// waited past their time to start (the last attempt) and how long they
// ran, as the 50th and 95th percentiles; and how the pool fared.
func (s *Stack) JobTimes() string {
	s.t.Helper()
	rows, err := s.Pool.Query(context.Background(), `SELECT kind, count(*), sum(attempt),
		percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM started_at - run_at)),
		percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM started_at - run_at)),
		percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM finished_at - started_at)),
		percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM finished_at - started_at))
		FROM conveyor_jobs WHERE started_at IS NOT NULL AND finished_at IS NOT NULL GROUP BY kind ORDER BY kind`)
	if err != nil {
		s.t.Fatal(err)
	}
	defer rows.Close()
	var b strings.Builder
	for rows.Next() {
		var kind string
		var n, attempts int
		var w50, w95, r50, r95 float64
		if err = rows.Scan(&kind, &n, &attempts, &w50, &w95, &r50, &r95); err != nil {
			s.t.Fatal(err)
		}
		fmt.Fprintf(&b, "\n  %-22s %5d jobs %5d attempts, waited %.2fs/%.2fs, ran %.3fs/%.3fs", kind, n, attempts, w50, w95, r50, r95)
	}
	st := s.Pool.Stat()
	fmt.Fprintf(&b, "\n  pool: %d acquired, %d waited for a connection, %v waiting in all", st.AcquireCount(), st.EmptyAcquireCount(),
		st.EmptyAcquireWaitTime().Round(time.Millisecond))
	return b.String()
}
