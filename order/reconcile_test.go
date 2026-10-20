package order_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Easlkad/rush/internal/stacktest"
	"github.com/Easlkad/rush/inventory"
	"github.com/Easlkad/rush/order"
	"github.com/Easlkad/rush/settleclient"
)

type orderOut struct {
	ID, Status, Reason string
	PaymentID          string `json:"payment_id"`
}

// buy makes an order of the seats as the buyer whose token it is, paying
// it with scenario unless that is empty.
func buy(t *testing.T, s *stacktest.Stack, token, entry, sale, scenario string, seats ...string) orderOut {
	t.Helper()
	var o orderOut
	h := map[string]string{"Idempotency-Key": "k-" + strings.Join(seats, "-"), "Rush-Entry": entry}
	if st := s.DoWith("POST", "/v1/orders", token, h, map[string]any{"sale": sale, "seats": seats}, &o); st != 201 {
		t.Fatalf("order of %v: %d %+v", seats, st, o)
	}
	if scenario == "" {
		return o
	}
	if st := s.Do("POST", "/v1/orders/"+o.ID+"/pay", token, "", map[string]string{"scenario": scenario}, nil); st != 202 {
		t.Fatalf("paying %s: %d", o.ID, st)
	}
	return waitOrder(t, s, token, o.ID, order.Confirmed)
}

func waitOrder(t *testing.T, s *stacktest.Stack, token, id, status string) orderOut {
	t.Helper()
	var o orderOut
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if s.Do("GET", "/v1/orders/"+id, token, "", nil, &o); o.Status == status {
			return o
		}
	}
	t.Fatalf("order %s is %+v, not %s", id, o, status)
	return o
}

func waitPayment(t *testing.T, s *stacktest.Stack, session, id, status string) {
	t.Helper()
	var p settleclient.Payment
	var err error
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if p, err = s.SettleClient.Payment(context.Background(), session, id); err == nil && p.Status == status && (status != settleclient.Succeeded || p.RefundRequestedAt == nil) {
			return
		}
	}
	t.Fatalf("payment %s is not %s: %+v %v", id, status, p, err)
}

// findings sums a report up as "kind order fixed" lines, in order.
func findings(r order.Report, names map[string]string) []string {
	var out []string
	for _, f := range r.Findings {
		id := f.Order
		if id == "" {
			id = f.Payment
		}
		if n, ok := names[id]; ok {
			id = n
		}
		out = append(out, strings.TrimSpace(fmt.Sprintf("%s %s %s", f.Kind, id, f.Fixed)))
	}
	slices.Sort(out)
	return out
}

// Reconciliation finds each way the three records can disagree, fixes
// what is safe to fix, and reports the rest; once fixed, it finds nothing.
func TestReconcileFixes(t *testing.T) {
	s := stacktest.Start(t, stacktest.Config)
	ctx := context.Background()
	var sale struct {
		ID            string
		SettleSession string `json:"settle_session"`
	}
	body := map[string]any{"title": "Fixture", "venue": "Hall", "rows": 2, "per_row": 4, "price": 1000}
	if st := s.Do("POST", "/v1/sales", stacktest.AdminToken, "", body, &sale); st != 201 {
		t.Fatalf("open: %d", st)
	}
	var b struct{ Token string }
	s.Do("POST", "/v1/buyers", "", "", nil, &b)
	other := b.Token
	s.Do("POST", "/v1/buyers", "", "", nil, &b)
	entry, entry2 := s.Enter(b.Token, sale.ID), s.Enter(other, sale.ID)

	kept := buy(t, s, b.Token, entry, sale.ID, "ok", "A1")
	unticketed := buy(t, s, b.Token, entry, sale.ID, "ok", "A2")
	cancelled := buy(t, s, b.Token, entry, sale.ID, "", "A3")
	unrecorded := buy(t, s, other, entry2, sale.ID, "", "B1")
	ticketed := buy(t, s, other, entry2, sale.ID, "", "B4")
	if st := s.Do("POST", "/v1/orders/"+ticketed.ID+"/cancel", other, "", nil, nil); st != 200 {
		t.Fatalf("cancel: %d", st)
	}

	// Break things behind the sagas' back, with no worker to mend them.
	s.StopWorkers()
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := s.Pool.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`DELETE FROM tickets WHERE order_id = $1`, unticketed.ID)
	exec(`UPDATE orders SET status = 'cancelled' WHERE id = $1`, cancelled.ID) // its hold never released
	exec(`UPDATE orders SET status = 'failed', reason = 'payment_refused' WHERE id = $1`, unrecorded.ID)
	exec(`INSERT INTO tickets (id, order_id, sale_id, seat) VALUES ($1, $2, $3, 'B4')`, ticketed.ID+".B4", ticketed.ID, sale.ID)
	ghost, _ := inventory.NewHold(sale.ID, "ghost", []string{"A4"}, time.Now().Add(-time.Minute))
	phantom, _ := inventory.NewHold(sale.ID, "phantom", []string{"B3"}, time.Now().Add(time.Minute))
	for _, err := range []error{s.Inv.Hold(ctx, ghost), s.Inv.Hold(ctx, phantom), s.Inv.Sell(ctx, phantom)} {
		if err != nil {
			t.Fatal(err)
		}
	}
	// settle took a payment its saga never recorded, and one for no order.
	pay := func(key, order string) string {
		p, err := s.SettleClient.CreatePayment(ctx, sale.SettleSession, key, settleclient.NewPayment{Amount: 1000, Scenario: "ok",
			Confirm: true, Description: fmt.Sprintf("rush %s order %s: B1", sale.ID, order)})
		if err != nil {
			t.Fatal(err)
		}
		waitPayment(t, s, sale.SettleSession, p.ID, settleclient.Succeeded)
		return p.ID
	}
	stray := pay("rush-pay-"+unrecorded.ID, unrecorded.ID)
	extra := pay("stray", "ord_nobody")

	names := map[string]string{kept.ID: "kept", unticketed.ID: "unticketed", cancelled.ID: "cancelled", unrecorded.ID: "unrecorded",
		ticketed.ID: "ticketed", stray: "stray", extra: "extra"}
	look, err := s.Svc.Reconcile(ctx, sale.ID, false)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"extra_payment extra", "hold_without_order ghost", "leaked_hold cancelled", "leaked_hold unrecorded",
		"payment_unrecorded unrecorded", "sold_without_order phantom", "ticket_missing unticketed", "ticket_not_bought ticketed"}
	if got := findings(look, names); !slices.Equal(got, want) || look.Clean || look.LeakedHolds != 3 || look.Kept != 4 {
		t.Fatalf("looking only:\n got %q\nwant %q\n%+v", got, want, look)
	}

	fixed, err := s.Svc.Reconcile(ctx, sale.ID, true)
	if err != nil {
		t.Fatal(err)
	}
	want = []string{"extra_payment extra refund requested", "hold_without_order ghost released", "leaked_hold cancelled released",
		"leaked_hold unrecorded released", "payment_kept unrecorded refund started", "payment_unrecorded unrecorded recorded",
		"sold_without_order phantom", "ticket_missing unticketed issued", "ticket_not_bought ticketed revoked"}
	if got := findings(fixed, names); !slices.Equal(got, want) || fixed.Fixed() != 8 {
		t.Fatalf("fixing:\n got %q\nwant %q", got, want)
	}

	// The refunds are made; then only what needs a person is left.
	s.StartWorkers()
	if o := waitOrder(t, s, other, unrecorded.ID, order.Refunded); o.Reason != order.ReasonLatePayment || o.PaymentID != stray {
		t.Fatalf("the order of the unrecorded payment: %+v", o)
	}
	waitPayment(t, s, sale.SettleSession, extra, settleclient.Refunded)
	again, err := s.Svc.Reconcile(ctx, sale.ID, true)
	if err != nil {
		t.Fatal(err)
	}
	if got := findings(again, names); !slices.Equal(got, []string{"sold_without_order phantom"}) || again.Fixed() != 0 {
		t.Fatalf("after fixing: %q", got)
	}
	if err = s.Inv.Return(ctx, phantom); err != nil {
		t.Fatal(err)
	}
	clean, err := s.Svc.Reconcile(ctx, sale.ID, false)
	if err != nil || !clean.Clean || clean.Sold != 2 || clean.Tickets != 2 || clean.Kept != 2 || clean.PaidRefunded != 2 || clean.Held != 0 {
		t.Fatalf("at last: %+v %v", clean, err)
	}
	var reports int
	if err = s.Pool.QueryRow(ctx, `SELECT count(*) FROM reconciliations WHERE sale_id = $1`, sale.ID).Scan(&reports); err != nil || reports != 4 {
		t.Fatalf("%d reports kept: %v", reports, err)
	}
	if latest, err := s.Svc.LatestReport(ctx, sale.ID); err != nil || latest == nil || !latest.Clean {
		t.Fatalf("latest report: %+v %v", latest, err)
	}
}
