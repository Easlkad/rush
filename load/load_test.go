package load_test

import (
	"context"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/Easlkad/rush/api"
	"github.com/Easlkad/rush/internal/stacktest"
	"github.com/Easlkad/rush/load"
	"github.com/Easlkad/rush/queue"
	"github.com/Easlkad/throttle"
)

// TestRush sends 2000 virtual buyers at 400 seats, through the waiting
// room, as rush runs whole: no seat is sold twice, no one pays twice,
// every hold left to expire comes back, the sale sells (almost) out, the
// line lets buyers in in order, and what the buyers saw is what rush, the
// inventory and settle hold.
func TestRush(t *testing.T) {
	if testing.Short() {
		t.Skip("2000 buyers: not with -short")
	}
	cfg := stacktest.Config
	cfg.Reservation, cfg.SeatsFor = 20*time.Second, 250*time.Millisecond
	qcfg := queue.Config{Rate: 50, Burst: 25, EntryTTL: time.Minute, AdvanceEvery: 100 * time.Millisecond}
	s := stacktest.StartWith(t, cfg, qcfg, api.Options{PerBuyer: &throttle.TokenBucket{Capacity: 20, Rate: throttle.PerSecond(5)}})
	var sale struct{ ID, Status string }
	body := map[string]any{"title": "The Paper Lanterns", "venue": "Hall Nine", "rows": 20, "per_row": 20, "price": 4500}
	if st := s.Do("POST", "/v1/sales", stacktest.AdminToken, "", body, &sale); st != 201 || sale.Status != "open" {
		t.Fatalf("opening the sale: %d %+v", st, sale)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	run, err := load.Start(ctx, load.Config{URL: s.URL, Sale: sale.ID, Buyers: 2000, Arrive: 3 * time.Second,
		Patience: time.Minute, Seed: rand.Uint64()})
	if err != nil {
		t.Fatal(err)
	}
	rep := run.Wait()
	t.Logf("in %v: %d seats bought, %v", rep.Elapsed.Round(time.Millisecond), rep.Seats, rep.Counts)
	if ctx.Err() != nil {
		t.Fatal("the buyers did not finish in time")
	}
	for _, e := range rep.Errors {
		t.Error(e)
	}
	s.WaitSettled(sale.ID, time.Minute)
	sum := s.Check(sale.ID)
	t.Logf("orders: %v", sum)
	t.Logf("paying, p50/p95/max: %s", s.PayTimes(sale.ID))
	t.Logf("jobs: %s", s.JobTimes())

	tally, err := s.Inv.Tally(context.Background(), sale.ID)
	if err != nil {
		t.Fatal(err)
	}
	switch {
	case rep.Done != rep.Buyers:
		t.Errorf("%d of %d buyers finished", rep.Done, rep.Buyers)
	case tally.Sold < 380 && !raced:
		// Holds left to expire after the last entries have may stay unsold;
		// raced, buyers too slow to buy before their entries expire do.
		t.Errorf("2000 buyers bought %d of 400 seats", tally.Sold)
	case rep.Seats != tally.Sold || rep.Counts["confirmed"] != sum["confirmed"]:
		t.Errorf("the buyers bought %d seats in %d orders; rush sold %d in %d", rep.Seats, rep.Counts["confirmed"], tally.Sold, sum["confirmed"])
	case rep.Counts[load.LetIn] == 0 || rep.Counts[load.Abandoned] == 0 || rep.Counts[load.Taken] == 0:
		t.Errorf("the sale was not much of a rush: %v", rep.Counts)
	case rep.Counts[load.Taken] <= sum["rejected"]:
		t.Error("every taken seat made an order: none was refused from the count of seats")
	}

	// The line let buyers in by their numbers, at times that do not go
	// back, and no faster than its rate.
	var letIn, joined, outOfOrder int64
	var first, last time.Time
	err = s.Pool.QueryRow(context.Background(), `SELECT q.admitted, q.joined,
		(SELECT count(*) FROM queue_entries e WHERE e.sale_id = q.sale_id AND (e.number <= q.admitted) <> (e.admitted_at IS NOT NULL)),
		(SELECT min(admitted_at) FROM queue_entries e WHERE e.sale_id = q.sale_id),
		(SELECT max(admitted_at) FROM queue_entries e WHERE e.sale_id = q.sale_id)
		FROM queues q WHERE q.sale_id = $1`, sale.ID).Scan(&letIn, &joined, &outOfOrder, &first, &last)
	if err != nil {
		t.Fatal(err)
	}
	var backwards int64
	if err = s.Pool.QueryRow(context.Background(), `SELECT count(*) FROM (SELECT admitted_at,
		lag(admitted_at) OVER (ORDER BY number) AS before FROM queue_entries WHERE sale_id = $1 AND admitted_at IS NOT NULL) e
		WHERE admitted_at < before`, sale.ID).Scan(&backwards); err != nil {
		t.Fatal(err)
	}
	most := float64(qcfg.Burst) + float64(qcfg.Rate)*last.Sub(first).Seconds()
	if outOfOrder != 0 || backwards != 0 || float64(letIn) > most || joined != int64(rep.Counts[load.Joined]) {
		t.Errorf("the line: %d of %d let in over %v (at most %.0f), %d out of order, %d let in before one ahead",
			letIn, joined, last.Sub(first), most, outOfOrder, backwards)
	}
	t.Logf("the line let in %d of %d over %v", letIn, joined, last.Sub(first).Round(time.Millisecond))
}
