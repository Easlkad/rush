package inventory_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Easlkad/rush/internal/ledgertest"
	"github.com/Easlkad/rush/inventory"
	"github.com/Easlkad/rush/ledger"
)

// Buyers race for a 400-seat sale on a real three-node ledger while its
// leader is stopped and started again and expired holds are swept: no
// seat is sold twice, every hold not sold comes back, and the sale closes
// leaving nothing behind and nothing else touched.
func TestSaleOnRealNodes(t *testing.T) {
	if testing.Short() {
		t.Skip("runs real nodes for seconds")
	}
	c := ledgertest.Start(t, 3)
	client := ledger.New(c.Nodes, ledgertest.Token, 8)
	inv := inventory.New(client)
	inv.Backoff, inv.MaxBackoff = 10*time.Millisecond, 200*time.Millisecond
	ctx := context.Background()

	// settle's accounts in the same ledger.
	if _, err := client.Write(ctx, ledger.NewAccount("ses_x:cust", 0), ledger.NewAccount("ses_x:shop", 0),
		ledger.NewTransfer("ses_x:pay", "ses_x:cust", "ses_x:shop", 500, ledger.Pending, "")); err != nil {
		t.Fatal(err)
	}

	const rows, perRow = 20, 20
	sale := inventory.Sale{ID: "live", Seats: inventory.Grid(rows, perRow)}
	start := time.Now()
	if err := inv.Open(ctx, sale); err != nil {
		t.Fatal(err)
	}
	t.Logf("opened %d seats in %v", len(sale.Seats), time.Since(start))

	var (
		mu       sync.Mutex
		sold     = map[string]string{} // seat → order
		stats    struct{ held, taken, sells, late, released, unknown atomic.Int64 }
		stop     = make(chan struct{})
		wg       sync.WaitGroup
		failures = make(chan error, 100)
	)
	fail := func(format string, args ...any) {
		select {
		case failures <- fmt.Errorf(format, args...):
		default:
		}
	}
	// call runs an operation until its outcome is known.
	call := func(op func(context.Context) error) error {
		for {
			octx, cancel := context.WithTimeout(ctx, 3*time.Second)
			err := op(octx)
			cancel()
			if !errors.Is(err, inventory.ErrUnknown) {
				return err
			}
			stats.unknown.Add(1)
		}
	}
	for b := range 48 {
		wg.Go(func() {
			rng := rand.New(rand.NewPCG(uint64(b), 99))
			for n := 0; ; n++ {
				select {
				case <-stop:
					return
				default:
				}
				// Front rows are wanted most.
				row := min(rng.IntN(rows), rng.IntN(rows))
				first := rng.IntN(perRow)
				var seats []string
				for i := range 1 + rng.IntN(4) {
					seats = append(seats, fmt.Sprintf("%c%d", 'A'+row, 1+(first+i)%perRow))
				}
				// One buyer in ten is slow: it pays after its hold expired, and
				// races the sweep.
				slow := rng.IntN(10) == 0
				ttl, think := time.Duration(20+rng.IntN(400))*time.Millisecond, time.Duration(rng.IntN(80))*time.Millisecond
				if slow {
					ttl, think = 30*time.Millisecond, 150*time.Millisecond
				}
				h, err := inventory.NewHold(sale.ID, fmt.Sprintf("b%d-%d", b, n), seats, time.Now().Add(ttl))
				if err != nil {
					fail("%v", err)
					return
				}
				err = call(func(ctx context.Context) error { return inv.Hold(ctx, h) })
				var taken *inventory.TakenError
				switch {
				case errors.As(err, &taken):
					stats.taken.Add(1)
					continue
				case err != nil:
					fail("hold %s: %v", h.Order, err)
					return
				}
				stats.held.Add(1)
				time.Sleep(think)
				switch r := rng.IntN(20); {
				case slow || r < 12:
					err := call(func(ctx context.Context) error { return inv.Sell(ctx, h) })
					switch {
					case errors.Is(err, inventory.ErrReleased):
						stats.late.Add(1)
					case err != nil:
						fail("sell %s: %v", h.Order, err)
						return
					default:
						stats.sells.Add(1)
						mu.Lock()
						for _, s := range h.Seats {
							if other := sold[s]; other != "" {
								fail("%s sold to %s and %s", s, other, h.Order)
							}
							sold[s] = h.Order
						}
						mu.Unlock()
					}
				case r < 15:
					switch err := call(func(ctx context.Context) error { return inv.Release(ctx, h) }); {
					case err == nil:
						stats.released.Add(1)
					case !errors.Is(err, inventory.ErrSold):
						fail("release %s: %v", h.Order, err)
						return
					}
				}
				// Otherwise the buyer walks away and the hold expires.
			}
		})
	}
	var expired atomic.Int64
	wg.Go(func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(30 * time.Millisecond):
			}
			n, err := inv.Expire(ctx, time.Now())
			if err != nil {
				// A read during an election fails; the next sweep retries.
				continue
			}
			expired.Add(int64(n))
		}
	})

	stops := 0
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); stops++ {
		time.Sleep(400 * time.Millisecond)
		lead := c.Leader()
		c.StopNode(lead)
		time.Sleep(250 * time.Millisecond)
		c.StartNode(lead)
	}
	close(stop)
	wg.Wait()
	close(failures)
	for err := range failures {
		t.Error(err)
	}
	if t.Failed() {
		return
	}

	n, err := inv.Expire(ctx, time.Now().Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	expired.Add(int64(n))
	tally, err := inv.Tally(ctx, sale.ID)
	if err != nil {
		t.Fatal(err)
	}
	if tally.Held != 0 || tally.Sold != len(sold) || tally.Free+tally.Sold != len(sale.Seats) {
		t.Fatalf("tally %d free, %d held, %d sold; buyers bought %d", tally.Free, tally.Held, tally.Sold, len(sold))
	}
	for s, st := range tally.Seats {
		if (st == inventory.Sold) != (sold[s] != "") {
			t.Fatalf("seat %s is %s, sold to %q", s, st, sold[s])
		}
	}
	transfers, err := inv.Transfers(ctx, sale.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := inventory.CheckHolds(sale.ID, transfers); err != nil {
		t.Fatal(err)
	}
	t.Logf("%d leader stops; %d holds, %d taken, %d sold, %d sold too late, %d released, %d expired, %d unknown outcomes resent; %d of %d seats sold, %d transfers",
		stops, stats.held.Load(), stats.taken.Load(), stats.sells.Load(), stats.late.Load(), stats.released.Load(),
		expired.Load(), stats.unknown.Load(), tally.Sold, len(sale.Seats), len(transfers))
	if stops < 4 || stats.held.Load() < 200 || stats.sells.Load() < 50 || stats.late.Load() < 1 && !raced || expired.Load() < 20 || stats.taken.Load() < 100 {
		t.Fatal("too little happened")
	}

	start = time.Now()
	if err := inv.Close(ctx, sale.ID); err != nil {
		t.Fatal(err)
	}
	t.Logf("closed in %v", time.Since(start))
	if left, err := ledger.ListAccountsOf(ctx, client, inventory.Prefix); err != nil || len(left) != 0 {
		t.Fatalf("left %d accounts: %v", len(left), err)
	}
	a, err := client.Query(ctx, ledger.Query{Kind: ledger.Totals})
	if err != nil {
		t.Fatal(err)
	}
	if s := a.Sums; s.Accounts != 2 || s.Transfers != 1 || s.Open != 1 || s.DebitsPosted != s.CreditsPosted || s.DebitsPending != s.CreditsPending {
		t.Fatalf("ledger after close: %+v", s)
	}
	c.Converged()
}
