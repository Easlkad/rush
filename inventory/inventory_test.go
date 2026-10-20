package inventory

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Easlkad/rush/ledger"
)

var t0 = time.UnixMilli(1_800_000_000_000)

func newInventory(t *testing.T, l ledger.Ledger) *Inventory {
	t.Helper()
	inv := New(l)
	inv.Backoff, inv.MaxBackoff = time.Millisecond, 5*time.Millisecond
	return inv
}

func open(t *testing.T, inv *Inventory, id string, seats []string) Sale {
	t.Helper()
	s := Sale{ID: id, Seats: seats}
	if err := inv.Open(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	return s
}

func hold(t *testing.T, sale, order string, deadline time.Time, seats ...string) Hold {
	t.Helper()
	h, err := NewHold(sale, order, seats, deadline)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

// verify tallies the sale and checks its holds, and that the whole ledger
// balances.
func verify(t *testing.T, inv *Inventory, sale string) Tally {
	t.Helper()
	ctx := context.Background()
	tally, err := inv.Tally(ctx, sale)
	if err != nil {
		t.Fatal(err)
	}
	transfers, err := inv.Transfers(ctx, sale)
	if err != nil {
		t.Fatal(err)
	}
	if err := CheckHolds(sale, transfers); err != nil {
		t.Fatal(err)
	}
	if m, ok := inv.ledger.(*ledger.Memory); ok {
		if err := m.Check(); err != nil {
			t.Fatal(err)
		}
	}
	return tally
}

func counts(t *testing.T, tally Tally, free, held, sold int) {
	t.Helper()
	if tally.Free != free || tally.Held != held || tally.Sold != sold {
		t.Fatalf("free/held/sold %d/%d/%d, want %d/%d/%d", tally.Free, tally.Held, tally.Sold, free, held, sold)
	}
}

func TestGrid(t *testing.T) {
	g := Grid(28, 3)
	if len(g) != 84 || g[0] != "A1" || g[2] != "A3" || g[3] != "B1" || g[78] != "AA1" || g[83] != "AB3" {
		t.Fatalf("grid %v", g)
	}
	if err := (Sale{ID: "s1", Seats: g}).Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestValidation(t *testing.T) {
	for _, s := range []Sale{
		{ID: "", Seats: []string{"A1"}},
		{ID: "has:colon", Seats: []string{"A1"}},
		{ID: strings.Repeat("a", 17), Seats: []string{"A1"}},
		{ID: "s1"},
		{ID: "s1", Seats: []string{"A1", "A1"}},
		{ID: "s1", Seats: []string{"A.1"}},
		{ID: "s1", Seats: Grid(40, 26)},
	} {
		if s.Validate() == nil {
			t.Errorf("sale %q with %d seats is valid", s.ID, len(s.Seats))
		}
	}
	for _, c := range []struct {
		sale, order string
		seats       []string
		deadline    time.Time
	}{
		{"s1", "", []string{"A1"}, t0},
		{"s1", "o.1", []string{"A1"}, t0},
		{"s1", strings.Repeat("o", 25), []string{"A1"}, t0},
		{"s1", "o1", nil, t0},
		{"s1", "o1", Grid(1, 9), t0},
		{"s1", "o1", []string{"A1", "A1"}, t0},
		{"s1", "o1", []string{"A:1"}, t0},
		{"s1", "o1", []string{"A1"}, time.Time{}},
		{"s:1", "o1", []string{"A1"}, t0},
	} {
		if _, err := NewHold(c.sale, c.order, c.seats, c.deadline); err == nil {
			t.Errorf("hold %+v is valid", c)
		}
	}
	// The longest names fit in the ledger's IDs and notes.
	h := hold(t, strings.Repeat("s", maxSaleID), strings.Repeat("o", maxOrderID), t0, strings.Repeat("Z", maxSeatCode))
	for _, e := range append(h.holdEvents(), sellEvents(h.Sale, h.Order, 8)...) {
		if len(e.Transfer.ID) > ledger.MaxID || len(e.Transfer.Debit) > ledger.MaxID || len(e.Transfer.Note) > ledger.MaxNote {
			t.Fatalf("%+v is too long", e.Transfer)
		}
	}
	if id := sweepID(h.Sale, "s."+h.Seats[0], 1<<40); len(id) > ledger.MaxID {
		t.Fatalf("%s is too long", id)
	}
}

func TestOpen(t *testing.T) {
	inv := newInventory(t, ledger.NewMemory())
	start := time.Now()
	s := open(t, inv, "s1", Grid(20, 20))
	t.Logf("opened %d seats in %v", len(s.Seats), time.Since(start))
	tally := verify(t, inv, "s1")
	if !tally.Ready || tally.Capacity != 400 {
		t.Fatalf("tally %+v", tally)
	}
	counts(t, tally, 400, 0, 0)
	// Opening again changes nothing.
	open(t, inv, "s1", Grid(20, 20))
	counts(t, verify(t, inv, "s1"), 400, 0, 0)
	// A sale that never opened has nothing.
	if tally := verify(t, inv, "s2"); tally.Ready || tally.Capacity != 0 {
		t.Fatalf("tally %+v", tally)
	}
}

func TestHoldSellRelease(t *testing.T) {
	ctx := context.Background()
	inv := newInventory(t, ledger.NewMemory())
	open(t, inv, "s1", Grid(2, 5))
	a := hold(t, "s1", "a", t0, "A2", "A1")
	if a.Seats[0] != "A1" {
		t.Fatalf("seats not sorted: %v", a.Seats)
	}
	if err := inv.Hold(ctx, a); err != nil {
		t.Fatal(err)
	}
	if err := inv.Hold(ctx, a); err != nil {
		t.Fatalf("holding again: %v", err)
	}
	counts(t, verify(t, inv, "s1"), 8, 2, 0)

	// Another order wanting one of them gets none.
	var taken *TakenError
	if err := inv.Hold(ctx, hold(t, "s1", "b", t0, "A3", "A2", "B1")); !errors.As(err, &taken) || taken.Seat != "A2" {
		t.Fatalf("overlapping hold: %v", err)
	}
	counts(t, verify(t, inv, "s1"), 8, 2, 0)
	// The same order wanting anything else conflicts.
	for _, h := range []Hold{hold(t, "s1", "a", t0, "A1"), hold(t, "s1", "a", t0, "A1", "A3"), hold(t, "s1", "a", t0.Add(time.Second), "A1", "A2")} {
		if err := inv.Hold(ctx, h); !errors.Is(err, ErrConflict) {
			t.Fatalf("%+v: %v", h, err)
		}
	}
	if err := inv.Hold(ctx, hold(t, "s1", "c", t0, "Z9")); !errors.Is(err, ErrNotOpen) {
		t.Fatalf("unknown seat: %v", err)
	}
	if err := inv.Hold(ctx, hold(t, "s2", "c", t0, "A1")); !errors.Is(err, ErrNotOpen) {
		t.Fatalf("unknown sale: %v", err)
	}

	// Settling fewer or more seats than the order holds settles nothing.
	for _, wrong := range []Hold{hold(t, "s1", "a", t0, "A1"), hold(t, "s1", "a", t0, "A1", "A2", "A3")} {
		if err := inv.Release(ctx, wrong); !errors.Is(err, ErrNotHeld) {
			t.Fatalf("releasing %v: %v", wrong.Seats, err)
		}
		if err := inv.Sell(ctx, wrong); !errors.Is(err, ErrNotHeld) {
			t.Fatalf("selling %v: %v", wrong.Seats, err)
		}
	}
	counts(t, verify(t, inv, "s1"), 8, 2, 0)

	if err := inv.Sell(ctx, a); err != nil {
		t.Fatal(err)
	}
	if err := inv.Sell(ctx, a); err != nil {
		t.Fatalf("selling again: %v", err)
	}
	if err := inv.Release(ctx, a); !errors.Is(err, ErrSold) {
		t.Fatalf("releasing a sale: %v", err)
	}
	tally := verify(t, inv, "s1")
	counts(t, tally, 8, 0, 2)
	if tally.Seats["A1"] != Sold || tally.Seats["A2"] != Sold || tally.Seats["A3"] != Free {
		t.Fatalf("seats %v", tally.Seats)
	}

	b := hold(t, "s1", "b", t0, "A3", "B1")
	if err := inv.Hold(ctx, b); err != nil {
		t.Fatal(err)
	}
	if err := inv.Release(ctx, b); err != nil {
		t.Fatal(err)
	}
	if err := inv.Release(ctx, b); err != nil {
		t.Fatalf("releasing again: %v", err)
	}
	if err := inv.Sell(ctx, b); !errors.Is(err, ErrReleased) {
		t.Fatalf("selling a release: %v", err)
	}
	// Holding a released order again holds nothing: a new attempt is a new
	// order.
	if err := inv.Hold(ctx, b); err != nil {
		t.Fatal(err)
	}
	counts(t, verify(t, inv, "s1"), 8, 0, 2)
	if err := inv.Hold(ctx, hold(t, "s1", "c", t0, "A3", "B1")); err != nil {
		t.Fatalf("released seats: %v", err)
	}
	c := hold(t, "s1", "never", t0, "B5")
	if err := inv.Sell(ctx, c); !errors.Is(err, ErrNotHeld) {
		t.Fatalf("selling nothing: %v", err)
	}
	if err := inv.Release(ctx, c); !errors.Is(err, ErrNotHeld) {
		t.Fatalf("releasing nothing: %v", err)
	}
	counts(t, verify(t, inv, "s1"), 6, 2, 2)
}

// A refunded order's seats go back on sale and can be sold again.
func TestReturn(t *testing.T) {
	ctx := context.Background()
	inv := newInventory(t, ledger.NewMemory())
	open(t, inv, "s1", Grid(1, 4))
	a := hold(t, "s1", "a", t0, "A1", "A2")
	held := hold(t, "s1", "b", t0, "A3")
	released := hold(t, "s1", "c", t0, "A4")
	for _, h := range []Hold{a, held, released} {
		if err := inv.Hold(ctx, h); err != nil {
			t.Fatal(err)
		}
	}
	if err := inv.Sell(ctx, a); err != nil {
		t.Fatal(err)
	}
	if err := inv.Release(ctx, released); err != nil {
		t.Fatal(err)
	}
	for _, h := range []Hold{held, released, hold(t, "s1", "a", t0, "A1"), hold(t, "s1", "never", t0, "A1")} {
		if err := inv.Return(ctx, h); !errors.Is(err, ErrNotSold) {
			t.Fatalf("returning %s's %v: %v", h.Order, h.Seats, err)
		}
	}
	counts(t, verify(t, inv, "s1"), 1, 1, 2)

	for range 2 {
		if err := inv.Return(ctx, a); err != nil {
			t.Fatal(err)
		}
	}
	counts(t, verify(t, inv, "s1"), 3, 1, 0)

	// Sold again, to someone else, and returned again.
	d := hold(t, "s1", "d", t0, "A2", "A1")
	if err := inv.Hold(ctx, hold(t, "s1", "e", t0, "A1", "A3")); err == nil {
		t.Fatal("a held seat was held again")
	}
	if err := inv.Hold(ctx, d); err != nil {
		t.Fatal(err)
	}
	if err := inv.Sell(ctx, d); err != nil {
		t.Fatal(err)
	}
	counts(t, verify(t, inv, "s1"), 1, 1, 2)
	if err := inv.Return(ctx, d); err != nil {
		t.Fatal(err)
	}
	if err := inv.Sell(ctx, held); err != nil {
		t.Fatal(err)
	}
	tally := verify(t, inv, "s1")
	counts(t, tally, 3, 0, 1)
	if tally.Seats["A1"] != Free || tally.Seats["A3"] != Sold {
		t.Fatalf("seats %v", tally.Seats)
	}
	if err := inv.Close(ctx, "s1"); err != nil {
		t.Fatal(err)
	}
	if left, _ := ledger.ListAccountsOf(ctx, inv.ledger, SalePrefix("s1")); len(left) > 0 {
		t.Fatalf("%d accounts left after closing", len(left))
	}
}

func TestExpire(t *testing.T) {
	ctx := context.Background()
	l := ledger.NewMemory()
	inv := newInventory(t, l)
	open(t, inv, "s1", Grid(1, 6))
	open(t, inv, "s2", Grid(1, 6))
	// Someone else's pending transfer in the shared ledger is not touched.
	if _, err := l.Write(ctx, ledger.NewAccount("ses_x:cust", 0), ledger.NewAccount("ses_x:shop", 0),
		ledger.NewTransfer("ses_x:pay", "ses_x:cust", "ses_x:shop", 5, ledger.Pending, "n=1;exp=1")); err != nil {
		t.Fatal(err)
	}
	early := hold(t, "s1", "early", t0.Add(time.Minute), "A1", "A2")
	late := hold(t, "s1", "late", t0.Add(2*time.Minute), "A3")
	sold := hold(t, "s1", "sold", t0, "A4")
	other := hold(t, "s2", "early", t0.Add(time.Minute), "A1")
	for _, h := range []Hold{early, late, sold, other} {
		if err := inv.Hold(ctx, h); err != nil {
			t.Fatal(err)
		}
	}
	if err := inv.Sell(ctx, sold); err != nil {
		t.Fatal(err)
	}
	if n, err := inv.Expire(ctx, t0.Add(time.Minute-time.Millisecond)); err != nil || n != 0 {
		t.Fatalf("expired %d before any deadline: %v", n, err)
	}
	if n, err := inv.Expire(ctx, t0.Add(time.Minute)); err != nil || n != 2 {
		t.Fatalf("expired %d at the first deadline, want 2: %v", n, err)
	}
	counts(t, verify(t, inv, "s1"), 4, 1, 1)
	counts(t, verify(t, inv, "s2"), 6, 0, 0)
	if err := inv.Sell(ctx, early); !errors.Is(err, ErrReleased) {
		t.Fatalf("selling an expired hold: %v", err)
	}
	if err := inv.Hold(ctx, hold(t, "s1", "next", t0.Add(time.Hour), "A1")); err != nil {
		t.Fatalf("expired seat: %v", err)
	}
	// A hold past its deadline sells until it is released.
	if err := inv.Sell(ctx, late); err != nil {
		t.Fatal(err)
	}
	if n, err := inv.Expire(ctx, t0.Add(time.Hour)); err != nil || n != 1 {
		t.Fatalf("expired %d, want 1: %v", n, err)
	}
	counts(t, verify(t, inv, "s1"), 4, 0, 2)
	if a, _ := l.Query(ctx, ledger.Query{Kind: ledger.LookupTransfers, IDs: []string{"ses_x:pay"}}); a.Transfers[0].State != ledger.Open {
		t.Fatalf("someone else's hold: %+v", a.Transfers)
	}
}

// Selling and releasing a hold at the same time, by its order and by the
// expiry sweep: exactly one wins, and the order is sold or free whole.
func TestSellRacesRelease(t *testing.T) {
	ctx := context.Background()
	inv := newInventory(t, ledger.NewMemory())
	open(t, inv, "s1", Grid(10, 10))
	sold, released := 0, 0
	for round := 0; round < 20 && (sold == 0 || released == 0); round++ {
		var holds []Hold
		for i := range 50 {
			h := hold(t, "s1", fmt.Sprintf("r%d-%d", round, i), t0, fmt.Sprintf("%c%d", 'A'+i/5, 1+2*(i%5)), fmt.Sprintf("%c%d", 'A'+i/5, 2+2*(i%5)))
			if err := inv.Hold(ctx, h); err != nil {
				t.Fatal(err)
			}
			holds = append(holds, h)
		}
		won := make([]atomic.Int32, len(holds)) // sells that succeeded
		var wg sync.WaitGroup
		start := make(chan struct{})
		for i, h := range holds {
			for k := range 4 {
				wg.Go(func() {
					<-start
					var err error
					switch k {
					case 0, 1:
						if err = inv.Sell(ctx, h); err == nil {
							won[i].Add(1)
						} else if errors.Is(err, ErrReleased) {
							err = nil
						}
					case 2:
						if err = inv.Release(ctx, h); errors.Is(err, ErrSold) {
							err = nil
						}
					case 3:
						_, err = inv.Expire(ctx, t0)
					}
					if err != nil {
						t.Error(err)
					}
				})
			}
		}
		close(start)
		wg.Wait()
		tally := verify(t, inv, "s1")
		for i, h := range holds {
			for _, s := range h.Seats {
				if (tally.Seats[s] == Sold) != (won[i].Load() > 0) {
					t.Fatalf("seat %s of %s is %s after %d sells", s, h.Order, tally.Seats[s], won[i].Load())
				}
			}
			if won[i].Load() > 0 {
				sold++
			} else {
				released++
			}
		}
		if tally.Held != 0 {
			t.Fatalf("%d seats still held", tally.Held)
		}
		if err := inv.Close(ctx, "s1"); err != nil {
			t.Fatal(err)
		}
		open(t, inv, "s1", Grid(10, 10))
	}
	if sold == 0 || released == 0 {
		t.Fatalf("%d orders sold, %d released: no race", sold, released)
	}
	t.Logf("%d orders sold, %d released", sold, released)
}

// flaky loses some writes before the ledger sees them and some replies
// after it applied them.
type flaky struct {
	ledger.Ledger
	mu            sync.Mutex
	rng           *rand.Rand
	before, after float64
	lost          int
}

var errFlaky = errors.New("flaky: connection reset")

func (f *flaky) roll() float64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.rng.Float64()
}

func (f *flaky) Write(ctx context.Context, events ...ledger.Event) ([]ledger.Code, error) {
	r := f.roll()
	if r < f.before {
		return nil, errFlaky
	}
	codes, err := f.Ledger.Write(ctx, events...)
	if r < f.before+f.after {
		f.mu.Lock()
		f.lost++
		f.mu.Unlock()
		return nil, errFlaky
	}
	return codes, err
}

// Writes whose outcome is unknown are sent again: every call learns what
// happened, nothing happens twice.
func TestUnknownOutcomes(t *testing.T) {
	ctx := context.Background()
	mem := ledger.NewMemory()
	f := &flaky{Ledger: mem, rng: rand.New(rand.NewPCG(1, 2)), before: 0.2, after: 0.3}
	inv := newInventory(t, f)
	seats := Grid(3, 4)
	open(t, inv, "s1", seats)
	rng := rand.New(rand.NewPCG(3, 4))
	sold := map[string]string{}
	for i := range 400 {
		pick := rng.Perm(len(seats))[:1+rng.IntN(3)]
		var want []string
		for _, p := range pick {
			want = append(want, seats[p])
		}
		h := hold(t, "s1", fmt.Sprint("o", i), t0, want...)
		err := inv.Hold(ctx, h)
		var taken *TakenError
		switch {
		case errors.As(err, &taken):
			if sold[taken.Seat] == "" {
				// Nobody bought it, so only an open hold can have it.
				tally, _ := inv.Tally(ctx, "s1")
				if tally.Seats[taken.Seat] != Held {
					t.Fatalf("%s taken but %s", taken.Seat, tally.Seats[taken.Seat])
				}
			}
			continue
		case err != nil:
			t.Fatal(err)
		}
		switch rng.IntN(3) {
		case 0:
			if err := inv.Sell(ctx, h); err != nil {
				t.Fatal(err)
			}
			for _, s := range h.Seats {
				if sold[s] != "" {
					t.Fatalf("%s sold to %s and %s", s, sold[s], h.Order)
				}
				sold[s] = h.Order
			}
		case 1:
			if err := inv.Release(ctx, h); err != nil {
				t.Fatal(err)
			}
		}
		if len(sold) == len(seats) {
			break
		}
	}
	if _, err := inv.Expire(ctx, t0); err != nil {
		t.Fatal(err)
	}
	tally := verify(t, inv, "s1")
	counts(t, tally, len(seats)-len(sold), 0, len(sold))
	for s, st := range tally.Seats {
		if (st == Sold) != (sold[s] != "") {
			t.Fatalf("seat %s is %s, sold to %q", s, st, sold[s])
		}
	}
	if f.lost < 50 {
		t.Fatalf("only %d replies lost", f.lost)
	}
	if err := inv.Close(ctx, "s1"); err != nil {
		t.Fatal(err)
	}
	if s := mem.Sums(); s.Accounts != 0 || s.Transfers != 0 {
		t.Fatalf("left %+v", s)
	}
	t.Logf("%d replies lost, %d seats sold", f.lost, len(sold))
}

func TestUnknownWhenTheContextEnds(t *testing.T) {
	inv := newInventory(t, &flaky{Ledger: ledger.NewMemory(), rng: rand.New(rand.NewPCG(1, 1)), after: 1})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := inv.Open(ctx, Sale{ID: "s1", Seats: Grid(1, 2)}); !errors.Is(err, ErrUnknown) || !errors.Is(err, errFlaky) {
		t.Fatalf("got %v", err)
	}
}

func TestClose(t *testing.T) {
	ctx := context.Background()
	mem := ledger.NewMemory()
	inv := newInventory(t, mem)
	open(t, inv, "s1", Grid(4, 5))
	open(t, inv, "s2", Grid(1, 3))
	for i, seats := range [][]string{{"A1", "A2"}, {"B1"}, {"C1", "C2", "C3"}, {"D5"}} {
		h := hold(t, "s1", fmt.Sprint("o", i), t0, seats...)
		if err := inv.Hold(ctx, h); err != nil {
			t.Fatal(err)
		}
		if i%2 == 0 {
			if err := inv.Sell(ctx, h); err != nil {
				t.Fatal(err)
			}
		}
	}
	other := hold(t, "s2", "o1", t0, "A1")
	if err := inv.Hold(ctx, other); err != nil {
		t.Fatal(err)
	}
	counts(t, verify(t, inv, "s1"), 13, 2, 5)
	if err := inv.Close(ctx, "s1"); err != nil {
		t.Fatal(err)
	}
	if a, _ := ledger.ListAccountsOf(ctx, mem, SalePrefix("s1")); len(a) != 0 {
		t.Fatalf("left %d accounts", len(a))
	}
	if tr, _ := inv.Transfers(ctx, "s1"); len(tr) != 0 {
		t.Fatalf("left %d transfers", len(tr))
	}
	if err := inv.Close(ctx, "s1"); err != nil {
		t.Fatalf("closing again: %v", err)
	}
	if err := inv.Hold(ctx, hold(t, "s1", "late", t0, "A3")); !errors.Is(err, ErrNotOpen) {
		t.Fatalf("hold after close: %v", err)
	}
	// The other sale is untouched.
	counts(t, verify(t, inv, "s2"), 2, 1, 0)
	if err := inv.Sell(ctx, other); err != nil {
		t.Fatal(err)
	}
	if err := mem.Check(); err != nil {
		t.Fatal(err)
	}
}

// interloper holds a seat once while Close runs, as a buyer still in
// flight would: right after the first write that when picks, or before it.
type interloper struct {
	ledger.Ledger
	t      *testing.T
	inv    *Inventory
	when   func(ledger.Event) bool
	after  bool
	once   sync.Once
	purges int
	sweeps int
}

func (l *interloper) Write(ctx context.Context, events ...ledger.Event) ([]ledger.Code, error) {
	switch e := events[0]; {
	case e.Kind == ledger.Purge("").Kind:
		l.purges++
	case strings.Contains(e.Transfer.ID, ":x."):
		l.sweeps++
	}
	strike := func() {
		if l.when(events[0]) {
			l.once.Do(func() {
				if err := l.inv.Hold(ctx, hold(l.t, "s1", "late", t0.Add(time.Hour), "A2")); err != nil {
					panic(err)
				}
			})
		}
	}
	if !l.after {
		strike()
	}
	codes, err := l.Ledger.Write(ctx, events...)
	if l.after {
		strike()
	}
	return codes, err
}

func TestCloseStartsOverWhenAHoldLands(t *testing.T) {
	for _, c := range []struct {
		name           string
		when           func(ledger.Event) bool
		after          bool
		sweeps, purges int
	}{
		// The hold makes the sweep of its seat fail.
		{"before the sweep", func(e ledger.Event) bool { return strings.Contains(e.Transfer.ID, ":x.") }, false, 2, 1},
		// The hold comes after the releases and keeps its seat from being
		// swept, so the purge finds it.
		{"after the releases", func(e ledger.Event) bool { return strings.Contains(e.Transfer.ID, ":v.") }, true, 2, 2},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx := context.Background()
			mem := ledger.NewMemory()
			inv := newInventory(t, mem)
			open(t, inv, "s1", Grid(1, 3))
			if err := inv.Hold(ctx, hold(t, "s1", "early", t0, "A1")); err != nil {
				t.Fatal(err)
			}
			l := &interloper{Ledger: mem, t: t, inv: inv, when: c.when, after: c.after}
			if err := newInventory(t, l).Close(ctx, "s1"); err != nil {
				t.Fatal(err)
			}
			if s := mem.Sums(); l.sweeps != c.sweeps || l.purges != c.purges || s.Accounts != 0 || s.Transfers != 0 {
				t.Fatalf("%d sweeps, %d purges, left %+v", l.sweeps, l.purges, s)
			}
		})
	}
}

// TallyOf and CheckHolds catch inventories the ledger could not hold.
func TestChecksCatchBrokenInventories(t *testing.T) {
	ctx := context.Background()
	mem := ledger.NewMemory()
	inv := newInventory(t, mem)
	open(t, inv, "s1", Grid(1, 4))
	a, b := hold(t, "s1", "a", t0, "A1", "A2"), hold(t, "s1", "b", t0, "A3")
	for _, h := range []Hold{a, b} {
		if err := inv.Hold(ctx, h); err != nil {
			t.Fatal(err)
		}
	}
	if err := inv.Sell(ctx, a); err != nil {
		t.Fatal(err)
	}
	// c bought A4 and returned it.
	c := hold(t, "s1", "c", t0, "A4")
	for _, op := range []func(context.Context, Hold) error{inv.Hold, inv.Sell, inv.Return} {
		if err := op(ctx, c); err != nil {
			t.Fatal(err)
		}
	}
	accounts, _ := ledger.ListAccountsOf(ctx, mem, SalePrefix("s1"))
	transfers, _ := inv.Transfers(ctx, "s1")
	if _, err := TallyOf("s1", accounts); err != nil {
		t.Fatal(err)
	}
	if err := CheckHolds("s1", transfers); err != nil {
		t.Fatal(err)
	}
	find := func(id string) int {
		for i, a := range accounts {
			if a.ID == SalePrefix("s1")+id {
				return i
			}
		}
		t.Fatalf("no account %s", id)
		return -1
	}
	for name, mutate := range map[string]func([]ledger.Account){
		"seat funded twice": func(a []ledger.Account) { a[find("s.A4")].CreditsPosted = 3 },
		"return unsold":     func(a []ledger.Account) { a[find("s.A4")].DebitsPosted = 0 },
		"returned held":     func(a []ledger.Account) { a[find("s.A4")].DebitsPending = 1; a[find("s.A4")].DebitsPosted = 2 },
		"sold and held":     func(a []ledger.Account) { a[find("s.A1")].DebitsPending = 1 },
		"return lost":       func(a []ledger.Account) { a[find("sold")].DebitsPosted = 0 },
		"seat sold twice":   func(a []ledger.Account) { a[find("s.A1")].DebitsPosted = 2 },
		"seat without flag": func(a []ledger.Account) { a[find("s.A4")].Flags = 0 },
		"sold count":        func(a []ledger.Account) { a[find("sold")].CreditsPosted = 1 },
		"held count":        func(a []ledger.Account) { a[find("sold")].CreditsPending = 0 },
		"venue funding":     func(a []ledger.Account) { a[find("venue")].DebitsPosted = 5 },
		"booked count":      func(a []ledger.Account) { a[find("booked")].CreditsPosted = 1 },
		"seat missing":      func(a []ledger.Account) { a[find("s.A4")].ID = SalePrefix("s1") + "ready" },
		"stranger":          func(a []ledger.Account) { a[find("ready")].ID = SalePrefix("s1") + "extra" },
	} {
		broken := slices.Clone(accounts)
		mutate(broken)
		if _, err := TallyOf("s1", broken); err == nil {
			t.Errorf("%s: tally passes", name)
		}
	}
	// Pages read at different moments: the venue after an order of one
	// more seat was marked, the sold account before a seat was held. Only
	// SeatsOf takes them, counting the seats; but not a broken seat.
	skewed := slices.Clone(accounts)
	skewed[find("venue")].DebitsPosted++
	skewed[find("sold")].CreditsPending--
	if _, err := TallyOf("s1", skewed); err == nil {
		t.Error("tally takes accounts of different moments")
	}
	if got, err := SeatsOf("s1", skewed); err != nil || got.Free != 1 || got.Held != 1 || got.Sold != 2 || got.Capacity != 4 {
		t.Errorf("seats of different moments: %+v %v", got, err)
	}
	broken := slices.Clone(accounts)
	broken[find("s.A1")].DebitsPosted = 2
	if _, err := SeatsOf("s1", broken); err == nil {
		t.Error("seats takes a seat sold twice")
	}
	// The sale removed after its first page was read.
	if got, err := SeatsOf("s1", slices.Delete(slices.Clone(accounts), find("venue"), find("venue")+1)); err != nil || !got.Closing {
		t.Errorf("seats of a sale removed meanwhile: %+v %v", got, err)
	}
	seats := map[string]int{"a": 2, "b": 1, "c": 1}
	findTransfer := func(id string) int {
		for j, t := range transfers {
			if t.ID == id {
				return j
			}
		}
		t.Fatalf("no transfer %s", id)
		return -1
	}
	hold := func(order string, i int) int { return findTransfer(holdID("s1", order, seats[order], i)) }
	for name, mutate := range map[string]func([]ledger.Transfer) []ledger.Transfer{
		"order partly held": func(tr []ledger.Transfer) []ledger.Transfer { return slices.Delete(tr, hold("a", 1), hold("a", 1)+1) },
		"order partly sold": func(tr []ledger.Transfer) []ledger.Transfer { tr[hold("a", 1)].State = ledger.Open; return tr },
		"sold without sale": func(tr []ledger.Transfer) []ledger.Transfer { tr[hold("b", 0)].State = ledger.Posted; return tr },
		"two holds": func(tr []ledger.Transfer) []ledger.Transfer {
			tr[hold("b", 0)].Debit = tr[hold("a", 0)].Debit
			tr[hold("a", 0)].State = ledger.Open
			tr[hold("a", 1)].State = ledger.Open
			return slices.DeleteFunc(tr, func(t ledger.Transfer) bool { return strings.Contains(t.ID, ":p.") })
		},
		"one seat twice": func(tr []ledger.Transfer) []ledger.Transfer {
			tr[hold("a", 1)].Debit = tr[hold("a", 0)].Debit
			return tr
		},
		"two units": func(tr []ledger.Transfer) []ledger.Transfer { tr[hold("b", 0)].Amount = 2; return tr },
		"hold to elsewhere": func(tr []ledger.Transfer) []ledger.Transfer {
			tr[hold("b", 0)].Credit = SalePrefix("s1") + "venue"
			return tr
		},
		"settled twice": func(tr []ledger.Transfer) []ledger.Transfer {
			return append(tr, ledger.Transfer{ID: voidID("s1", "a", 2, 0), PendingID: holdID("s1", "a", 2, 0), Flags: ledger.VoidPending})
		},
		"deadline changed": func(tr []ledger.Transfer) []ledger.Transfer { tr[hold("a", 1)].Note = "exp=1"; return tr },
		"no marker": func(tr []ledger.Transfer) []ledger.Transfer {
			return slices.Delete(tr, findTransfer(markerID("s1", "b")), findTransfer(markerID("s1", "b"))+1)
		},
		"marker counts more": func(tr []ledger.Transfer) []ledger.Transfer {
			tr[findTransfer(markerID("s1", "a"))].Amount = 3
			return tr
		},
		"hold made later": func(tr []ledger.Transfer) []ledger.Transfer { tr[hold("a", 1)].Seq += 100; return tr },
		"return of a hold": func(tr []ledger.Transfer) []ledger.Transfer {
			r := tr[findTransfer(returnID("s1", "c", 1, 0))]
			r.ID, r.Credit = returnID("s1", "b", 1, 0), tr[hold("b", 0)].Debit
			return append(tr, r)
		},
		"returned twice": func(tr []ledger.Transfer) []ledger.Transfer {
			r := tr[findTransfer(returnID("s1", "c", 1, 0))]
			return append(tr, r)
		},
		"return elsewhere": func(tr []ledger.Transfer) []ledger.Transfer {
			tr[findTransfer(returnID("s1", "c", 1, 0))].Credit = tr[hold("b", 0)].Debit
			return tr
		},
		"sold seat held": func(tr []ledger.Transfer) []ledger.Transfer {
			// b holds A1 after a bought it, and a returned nothing.
			tr[hold("b", 0)].Debit = tr[hold("a", 0)].Debit
			return tr
		},
		"stranger": func(tr []ledger.Transfer) []ledger.Transfer {
			return append(tr, ledger.Transfer{ID: SalePrefix("s1") + "q.1"})
		},
	} {
		broken := mutate(slices.Clone(transfers))
		if err := CheckHolds("s1", broken); err == nil {
			t.Errorf("%s: check passes", name)
		}
	}
}
