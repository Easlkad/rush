package api_test

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Easlkad/rush/api"
	"github.com/Easlkad/rush/internal/stacktest"
	"github.com/Easlkad/rush/order"
)

type ticketOut struct {
	ID        string     `json:"id"`
	Seat      string     `json:"seat"`
	Code      string     `json:"code"`
	UsedAt    *time.Time `json:"used_at"`
	RevokedAt *time.Time `json:"revoked_at"`
}

type orderOut struct {
	ID        string    `json:"id"`
	Sale      string    `json:"sale"`
	Seats     []string  `json:"seats"`
	Amount    int64     `json:"amount"`
	Deadline  time.Time `json:"deadline"`
	Status    string    `json:"status"`
	Reason    string    `json:"reason"`
	Scenario  string    `json:"scenario"`
	PaymentID string    `json:"payment_id"`
	Timeline  []struct {
		Status string `json:"status"`
		Detail string `json:"detail"`
	} `json:"timeline"`
	Tickets []ticketOut `json:"tickets"`
	Error   *struct {
		Code  string    `json:"code"`
		Seat  string    `json:"seat"`
		Order *orderOut `json:"order"`
	} `json:"error"`
}

func (o orderOut) code() string {
	if o.Error == nil {
		return ""
	}
	return o.Error.Code
}

func (o orderOut) timeline() string {
	var b strings.Builder
	for _, e := range o.Timeline {
		fmt.Fprintf(&b, "%s %s; ", e.Status, e.Detail)
	}
	return b.String()
}

type saleOut struct {
	ID            string            `json:"id"`
	Status        string            `json:"status"`
	SettleSession string            `json:"settle_session"`
	Capacity      int               `json:"capacity"`
	Free          int               `json:"free"`
	Held          int               `json:"held"`
	Sold          int               `json:"sold"`
	SeatMap       map[string]string `json:"seat_map"`
}

func openSale(t *testing.T, s *stacktest.Stack, rows, perRow int) string {
	t.Helper()
	var sale saleOut
	body := map[string]any{"title": "The Paper Lanterns", "venue": "Hall Nine", "rows": rows, "per_row": perRow, "price": 4500}
	if st := s.Do("POST", "/v1/sales", "nope", "", body, nil); st != 401 {
		t.Fatalf("opening a sale without the admin token: %d", st)
	}
	if st := s.Do("POST", "/v1/sales", stacktest.AdminToken, "", body, &sale); st != 201 || sale.Status != "open" || sale.SettleSession == "" {
		t.Fatalf("opening a sale: %d %+v", st, sale)
	}
	return sale.ID
}

func seats(t *testing.T, s *stacktest.Stack, sale string) saleOut {
	t.Helper()
	var v saleOut
	if st := s.Do("GET", "/v1/sales/"+sale, "", "", nil, &v); st != 200 {
		t.Fatalf("sale: %d", st)
	}
	return v
}

type buyer struct {
	s     *stacktest.Stack
	t     *testing.T
	token string
	// entries has the buyer's entry of each sale it was let into.
	entries *sync.Map
}

func newBuyer(t *testing.T, s *stacktest.Stack) buyer {
	t.Helper()
	var out struct{ Token string }
	if st := s.Do("POST", "/v1/buyers", "", "", nil, &out); st != 201 || !strings.HasPrefix(out.Token, "rush_buyer_") {
		t.Fatalf("new buyer: %d %+v", st, out)
	}
	return buyer{s: s, t: t, token: out.Token, entries: &sync.Map{}}
}

// entry lets the buyer into the sale, the first time; there is none for a
// sale that is not.
func (b buyer) entry(sale string) string {
	if e, ok := b.entries.Load(sale); ok {
		return e.(string)
	}
	if st := b.s.Do("GET", "/v1/sales/"+sale, "", "", nil, nil); st == 404 {
		return ""
	}
	e := b.s.Enter(b.token, sale)
	b.entries.Store(sale, e)
	return e
}

func (b buyer) order(key, sale string, seats ...string) (int, orderOut) {
	return b.orderWith(b.entry(sale), key, sale, seats...)
}

func (b buyer) orderWith(entry, key, sale string, seats ...string) (int, orderOut) {
	var o orderOut
	h := map[string]string{api.EntryHeader: entry}
	if key != "" {
		h["Idempotency-Key"] = key
	}
	st := b.s.DoWith("POST", "/v1/orders", b.token, h, map[string]any{"sale": sale, "seats": seats}, &o)
	if o.Error != nil && o.Error.Order != nil {
		o.ID, o.Status, o.Reason = o.Error.Order.ID, o.Error.Order.Status, o.Error.Order.Reason
	}
	return st, o
}

func (b buyer) post(id, action string, body any) (int, orderOut) {
	var o orderOut
	st := b.s.Do("POST", "/v1/orders/"+id+"/"+action, b.token, "", body, &o)
	return st, o
}

func (b buyer) pay(id, scenario string) (int, orderOut) {
	return b.post(id, "pay", map[string]string{"scenario": scenario})
}

func (b buyer) get(id string) orderOut {
	var o orderOut
	if st := b.s.Do("GET", "/v1/orders/"+id, b.token, "", nil, &o); st != 200 {
		b.t.Errorf("order %s: %d", id, st)
	}
	return o
}

// wait waits until the order is in one of statuses.
func (b buyer) wait(id string, statuses ...string) orderOut {
	b.t.Helper()
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(25 * time.Millisecond) {
		o := b.get(id)
		if slices.Contains(statuses, o.Status) {
			return o
		}
		if time.Now().After(deadline) {
			b.t.Fatalf("order %s is %s (%s), want %v: %s", id, o.Status, o.Reason, statuses, o.timeline())
		}
	}
}

func admit(s *stacktest.Stack, code string) (int, string) {
	var out struct {
		Admitted bool
		Error    *struct{ Code string }
	}
	st := s.Do("POST", "/v1/tickets/admit", "", "", map[string]string{"code": code}, &out)
	if out.Error != nil {
		return st, out.Error.Code
	}
	return st, ""
}

func TestOrders(t *testing.T) {
	s := stacktest.Start(t, stacktest.Config)
	sale := openSale(t, s, 3, 10)
	if v := seats(t, s, sale); v.Capacity != 30 || v.Free != 30 || v.SeatMap["C10"] != "free" {
		t.Fatalf("a new sale: %+v", v)
	}
	a, b, c := newBuyer(t, s), newBuyer(t, s), newBuyer(t, s)
	if st := s.Do("POST", "/v1/orders", "rush_buyer_nobody", "k", map[string]any{"sale": sale, "seats": []string{"A1"}}, nil); st != 401 {
		t.Fatalf("an order with an unknown token: %d", st)
	}

	// Making an order holds its seats, once per key.
	st, a1 := a.order("a1", sale, "A2", "A1")
	if st != 201 || a1.Status != order.Held || a1.Amount != 9000 || fmt.Sprint(a1.Seats) != "[A1 A2]" {
		t.Fatalf("an order: %d %+v", st, a1)
	}
	if st, again := a.order("a1", sale, "A1", "A2"); st != 200 || again.ID != a1.ID {
		t.Fatalf("the same order again: %d %+v", st, again)
	}
	if st, o := a.order("a1", sale, "A1"); st != 422 || o.code() != "idempotency_key_reused" {
		t.Fatalf("the key for another order: %d %+v", st, o)
	}
	for _, bad := range []struct {
		key   string
		sale  string
		seats []string
	}{{"", sale, []string{"A3"}}, {"x", sale, nil}, {"x", sale, []string{"A3", "A3"}}, {"x", sale, []string{"Z1"}},
		{"x", "nosuchsale", []string{"A3"}}, {"x", sale, []string{"A3", "A4", "A5", "A6", "A7"}}} {
		if st, o := a.order(bad.key, bad.sale, bad.seats...); st != 400 {
			t.Errorf("order %+v: %d %+v", bad, st, o)
		}
	}

	// A seat someone holds is not to be had.
	st, b1 := b.order("b1", sale, "A3", "A2")
	if st != 409 || b1.code() != "seat_taken" || b1.Error.Seat != "A2" || b1.Status != order.Rejected {
		t.Fatalf("a taken seat: %d %+v", st, b1)
	}
	if st, o := b.pay(b1.ID, "ok"); st != 409 || o.code() != "invalid_state" {
		t.Fatalf("paying a rejected order: %d %+v", st, o)
	}
	if st, _ := a.pay(b1.ID, "ok"); st != 404 {
		t.Fatalf("paying someone else's order: %d", st)
	}

	// Four seats a buyer, however the orders come.
	if st, o := a.order("a2", sale, "A3", "A4"); st != 201 {
		t.Fatalf("%d %+v", st, o)
	}
	if st, o := a.order("a3", sale, "A5"); st != 409 || o.code() != "seat_limit" {
		t.Fatalf("a fifth seat: %d %+v", st, o)
	}
	c.entry(sale)
	var mu sync.Mutex
	var wg sync.WaitGroup
	got := map[int]int{}
	for i := range 8 {
		wg.Go(func() {
			st, _ := c.order(fmt.Sprint("c", i), sale, fmt.Sprint("B", i+1))
			mu.Lock()
			got[st]++
			mu.Unlock()
		})
	}
	// The same order sent ten times at once is made once.
	ids := map[string]bool{}
	d := newBuyer(t, s)
	d.entry(sale)
	for range 10 {
		wg.Go(func() {
			_, o := d.order("same", sale, "C1", "C2")
			mu.Lock()
			ids[o.ID+" "+o.Status] = true
			mu.Unlock()
		})
	}
	wg.Wait()
	if got[201] != 4 || got[409] != 4 {
		t.Fatalf("eight orders of one seat at once: %v", got)
	}
	if len(ids) != 1 {
		t.Fatalf("one order sent ten times at once: %v", ids)
	}
	if v := seats(t, s, sale); v.Held != 4+4+2 || v.Free != 20 {
		t.Fatalf("held %d free %d", v.Held, v.Free)
	}

	// Paying sells the seats and issues the tickets.
	if st, o := a.pay(a1.ID, "no_such_scenario"); st != 400 {
		t.Fatalf("a made-up scenario: %d %+v", st, o)
	}
	if st, o := a.pay(a1.ID, "ok"); st != 202 || o.Status != order.Paying {
		t.Fatalf("paying: %d %+v", st, o)
	}
	if st, o := a.pay(a1.ID, "ok"); st != 202 {
		t.Fatalf("paying again: %d %+v", st, o)
	}
	if st, o := a.pay(a1.ID, "declined"); st != 409 {
		t.Fatalf("paying again otherwise: %d %+v", st, o)
	}
	a1 = a.wait(a1.ID, order.Confirmed, order.Failed)
	if a1.Status != order.Confirmed || len(a1.Tickets) != 2 || a1.PaymentID == "" {
		t.Fatalf("paid: %+v", a1)
	}
	if !strings.Contains(a1.timeline(), "signature verified") {
		t.Errorf("no webhook in the timeline: %s", a1.timeline())
	}
	if v := seats(t, s, sale); v.SeatMap["A1"] != "sold" || v.SeatMap["A2"] != "sold" || v.Sold != 2 {
		t.Fatalf("after a sale: %+v", v)
	}
	if st, o := a.post(a1.ID, "cancel", nil); st != 409 {
		t.Fatalf("cancelling a confirmed order: %d %+v", st, o)
	}

	// A ticket gets in once; a forged one never.
	code := a1.Tickets[0].Code
	if st, e := admit(s, code); st != 200 || e != "" {
		t.Fatalf("admitting: %d %s", st, e)
	}
	if st, e := admit(s, code); st != 409 || e != "ticket_already_used" {
		t.Fatalf("admitting twice: %d %s", st, e)
	}
	id, mac, _ := strings.Cut(code, "~")
	for _, forged := range []string{id, strings.Replace(id, "A1", "A3", 1) + "~" + mac, code[:len(code)-1] + "Q"} {
		if st, e := admit(s, forged); st != 404 || e != "not_a_ticket" {
			t.Fatalf("admitting %q: %d %s", forged, st, e)
		}
	}
	if st, o := a.post(a1.ID, "refund", nil); st != 409 || o.code() != "ticket_used" {
		t.Fatalf("refunding a used ticket: %d %+v", st, o)
	}

	// A refund revokes the tickets and puts the seats back on sale.
	a2 := a.get(a.orderID(t, "a2", sale, "A3", "A4"))
	if _, o := a.pay(a2.ID, "ok"); o.Status != order.Paying {
		t.Fatalf("%+v", o)
	}
	a2 = a.wait(a2.ID, order.Confirmed)
	if st, o := a.post(a2.ID, "refund", nil); st != 202 || o.Status != order.Refunding {
		t.Fatalf("refunding: %d %+v", st, o)
	}
	if st, o := a.post(a2.ID, "refund", nil); st != 202 {
		t.Fatalf("refunding again: %d %+v", st, o)
	}
	a2 = a.wait(a2.ID, order.Refunded, order.Confirmed)
	if a2.Status != order.Refunded || a2.Reason != order.ReasonRequested || a2.Tickets[0].RevokedAt == nil {
		t.Fatalf("refunded: %+v", a2)
	}
	if st, e := admit(s, a2.Tickets[0].Code); st != 409 || e != "ticket_revoked" {
		t.Fatalf("admitting a refunded ticket: %d %s", st, e)
	}
	if v := seats(t, s, sale); v.SeatMap["A3"] != "free" || v.SeatMap["A4"] != "free" {
		t.Fatalf("after a refund: %+v", v.SeatMap)
	}
	// Someone else buys a refunded seat; the refunded buyer has room again.
	_, b2 := b.order("b2", sale, "A3")
	if b2.Status != order.Held {
		t.Fatalf("a refunded seat: %+v", b2)
	}
	if st, o := a.order("a4", sale, "A4", "A5"); st != 201 {
		t.Fatalf("an order after a refund: %d %+v", st, o)
	}

	// A declined payment fails the order and frees its seats.
	b.pay(b2.ID, "declined")
	if b2 = b.wait(b2.ID, order.Failed, order.Confirmed); b2.Status != order.Failed || b2.Reason != "card_declined" && b2.Reason != "declined" {
		t.Fatalf("declined: %+v: %s", b2, b2.timeline())
	}
	if v := seats(t, s, sale); v.SeatMap["A3"] != "free" {
		t.Fatalf("after a decline: %+v", v.SeatMap)
	}

	// Cancelling frees the seats at once.
	e := newBuyer(t, s)
	_, c1 := e.order("e1", sale, "C5")
	if st, o := e.post(c1.ID, "cancel", nil); st != 200 || o.Status != order.Cancelled {
		t.Fatalf("cancelling: %d %+v", st, o)
	}
	if st, o := e.pay(c1.ID, "ok"); st != 409 {
		t.Fatalf("paying a cancelled order: %d %+v", st, o)
	}
	if v := seats(t, s, sale); v.SeatMap["C5"] != "free" {
		t.Fatalf("after a cancel: %+v", v.SeatMap)
	}

	// Everything else is given up; then it all adds up.
	for _, bb := range []buyer{a, b, c, d} {
		var list struct{ Data []orderOut }
		s.Do("GET", "/v1/orders", bb.token, "", nil, &list)
		for _, o := range list.Data {
			if o.Status == order.Held {
				bb.post(o.ID, "cancel", nil)
			}
		}
	}
	s.WaitSettled(sale, 30*time.Second)
	t.Logf("%v", s.Check(sale))
}

func (b buyer) orderID(t *testing.T, key, sale string, seats ...string) string {
	t.Helper()
	_, o := b.order(key, sale, seats...)
	if o.ID == "" {
		t.Fatalf("no order for %s", key)
	}
	return o.ID
}

// A hold lasts until its deadline: unpaid, it expires; paid too late, the
// payment is refunded and the seats are someone else's.
func TestReservationExpires(t *testing.T) {
	cfg := stacktest.Config
	cfg.Reservation = 3 * time.Second
	// The slow order's payment is held back until after its deadline.
	var mu sync.Mutex
	var slowID string
	var slowUntil time.Time
	cfg.Crash = func(point, id string) error {
		mu.Lock()
		defer mu.Unlock()
		if point == "rush.pay.charge:before" && id == slowID && time.Now().Before(slowUntil) {
			return fmt.Errorf("held back")
		}
		return nil
	}
	s := stacktest.Start(t, cfg)
	sale := openSale(t, s, 1, 4)
	a, b := newBuyer(t, s), newBuyer(t, s)

	_, unpaid := a.order("unpaid", sale, "A1")
	if unpaid = a.wait(unpaid.ID, order.Expired); unpaid.Reason != order.ReasonExpired {
		t.Fatalf("expired: %+v", unpaid)
	}
	if st, o := a.pay(unpaid.ID, "ok"); st != 409 {
		t.Fatalf("paying an expired order: %d %+v", st, o)
	}

	_, slow := a.order("slow", sale, "A2")
	mu.Lock()
	slowID, slowUntil = slow.ID, slow.Deadline.Add(time.Second)
	mu.Unlock()
	if st, o := a.pay(slow.ID, "ok"); st != 202 || o.Status != order.Paying {
		t.Fatalf("paying: %d %+v", st, o)
	}
	// The seat is b's to buy. On a busy machine b's own payment may take
	// longer than the reservation too: b then holds it again and pays again.
	late := 0
	for {
		var taken orderOut
		for deadline := time.Now().Add(10 * time.Second); taken.Status != order.Held; time.Sleep(20 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("the late order's seat never came free: %+v", taken)
			}
			_, taken = b.order(fmt.Sprint("b", time.Now().UnixNano()), sale, "A2")
		}
		b.pay(taken.ID, "ok")
		if late == 0 {
			slow = a.wait(slow.ID, order.Refunded, order.Confirmed)
			if slow.Status != order.Refunded || slow.Reason != order.ReasonLatePayment || len(slow.Tickets) != 0 {
				t.Fatalf("paid too late: %+v: %s", slow, slow.timeline())
			}
			if !strings.Contains(slow.timeline(), "released before the payment") {
				t.Errorf("timeline: %s", slow.timeline())
			}
		}
		taken = b.wait(taken.ID, order.Confirmed, order.Refunded)
		if taken.Status == order.Confirmed {
			break
		}
		if late++; taken.Reason != order.ReasonLatePayment || late == 5 {
			t.Fatalf("the seat's next buyer: %+v: %s", taken, taken.timeline())
		}
		t.Logf("b paid too late, %d times", late)
	}
	s.WaitSettled(sale, 30*time.Second)
	sum := s.Check(sale)
	if sum[order.Confirmed] != 1 || sum[order.Refunded] != 1+late {
		t.Fatalf("%v", sum)
	}
}

// Buyers fight over few seats while every saga step crashes now and then,
// before or after doing its work, settle's webhooks are often lost, and
// rush's workers, the ledger's leader and settle itself are stopped and
// started again. When it is over, no seat was sold twice, no payment made
// twice, every hold was released or sold, and orders, inventory, tickets
// and payments agree.
func TestCrashes(t *testing.T) {
	if testing.Short() {
		t.Skip("long")
	}
	cfg := stacktest.Config
	cfg.Reservation = 6 * time.Second
	var mu sync.Mutex
	rng := rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), 1))
	chance := func(p float64) bool {
		mu.Lock()
		defer mu.Unlock()
		return rng.Float64() < p
	}
	crashes := map[string]int{}
	cfg.Crash = func(point, id string) error {
		if !chance(0.15) {
			return nil
		}
		mu.Lock()
		crashes[point]++
		mu.Unlock()
		return fmt.Errorf("crash at %s", point)
	}
	s := stacktest.Start(t, cfg)
	sale := openSale(t, s, 6, 5)
	s.SetDropHook(func() bool { return chance(0.3) })

	done := make(chan struct{})
	var chaos sync.WaitGroup
	chaos.Go(func() {
		pause := func(d time.Duration) bool {
			select {
			case <-done:
				return false
			case <-time.After(d):
				return true
			}
		}
		if !pause(time.Second) {
			return
		}
		s.StopWorkers()
		pause(time.Second)
		s.StartWorkers()
		if !pause(time.Second) {
			return
		}
		leader := s.Ledger.Leader()
		s.Ledger.StopNode(leader)
		pause(time.Second)
		s.Ledger.StartNode(leader)
		if !pause(time.Second) {
			return
		}
		s.Settle.Stop()
		pause(2 * time.Second)
		s.Settle.Start()
	})

	var wg sync.WaitGroup
	var statsMu sync.Mutex
	stats := map[string]int{}
	count := func(what string) {
		statsMu.Lock()
		stats[what]++
		statsMu.Unlock()
	}
	for i := range 18 {
		b := newBuyer(t, s)
		b.entry(sale)
		mu.Lock()
		rng := rand.New(rand.NewPCG(rng.Uint64(), uint64(i)))
		mu.Unlock()
		wg.Go(func() {
			for n := range 3 {
				var seats []string
				for range 1 + rng.IntN(2) {
					seat := fmt.Sprintf("%c%d", 'A'+rng.IntN(6), 1+rng.IntN(5))
					if !slices.Contains(seats, seat) {

						seats = append(seats, seat)
					}
				}
				key := fmt.Sprintf("k%d-%d", i, n)
				var o orderOut
				var st int
				for deadline := time.Now().Add(15 * time.Second); ; time.Sleep(50 * time.Millisecond) {
					// A buyer whose answer was lost asks again, at once.
					if chance(0.3) {
						go b.order(key, sale, seats...)
					}
					if st, o = b.order(key, sale, seats...); st != 202 && st != 0 || time.Now().After(deadline) {
						break
					}
				}
				if o.Status != order.Held {
					count(fmt.Sprint("order ", st, " ", o.code()))
					continue
				}
				var scenario string
				switch r := rng.Float64(); {
				case r < 0.1:
					count("left to expire")
					continue
				case r < 0.2:
					b.post(o.ID, "cancel", nil)
					count("cancelled")
					continue
				case r < 0.6:
					scenario = "ok"
				case r < 0.75:
					scenario = "declined"
				case r < 0.9:
					scenario = "bank_slow"
				default:
					scenario = "bank_timeout"
				}
				st, p := b.pay(o.ID, scenario)
				count(fmt.Sprint("pay ", scenario, " ", st, " ", p.code()))
				if st != 202 {
					continue
				}
				final := b.settle(o.ID)
				if final.Status == order.Confirmed && chance(0.3) {
					st, _ := b.post(o.ID, "refund", nil)
					count(fmt.Sprint("refund ", st))
				}
			}
		})
	}
	wg.Wait()
	close(done)
	chaos.Wait()
	s.SetDropHook(nil)
	s.WaitSettled(sale, 2*time.Minute)
	summary := s.Check(sale)
	t.Logf("orders %v", summary)
	t.Logf("buyers %v", stats)
	t.Logf("crashes %v", crashes)
	if summary[order.Confirmed] == 0 || summary[order.Failed] == 0 || len(crashes) < 10 {
		t.Errorf("too little happened")
	}
}

// settle waits, without failing, until the order has ended.
func (b buyer) settle(id string) orderOut {
	for deadline := time.Now().Add(90 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		o := b.get(id)
		if slices.Contains(stacktest.Done, o.Status) || time.Now().After(deadline) {
			return o
		}
	}
}
