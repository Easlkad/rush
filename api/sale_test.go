package api_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Easlkad/rush/api"
	"github.com/Easlkad/rush/fault"
	"github.com/Easlkad/rush/internal/stacktest"
	"github.com/Easlkad/rush/order"
)

// loader stands in for rush-load: it is busy the first time it is asked.
type loader struct {
	mu    sync.Mutex
	calls []string
}

func (l *loader) Load(ctx context.Context, sale string, buyers int) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.calls = append(l.calls, sale)
	if len(l.calls) == 1 {
		return errors.New("busy")
	}
	return nil
}

func (l *loader) asked() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.calls)
}

type closedOut struct {
	ID          string `json:"id"`
	Status      string `json:"status"`
	CloseReason string `json:"close_reason"`
	StartedBy   bool
	Sold        int               `json:"sold"`
	SeatMap     map[string]string `json:"seat_map"`
	Summary     *order.Report     `json:"summary"`
	Error       *struct {
		Code    string
		Sale    string
		ReadyAt time.Time `json:"ready_at"`
	}
}

func startSale(b buyer) (int, closedOut) {
	var out closedOut
	st := b.s.Do("POST", "/v1/sales", b.token, "", nil, &out)
	return st, out
}

// waitSale waits until the sale is in status.
func waitSale(t *testing.T, s *stacktest.Stack, id, status string) closedOut {
	t.Helper()
	var out closedOut
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if s.Do("GET", "/v1/sales/"+id, "", "", nil, &out); out.Status == status {
			return out
		}
	}
	t.Fatalf("sale %s is %s, not %s", id, out.Status, status)
	return out
}

// A visitor starts a sale, one at a time; virtual buyers are sent at it.
// It closes once sold out, once nobody comes, or when it is closed; its
// seats leave the ledger and its session settle, what it came to stays,
// and its orders are deleted later. The next sale waits for the cooldown.
func TestSaleLifecycle(t *testing.T) {
	cfg := stacktest.Config
	cfg.WatchEvery, cfg.IdleFor, cfg.Cooldown, cfg.KeepFor = 100*time.Millisecond, 2*time.Second, time.Second, 2*time.Second
	cfg.Venue = order.NewSale{Rows: 1, PerRow: 4, Price: 1000}
	l := &loader{}
	cfg.Loader, cfg.LoadBuyers = l, 7
	s := stacktest.Start(t, cfg)
	ctx := context.Background()
	b, c := newBuyer(t, s), newBuyer(t, s)

	var cur struct {
		Sale       *closedOut `json:"sale"`
		NextSaleAt *time.Time `json:"next_sale_at"`
	}
	if st := s.Do("GET", "/v1/sales/current", "", "", nil, &cur); st != 200 || cur.Sale != nil {
		t.Fatalf("current before any sale: %d %+v", st, cur)
	}
	if st := s.Do("POST", "/v1/sales", "", "", nil, nil); st != 401 {
		t.Fatalf("starting a sale without a buyer: %d", st)
	}
	st, sale := startSale(b)
	if st != 201 || sale.Status != order.SaleOpen {
		t.Fatalf("start: %d %+v", st, sale)
	}
	if st, again := startSale(c); st != 409 || again.Error.Code != "sale_under_way" || again.Error.Sale != sale.ID {
		t.Fatalf("a second sale at once: %d %+v", st, again)
	}
	if s.Do("GET", "/v1/sales/current", "", "", nil, &cur); cur.Sale == nil || cur.Sale.ID != sale.ID || cur.NextSaleAt != nil {
		t.Fatalf("current: %+v", cur)
	}
	for deadline := time.Now().Add(10 * time.Second); !slices.Equal(l.asked(), []string{sale.ID, sale.ID}); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("rush-load was asked %v", l.asked())
		}
	}

	// Sold out: it closes, nothing being under way.
	_, ob := b.order("b1", sale.ID, "A1", "A2")
	_, oc := c.order("c1", sale.ID, "A3", "A4")
	b.pay(ob.ID, "ok")
	time.Sleep(300 * time.Millisecond)
	if v := seats(t, s, sale.ID); v.Status != order.SaleOpen {
		t.Fatalf("closed while an order was held: %+v", v)
	}
	c.pay(oc.ID, "ok")
	closed := waitSale(t, s, sale.ID, order.SaleClosed)
	sum := closed.Summary
	if closed.CloseReason != order.ClosedSoldOut || sum == nil || !sum.Final || !sum.Clean || sum.Sold != 4 || sum.Kept != 2 ||
		closed.Sold != 4 || len(closed.SeatMap) != 4 || closed.SeatMap["A3"] != "sold" {
		t.Fatalf("closed: %+v %+v", closed, sum)
	}
	var rep order.Report
	if st := s.Do("GET", "/v1/sales/"+sale.ID+"/reconciliation", "", "", nil, &rep); st != 200 || !rep.Final || !rep.Clean {
		t.Fatalf("reconciliation of a closed sale: %d %+v", st, rep)
	}
	if _, err := s.SettleClient.Session(ctx, closed.Summary.Sale); err == nil {
		t.Error("the sale's session in settle took a request after the sale closed")
	}
	if tally, err := s.Inv.Tally(ctx, sale.ID); err != nil || len(tally.Seats) != 0 {
		t.Errorf("the sale is still in the ledger: %+v %v", tally, err)
	}
	if st, o := b.post(ob.ID, "refund", nil); st != 409 || o.code() != "sale_not_open" {
		t.Errorf("refund after the sale closed: %d %s", st, o.code())
	}
	if st, code := admit(s, b.get(ob.ID).Tickets[0].Code); st != 200 {
		t.Errorf("a ticket of a closed sale at the door: %d %s", st, code)
	}

	// The next waits for the cooldown.
	st, early := startSale(b)
	if st != 429 || early.Error.Code != "sale_cooldown" || time.Until(early.Error.ReadyAt) <= 0 {
		t.Fatalf("a sale within the cooldown: %d %+v", st, early)
	}
	if s.Do("GET", "/v1/sales/current", "", "", nil, &cur); cur.NextSaleAt == nil || cur.Sale.Status != order.SaleClosed {
		t.Fatalf("current in the cooldown: %+v", cur)
	}
	time.Sleep(time.Until(early.Error.ReadyAt) + 50*time.Millisecond)

	// Its orders go after KeepFor; the sale stays.
	for deadline := time.Now().Add(10 * time.Second); s.Do("GET", "/v1/orders/"+ob.ID, b.token, "", nil, nil) != 404; time.Sleep(50 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the closed sale's orders were not deleted")
		}
	}
	var purged *time.Time
	var left int
	if err := s.Pool.QueryRow(ctx, `SELECT purged_at, (SELECT count(*) FROM tickets WHERE sale_id = $1) + (SELECT count(*) FROM queue_entries
		WHERE sale_id = $1) + (SELECT count(*) FROM reconciliations WHERE sale_id = $1) FROM sales WHERE id = $1`, sale.ID).Scan(&purged, &left); err != nil ||
		purged == nil || left != 0 {
		t.Fatalf("purged %v, %d rows left: %v", purged, left, err)
	}

	// Nobody comes: it closes when idle.
	st, idle := startSale(c)
	if st != 201 {
		t.Fatalf("second sale: %d %+v", st, idle)
	}
	if closed := waitSale(t, s, idle.ID, order.SaleClosed); closed.CloseReason != order.ClosedIdle || !closed.Summary.Clean {
		t.Fatalf("idle sale: %+v", closed)
	}

	// Its time is up while an order is held: no new orders, and it closes
	// when the order ends.
	time.Sleep(cfg.Cooldown)
	st, third := startSale(b)
	if st != 201 {
		t.Fatalf("third sale: %d", st)
	}
	_, held := b.order("b3", third.ID, "A1")
	if _, err := s.Pool.Exec(ctx, `UPDATE sales SET ends_at = now() WHERE id = $1`, third.ID); err != nil {
		t.Fatal(err)
	}
	waitSale(t, s, third.ID, order.SaleClosing)
	if st, o := c.orderWith("", "c3", third.ID, "A2"); st != 409 || o.code() != "sale_not_open" {
		t.Fatalf("an order while closing: %d %+v", st, o)
	}
	var place struct{ Error *struct{ Code string } }
	if st := s.Do("POST", "/v1/sales/"+third.ID+"/queue", newBuyer(t, s).token, "", nil, &place); st != 409 {
		t.Fatalf("joining the line while closing: %d %+v", st, place)
	}
	time.Sleep(300 * time.Millisecond)
	if v := seats(t, s, third.ID); v.Status != order.SaleClosing || v.SeatMap["A1"] != "held" {
		t.Fatalf("closed with an order held: %+v", v)
	}
	b.post(held.ID, "cancel", nil)
	if closed := waitSale(t, s, third.ID, order.SaleClosed); closed.CloseReason != order.ClosedTime || !closed.Summary.Clean || closed.Sold != 0 {
		t.Fatalf("time up: %+v", closed)
	}
}

// A visitor breaks the webhook receiver and kills the ledger's leader in
// the middle of a sale: every order still ends right, learning its
// payment from settle meanwhile, and settle's webhooks come later.
func TestFaultsMidSale(t *testing.T) {
	cfg := stacktest.Config
	cfg.Venue = order.NewSale{Rows: 2, PerRow: 4, Price: 1000}
	s := stacktest.StartWith(t, cfg, stacktest.QueueConfig, api.Options{Webhooks: fault.NewWebhooks(8*time.Second, time.Second),
		ReconcileCooldown: time.Minute})
	b, c := newBuyer(t, s), newBuyer(t, s)
	st, sale := startSale(b)
	if st != 201 {
		t.Fatalf("start: %d", st)
	}

	var broke struct {
		BrokenUntil time.Time `json:"broken_until"`
		Error       *struct{ Code string }
	}
	if st := s.Do("POST", "/v1/faults/webhooks", "", "", map[string]string{"sale": sale.ID}, nil); st != 401 {
		t.Fatalf("breaking without a buyer: %d", st)
	}
	if st := s.Do("POST", "/v1/faults/webhooks", b.token, "", map[string]string{"sale": sale.ID}, &broke); st != 200 || time.Until(broke.BrokenUntil) <= 0 {
		t.Fatalf("break: %d %+v", st, broke)
	}
	if st := s.Do("POST", "/v1/faults/webhooks", c.token, "", map[string]string{"sale": sale.ID}, &broke); st != 429 || broke.Error.Code != "fault_cooldown" {
		t.Fatalf("a second break: %d %+v", st, broke)
	}
	var hooks struct {
		Receiver string `json:"receiver"`
		Total    int    `json:"total"`
		Data     []struct {
			Type    string `json:"type"`
			Payment string `json:"payment"`
			Order   string `json:"order"`
		} `json:"data"`
	}
	if s.Do("GET", "/v1/sales/"+sale.ID+"/webhooks", "", "", nil, &hooks); hooks.Receiver != "broken" {
		t.Fatalf("webhooks: %+v", hooks)
	}
	_, o := b.order("b1", sale.ID, "A1", "A2")
	b.pay(o.ID, "ok")
	paid := b.wait(o.ID, order.Confirmed)
	if !strings.Contains(paid.timeline(), "succeeded, learned by asking settle") || strings.Contains(paid.timeline(), "webhook") {
		t.Fatalf("paid while the receiver was broken: %s", paid.timeline())
	}
	// settle sends the webhooks again once it works.
	for deadline := time.Now().Add(45 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		s.Do("GET", "/v1/sales/"+sale.ID+"/webhooks", "", "", nil, &hooks)
		if hooks.Total > 0 && hooks.Receiver == "ok" && hooks.Data[0].Order == o.ID && hooks.Data[0].Payment == paid.PaymentID {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("settle's webhook did not come again: %+v", hooks)
		}
	}
	if !strings.Contains(b.get(o.ID).timeline(), "webhook payment.succeeded, signature verified") {
		t.Fatalf("the late webhook is not in the timeline: %s", b.get(o.ID).timeline())
	}

	// Kill the leader with orders under way.
	var orders []string
	for i, seats := range [][]string{{"A3"}, {"A4", "B1"}, {"B2"}} {
		buyer := []buyer{b, c, c}[i]
		_, o := buyer.order("k"+seats[0], sale.ID, seats...)
		buyer.pay(o.ID, []string{"bank_slow", "ok", "declined"}[i])
		orders = append(orders, o.ID)
	}
	var kill struct {
		KilledNode int `json:"killed_node"`
		Term       int `json:"term"`
		Error      *struct{ Code string }
	}
	if st := s.Do("POST", "/v1/faults/ledger-leader", b.token, "", nil, &kill); st != 200 || kill.KilledNode == 0 {
		t.Fatalf("kill: %d %+v", st, kill)
	}
	if st := s.Do("POST", "/v1/faults/ledger-leader", c.token, "", nil, &kill); st != 429 && st != 409 {
		t.Fatalf("a second kill at once: %d %+v", st, kill)
	}
	var ledger struct {
		Nodes []struct {
			ID      int    `json:"id"`
			Up      bool   `json:"up"`
			Process string `json:"process"`
		} `json:"nodes"`
	}
	if s.Do("GET", "/v1/ledger", "", "", nil, &ledger); len(ledger.Nodes) != 3 {
		t.Fatalf("ledger: %+v", ledger)
	}
	for _, id := range orders {
		buyer := c
		if id == orders[0] {
			buyer = b
		}
		buyer.wait(id, order.Confirmed, order.Failed)
	}
	_, o = c.order("after", sale.ID, "B3")
	c.pay(o.ID, "ok")
	c.wait(o.ID, order.Confirmed)

	s.WaitSettled(sale.ID, 30*time.Second)
	summary := s.Check(sale.ID)
	if summary[order.Confirmed] != 4 || summary[order.Failed] != 1 {
		t.Fatalf("orders: %v", summary)
	}
	var rep order.Report
	if st := s.Do("POST", "/v1/sales/"+sale.ID+"/reconciliation", b.token, "", nil, &rep); st != 200 || !rep.Clean || rep.Sold != 6 {
		t.Fatalf("reconcile now: %d %+v", st, rep)
	}
	if st := s.Do("POST", "/v1/sales/"+sale.ID+"/reconciliation", c.token, "", nil, nil); st != 429 {
		t.Fatalf("reconcile again at once: %d", st)
	}
}
