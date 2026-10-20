package api_test

import (
	"testing"
	"time"

	"github.com/Easlkad/rush/api"
	"github.com/Easlkad/rush/internal/stacktest"
	"github.com/Easlkad/rush/queue"
	"github.com/Easlkad/throttle"
)

type placeOut struct {
	Number      int64     `json:"number"`
	Ahead       int64     `json:"ahead"`
	Waiting     int64     `json:"waiting"`
	LetIn       int64     `json:"let_in"`
	Status      string    `json:"status"`
	AdmittedAt  time.Time `json:"admitted_at"`
	Entry       string    `json:"entry"`
	ExpiresAt   time.Time `json:"expires_at"`
	PollAfterMS int64     `json:"poll_after_ms"`
	Free        *int      `json:"free"`
	Held        *int      `json:"held"`
	Error       *struct {
		Code string `json:"code"`
	} `json:"error"`
}

func (b buyer) queue(method, sale string) (int, placeOut) {
	var p placeOut
	st := b.s.Do(method, "/v1/sales/"+sale+"/queue", b.token, "", nil, &p)
	return st, p
}

// A sale's waiting room lets buyers in one by one, in the order they
// came; only a buyer let in makes orders, and only for a while.
func TestWaitingRoom(t *testing.T) {
	qcfg := queue.Config{Rate: 2, Burst: 1, EntryTTL: 2 * time.Second, AdvanceEvery: 10 * time.Millisecond}
	s := stacktest.StartWith(t, stacktest.Config, qcfg,
		api.Options{PerBuyer: &throttle.TokenBucket{Capacity: 6, Rate: throttle.PerSecond(3)}})
	sale := openSale(t, s, 2, 10)
	a, b, c := newBuyer(t, s), newBuyer(t, s), newBuyer(t, s)

	if st, p := a.queue("GET", sale); st != 404 || p.Error == nil || p.Error.Code != "not_in_line" {
		t.Fatalf("asking about a line not joined: %d %+v", st, p)
	}
	if st, _ := a.queue("POST", "nosuchsale"); st != 404 {
		t.Fatalf("joining no sale's line: %d", st)
	}
	st, pa := a.queue("POST", sale)
	if st != 201 || pa.Number != 1 || pa.Status != queue.Admitted || pa.Entry == "" || pa.Free == nil || *pa.Free != 20 {
		t.Fatalf("the first to come: %d %+v", st, pa)
	}
	if st, again := a.queue("POST", sale); st != 200 || again.Number != 1 || again.Entry != pa.Entry {
		t.Fatalf("joining again: %d %+v", st, again)
	}
	_, pb := b.queue("POST", sale)
	_, pc := c.queue("POST", sale)
	if pb.Status != queue.Waiting || pb.Number != 2 || pb.Ahead != 0 || pb.Entry != "" ||
		pc.Status != queue.Waiting || pc.Number != 3 || pc.Ahead != 1 || pc.PollAfterMS < 1000 {
		t.Fatalf("those after: %+v %+v", pb, pc)
	}

	// No entry, someone else's, or a forged one: no order.
	for _, entry := range []string{"", pa.Entry} {
		if st, o := b.orderWith(entry, "b1", sale, "A1"); st != 403 || o.code() != "entry_required" {
			t.Fatalf("b ordering with entry %q: %d %+v", entry, st, o)
		}
	}
	if st, o := a.orderWith("entry.forged~AAAAAAAAAAAAAAAAAAAAAAAAAA", "a1", sale, "A1"); st != 403 || o.code() != "entry_required" {
		t.Fatalf("a forged entry: %d %+v", st, o)
	}
	st, a1 := a.orderWith(pa.Entry, "a1", sale, "A1")
	if st != 201 {
		t.Fatalf("ordering with the entry: %d %+v", st, a1)
	}

	// b is let in before c, half a second apart: the rate.
	for deadline := time.Now().Add(10 * time.Second); (pb.Status != queue.Admitted || pc.Status != queue.Admitted) && time.Now().Before(deadline); {
		time.Sleep(350 * time.Millisecond)
		if _, p := b.queue("GET", sale); p.Status != "" {
			pb = p
		}
		if _, p := c.queue("GET", sale); p.Status != "" {
			pc = p
		}
	}
	if pb.Status != queue.Admitted || pc.Status != queue.Admitted || pc.AdmittedAt.Sub(pb.AdmittedAt) < 450*time.Millisecond {
		t.Fatalf("b let in: %+v; c: %+v", pb, pc)
	}
	if st, o := b.orderWith(pb.Entry, "b1", sale, "A2"); st != 201 {
		t.Fatalf("b ordering, let in: %d %+v", st, o)
	}

	// An entry expires; the order it made can still be asked for again.
	time.Sleep(time.Until(pa.ExpiresAt))
	if st, o := a.orderWith(pa.Entry, "a2", sale, "A3"); st != 403 || o.code() != "entry_expired" {
		t.Fatalf("an expired entry: %d %+v", st, o)
	}
	if st, o := a.orderWith(pa.Entry, "a1", sale, "A1"); st != 200 || o.ID != a1.ID {
		t.Fatalf("the same order again, the entry expired: %d %+v", st, o)
	}
	if _, p := a.queue("GET", sale); p.Status != queue.Expired || p.Entry != "" {
		t.Fatalf("a's place, expired: %+v", p)
	}

	// A buyer has a request rate of their own.
	limited := 0
	for range 12 {
		var e orderOut
		if st := c.s.Do("GET", "/v1/orders", c.token, "", nil, &e); st == 429 && e.code() == "rate_limited" {
			limited++
		}
	}
	if limited == 0 {
		t.Fatal("12 requests at once were not limited")
	}
	if st, _ := a.queue("GET", sale); st != 200 {
		t.Fatalf("another buyer, limited: %d", st)
	}
}
