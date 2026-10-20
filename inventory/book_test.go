package inventory

import (
	"context"
	"fmt"
	"testing"

	"github.com/Easlkad/rush/ledger"
)

func TestBook(t *testing.T) {
	ctx := context.Background()
	inv := newInventory(t, ledger.NewMemory())
	open(t, inv, "s1", Grid(2, 4))
	sold, released, held, returned, again := hold(t, "s1", "sold", t0, "A2", "A1"), hold(t, "s1", "rel", t0, "A3"),
		hold(t, "s1", "held", t0, "A4"), hold(t, "s1", "ret", t0, "B1", "B2"), hold(t, "s1", "again", t0, "B2")
	for _, h := range []Hold{sold, released, held, returned} {
		if err := inv.Hold(ctx, h); err != nil {
			t.Fatal(err)
		}
	}
	for _, err := range []error{inv.Sell(ctx, sold), inv.Release(ctx, released), inv.Sell(ctx, returned),
		inv.Return(ctx, returned), inv.Hold(ctx, again)} {
		if err != nil {
			t.Fatal(err)
		}
	}
	transfers, err := inv.Transfers(ctx, "s1")
	if err != nil {
		t.Fatal(err)
	}
	b, err := BookOf("s1", transfers)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"sold": "sold [A1 A2]", "rel": "released [A3]", "held": "held [A4]", "ret": "returned [B1 B2]", "again": "held [B2]"}
	for id, w := range want {
		if o := b.Orders[id]; fmt.Sprint(o.State, " ", o.Seats) != w || !o.Deadline.Equal(t0) {
			t.Errorf("order %s: %v %v %v, want %s", id, o.State, o.Seats, o.Deadline, w)
		}
	}
	if len(b.Orders) != len(want) {
		t.Errorf("orders %v", b.Orders)
	}
	if got := fmt.Sprint(b.Seats); got != "map[A1:sold A2:sold A4:held B2:held]" {
		t.Errorf("seats %s", got)
	}
	if free, h, s := b.Count(8); free != 4 || h != 2 || s != 2 {
		t.Errorf("count %d %d %d", free, h, s)
	}
	if h, err := b.Orders["held"].Hold("s1"); err != nil || h.Order != "held" || !h.Deadline.Equal(t0) {
		t.Errorf("hold %+v %v", h, err)
	}

	// Read in pages while the sale went on: holds read open before their
	// sale and release were made.
	stale := append([]ledger.Transfer(nil), transfers...)
	for i, tr := range stale {
		if tr.State != ledger.Open && tr.Flags == ledger.Pending {
			stale[i].State = ledger.Open
		}
	}
	if err = CheckHolds("s1", stale); err == nil {
		t.Fatal("CheckHolds took stale holds as they are")
	}
	if b2, err := BookOf("s1", stale); err != nil || fmt.Sprint(b2) != fmt.Sprint(b) {
		t.Errorf("stale pages: %v %v", b2, err)
	}
	// But a hold settled where it was not is still caught.
	broken := append([]ledger.Transfer(nil), transfers...)
	for i, tr := range broken {
		if tr.ID == holdID("s1", "held", 1, 0) {
			broken[i].State = ledger.Posted
		}
	}
	if _, err = BookOf("s1", broken); err == nil {
		t.Error("a hold posted without its sale passed")
	}
}
