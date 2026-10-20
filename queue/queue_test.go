package queue

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Easlkad/rush/internal/testdb"
	"github.com/Easlkad/rush/order"
	"github.com/Easlkad/rush/ticket"
	"github.com/jackc/pgx/v5/pgxpool"
)

var signer, _ = ticket.New(strings.Repeat("queuetest", 4))

func setup(t *testing.T) *pgxpool.Pool {
	pool := testdb.New(t, func(ctx context.Context, pool *pgxpool.Pool) error {
		if err := order.Migrate(ctx, pool); err != nil {
			return err
		}
		return Migrate(ctx, pool)
	})
	return pool
}

func newRoom(t *testing.T, pool *pgxpool.Pool, cfg Config) *Room {
	r, err := New(pool, signer, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })
	return r
}

func sale(t *testing.T, pool *pgxpool.Pool, id, status string) {
	if _, err := pool.Exec(context.Background(), `INSERT INTO sales (id, title, venue, seats, price, status)
		VALUES ($1, 'Test', 'Hall', '{A1}', 100, $2)`, id, status); err != nil {
		t.Fatal(err)
	}
}

func buyers(t *testing.T, pool *pgxpool.Pool, n int) []order.Buyer {
	bs := make([]order.Buyer, n)
	for i := range bs {
		bs[i] = order.Buyer{ID: fmt.Sprintf("byr_%04d", i)}
		if _, err := pool.Exec(context.Background(), `INSERT INTO buyers (id, token_hash, expires_at)
			VALUES ($1, $2, now() + interval '1 hour')`, bs[i].ID, []byte(bs[i].ID)); err != nil {
			t.Fatal(err)
		}
	}
	return bs
}

func TestJoin(t *testing.T) {
	pool := setup(t)
	room := newRoom(t, pool, Config{Rate: 1, Burst: 1, EntryTTL: time.Minute})
	ctx := context.Background()
	sale(t, pool, "s1", "open")
	sale(t, pool, "s2", "opening")
	bs := buyers(t, pool, 200)
	if _, _, err := room.Join(ctx, bs[0], "nosuchsale"); !errors.Is(err, order.ErrNotFound) {
		t.Fatalf("joining no sale: %v", err)
	}
	if _, _, err := room.Join(ctx, bs[0], "s2"); !errors.Is(err, order.ErrSaleNotOpen) {
		t.Fatalf("joining a sale not open: %v", err)
	}
	if _, err := room.Where(ctx, bs[0], "s1"); !errors.Is(err, ErrNotInLine) {
		t.Fatalf("asking about a line not joined: %v", err)
	}

	// Everyone joins at once, each twice: one number each, no gaps.
	var mu sync.Mutex
	numbers := map[string]int64{}
	made := 0
	var wg sync.WaitGroup
	for _, b := range bs {
		for range 2 {
			wg.Go(func() {
				p, created, err := room.Join(ctx, b, "s1")
				mu.Lock()
				defer mu.Unlock()
				if err != nil {
					t.Error(err)
					return
				}
				if n, ok := numbers[b.ID]; ok && n != p.Number {
					t.Errorf("%s got %d and %d", b.ID, n, p.Number)
				}
				numbers[b.ID] = p.Number
				if created {
					made++
				}
			})
		}
	}
	wg.Wait()
	seen := map[int64]bool{}
	for _, n := range numbers {
		seen[n] = true
	}
	if made != len(bs) || len(seen) != len(bs) {
		t.Fatalf("%d buyers made %d numbers, %d different", len(bs), made, len(seen))
	}
	for n := int64(1); n <= int64(len(bs)); n++ {
		if !seen[n] {
			t.Fatalf("no one has number %d", n)
		}
	}
	p, created, err := room.Join(ctx, bs[7], "s1")
	if err != nil || created || p.Number != numbers[bs[7].ID] {
		t.Fatalf("joining again: %+v %v %v", p, created, err)
	}
}

// TestLine has two processes move the line while buyers ask where they
// are: it is let in in order, no faster than the rate.
func TestLine(t *testing.T) {
	pool := setup(t)
	cfg := Config{Rate: 40, Burst: 10, EntryTTL: time.Minute, AdvanceEvery: 20 * time.Millisecond}
	rooms := []*Room{newRoom(t, pool, cfg), newRoom(t, pool, cfg)}
	ctx := context.Background()
	sale(t, pool, "s1", "open")
	bs := buyers(t, pool, 300)
	// Joining moves the line too.
	start := time.Now()
	for _, b := range bs {
		if _, _, err := rooms[0].Join(ctx, b, "s1"); err != nil {
			t.Fatal(err)
		}
	}
	run := time.Since(start) + 2*time.Second
	var wg sync.WaitGroup
	for g := range 16 {
		wg.Go(func() {
			for i := g; time.Since(start) < run; i += 16 {
				b := bs[i%len(bs)]
				p, err := rooms[i%2].Where(ctx, b, "s1")
				if err != nil {
					t.Error(err)
					return
				}
				switch {
				case p.Status == Waiting && (p.Entry != "" || p.Ahead != p.Number-p.LetIn-1 || p.Number <= p.LetIn):
					t.Errorf("waiting: %+v", p)
				case p.Status == Admitted && (p.Entry == "" || p.Number > p.LetIn):
					t.Errorf("admitted: %+v", p)
				case p.Status == Waiting && (p.PollAfter < time.Second || p.PollAfter > 10*time.Second):
					t.Errorf("poll after %v", p.PollAfter)
				}
			}
		})
	}
	wg.Wait()
	elapsed := time.Since(start)

	var letIn int64
	if err := pool.QueryRow(ctx, `SELECT admitted FROM queues WHERE sale_id = 's1'`).Scan(&letIn); err != nil {
		t.Fatal(err)
	}
	most := float64(cfg.Burst) + float64(cfg.Rate)*elapsed.Seconds()
	if float64(letIn) > most || float64(letIn) < 0.7*float64(cfg.Rate)*run.Seconds() {
		t.Fatalf("let in %d in %v: at most %.0f, at the rate %d/s", letIn, elapsed, most, cfg.Rate)
	}
	// Numbers are let in in order: those up to letIn and no others, at
	// times that do not go back.
	rows, err := pool.Query(ctx, `SELECT number, admitted_at FROM queue_entries WHERE sale_id = 's1' ORDER BY number`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var last time.Time
	var n int64
	for rows.Next() {
		var at *time.Time
		if err = rows.Scan(&n, &at); err != nil {
			t.Fatal(err)
		}
		switch {
		case n <= letIn && at == nil, n > letIn && at != nil:
			t.Fatalf("number %d of %d let in: %v", n, letIn, at)
		case at != nil && at.Before(last):
			t.Fatalf("number %d let in at %v, before the one ahead at %v", n, at, last)
		case at != nil:
			last = *at
		}
	}
	if rows.Err() != nil || n != int64(len(bs)) {
		t.Fatal(n, rows.Err())
	}
	t.Logf("let in %d of %d in %v", letIn, len(bs), elapsed)
}

func TestEntry(t *testing.T) {
	pool := setup(t)
	room := newRoom(t, pool, Config{Rate: 100, Burst: 100, EntryTTL: time.Minute})
	ctx := context.Background()
	sale(t, pool, "s1", "open")
	sale(t, pool, "s2", "open")
	bs := buyers(t, pool, 2)
	a, b := bs[0], bs[1]
	p, _, err := room.Join(ctx, a, "s1")
	if err != nil || p.Status != Admitted || p.Entry == "" || p.ExpiresAt == nil {
		t.Fatalf("let in: %+v %v", p, err)
	}
	if err = room.Let(p.Entry, a.ID, "s1"); err != nil {
		t.Fatalf("the entry: %v", err)
	}
	if again, _ := room.Where(ctx, a, "s1"); again.Entry != p.Entry {
		t.Fatalf("asking again gave another entry: %s, %s", p.Entry, again.Entry)
	}
	id, _ := signer.Parse(p.Entry)
	other, _ := ticket.New(strings.Repeat("othersecret", 4))
	mac := p.Entry[strings.IndexByte(p.Entry, '~')+1:]
	flipped := strings.Map(func(r rune) rune {
		if r == 'A' {
			return 'B'
		}
		return 'A'
	}, mac[:1]) + mac[1:]
	for _, c := range []struct{ what, entry, buyer, sale string }{
		{"someone else's", p.Entry, b.ID, "s1"},
		{"another sale's", p.Entry, a.ID, "s2"},
		{"no", "", a.ID, "s1"},
		{"a forged", strings.TrimSuffix(p.Entry, mac) + flipped, a.ID, "s1"},
		{"one signed with another secret", other.Code(id), a.ID, "s1"},
		{"a later one, unsigned", id + "9~" + mac, a.ID, "s1"},
		{"a ticket code", signer.Code("ord_abc.A1"), a.ID, "s1"},
		{"an entry for another buyer", signer.Code(fmt.Sprintf("entry.s1.%s.%d", b.ID, p.ExpiresAt.UnixMilli())), a.ID, "s1"},
		{"a mangled", signer.Code("entry.s1." + a.ID), a.ID, "s1"},
		{"a timeless", signer.Code("entry.s1." + a.ID + ".soon"), a.ID, "s1"},
	} {
		if err := room.Let(c.entry, c.buyer, c.sale); !errors.Is(err, order.ErrNoEntry) {
			t.Errorf("%s entry: %v", c.what, err)
		}
	}

	// An entry expires EntryTTL after its buyer was let in.
	room.now = func() time.Time { return p.ExpiresAt.Add(-time.Millisecond) }
	if err = room.Let(p.Entry, a.ID, "s1"); err != nil {
		t.Fatalf("just before it expires: %v", err)
	}
	room.now = func() time.Time { return *p.ExpiresAt }
	if err = room.Let(p.Entry, a.ID, "s1"); !errors.Is(err, order.ErrEntryExpired) {
		t.Fatalf("an expired entry: %v", err)
	}
	if p, err = room.Where(ctx, a, "s1"); err != nil || p.Status != Expired || p.Entry != "" {
		t.Fatalf("where, expired: %+v %v", p, err)
	}
}
