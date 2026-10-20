// Package queue is a sale's waiting room. Buyers join it and get numbers
// in the order they joined; the line moves on at Rate buyers a second, as
// a throttle token bucket kept in Postgres allows, and a buyer whose
// number it reaches is let in. Being let in gives an entry: a code, signed
// for the buyer and the sale, that makes orders until it expires, EntryTTL
// after the buyer was let in. Bots and people wait in the same line.
//
// The line moves when someone asks where they are in it, at most every
// AdvanceEvery in a process: a buyer let in only matters once they ask.
package queue

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Easlkad/rush/order"
	"github.com/Easlkad/rush/ticket"
	"github.com/Easlkad/throttle"
	"github.com/Easlkad/throttle/pgstore"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
)

// throttleTable keeps the token buckets.
const throttleTable = "rush_throttle"

// Config tunes the waiting room.
type Config struct {
	// Rate is how many buyers a second are let in; up to Burst at once
	// after the line stood empty.
	Rate, Burst int
	// EntryTTL is how long an entry makes orders.
	EntryTTL time.Duration
	// AdvanceEvery is how often a process moves the line on, at most.
	AdvanceEvery time.Duration
}

var DefaultConfig = Config{Rate: 25, Burst: 25, EntryTTL: 3 * time.Minute, AdvanceEvery: 100 * time.Millisecond}

// ErrNotInLine is a buyer asking about a line they did not join.
var ErrNotInLine = errors.New("you have not joined the sale's waiting room")

// Migrate makes the table of the token buckets; the line's own tables are
// order's migrations.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	db := stdlib.OpenDBFromPool(pool)
	defer db.Close()
	return pgstore.CreateTable(ctx, db, throttleTable)
}

// Room is the waiting room of every sale.
type Room struct {
	Config
	pool    *pgxpool.Pool
	db      *sql.DB
	limiter throttle.Limiter
	signer  ticket.Signer
	now     func() time.Time

	mu     sync.Mutex
	moved  map[string]time.Time
	moving map[string]bool
}

// New returns the waiting room, signing entries with signer.
func New(pool *pgxpool.Pool, signer ticket.Signer, cfg Config) (*Room, error) {
	if cfg.Rate < 1 || cfg.Burst < 1 || cfg.EntryTTL <= 0 {
		return nil, errors.New("queue: Rate, Burst and EntryTTL must be positive")
	}
	// The bucket is taken while the line is locked: on connections of its
	// own, or the pool could be all transactions waiting for the lock.
	db := stdlib.OpenDB(*pool.Config().ConnConfig)
	db.SetMaxOpenConns(2)
	limiter, err := pgstore.New(db, throttle.TokenBucket{Capacity: cfg.Burst, Rate: throttle.PerSecond(cfg.Rate)},
		pgstore.WithTable(throttleTable), pgstore.WithPrefix("admit:"))
	if err != nil {
		db.Close()
		return nil, err
	}
	return &Room{Config: cfg, pool: pool, db: db, limiter: limiter, signer: signer, now: time.Now,
		moved: map[string]time.Time{}, moving: map[string]bool{}}, nil
}

// Close lets go of the room's database handle; the pool stays open.
func (r *Room) Close() error { return r.db.Close() }

// Place is where a buyer is in a sale's line.
type Place struct {
	Sale   string `json:"sale"`
	Number int64  `json:"number"`
	// Ahead is how many are before the buyer and not let in yet.
	Ahead int64 `json:"ahead"`
	// Waiting is how many are not let in yet; LetIn, how many were.
	Waiting int64 `json:"waiting"`
	LetIn   int64 `json:"let_in"`
	// Status is waiting, admitted or expired.
	Status     string     `json:"status"`
	AdmittedAt *time.Time `json:"admitted_at,omitempty"`
	// Entry makes orders until ExpiresAt, once the buyer is admitted.
	Entry     string     `json:"entry,omitempty"`
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
	// PollAfter is when asking again is worth it.
	PollAfter time.Duration `json:"-"`
}

const (
	Waiting  = "waiting"
	Admitted = "admitted"
	Expired  = "expired"
)

// Join puts the buyer in the sale's line, or finds them there: a buyer has
// one number per sale. created tells a new number from one had before.
func (r *Room) Join(ctx context.Context, b order.Buyer, sale string) (p Place, created bool, err error) {
	for {
		p, err = r.place(ctx, b, sale)
		if !errors.Is(err, ErrNotInLine) {
			return p, false, err
		}
		err = pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
			var status string
			err := tx.QueryRow(ctx, `SELECT status FROM sales WHERE id = $1`, sale).Scan(&status)
			switch {
			case errors.Is(err, pgx.ErrNoRows):
				return order.ErrNotFound
			case err != nil:
				return err
			case status != "open":
				return order.ErrSaleNotOpen
			}
			// The line's row is locked until the number is taken, so the
			// numbers have no gaps.
			var n int64
			if err = tx.QueryRow(ctx, `INSERT INTO queues (sale_id, joined) VALUES ($1, 1)
				ON CONFLICT (sale_id) DO UPDATE SET joined = queues.joined + 1 RETURNING joined`, sale).Scan(&n); err != nil {
				return err
			}
			tag, err := tx.Exec(ctx, `INSERT INTO queue_entries (sale_id, number, buyer_id) VALUES ($1, $2, $3)
				ON CONFLICT (sale_id, buyer_id) DO NOTHING`, sale, n, b.ID)
			if err == nil && tag.RowsAffected() == 0 {
				// The buyer joined at the same moment: undo this number.
				return errJoined
			}
			return err
		})
		if errors.Is(err, errJoined) {
			continue
		}
		if err != nil {
			return Place{}, false, err
		}
		p, err = r.Where(ctx, b, sale)
		return p, true, err
	}
}

var errJoined = errors.New("joined meanwhile")

// Where tells the buyer where they are in the sale's line, moving it on
// first if it is time to.
func (r *Room) Where(ctx context.Context, b order.Buyer, sale string) (Place, error) {
	if err := r.advance(ctx, sale); err != nil {
		return Place{}, err
	}
	return r.place(ctx, b, sale)
}

func (r *Room) place(ctx context.Context, b order.Buyer, sale string) (Place, error) {
	p := Place{Sale: sale}
	err := r.pool.QueryRow(ctx, `SELECT e.number, e.admitted_at, q.joined, q.admitted
		FROM queue_entries e JOIN queues q USING (sale_id) WHERE e.sale_id = $1 AND e.buyer_id = $2`, sale, b.ID).
		Scan(&p.Number, &p.AdmittedAt, &p.Waiting, &p.LetIn)
	if errors.Is(err, pgx.ErrNoRows) {
		return Place{}, ErrNotInLine
	}
	if err != nil {
		return Place{}, err
	}
	p.Waiting -= p.LetIn
	if p.AdmittedAt == nil {
		p.Status = Waiting
		p.Ahead = p.Number - p.LetIn - 1
		// Ask about when half the wait is over, every 1 to 10 seconds.
		p.PollAfter = min(max(time.Duration(p.Ahead)*time.Second/time.Duration(2*r.Rate), time.Second), 10*time.Second)
		return p, nil
	}
	exp := p.AdmittedAt.Add(r.EntryTTL)
	p.ExpiresAt = &exp
	if !r.now().Before(exp) {
		p.Status = Expired
		return p, nil
	}
	p.Status = Admitted
	p.Entry = r.signer.Code(entryID(sale, b.ID, exp))
	return p, nil
}

// advance lets in as many of the sale's waiting buyers as the token bucket
// allows, unless this process is doing so or did less than AdvanceEvery
// ago; finding no one waiting does not count.
func (r *Room) advance(ctx context.Context, sale string) error {
	now := r.now()
	r.mu.Lock()
	if r.moving[sale] || now.Sub(r.moved[sale]) < r.AdvanceEvery {
		r.mu.Unlock()
		return nil
	}
	r.moved[sale], r.moving[sale] = now, true
	r.mu.Unlock()
	idle := false
	defer func() {
		r.mu.Lock()
		delete(r.moving, sale)
		if idle {
			delete(r.moved, sale)
		}
		r.mu.Unlock()
	}()
	return pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		// Locking the line keeps other processes from moving it at once,
		// and makes every number up to joined have its buyer.
		var joined, admitted int64
		err := tx.QueryRow(ctx, `SELECT joined, admitted FROM queues WHERE sale_id = $1 FOR UPDATE`, sale).Scan(&joined, &admitted)
		if errors.Is(err, pgx.ErrNoRows) {
			idle = true
			return nil
		}
		if err != nil {
			return err
		}
		waiting := joined - admitted
		if waiting == 0 {
			idle = true
			return nil
		}
		res, err := r.limiter.AllowN(ctx, sale, 0)
		if err != nil {
			return err
		}
		k := min(waiting, int64(res.Remaining))
		if k == 0 {
			return nil
		}
		// Tokens taken here and not used, if this transaction fails, only
		// let fewer in for a moment.
		if res, err = r.limiter.AllowN(ctx, sale, int(k)); err != nil || !res.Allowed {
			return err
		}
		if _, err = tx.Exec(ctx, `UPDATE queues SET admitted = $2 WHERE sale_id = $1`, sale, admitted+k); err != nil {
			return err
		}
		// The time under the lock, not now(): this transaction may have
		// begun before one that took the lock first. One time for the
		// batch: clock_timestamp() per row would go by the rows' order on
		// disk, not their numbers'.
		_, err = tx.Exec(ctx, `UPDATE queue_entries SET admitted_at = t.at FROM (SELECT clock_timestamp() AS at) t
			WHERE sale_id = $1 AND number > $2 AND number <= $3`, sale, admitted, admitted+k)
		return err
	})
}

// entryID is what an entry signs: the sale, the buyer and when it expires.
func entryID(sale, buyer string, exp time.Time) string {
	return fmt.Sprintf("entry.%s.%s.%d", sale, buyer, exp.UnixMilli())
}

// Let tells whether entry lets the buyer make orders in the sale: it is
// order's Gate.
func (r *Room) Let(entry, buyer, sale string) error {
	id, ok := r.signer.Parse(entry)
	if !ok {
		return order.ErrNoEntry
	}
	parts := strings.Split(id, ".")
	if len(parts) != 4 || parts[0] != "entry" || parts[1] != sale || parts[2] != buyer {
		return order.ErrNoEntry
	}
	ms, err := strconv.ParseInt(parts[3], 10, 64)
	if err != nil {
		return order.ErrNoEntry
	}
	if !r.now().Before(time.UnixMilli(ms)) {
		return order.ErrEntryExpired
	}
	return nil
}
