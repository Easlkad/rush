package order

import (
	"context"
	"crypto/rand"
	"embed"
	"errors"
	"fmt"
	"time"

	"github.com/Easlkad/conveyor"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/*.sql
var migrations embed.FS

// Migrate applies rush's migrations not applied yet, and conveyor's.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	if err := conveyor.Migrate(ctx, pool); err != nil {
		return fmt.Errorf("migrate conveyor: %w", err)
	}
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(58201377413)`); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS rush_migrations (version text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())`); err != nil {
			return err
		}
		files, err := migrations.ReadDir("migrations")
		if err != nil {
			return err
		}
		for _, file := range files {
			tag, err := tx.Exec(ctx, `INSERT INTO rush_migrations(version) VALUES ($1) ON CONFLICT DO NOTHING`, file.Name())
			if err != nil {
				return err
			}
			if tag.RowsAffected() == 0 {
				continue
			}
			sql, err := migrations.ReadFile("migrations/" + file.Name())
			if err != nil {
				return err
			}
			if _, err = tx.Exec(ctx, string(sql)); err != nil {
				return fmt.Errorf("migration %s: %w", file.Name(), err)
			}
		}
		return nil
	})
}

// db is a pool or a transaction.
type db interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

const idAlphabet = "abcdefghijklmnopqrstuvwxyz234567"

// newID returns prefix and n random characters, letters and digits.
func newID(prefix string, n int) string {
	b := make([]byte, n)
	rand.Read(b)
	for i := range b {
		b[i] = idAlphabet[b[i]%32]
	}
	return prefix + string(b)
}

// Order statuses. An order is made holding its seats; held once the
// ledger has them, rejected if it would not give them. Paying runs the
// saga: confirmed once the seats are sold and the tickets issued, failed
// if the payment was not taken, refunded if it was taken too late to keep
// the seats. A held order expires at its deadline or is cancelled; a
// confirmed one may be refunded.
const (
	Holding   = "holding"
	Held      = "held"
	Paying    = "paying"
	Confirmed = "confirmed"
	Refunding = "refunding"
	Refunded  = "refunded"
	Rejected  = "rejected"
	Expired   = "expired"
	Cancelled = "cancelled"
	Failed    = "failed"
)

// active are the statuses whose seats count against the buyer's limit.
var active = []string{Holding, Held, Paying, Confirmed, Refunding}

// Reasons an order ended as it did, besides settle's failure codes.
const (
	ReasonSeatTaken      = "seat_taken"
	ReasonSaleNotOpen    = "sale_not_open"
	ReasonExpired        = "reservation_expired"
	ReasonLatePayment    = "late_payment"
	ReasonRequested      = "requested"
	ReasonRefundFailed   = "refund_failed"
	ReasonPaymentRefused = "payment_refused"
)

// Order is a buyer's order of some seats of a sale.
type Order struct {
	ID        string    `json:"id"`
	Buyer     string    `json:"-"`
	Sale      string    `json:"sale"`
	Seats     []string  `json:"seats"`
	Amount    int64     `json:"amount"`
	Deadline  time.Time `json:"deadline"`
	Status    string    `json:"status"`
	Reason    string    `json:"reason,omitempty"`
	Scenario  string    `json:"scenario,omitempty"`
	PaymentID string    `json:"payment_id,omitempty"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`

	key  string
	hash []byte
}

const orderColumns = `id, buyer_id, sale_id, seats, amount, deadline, status, reason, coalesce(scenario, ''),
	coalesce(payment_id, ''), created_at, updated_at, idempotency_key, request_hash`

func scanOrder(row pgx.Row) (Order, error) {
	var o Order
	err := row.Scan(&o.ID, &o.Buyer, &o.Sale, &o.Seats, &o.Amount, &o.Deadline, &o.Status, &o.Reason, &o.Scenario,
		&o.PaymentID, &o.CreatedAt, &o.UpdatedAt, &o.key, &o.hash)
	if errors.Is(err, pgx.ErrNoRows) {
		return Order{}, ErrNotFound
	}
	return o, err
}

func loadOrder(ctx context.Context, q db, id string, lock bool) (Order, error) {
	sql := `SELECT ` + orderColumns + ` FROM orders WHERE id = $1`
	if lock {
		sql += ` FOR UPDATE`
	}
	return scanOrder(q.QueryRow(ctx, sql, id))
}

// transition moves an order to status, if it is in one of from, and
// records it in its timeline. It returns the order as it is now, and
// whether it moved.
func transition(ctx context.Context, tx pgx.Tx, id string, from []string, status, reason string) (Order, bool, error) {
	o, err := scanOrder(tx.QueryRow(ctx, `UPDATE orders SET status = $2, reason = $3, updated_at = now()
		WHERE id = $1 AND status = ANY($4) RETURNING `+orderColumns, id, status, reason, from))
	if errors.Is(err, ErrNotFound) {
		o, err = loadOrder(ctx, tx, id, false)
		return o, false, err
	}
	if err != nil {
		return Order{}, false, err
	}
	return o, true, note(ctx, tx, id, status, reason)
}

// note adds a line to an order's timeline.
func note(ctx context.Context, q db, id, status, detail string) error {
	_, err := q.Exec(ctx, `INSERT INTO order_events (order_id, status, detail) VALUES ($1, $2, $3)`, id, status, detail)
	return err
}

// Event is a line of an order's timeline.
type Event struct {
	Status string    `json:"status"`
	Detail string    `json:"detail,omitempty"`
	At     time.Time `json:"at"`
}

// Sale statuses: opening until its seats and its session are made; open;
// closing, taking no new orders while those under way end; closed.
const (
	SaleOpening = "opening"
	SaleOpen    = "open"
	SaleClosing = "closing"
	SaleClosed  = "closed"
)

// Why a sale closed.
const (
	ClosedSoldOut = "sold_out"
	ClosedIdle    = "idle"
	ClosedTime    = "time_up"
	ClosedByAdmin = "closed"
)

// Sale is a sale of a venue's seats, at one price.
type Sale struct {
	ID            string    `json:"id"`
	Title         string    `json:"title"`
	Venue         string    `json:"venue"`
	Seats         []string  `json:"seats"`
	Price         int64     `json:"price"`
	Status        string    `json:"status"`
	SettleSession string    `json:"settle_session,omitempty"`
	CreatedAt     time.Time `json:"created_at"`
	// EndsAt is when an open sale closes at the latest, if ever.
	EndsAt      *time.Time `json:"ends_at,omitempty"`
	ClosingAt   *time.Time `json:"closing_at,omitempty"`
	ClosedAt    *time.Time `json:"closed_at,omitempty"`
	CloseReason string     `json:"close_reason,omitempty"`
	// Summary is the reconciliation made as the sale closed.
	Summary *Report `json:"summary,omitempty"`

	secret string
}

const saleColumns = `id, title, venue, seats, price, status, coalesce(settle_session, ''), coalesce(webhook_secret, ''),
	created_at, ends_at, closing_at, closed_at, close_reason, summary`

func scanSale(row pgx.Row) (Sale, error) {
	var s Sale
	err := row.Scan(&s.ID, &s.Title, &s.Venue, &s.Seats, &s.Price, &s.Status, &s.SettleSession, &s.secret,
		&s.CreatedAt, &s.EndsAt, &s.ClosingAt, &s.ClosedAt, &s.CloseReason, &s.Summary)
	if errors.Is(err, pgx.ErrNoRows) {
		return Sale{}, ErrNotFound
	}
	return s, err
}

func loadSale(ctx context.Context, q db, id string) (Sale, error) {
	return scanSale(q.QueryRow(ctx, `SELECT `+saleColumns+` FROM sales WHERE id = $1`, id))
}

// Ticket is a seat an order bought. Code is what gets the holder in.
type Ticket struct {
	ID        string     `json:"id"`
	Order     string     `json:"order"`
	Sale      string     `json:"sale"`
	Seat      string     `json:"seat"`
	Code      string     `json:"code,omitempty"`
	IssuedAt  time.Time  `json:"issued_at"`
	UsedAt    *time.Time `json:"used_at,omitempty"`
	RevokedAt *time.Time `json:"revoked_at,omitempty"`
}

const ticketColumns = `id, order_id, sale_id, seat, issued_at, used_at, revoked_at`

func scanTicket(row pgx.Row) (Ticket, error) {
	var t Ticket
	err := row.Scan(&t.ID, &t.Order, &t.Sale, &t.Seat, &t.IssuedAt, &t.UsedAt, &t.RevokedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Ticket{}, ErrNotFound
	}
	return t, err
}
