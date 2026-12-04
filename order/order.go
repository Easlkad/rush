// Package order sells a sale's seats: it keeps the sales, the buyers and
// their orders in Postgres, the seats in the inventory and the money in
// settle, and carries each paid order through a conveyor saga.
//
// An order is made in two steps. Making it holds its seats in the
// inventory until a deadline; paying it starts the saga, which takes the
// payment in settle, sells the seats and issues the tickets. A hold whose
// deadline passes is released, paid for or not: a payment that succeeds
// after that is refunded, and the seats belong to whoever holds them next.
//
// A buyer has at most PerBuyer seats of a sale in orders that are under
// way or bought. The buyer's row is locked while an order is made, so two
// orders made at once cannot pass the limit together.
package order

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Easlkad/conveyor"

	"github.com/Easlkad/rush/inventory"
	"github.com/Easlkad/rush/settleclient"
	"github.com/Easlkad/rush/ticket"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Queue is the conveyor queue rush's jobs run on.
const Queue = "rush"

// Config tunes the service.
type Config struct {
	// Reservation is how long an order holds its seats unpaid.
	Reservation time.Duration
	// PerBuyer is how many seats of a sale a buyer may have.
	PerBuyer int
	// BuyerTTL is how long a buyer's token lasts.
	BuyerTTL time.Duration
	// LedgerTimeout and SettleTimeout bound each call to the inventory
	// and to settle.
	LedgerTimeout, SettleTimeout time.Duration
	// AwaitFor bounds one attempt at learning a payment's outcome; settle
	// is asked every PollEvery meanwhile, its webhook being the faster way.
	AwaitFor, PollEvery time.Duration
	// MaxAttempts is how often a saga step is tried.
	MaxAttempts int
	// SeatsFor is how long a count of a sale's seats is reused, so that
	// many buyers looking at once ask the ledger once.
	SeatsFor time.Duration
	// Gate, if set, lets buyers in: a new order is made only with an entry
	// it accepts.
	Gate Gate

	// SaleFor is how long a sale stays open at most; zero keeps it open
	// until it is closed.
	SaleFor time.Duration
	// IdleFor, if set, closes an open sale with no order under way once it
	// is sold out, or once no buyer has come or ordered for this long.
	IdleFor time.Duration
	// Cooldown is how long after a sale closes a visitor may start one.
	Cooldown time.Duration
	// KeepFor is how long a closed sale's orders, tickets and waiting room
	// are kept.
	KeepFor time.Duration
	// Venue is the sale a visitor starts: its rows, seats a row and price.
	Venue NewSale
	// Loader, if set, sends LoadBuyers virtual buyers at each sale a
	// visitor starts.
	Loader     Loader
	LoadBuyers int
	// SettledFor is how long after an order last changed reconciliation
	// judges it, so as not to catch a saga in the middle of a step.
	SettledFor time.Duration
	// ReconcileEvery, if set, is how often open sales are reconciled.
	ReconcileEvery time.Duration
	// WatchEvery is how often open sales are looked at, to close those that
	// are over.
	WatchEvery time.Duration
	// Crash, if set, is called before and after every job, at
	// "<kind>:before" and "<kind>:after", and between settle making a
	// payment and rush recording it, at "rush.pay.charge:paid": an error
	// it returns ends the attempt there, as a crash would. For tests.

	Crash func(point, order string) error
}

// Gate lets buyers into a sale, as its waiting room does.
type Gate interface {
	// Let returns nil if entry lets the buyer make orders in the sale,
	// ErrNoEntry or ErrEntryExpired if not.
	Let(entry, buyer, sale string) error
}

var DefaultConfig = Config{Reservation: 2 * time.Minute, PerBuyer: 4, BuyerTTL: time.Hour,
	LedgerTimeout: 10 * time.Second, SettleTimeout: 20 * time.Second, AwaitFor: 20 * time.Second,
	PollEvery: 2 * time.Second, MaxAttempts: 200, SeatsFor: 250 * time.Millisecond,
	SaleFor: 10 * time.Minute, IdleFor: 90 * time.Second, Cooldown: time.Minute, KeepFor: time.Hour,
	Venue: NewSale{Rows: 20, PerRow: 20, Price: 4500}, LoadBuyers: 2000, SettledFor: 10 * time.Second,
	ReconcileEvery: time.Minute, WatchEvery: 5 * time.Second}

var (
	ErrNotFound     = errors.New("no such thing")
	ErrUnauthorized = errors.New("unknown or expired buyer token")
	ErrKeyReused    = errors.New("this idempotency key was used for another request")
	ErrSaleNotOpen  = errors.New("the sale is not open")
	ErrExpired      = errors.New("the reservation has expired")
	ErrTicketUsed   = errors.New("a ticket of the order was used")
	ErrForged       = errors.New("not a ticket code")
	ErrRevoked      = errors.New("the ticket was refunded")
	ErrNoEntry      = errors.New("making an order takes an entry from the sale's waiting room")
	ErrEntryExpired = errors.New("the entry from the waiting room has expired")
)

// InvalidError is a request that makes no sense.
type InvalidError struct{ Msg string }

func (e *InvalidError) Error() string { return e.Msg }

func invalid(format string, args ...any) error {
	return &InvalidError{Msg: fmt.Sprintf(format, args...)}
}

// LimitError is an order that would give its buyer more than Max seats.
type LimitError struct{ Max, Have, Want int }

func (e *LimitError) Error() string {
	return fmt.Sprintf("a buyer may have %d seats of a sale: you have %d and want %d more", e.Max, e.Have, e.Want)
}

// TakenError is an order refused before it was made, for a seat that was
// lately not free.
type TakenError struct{ Seat string }

func (e *TakenError) Error() string { return "seat " + e.Seat + " is taken" }

// StateError is an action the order's status does not allow.
type StateError struct{ Action, Status string }

func (e *StateError) Error() string {
	return fmt.Sprintf("cannot %s an order that is %s", e.Action, e.Status)
}

// UsedError is a ticket used before, at At.
type UsedError struct{ At time.Time }

func (e *UsedError) Error() string {
	return "the ticket was used at " + e.At.UTC().Format(time.RFC3339)
}

// Service sells seats.
type Service struct {
	Config
	pool     *pgxpool.Pool
	conveyor *conveyor.Client
	inv      *inventory.Inventory
	settle   *settleclient.Client
	signer   ticket.Signer
	logger   *slog.Logger
	waiters  waiters
	seats    seatCache
	now      func() time.Time
}

// New returns a service that starts its jobs with c, which need not run
// any worker; register the jobs on the Workers of the clients that do.
func New(pool *pgxpool.Pool, c *conveyor.Client, inv *inventory.Inventory, sc *settleclient.Client, signer ticket.Signer,
	cfg Config, logger *slog.Logger) *Service {
	return &Service{Config: cfg, pool: pool, conveyor: c, inv: inv, settle: sc, signer: signer, logger: logger,
		waiters: waiters{m: map[string]chan struct{}{}}, seats: seatCache{m: map[string]*cachedTally{}}, now: time.Now}
}

func (s *Service) tx(ctx context.Context, fn func(pgx.Tx) error) error {
	return pgx.BeginFunc(ctx, s.pool, fn)
}

func (s *Service) options() conveyor.EnqueueOptions {
	return conveyor.EnqueueOptions{Queue: Queue, MaxAttempts: s.MaxAttempts}
}

// Sales

// NewSale is a sale to open: a venue of rows of seats, all at one price
// in cents.
type NewSale struct {
	Title, Venue string
	Rows, PerRow int
	Price        int64
}

// OpenSale opens a sale: its seats in the inventory, its session in
// settle. If that does not finish now, a job finishes it: the sale is
// opening until then. It stays open for SaleFor, if set.
func (s *Service) OpenSale(ctx context.Context, ns NewSale) (Sale, error) {
	if err := ns.validate(); err != nil {
		return Sale{}, err
	}
	id := newID("s", 10)
	err := s.tx(ctx, func(tx pgx.Tx) error { return s.insertSale(ctx, tx, id, ns, false) })
	if err != nil {
		return Sale{}, err
	}
	return s.finishOpening(ctx, id)
}

func (ns NewSale) validate() error {
	switch {
	case ns.Title == "" || len(ns.Title) > 80 || ns.Venue == "" || len(ns.Venue) > 80:
		return invalid("a sale needs a title and a venue of up to 80 characters")
	case ns.Rows < 1 || ns.PerRow < 1 || ns.Rows > 26 || ns.PerRow > 99 || ns.Rows*ns.PerRow > inventory.MaxSeats:
		return invalid("a sale has 1 to 26 rows of 1 to 99 seats, at most %d in all", inventory.MaxSeats)
	case ns.Price < 1 || ns.Price > 1_000_000:
		return invalid("a seat costs 1 to 1000000 cents")
	}
	return nil
}

// insertSale records a sale opening, with the job that opens it if this
// call does not.
func (s *Service) insertSale(ctx context.Context, tx pgx.Tx, id string, ns NewSale, visitor bool) error {
	var ends *time.Time
	if s.SaleFor > 0 {
		t := s.now().Add(s.SaleFor)
		ends = &t
	}
	if _, err := tx.Exec(ctx, `INSERT INTO sales (id, title, venue, seats, price, ends_at, started_by_visitor)
		VALUES ($1, $2, $3, $4, $5, $6, $7)`, id, ns.Title, ns.Venue, inventory.Grid(ns.Rows, ns.PerRow), ns.Price, ends, visitor); err != nil {
		return err
	}
	o := s.options()
	o.UniqueKey = "open " + id
	_, err := s.conveyor.EnqueueTx(ctx, tx, saleOpen{Sale: id}, o)
	return err
}

func (s *Service) finishOpening(ctx context.Context, id string) (Sale, error) {
	if err := s.finishOpen(ctx, id); err != nil {
		s.logger.Warn("opening a sale, a job will finish it", "sale", id, "err", err)
	}
	return loadSale(ctx, s.pool, id)
}

func (s *Service) finishOpen(ctx context.Context, id string) error {
	sale, err := loadSale(ctx, s.pool, id)
	if err != nil || sale.Status != SaleOpening {
		return err
	}
	lctx, cancel := context.WithTimeout(ctx, s.LedgerTimeout)
	defer cancel()
	if err = s.inv.Open(lctx, inventory.Sale{ID: id, Seats: sale.Seats}); err != nil {
		return err
	}
	sctx, cancel := context.WithTimeout(ctx, s.SettleTimeout)
	defer cancel()
	ses, err := s.settle.OpenSession(sctx, id)
	if err != nil {
		return err
	}
	_, err = s.pool.Exec(ctx, `UPDATE sales SET status = 'open', settle_session = $2, webhook_secret = $3
		WHERE id = $1 AND status = 'opening'`, id, ses.ID, ses.Webhook.Secret)
	return err
}

// Sale returns a sale.
func (s *Service) Sale(ctx context.Context, id string) (Sale, error) {
	return loadSale(ctx, s.pool, id)
}

type seatCache struct {
	mu sync.Mutex
	m  map[string]*cachedTally
}

type cachedTally struct {
	t   inventory.Tally
	err error
	at  time.Time
	// busy is closed when the count under way ends; nil if none is.
	busy chan struct{}
}

// Seats counts a sale's seats as the inventory has them, up to SeatsFor
// ago; a failure to count is reused as long. The tally may be shared: it
// must not be changed.
func (s *Service) Seats(ctx context.Context, sale string) (inventory.Tally, error) {
	if s.SeatsFor <= 0 {
		return s.tally(ctx, sale)
	}
	s.seats.mu.Lock()
	c := s.seats.m[sale]
	if c == nil {
		c = &cachedTally{}
		s.seats.m[sale] = c
	}
	if !c.at.IsZero() && s.now().Sub(c.at) < s.SeatsFor {
		s.seats.mu.Unlock()
		return c.t, c.err
	}
	// One count at a time asks the ledger, whoever waits for it.
	done := c.busy
	if done == nil {
		done = make(chan struct{})
		c.busy = done
		go func() {
			t, err := s.tally(context.Background(), sale)
			s.seats.mu.Lock()
			c.t, c.err, c.at, c.busy = t, err, s.now(), nil
			s.seats.mu.Unlock()
			close(done)
		}()
	}
	s.seats.mu.Unlock()
	select {
	case <-done:
	case <-ctx.Done():
		return inventory.Tally{}, ctx.Err()
	}
	s.seats.mu.Lock()
	defer s.seats.mu.Unlock()
	return c.t, c.err
}

// seatsNow returns the sale's count of seats if one was made less than
// SeatsFor ago, without asking the ledger.
func (s *Service) seatsNow(sale string) (inventory.Tally, bool) {
	s.seats.mu.Lock()
	defer s.seats.mu.Unlock()
	c := s.seats.m[sale]
	if s.SeatsFor <= 0 || c == nil || c.err != nil || c.at.IsZero() || s.now().Sub(c.at) >= s.SeatsFor {
		return inventory.Tally{}, false
	}
	return c.t, true
}

func (s *Service) tally(ctx context.Context, sale string) (inventory.Tally, error) {
	ctx, cancel := context.WithTimeout(ctx, s.LedgerTimeout)
	defer cancel()
	return s.inv.Seats(ctx, sale)
}

// Buyers

// Buyer is someone buying, known by a token.
type Buyer struct {
	ID        string    `json:"id"`
	ExpiresAt time.Time `json:"expires_at"`
}

func tokenHash(token string) []byte {
	h := sha256.Sum256([]byte(token))
	return h[:]
}

// NewBuyer makes a buyer and returns its token, which is kept only hashed.
func (s *Service) NewBuyer(ctx context.Context) (Buyer, string, error) {
	b := Buyer{ID: newID("byr_", 16), ExpiresAt: s.now().Add(s.BuyerTTL).Truncate(time.Microsecond)}
	token := newID("rush_buyer_", 32)
	_, err := s.pool.Exec(ctx, `INSERT INTO buyers (id, token_hash, expires_at) VALUES ($1, $2, $3)`,
		b.ID, tokenHash(token), b.ExpiresAt)
	return b, token, err
}

// Authenticate returns the buyer whose token it is.
func (s *Service) Authenticate(ctx context.Context, token string) (Buyer, error) {
	var b Buyer
	err := s.pool.QueryRow(ctx, `SELECT id, expires_at FROM buyers WHERE token_hash = $1 AND expires_at > $2`,
		tokenHash(token), s.now()).Scan(&b.ID, &b.ExpiresAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Buyer{}, ErrUnauthorized
	}
	return b, err
}

// Orders

// NewOrder is an order to make: seats of a sale, by a buyer the sale's
// Gate let in with Entry.
type NewOrder struct {
	Sale  string
	Seats []string
	Entry string
}

func validKey(key string) bool {
	if key == "" || len(key) > 64 {
		return false
	}
	for i := range len(key) {
		if key[i] < 0x21 || key[i] > 0x7e {
			return false
		}
	}
	return true
}

// CreateOrder makes an order holding seats, under an idempotency key: the
// same key with the same request returns the order it made, and sends a
// hold whose outcome was not learned again. The order is held, or
// rejected if the seats were not to be had; holding, if the inventory did
// not answer in time; or it is not made, a *TakenError, if a count of the
// seats made less than SeatsFor ago has one of them taken. created tells a
// new order from one made before. Only a new order needs an entry: the
// same request made again finds its order after the entry has expired.
func (s *Service) CreateOrder(ctx context.Context, b Buyer, key string, no NewOrder) (o Order, created bool, err error) {
	if !validKey(key) {
		return Order{}, false, invalid("an Idempotency-Key of 1 to 64 printable characters is required")
	}
	seats := slices.Sorted(slices.Values(no.Seats))
	switch {
	case no.Sale == "":
		return Order{}, false, invalid("sale is required")
	case len(seats) == 0 || len(seats) > s.PerBuyer:
		return Order{}, false, invalid("an order has 1 to %d seats", s.PerBuyer)
	case len(slices.Compact(slices.Clone(seats))) != len(seats):
		return Order{}, false, invalid("a seat is given twice")
	}
	hash := sha256.Sum256([]byte(no.Sale + "\n" + strings.Join(seats, ",")))
	err = s.tx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT 1 FROM buyers WHERE id = $1 FOR UPDATE`, b.ID); err != nil {
			return err
		}
		o, err = scanOrder(tx.QueryRow(ctx, `SELECT `+orderColumns+` FROM orders WHERE buyer_id = $1 AND idempotency_key = $2`, b.ID, key))
		if err == nil {
			if string(o.hash) != string(hash[:]) {
				return ErrKeyReused
			}
			return nil
		}
		if !errors.Is(err, ErrNotFound) {
			return err
		}
		sale, err := loadSale(ctx, tx, no.Sale)
		if errors.Is(err, ErrNotFound) {
			return invalid("no sale %s", no.Sale)
		}
		if err != nil {
			return err
		}
		if sale.Status != SaleOpen {
			return ErrSaleNotOpen
		}
		for _, seat := range seats {
			if !slices.Contains(sale.Seats, seat) {
				return invalid("the venue has no seat %q", seat)
			}
		}
		if s.Gate != nil {
			if err = s.Gate.Let(no.Entry, b.ID, sale.ID); err != nil {
				return err
			}
		}
		// A seat a fresh count has taken is refused here, cheaply; only the
		// ledger gives seats.
		if t, ok := s.seatsNow(sale.ID); ok {
			for _, seat := range seats {
				if st, ok := t.Seats[seat]; ok && st != inventory.Free {
					return &TakenError{Seat: seat}
				}
			}
		}
		var have int
		if err = tx.QueryRow(ctx, `SELECT coalesce(sum(cardinality(seats)), 0) FROM orders
			WHERE buyer_id = $1 AND sale_id = $2 AND status = ANY($3)`, b.ID, sale.ID, active).Scan(&have); err != nil {
			return err
		}
		if have+len(seats) > s.PerBuyer {
			return &LimitError{Max: s.PerBuyer, Have: have, Want: len(seats)}
		}
		deadline := s.now().Add(s.Reservation).Truncate(time.Millisecond)
		o, err = scanOrder(tx.QueryRow(ctx, `INSERT INTO orders (id, buyer_id, sale_id, idempotency_key, request_hash,
			seats, amount, deadline, status) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) RETURNING `+orderColumns,
			newID("ord_", 16), b.ID, sale.ID, key, hash[:], seats, sale.Price*int64(len(seats)), deadline, Holding))
		if err != nil {
			return err
		}
		if err = note(ctx, tx, o.ID, Holding, strings.Join(seats, " ")); err != nil {
			return err
		}
		opts := s.options()
		opts.RunAt, opts.UniqueKey = deadline, "expire "+o.ID
		_, err = s.conveyor.EnqueueTx(ctx, tx, expireOrder{ref{o.ID}}, opts)
		created = true
		return err
	})
	if err != nil {
		return Order{}, false, err
	}
	if o.Status == Holding {
		o, err = s.hold(ctx, o)
	}
	return o, created, err
}

// hold holds a holding order's seats, until its deadline. If the ledger
// does not answer, the order stays holding: the same request made again
// tries again, and at the deadline the expiry releases whatever was held.
func (s *Service) hold(ctx context.Context, o Order) (Order, error) {
	if !s.now().Before(o.Deadline) {
		return o, nil
	}
	h, err := o.hold()
	if err != nil {
		return Order{}, err
	}
	lctx, cancel := context.WithTimeout(ctx, s.LedgerTimeout)
	defer cancel()
	err = s.inv.Hold(lctx, h)
	status, reason := Held, ""
	var taken *inventory.TakenError
	switch {
	case errors.As(err, &taken):
		status, reason = Rejected, ReasonSeatTaken+":"+taken.Seat
	case errors.Is(err, inventory.ErrNotOpen):
		status, reason = Rejected, ReasonSaleNotOpen
	case err != nil:
		s.logger.Warn("holding seats, the outcome is unknown", "order", o.ID, "err", err)
		return o, nil
	}
	err = s.tx(ctx, func(tx pgx.Tx) error {
		o, _, err = transition(ctx, tx, o.ID, []string{Holding}, status, reason)
		return err
	})
	return o, err
}

func (o Order) hold() (inventory.Hold, error) {
	return inventory.NewHold(o.Sale, o.ID, o.Seats, o.Deadline)
}

// Order returns one of the buyer's orders.
func (s *Service) Order(ctx context.Context, b Buyer, id string) (Order, error) {
	o, err := loadOrder(ctx, s.pool, id, false)
	if err == nil && o.Buyer != b.ID {
		return Order{}, ErrNotFound
	}
	return o, err
}

// Orders returns the buyer's orders, the latest first.
func (s *Service) Orders(ctx context.Context, b Buyer) ([]Order, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+orderColumns+` FROM orders WHERE buyer_id = $1 ORDER BY created_at DESC LIMIT 100`, b.ID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Order, error) { return scanOrder(r) })
}

// Timeline returns what happened to an order, in order.
func (s *Service) Timeline(ctx context.Context, id string) ([]Event, error) {
	rows, err := s.pool.Query(ctx, `SELECT status, detail, at FROM order_events WHERE order_id = $1 ORDER BY id`, id)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Event])
}

var scenarios = []string{settleclient.ScenarioOK, settleclient.ScenarioDeclined, settleclient.ScenarioInsufficientFunds,
	settleclient.ScenarioBankTimeout, settleclient.ScenarioBankSlow}

// Pay starts paying a held order, the payment answering as settle's
// sandbox scenario says. Paying it again with the same scenario returns
// it as it is.
func (s *Service) Pay(ctx context.Context, b Buyer, id, scenario string) (o Order, err error) {
	if scenario == "" {
		scenario = settleclient.ScenarioOK
	}
	if !slices.Contains(scenarios, scenario) {
		return Order{}, invalid("scenario is one of %s", strings.Join(scenarios, ", "))
	}
	err = s.tx(ctx, func(tx pgx.Tx) error {
		if o, err = s.own(ctx, tx, b, id); err != nil {
			return err
		}
		switch {
		case o.Scenario != "":
			if o.Scenario != scenario {
				return &StateError{Action: "pay with " + scenario, Status: "paid with " + o.Scenario}
			}
			return nil
		case o.Status != Held:
			return &StateError{Action: "pay", Status: o.Status}
		case !s.now().Before(o.Deadline):
			return ErrExpired
		}
		if _, err = tx.Exec(ctx, `UPDATE orders SET scenario = $2 WHERE id = $1`, id, scenario); err != nil {
			return err
		}
		if o, _, err = transition(ctx, tx, id, []string{Held}, Paying, ""); err != nil {
			return err
		}
		return s.startPayment(ctx, tx, o)
	})
	return o, err
}

// own locks one of the buyer's orders.
func (s *Service) own(ctx context.Context, tx pgx.Tx, b Buyer, id string) (Order, error) {
	o, err := loadOrder(ctx, tx, id, true)
	if err == nil && o.Buyer != b.ID {
		return Order{}, ErrNotFound
	}
	return o, err
}

// Cancel gives up an order before it is paid: its seats are released at
// once if the inventory answers, and by its expiry if not.
func (s *Service) Cancel(ctx context.Context, b Buyer, id string) (o Order, err error) {
	err = s.tx(ctx, func(tx pgx.Tx) error {
		if o, err = s.own(ctx, tx, b, id); err != nil {
			return err
		}
		switch o.Status {
		case Holding, Held:
			o, _, err = transition(ctx, tx, id, []string{Holding, Held}, Cancelled, "")
			return err
		case Cancelled:
			return nil
		}
		return &StateError{Action: "cancel", Status: o.Status}
	})
	if err != nil {
		return Order{}, err
	}
	if err := s.release(ctx, o); err != nil {
		s.logger.Warn("releasing a cancelled order, its expiry will", "order", id, "err", err)
	}
	return o, nil
}

// release releases an order's hold, if it has one that is not sold.
func (s *Service) release(ctx context.Context, o Order) error {
	h, err := o.hold()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, s.LedgerTimeout)
	defer cancel()
	err = s.inv.Release(ctx, h)
	if errors.Is(err, inventory.ErrReleased) || errors.Is(err, inventory.ErrNotHeld) {
		return nil
	}
	return err
}

// Refund refunds a confirmed order whose tickets were not used: they are
// revoked at once, the payment refunded and the seats put back on sale.
func (s *Service) Refund(ctx context.Context, b Buyer, id string) (o Order, err error) {
	err = s.tx(ctx, func(tx pgx.Tx) error {
		if o, err = s.own(ctx, tx, b, id); err != nil {
			return err
		}
		switch {
		case o.Status == Refunding && o.Reason == ReasonRequested, o.Status == Refunded && o.Reason == ReasonRequested:
			return nil
		case o.Status != Confirmed:
			return &StateError{Action: "refund", Status: o.Status}
		}
		// A closing sale's seats are not put back on sale.
		if sale, err := loadSale(ctx, tx, o.Sale); err != nil {
			return err
		} else if sale.Status != SaleOpen {
			return ErrSaleNotOpen
		}
		var used int
		if err = tx.QueryRow(ctx, `SELECT count(*) FROM (SELECT used_at FROM tickets WHERE order_id = $1 FOR UPDATE) t
			WHERE used_at IS NOT NULL`, id).Scan(&used); err != nil {
			return err
		}
		if used > 0 {
			return ErrTicketUsed
		}
		if _, err = tx.Exec(ctx, `UPDATE tickets SET revoked_at = now() WHERE order_id = $1`, id); err != nil {
			return err
		}
		if o, _, err = transition(ctx, tx, id, []string{Confirmed}, Refunding, ReasonRequested); err != nil {
			return err
		}
		return s.startRefund(ctx, tx, o)
	})
	return o, err
}

// Tickets

// Tickets returns an order's tickets with their codes.
func (s *Service) Tickets(ctx context.Context, order string) ([]Ticket, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+ticketColumns+` FROM tickets WHERE order_id = $1 ORDER BY seat`, order)
	if err != nil {
		return nil, err
	}
	ts, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Ticket, error) { return scanTicket(r) })
	for i := range ts {
		ts[i].Code = s.signer.Code(ts[i].ID)
	}
	return ts, err
}

// Admit lets a ticket's holder in, once: a code used before is a
// *UsedError, a refunded ticket's ErrRevoked and anything not signed by
// rush ErrForged.
func (s *Service) Admit(ctx context.Context, code string) (Ticket, error) {
	id, ok := s.signer.Parse(code)
	if !ok {
		return Ticket{}, ErrForged
	}
	t, err := scanTicket(s.pool.QueryRow(ctx, `UPDATE tickets SET used_at = now()
		WHERE id = $1 AND used_at IS NULL AND revoked_at IS NULL RETURNING `+ticketColumns, id))
	if !errors.Is(err, ErrNotFound) {
		return t, err
	}
	if t, err = scanTicket(s.pool.QueryRow(ctx, `SELECT `+ticketColumns+` FROM tickets WHERE id = $1`, id)); err != nil {
		return Ticket{}, err
	}
	switch {
	case t.RevokedAt != nil:
		return t, ErrRevoked
	case t.UsedAt != nil:
		return t, &UsedError{At: *t.UsedAt}
	}
	return Ticket{}, fmt.Errorf("ticket %s was neither admitted nor used", id)
}
