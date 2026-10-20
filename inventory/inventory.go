// Package inventory keeps a sale's seats in the ledger, and only there.
//
// Every seat is an account that cannot go negative, funded with one unit
// from the sale's venue account when the sale opens. Holding a seat is a
// pending transfer of that unit to the sale's sold account, selling it posts
// the transfer and releasing it voids it. A second hold on a seat would
// overdraw it, so the ledger itself refuses to sell a seat twice, and for
// every sale free + held + sold = capacity.
//
// An order holds its seats in one batch, so it gets all of them or none.
// The batch starts with the order's marker, a transfer of as many units as
// it holds seats from the venue to the booked account, carrying the hold's
// deadline: the same order holding other seats, more or fewer of them or
// until another deadline conflicts with it. The holds' IDs carry their
// number too, so selling or releasing an order settles all of its seats or,
// asked for the wrong number, none: an order is never split.
//
// Once a hold's deadline has passed, Expire releases it; until then it can
// still be sold. Exactly one of selling and releasing wins.
//
// A refunded order returns its seats: each goes back from the sold account
// to its seat, which is free again and can be sold to someone else.
//
// Every ID is derived from the sale, the order and the seat, so a write
// whose outcome is unknown is sent again unchanged and repeats nothing.
package inventory

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Easlkad/rush/ledger"
)

// Prefix starts every account and transfer rush keeps in the ledger it
// shares with settle.
const Prefix = "rush_"

// Limits on a sale and an order.
const (
	MaxSeats      = 1000
	MaxOrderSeats = 8
	maxSaleID     = 16
	maxOrderID    = 24
	maxSeatCode   = 8
)

var (
	// ErrNotOpen: the sale has no such seat: it never opened, or it closed.
	ErrNotOpen = errors.New("inventory: sale not open")
	// ErrConflict: the order already holds other seats, or the same seats
	// until another deadline.
	ErrConflict = errors.New("inventory: order already holds other seats")
	// ErrNotHeld: the order holds nothing, or not as many seats.
	ErrNotHeld = errors.New("inventory: order holds no such seats")
	// ErrReleased: the order's hold was released, by the order or because
	// it expired, before it could be sold.
	ErrReleased = errors.New("inventory: hold released")
	// ErrSold: the order's hold was sold, so it cannot be released.
	ErrSold = errors.New("inventory: hold sold")
)

// TakenError reports a seat another order holds or bought.
type TakenError struct {
	Seat string
}

func (e *TakenError) Error() string { return "inventory: seat " + e.Seat + " is taken" }

// Sale is a sale's seat map.
type Sale struct {
	ID    string
	Seats []string
}

// Grid returns the seats of rows of perRow seats: A1, A2, … B1, …
func Grid(rows, perRow int) []string {
	seats := make([]string, 0, rows*perRow)
	for r := range rows {
		for n := 1; n <= perRow; n++ {
			seats = append(seats, rowName(r)+strconv.Itoa(n))
		}
	}
	return seats
}

func rowName(r int) string {
	if r < 26 {
		return string(rune('A' + r))
	}
	return rowName(r/26-1) + string(rune('A'+r%26))
}

// Validate checks the sale's ID and seats.
func (s Sale) Validate() error {
	if !validName(s.ID, maxSaleID, false) {
		return fmt.Errorf("inventory: invalid sale ID %q", s.ID)
	}
	if len(s.Seats) == 0 || len(s.Seats) > MaxSeats {
		return fmt.Errorf("inventory: a sale has 1 to %d seats, not %d", MaxSeats, len(s.Seats))
	}
	seen := make(map[string]bool, len(s.Seats))
	for _, seat := range s.Seats {
		if !validName(seat, maxSeatCode, false) {
			return fmt.Errorf("inventory: invalid seat %q", seat)
		}
		if seen[seat] {
			return fmt.Errorf("inventory: seat %s twice", seat)
		}
		seen[seat] = true
	}
	return nil
}

// validName reports whether s is 1 to max letters and digits, and with
// dashes, also - and _.
func validName(s string, max int, dashes bool) bool {
	if s == "" || len(s) > max {
		return false
	}
	for i := range len(s) {
		switch c := s[i]; {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case dashes && (c == '-' || c == '_'):
		default:
			return false
		}
	}
	return true
}

// The ledger's names for a sale's accounts and transfers, all under
// SalePrefix: accounts venue, sold, booked, ready and s.<seat>; transfers
// f.<seat> (funding), o.<order> (the order's marker), h.<order>.<n>.<i>
// (hold of the i-th of the order's n seats), p.…, v.… and r.… with the
// same suffix (its sale, its release and its return) and x.… (sweeps when
// the sale closes).

// SalePrefix starts the IDs of everything the sale keeps in the ledger.
func SalePrefix(sale string) string { return Prefix + sale + ":" }

func venueID(sale string) string         { return SalePrefix(sale) + "venue" }
func soldID(sale string) string          { return SalePrefix(sale) + "sold" }
func bookedID(sale string) string        { return SalePrefix(sale) + "booked" }
func readyID(sale string) string         { return SalePrefix(sale) + "ready" }
func seatID(sale, seat string) string    { return SalePrefix(sale) + "s." + seat }
func fundID(sale, seat string) string    { return SalePrefix(sale) + "f." + seat }
func markerID(sale, order string) string { return SalePrefix(sale) + "o." + order }
func holdsPrefix(sale string) string     { return SalePrefix(sale) + "h." }

func holdID(sale, order string, n, i int) string { return settleID("h", sale, order, n, i) }
func postID(sale, order string, n, i int) string { return settleID("p", sale, order, n, i) }
func voidID(sale, order string, n, i int) string { return settleID("v", sale, order, n, i) }
func returnID(sale, order string, n, i int) string {
	return settleID("r", sale, order, n, i)
}

func settleID(kind, sale, order string, n, i int) string {
	return fmt.Sprintf("%s%s.%s.%d.%d", SalePrefix(sale), kind, order, n, i)
}

// sweepID names the transfer that empties an account when the sale
// closes; credits, the account's credits when it was read, tells sweeps
// of the same account apart.
func sweepID(sale, account string, credits uint64) string {
	return fmt.Sprintf("%sx.%s.%d", SalePrefix(sale), account, credits)
}

// openBatches returns the batches that open a sale, in order: the venue,
// sold and booked accounts, then the seats, each made and funded in one
// batch, then the ready marker.
func openBatches(s Sale) [][]ledger.Event {
	batches := [][]ledger.Event{{
		ledger.NewAccount(venueID(s.ID), 0),
		ledger.NewAccount(soldID(s.ID), 0),
		ledger.NewAccount(bookedID(s.ID), 0),
	}}
	for chunk := range slices.Chunk(s.Seats, ledger.MaxBatch/2) {
		var b []ledger.Event
		for _, seat := range chunk {
			b = append(b,
				ledger.NewAccount(seatID(s.ID, seat), ledger.DebitsMustNotExceedCredits),
				ledger.NewTransfer(fundID(s.ID, seat), venueID(s.ID), seatID(s.ID, seat), 1, 0, ""))
		}
		batches = append(batches, b)
	}
	return append(batches, []ledger.Event{ledger.NewAccount(readyID(s.ID), 0)})
}

// Hold is an order's claim on some seats of a sale until a deadline.
type Hold struct {
	Sale     string
	Order    string
	Seats    []string // sorted
	Deadline time.Time
}

// NewHold returns the hold of seats by an order, checking them.
func NewHold(sale, order string, seats []string, deadline time.Time) (Hold, error) {
	h := Hold{Sale: sale, Order: order, Seats: slices.Sorted(slices.Values(seats)), Deadline: deadline.Truncate(time.Millisecond)}
	switch {
	case !validName(sale, maxSaleID, false):
		return Hold{}, fmt.Errorf("inventory: invalid sale ID %q", sale)
	case !validName(order, maxOrderID, true):
		return Hold{}, fmt.Errorf("inventory: invalid order ID %q", order)
	case len(seats) == 0 || len(seats) > MaxOrderSeats:
		return Hold{}, fmt.Errorf("inventory: an order holds 1 to %d seats, not %d", MaxOrderSeats, len(seats))
	case deadline.UnixMilli() <= 0:
		return Hold{}, errors.New("inventory: a hold needs a deadline")
	}
	for i, seat := range h.Seats {
		if !validName(seat, maxSeatCode, false) {
			return Hold{}, fmt.Errorf("inventory: invalid seat %q", seat)
		}
		if i > 0 && h.Seats[i-1] == seat {
			return Hold{}, fmt.Errorf("inventory: seat %s twice", seat)
		}
	}
	return h, nil
}

// note is what the order's marker and holds carry: the deadline.
func (h Hold) note() string { return fmt.Sprintf("exp=%d", h.Deadline.UnixMilli()) }

// holdEvents returns the order's marker, then a hold per seat.
func (h Hold) holdEvents() []ledger.Event {
	n := len(h.Seats)
	events := []ledger.Event{ledger.NewTransfer(markerID(h.Sale, h.Order), venueID(h.Sale), bookedID(h.Sale), uint64(n), 0, h.note())}
	for i, seat := range h.Seats {
		events = append(events, ledger.NewTransfer(holdID(h.Sale, h.Order, n, i), seatID(h.Sale, seat), soldID(h.Sale), 1, ledger.Pending, h.note()))
	}
	return events
}

func sellEvents(sale, order string, n int) []ledger.Event {
	events := make([]ledger.Event, n)
	for i := range n {
		events[i] = ledger.Post(postID(sale, order, n, i), holdID(sale, order, n, i))
	}
	return events
}

func releaseEvents(sale, order string, n int) []ledger.Event {
	events := make([]ledger.Event, n)
	for i := range n {
		events[i] = ledger.Void(voidID(sale, order, n, i), holdID(sale, order, n, i))
	}
	return events
}

// settled is what the ID of a hold, or of its sale or release, says.
type settled struct {
	kind, sale, order string
	n, index          int
}

// parseSettle reads <prefix><sale>:<kind>.<order>.<n>.<i>.
func parseSettle(id string) (settled, bool) {
	rest, ok := strings.CutPrefix(id, Prefix)
	if !ok {
		return settled{}, false
	}
	sale, rest, ok := strings.Cut(rest, ":")
	if !ok || len(rest) < 2 || rest[1] != '.' {
		return settled{}, false
	}
	parts := strings.Split(rest[2:], ".")
	if len(parts) != 3 {
		return settled{}, false
	}
	n, err1 := strconv.Atoi(parts[1])
	i, err2 := strconv.Atoi(parts[2])
	if err1 != nil || err2 != nil || n < 1 || n > MaxOrderSeats || i < 0 || i >= n {
		return settled{}, false
	}
	return settled{kind: rest[:1], sale: sale, order: parts[0], n: n, index: i}, true
}

// deadlineOf reads a deadline from a note.
func deadlineOf(note string) (time.Time, bool) {
	ms, ok := strings.CutPrefix(note, "exp=")
	if !ok {
		return time.Time{}, false
	}
	v, err := strconv.ParseInt(ms, 10, 64)
	return time.UnixMilli(v), err == nil && v > 0
}

// SeatState is where a seat stands.
type SeatState uint8

const (
	Free SeatState = iota + 1
	Held
	Sold
)

func (s SeatState) String() string {
	switch s {
	case Free:
		return "free"
	case Held:
		return "held"
	case Sold:
		return "sold"
	}
	return ""
}

func (s SeatState) MarshalText() ([]byte, error) { return []byte(s.String()), nil }

// Tally is a sale's seats as the ledger holds them.
type Tally struct {
	// Ready: the sale has opened. Before, the seats made so far are
	// counted.
	Ready bool
	// Closing: the sale is being emptied; the counts are left zero.
	Closing  bool
	Capacity int
	Free     int
	Held     int
	Sold     int
	Seats    map[string]SeatState
}

// TallyOf counts a sale's seats from its accounts, checking that they add
// up: every seat funded once, given back once per sale it was returned
// from, and either free, held or sold, the sold account holding exactly
// the held and sold seats, and the venue having
// funded exactly the seats there are and the orders' markers. An error
// means the inventory is broken.
func TallyOf(sale string, accounts []ledger.Account) (Tally, error) {
	return tallyOf(sale, accounts, true)
}

// SeatsOf counts a sale's seats from its accounts as each seat's account
// has it, checking each seat but not the accounts against each other: it
// is for accounts read in pages, which are not of one moment.
func SeatsOf(sale string, accounts []ledger.Account) (Tally, error) {
	return tallyOf(sale, accounts, false)
}

func tallyOf(sale string, accounts []ledger.Account, strict bool) (Tally, error) {
	t := Tally{Seats: map[string]SeatState{}}
	var venue, sold, booked *ledger.Account
	prefix := SalePrefix(sale)
	for i := range accounts {
		a := &accounts[i]
		name, ok := strings.CutPrefix(a.ID, prefix)
		if !ok {
			return Tally{}, fmt.Errorf("inventory: account %s is not the sale's", a.ID)
		}
		switch seat, isSeat := strings.CutPrefix(name, "s."); {
		case name == "venue":
			venue = a
		case name == "sold":
			sold = a
		case name == "booked":
			booked = a
		case name == "ready":
			t.Ready = true
		case isSeat:
			st, err := seatState(*a)
			if err != nil {
				return Tally{}, fmt.Errorf("inventory: seat %s: %w", seat, err)
			}
			t.Seats[seat] = st
		default:
			return Tally{}, fmt.Errorf("inventory: unknown account %s", a.ID)
		}
	}
	if venue == nil || sold == nil || booked == nil {
		switch {
		case len(t.Seats) == 0 && !t.Ready && venue == nil && sold == nil && booked == nil:
			return t, nil
		case !strict:
			// Removed between pages.
			return Tally{Closing: true}, nil
		}
		return Tally{}, errors.New("inventory: a sale without its venue, sold or booked account")
	}
	if venue.CreditsPosted > 0 || booked.DebitsPosted > 0 {
		return Tally{Closing: true}, nil
	}
	for _, st := range t.Seats {
		switch st {
		case Free:
			t.Free++
		case Held:
			t.Held++
		case Sold:
			t.Sold++
		}
	}
	t.Capacity = len(t.Seats)
	switch {
	case !strict:
	case venue.DebitsPosted != uint64(t.Capacity)+booked.CreditsPosted || venue.DebitsPending+venue.CreditsPending > 0:
		return Tally{}, fmt.Errorf("inventory: venue paid out %d, there are %d seats and %d booked", venue.DebitsPosted, t.Capacity, booked.CreditsPosted)
	case sold.CreditsPending != uint64(t.Held) || sold.DebitsPosted > sold.CreditsPosted ||
		sold.CreditsPosted-sold.DebitsPosted != uint64(t.Sold) || sold.DebitsPending > 0:
		return Tally{}, fmt.Errorf("inventory: sold account holds %d and has %d-%d, seats say %d held and %d sold",
			sold.CreditsPending, sold.CreditsPosted, sold.DebitsPosted, t.Held, t.Sold)
	case booked.CreditsPending+booked.DebitsPending > 0 || booked.CreditsPosted < uint64(t.Held+t.Sold):
		return Tally{}, fmt.Errorf("inventory: %d booked for %d held and %d sold seats", booked.CreditsPosted, t.Held, t.Sold)
	case t.Free+t.Held+t.Sold != t.Capacity:
		return Tally{}, fmt.Errorf("inventory: %d free + %d held + %d sold != %d", t.Free, t.Held, t.Sold, t.Capacity)
	}
	return t, nil
}

// seatState reads a seat's account: credited once when funded and once
// per return, debited once per sale. A seat is sold when it was credited
// as often as it was sold, and otherwise free or held.
func seatState(a ledger.Account) (SeatState, error) {
	switch {
	case a.Flags != ledger.DebitsMustNotExceedCredits:
		return 0, fmt.Errorf("flags %d", a.Flags)
	case a.CreditsPending != 0 || a.CreditsPosted == 0 || a.DebitsPosted > a.CreditsPosted || a.CreditsPosted-a.DebitsPosted > 1:
		return 0, fmt.Errorf("funded or returned %d (+%d pending) and sold %d times", a.CreditsPosted, a.CreditsPending, a.DebitsPosted)
	case a.CreditsPosted == a.DebitsPosted:
		if a.DebitsPending > 0 {
			return 0, fmt.Errorf("sold and held %d more times", a.DebitsPending)
		}
		return Sold, nil
	case a.DebitsPending > 1:
		return 0, fmt.Errorf("held %d times", a.DebitsPending)
	case a.DebitsPending == 1:
		return Held, nil
	}
	return Free, nil
}

// CheckHolds checks a sale's transfers, all of them in the order they were
// made: every order's marker made with all of its holds, each one unit of
// a distinct seat to the sold account and carrying the marker's deadline;
// an order's holds sold or released together; a hold sold exactly when its
// sale was made and released exactly when its release was; a return only
// of a sold hold's seat, once; and every hold made on a seat that was
// neither held nor sold, or sold and returned since.
func CheckHolds(sale string, transfers []ledger.Transfer) error {
	prefix := SalePrefix(sale)
	type order struct {
		marker ledger.Transfer
		holds  []ledger.Transfer
		seats  map[string]bool
		seq    uint64 // of the first hold
	}
	orders := map[string]*order{}
	var names []string
	holds := map[string]ledger.Transfer{}
	settlements := map[string]ledger.TransferFlags{}
	// The hold a seat is held or sold by, as of the transfer read.
	heldBy, soldBy := map[string]string{}, map[string]string{}
	for _, t := range transfers {
		name, ok := strings.CutPrefix(t.ID, prefix)
		if !ok {
			return fmt.Errorf("inventory: transfer %s is not the sale's", t.ID)
		}
		switch kind, rest, _ := strings.Cut(name, "."); kind {
		case "f", "x":
		case "o":
			if t.Flags != 0 || t.Debit != venueID(sale) || t.Credit != bookedID(sale) || t.Amount < 1 || t.Amount > MaxOrderSeats {
				return fmt.Errorf("inventory: malformed marker %+v", t)
			}
			if _, ok := deadlineOf(t.Note); !ok {
				return fmt.Errorf("inventory: marker %s has no deadline: %q", t.ID, t.Note)
			}
			orders[rest] = &order{marker: t, seats: map[string]bool{}}
			names = append(names, rest)
		case "h":
			s, ok := parseSettle(t.ID)
			o := orders[s.order]
			switch {
			case !ok || s.sale != sale:
				return fmt.Errorf("inventory: malformed hold %s", t.ID)
			case o == nil:
				return fmt.Errorf("inventory: hold %s without its order's marker", t.ID)
			case t.Flags != ledger.Pending || t.Amount != 1 || t.Credit != soldID(sale) || !strings.HasPrefix(t.Debit, prefix+"s."):
				return fmt.Errorf("inventory: hold %s is not one seat to the sold account: %+v", t.ID, t)
			case uint64(s.n) != o.marker.Amount || t.Note != o.marker.Note:
				return fmt.Errorf("inventory: hold %s (%q) does not match its marker (%d, %q)", t.ID, t.Note, o.marker.Amount, o.marker.Note)
			case o.seats[t.Debit]:
				return fmt.Errorf("inventory: order %s holds %s twice", s.order, t.Debit)
			case len(o.holds) > 0 && t.Seq != o.seq+uint64(len(o.holds)), len(o.holds) == 0 && t.Seq != o.marker.Seq+1:
				return fmt.Errorf("inventory: hold %s was not made with its order's marker", t.ID)
			}
			if other, ok := heldBy[t.Debit]; ok {
				return fmt.Errorf("inventory: %s is held by both %s and %s", t.Debit, other, t.ID)
			}
			if other, ok := soldBy[t.Debit]; ok {
				return fmt.Errorf("inventory: %s is held by %s while sold by %s", t.Debit, t.ID, other)
			}
			if len(o.holds) == 0 {
				o.seq = t.Seq
			}
			o.seats[t.Debit] = true
			o.holds = append(o.holds, t)
			holds[t.ID] = t
			heldBy[t.Debit] = t.ID
		case "p", "v":
			want := ledger.PostPending
			if kind == "v" {
				want = ledger.VoidPending
			}
			if t.Flags != want || t.PendingID != prefix+"h."+rest {
				return fmt.Errorf("inventory: %s does not settle its hold: %+v", t.ID, t)
			}
			h, ok := holds[t.PendingID]
			if !ok {
				return fmt.Errorf("inventory: %s settles a hold made after it", t.ID)
			}
			if other, ok := settlements[t.PendingID]; ok {
				return fmt.Errorf("inventory: hold %s settled twice (%d, %d)", t.PendingID, other, t.Flags)
			}
			settlements[t.PendingID] = t.Flags
			delete(heldBy, h.Debit)
			if kind == "p" {
				soldBy[h.Debit] = h.ID
			}
		case "r":
			h, ok := holds[prefix+"h."+rest]
			switch {
			case !ok || settlements[h.ID] != ledger.PostPending:
				return fmt.Errorf("inventory: %s returns a hold not sold before it", t.ID)
			case t.Flags != 0 || t.Amount != 1 || t.Debit != soldID(sale) || t.Credit != h.Debit:
				return fmt.Errorf("inventory: %s does not return %s's seat: %+v", t.ID, h.ID, t)
			case soldBy[h.Debit] != h.ID:
				return fmt.Errorf("inventory: %s returns %s, which %s does not have", t.ID, h.Debit, h.ID)
			}
			delete(soldBy, h.Debit)
		default:
			return fmt.Errorf("inventory: unknown transfer %s", t.ID)
		}
	}
	for _, name := range names {
		o := orders[name]
		if uint64(len(o.holds)) != o.marker.Amount {
			return fmt.Errorf("inventory: order %s holds %d of its %d seats", name, len(o.holds), o.marker.Amount)
		}
		for _, t := range o.holds {
			want := ledger.Open
			switch settlements[t.ID] {
			case ledger.PostPending:
				want = ledger.Posted
			case ledger.VoidPending:
				want = ledger.Voided
			}
			switch {
			case t.State != want:
				return fmt.Errorf("inventory: hold %s is %s, its settlements say %s", t.ID, t.State, want)
			case t.State != o.holds[0].State:
				return fmt.Errorf("inventory: order %s is split: %s %s, %s %s", name, o.holds[0].ID, o.holds[0].State, t.ID, t.State)
			}
		}

	}
	return nil
}

// openOrder is an order with open holds.
type openOrder struct {
	sale, order string
	n           int
	deadline    time.Time
}

// openOrders groups open hold transfers by sale and order, in the order
// the first of each was made.
func openOrders(transfers []ledger.Transfer) []openOrder {
	var out []openOrder
	seen := map[[2]string]bool{}
	for _, t := range transfers {
		s, ok := parseSettle(t.ID)
		deadline, ok2 := deadlineOf(t.Note)
		if !ok || !ok2 || s.kind != "h" {
			continue
		}
		if k := [2]string{s.sale, s.order}; !seen[k] {
			seen[k] = true
			out = append(out, openOrder{sale: s.sale, order: s.order, n: s.n, deadline: deadline})
		}
	}
	return out
}
