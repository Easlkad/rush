package inventory

import (
	"slices"
	"strings"
	"time"

	"github.com/Easlkad/rush/ledger"
)

// OrderState is where an order's hold stands.
type OrderState uint8

const (
	// OrderHeld: the seats are held.
	OrderHeld OrderState = iota + 1
	// OrderSold: the seats were sold.
	OrderSold
	// OrderReleased: the hold was released.
	OrderReleased
	// OrderReturned: the seats were sold and put back on sale.
	OrderReturned
)

func (s OrderState) String() string {
	switch s {
	case OrderHeld:
		return "held"
	case OrderSold:
		return "sold"
	case OrderReleased:
		return "released"
	case OrderReturned:
		return "returned"
	}
	return ""
}

func (s OrderState) MarshalText() ([]byte, error) { return []byte(s.String()), nil }

// OrderHold is an order as the ledger has it.
type OrderHold struct {
	Order    string
	Seats    []string // sorted
	Deadline time.Time
	State    OrderState
}

// Hold returns the hold, to sell, release or return it with.
func (o OrderHold) Hold(sale string) (Hold, error) {
	return NewHold(sale, o.Order, o.Seats, o.Deadline)
}

// Book is a sale's orders and seats as its transfers have them.
type Book struct {
	Orders map[string]OrderHold
	// Seats are the seats held or sold; the rest are free.
	Seats map[string]SeatState
}

// BookOf reads a sale's orders and seats from its transfers, all of them
// as Transfers lists them, after checking them with CheckHolds.
//
// Transfers are read in pages while the sale goes on, in the order they
// were made: a hold read open may have its sale or release listed after
// it, made while the later pages were read. Such a hold is taken as that
// later transfer says, so the book is the sale as of the last page.
func BookOf(sale string, transfers []ledger.Transfer) (Book, error) {
	transfers = slices.Clone(transfers)
	settledBy := map[string]ledger.State{}
	for _, t := range transfers {
		switch t.Flags {
		case ledger.PostPending:
			settledBy[t.PendingID] = ledger.Posted
		case ledger.VoidPending:
			settledBy[t.PendingID] = ledger.Voided
		}
	}
	for i, t := range transfers {
		if st, ok := settledBy[t.ID]; ok && t.State == ledger.Open {
			transfers[i].State = st
		}
	}
	if err := CheckHolds(sale, transfers); err != nil {
		return Book{}, err
	}
	b := Book{Orders: map[string]OrderHold{}, Seats: map[string]SeatState{}}
	seatPrefix := SalePrefix(sale) + "s."
	returned := map[string]bool{}
	for _, t := range transfers {
		s, ok := parseSettle(t.ID)
		if !ok {
			continue
		}
		switch s.kind {
		case "h":
			o := b.Orders[s.order]
			o.Order = s.order
			o.Deadline, _ = deadlineOf(t.Note)
			o.Seats = append(o.Seats, strings.TrimPrefix(t.Debit, seatPrefix))
			switch t.State {
			case ledger.Open:
				o.State = OrderHeld
			case ledger.Posted:
				o.State = OrderSold
			case ledger.Voided:
				o.State = OrderReleased
			}
			b.Orders[s.order] = o
		case "r":
			returned[s.order] = true
		}
	}
	for id, o := range b.Orders {
		slices.Sort(o.Seats)
		if o.State == OrderSold && returned[id] {
			o.State = OrderReturned
		}
		b.Orders[id] = o
		for _, seat := range o.Seats {
			switch o.State {
			case OrderHeld:
				b.Seats[seat] = Held
			case OrderSold:
				b.Seats[seat] = Sold
			}
		}
	}
	return b, nil
}

// Count counts the seats of a venue of capacity seats.
func (b Book) Count(capacity int) (free, held, sold int) {
	for _, st := range b.Seats {
		switch st {
		case Held:
			held++
		case Sold:
			sold++
		}
	}
	return capacity - held - sold, held, sold
}
