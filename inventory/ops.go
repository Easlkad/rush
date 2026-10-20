package inventory

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Easlkad/rush/ledger"
)

// ErrUnknown wraps the error of a write whose outcome is still unknown
// when the context ends. The same call made again learns it.
var ErrUnknown = errors.New("inventory: outcome unknown")

// Inventory keeps sales' seats in a ledger.
type Inventory struct {
	ledger ledger.Ledger
	// Backoff is the first wait before sending a write again whose
	// outcome is unknown; it doubles up to MaxBackoff.
	Backoff, MaxBackoff time.Duration
}

// New returns an inventory kept in l.
func New(l ledger.Ledger) *Inventory {
	return &Inventory{ledger: l, Backoff: 20 * time.Millisecond, MaxBackoff: 500 * time.Millisecond}
}

// write applies a batch, sending it again while its outcome is unknown.
// It returns nil, a *ledger.RefusedError or, once ctx ends, ErrUnknown.
func (inv *Inventory) write(ctx context.Context, events ...ledger.Event) error {
	wait := inv.Backoff
	for {
		_, err := inv.ledger.Write(ctx, events...)
		if _, refused := ledger.Refused(err); err == nil || refused {
			return err
		}
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return fmt.Errorf("%w: %w", ErrUnknown, err)
		case <-t.C:
		}
		wait = min(2*wait, inv.MaxBackoff)
	}
}

// Open opens a sale: its accounts and seats, then its ready marker. It
// takes a few batches; if it fails, call it again with the same sale.
func (inv *Inventory) Open(ctx context.Context, s Sale) error {
	if err := s.Validate(); err != nil {
		return err
	}
	for _, b := range openBatches(s) {
		if err := inv.write(ctx, b...); err != nil {
			return fmt.Errorf("inventory: open %s: %w", s.ID, err)
		}
	}
	return nil
}

// Hold holds the order's seats until its deadline, all of them or none.
// A seat someone has makes a *TakenError naming it. Holding again what
// the order holds changes nothing; holding anything else for it is
// ErrConflict.
func (inv *Inventory) Hold(ctx context.Context, h Hold) error {
	err := inv.write(ctx, h.holdEvents()...)
	r, refused := ledger.Refused(err)
	if !refused {
		return err
	}
	switch r.Code() {
	case ledger.ExceedsCredits:
		return &TakenError{Seat: h.Seats[r.Index()-1]} // after the marker
	case ledger.DebitNotFound, ledger.CreditNotFound:
		return ErrNotOpen
	case ledger.ExistsDifferent:
		return ErrConflict
	}
	return err
}

// Sell sells the order's hold of len(h.Seats) seats. ErrReleased: the hold
// was released first, and the order has nothing.
func (inv *Inventory) Sell(ctx context.Context, h Hold) error {
	return settleError(inv.write(ctx, sellEvents(h.Sale, h.Order, len(h.Seats))...))
}

// Release releases the order's hold of len(h.Seats) seats, so they are
// free again. ErrSold: the hold was sold first.
func (inv *Inventory) Release(ctx context.Context, h Hold) error {
	return settleError(inv.write(ctx, releaseEvents(h.Sale, h.Order, len(h.Seats))...))
}

func settleError(err error) error {
	r, refused := ledger.Refused(err)
	if !refused {
		return err
	}
	switch r.Code() {
	case ledger.AlreadyVoided:
		return ErrReleased
	case ledger.AlreadyPosted:
		return ErrSold
	case ledger.PendingNotFound:
		return ErrNotHeld
	}
	return err
}

// ErrNotSold: the order bought no such seats, so it has none to return.
var ErrNotSold = errors.New("inventory: order bought no such seats")

// Return puts the len(h.Seats) seats the order bought back on sale, once
// it is refunded. Returning them again changes nothing.
func (inv *Inventory) Return(ctx context.Context, h Hold) error {
	n := len(h.Seats)
	ids := make([]string, n)
	for i := range n {
		ids[i] = holdID(h.Sale, h.Order, n, i)
	}
	a, err := inv.ledger.Query(ctx, ledger.Query{Kind: ledger.LookupTransfers, IDs: ids})
	if err != nil {
		return err
	}
	if len(a.Transfers) != n {
		return ErrNotSold
	}
	// A sold hold stays sold, so what was read holds when the returns land.
	events := make([]ledger.Event, n)
	for i, t := range a.Transfers {
		if t.ID != ids[i] || t.State != ledger.Posted {
			return ErrNotSold
		}
		events[i] = ledger.NewTransfer(returnID(h.Sale, h.Order, n, i), soldID(h.Sale), t.Debit, 1, 0, "")
	}
	return inv.write(ctx, events...)
}

// Expire releases every hold, in every sale, whose deadline is at or
// before now and that is not sold yet. It returns how many orders it
// released.
func (inv *Inventory) Expire(ctx context.Context, now time.Time) (int, error) {
	open, err := ledger.ListTransfersOf(ctx, inv.ledger, Prefix, true)
	if err != nil {
		return 0, err
	}
	released := 0
	for _, h := range openOrders(open) {
		if h.deadline.After(now) {
			continue
		}
		switch err := settleError(inv.write(ctx, releaseEvents(h.sale, h.order, h.n)...)); {
		case err == nil:
			released++
		case errors.Is(err, ErrSold):
		default:
			return released, err
		}
	}
	return released, nil
}

// Seats counts a sale's seats as they are, each seat as its account has it.
// The accounts are read in pages, which are not one moment, so they are
// not checked against each other: Tally does that, for a sale nothing
// writes to meanwhile.
func (inv *Inventory) Seats(ctx context.Context, sale string) (Tally, error) {
	accounts, err := ledger.ListAccountsOf(ctx, inv.ledger, SalePrefix(sale))
	if err != nil {
		return Tally{}, err
	}
	return SeatsOf(sale, accounts)
}

// Tally counts a sale's seats and checks that they add up, for a sale
// nothing writes to while its pages are read.
func (inv *Inventory) Tally(ctx context.Context, sale string) (Tally, error) {
	accounts, err := ledger.ListAccountsOf(ctx, inv.ledger, SalePrefix(sale))
	if err != nil {
		return Tally{}, err
	}
	return TallyOf(sale, accounts)
}

// Transfers returns a sale's transfers, holds and their settlements included,
// in the order they were made.
func (inv *Inventory) Transfers(ctx context.Context, sale string) ([]ledger.Transfer, error) {
	return ledger.ListTransfersOf(ctx, inv.ledger, SalePrefix(sale), false)
}

// closeRounds bounds how often Close starts over because a hold or a sale
// came in while it emptied the sale.
const closeRounds = 10

// Close empties a sale and removes it from the ledger: it releases every
// open hold, sweeps the free seats and the sold account back to the venue
// and purges the sale. Holds still being made must stop first; one that
// lands meanwhile makes Close start over. Closing a sale that is gone
// changes nothing.
func (inv *Inventory) Close(ctx context.Context, sale string) error {
	prefix := SalePrefix(sale)
	for range closeRounds {
		open, err := ledger.ListTransfersOf(ctx, inv.ledger, holdsPrefix(sale), true)
		if err != nil {
			return err
		}
		for _, h := range openOrders(open) {
			if err := settleError(inv.write(ctx, releaseEvents(sale, h.order, h.n)...)); err != nil && !errors.Is(err, ErrSold) {
				return err
			}
		}
		accounts, err := ledger.ListAccountsOf(ctx, inv.ledger, prefix)
		if err != nil {
			return err
		}
		var sweeps []ledger.Event
		for _, a := range accounts {
			if a.ID == venueID(sale) || a.DebitsPending > 0 || a.CreditsPosted <= a.DebitsPosted {
				continue
			}
			name := a.ID[len(prefix):]
			sweeps = append(sweeps, ledger.NewTransfer(sweepID(sale, name, a.CreditsPosted), a.ID, venueID(sale),
				a.CreditsPosted-a.DebitsPosted, 0, ""))
		}
		swept := true
		for len(sweeps) > 0 {
			n := min(len(sweeps), ledger.MaxBatch)
			if err := inv.write(ctx, sweeps[:n]...); err != nil {
				if _, refused := ledger.Refused(err); !refused {
					return err
				}
				swept = false // a seat was held after all: start over
				break
			}
			sweeps = sweeps[n:]
		}
		if !swept {
			continue
		}
		err = inv.write(ctx, ledger.Purge(prefix))
		if r, refused := ledger.Refused(err); refused && r.Code() == ledger.NotSettled {
			continue
		}
		return err
	}
	return fmt.Errorf("inventory: sale %s kept changing while it closed", sale)
}
