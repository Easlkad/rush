// Package ledger is rush's client for quorum's double-entry ledger, the
// cluster rush shares with settle. Seat inventory lives only there.
//
// Writes are batches applied atomically. Every account and transfer is named
// by an ID rush chooses, so a write whose outcome is unknown, because the
// context ended or rush crashed, is sent again under the same IDs: what
// already took effect answers Exists and changes nothing.
package ledger

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/Easlkad/quorum/cluster"
	qledger "github.com/Easlkad/quorum/ledger"
	"github.com/Easlkad/quorum/raft"
)

// The ledger's types, so that rush needs one import.
type (
	Account       = qledger.Account
	AccountFlags  = qledger.AccountFlags
	Transfer      = qledger.Transfer
	TransferFlags = qledger.TransferFlags
	Event         = qledger.Event
	Code          = qledger.Code
	Query         = qledger.Query
	Answer        = qledger.Answer
	Sums          = qledger.Sums
	State         = qledger.State
)

const (
	DebitsMustNotExceedCredits = qledger.DebitsMustNotExceedCredits
	Pending                    = qledger.Pending
	PostPending                = qledger.PostPending
	VoidPending                = qledger.VoidPending

	// Where a pending transfer stands.
	Open   = qledger.Open
	Posted = qledger.Posted
	Voided = qledger.Voided

	OK              = qledger.OK
	Exists          = qledger.Exists
	ExistsDifferent = qledger.ExistsDifferent
	BatchFailed     = qledger.BatchFailed
	DebitNotFound   = qledger.DebitNotFound
	CreditNotFound  = qledger.CreditNotFound
	ExceedsCredits  = qledger.ExceedsCredits
	PendingNotFound = qledger.PendingNotFound
	AlreadyPosted   = qledger.AlreadyPosted
	AlreadyVoided   = qledger.AlreadyVoided
	NotSettled      = qledger.NotSettled

	LookupAccounts  = qledger.LookupAccounts
	LookupTransfers = qledger.LookupTransfers
	ListAccounts    = qledger.ListAccounts
	ListTransfers   = qledger.ListTransfers
	Totals          = qledger.Totals

	MaxBatch = qledger.MaxBatch
	MaxList  = qledger.MaxList
	MaxID    = qledger.MaxID
	MaxNote  = qledger.MaxNote
)

// NewAccount returns the event that opens an account.
func NewAccount(id string, flags AccountFlags) Event {
	return Event{Kind: qledger.CreateAccount, Account: Account{ID: id, Flags: flags}}
}

// NewTransfer returns the event that moves amount from debit to credit,
// in one step or, with Pending, reserved until posted or voided.
func NewTransfer(id, debit, credit string, amount uint64, flags TransferFlags, note string) Event {
	return Event{Kind: qledger.CreateTransfer, Transfer: Transfer{ID: id, Debit: debit, Credit: credit,
		Amount: amount, Flags: flags, Note: note}}
}

// Post returns the event that moves what pending reserved.
func Post(id, pending string) Event {
	return Event{Kind: qledger.CreateTransfer, Transfer: Transfer{ID: id, PendingID: pending, Flags: PostPending}}
}

// Void returns the event that releases what pending reserved.
func Void(id, pending string) Event {
	return Event{Kind: qledger.CreateTransfer, Transfer: Transfer{ID: id, PendingID: pending, Flags: VoidPending}}
}

// Purge returns the event that removes the settled accounts and the
// transfers whose IDs start with prefix.
func Purge(prefix string) Event { return Event{Kind: qledger.Purge, Prefix: prefix} }

// RefusedError reports a batch the ledger refused: nothing in it took
// effect.
type RefusedError struct {
	Codes []Code
}

// Index returns the index of the event that failed, or -1.
func (e *RefusedError) Index() int {
	for i, c := range e.Codes {
		if c != qledger.OK && c != qledger.Exists && c != qledger.BatchFailed {
			return i
		}
	}
	return -1
}

// Code returns the code of the event that failed.
func (e *RefusedError) Code() Code {
	if i := e.Index(); i >= 0 {
		return e.Codes[i]
	}
	return qledger.BatchFailed
}

func (e *RefusedError) Error() string { return fmt.Sprintf("ledger: batch refused: %s", e.Code()) }

// Refused returns the error if err says the ledger refused a batch.
func Refused(err error) (*RefusedError, bool) {
	var r *RefusedError
	return r, errors.As(err, &r)
}

// Ledger is what rush asks of the ledger: the Client, or in tests a ledger
// kept in memory.
type Ledger interface {
	// Write applies a batch. A nil error means every event took effect now
	// or before (OK or Exists); a *RefusedError means none did. Any other
	// error leaves the outcome unknown: send the same batch again to learn
	// it.
	Write(ctx context.Context, events ...Event) ([]Code, error)
	// Query runs a linearizable read.
	Query(ctx context.Context, q Query) (Answer, error)
}

// Client talks to the ledger cluster. It is safe for concurrent use: it
// holds a few sessions, each running one operation at a time.
type Client struct {
	sessions chan *cluster.Client
	nodes    map[raft.ID]string
	// status asks the nodes about themselves, apart from the sessions.
	status *cluster.Client
}

// New returns a client with the given number of sessions.
func New(nodes map[raft.ID]string, token string, sessions int) *Client {
	c := &Client{sessions: make(chan *cluster.Client, sessions), nodes: nodes, status: cluster.NewClient(nodes, token)}
	for range sessions {
		c.sessions <- cluster.NewClient(nodes, token)
	}
	return c
}

func (c *Client) call(ctx context.Context, read bool, cmd []byte) ([]byte, error) {
	var s *cluster.Client
	select {
	case s = <-c.sessions:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	defer func() { c.sessions <- s }()
	return s.Call(ctx, read, cmd)
}

func (c *Client) Write(ctx context.Context, events ...Event) ([]Code, error) {
	res, err := c.call(ctx, false, qledger.EncodeEvents(events...))
	if err != nil {
		return nil, err
	}
	return Codes(res, len(events))
}

func (c *Client) Query(ctx context.Context, q Query) (Answer, error) {
	res, err := c.call(ctx, true, qledger.EncodeQuery(q))
	if err != nil {
		return Answer{}, err
	}
	return qledger.DecodeAnswer(res)
}

// Codes decodes a write's result for a batch of n events: a *RefusedError
// unless every event succeeded.
func Codes(res []byte, n int) ([]Code, error) {
	codes := qledger.DecodeCodes(res)
	if len(codes) != n {
		return nil, fmt.Errorf("ledger: %d codes for %d events", len(codes), n)
	}
	if !qledger.Succeeded(codes) {
		return codes, &RefusedError{Codes: codes}
	}
	return codes, nil
}

// ListAccountsOf lists every account whose ID starts with prefix, in ID
// order.
func ListAccountsOf(ctx context.Context, l Ledger, prefix string) ([]Account, error) {
	var out []Account
	after := ""
	for {
		a, err := l.Query(ctx, Query{Kind: ListAccounts, Prefix: prefix, After: after, Limit: MaxList})
		if err != nil {
			return nil, err
		}
		out = append(out, a.Accounts...)
		if len(a.Accounts) < MaxList {
			return out, nil
		}
		after = a.Accounts[len(a.Accounts)-1].ID
	}
}

// ListTransfersOf lists the transfers whose ID starts with prefix, in the
// order they were made; with openOnly, only open pending transfers.
func ListTransfersOf(ctx context.Context, l Ledger, prefix string, openOnly bool) ([]Transfer, error) {
	var out []Transfer
	var after uint64
	for {
		a, err := l.Query(ctx, Query{Kind: ListTransfers, Prefix: prefix, AfterSeq: after, Limit: MaxList, OpenOnly: openOnly})
		if err != nil {
			return nil, err
		}
		out = append(out, a.Transfers...)
		if len(a.Transfers) < MaxList {
			return out, nil
		}
		after = a.Transfers[len(a.Transfers)-1].Seq
	}
}

// Memory is a Ledger kept in memory, for tests: the replicated store
// itself, behind a lock.
type Memory struct {
	mu    sync.Mutex
	store *qledger.Store
}

// NewMemory returns an empty ledger in memory.
func NewMemory() *Memory { return &Memory{store: qledger.NewStore()} }

func (m *Memory) Write(ctx context.Context, events ...Event) ([]Code, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	res, err := m.store.Apply(qledger.EncodeEvents(events...))
	if err != nil {
		return nil, err
	}
	return Codes(res, len(events))
}

func (m *Memory) Query(ctx context.Context, q Query) (Answer, error) {
	if err := ctx.Err(); err != nil {
		return Answer{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.store.Query(q), nil
}

// Check checks the store's own invariants.
func (m *Memory) Check() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.store.Check()
}

// Sums totals the store.
func (m *Memory) Sums() Sums {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.store.Sums()
}

// NodeStatus is what a node says about itself.
type NodeStatus = cluster.Status

// Nodes returns the status of every node that answers.
func (c *Client) Nodes(ctx context.Context) map[raft.ID]NodeStatus {
	out := map[raft.ID]NodeStatus{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for id := range c.nodes {
		wg.Go(func() {
			if st, err := c.status.Status(ctx, id); err == nil {
				mu.Lock()
				out[id] = st
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	return out
}
