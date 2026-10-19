package inventory

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	qledger "github.com/Easlkad/quorum/ledger"
	"github.com/Easlkad/quorum/lincheck"
	"github.com/Easlkad/quorum/rsm"
	"github.com/Easlkad/quorum/sim"
	"github.com/Easlkad/quorum/simtest"
	"github.com/Easlkad/rush/ledger"
)

// The simulated sale: few seats, so that buyers fight over them.
var simSale = Sale{ID: "sim", Seats: Grid(2, 4)}

// workload is buyers of one sale, a sim.Workload: client 1 opens the sale
// batch by batch while the others already try to hold seats. Every new
// hold is a new order; holds are sent again, from other clients and with
// other seats, and the latest are sold and released at once.
type workload struct {
	opening [][]ledger.Event
	holds   []Hold
}

func newWorkload() *workload { return &workload{opening: openBatches(simSale)} }

func (*workload) Machine() rsm.Machine { return qledger.NewStore() }

func (w *workload) Next(rng *rand.Rand, client, seq uint64) sim.Call {
	if client == 1 && int(seq) <= len(w.opening) {
		return sim.Call{Cmd: qledger.EncodeEvents(w.opening[seq-1]...)}
	}
	r := rng.IntN(10)
	switch {
	case r < 3:
		q := ledger.Query{Kind: ledger.ListAccounts, Prefix: SalePrefix(simSale.ID)}
		if r == 0 {
			q = ledger.Query{Kind: ledger.ListTransfers, Prefix: holdsPrefix(simSale.ID), OpenOnly: true}
		}
		return sim.Call{Read: true, Cmd: qledger.EncodeQuery(q)}
	case r < 5 || len(w.holds) == 0:
		h := w.newHold(rng, fmt.Sprintf("o%d-%d", client, seq))
		w.holds = append(w.holds, h)
		return sim.Call{Cmd: qledger.EncodeEvents(h.holdEvents()...)}
	}
	h := w.holds[max(0, len(w.holds)-1-rng.IntN(4))]
	if r == 5 {
		// The same order again, as a retry from elsewhere, or wanting
		// something else, which the ledger must refuse.
		if rng.IntN(2) == 0 {
			h = w.newHold(rng, h.Order)
		}
		return sim.Call{Cmd: qledger.EncodeEvents(h.holdEvents()...)}
	}
	// Selling and releasing name the number of seats this hold wanted: if
	// another hold of the order won with another number, nothing is settled.
	if rng.IntN(3) == 0 {
		return sim.Call{Cmd: qledger.EncodeEvents(sellEvents(h.Sale, h.Order, len(h.Seats))...)}
	}
	return sim.Call{Cmd: qledger.EncodeEvents(releaseEvents(h.Sale, h.Order, len(h.Seats))...)}
}

func (w *workload) newHold(rng *rand.Rand, order string) Hold {
	var seats []string
	for _, i := range rng.Perm(len(simSale.Seats))[:1+rng.IntN(3)] {
		seats = append(seats, simSale.Seats[i])
	}
	h, err := NewHold(simSale.ID, order, seats, t0.Add(time.Duration(rng.IntN(2))*time.Second))
	if err != nil {
		panic(err)
	}
	return h
}

func (*workload) Describe(c sim.Call, result []byte) string {
	if c.Read {
		if result == nil {
			return "read"
		}
		a, _ := qledger.DecodeAnswer(result)
		return fmt.Sprintf("%d accounts, %d transfers", len(a.Accounts), len(a.Transfers))
	}
	if result != nil {
		return fmt.Sprint(qledger.DecodeCodes(result))
	}
	events, _ := qledger.DecodeEvents(c.Cmd)
	var b strings.Builder
	for _, e := range events {
		fmt.Fprintf(&b, "%s ", strings.TrimPrefix(e.Account.ID+e.Transfer.ID, SalePrefix(simSale.ID)))
	}
	return b.String()
}

// model is the ledger's sequential specification: the ledger itself, its
// state carried as a snapshot.
var model = lincheck.Model[string, sim.Call, []byte]{
	Init: func() string { return string(qledger.NewStore().Snapshot()) },
	Step: func(state string, op sim.ClientOp) (bool, string) {
		s := qledger.NewStore()
		if err := s.Restore([]byte(state)); err != nil {
			panic(err)
		}
		if op.Input.Read {
			return op.Pending || bytes.Equal(s.Read(op.Input.Cmd), op.Output), state
		}
		res, err := s.Apply(op.Input.Cmd)
		if err != nil {
			return false, state
		}
		return op.Pending || bytes.Equal(res, op.Output), string(s.Snapshot())
	},
}

// replica reads a replica's store as a Ledger.
type replica struct{ *qledger.Store }

func (replica) Write(context.Context, ...ledger.Event) ([]ledger.Code, error) {
	panic("replicas are read")
}

func (r replica) Query(_ context.Context, q ledger.Query) (ledger.Answer, error) {
	return r.Store.Query(q), nil
}

// checkReplicas checks the inventory on every running replica.
func checkReplicas(t *testing.T, s *sim.Sim) {
	t.Helper()
	ctx := context.Background()
	for _, id := range s.IDs() {
		m := s.Machine(id)
		if m == nil {
			continue
		}
		store := m.(*qledger.Store)
		if err := store.Check(); err != nil {
			simtest.Fatal(t, s, "node %d: %v", id, err)
		}
		r := replica{store}
		accounts, _ := ledger.ListAccountsOf(ctx, r, SalePrefix(simSale.ID))
		if _, err := TallyOf(simSale.ID, accounts); err != nil {
			simtest.Fatal(t, s, "node %d: %v", id, err)
		}
		transfers, _ := ledger.ListTransfersOf(ctx, r, SalePrefix(simSale.ID), false)
		if err := CheckHolds(simSale.ID, transfers); err != nil {
			simtest.Fatal(t, s, "node %d: %v", id, err)
		}
	}
}

func runChecked(t *testing.T, s *sim.Sim, ticks int) {
	t.Helper()
	for range ticks {
		simtest.Check(t, s, s.RunTicks(1))
		checkReplicas(t, s)
	}
}

// outcome counts what the buyers achieved.
type outcome struct{ ops, held, sold, released, taken int }

// finish lets every operation complete, waits for the cluster to converge,
// checks the history is linearizable and every replica holds the same
// ledger, and counts the outcome.
func finish(t *testing.T, s *sim.Sim) outcome {
	t.Helper()
	s.StopClients()
	simtest.Wait(t, s, 500, "client operations still outstanding", s.ClientsIdle)
	simtest.Wait(t, s, 300, "cluster did not converge", s.Converged)
	checkReplicas(t, s)
	h := s.Ops()
	if good, bad := lincheck.Check(model, h); !good {
		simtest.Fatal(t, s, "history of %d operations is not linearizable (%d in the failing part)", len(h), len(bad))
	}
	want := s.Machine(1).Snapshot()
	for _, id := range s.IDs() {
		if !bytes.Equal(s.Machine(id).Snapshot(), want) {
			simtest.Fatal(t, s, "node %d holds a different ledger than node 1", id)
		}
	}
	o := outcome{ops: len(h)}
	for _, op := range h {
		if op.Input.Read || op.Pending {
			continue
		}
		events, _ := qledger.DecodeEvents(op.Input.Cmd)
		codes := qledger.DecodeCodes(op.Output)
		switch f := events[len(events)-1].Transfer.Flags; {
		case !qledger.Succeeded(codes):
			if (&ledger.RefusedError{Codes: codes}).Code() == ledger.ExceedsCredits {
				o.taken++
			}
		case f == ledger.Pending:
			o.held++
		case f == ledger.PostPending:
			o.sold++
		case f == ledger.VoidPending:
			o.released++
		}
	}
	return o
}

func newSim(cfg sim.Config) *sim.Sim {
	cfg.Clients, cfg.Workload = 5, newWorkload()
	return sim.New(cfg)
}

func (o *outcome) add(p outcome) {
	o.ops, o.held, o.sold, o.released, o.taken = o.ops+p.ops, o.held+p.held, o.sold+p.sold, o.released+p.released, o.taken+p.taken
}

func TestSimLinearizable(t *testing.T) {
	var total outcome
	for _, n := range []int{3, 5} {
		for _, seed := range simtest.Seeds(t, 20) {
			s := newSim(sim.Config{Seed: seed, Nodes: n})
			runChecked(t, s, 300)
			o := finish(t, s)
			if o.ops < 150 || o.held < 3 || o.taken < 3 {
				simtest.Fatal(t, s, "too little happened in 300 ticks: %+v", o)
			}
			total.add(o)
		}
	}
	if total.sold < total.held/10 || total.released < total.held/4 {
		t.Fatalf("too few holds settled: %+v", total)
	}
	t.Logf("%+v", total)
}

// Crashes, restarts, partitions and a lossy network, with frequent
// compaction in half the runs.
func TestSimChaos(t *testing.T) {
	var total outcome
	for _, n := range []int{3, 5} {
		for _, seed := range simtest.Seeds(t, 40) {
			every := 0
			if seed%2 == 0 {
				every = 10
			}
			s := newSim(sim.Config{Seed: seed, Nodes: n, SnapshotEvery: every, Network: simtest.ChaosNetwork})
			simtest.Chaos(t, s, rand.New(rand.NewPCG(seed, 11)), 1000, func() { checkReplicas(t, s) })
			total.add(finish(t, s))
		}
	}
	if total.sold < total.held/10 || total.released < total.held/4 {
		t.Fatalf("too few holds settled: %+v", total)
	}
	t.Logf("%+v", total)
}
