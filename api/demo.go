package api

// What the panel shows besides buying: the sale under way, what
// reconciliation found, settle's webhooks, the virtual buyers, the ledger's
// nodes, and the faults a visitor may cause.

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/Easlkad/quorum/raft"
	"github.com/Easlkad/rush/fault"
	"github.com/Easlkad/rush/load"
	"github.com/Easlkad/rush/order"
)

// currentSale shows the latest sale, under way or not, and when the next
// may start.
func (s *server) currentSale(w http.ResponseWriter, r *http.Request) {
	sale, ready, err := s.svc.CurrentSale(r.Context())
	if errors.Is(err, order.ErrNotFound) {
		writeJSON(w, http.StatusOK, map[string]any{"sale": nil, "next_sale_at": nil})
		return
	}
	if err != nil {
		s.fail(w, r, err)
		return
	}
	v, err := s.viewSale(r.Context(), sale)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	out := map[string]any{"sale": v, "next_sale_at": nil}
	if !ready.IsZero() {
		out["next_sale_at"] = ready
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *server) closeSale(w http.ResponseWriter, r *http.Request) {
	if s.AdminToken == "" || bearer(r) != s.AdminToken {
		writeError(w, http.StatusUnauthorized, "unauthorized", "closing a sale takes the admin token", nil)
		return
	}
	sale, err := s.svc.CloseSale(r.Context(), r.PathValue("id"))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, sale)
}

// reconciliation shows the latest reconciliation of a sale.
func (s *server) reconciliation(w http.ResponseWriter, r *http.Request) {
	sale, err := s.svc.Sale(r.Context(), r.PathValue("id"))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if sale.Summary != nil {
		writeJSON(w, http.StatusOK, sale.Summary)
		return
	}
	rep, err := s.svc.LatestReport(r.Context(), sale.ID)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if rep == nil {
		writeError(w, http.StatusNotFound, "not_reconciled", "the sale has not been reconciled yet", nil)
		return
	}
	writeJSON(w, http.StatusOK, rep)
}

// reconcile reconciles a sale now, fixing what is safe to fix. Buyers
// share one cooldown.
func (s *server) reconcile(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	now := time.Now()
	if wait := s.reconcileReady.Sub(now); wait > 0 {
		s.mu.Unlock()
		retryAfter(w, wait)
		writeError(w, http.StatusTooManyRequests, "rate_limited", "a reconciliation ran just now; try again shortly",
			map[string]any{"ready_at": s.reconcileReady})
		return
	}
	s.reconcileReady = now.Add(s.ReconcileCooldown)
	s.mu.Unlock()
	rep, err := s.svc.Reconcile(r.Context(), r.PathValue("id"), true)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, rep)
}

// webhooks shows settle's latest webhooks for a sale, and whether its
// receiver is broken.
func (s *server) webhooks(w http.ResponseWriter, r *http.Request) {
	sale, err := s.svc.Sale(r.Context(), r.PathValue("id"))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	ds, n, err := s.svc.Deliveries(r.Context(), sale.ID, 12)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	out := map[string]any{"data": ds, "total": n, "receiver": "ok", "broken_until": nil, "break_ready_at": nil,
		"can_break": s.Webhooks != nil}
	if s.Webhooks != nil {
		until, ready := s.Webhooks.State(sale.SettleSession)
		if !until.IsZero() {
			out["receiver"], out["broken_until"] = "broken", until
		}
		if !ready.IsZero() {
			out["break_ready_at"] = ready
		}
	}
	writeJSON(w, http.StatusOK, out)
}

// receiver fails settle's webhooks for a session while it is broken on
// purpose: settle sends them again later.
func (s *server) receiver(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.Webhooks != nil && s.Webhooks.Broken(r.PathValue("session")) {
			writeError(w, http.StatusServiceUnavailable, "receiver_broken", "the receiver is broken on purpose, for a while", nil)
			return
		}
		h.ServeHTTP(w, r)
	})
}

func (s *server) breakWebhooks(w http.ResponseWriter, r *http.Request) {
	if s.Webhooks == nil {
		writeError(w, http.StatusNotFound, "not_found", "breaking the receiver is not on here", nil)
		return
	}
	var in struct {
		Sale string `json:"sale"`
	}
	if !decode(w, r, &in) {
		return
	}
	sale, err := s.svc.Sale(r.Context(), in.Sale)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if sale.Status != order.SaleOpen {
		s.fail(w, r, order.ErrSaleNotOpen)
		return
	}
	until, err := s.Webhooks.Break(sale.SettleSession)
	var cd *fault.CooldownError
	if errors.As(err, &cd) {
		retryAfter(w, cd.Wait)
		writeError(w, http.StatusTooManyRequests, "fault_cooldown", "the receiver was broken lately; try again later",
			map[string]any{"ready_at": time.Now().Add(cd.Wait)})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"sale": sale.ID, "broken_until": until})
}

// virtualBuyers shows how the virtual buyers at a sale are doing.
func (s *server) virtualBuyers(w http.ResponseWriter, r *http.Request) {
	if s.Load == nil {
		writeError(w, http.StatusNotFound, "no_virtual_buyers", "no virtual buyers here", nil)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	st, err := s.Load.Latest(ctx)
	switch {
	case errors.Is(err, load.ErrNoRun) || err == nil && st.Report.Sale != r.PathValue("id"):
		writeError(w, http.StatusNotFound, "no_virtual_buyers", "no virtual buyers came to this sale", nil)
	case err != nil:
		s.logger.Warn("asking rush-load", "err", err)
		writeError(w, http.StatusServiceUnavailable, "unavailable", "the virtual buyers did not answer", nil)
	default:
		writeJSON(w, http.StatusOK, st)
	}
}

// nodeView is a ledger node as it says and as its supervisor says.
type nodeView struct {
	ID        raft.ID `json:"id"`
	Up        bool    `json:"up"`
	Role      string  `json:"role,omitempty"`
	Term      uint64  `json:"term,omitempty"`
	Lead      raft.ID `json:"lead,omitempty"`
	Commit    uint64  `json:"commit,omitempty"`
	Process   string  `json:"process,omitempty"`
	RestartAt int64   `json:"restart_at,omitempty"`
}

// ledger shows the ledger's nodes, and when the leader may be killed.
func (s *server) ledger(w http.ResponseWriter, r *http.Request) {
	if s.Faults == nil {
		writeError(w, http.StatusNotFound, "not_found", "the ledger's nodes are not shown here", nil)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	statuses, procs := s.Faults.Nodes(ctx), s.Faults.Processes(ctx)
	var nodes []nodeView
	for _, id := range s.Faults.IDs() {
		n := nodeView{ID: id}
		if st, ok := statuses[id]; ok {
			n.Up, n.Role, n.Term, n.Lead, n.Commit = true, st.State, st.Term, st.Lead, st.Commit
		}
		if p, ok := procs[id]; ok {
			n.Process, n.RestartAt = p.State, p.RestartAt
		}
		nodes = append(nodes, n)
	}
	out := map[string]any{"nodes": nodes, "leader_kill_ready_at": nil}
	if t := s.Faults.ReadyAt(); !t.IsZero() {
		out["leader_kill_ready_at"] = t
	}
	writeJSON(w, http.StatusOK, out)
}

// killLeader kills the ledger's leader. Buyers share one cooldown, and a
// kill is refused while a node is down.
func (s *server) killLeader(w http.ResponseWriter, r *http.Request) {
	if s.Faults == nil {
		writeError(w, http.StatusNotFound, "not_found", "killing the ledger's leader is not on here", nil)
		return
	}
	release, err := s.Faults.Reserve()
	var cd *fault.CooldownError
	if errors.As(err, &cd) {
		retryAfter(w, cd.Wait)
		writeError(w, http.StatusTooManyRequests, "fault_cooldown", "a leader was killed lately; try again later",
			map[string]any{"ready_at": time.Now().Add(cd.Wait)})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	killed, term, err := s.Faults.KillLeader(ctx)
	switch {
	case errors.Is(err, fault.ErrNotReady):
		release()
		writeError(w, http.StatusConflict, "ledger_recovering", "a ledger node is down or the nodes disagree on a leader; wait a moment", nil)
	case err != nil:
		release()
		s.logger.Error("killing the ledger's leader", "err", err)
		writeError(w, http.StatusBadGateway, "kill_failed", "the supervisor did not kill the node", nil)
	default:
		s.logger.Info("killed the ledger's leader", "node", killed, "term", term)
		writeJSON(w, http.StatusOK, map[string]any{"killed_node": killed, "term": term, "ready_at": s.Faults.ReadyAt()})
	}
}

// payment shows the payment of one of the buyer's orders as settle has it.
func (s *server) payment(w http.ResponseWriter, r *http.Request) {
	p, err := s.svc.Payment(r.Context(), buyer(r), r.PathValue("id"))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, p)
}
