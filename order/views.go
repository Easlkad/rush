package order

import (
	"context"
	"errors"
	"time"

	"github.com/Easlkad/rush/settleclient"
	"github.com/jackc/pgx/v5"
)

// Delivery is one of settle's webhooks as rush received it.
type Delivery struct {
	WebhookID  string    `json:"webhook_id"`
	Type       string    `json:"type"`
	Payment    string    `json:"payment"`
	Status     string    `json:"payment_status"`
	Order      string    `json:"order,omitempty"`
	CreatedAt  time.Time `json:"created_at"`
	ReceivedAt time.Time `json:"received_at"`
}

// Deliveries returns the latest of settle's webhooks for a sale, up to
// limit, and how many there were in all.
func (s *Service) Deliveries(ctx context.Context, sale string, limit int) ([]Delivery, int, error) {
	rows, err := s.pool.Query(ctx, `SELECT e.webhook_id, e.type, e.payment_id, e.payment_status, coalesce(o.id, ''),
		e.created_at, e.received_at
		FROM settle_events e JOIN sales s ON s.settle_session = e.session LEFT JOIN orders o ON o.payment_id = e.payment_id
		WHERE s.id = $1 ORDER BY e.received_at DESC, e.webhook_id LIMIT $2`, sale, limit)
	if err != nil {
		return nil, 0, err
	}
	ds, err := pgx.CollectRows(rows, pgx.RowToStructByPos[Delivery])
	if err != nil {
		return nil, 0, err
	}
	var n int
	err = s.pool.QueryRow(ctx, `SELECT count(*) FROM settle_events e JOIN sales s ON s.settle_session = e.session
		WHERE s.id = $1`, sale).Scan(&n)
	return ds, n, err
}

// Payment returns the payment of one of the buyer's orders as settle has
// it, with settle's own timeline.
func (s *Service) Payment(ctx context.Context, b Buyer, id string) (settleclient.Payment, error) {
	o, err := s.Order(ctx, b, id)
	if err != nil {
		return settleclient.Payment{}, err
	}
	if o.PaymentID == "" {
		return settleclient.Payment{}, ErrNotFound
	}
	session, err := s.session(ctx, o)
	if err != nil {
		return settleclient.Payment{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, s.SettleTimeout)
	defer cancel()
	p, err := s.settle.Payment(ctx, session, o.PaymentID)
	if e := (*settleclient.Error)(nil); errors.As(err, &e) && !settleclient.Uncertain(err) {
		return settleclient.Payment{}, ErrNotFound // the sale's session has ended
	}
	return p, err
}

// SoldSeats returns the seats a sale's valid tickets are for.
func (s *Service) SoldSeats(ctx context.Context, sale string) ([]string, error) {
	rows, err := s.pool.Query(ctx, `SELECT seat FROM tickets WHERE sale_id = $1 AND revoked_at IS NULL ORDER BY seat`, sale)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}
