// Command rush serves rush's API: a sandbox flash sale of fictional seats,
// kept in the ledger cluster it shares with settle and paid for in settle.
//
// Environment: DATABASE_URL; RUSH_LEDGER_TOKEN, the ledger nodes' token;
// RUSH_SETTLE_KEY, rush's platform key at settle; RUSH_TICKET_SECRET, at
// least 32 bytes, signs ticket codes and waiting room entries;
// RUSH_ADMIN_TOKEN, if set, lets its bearer open sales.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"conveyor"

	"github.com/Easlkad/quorum/raft"
	"github.com/Easlkad/rush/api"
	"github.com/Easlkad/rush/inventory"
	"github.com/Easlkad/rush/ledger"
	"github.com/Easlkad/rush/order"
	"github.com/Easlkad/rush/queue"
	"github.com/Easlkad/rush/settleclient"
	"github.com/Easlkad/rush/ticket"
	"github.com/Easlkad/throttle"
	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "rush:", err)
		os.Exit(1)
	}
}

func run() error {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	var (
		addr        = flag.String("addr", "127.0.0.1:8090", "the address to serve on")
		ledgerFlag  = flag.String("ledger", "", "the ledger nodes, as id=url, comma separated")
		sessions    = flag.Int("ledger-sessions", 8, "ledger client sessions")
		settleURL   = flag.String("settle", "", "settle's API URL")
		workers     = flag.Int("workers", 16, "saga steps run at once")
		reservation = flag.Duration("reservation", order.DefaultConfig.Reservation, "how long an unpaid order holds its seats")
		perBuyer    = flag.Int("per-buyer", order.DefaultConfig.PerBuyer, "seats of a sale a buyer may have")
		admitRate   = flag.Int("admit-rate", queue.DefaultConfig.Rate, "buyers a second let in from a sale's waiting room")
		admitBurst  = flag.Int("admit-burst", queue.DefaultConfig.Burst, "buyers let in at once after the waiting room stood empty")
		entryTTL    = flag.Duration("entry-ttl", queue.DefaultConfig.EntryTTL, "how long a buyer let in may make orders")
		buyerRate   = flag.Int("buyer-rate", 5, "requests a second a buyer may make, in bursts of four times that")
		dbConns     = flag.Int("db-conns", 20, "Postgres connections, at most")
	)
	flag.Parse()
	nodes, err := parseNodes(*ledgerFlag)
	if err != nil {
		return err
	}
	if *settleURL == "" {
		return errors.New("-settle is required")
	}
	signer, err := ticket.New(os.Getenv("RUSH_TICKET_SECRET"))
	if err != nil {
		return fmt.Errorf("RUSH_TICKET_SECRET: %w", err)
	}
	if *perBuyer < 1 || *perBuyer > inventory.MaxOrderSeats {
		return fmt.Errorf("-per-buyer: 1 to %d", inventory.MaxOrderSeats)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pcfg, err := pgxpool.ParseConfig(os.Getenv("DATABASE_URL"))
	if err != nil {
		return fmt.Errorf("DATABASE_URL: %w", err)
	}
	if *dbConns < 4 {
		return errors.New("-db-conns: at least 4")
	}
	pcfg.MaxConns = int32(*dbConns)
	pool, err := pgxpool.NewWithConfig(ctx, pcfg)
	if err != nil {
		return err
	}
	defer pool.Close()
	if err = order.Migrate(ctx, pool); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	if err = queue.Migrate(ctx, pool); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	qcfg := queue.DefaultConfig
	qcfg.Rate, qcfg.Burst, qcfg.EntryTTL = *admitRate, *admitBurst, *entryTTL
	room, err := queue.New(pool, signer, qcfg)
	if err != nil {
		return err
	}
	defer room.Close()
	ccfg := conveyor.Config{Queues: map[string]int{order.Queue: *workers}, Logger: logger,
		RetryBase: 200 * time.Millisecond, RetryMax: 5 * time.Second}
	producer, err := conveyor.NewClient(pool, nil, ccfg)
	if err != nil {
		return err
	}
	cfg := order.DefaultConfig
	cfg.Reservation, cfg.PerBuyer, cfg.Gate = *reservation, *perBuyer, room
	inv := inventory.New(ledger.New(nodes, os.Getenv("RUSH_LEDGER_TOKEN"), *sessions))
	sc := settleclient.New(*settleURL, os.Getenv("RUSH_SETTLE_KEY"), nil)
	svc := order.New(pool, producer, inv, sc, signer, cfg, logger)
	w := &conveyor.Workers{}
	if err = svc.Register(w); err != nil {
		return err
	}
	runner, err := conveyor.NewClient(pool, w, ccfg)
	if err != nil {
		return err
	}
	if err = svc.Schedule(ctx); err != nil {
		return err
	}
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()

	if *buyerRate < 1 {
		return errors.New("-buyer-rate must be positive")
	}
	limit := throttle.TokenBucket{Capacity: 4 * *buyerRate, Rate: throttle.PerSecond(*buyerRate)}
	handler := api.New(svc, room, logger, api.Options{AdminToken: os.Getenv("RUSH_ADMIN_TOKEN"), PerBuyer: &limit})
	srv := &http.Server{Addr: *addr, Handler: handler,
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 30 * time.Second}
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		srv.Shutdown(sctx)
	}()
	logger.Info("rush serving", "addr", *addr)
	if err = srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return <-done
}

func parseNodes(s string) (map[raft.ID]string, error) {
	nodes := map[raft.ID]string{}
	for item := range strings.SplitSeq(s, ",") {
		idText, url, ok := strings.Cut(strings.TrimSpace(item), "=")
		id, err := strconv.ParseUint(idText, 10, 64)
		if !ok || err != nil || id == 0 || url == "" {
			return nil, fmt.Errorf("-ledger: want id=url, got %q", item)
		}
		if _, dup := nodes[raft.ID(id)]; dup {
			return nil, fmt.Errorf("-ledger: node %d given twice", id)
		}
		nodes[raft.ID(id)] = url
	}
	return nodes, nil
}
