// Command rush serves rush: a sandbox flash sale of fictional seats, kept
// in the ledger cluster it shares with settle and paid for in settle. The
// panel is at /, the API under /v1/, settle's webhooks come to /hooks/.
//
// Environment: DATABASE_URL; RUSH_LEDGER_TOKEN, the ledger nodes' token
// (and their supervisors', with -ledger-admin); RUSH_SETTLE_KEY, rush's
// platform key at settle; RUSH_TICKET_SECRET, at least 32 bytes, signs
// ticket codes and waiting room entries; RUSH_ADMIN_TOKEN, if set, lets
// its bearer open and close sales of any size; RUSH_LOAD_TOKEN, with
// -load, is rush-load's token, which also spares its buyers the limit on
// making buyers.
//
// Making buyers is limited per client address (-buyer-limit). Behind a
// proxy, -client-ip-header and -trusted-proxies name where it puts the
// visitor's address and the networks it is believed from.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"net/netip"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Easlkad/conveyor"

	"github.com/Easlkad/quorum/raft"
	"github.com/Easlkad/rush/api"
	"github.com/Easlkad/rush/fault"
	"github.com/Easlkad/rush/inventory"
	"github.com/Easlkad/rush/ledger"
	"github.com/Easlkad/rush/load"
	"github.com/Easlkad/rush/order"
	"github.com/Easlkad/rush/queue"
	"github.com/Easlkad/rush/settleclient"
	"github.com/Easlkad/rush/ticket"
	"github.com/Easlkad/rush/web"
	"github.com/Easlkad/throttle"
	"github.com/Easlkad/throttle/throttlehttp"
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
	def := order.DefaultConfig
	var (
		addr        = flag.String("addr", "127.0.0.1:8090", "the address to serve on")
		ledgerFlag  = flag.String("ledger", "", "the ledger nodes, as id=url, comma separated")
		adminFlag   = flag.String("ledger-admin", "", "every ledger node's supervisor as id=url, comma separated; empty disables killing the leader")
		sessions    = flag.Int("ledger-sessions", 8, "ledger client sessions")
		settleURL   = flag.String("settle", "", "settle's API URL")
		workers     = flag.Int("workers", 16, "saga steps run at once")
		reservation = flag.Duration("reservation", def.Reservation, "how long an unpaid order holds its seats")
		perBuyer    = flag.Int("per-buyer", def.PerBuyer, "seats of a sale a buyer may have")
		admitRate   = flag.Int("admit-rate", queue.DefaultConfig.Rate, "buyers a second let in from a sale's waiting room")
		admitBurst  = flag.Int("admit-burst", queue.DefaultConfig.Burst, "buyers let in at once after the waiting room stood empty")
		entryTTL    = flag.Duration("entry-ttl", queue.DefaultConfig.EntryTTL, "how long a buyer let in may make orders")
		buyerRate   = flag.Int("buyer-rate", 5, "requests a second a buyer may make, in bursts of four times that")
		dbConns     = flag.Int("db-conns", 20, "Postgres connections, at most")
		saleFor     = flag.Duration("sale-for", def.SaleFor, "how long a sale stays open at most")
		idleFor     = flag.Duration("idle-for", def.IdleFor, "a sale with nothing under way closes once nobody has come for this long")
		cooldown    = flag.Duration("cooldown", def.Cooldown, "how long after a sale closes the next may start")
		keepFor     = flag.Duration("keep-for", def.KeepFor, "how long a closed sale's orders, tickets and waiting room are kept")
		rows        = flag.Int("venue-rows", def.Venue.Rows, "rows of a visitor's sale")
		perRow      = flag.Int("venue-seats", def.Venue.PerRow, "seats a row of a visitor's sale")
		price       = flag.Int64("price", def.Venue.Price, "what a seat costs, in cents")
		loadURL     = flag.String("load", "", "rush-load's URL, to send virtual buyers at each sale; empty sends none")
		loadBuyers  = flag.Int("load-buyers", def.LoadBuyers, "virtual buyers sent at each sale")
		faultCool   = flag.Duration("fault-cooldown", time.Minute, "the least time between two kills of the ledger's leader")
		breakFor    = flag.Duration("webhook-break", 30*time.Second, "how long a visitor breaks the webhook receiver; 0 never")
		breakCool   = flag.Duration("webhook-cooldown", time.Minute, "how long after a break ends the next may start")
		recEvery    = flag.Duration("reconcile-every", def.ReconcileEvery, "how often open sales are reconciled; 0 only as they close")
		recCool     = flag.Duration("reconcile-cooldown", 5*time.Second, "how long after a visitor's reconciliation the next may run")
		site        = flag.String("site", os.Getenv("SITE_URL"), "the showcase site, linked from the panel")
		buyerLimit  = flag.Int("buyer-limit", 20, "buyers a client may make over -buyer-window; 0 any number")
		buyerWindow = flag.Duration("buyer-window", 10*time.Minute, "the window of -buyer-limit")
		ipHeader    = flag.String("client-ip-header", "", "the header a trusted proxy puts the client address in, such as X-Real-IP")
		trustedFlag = flag.String("trusted-proxies", "", "networks whose -client-ip-header is believed, comma separated CIDRs")
	)
	flag.Parse()
	nodes, err := parseNodes("ledger", *ledgerFlag)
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
	var trusted []netip.Prefix
	for _, s := range strings.FieldsFunc(*trustedFlag, func(r rune) bool { return r == ',' }) {
		p, err := netip.ParsePrefix(strings.TrimSpace(s))
		if err != nil {
			return fmt.Errorf("-trusted-proxies: %w", err)
		}
		trusted = append(trusted, p)
	}
	if *ipHeader != "" && len(trusted) == 0 {
		return errors.New("-client-ip-header: has no effect without -trusted-proxies")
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
	cfg := def
	cfg.Reservation, cfg.PerBuyer, cfg.Gate = *reservation, *perBuyer, room
	cfg.SaleFor, cfg.IdleFor, cfg.Cooldown, cfg.KeepFor = *saleFor, *idleFor, *cooldown, *keepFor
	cfg.Venue = order.NewSale{Rows: *rows, PerRow: *perRow, Price: *price}
	cfg.ReconcileEvery = *recEvery
	var loader *load.Client
	if *loadURL != "" {
		if os.Getenv("RUSH_LOAD_TOKEN") == "" {
			return errors.New("-load needs RUSH_LOAD_TOKEN")
		}
		loader = load.NewClient(*loadURL, os.Getenv("RUSH_LOAD_TOKEN"))
		cfg.Loader, cfg.LoadBuyers = loader, *loadBuyers
	} else {
		cfg.LoadBuyers = 0
		logger.Warn("no -load: no virtual buyers come to the sales")
	}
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
	opts := api.Options{AdminToken: os.Getenv("RUSH_ADMIN_TOKEN"), PerBuyer: &limit, Load: loader, ReconcileCooldown: *recCool}
	if *buyerLimit > 0 {
		// A full bucket at first, refilled one buyer at a time over the window.
		rate := throttle.Rate{N: *buyerLimit, Per: *buyerWindow}
		opts.BuyerLimit = throttle.NewMemory(throttle.TokenBucket{Capacity: *buyerLimit, Rate: rate})
		opts.ClientKey = throttlehttp.ClientIP(*ipHeader, trusted...)
		opts.LoadToken = os.Getenv("RUSH_LOAD_TOKEN")
	}
	if *adminFlag != "" {
		admins, err := parseNodes("ledger-admin", *adminFlag)
		if err != nil {
			return err
		}
		if len(admins) != len(nodes) {
			return fmt.Errorf("-ledger-admin: want a supervisor for each of the %d ledger nodes", len(nodes))
		}
		opts.Faults = fault.New(ledger.New(nodes, os.Getenv("RUSH_LEDGER_TOKEN"), 1), admins, os.Getenv("RUSH_LEDGER_TOKEN"), *faultCool)
	}
	if *breakFor > 0 {
		opts.Webhooks = fault.NewWebhooks(*breakFor, *breakCool)
	}
	apiHandler := api.New(svc, room, logger, opts)
	mux := http.NewServeMux()
	mux.Handle("/v1/", apiHandler)
	mux.Handle(api.HooksPath+"/", apiHandler)
	mux.Handle("GET /healthz", apiHandler)
	mux.Handle("/", web.New(logger, web.Options{Seats: *rows * *perRow, PerBuyer: *perBuyer, Buyers: cfg.LoadBuyers,
		Price: *price, Reservation: *reservation, SaleFor: *saleFor, Faults: opts.Faults != nil, Webhooks: opts.Webhooks != nil,
		BreakFor: *breakFor, SiteURL: strings.TrimSuffix(*site, "/")}))
	srv := &http.Server{Addr: *addr, Handler: mux,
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

func parseNodes(name, s string) (map[raft.ID]string, error) {
	nodes := map[raft.ID]string{}
	for item := range strings.SplitSeq(s, ",") {
		idText, url, ok := strings.Cut(strings.TrimSpace(item), "=")
		id, err := strconv.ParseUint(idText, 10, 64)
		if !ok || err != nil || id == 0 || url == "" {
			return nil, fmt.Errorf("-%s: want id=url, got %q", name, item)
		}
		if _, dup := nodes[raft.ID(id)]; dup {
			return nil, fmt.Errorf("-%s: node %d given twice", name, id)
		}
		nodes[raft.ID(id)] = url
	}
	return nodes, nil
}
