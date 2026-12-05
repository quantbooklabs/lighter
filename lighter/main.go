package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	configPath := flag.String("config", defaultConfigPath, "path to lighter config YAML")
	flag.Parse()

	cfg, err := loadConfig(*configPath)
	if err != nil {
		log.Fatalf("lighter: config: %v", err)
	}
	if len(cfg.Markets) == 0 {
		log.Fatal("lighter: no markets configured")
	}

	accounts := cfg.resolvedAccounts()
	log.Printf("lighter: venue=%s accounts=%d markets=%d chainId=%d",
		cfg.Venue, len(accounts), len(cfg.Markets), cfg.chainID())

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Quantbook server connection.
	conn := newLighterConn()

	// Lighter WebSocket — subscriptions registered before run.
	lws := newLighterWS(cfg, conn.send)

	// Per-market: shared local book + dirty-notify channel (merged on the WS
	// read goroutine, published by runMarket).
	type marketState struct {
		notify chan struct{}
		book   *localBook
	}
	states := make([]marketState, len(cfg.Markets))
	books := make(map[int16]*localBook, len(cfg.Markets))
	// marketStats holds each market's live official mark price (from Lighter's
	// market_stats WS channel), shared across every account's orderManager so
	// position/account UnrealizedPnL stays fresh between account_all pushes —
	// see refreshMarkPrices in orders.go.
	marketStats := make(map[int16]*marketStatsState, len(cfg.Markets))
	for i := range cfg.Markets {
		ch := make(chan struct{}, 1)
		book := &localBook{}
		states[i] = marketState{notify: ch, book: book}
		books[cfg.Markets[i].MarketIndex] = book
		lws.subscribeOrderBook(int(cfg.Markets[i].MarketIndex), book, ch)

		stats := &marketStatsState{}
		marketStats[cfg.Markets[i].MarketIndex] = stats
		lws.subscribeMarketStats(int(cfg.Markets[i].MarketIndex), stats)
	}

	// Build per-account route sets; populated later by runRoutesManager.
	accountRouteSets := make(map[string]*routeSet)
	// Per-account real-fee-ledger seed channels (mgr.feeSeedCh) — collected
	// here so main.go's startup seeding loop and runRoutesManager's live-route
	// seeding can both reach the right account's orderManager instance
	// without a shared registry beyond this map. One per account, never
	// process-global, matching accountRouteSets' scoping.
	accountFeeSeedChs := make(map[string]chan feeDelta)
	// Per-account exchange client + account index, needed by the fee-ledger
	// seed to fetch the live current position size that anchors its
	// replay-based reconstruction (see seedFeeLedgerForSymbol).
	accountExchanges := make(map[string]*exchangeClient)
	accountIndices := make(map[string]int64)
	// Per-account orderManager, needed by the startup open-order
	// reconciliation loop below to call reconcileOpenOrders — the other
	// per-account maps above only carry the pieces individual steps
	// (fee-ledger seeding) need, not the manager itself.
	accountManagers := make(map[string]*orderManager)

	// Per-account: signing client, order manager, and route registrations.
	for _, acct := range accounts {
		acct := acct

		lc, err := newLighterClient(cfg, acct)
		if err != nil {
			log.Fatalf("lighter: %v", err)
		}
		if err := lc.tx.Check(); err != nil {
			log.Printf("lighter: account %d WARNING — API key check failed: %v (continuing anyway)", acct.AccountIndex, err)
		}
		exchange := newExchangeClient(lc)

		// Resolve the account's real fee rate from its tier before any trades
		// arrive — see fetchAccountFeeRate/tierFeeRate for why this can't be
		// read off individual trade records.
		var feeRate float64
		if token, err := lc.authToken(); err != nil {
			log.Printf("lighter: account=%d fee tier: auth token: %v (fee tracking disabled for this account)", acct.AccountIndex, err)
		} else {
			fctx, fcancel := context.WithTimeout(ctx, 5*time.Second)
			rate, tier, known, err := exchange.fetchAccountFeeRate(fctx, acct.AccountIndex, token)
			fcancel()
			switch {
			case err != nil:
				log.Printf("lighter: account=%d fee tier: %v (fee tracking disabled for this account)", acct.AccountIndex, err)
			case !known:
				log.Printf("lighter: account=%d fee tier=%q has no verified rate (e.g. Premium's rate varies by staked LIT) — fee tracking disabled for this account", acct.AccountIndex, tier)
			default:
				feeRate = rate
				log.Printf("lighter: account=%d fee tier=%q rate=%.6f%%", acct.AccountIndex, tier, rate*100)
			}
		}

		accountCh := make(chan json.RawMessage, 64)
		lws.subscribeAccount(acct.AccountIndex, accountCh)

		statsCh := make(chan json.RawMessage, 16)
		lws.subscribeUserStats(acct.AccountIndex, statsCh)

		ordersCh := make(chan *Envelope, 256)
		conn.addAccountRoute(acct.AccountID, ordersCh)

		log.Printf("lighter: account=%d account_id=%q", acct.AccountIndex, acct.AccountID)

		rs := newRouteSet()
		accountRouteSets[acct.AccountID] = rs

		mgr := newOrderManager(cfg, acct.AccountIndex, acct.AccountID, acct.AccountAddress, rs, exchange, conn.send, books, marketStats, feeRate)
		accountFeeSeedChs[acct.AccountID] = mgr.feeSeedCh
		accountExchanges[acct.AccountID] = exchange
		accountIndices[acct.AccountID] = acct.AccountIndex
		accountManagers[acct.AccountID] = mgr
		go mgr.run(ctx, ordersCh)
		go mgr.runFillListener(ctx, accountCh, statsCh)
	}

	// Seed routes synchronously before the Lighter WS starts so that the first
	// account position update is not dropped due to an empty route set.
	// runRoutesManager will re-seed in its goroutine and watch for live changes.
	{
		sctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		if err := seedRoutes(sctx, cfg, accountRouteSets); err != nil {
			log.Printf("lighter: initial route seed: %v", err)
		}
		cancel()
	}

	// Reconcile each account's believed-open orders against Lighter's actual
	// live order state before anything else touches orderMap/cloidMap — both
	// start empty on every process start even though orders may genuinely
	// still be resting (or may have already filled/cancelled) on the venue
	// while this connector was down. See reconcile.go/reconcileOpenOrders.
	for acctID, rs := range accountRouteSets {
		mgr, ok := accountManagers[acctID]
		if !ok {
			continue
		}
		for _, rc := range rs.snapshot() {
			rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			mgr.reconcileOpenOrders(rctx, rc)
			cancel()
		}
	}

	// Seed each account's per-symbol real-fee ledger from durable order
	// history before routes start changing live, so a restart doesn't
	// silently reset "fee paid on my still-open position" back to 0.
	// seededSymbols guards against re-seeding a symbol runRoutesManager sees
	// announced again later (e.g. a route update that doesn't change the
	// symbol) — ownership passes to runRoutesManager's goroutine after this
	// point, so no lock is needed on it.
	seededSymbols := make(map[string]map[string]bool) // account_id -> symbol -> seeded
	for acctID, rs := range accountRouteSets {
		feeSeedCh, ok := accountFeeSeedChs[acctID]
		if !ok {
			continue
		}
		exchange := accountExchanges[acctID]
		accountIndex := accountIndices[acctID]
		seeded := make(map[string]bool)
		seededSymbols[acctID] = seeded
		for _, rc := range rs.snapshot() {
			if seeded[rc.Symbol] {
				continue
			}
			seeded[rc.Symbol] = true
			market, err := cfg.marketBySymbol(rc.Symbol)
			if err != nil {
				log.Printf("lighter: fee ledger seed for account=%s symbol=%s: %v", acctID, rc.Symbol, err)
				continue
			}
			sctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			val, err := seedFeeLedgerForSymbol(sctx, cfg, rc, exchange, accountIndex, market.MarketIndex)
			cancel()
			if err != nil {
				log.Printf("lighter: fee ledger seed for account=%s symbol=%s: %v", acctID, rc.Symbol, err)
				continue
			}
			feeSeedCh <- feeDelta{symbol: rc.Symbol, delta: val}
		}
	}

	// Routes manager — seeds from Quantbook HTTP API then watches the changes feed.
	go runRoutesManager(ctx, cfg, accountRouteSets, accountFeeSeedChs, seededSymbols, accountExchanges, accountIndices, conn)

	// Market publishers — one per market, shared across accounts.
	for i, market := range cfg.Markets {
		market := market
		st := states[i]
		go runMarket(ctx, cfg, &market, st.notify, conn.send, st.book)
	}

	// Lighter WS reconnect loop.
	go lws.run(ctx)

	// Quantbook server connection — blocks until ctx is cancelled.
	conn.reconnectLoop(ctx, cfg)
	log.Println("lighter: stopped")
}
