package main

import (
	"context"
	"encoding/json"
	"testing"
	"time"

)

func TestResolvedAccountID(t *testing.T) {
	if got := resolvedAccountID("acct-7"); got != "acct-7" {
		t.Errorf("got %q, want %q", got, "acct-7")
	}
	if got := resolvedAccountID(""); got != "account-1" {
		t.Errorf("got %q, want default %q", got, "account-1")
	}
}

// TestProcessTradeAccumulatesFeeFromNotionalTimesRate covers the real fee
// formula: notional (size × price) × the account's flat tier rate, resolved
// once at startup (see fetchAccountFeeRate) — NOT the trade's own
// maker_fee/taker_fee raw ints. Confirmed live against a real testnet trade
// that those ints are just the account's current fee-tier tick identifier
// (they matched /api/v1/accountLimits' current_maker_fee_tick exactly, with
// no scalar relationship to the actual USD fee charged), so this test
// deliberately sets MakerFee/TakerFee to nonzero values and asserts they're
// ignored — a regression guard against reintroducing that dependency. Quantbook
// vs taker role doesn't matter for Standard/Plus, whose published rate is
// flat for both, so ask/bid role is only exercised for cloid resolution.
func TestProcessTradeAccumulatesFeeFromNotionalTimesRate(t *testing.T) {
	cfg := &Config{
		Venue:   "lighter",
		Markets: []MarketConfig{{MarketIndex: 0, Symbol: "ETH-USDC", BaseScale: 1e8, PriceScale: 1e6}},
	}
	const feeRate = 0.00005 // Plus tier: 0.5bps

	cases := []struct {
		name       string
		ourSide    string // "ask" or "bid"
		isMakerAsk bool
	}{
		{"we are maker on ask side", "ask", true},
		{"we are taker on ask side", "ask", false},
		{"we are maker on bid side", "bid", false},
		{"we are taker on bid side", "bid", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sendCh := make(chan *Envelope, 4)
			m := &orderManager{cfg: cfg, accountIndex: 1, send: sendCh, ledger: make(map[string]float64), feeRate: feeRate}
			ao := &activeOrder{
				baseTopic: "order.lighter.r1.ETH-USDC",
				orig:      OrderPayload{OrderID: "o1", Symbol: "ETH-USDC", Side: "buy", Qty: 10},
			}
			m.orderMap.Store(int64(42), ao)

			// MakerFee/TakerFee deliberately set to unrelated nonzero values —
			// must not influence the computed fee at all.
			trade := wsAccountTrade{
				Size: "4", Price: "3000", IsMakerAsk: tc.isMakerAsk,
				MakerFee: 1500, TakerFee: 3000,
			}
			if tc.ourSide == "ask" {
				trade.AskAccountID = 1
				trade.AskClientID = 42
			} else {
				trade.BidAccountID = 1
				trade.BidClientID = 42
			}
			m.processTrade(context.Background(), trade)

			wantFee := 4.0 * 3000.0 * feeRate // size * price * rate = 0.6
			if ao.orig.Fee != wantFee {
				t.Errorf("Fee = %v, want %v (size*price*feeRate, independent of MakerFee/TakerFee)", ao.orig.Fee, wantFee)
			}
			// The real-fee ledger should accumulate the same delta as the
			// order's own cumulative Fee, keyed by symbol.
			if got := m.ledger["ETH-USDC"]; got != wantFee {
				t.Errorf("ledger[ETH-USDC] = %v, want %v", got, wantFee)
			}
		})
	}
}

// TestProcessTradeZeroFeeRateAccumulatesNothing covers a Standard-tier (or
// unsupported-tier) account, where feeRate is 0 — the order's Fee and the
// ledger must both stay untouched (not just zero-valued but literally never
// written), matching sandbox's "no real fee concept" treatment elsewhere in
// this codebase.
func TestProcessTradeZeroFeeRateAccumulatesNothing(t *testing.T) {
	cfg := &Config{Venue: "lighter", Markets: []MarketConfig{{MarketIndex: 0, Symbol: "ETH-USDC", BaseScale: 1e8, PriceScale: 1e6}}}
	m := &orderManager{cfg: cfg, accountIndex: 1, send: make(chan *Envelope, 4), ledger: make(map[string]float64)} // feeRate zero-valued
	ao := &activeOrder{baseTopic: "order.lighter.r1.ETH-USDC", orig: OrderPayload{OrderID: "o1", Symbol: "ETH-USDC", Side: "buy", Qty: 10}}
	m.orderMap.Store(int64(42), ao)
	m.processTrade(context.Background(), wsAccountTrade{
		Size: "4", Price: "3000", MakerFee: 1500, AskAccountID: 1, AskClientID: 42, IsMakerAsk: true,
	})
	if ao.orig.Fee != 0 {
		t.Errorf("Fee = %v, want 0 (feeRate unset)", ao.orig.Fee)
	}
	if _, ok := m.ledger["ETH-USDC"]; ok {
		t.Errorf("ledger[ETH-USDC] should not be written when feeDelta is 0")
	}
}

// TestProcessTradeNilLedgerDoesNotPanic guards against a nil ledger (e.g. an
// orderManager built without newOrderManager, as this file's other tests do
// unless they opt in) crashing processTrade — writing to a nil map panics in
// Go, so the nil check in processTrade is load-bearing, not defensive dead
// code. ao.orig.Fee must still accumulate even when the ledger is unset.
func TestProcessTradeNilLedgerDoesNotPanic(t *testing.T) {
	cfg := &Config{Venue: "lighter", Markets: []MarketConfig{{MarketIndex: 0, Symbol: "ETH-USDC", BaseScale: 1e8, PriceScale: 1e6}}}
	m := &orderManager{cfg: cfg, accountIndex: 1, send: make(chan *Envelope, 4), feeRate: 0.00005} // ledger intentionally nil
	ao := &activeOrder{baseTopic: "order.lighter.r1.ETH-USDC", orig: OrderPayload{OrderID: "o1", Symbol: "ETH-USDC", Side: "buy", Qty: 10}}
	m.orderMap.Store(int64(42), ao)
	m.processTrade(context.Background(), wsAccountTrade{
		Size: "4", Price: "3000", AskAccountID: 1, AskClientID: 42, IsMakerAsk: true,
	})
	wantFee := 4.0 * 3000.0 * 0.00005
	if ao.orig.Fee != wantFee {
		t.Errorf("Fee = %v, want %v (order fee accumulates independent of the ledger)", ao.orig.Fee, wantFee)
	}
}

func TestSumUnrealizedPnL(t *testing.T) {
	positions := map[string]wsAccountPosition{
		"0": {UnrealizedPnl: "675.0"},
		"1": {UnrealizedPnl: "-25.5"},
		"2": {UnrealizedPnl: "not-a-number"}, // ignored
	}
	if got := sumUnrealizedPnL(positions); got != 649.5 {
		t.Errorf("sumUnrealizedPnL = %v, want 649.5", got)
	}
}

func TestSumUnrealizedPnLFromState(t *testing.T) {
	state := map[string]*PositionPayload{
		"ETH-USDC": {UnrealizedPnL: 675.0},
		"BTC-USDC": {UnrealizedPnL: -25.5},
	}
	if got := sumUnrealizedPnLFromState(state); got != 649.5 {
		t.Errorf("sumUnrealizedPnLFromState = %v, want 649.5", got)
	}
}

// TestRefreshMarkPrices covers refreshMarkPrices' long/short recompute
// against a live market_stats mark price, and the cases where it must leave
// a payload untouched: a flat position, a symbol with no configured market,
// and a market whose live mark price isn't known yet (zero value).
func TestRefreshMarkPrices(t *testing.T) {
	symbolToMarket := map[string]int16{"ETH-USDC": 0, "BTC-USDC": 1, "SOL-USDC": 2}

	ethStats := &marketStatsState{}
	ethStats.set(3100)
	btcStats := &marketStatsState{}
	btcStats.set(59000)
	// SOL-USDC's market has no marketStatsState entry at all (id 2 absent).
	marketStats := map[int16]*marketStatsState{0: ethStats, 1: btcStats}

	state := map[string]*PositionPayload{
		"ETH-USDC": {Symbol: "ETH-USDC", Side: "long", Size: 2, EntryPrice: 3000, MarkPrice: 3000, UnrealizedPnL: 0},
		"BTC-USDC": {Symbol: "BTC-USDC", Side: "short", Size: 1, EntryPrice: 60000, MarkPrice: 60000, UnrealizedPnL: 0},
		"SOL-USDC": {Symbol: "SOL-USDC", Side: "long", Size: 10, EntryPrice: 150, MarkPrice: 150, UnrealizedPnL: 0},
		"DOGE-USDC": {Symbol: "DOGE-USDC", Side: "flat"}, // unknown market, and flat — must stay untouched
	}

	refreshMarkPrices(state, symbolToMarket, marketStats)

	if got := state["ETH-USDC"]; got.MarkPrice != 3100 || got.UnrealizedPnL != 200 {
		t.Errorf("ETH-USDC: MarkPrice=%v UnrealizedPnL=%v, want MarkPrice=3100 UnrealizedPnL=200 (long: (3100-3000)*2)", got.MarkPrice, got.UnrealizedPnL)
	}
	if got := state["BTC-USDC"]; got.MarkPrice != 59000 || got.UnrealizedPnL != 1000 {
		t.Errorf("BTC-USDC: MarkPrice=%v UnrealizedPnL=%v, want MarkPrice=59000 UnrealizedPnL=1000 (short: (60000-59000)*1)", got.MarkPrice, got.UnrealizedPnL)
	}
	if got := state["SOL-USDC"]; got.MarkPrice != 150 || got.UnrealizedPnL != 0 {
		t.Errorf("SOL-USDC: no marketStatsState entry — must be left untouched, got MarkPrice=%v UnrealizedPnL=%v", got.MarkPrice, got.UnrealizedPnL)
	}
	if got := state["DOGE-USDC"]; got.Side != "flat" || got.MarkPrice != 0 {
		t.Errorf("DOGE-USDC: flat position must be left untouched, got %+v", got)
	}
}

// realUserStatsPayload is the documented example response body for the
// user_stats WS channel, verbatim from
// https://apidocs.lighter.xyz/docs/websocket-reference#account-stats
// (fetched directly to confirm the channel/field names before this test was
// written — see the correction note on lighterUserStats).
const realUserStatsPayload = `{
	"channel": "user_stats:10",
	"stats": {
		"collateral": "5000.00",
		"portfolio_value": "15000.00",
		"leverage": "3.0",
		"available_balance": "2000.00",
		"margin_usage": "0.80",
		"buying_power": "4000.00",
		"account_trading_mode": 1,
		"cross_stats":{
		   "collateral":"0.000000",
		   "portfolio_value":"0.000000",
		   "leverage":"0.00",
		   "available_balance":"0.000000",
		   "margin_usage":"0.00",
		   "buying_power":"0"
		},
		"total_stats":{
		   "collateral":"0.000000",
		   "portfolio_value":"0.000000",
		   "leverage":"0.00",
		   "available_balance":"0.000000",
		   "margin_usage":"0.00",
		   "buying_power":"0"
		}
	},
	"timestamp": 1773158679717,
	"type": "update/user_stats"
}`

func TestParseUserStats(t *testing.T) {
	stats, ok := parseUserStats(json.RawMessage(realUserStatsPayload))
	if !ok {
		t.Fatal("expected ok=true")
	}
	if stats.Collateral != "5000.00" || stats.PortfolioValue != "15000.00" || stats.AvailableBalance != "2000.00" {
		t.Errorf("got %+v", stats)
	}
}

func TestParseUserStats_MalformedJSON(t *testing.T) {
	_, ok := parseUserStats(json.RawMessage(`not json`))
	if ok {
		t.Error("expected ok=false for malformed JSON")
	}
}

func TestResolvedWallet(t *testing.T) {
	if got := resolvedWallet("0xabc", 42); got != "0xabc" {
		t.Errorf("got %q, want %q", got, "0xabc")
	}
	if got := resolvedWallet("", 42); got != "42" {
		t.Errorf("got %q, want %q (falls back to index)", got, "42")
	}
}

func TestBuildAccountPayload(t *testing.T) {
	cfg := &Config{Venue: "lighter", MarketOrderSlippage: 0.005, BookDepth: 25}
	stats := lighterUserStats{Collateral: "5000.00", PortfolioValue: "15000.00", AvailableBalance: "2000.00"}

	p := buildAccountPayload(cfg, "acct-1", 42, "0xabc", stats, 649.5, nil)

	if p.AccountID != "acct-1" || p.Venue != "lighter" || p.Wallet != "0xabc" {
		t.Errorf("identity fields: %+v", p)
	}
	// 0.005 (fraction) → 0.5 (whole percent), matching hyperliquid/aster's units.
	if p.SlippagePct != 0.5 {
		t.Errorf("slippage_pct = %v, want 0.5", p.SlippagePct)
	}
	if p.BookDepth != 25 {
		t.Errorf("book_depth = %v, want 25", p.BookDepth)
	}
	if p.Equity != 5649.5 {
		t.Errorf("equity = %v, want 5649.5 (collateral + unrealizedPnL, not stats.PortfolioValue)", p.Equity)
	}
	if p.Balance != 5000 {
		t.Errorf("balance = %v, want 5000 (collateral)", p.Balance)
	}
	if p.AvailableBalance != 2000 {
		t.Errorf("available_balance = %v, want 2000", p.AvailableBalance)
	}
	if p.MarginUsed != 3000 {
		t.Errorf("margin_used = %v, want 3000 (collateral - available_balance)", p.MarginUsed)
	}
	if p.UnrealizedPnL != 649.5 {
		t.Errorf("unrealized_pnl = %v, want 649.5 (passed through)", p.UnrealizedPnL)
	}
}

func TestBuildAccountPayload_FallsBackToIndexWithNoAddress(t *testing.T) {
	cfg := &Config{Venue: "lighter"}
	p := buildAccountPayload(cfg, "acct-1", 42, "", lighterUserStats{}, 0, nil)
	if p.Wallet != "42" {
		t.Errorf("wallet = %q, want %q (falls back to index when no account_address configured)", p.Wallet, "42")
	}
}

func TestBuildAccountPayload_ZeroStatsLeavesDynamicFieldsZero(t *testing.T) {
	cfg := &Config{Venue: "lighter"}
	p := buildAccountPayload(cfg, "", 1, "", lighterUserStats{}, 0, nil)
	if p.AccountID != "account-1" {
		t.Errorf("account_id = %q, want default %q", p.AccountID, "account-1")
	}
	if p.Equity != 0 || p.Balance != 0 || p.MarginUsed != 0 || p.AvailableBalance != 0 {
		t.Errorf("dynamic fields should stay zero when stats is unset: %+v", p)
	}
}

func TestPublishAccount(t *testing.T) {
	cfg := &Config{Venue: "lighter"}
	send := make(chan *Envelope, 1)

	publishAccount(context.Background(), cfg, "acct-1", 42, "", lighterUserStats{}, 0, nil, false, send)

	select {
	case env := <-send:
		if env.Type != TypeAccount {
			t.Errorf("type = %q, want %q", env.Type, TypeAccount)
		}
		if env.Topic != "account.lighter.acct-1" {
			t.Errorf("topic = %q, want %q", env.Topic, "account.lighter.acct-1")
		}
		var p AccountPayload
		if err := json.Unmarshal(env.Payload, &p); err != nil {
			t.Fatalf("unmarshal payload: %v", err)
		}
		if p.AccountID != "acct-1" {
			t.Errorf("payload.account_id = %q, want %q", p.AccountID, "acct-1")
		}
	default:
		t.Fatal("expected an envelope on send")
	}
}

func TestPublishAccount_DurableOnlyWhenRequested(t *testing.T) {
	cfg := &Config{Venue: "lighter", AccountTTLSeconds: 2592000}
	send := make(chan *Envelope, 1)

	publishAccount(context.Background(), cfg, "acct-1", 42, "", lighterUserStats{}, 0, nil, false, send)
	if env := <-send; env.Durable || env.TTL != 0 {
		t.Errorf("non-heartbeat publish: durable=%v ttl=%v, want false/0", env.Durable, env.TTL)
	}

	publishAccount(context.Background(), cfg, "acct-1", 42, "", lighterUserStats{}, 0, nil, true, send)
	env := <-send
	if !env.Durable || env.TTL != cfg.AccountTTLSeconds {
		t.Errorf("heartbeat publish: durable=%v ttl=%v, want true/%v", env.Durable, env.TTL, cfg.AccountTTLSeconds)
	}
}

func TestOpenPositions_FiltersFlat(t *testing.T) {
	state := map[string]*PositionPayload{
		"ETH-USDC": {Symbol: "ETH-USDC", Side: "long", Size: 2},
		"BTC-USDC": {Symbol: "BTC-USDC", Side: "flat"},
	}
	out := openPositions(state)
	if len(out) != 1 {
		t.Fatalf("len(out) = %d, want 1 (flat entries filtered)", len(out))
	}
	if out[0].Symbol != "ETH-USDC" {
		t.Errorf("out[0].Symbol = %q, want %q", out[0].Symbol, "ETH-USDC")
	}
}

func TestPublishAccount_BlocksUntilSpaceOrCancel(t *testing.T) {
	cfg := &Config{Venue: "lighter"}
	send := make(chan *Envelope) // unbuffered, no reader

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	done := make(chan struct{})
	go func() {
		publishAccount(ctx, cfg, "", 1, "", lighterUserStats{}, 0, nil, false, send)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("publishAccount should return promptly once ctx is cancelled")
	}
}
