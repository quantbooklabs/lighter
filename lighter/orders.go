package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/xid"
)

// activeOrder holds everything needed to publish fill/cancel events for one
// in-flight order. Stored in orderMap keyed by clientOrderIndex.
type activeOrder struct {
	baseTopic string
	orig      OrderPayload
	cloid     int64   // clientOrderIndex used for place + cancel
	isMarket  bool    // market (IOC) orders do not publish "open" — they fill or expire immediately
	filledQty float64 // cumulative filled qty from trade messages (market orders only)
}

// wsAccountOrder is the Order shape we expect inside the account_all WS message.
// Fields match the REST Order schema; only the subset we need is decoded.
type wsAccountOrder struct {
	ClientOrderIndex    int64  `json:"client_order_index"`
	MarketIndex         int16  `json:"market_index"`
	IsAsk               bool   `json:"is_ask"`
	Side                string `json:"side"`
	InitialBaseAmount   string `json:"initial_base_amount"`
	RemainingBaseAmount string `json:"remaining_base_amount"`
	FilledBaseAmount    string `json:"filled_base_amount"`
	Price               string `json:"price"`
	Status              string `json:"status"`
}

// wsAccountTrade is one fill entry inside the "trades" map of an account_all message.
// MakerFee/TakerFee are modeled on the lighter-sdk Trade schema
// (data/lighter-sdk/docs/Trade.md) but are NOT dollar fee amounts — confirmed
// live against a real testnet trade, where the raw value matched
// /api/v1/accountLimits' current_maker_fee_tick/current_taker_fee_tick
// exactly (an account-tier tick identifier) and bore no clean scalar
// relationship to the actual USD fee charged. Decoded here only because
// they're part of the message; processTrade computes the real fee from
// notional × the account's tier rate instead (see fetchAccountFeeRate).
type wsAccountTrade struct {
	MarketID     int16  `json:"market_id"`
	Size         string `json:"size"`
	Price        string `json:"price"`
	AskClientID  int64  `json:"ask_client_id"`
	BidClientID  int64  `json:"bid_client_id"`
	AskAccountID int64  `json:"ask_account_id"`
	BidAccountID int64  `json:"bid_account_id"`
	IsMakerAsk   bool   `json:"is_maker_ask"`
	MakerFee     int64  `json:"maker_fee"`
	TakerFee     int64  `json:"taker_fee"`
}

// wsAccountPosition is one entry in the positions array of an account_all message.
// sign: 1=long, -1=short, 0=flat. position is absolute size as a string decimal.
// position_value = size * mark_price (used to derive mark price).
type wsAccountPosition struct {
	MarketID            int16   `json:"market_id"`
	Sign                int     `json:"sign"`
	Position            string  `json:"position"`
	AvgEntryPrice       string  `json:"avg_entry_price"`
	PositionValue       string  `json:"position_value"`
	UnrealizedPnl       string  `json:"unrealized_pnl"`
	LiquidationPrice    string  `json:"liquidation_price"`
	TotalFundingPaidOut *string `json:"total_funding_paid_out"`
	AllocatedMargin     string  `json:"allocated_margin"`
}

// wsAccountMsg is the envelope of a subscribed/account_all or update/account_all message.
// Trades and Positions are keyed by market_id string (matching the WS wire format).
type wsAccountMsg struct {
	Type      string                       `json:"type"`
	Channel   string                       `json:"channel"`
	Account   int64                        `json:"account"`
	Orders    []wsAccountOrder             `json:"orders"`
	Trades    map[string][]wsAccountTrade  `json:"trades"`
	Positions map[string]wsAccountPosition `json:"positions"`
}

// lighterUserStats is the "stats" object of a user_stats WS message —
// Lighter's account-level equity/collateral/margin channel. Field names
// confirmed against the real documented example payload at
// https://apidocs.lighter.xyz/docs/websocket-reference#account-stats
// (fetched directly — the previous implementation guessed a different,
// non-existent channel from a vendored SDK model file and never delivered
// data; see TASKS.md for the correction). Only the top-level (not
// cross_stats/total_stats) fields we need are decoded.
type lighterUserStats struct {
	Collateral       string `json:"collateral"`
	PortfolioValue   string `json:"portfolio_value"`
	AvailableBalance string `json:"available_balance"`
}

// wsUserStatsMsg is the envelope of a subscribed/user_stats or update/user_stats
// message — distinct from wsAccountMsg/account_all, which carries
// orders/trades/positions but no account-level equity data.
type wsUserStatsMsg struct {
	Type    string           `json:"type"`
	Channel string           `json:"channel"`
	Stats   lighterUserStats `json:"stats"`
}

// parseUserStats parses one user_stats message. ok is false on a parse error.
func parseUserStats(raw json.RawMessage) (stats lighterUserStats, ok bool) {
	var msg wsUserStatsMsg
	if err := json.Unmarshal(raw, &msg); err != nil {
		log.Printf("lighter: user_stats parse: %v", err)
		return lighterUserStats{}, false
	}
	return msg.Stats, true
}

// resolvedAccountID returns accountID, defaulting to "account-1" when unset —
// the single-account yaml shorthand never populates AccountID, but
// AccountPayload.AccountID is required on the wire.
func resolvedAccountID(accountID string) string {
	if accountID != "" {
		return accountID
	}
	return "account-1"
}

// sumUnrealizedPnL aggregates UnrealizedPnl across every entry of an
// account_all positions snapshot. account_all is a full snapshot on every
// push (unlike aster's ACCOUNT_UPDATE, which is a delta), so this can be
// recomputed fresh from each message with no cross-event state needed.
func sumUnrealizedPnL(positions map[string]wsAccountPosition) float64 {
	var total float64
	for _, p := range positions {
		if v, err := strconv.ParseFloat(p.UnrealizedPnl, 64); err == nil {
			total += v
		}
	}
	return total
}

// sumUnrealizedPnLFromState aggregates UnrealizedPnL across state, the
// per-symbol payloads runFillListener keeps current via both live
// account_all pushes and refreshMarkPrices — the account-level total tracks
// this rather than the last raw account_all snapshot so it stays consistent
// with what's actually being republished.
func sumUnrealizedPnLFromState(state map[string]*PositionPayload) float64 {
	var total float64
	for _, p := range state {
		total += p.UnrealizedPnL
	}
	return total
}

// refreshMarkPrices recomputes MarkPrice and UnrealizedPnL for every open
// (non-flat) symbol in state against Lighter's live official mark price
// (market_stats WS channel, see marketStatsState) — account_all only carries
// fresh position data on a trade/order event, so without this, mark
// price/PnL would stay frozen between trades even while the market moves
// (same fix Aster's markPriceCh applies in cmd/aster/positions.go). Symbols
// with no known live mark price yet (mark <= 0) are left untouched.
func refreshMarkPrices(state map[string]*PositionPayload, symbolToMarket map[string]int16, marketStats map[int16]*marketStatsState) {
	for symbol, payload := range state {
		if payload.Side == "flat" {
			continue
		}
		mid, ok := symbolToMarket[symbol]
		if !ok {
			continue
		}
		ms, ok := marketStats[mid]
		if !ok {
			continue
		}
		applyFunding(payload, ms, time.Now())
		mark := ms.get()
		if mark <= 0 {
			continue
		}
		updated := *payload
		updated.MarkPrice = mark
		switch updated.Side {
		case "long":
			updated.UnrealizedPnL = (mark - updated.EntryPrice) * updated.Size
		case "short":
			updated.UnrealizedPnL = (updated.EntryPrice - mark) * updated.Size
		}
		state[symbol] = &updated
	}
}

// resolvedWallet returns accountAddress when set (a recognizable L1 wallet
// identity for the Accounts tab), falling back to the bare numeric
// accountIndex otherwise — account_address is an optional display-only yaml
// field (Lighter's signing/query calls are all keyed by index, not address).
func resolvedWallet(accountAddress string, accountIndex int64) string {
	if accountAddress != "" {
		return accountAddress
	}
	return strconv.FormatInt(accountIndex, 10)
}

// buildAccountPayload maps cfg/accountID/accountIndex/accountAddress's static
// config, stats (from the last user_stats tick — zero value until the first
// one arrives), and the live unrealized PnL aggregate into an AccountPayload.
// equity is collateral + unrealizedPnL (total account value including open
// positions, matching hyperliquid's accountValue / aster's totalMarginBalance)
// computed locally rather than taken from stats.PortfolioValue directly:
// portfolio_value is only as fresh as the last user_stats push, which — like
// account_all — only fires on trade/order/funding events, not continuously
// with price, so it would freeze between events the same way position
// UnrealizedPnL did before refreshMarkPrices (see its doc comment). collateral
// is fresher on every liveResync tick (refreshMarkPrices runs first), so
// deriving equity from it keeps the two in lockstep instead of reintroducing
// the same staleness one level up. balance maps to collateral (deposited
// funds, excluding unrealized PnL, matching aster's totalWalletBalance).
// margin_used has no direct absolute-dollar field in user_stats (only the
// leverage-ratio margin_usage) — approximated as collateral minus
// available_balance, i.e. the portion of collateral not free to trade with.
func buildAccountPayload(cfg *Config, accountID string, accountIndex int64, accountAddress string, stats lighterUserStats, unrealizedPnL float64, positions []PositionPayload) *AccountPayload {
	payload := &AccountPayload{
		AccountID: resolvedAccountID(accountID),
		Venue:     cfg.Venue,
		Wallet:    resolvedWallet(accountAddress, accountIndex),
		// cfg.MarketOrderSlippage is a fraction (0.005 = 0.5%); AccountPayload's
		// slippage_pct is a whole percent, matching hyperliquid/aster's
		// slippage_pct: 3.0 meaning 3% — convert so all three venues agree on units.
		SlippagePct:   cfg.MarketOrderSlippage * 100,
		BookDepth:     cfg.BookDepth,
		UnrealizedPnL: unrealizedPnL,
		Positions:     positions,
	}
	collateral, _ := strconv.ParseFloat(stats.Collateral, 64)
	available, _ := strconv.ParseFloat(stats.AvailableBalance, 64)
	payload.Equity = collateral + unrealizedPnL
	payload.Balance = collateral
	payload.AvailableBalance = available
	payload.MarginUsed = collateral - available
	for _, p := range positions {
		payload.TotalFee += p.Fee
	}
	return payload
}

// openPositions returns the open (non-flat) positions in state, sorted by
// symbol for deterministic JSON output — embedded in the account payload's
// Positions field.
func openPositions(state map[string]*PositionPayload) []PositionPayload {
	out := make([]PositionPayload, 0, len(state))
	for _, p := range state {
		if p.Side != "flat" {
			out = append(out, *p)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Symbol < out[j].Symbol })
	return out
}

// publishAccount publishes an account envelope on
// account.<venue>.<account_id>, using the guaranteed-delivery send — an
// account update must not be silently dropped, same reasoning as order
// lifecycle events. durable marks the envelope for persistence — only the
// account ticker heartbeat does this (see runFillListener), so live
// per-event/startup publishes don't flood Badger with near-duplicate
// snapshots.
func publishAccount(ctx context.Context, cfg *Config, accountID string, accountIndex int64, accountAddress string, stats lighterUserStats, unrealizedPnL float64, positions []PositionPayload, durable bool, send chan<- *Envelope) {
	payload := buildAccountPayload(cfg, accountID, accountIndex, accountAddress, stats, unrealizedPnL, positions)
	raw, _ := json.Marshal(payload)
	env := &Envelope{
		ID:      xid.New().String(),
		Type:    TypeAccount,
		Version: "1.1",
		TS:      time.Now().UnixNano(),
		Source:  cfg.Name,
		Topic:   fmt.Sprintf("account.%s.%s", cfg.Venue, payload.AccountID),
		Payload: json.RawMessage(raw),
	}
	if durable {
		env.Durable = true
		// 0 = let the Quantbook server apply its account_ttl_seconds default.
		env.TTL = cfg.AccountTTLSeconds
	}
	sendOrderEnv(ctx, send, env)
}

var cloidCounter atomic.Int64

func init() {
	// Lighter caps ClientOrderIndex at 2^48-1 (281474976710655).
	// UnixMilli (~1.75e12) stays well within that; UnixNano (~1.75e18) does not.
	cloidCounter.Store(time.Now().UnixMilli())
}

func nextCLOID() int64 {
	return cloidCounter.Add(1)
}

// orderManager routes Quantbook order envelopes to Lighter and fans WS account
// updates back to the Quantbook server as fill/cancel events.
type orderManager struct {
	cfg            *Config
	accountIndex   int64
	accountID      string // Quantbook account_id stamped on all outbound order envelopes
	accountAddress string // display-only wallet identity for the Accounts tab (see AccountConfig.AccountAddress)
	routes         *routeSet
	exchange       *exchangeClient
	send           chan<- *Envelope
	books          map[int16]*localBook        // market index → book, for market order pricing
	marketStats    map[int16]*marketStatsState // market index → live official mark price

	// feeRate is the account's flat maker/taker fee rate (fraction of
	// notional), resolved once at startup from the account's tier (see
	// fetchAccountFeeRate) — 0 for a Standard account or any tier this
	// codebase doesn't have a verified rate for (e.g. Premium).
	feeRate float64

	// ledger holds the real cumulative fee paid on each symbol's current
	// still-open position, since it was last flat. Owned exclusively by
	// runFillListener's goroutine — written directly (no lock) by
	// processTrade, which runs synchronously within that same goroutine.
	ledger map[string]float64
	// feeSeedCh hands a replay-reconstructed seed value to runFillListener's
	// goroutine (see seedFeeLedgerForSymbol, called from main.go/
	// runRoutesManager on other goroutines) — a channel rather than a
	// mutex-guarded write, so ledger keeps its single-owner invariant.
	feeSeedCh chan feeDelta

	cloidMap sync.Map // quantbookOrderID (string) → clientOrderIndex (int64)
	orderMap sync.Map // clientOrderIndex (int64) → *activeOrder

	// positions is this account's last-known signed position per symbol
	// (positive = long, negative = short, 0 = flat), mirrored from runFillListener's
	// state as each account_all update is processed. Read synchronously by
	// checkReduceOnly before a reduce_only order is ever relayed to the exchange.
	positions sync.Map
}

func newOrderManager(cfg *Config, accountIndex int64, accountID, accountAddress string, routes *routeSet, exchange *exchangeClient, send chan<- *Envelope, books map[int16]*localBook, marketStats map[int16]*marketStatsState, feeRate float64) *orderManager {
	return &orderManager{
		cfg: cfg, accountIndex: accountIndex, accountID: accountID, accountAddress: accountAddress,
		routes: routes, exchange: exchange, send: send, books: books, marketStats: marketStats,
		feeRate:   feeRate,
		ledger:    make(map[string]float64),
		feeSeedCh: make(chan feeDelta, 16),
	}
}

// marketOrderPrice returns a slippage-adjusted protective price for a market order.
// Buys use best ask × (1+slippage); sells use best bid × (1-slippage).
func (m *orderManager) marketOrderPrice(market *MarketConfig, isAsk bool) (uint32, error) {
	book, ok := m.books[market.MarketIndex]
	if !ok {
		return 0, fmt.Errorf("no book for market %d", market.MarketIndex)
	}
	bid, ask := book.bestBidAsk()
	slippage := m.cfg.MarketOrderSlippage
	if slippage <= 0 {
		slippage = 0.005
	}
	var ref float64
	if isAsk {
		// selling: use bid as reference, floor at bid*(1-slippage)
		ref = bid * (1 - slippage)
	} else {
		// buying: use ask as reference, cap at ask*(1+slippage)
		ref = ask * (1 + slippage)
	}
	if ref <= 0 {
		return 0, fmt.Errorf("no liquidity in book for market order (bid=%g ask=%g)", bid, ask)
	}
	p := scalePrice(ref, market.PriceScale)
	if p < 1 {
		p = 1
	}
	return p, nil
}

// run reads from orders until ctx is cancelled.
func (m *orderManager) run(ctx context.Context, orders <-chan *Envelope) {
	for {
		select {
		case <-ctx.Done():
			return
		case env, ok := <-orders:
			if !ok {
				return
			}
			m.handle(ctx, env)
		}
	}
}

func (m *orderManager) handle(ctx context.Context, env *Envelope) {
	var p OrderPayload
	if err := json.Unmarshal(env.Payload, &p); err != nil {
		return
	}
	if p.AccountID == "" {
		p.AccountID = m.accountID
	}

	// Sync request: query Lighter REST for current order status.
	if strings.HasSuffix(env.Topic, ".sync") {
		baseTopic := strings.TrimSuffix(env.Topic, ".sync")
		go m.syncOrder(ctx, baseTopic, p)
		return
	}

	// Cancel request, or a TTL-expiry notification fired by the hub on the
	// separate "expiry.<venue>.<route>.<symbol>" namespace (kept apart from
	// "order.<venue>.<route>.<symbol>" so only venue adapters — not UI
	// clients already subscribed to the order topic — ever receive it).
	// Lighter already enforces a venue-side order expiry (see
	// signCreateOrder), so this mostly acts as a backstop, but resolves to
	// the same "cancel this order" action as a manual cancel.
	if strings.HasSuffix(env.Topic, ".cancel") || strings.HasPrefix(env.Topic, "expiry.") {
		action, requestedBy := "cancel", "user"
		baseTopic := strings.TrimSuffix(env.Topic, ".cancel")
		if strings.HasPrefix(env.Topic, "expiry.") {
			action, requestedBy = "expiry", "ttl"
			baseTopic = "order." + strings.TrimPrefix(env.Topic, "expiry.")
		}
		v, ok := m.cloidMap.Load(p.OrderID)
		if !ok {
			log.Printf("lighter: %s for unknown order %s", action, p.OrderID)
			sendOrderEnv(ctx, m.send, m.buildException(baseTopic, p, map[string]any{
				"action":  action,
				"message": "order not tracked — may have filled or service restarted",
			}))
			return
		}
		cloid := v.(int64)
		market, err := m.cfg.marketBySymbol(p.Symbol)
		if err != nil {
			sendOrderEnv(ctx, m.send, m.buildException(baseTopic, p, map[string]any{
				"action":  action,
				"message": err.Error(),
			}))
			return
		}
		if ao, ok := m.orderMap.Load(cloid); ok {
			sendOrderEnv(ctx, m.send, m.buildRelaying(baseTopic, ao.(*activeOrder).orig, map[string]any{
				"action":       action,
				"cloid":        cloid,
				"requested_by": requestedBy,
			}))
		}
		if err := m.exchange.cancelOrder(ctx, market.MarketIndex, cloid); err != nil {
			log.Printf("lighter: %s order %s (cloid=%d): %v", action, p.OrderID, cloid, err)
			if ao, ok := m.orderMap.Load(cloid); ok {
				sendOrderEnv(ctx, m.send, m.buildException(baseTopic, ao.(*activeOrder).orig, map[string]any{
					"action":  action,
					"message": err.Error(),
					"cloid":   cloid,
				}))
			}
			return
		}
		log.Printf("lighter: %s sent order=%s cloid=%d", action, p.OrderID, cloid)
		if ao, ok := m.orderMap.LoadAndDelete(cloid); ok {
			orig := ao.(*activeOrder).orig
			m.cloidMap.Delete(p.OrderID)
			sendOrderEnv(ctx, m.send, m.buildUpdate(baseTopic, orig, "cancelled", orig.Qty, 0))
		}
		return
	}

	// Reprice request: amend the resting order to a new price.
	if strings.HasSuffix(env.Topic, ".reprice") {
		baseTopic := strings.TrimSuffix(env.Topic, ".reprice")
		v, ok := m.cloidMap.Load(p.OrderID)
		if !ok {
			log.Printf("lighter: reprice for unknown order %s", p.OrderID)
			sendOrderEnv(ctx, m.send, m.buildException(baseTopic, p, map[string]any{
				"action":  "reprice",
				"message": "order not tracked — may have filled or service restarted",
			}))
			return
		}
		cloid := v.(int64)
		market, err := m.cfg.marketBySymbol(p.Symbol)
		if err != nil {
			sendOrderEnv(ctx, m.send, m.buildException(baseTopic, p, map[string]any{
				"action":  "reprice",
				"message": err.Error(),
			}))
			return
		}
		av, ok := m.orderMap.Load(cloid)
		if !ok {
			sendOrderEnv(ctx, m.send, m.buildException(baseTopic, p, map[string]any{
				"action":  "reprice",
				"message": "active order not found — may have filled",
			}))
			return
		}
		ao := av.(*activeOrder)
		newPriceRaw, _ := p.Meta["new_price"]
		newPrice, ok := newPriceRaw.(float64)
		if !ok || newPrice <= 0 {
			sendOrderEnv(ctx, m.send, m.buildException(baseTopic, ao.orig, map[string]any{
				"action":  "reprice",
				"message": "missing or invalid new_price in meta",
			}))
			return
		}
		scaledPrice := scalePrice(newPrice, market.PriceScale)
		scaledBase := scaleBase(ao.orig.Qty, market.BaseScale)
		sendOrderEnv(ctx, m.send, m.buildRelaying(baseTopic, ao.orig, map[string]any{
			"action": "reprice",
			"cloid":  cloid,
		}))
		txHash, err := m.exchange.amendOrder(ctx, market.MarketIndex, cloid, scaledPrice, scaledBase)
		if err != nil {
			log.Printf("lighter: reprice order %s (cloid=%d): %v", p.OrderID, cloid, err)
			sendOrderEnv(ctx, m.send, m.buildException(baseTopic, ao.orig, map[string]any{
				"action":  "reprice",
				"message": err.Error(),
				"cloid":   cloid,
			}))
			return
		}
		log.Printf("lighter: repriced order=%s cloid=%d tx=%s new_price=%g", p.OrderID, cloid, txHash, newPrice)
		ao.orig.Price = newPrice
		updated := ao.orig
		sendOrderEnv(ctx, m.send, m.buildUpdate(baseTopic, updated, "open", updated.Qty, 0, map[string]any{
			"action": "reprice",
			"cloid":  cloid,
		}))
		return
	}

	// Resize request: amend the resting order to a new size.
	if strings.HasSuffix(env.Topic, ".resize") {
		baseTopic := strings.TrimSuffix(env.Topic, ".resize")
		v, ok := m.cloidMap.Load(p.OrderID)
		if !ok {
			log.Printf("lighter: resize for unknown order %s", p.OrderID)
			sendOrderEnv(ctx, m.send, m.buildException(baseTopic, p, map[string]any{
				"action":  "resize",
				"message": "order not tracked — may have filled or service restarted",
			}))
			return
		}
		cloid := v.(int64)
		market, err := m.cfg.marketBySymbol(p.Symbol)
		if err != nil {
			sendOrderEnv(ctx, m.send, m.buildException(baseTopic, p, map[string]any{
				"action":  "resize",
				"message": err.Error(),
			}))
			return
		}
		av, ok := m.orderMap.Load(cloid)
		if !ok {
			sendOrderEnv(ctx, m.send, m.buildException(baseTopic, p, map[string]any{
				"action":  "resize",
				"message": "active order not found — may have filled",
			}))
			return
		}
		ao := av.(*activeOrder)
		newQtyRaw, _ := p.Meta["new_qty"]
		newQty, ok := newQtyRaw.(float64)
		if !ok || newQty <= 0 {
			sendOrderEnv(ctx, m.send, m.buildException(baseTopic, ao.orig, map[string]any{
				"action":  "resize",
				"message": "missing or invalid new_qty in meta",
			}))
			return
		}
		scaledPrice := scalePrice(ao.orig.Price, market.PriceScale)
		scaledBase := scaleBase(newQty, market.BaseScale)
		sendOrderEnv(ctx, m.send, m.buildRelaying(baseTopic, ao.orig, map[string]any{
			"action": "resize",
			"cloid":  cloid,
		}))
		txHash, err := m.exchange.amendOrder(ctx, market.MarketIndex, cloid, scaledPrice, scaledBase)
		if err != nil {
			log.Printf("lighter: resize order %s (cloid=%d): %v", p.OrderID, cloid, err)
			sendOrderEnv(ctx, m.send, m.buildException(baseTopic, ao.orig, map[string]any{
				"action":  "resize",
				"message": err.Error(),
				"cloid":   cloid,
			}))
			return
		}
		log.Printf("lighter: resized order=%s cloid=%d tx=%s new_qty=%g", p.OrderID, cloid, txHash, newQty)
		ao.orig.Qty = newQty
		updated := ao.orig
		sendOrderEnv(ctx, m.send, m.buildUpdate(baseTopic, updated, "open", updated.Qty, 0, map[string]any{
			"action": "resize",
			"cloid":  cloid,
		}))
		return
	}

	// Ignore anything that is not a fresh "new" order.
	if p.Status != "new" {
		return
	}

	if msg := m.checkReduceOnly(p); msg != "" {
		sendOrderEnv(ctx, m.send, m.buildException(env.Topic, p, map[string]any{
			"action": "place", "message": msg,
		}))
		return
	}

	market, err := m.cfg.marketBySymbol(p.Symbol)
	if err != nil {
		log.Printf("lighter: %v", err)
		sendOrderEnv(ctx, m.send, m.buildException(env.Topic, p, map[string]any{
			"action":  "place",
			"message": err.Error(),
		}))
		return
	}

	isMarket := p.Price <= 0
	isAsk := p.Side == "sell"
	cloid := nextCLOID()
	baseAmount := scaleBase(p.Qty, market.BaseScale)

	var price uint32
	if isMarket {
		price, err = m.marketOrderPrice(market, isAsk)
		if err != nil {
			sendOrderEnv(ctx, m.send, m.buildException(env.Topic, p, map[string]any{
				"action":  "place",
				"message": err.Error(),
			}))
			return
		}
	} else {
		price = scalePrice(p.Price, market.PriceScale)
	}

	log.Printf("lighter: place order=%s symbol=%s side=%s qty=%g price=%g baseAmount=%d scaledPrice=%d market=%v cloid=%d",
		p.OrderID, p.Symbol, p.Side, p.Qty, p.Price, baseAmount, price, isMarket, cloid)

	ao := &activeOrder{baseTopic: env.Topic, orig: p, cloid: cloid, isMarket: isMarket}
	m.orderMap.Store(cloid, ao)
	m.cloidMap.Store(p.OrderID, cloid)

	sendOrderEnv(ctx, m.send, m.buildRelaying(env.Topic, p, map[string]any{
		"action": "place",
		"cloid":  cloid,
	}))

	var txHash string
	if isMarket {
		txHash, err = m.exchange.placeMarketOrder(ctx, market.MarketIndex, cloid, baseAmount, price, isAsk, p.ReduceOnly)
	} else {
		txHash, err = m.exchange.placeOrder(ctx, market.MarketIndex, cloid, baseAmount, price, isAsk, p.ReduceOnly, p.PostOnly)
	}
	if err != nil {
		m.orderMap.Delete(cloid)
		m.cloidMap.Delete(p.OrderID)
		log.Printf("lighter: place order %s: %v", p.OrderID, err)
		sendOrderEnv(ctx, m.send, m.buildException(env.Topic, p, map[string]any{
			"action":  "place",
			"message": err.Error(),
		}))
		return
	}
	log.Printf("lighter: placed order=%s cloid=%d tx=%s market=%v", p.OrderID, cloid, txHash, isMarket)

	// Limit orders: publish "open" from REST — Lighter sends no immediate WS confirmation.
	// Market orders: IOC, they fill or expire immediately; WS account update will publish the result.
	if !isMarket {
		sendOrderEnv(ctx, m.send, m.buildUpdate(env.Topic, p, "open", p.Qty, 0, map[string]any{
			"cloid": cloid,
		}))
	}
}

// accountLiveResyncInterval is how often the last-known account/position
// state is re-published (non-durable) as a safety-net resync for clients
// that missed a live push — independent of, and much more frequent than,
// the durable persistence cadence (see accountDurableWriteInterval).
const accountLiveResyncInterval = 1 * time.Second

// accountDurableWriteInterval is how often the account envelope is
// persisted to Badger (env.Durable=true). Decoupled from
// accountLiveResyncInterval: durability only needs roughly this
// resolution, and writing more often would flood Badger with
// near-duplicate snapshots for no benefit.
const accountDurableWriteInterval = 60 * time.Second

// accountDurableWriteFlatInterval is the durable-write cadence used while
// the account has no open positions. Every durable write mints a fresh
// envelope ID rather than overwriting a prior one, so leaving a flat
// account (state that isn't changing) on the 60s cadence would accumulate
// unbounded near-duplicate history in Badger. Throttling to this much
// slower interval still leaves a sparse trail of balance snapshots for idle
// stretches — see the durableWrite ticker case in runFillListener.
const accountDurableWriteFlatInterval = 15 * time.Minute

// runFillListener reads raw account_all and user_stats WS messages and
// publishes lifecycle/account events. It re-publishes the last known
// position (open or flat) and account state on a periodic live-resync tick
// (accountLiveResyncInterval) — both a startup timing fix and, more
// importantly, the only way a client that was disconnected when a position
// changed (e.g. a laptop woken from standby) ever converges to the true
// current state; position updates otherwise only reach whoever is subscribed
// at the moment they're published (see republishPositionState,
// publishAccount). Durable persistence of the account envelope is on a
// separate, much slower tick (see accountDurableWriteInterval).
func (m *orderManager) runFillListener(ctx context.Context, accountCh <-chan json.RawMessage, statsCh <-chan json.RawMessage) {
	liveResync := time.NewTicker(accountLiveResyncInterval)
	defer liveResync.Stop()
	durableWrite := time.NewTicker(accountDurableWriteInterval)
	defer durableWrite.Stop()

	// Build a symbol lookup from market index for closure detection, and its
	// inverse for refreshMarkPrices' per-symbol mark price lookup.
	byMarket := make(map[int16]string, len(m.cfg.Markets))
	symbolToMarket := make(map[string]int16, len(m.cfg.Markets))
	for _, mkt := range m.cfg.Markets {
		byMarket[mkt.MarketIndex] = mkt.Symbol
		symbolToMarket[mkt.Symbol] = mkt.MarketIndex
	}

	var lastPositions map[string]wsAccountPosition
	lastOpen := make(map[string]bool) // symbols with non-zero position after previous update
	var lastStats lighterUserStats
	var lastDurableWrite time.Time // see accountDurableWriteFlatInterval

	// state holds the last known payload (open or flat) per symbol, resent in
	// full on every ticker tick — see republishPositionState.
	state := make(map[string]*PositionPayload)

	// Publish once immediately with static fields only, so the account shows
	// up in the Accounts tab even before the first user_stats tick.
	publishAccount(ctx, m.cfg, m.accountID, m.accountIndex, m.accountAddress, lastStats, 0, nil, false, m.send)

	for {
		select {
		case <-ctx.Done():
			return
		case raw, ok := <-accountCh:
			if !ok {
				return
			}
			cur, present := m.processAccountMsg(ctx, raw)
			if present {
				// cur is only THIS push's data, not necessarily every open
				// position — Lighter's account_all "update" pushes are
				// deltas ("only state changes after that" following the
				// initial subscribe snapshot, per their docs), not a full
				// resend of every symbol on every tick. Treating a symbol's
				// mere absence from cur as "it flattened" (the previous
				// logic here) fires on any unrelated delta — e.g. a
				// trade-only push for a *growing* position — wiping the fee
				// ledger for a position that's still open. Reproduced live:
				// a second market order added to an existing position wiped
				// Fee Paid to empty. The only reliable flatten signal is a
				// symbol *explicitly* reported at size 0 in cur; anything
				// merely unmentioned is left untouched in lastOpen/lastPositions.
				if lastPositions == nil {
					lastPositions = make(map[string]wsAccountPosition, len(cur))
				}
				for key, p := range cur {
					mid, err := strconv.ParseInt(key, 10, 16)
					if err != nil {
						continue
					}
					sym, ok := byMarket[int16(mid)]
					if !ok {
						continue
					}
					size, _ := strconv.ParseFloat(p.Position, 64)
					if size == 0 {
						m.ledger[sym] = 0
						m.positions.Store(sym, 0.0)
						if lastOpen[sym] {
							state[sym] = publishFlatPosition(ctx, m.cfg, m.routes, sym, m.send)
						}
						delete(lastOpen, sym)
						delete(lastPositions, key)
					} else {
						lastOpen[sym] = true
						lastPositions[key] = p
					}
				}
				for sym, payload := range publishPositions(ctx, m.cfg, m.routes, lastPositions, m.ledger, m.send) {
					state[sym] = payload
					m.positions.Store(sym, signedQty(payload.Side, payload.Size))
				}
				publishAccount(ctx, m.cfg, m.accountID, m.accountIndex, m.accountAddress, lastStats, sumUnrealizedPnLFromState(state), openPositions(state), false, m.send)
			}
		case fd, ok := <-m.feeSeedCh:
			if !ok {
				return
			}
			m.ledger[fd.symbol] += fd.delta
			if p, exists := state[fd.symbol]; exists {
				p.Fee = m.ledger[fd.symbol]
				publishOnePosition(ctx, m.cfg, m.routes.snapshot(), fd.symbol, p, m.send)
			}
			publishAccount(ctx, m.cfg, m.accountID, m.accountIndex, m.accountAddress, lastStats, sumUnrealizedPnLFromState(state), openPositions(state), false, m.send)
		case raw, ok := <-statsCh:
			if !ok {
				return
			}
			if stats, present := parseUserStats(raw); present {
				lastStats = stats
				publishAccount(ctx, m.cfg, m.accountID, m.accountIndex, m.accountAddress, lastStats, sumUnrealizedPnLFromState(state), openPositions(state), false, m.send)
			}
		case <-liveResync.C:
			// Recompute mark price/UnrealizedPnL against Lighter's live
			// market_stats feed before resending — account_all only refreshes
			// these on a trade/order event, so without this they'd stay
			// frozen at whatever account_all last reported.
			refreshMarkPrices(state, symbolToMarket, m.marketStats)
			republishPositionState(ctx, m.cfg, m.routes, state, m.send)
			publishAccount(ctx, m.cfg, m.accountID, m.accountIndex, m.accountAddress, lastStats, sumUnrealizedPnLFromState(state), openPositions(state), false, m.send)
		case <-durableWrite.C:
			positions := openPositions(state)
			if len(positions) > 0 || time.Since(lastDurableWrite) >= accountDurableWriteFlatInterval {
				publishAccount(ctx, m.cfg, m.accountID, m.accountIndex, m.accountAddress, lastStats, sumUnrealizedPnLFromState(state), positions, true, m.send)
				lastDurableWrite = time.Now()
			}
		}
	}
}

// processAccountMsg parses and dispatches one account_all message.
// Returns (positions, true) when the positions field was present in the message
// (even if empty — all positions closed); returns (nil, false) on parse error.
func (m *orderManager) processAccountMsg(ctx context.Context, raw json.RawMessage) (map[string]wsAccountPosition, bool) {
	var msg wsAccountMsg
	if err := json.Unmarshal(raw, &msg); err != nil {
		log.Printf("lighter: account_all parse: %v", err)
		return nil, false
	}
	for _, wo := range msg.Orders {
		m.processOrderUpdate(ctx, wo)
	}
	for _, trades := range msg.Trades {
		for _, t := range trades {
			m.processTrade(ctx, t)
		}
	}
	return msg.Positions, msg.Positions != nil
}

func (m *orderManager) processTrade(ctx context.Context, t wsAccountTrade) {
	// Identify which side of the trade is ours.
	var cloid int64
	if t.AskAccountID == m.accountIndex {
		cloid = t.AskClientID
	} else if t.BidAccountID == m.accountIndex {
		cloid = t.BidClientID
	} else {
		return
	}

	v, ok := m.orderMap.Load(cloid)
	if !ok {
		return
	}
	ao := v.(*activeOrder)

	size, _ := strconv.ParseFloat(t.Size, 64)
	price, _ := strconv.ParseFloat(t.Price, 64)
	ao.filledQty += size

	// t.MakerFee/t.TakerFee are NOT dollar amounts — confirmed live against a
	// real trade: the raw value on the trade record was just the account's
	// current fee-tier tick identifier (matching /api/v1/accountLimits'
	// current_maker_fee_tick/current_taker_fee_tick), not a fee. The actual
	// fee is notional × the account's flat published tier rate (see
	// fetchAccountFeeRate/tierFeeRate) — Standard/Plus only; feeRate is 0 for
	// any other tier (including Premium, whose rate isn't flat).
	feeDelta := size * price * m.feeRate
	if feeDelta != 0 {
		ao.orig.Fee += feeDelta
		if m.ledger != nil {
			m.ledger[ao.orig.Symbol] += feeDelta
		}
	}

	log.Printf("lighter: trade order=%s cloid=%d filled=%g/%g price=%g", ao.orig.OrderID, cloid, ao.filledQty, ao.orig.Qty, price)

	if ao.filledQty >= ao.orig.Qty {
		m.orderMap.Delete(cloid)
		m.cloidMap.Delete(ao.orig.OrderID)
		sendOrderEnv(ctx, m.send, m.buildUpdate(ao.baseTopic, ao.orig, "filled", ao.orig.Qty, price))
	} else {
		sendOrderEnv(ctx, m.send, m.buildUpdate(ao.baseTopic, ao.orig, "partial", ao.filledQty, price))
	}
}

func (m *orderManager) processOrderUpdate(ctx context.Context, wo wsAccountOrder) {
	v, ok := m.orderMap.Load(wo.ClientOrderIndex)
	if !ok {
		return // not our order
	}
	ao := v.(*activeOrder)

	initAmt, _ := strconv.ParseFloat(wo.InitialBaseAmount, 64)
	remAmt, _ := strconv.ParseFloat(wo.RemainingBaseAmount, 64)
	filledAmt := initAmt - remAmt
	if f, err := strconv.ParseFloat(wo.FilledBaseAmount, 64); err == nil && f > 0 {
		filledAmt = f
	}

	switch {
	case wo.Status == "filled":
		m.orderMap.Delete(wo.ClientOrderIndex)
		m.cloidMap.Delete(ao.orig.OrderID)
		log.Printf("lighter: fill order=%s cloid=%d", ao.orig.OrderID, wo.ClientOrderIndex)
		sendOrderEnv(ctx, m.send, m.buildUpdate(ao.baseTopic, ao.orig, "filled", ao.orig.Qty, 0))

	case strings.HasPrefix(wo.Status, "canceled"):
		m.orderMap.Delete(wo.ClientOrderIndex)
		m.cloidMap.Delete(ao.orig.OrderID)
		sendOrderEnv(ctx, m.send, m.buildUpdate(ao.baseTopic, ao.orig, "cancelled", remAmt, 0))

	case wo.Status == "open":
		if filledAmt <= 0 {
			// Full size still resting — "open" already published from REST response.
			return
		}
		// Partial fill: some quantity filled, order still resting.
		sendOrderEnv(ctx, m.send, m.buildUpdate(ao.baseTopic, ao.orig, "partial", filledAmt, 0))

	case wo.Status == "in-progress", wo.Status == "pending":
		// Transient states — wait for terminal status.

	default:
		log.Printf("lighter: unhandled order status %q for cloid=%d", wo.Status, wo.ClientOrderIndex)
	}
}

func (m *orderManager) buildUpdate(baseTopic string, orig OrderPayload, status string, qty, avgPx float64, meta ...map[string]any) *Envelope {
	p := orig
	p.Status = status
	p.Qty = qty
	p.OrigQty = orig.Qty
	if avgPx > 0 {
		p.Price = avgPx
	}
	if len(meta) > 0 {
		p.Meta = meta[0]
	}
	switch status {
	case "open":
		p.FilledQty = 0
		p.LeavesQty = 0
	case "partial":
		p.FilledQty = qty
		p.LeavesQty = orig.Qty - qty
	case "filled":
		p.FilledQty = orig.Qty
		p.LeavesQty = 0
	case "cancelled":
		p.FilledQty = orig.Qty - qty
		p.LeavesQty = qty
	}
	suffix := map[string]string{
		"filled":    "filled",
		"cancelled": "cancelled",
		"open":      "open",
		"partial":   "filled", // partial fills share the filled topic suffix
	}[status]
	if suffix == "" {
		suffix = "open"
	}
	payload, _ := json.Marshal(p)
	return &Envelope{
		ID:      xid.New().String(),
		Type:    TypeOrder,
		Version: "1.1",
		TS:      time.Now().UnixNano(),
		Source:  m.cfg.Name,
		Topic:   baseTopic + "." + suffix,
		Durable: true,
		Payload: json.RawMessage(payload),
	}
}

func (m *orderManager) buildRelaying(baseTopic string, orig OrderPayload, meta map[string]any) *Envelope {
	p := orig
	p.Status = "relaying"
	p.OrigQty = orig.Qty
	p.Meta = meta
	payload, _ := json.Marshal(p)
	return &Envelope{
		ID:      xid.New().String(),
		Type:    TypeOrder,
		Version: "1.1",
		TS:      time.Now().UnixNano(),
		Source:  m.cfg.Name,
		Topic:   baseTopic + ".relaying",
		Durable: true,
		Payload: json.RawMessage(payload),
	}
}

func (m *orderManager) buildException(baseTopic string, orig OrderPayload, meta map[string]any) *Envelope {
	p := orig
	p.Status = "exception"
	p.OrigQty = orig.Qty
	p.Meta = meta
	payload, _ := json.Marshal(p)
	return &Envelope{
		ID:      xid.New().String(),
		Type:    TypeOrder,
		Version: "1.1",
		TS:      time.Now().UnixNano(),
		Source:  m.cfg.Name,
		Topic:   baseTopic + ".exception",
		Durable: true,
		Payload: json.RawMessage(payload),
	}
}

// signedQty converts a PositionPayload's side/size into a single signed
// value (positive = long, negative = short, 0 = flat) for storage in
// orderManager.positions.
func signedQty(side string, size float64) float64 {
	switch side {
	case "short":
		return -size
	case "flat":
		return 0
	default:
		return size
	}
}

// checkReduceOnly returns a rejection message if p is a reduce_only order
// this account's last-known position can't support (flat, or the wrong
// side) — "" means proceed. Best-effort: relies on the last position
// snapshot received over the account_all WS feed, which can lag the
// exchange's true state by up to one update cycle. Deliberately fails open
// (returns "") when the symbol has no entry at all — e.g. right after
// connector startup, before the first position snapshot arrives — since
// rejecting a legitimately valid reduce_only order in that narrow window
// would be a regression; the exchange still enforces reduce_only on its own
// as a backstop either way.
func (m *orderManager) checkReduceOnly(p OrderPayload) string {
	if !p.ReduceOnly {
		return ""
	}
	v, ok := m.positions.Load(p.Symbol)
	if !ok {
		return ""
	}
	qty := v.(float64)
	switch {
	case qty == 0:
		return fmt.Sprintf("reduce_only rejected: no open position on %s to reduce", p.Symbol)
	case p.Side == "sell" && qty < 0:
		return fmt.Sprintf("reduce_only rejected: position on %s is already short, a sell would increase it", p.Symbol)
	case p.Side == "buy" && qty > 0:
		return fmt.Sprintf("reduce_only rejected: position on %s is already long, a buy would increase it", p.Symbol)
	}
	return ""
}

// syncOrder queries Lighter REST for the current status of an order and
// publishes the corresponding lifecycle event. Runs in its own goroutine.
func (m *orderManager) syncOrder(ctx context.Context, baseTopic string, p OrderPayload) {
	// cloid is stored by the "relaying" and "open" events.
	// JSON numbers unmarshal as float64; absent or wrong type means no sync is possible.
	cloidRaw, _ := p.Meta["cloid"]
	cloidF, ok := cloidRaw.(float64)
	if !ok || cloidF == 0 {
		sendOrderEnv(ctx, m.send, m.buildException(baseTopic, p, map[string]any{
			"action":  "sync",
			"message": "no cloid in meta — cannot sync without cloid",
		}))
		return
	}
	cloid := int64(cloidF)

	market, err := m.cfg.marketBySymbol(p.Symbol)
	if err != nil {
		sendOrderEnv(ctx, m.send, m.buildException(baseTopic, p, map[string]any{
			"action": "sync", "message": err.Error(),
		}))
		return
	}

	log.Printf("lighter: sync query order=%s cloid=%d", p.OrderID, cloid)
	order, err := m.exchange.queryOrderByCloid(ctx, m.accountIndex, market.MarketIndex, cloid)
	if err != nil {
		sendOrderEnv(ctx, m.send, m.buildException(baseTopic, p, map[string]any{
			"action": "sync", "message": err.Error(),
		}))
		return
	}
	m.resolveVenueOrder(ctx, baseTopic, p, cloid, order, "sync")
}

// sendOrderEnv delivers a durable order lifecycle envelope without dropping.
// Unlike sendMarketEnv, order events must never be lost.
func sendOrderEnv(ctx context.Context, ch chan<- *Envelope, env *Envelope) {
	select {
	case ch <- env:
	case <-ctx.Done():
	}
}
