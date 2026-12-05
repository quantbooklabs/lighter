package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/rs/xid"
)

// routeSet is a concurrent-safe set of RouteConfigs keyed by route_id.
type routeSet struct {
	mu     sync.RWMutex
	routes map[string]RouteConfig
}

func newRouteSet() *routeSet {
	return &routeSet{routes: make(map[string]RouteConfig)}
}

func (rs *routeSet) set(rc RouteConfig) {
	rs.mu.Lock()
	rs.routes[rc.RouteID] = rc
	rs.mu.Unlock()
}

func (rs *routeSet) delete(routeID string) {
	rs.mu.Lock()
	delete(rs.routes, routeID)
	rs.mu.Unlock()
}

func (rs *routeSet) snapshot() []RouteConfig {
	rs.mu.RLock()
	defer rs.mu.RUnlock()
	out := make([]RouteConfig, 0, len(rs.routes))
	for _, rc := range rs.routes {
		out = append(out, rc)
	}
	return out
}

// publishPositions publishes a position envelope on position.<venue>.<route_id>.<symbol>
// for each route in rs whose symbol matches the position, and returns the
// payload sent for each symbol so the caller can fold it into its
// last-known-state map for republishPositionState. ledger supplies each
// symbol's real fee paid (see orderManager.ledger) — attached here so it
// travels with the payload into both the wire envelope and state (from which
// buildAccountPayload later sums AccountPayload.TotalFee).
func publishPositions(ctx context.Context, cfg *Config, rs *routeSet, positions map[string]wsAccountPosition, ledger map[string]float64, send chan<- *Envelope) map[string]*PositionPayload {
	published := make(map[string]*PositionPayload)
	if len(positions) == 0 {
		return published
	}
	routes := rs.snapshot()
	if len(routes) == 0 {
		log.Printf("positions: account_all received but routeSet empty — positions will not be published")
		return published
	}

	byMarket := make(map[int16]*MarketConfig, len(cfg.Markets))
	for i := range cfg.Markets {
		byMarket[cfg.Markets[i].MarketIndex] = &cfg.Markets[i]
	}

	for key, p := range positions {
		// Market ID comes from the map key, not the value object (Lighter omits it from values).
		mid, err := strconv.ParseInt(key, 10, 16)
		if err != nil {
			continue
		}
		market, ok := byMarket[int16(mid)]
		if !ok {
			continue
		}

		size, err := strconv.ParseFloat(p.Position, 64)
		if err != nil || size == 0 {
			continue
		}

		side := "long"
		if p.Sign < 0 {
			side = "short"
		} else if p.Sign == 0 {
			side = "flat"
		}

		payload := &PositionPayload{
			Symbol: market.Symbol,
			Side:   side,
			Size:   math.Abs(size),
		}
		payload.EntryPrice, _ = strconv.ParseFloat(p.AvgEntryPrice, 64)
		payload.UnrealizedPnL, _ = strconv.ParseFloat(p.UnrealizedPnl, 64)
		payload.LiqPrice, _ = strconv.ParseFloat(p.LiquidationPrice, 64)
		payload.Margin, _ = strconv.ParseFloat(p.AllocatedMargin, 64)
		if p.TotalFundingPaidOut != nil {
			payload.Funding, _ = strconv.ParseFloat(*p.TotalFundingPaidOut, 64)
		}
		if posVal, err := strconv.ParseFloat(p.PositionValue, 64); err == nil && size != 0 {
			payload.MarkPrice = posVal / size
		}
		payload.Fee = ledger[market.Symbol]
		if rc, ok := firstRouteForSymbol(routes, market.Symbol); ok {
			payload.FeePercent = rc.TakerFeePercent
		}

		published[market.Symbol] = payload
		publishOnePosition(ctx, cfg, routes, market.Symbol, payload, send)
	}
	return published
}

// publishFlatPosition publishes a flat position envelope for symbol and
// returns the payload sent, so the caller can fold it into its
// last-known-state map for republishPositionState.
func publishFlatPosition(ctx context.Context, cfg *Config, rs *routeSet, symbol string, send chan<- *Envelope) *PositionPayload {
	payload := &PositionPayload{Symbol: symbol, Side: "flat"}
	publishOnePosition(ctx, cfg, rs.snapshot(), symbol, payload, send)
	return payload
}

// publishOnePosition marshals and sends payload on position.<venue>.<route_id>.<symbol>
// for every route in routes whose symbol matches. Uses the guaranteed-delivery
// send (sendOrderEnv) rather than a best-effort drop — a lost flat update in
// particular leaves the UI with no way to learn a position closed, since
// nothing else re-derives that state (see republishPositionState). Marshals
// per-route (rather than once, reused across routes) because FeePercent is
// matched-route-specific — two routes on the same symbol can carry different
// configured fee rates.
func publishOnePosition(ctx context.Context, cfg *Config, routes []RouteConfig, symbol string, payload *PositionPayload, send chan<- *Envelope) {
	for _, rc := range routes {
		if rc.Symbol != symbol {
			continue
		}
		p := *payload
		p.FeePercent = rc.TakerFeePercent
		raw, _ := json.Marshal(p)
		env := &Envelope{
			ID:      xid.New().String(),
			Type:    TypePosition,
			Version: "1.1",
			TS:      time.Now().UnixNano(),
			Source:  cfg.Name,
			Topic:   fmt.Sprintf("position.%s.%s.%s", cfg.Venue, rc.RouteID, symbol),
			Payload: json.RawMessage(raw),
		}
		sendOrderEnv(ctx, send, env)
	}
}

// firstRouteForSymbol returns the first route in routes matching symbol, for
// use where a single representative FeePercent is needed outside a per-route
// loop (e.g. the payload cached into state/passed to buildAccountPayload).
// When more than one route configures a different fee_percent for the same
// symbol, this is an accepted, documented ambiguity — first match wins.
func firstRouteForSymbol(routes []RouteConfig, symbol string) (RouteConfig, bool) {
	for _, rc := range routes {
		if rc.Symbol == symbol {
			return rc, true
		}
	}
	return RouteConfig{}, false
}

// republishPositionState resends the last known payload (open or flat) for
// every tracked symbol. Position updates are delivered
// live only, to whichever clients are subscribed at publish time — a client
// that's disconnected right then (e.g. a laptop woken from standby) misses
// that update permanently, since nothing else ever repeats it, and is left
// showing a stale position indefinitely. Called on the same ticker as the
// account heartbeat in runFillListener so any such gap is closed within one
// interval of reconnecting.
func republishPositionState(ctx context.Context, cfg *Config, rs *routeSet, state map[string]*PositionPayload, send chan<- *Envelope) {
	if len(state) == 0 {
		return
	}
	routes := rs.snapshot()
	if len(routes) == 0 {
		return
	}
	for symbol, payload := range state {
		publishOnePosition(ctx, cfg, routes, symbol, payload, send)
	}
}

// runRoutesManager seeds per-account route sets from the Quantbook HTTP API on
// startup, then watches the changes feed and applies deltas as they arrive.
// feeSeedChs/seededSymbols let it also trigger replay-based fee-ledger
// seeding (see seedFeeLedgerForSymbol) for any account/symbol pair not
// already seeded at startup — e.g. a route created after this process
// started. Both maps are exclusively owned by this goroutine after main.go
// hands them off.
func runRoutesManager(ctx context.Context, cfg *Config, routeSets map[string]*routeSet, feeSeedChs map[string]chan feeDelta, seededSymbols map[string]map[string]bool, accountExchanges map[string]*exchangeClient, accountIndices map[string]int64, conn *lighterConn) {
	if err := seedRoutes(ctx, cfg, routeSets); err != nil {
		log.Printf("positions: seed failed: %v", err)
	}
	for {
		select {
		case <-ctx.Done():
			return
		case env, ok := <-conn.changesCh:
			if !ok {
				return
			}
			var cp ChangesPayload
			if json.Unmarshal(env.Payload, &cp) != nil {
				continue
			}
			var rc RouteConfig
			if json.Unmarshal(cp.Data, &rc) != nil {
				continue
			}
			if rc.Venue != cfg.Venue {
				continue
			}
			rs, ok := routeSets[rc.AccountID]
			if !ok {
				continue
			}
			if cp.Deleted {
				rs.delete(rc.RouteID)
				log.Printf("positions: route %s removed (account %s)", rc.RouteID, rc.AccountID)
				continue
			}
			rs.set(rc)
			log.Printf("positions: route %s added/updated (account %s)", rc.RouteID, rc.AccountID)

			seeded := seededSymbols[rc.AccountID]
			if seeded == nil {
				seeded = make(map[string]bool)
				seededSymbols[rc.AccountID] = seeded
			}
			if seeded[rc.Symbol] {
				continue
			}
			seeded[rc.Symbol] = true
			feeSeedCh, ok := feeSeedChs[rc.AccountID]
			if !ok {
				continue
			}
			exchange := accountExchanges[rc.AccountID]
			accountIndex := accountIndices[rc.AccountID]
			market, err := cfg.marketBySymbol(rc.Symbol)
			if err != nil {
				log.Printf("positions: fee ledger seed for account=%s symbol=%s: %v", rc.AccountID, rc.Symbol, err)
				continue
			}
			go func(rc RouteConfig) {
				sctx, cancel := context.WithTimeout(ctx, 5*time.Second)
				defer cancel()
				val, err := seedFeeLedgerForSymbol(sctx, cfg, rc, exchange, accountIndex, market.MarketIndex)
				if err != nil {
					log.Printf("positions: fee ledger seed for account=%s symbol=%s: %v", rc.AccountID, rc.Symbol, err)
					return
				}
				select {
				case feeSeedCh <- feeDelta{symbol: rc.Symbol, delta: val}:
				case <-ctx.Done():
				}
			}(rc)
		}
	}
}

// seedRoutes fetches all routes from the Quantbook HTTP API and populates routeSets.
func seedRoutes(ctx context.Context, cfg *Config, routeSets map[string]*routeSet) error {
	req, err := http.NewRequestWithContext(ctx, "GET", quantbookHTTPBase(cfg.QuantbookWSURL)+"/routes", nil)
	if err != nil {
		return err
	}
	// Same bearer auth as the WS dial (APIKeyHeader, conn.go) — a
	// Quantbook server with API-key/session auth enabled otherwise 401s this
	// request, and routeSet stays permanently empty.
	if cfg.QuantbookAPIKey != "" {
		req.Header.Set("Authorization", "Bearer "+cfg.QuantbookAPIKey)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	var routes []RouteConfig
	if err := json.NewDecoder(resp.Body).Decode(&routes); err != nil {
		return err
	}
	for _, rc := range routes {
		if rc.Venue != cfg.Venue {
			continue
		}
		rs, ok := routeSets[rc.AccountID]
		if !ok {
			continue
		}
		rs.set(rc)
		log.Printf("positions: seeded route %s → account %s", rc.RouteID, rc.AccountID)
	}
	return nil
}

// quantbookHTTPBase derives the HTTP base URL from the Quantbook WebSocket URL.
// "ws://host:port/ws" → "http://host:port"
func quantbookHTTPBase(wsURL string) string {
	u, err := url.Parse(wsURL)
	if err != nil {
		return ""
	}
	switch u.Scheme {
	case "ws":
		u.Scheme = "http"
	case "wss":
		u.Scheme = "https"
	}
	u.Path = ""
	u.RawQuery = ""
	return u.String()
}
