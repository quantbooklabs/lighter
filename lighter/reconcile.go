package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
)

// fetchOpenOrderIDs POSTs to /orders/open and returns the order_ids Quantbook
// currently believes are open for baseTopic — the sequencer's authoritative
// live open-orders index, immune to the
// 500-event-per-topic replay-window truncation replayTopic (fees.go) is
// subject to. Mirrors replayTopic's request/auth shape.
func fetchOpenOrderIDs(ctx context.Context, quantbookWSURL, quantbookAPIKey, baseTopic string) ([]string, error) {
	body, _ := json.Marshal(map[string]any{"topic": baseTopic})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, quantbookHTTPBase(quantbookWSURL)+"/orders/open", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if quantbookAPIKey != "" {
		req.Header.Set("Authorization", "Bearer "+quantbookAPIKey)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		errBody, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("orders/open %s: status %d: %s", baseTopic, resp.StatusCode, strings.TrimSpace(string(errBody)))
	}

	var ids []string
	if err := json.NewDecoder(resp.Body).Decode(&ids); err != nil {
		return nil, err
	}
	return ids, nil
}

// fetchOrderHistory POSTs to /orders/replay and returns one order's full
// lifecycle, already in strict server-assigned seq order — unlike
// replayTopic, no per-topic merging is needed since the sequencer indexes an
// order's history globally by order_id.
func fetchOrderHistory(ctx context.Context, quantbookWSURL, quantbookAPIKey, orderID string) ([]*Envelope, error) {
	body, _ := json.Marshal(map[string]any{"order_id": orderID})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, quantbookHTTPBase(quantbookWSURL)+"/orders/replay", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if quantbookAPIKey != "" {
		req.Header.Set("Authorization", "Bearer "+quantbookAPIKey)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		errBody, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("orders/replay %s: status %d: %s", orderID, resp.StatusCode, strings.TrimSpace(string(errBody)))
	}

	var results []*Envelope
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var env Envelope
		if json.Unmarshal([]byte(line), &env) == nil {
			results = append(results, &env)
		}
	}
	return results, sc.Err()
}

// latestOrderState reduces one order's full lifecycle history (from
// fetchOrderHistory, already in seq order) to the payload of its most recent
// event, plus the cloid recorded on it. Searches every event for cloid
// rather than trusting only the latest one — a later event (e.g. an
// exception) can carry different/absent meta than the "relaying"/"open"
// event that originally recorded it, same reasoning as the identical
// fallback in terminal/src/lib/LadderPanel.svelte's syncOrder. ok is false
// only when events is empty or its last entry fails to decode.
func latestOrderState(events []*Envelope) (p OrderPayload, cloid int64, ok bool) {
	if len(events) == 0 {
		return OrderPayload{}, 0, false
	}
	if err := json.Unmarshal(events[len(events)-1].Payload, &p); err != nil {
		return OrderPayload{}, 0, false
	}
	for _, env := range events {
		var ep OrderPayload
		if json.Unmarshal(env.Payload, &ep) != nil {
			continue
		}
		if raw, exists := ep.Meta["cloid"]; exists {
			if cf, isFloat := raw.(float64); isFloat && cf != 0 {
				cloid = int64(cf)
				break
			}
		}
	}
	return p, cloid, true
}

// resolveVenueOrder applies the venue's ground truth for one order — shared
// between the manual ".sync" request path (syncOrder, orders.go: one order
// queried on demand, in direct response to a user action) and startup
// reconciliation (reconcileOpenOrders, below: N orders resolved against one
// bulk-fetched venue snapshot, with nothing the caller is waiting on).
// order is nil when cloid was not found on the venue at all (checked across
// both the active and inactive order lists) — a real restOrder's Status is
// never empty, so nil unambiguously means "not found" rather than
// overloading a zero-value Status.
//
// source labels which path triggered this ("sync" or "reconcile") and is
// stamped into the published envelope's meta (matching the existing
// "source": "sync" convention) so the order timeline shows which mechanism
// resolved it. It also gates one behavioral difference: on the "still open"
// outcome, "sync" always publishes a fresh "open" confirmation back (the
// user clicked Sync and expects a response), while "reconcile" only
// re-registers the in-memory tracking maps silently — Quantbook's own state is
// already "open" for every order reconcileOpenOrders considers (that's why
// it was a candidate), so publishing there too would mint a redundant seq
// entry into the order's history on every single service restart.
func (m *orderManager) resolveVenueOrder(ctx context.Context, baseTopic string, p OrderPayload, cloid int64, order *restOrder, source string) {
	orig := p
	orig.Status = "new"

	if order == nil {
		sendOrderEnv(ctx, m.send, m.buildException(baseTopic, orig, map[string]any{
			"action":  source,
			"message": "order not found on exchange — may have expired or service restarted",
		}))
		return
	}

	log.Printf("lighter: %s order=%s cloid=%d status=%s", source, p.OrderID, cloid, order.Status)

	filledAmt, _ := strconv.ParseFloat(order.FilledBaseAmount, 64)
	fillPrice, _ := strconv.ParseFloat(order.Price, 64)

	switch {
	case order.Status == "open":
		// Re-register tracking maps — after a restart these are empty even
		// though the order is confirmed still live on the exchange, so a
		// subsequent cancel/reprice/resize must not fail as "not tracked".
		ao := &activeOrder{baseTopic: baseTopic, orig: orig, cloid: cloid}
		m.orderMap.Store(cloid, ao)
		m.cloidMap.Store(p.OrderID, cloid)
		if source == "sync" {
			sendOrderEnv(ctx, m.send, m.buildUpdate(baseTopic, orig, "open", orig.Qty, 0, map[string]any{
				"cloid": cloid, "source": source,
			}))
		}
	case order.Status == "filled":
		m.orderMap.Delete(cloid)
		m.cloidMap.Delete(p.OrderID)
		sendOrderEnv(ctx, m.send, m.buildUpdate(baseTopic, orig, "filled", filledAmt, fillPrice, map[string]any{
			"source": source,
		}))
	case strings.HasPrefix(order.Status, "canceled"):
		m.orderMap.Delete(cloid)
		m.cloidMap.Delete(p.OrderID)
		initialAmt, _ := strconv.ParseFloat(order.InitialBaseAmount, 64)
		remainingAmt := initialAmt - filledAmt
		sendOrderEnv(ctx, m.send, m.buildUpdate(baseTopic, orig, "cancelled", remainingAmt, 0, map[string]any{
			"source": source, "cancel_reason": order.Status,
		}))
	default:
		sendOrderEnv(ctx, m.send, m.buildException(baseTopic, orig, map[string]any{
			"action": source, "message": "unhandled status: " + order.Status,
		}))
	}
}

// reconcileOpenOrders reconciles one route's Quantbook-believed-open orders
// against Lighter's actual live order state. Runs once at startup (see
// main.go), after routes are seeded and before this account's orderManager
// has processed any live traffic — orderMap/cloidMap start empty on every
// process start even though orders may genuinely still be resting (or may
// have already filled/cancelled) on the venue while this connector was down.
// This is the direct fix for orders that show open in Quantbook long after they
// actually filled on the venue.
func (m *orderManager) reconcileOpenOrders(ctx context.Context, rc RouteConfig) {
	market, err := m.cfg.marketBySymbol(rc.Symbol)
	if err != nil {
		log.Printf("lighter: reconcile %s: %v", rc.Topics.Order, err)
		return
	}

	openIDs, err := fetchOpenOrderIDs(ctx, m.cfg.QuantbookWSURL, m.cfg.QuantbookAPIKey, rc.Topics.Order)
	if err != nil {
		log.Printf("lighter: reconcile %s: fetch open orders: %v", rc.Topics.Order, err)
		return
	}
	if len(openIDs) == 0 {
		return
	}

	token, err := m.exchange.signer.authToken()
	if err != nil {
		log.Printf("lighter: reconcile %s: auth token: %v", rc.Topics.Order, err)
		return
	}
	// Both lists are bulk-fetched once, unfiltered — getOrders' cloid
	// filtering (queryOrderByCloid) is applied client-side, not by the venue
	// — cheaper than one REST round trip per Quantbook-believed-open order.
	active, err := m.exchange.getOrders(ctx, "/api/v1/accountActiveOrders", m.accountIndex, market.MarketIndex, token)
	if err != nil {
		log.Printf("lighter: reconcile %s: active orders: %v", rc.Topics.Order, err)
		return
	}
	inactive, err := m.exchange.getOrders(ctx, "/api/v1/accountInactiveOrders", m.accountIndex, market.MarketIndex, token)
	if err != nil {
		log.Printf("lighter: reconcile %s: inactive orders: %v", rc.Topics.Order, err)
		return
	}
	byCloid := make(map[int64]*restOrder, len(active)+len(inactive))
	for i := range inactive {
		byCloid[inactive[i].ClientOrderIndex] = &inactive[i]
	}
	for i := range active {
		byCloid[active[i].ClientOrderIndex] = &active[i] // active takes priority over any stale inactive entry
	}

	log.Printf("lighter: reconcile %s: %d Quantbook-open order(s) against %d active + %d inactive venue order(s)",
		rc.Topics.Order, len(openIDs), len(active), len(inactive))

	for _, orderID := range openIDs {
		events, err := fetchOrderHistory(ctx, m.cfg.QuantbookWSURL, m.cfg.QuantbookAPIKey, orderID)
		if err != nil {
			log.Printf("lighter: reconcile order=%s: fetch history: %v", orderID, err)
			continue
		}
		p, cloid, ok := latestOrderState(events)
		if !ok {
			log.Printf("lighter: reconcile order=%s: no history found", orderID)
			continue
		}
		if cloid == 0 {
			log.Printf("lighter: reconcile order=%s: no cloid on record — cannot correlate to a venue order, skipping", orderID)
			continue
		}
		// Venue-open orders whose cloid never appears here (because no
		// Quantbook-believed-open order_id claims it) are deliberately never
		// visited — an uncorrelatable venue order (e.g. one placed manually
		// straight on the exchange) is left alone rather than guessed at.
		m.resolveVenueOrder(ctx, rc.Topics.Order, p, cloid, byCloid[cloid], "reconcile")
	}
}
