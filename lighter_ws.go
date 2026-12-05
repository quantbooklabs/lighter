package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"strconv"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// venueStatusRepublishInterval is how often the current venue-WS status is
// re-published even without a transition, so a browser tab that (re)connects
// mid-outage converges on the true state quickly instead of waiting
// indefinitely for the next connect/disconnect edge — same rationale as
// accountLiveResyncInterval in orders.go.
const venueStatusRepublishInterval = 10 * time.Second

const lighterReadTimeout = 30 * time.Second

// lighterKeepaliveInterval: the venue drops clients that send no frame for 2 minutes.
const lighterKeepaliveInterval = 30 * time.Second

// lighterLevel is a single price level in the order book (Lighter uses string decimals).
type lighterLevel struct {
	Price string `json:"price"`
	Size  string `json:"size"`
}

// lighterBookUpdate carries either a full snapshot (subscribed/order_book) or an
// incremental update (update/order_book) for one market. The receiver merges it
// into a localBook using mergeBook.
type lighterBookUpdate struct {
	MarketIndex int
	IsSnapshot  bool
	Offset      int64
	Asks        []lighterLevel
	Bids        []lighterLevel
}

// localBook is the live merged order book for one market.
type localBook struct {
	mu         sync.Mutex
	asks       []lighterLevel
	bids       []lighterLevel
	lastOffset int64
}

// mergeBook applies an update to book. A snapshot (sent by the server on every
// subscribe, i.e. every reconnect) replaces both sides wholesale — merging it
// into the previous connection's book would retain levels that changed while
// disconnected, eventually crossing the book. Deltas with a non-increasing
// offset are skipped as duplicates/stale; levels with zero size are removed.
func mergeBook(book *localBook, update lighterBookUpdate) {
	book.mu.Lock()
	defer book.mu.Unlock()
	if update.IsSnapshot {
		book.asks = filterNonZero(update.Asks)
		book.bids = filterNonZero(update.Bids)
		book.lastOffset = update.Offset
		return
	}
	if update.Offset != 0 && book.lastOffset != 0 && update.Offset <= book.lastOffset {
		return
	}
	if update.Offset != 0 {
		book.lastOffset = update.Offset
	}
	book.asks = mergeSide(book.asks, update.Asks)
	book.bids = mergeSide(book.bids, update.Bids)
}

// filterNonZero returns the levels with a parseable, non-zero size.
func filterNonZero(levels []lighterLevel) []lighterLevel {
	out := make([]lighterLevel, 0, len(levels))
	for _, l := range levels {
		size, err := strconv.ParseFloat(l.Size, 64)
		if err != nil || size == 0 {
			continue
		}
		out = append(out, l)
	}
	return out
}

func mergeSide(existing, updates []lighterLevel) []lighterLevel {
	for _, u := range updates {
		// Compare the parsed value, not the raw string — Lighter's zero-size
		// notation varies by market decimal precision ("0", "0.0", "0.00000000",
		// ...), and matching only the two hardcoded forms left mismatched zero
		// updates falling into the "set size" branch below instead of being
		// removed, leaving zombie zero-size levels in the book permanently.
		size, err := strconv.ParseFloat(u.Size, 64)
		isZero := err == nil && size == 0
		found := false
		for i, e := range existing {
			if e.Price == u.Price {
				found = true
				if isZero {
					existing = append(existing[:i], existing[i+1:]...)
				} else {
					existing[i].Size = u.Size
				}
				break
			}
		}
		if !found && !isZero {
			existing = append(existing, u)
		}
	}
	return existing
}

// bestBidAsk returns the best bid and ask prices from the local book as floats.
// Returns zeros if the book is empty on either side.
func (b *localBook) bestBidAsk() (bid, ask float64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	bestPrice := func(levels []lighterLevel, wantMax bool) float64 {
		var best float64
		first := true
		for _, l := range levels {
			p, err := strconv.ParseFloat(l.Price, 64)
			if err != nil {
				continue
			}
			if first || (wantMax && p > best) || (!wantMax && p < best) {
				best = p
				first = false
			}
		}
		return best
	}
	return bestPrice(b.bids, true), bestPrice(b.asks, false)
}

// snapshot returns a point-in-time copy of the book levels.
func (b *localBook) snapshot() (asks, bids []lighterLevel) {
	b.mu.Lock()
	defer b.mu.Unlock()
	a := make([]lighterLevel, len(b.asks))
	copy(a, b.asks)
	bd := make([]lighterLevel, len(b.bids))
	copy(bd, b.bids)
	return a, bd
}

// bookSub pairs a market index with its shared book and dirty-notification
// channel. Updates are merged into book on the read goroutine — an incremental
// feed cannot tolerate dropped deltas — and notify only signals "book changed",
// so a full notify buffer is safe to skip.
type bookSub struct {
	marketIndex int
	book        *localBook
	notify      chan<- struct{}
}

// accountSub pairs an account index with its raw-message channel.
type accountSub struct {
	accountIndex int64
	ch           chan<- json.RawMessage
}

// marketStatsState holds the latest live mark price for one market, updated
// directly on the WS read goroutine by dispatchMarketStats (same pattern as
// localBook, but with nothing to merge — each update fully replaces the
// price). Read by every account's orderManager on the liveResync tick (see
// refreshMarkPrices in orders.go) so position/account UnrealizedPnL tracks
// Lighter's own official mark price instead of freezing between account_all
// pushes, which only fire on trade/order events, not on price movement.
type marketStatsState struct {
	mu        sync.Mutex
	markPrice float64

	// Funding context from the same market_stats push: the rate for the
	// upcoming settlement and the index price funding is charged against.
	fundingRate float64
	indexPrice  float64
	hasFunding  bool
}

func (s *marketStatsState) setFunding(rate, index float64) {
	s.mu.Lock()
	s.fundingRate, s.indexPrice, s.hasFunding = rate, index, true
	s.mu.Unlock()
}

func (s *marketStatsState) getFunding() (rate, index float64, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.fundingRate, s.indexPrice, s.hasFunding
}

func (s *marketStatsState) set(mark float64) {
	s.mu.Lock()
	s.markPrice = mark
	s.mu.Unlock()
}

func (s *marketStatsState) get() float64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.markPrice
}

// marketStatsSub pairs a market index with its shared live-stats state.
type marketStatsSub struct {
	marketIndex int
	stats       *marketStatsState
}

// lighterWS manages the Lighter WebSocket connection with automatic reconnect.
// Register subscriptions before calling run; they are replayed on every reconnect.
type lighterWS struct {
	cfg             *Config
	send            chan<- *Envelope
	bookSubs        []bookSub
	accountSubs     []accountSub
	statsSubs       []accountSub
	marketStatsSubs []marketStatsSub

	writeMu sync.Mutex
	conn    *websocket.Conn

	statusMu    sync.Mutex
	status      string
	statusSince int64
}

func newLighterWS(cfg *Config, send chan<- *Envelope) *lighterWS {
	return &lighterWS{cfg: cfg, send: send}
}

// publishStatus reports a venue-WS status transition on
// changes.service.<venue>.venue_status (see NewVenueStatusEvent).
// A no-op if status hasn't actually changed, so a stuck reconnect loop
// doesn't spam the topic.
func (w *lighterWS) publishStatus(ctx context.Context, status string) {
	w.statusMu.Lock()
	if w.status == status {
		w.statusMu.Unlock()
		return
	}
	w.status = status
	w.statusSince = time.Now().UnixNano()
	since := w.statusSince
	w.statusMu.Unlock()
	w.sendStatusEnvelope(ctx, status, since)
}

// republishStatus re-sends the current status unconditionally — used by the
// periodic safety-net tick so a client that missed the last transition
// converges without waiting for the next one.
func (w *lighterWS) republishStatus(ctx context.Context) {
	w.statusMu.Lock()
	status, since := w.status, w.statusSince
	w.statusMu.Unlock()
	if status == "" {
		return
	}
	w.sendStatusEnvelope(ctx, status, since)
}

func (w *lighterWS) sendStatusEnvelope(ctx context.Context, status string, since int64) {
	if w.send == nil {
		return
	}
	env := NewVenueStatusEvent(w.cfg.Name, w.cfg.Venue, status, since)
	sendOrderEnv(ctx, w.send, env)
}

// runStatusRepublisher periodically re-announces the current venue-WS
// status. Blocks until ctx is cancelled.
func (w *lighterWS) runStatusRepublisher(ctx context.Context) {
	ticker := time.NewTicker(venueStatusRepublishInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			w.republishStatus(ctx)
		case <-ctx.Done():
			return
		}
	}
}

// subscribeOrderBook registers the shared book that receives merged updates for
// marketIndex plus a channel notified after each merge. Must be called before run.
func (w *lighterWS) subscribeOrderBook(marketIndex int, book *localBook, notify chan<- struct{}) {
	w.bookSubs = append(w.bookSubs, bookSub{marketIndex: marketIndex, book: book, notify: notify})
}

// subscribeAccount registers a channel that receives raw account_all JSON for accountIndex.
// Must be called before run. Multiple accounts may be registered.
func (w *lighterWS) subscribeAccount(accountIndex int64, ch chan<- json.RawMessage) {
	w.accountSubs = append(w.accountSubs, accountSub{accountIndex: accountIndex, ch: ch})
}

// subscribeUserStats registers a channel that receives raw user_stats JSON for
// accountIndex — Lighter's account-level equity/collateral/margin channel,
// distinct from account_all (which only carries orders/trades/positions).
// Must be called before run. Multiple accounts may be registered.
func (w *lighterWS) subscribeUserStats(accountIndex int64, ch chan<- json.RawMessage) {
	w.statsSubs = append(w.statsSubs, accountSub{accountIndex: accountIndex, ch: ch})
}

// subscribeMarketStats registers the shared marketStatsState that receives the
// live mark price for marketIndex — Lighter's official market_stats channel
// (index/mark/mid price, funding rate). Must be called before run. One
// subscription per market covers every account trading it.
func (w *lighterWS) subscribeMarketStats(marketIndex int, stats *marketStatsState) {
	w.marketStatsSubs = append(w.marketStatsSubs, marketStatsSub{marketIndex: marketIndex, stats: stats})
}

// run is the reconnect loop. Blocks until ctx is cancelled.
func (w *lighterWS) run(ctx context.Context) {
	w.publishStatus(ctx, VenueStatusReconnecting)
	go w.runStatusRepublisher(ctx)
	backoff := w.cfg.ReconnectBaseMs
	for {
		if ctx.Err() != nil {
			return
		}
		start := time.Now()
		if err := w.connect(ctx); err != nil && ctx.Err() == nil {
			log.Printf("lighter_ws: %v — reconnecting in %dms", err, backoff)
			w.publishStatus(ctx, VenueStatusReconnecting)
		}
		if ctx.Err() != nil {
			return
		}
		if time.Since(start) > 10*time.Second {
			backoff = w.cfg.ReconnectBaseMs
		}
		ms := int(float64(backoff) * (0.9 + 0.2*rand.Float64()))
		select {
		case <-time.After(time.Duration(ms) * time.Millisecond):
		case <-ctx.Done():
			return
		}
		if backoff*2 < w.cfg.ReconnectMaxMs {
			backoff *= 2
		} else {
			backoff = w.cfg.ReconnectMaxMs
		}
	}
}

// connect manages one connection lifetime: dial, wait for connected, subscribe,
// read until error or ctx cancellation.
func (w *lighterWS) connect(ctx context.Context) error {
	conn, _, err := websocket.DefaultDialer.DialContext(ctx, w.cfg.LighterWSURL, nil)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}

	w.writeMu.Lock()
	w.conn = conn
	w.writeMu.Unlock()

	defer func() {
		w.writeMu.Lock()
		w.conn = nil
		w.writeMu.Unlock()
		conn.Close()
	}()

	go func() { <-ctx.Done(); conn.Close() }()

	// Lighter closes connections that send no frame for 2 minutes, so send a
	// WebSocket ping well inside that window for this connection's lifetime.
	stopKeepalive := make(chan struct{})
	defer close(stopKeepalive)
	go func() {
		t := time.NewTicker(lighterKeepaliveInterval)
		defer t.Stop()
		for {
			select {
			case <-stopKeepalive:
				return
			case <-ctx.Done():
				return
			case <-t.C:
				w.writeMu.Lock()
				err := conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(5*time.Second))
				w.writeMu.Unlock()
				if err != nil {
					conn.Close() // unblocks readPump so we reconnect
					return
				}
			}
		}
	}()

	return w.readPump(ctx, conn)
}

// resubscribeAll sends all registered subscriptions on the current connection.
// Called after receiving the server's "connected" message.
func (w *lighterWS) resubscribeAll() error {
	for _, sub := range w.bookSubs {
		msg := map[string]string{
			"type":    "subscribe",
			"channel": fmt.Sprintf("order_book/%d", sub.marketIndex),
		}
		if err := w.writeJSON(msg); err != nil {
			return fmt.Errorf("order_book/%d: %w", sub.marketIndex, err)
		}
	}
	for _, sub := range w.accountSubs {
		msg := map[string]string{
			"type":    "subscribe",
			"channel": fmt.Sprintf("account_all/%d", sub.accountIndex),
		}
		if err := w.writeJSON(msg); err != nil {
			return fmt.Errorf("account_all/%d: %w", sub.accountIndex, err)
		}
	}
	for _, sub := range w.statsSubs {
		msg := map[string]string{
			"type":    "subscribe",
			"channel": fmt.Sprintf("user_stats/%d", sub.accountIndex),
		}
		if err := w.writeJSON(msg); err != nil {
			return fmt.Errorf("user_stats/%d: %w", sub.accountIndex, err)
		}
	}
	for _, sub := range w.marketStatsSubs {
		msg := map[string]string{
			"type":    "subscribe",
			"channel": fmt.Sprintf("market_stats/%d", sub.marketIndex),
		}
		if err := w.writeJSON(msg); err != nil {
			return fmt.Errorf("market_stats/%d: %w", sub.marketIndex, err)
		}
	}
	return nil
}

// wsMessage is the common envelope for all server messages.
type wsMessage struct {
	Type        string          `json:"type"`
	Channel     string          `json:"channel"`
	OrderBook   json.RawMessage `json:"order_book"`
	MarketStats json.RawMessage `json:"market_stats"`
	Error       *wsError        `json:"error"`
}

// wsError is a server-side rejection (e.g. a subscribe for a stale/unknown
// market_index after a testnet reset) — it carries no "type" field, so it
// must be checked for explicitly rather than falling through readPump's
// switch on Type, where it would otherwise be silently ignored as an
// unrecognized message.
type wsError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// readPump reads and dispatches messages until an error or ctx cancellation.
func (w *lighterWS) readPump(ctx context.Context, conn *websocket.Conn) error {
	for {
		if ctx.Err() != nil {
			return nil
		}
		if err := conn.SetReadDeadline(time.Now().Add(lighterReadTimeout)); err != nil {
			return fmt.Errorf("set deadline: %w", err)
		}
		_, data, err := conn.ReadMessage()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("read: %w", err)
		}

		var msg wsMessage
		if err := json.Unmarshal(data, &msg); err != nil {
			continue
		}

		if msg.Error != nil {
			log.Printf("lighter_ws: server error: code=%d message=%q", msg.Error.Code, msg.Error.Message)
			continue
		}

		switch msg.Type {
		case "connected":
			markets := make([]int, 0, len(w.bookSubs))
			for _, s := range w.bookSubs {
				markets = append(markets, s.marketIndex)
			}
			accounts := make([]int64, 0, len(w.accountSubs))
			for _, s := range w.accountSubs {
				accounts = append(accounts, s.accountIndex)
			}
			stats := make([]int64, 0, len(w.statsSubs))
			for _, s := range w.statsSubs {
				stats = append(stats, s.accountIndex)
			}
			marketStats := make([]int, 0, len(w.marketStatsSubs))
			for _, s := range w.marketStatsSubs {
				marketStats = append(marketStats, s.marketIndex)
			}
			log.Printf("lighter_ws: connected — markets=%v accounts=%v stats=%v marketStats=%v", markets, accounts, stats, marketStats)
			if err := w.resubscribeAll(); err != nil {
				return fmt.Errorf("resubscribe: %w", err)
			}
			w.publishStatus(ctx, VenueStatusConnected)

		case "ping":
			if err := w.writeJSON(map[string]string{"type": "pong"}); err != nil {
				return fmt.Errorf("pong: %w", err)
			}

		case "subscribed/order_book", "update/order_book":
			w.dispatchBook(msg.Type == "subscribed/order_book", msg.Channel, msg.OrderBook)

		case "subscribed/account_all", "update/account_all":
			if id, err := parseChannelID(msg.Channel); err == nil {
				for _, sub := range w.accountSubs {
					if sub.accountIndex == int64(id) {
						select {
						case sub.ch <- json.RawMessage(data):
						default:
						}
						break
					}
				}
			}

		case "subscribed/user_stats", "update/user_stats":
			if id, err := parseChannelID(msg.Channel); err == nil {
				for _, sub := range w.statsSubs {
					if sub.accountIndex == int64(id) {
						select {
						case sub.ch <- json.RawMessage(data):
						default:
						}
						break
					}
				}
			}

		case "subscribed/market_stats", "update/market_stats":
			w.dispatchMarketStats(msg.Channel, msg.MarketStats)

		case "pong":
			// not expected from server, ignore

		default:
			// unknown type, ignore
		}
	}
}

// dispatchBook parses a book message and merges it into the subscribed market's
// shared book, then signals the market publisher. Merging happens here, on the
// read goroutine, so no delta is ever dropped — a lost removal would leave a
// zombie level in the book permanently. channel is "order_book:<marketIndex>".
func (w *lighterWS) dispatchBook(isSnapshot bool, channel string, rawBook json.RawMessage) {
	marketIndex, err := parseChannelID(channel)
	if err != nil {
		log.Printf("lighter_ws: bad book channel %q: %v", channel, err)
		return
	}

	var book struct {
		Offset int64          `json:"offset"`
		Asks   []lighterLevel `json:"asks"`
		Bids   []lighterLevel `json:"bids"`
	}
	if err := json.Unmarshal(rawBook, &book); err != nil {
		log.Printf("lighter_ws: book parse: %v", err)
		return
	}

	update := lighterBookUpdate{
		MarketIndex: marketIndex,
		IsSnapshot:  isSnapshot,
		Offset:      book.Offset,
		Asks:        book.Asks,
		Bids:        book.Bids,
	}

	for _, sub := range w.bookSubs {
		if sub.marketIndex == marketIndex {
			mergeBook(sub.book, update)
			select {
			case sub.notify <- struct{}{}:
			default:
			}
			return
		}
	}
}

// dispatchMarketStats parses a market_stats message and stores its mark price
// in the subscribed market's shared marketStatsState. channel is
// "market_stats:<marketIndex>".
func (w *lighterWS) dispatchMarketStats(channel string, raw json.RawMessage) {
	marketIndex, err := parseChannelID(channel)
	if err != nil {
		log.Printf("lighter_ws: bad market_stats channel %q: %v", channel, err)
		return
	}

	var stats struct {
		MarkPrice          string `json:"mark_price"`
		IndexPrice         string `json:"index_price"`
		CurrentFundingRate string `json:"current_funding_rate"`
	}
	if err := json.Unmarshal(raw, &stats); err != nil {
		log.Printf("lighter_ws: market_stats parse: %v", err)
		return
	}
	mark, err := strconv.ParseFloat(stats.MarkPrice, 64)
	if err != nil {
		return
	}
	rate, rateErr := strconv.ParseFloat(stats.CurrentFundingRate, 64)
	index, _ := strconv.ParseFloat(stats.IndexPrice, 64)

	for _, sub := range w.marketStatsSubs {
		if sub.marketIndex == marketIndex {
			sub.stats.set(mark)
			if rateErr == nil {
				sub.stats.setFunding(rate, index)
			}
			return
		}
	}
}

// parseChannelID extracts the integer ID from a channel string like "order_book:0"
// or "account_all:123".
func parseChannelID(channel string) (int, error) {
	for i := len(channel) - 1; i >= 0; i-- {
		if channel[i] == ':' {
			return strconv.Atoi(channel[i+1:])
		}
	}
	return 0, fmt.Errorf("no ':' in channel %q", channel)
}

func (w *lighterWS) writeJSON(v any) error {
	w.writeMu.Lock()
	defer w.writeMu.Unlock()
	if w.conn == nil {
		return fmt.Errorf("not connected")
	}
	return w.conn.WriteJSON(v)
}
