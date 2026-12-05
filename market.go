package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"slices"
	"strconv"
	"time"

	"github.com/rs/xid"
)

// runMarket publishes a snapshot+ticker at a fixed interval
// (cfg.PublishIntervalMs) whenever the shared book has changed since the last
// publish. Book updates are merged on the WS read goroutine (see dispatchBook);
// notify only signals that the book is dirty.
func runMarket(
	ctx context.Context,
	cfg *Config,
	market *MarketConfig,
	notify <-chan struct{},
	send chan<- *Envelope,
	book *localBook,
) {
	interval := time.Duration(cfg.PublishIntervalMs) * time.Millisecond
	if interval <= 0 {
		interval = 200 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	dirty := false
	for {
		select {
		case <-ctx.Done():
			return
		case _, ok := <-notify:
			if !ok {
				return
			}
			dirty = true
		case <-ticker.C:
			if !dirty {
				continue
			}
			sendMarketEnv(ctx, send, buildLighterSnapshot(cfg, market, book))
			sendMarketEnv(ctx, send, buildLighterTicker(cfg, market, book))
			dirty = false
		}
	}
}

func buildLighterSnapshot(cfg *Config, market *MarketConfig, book *localBook) *Envelope {
	depth := cfg.BookDepth
	if depth <= 0 {
		depth = 25
	}

	asks, bids := book.snapshot()

	// Sort bids descending (best bid first), asks ascending (best ask first).
	slices.SortFunc(bids, func(a, b lighterLevel) int {
		pa, _ := strconv.ParseFloat(a.Price, 64)
		pb, _ := strconv.ParseFloat(b.Price, 64)
		if pa > pb {
			return -1
		} else if pa < pb {
			return 1
		}
		return 0
	})
	slices.SortFunc(asks, func(a, b lighterLevel) int {
		pa, _ := strconv.ParseFloat(a.Price, 64)
		pb, _ := strconv.ParseFloat(b.Price, 64)
		if pa < pb {
			return -1
		} else if pa > pb {
			return 1
		}
		return 0
	})

	// Trim to configured depth per side.
	if len(bids) > depth {
		bids = bids[:depth]
	}
	if len(asks) > depth {
		asks = asks[:depth]
	}

	levels := make([]BookLevel, 0, len(bids)+len(asks))
	for _, l := range bids {
		p, s, ok := parseLevel(l)
		if !ok || s <= 0 {
			continue
		}
		levels = append(levels, BookLevel{Price: p, Size: s, Side: "bid"})
	}
	for _, l := range asks {
		p, s, ok := parseLevel(l)
		if !ok || s <= 0 {
			continue
		}
		levels = append(levels, BookLevel{Price: p, Size: s, Side: "ask"})
	}
	payload, _ := json.Marshal(SnapshotPayload{Symbol: market.Symbol, Book: levels})
	return lighterEnvelope(cfg, TypeSnapshot,
		fmt.Sprintf("market.%s.%s", cfg.Venue, market.Symbol),
		payload)
}

func buildLighterTicker(cfg *Config, market *MarketConfig, book *localBook) *Envelope {
	bestBid, bestAsk := book.bestBidAsk()
	var mid float64
	if bestBid > 0 && bestAsk > 0 {
		mid = (bestBid + bestAsk) / 2
	}
	payload, _ := json.Marshal(TickerPayload{
		Symbol:  market.Symbol,
		Price:   mid,
		BestBid: bestBid,
		BestAsk: bestAsk,
	})
	return lighterEnvelope(cfg, TypeTicker,
		fmt.Sprintf("market.%s.%s", cfg.Venue, market.Symbol),
		payload)
}

// parseLevel converts a lighterLevel's string fields to float64.
// Lighter WS prices and sizes are already human-readable decimals.
func parseLevel(l lighterLevel) (price, size float64, ok bool) {
	price, err := strconv.ParseFloat(l.Price, 64)
	if err != nil {
		log.Printf("lighter: parse level price %q: %v", l.Price, err)
		return 0, 0, false
	}
	size, err = strconv.ParseFloat(l.Size, 64)
	if err != nil {
		log.Printf("lighter: parse level size %q: %v", l.Size, err)
		return 0, 0, false
	}
	return price, size, true
}

func lighterEnvelope(cfg *Config, msgType, topic string, payload json.RawMessage) *Envelope {
	return &Envelope{
		ID:      xid.New().String(),
		Type:    msgType,
		Version: "1.1",
		TS:      time.Now().UnixNano(),
		Source:  cfg.Name,
		Topic:   topic,
		Payload: payload,
	}
}

func sendMarketEnv(ctx context.Context, ch chan<- *Envelope, env *Envelope) {
	select {
	case ch <- env:
	case <-ctx.Done():
	default: // drop if buffer full — market data is ephemeral
	}
}
