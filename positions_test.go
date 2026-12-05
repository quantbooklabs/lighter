package main

import (
	"context"
	"encoding/json"
	"testing"
	"time"
)

// recvPositionEnvelope reads from send, skipping account envelopes, and
// returns the next position payload — mirrors cmd/hyperliquid's
// recvPositionEnvelope / cmd/aster's recvPositionPayload helpers.
func recvPositionEnvelope(t *testing.T, send chan *Envelope) PositionPayload {
	t.Helper()
	for {
		select {
		case env := <-send:
			if env.Type == TypeAccount {
				continue
			}
			var p PositionPayload
			json.Unmarshal(env.Payload, &p)
			return p
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for a position envelope")
			return PositionPayload{}
		}
	}
}

// TestRunFillListener_FeeLedgerResetsOnFlatten drives orderManager.runFillListener
// through open -> feeSeedCh delta -> partial reduce -> an unrelated delta
// push that doesn't mention this symbol -> flatten (explicit size 0) ->
// reopen, asserting the real-fee ledger accumulates while open, survives a
// partial reduce and an unrelated delta, and resets to exactly 0 only on an
// explicit flatten.
//
// Lighter's account_all "update" pushes are deltas, not full snapshots
// ("only state changes after that" following the initial subscribe
// snapshot, per their docs) — a symbol's mere absence from a given push
// means "unrelated to this delta," not "flattened." The previous version of
// this test asserted the opposite (absence = flatten), matching the old,
// since-disproven behavior: reproduced live, a second market order added to
// an *existing* position (a trade-only delta that didn't re-mention the
// position) wiped Fee Paid to empty even though the position was still open
// and had just grown. The only reliable flatten signal is a symbol
// *explicitly* reported at size 0.
func TestRunFillListener_FeeLedgerResetsOnFlatten(t *testing.T) {
	cfg := &Config{Venue: "lighter", Markets: []MarketConfig{{MarketIndex: 0, Symbol: "ETH-USDC", BaseScale: 1e8, PriceScale: 1e6}}}
	rs := newRouteSet()
	rs.set(RouteConfig{RouteID: "r1", AccountID: "acct-1", Symbol: "ETH-USDC", Venue: "lighter"})

	accountCh := make(chan json.RawMessage, 4)
	statsCh := make(chan json.RawMessage, 4)
	send := make(chan *Envelope, 32)

	mgr := newOrderManager(cfg, 1, "acct-1", "", rs, nil, send, nil, nil, 0)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go mgr.runFillListener(ctx, accountCh, statsCh)

	pushAccount := func(positions map[string]wsAccountPosition) {
		raw, _ := json.Marshal(wsAccountMsg{Positions: positions})
		accountCh <- raw
	}

	// Open long size 2 — fresh symbol, ledger starts at 0.
	pushAccount(map[string]wsAccountPosition{"0": {Sign: 1, Position: "2", AvgEntryPrice: "3000"}})
	if p := recvPositionEnvelope(t, send); p.Fee != 0 {
		t.Fatalf("initial open Fee = %v, want 0", p.Fee)
	}

	// A fee lands on the still-open position via the seed channel (exercises
	// the same code path replay-based seeding uses) — should publish immediately.
	mgr.feeSeedCh <- feeDelta{symbol: "ETH-USDC", delta: 0.1}
	if p := recvPositionEnvelope(t, send); p.Fee != 0.1 {
		t.Fatalf("after feeSeedCh delta, Fee = %v, want 0.1", p.Fee)
	}

	// Partial reduce (still open) — fee must survive, not reset.
	pushAccount(map[string]wsAccountPosition{"0": {Sign: 1, Position: "1", AvgEntryPrice: "3000"}})
	if p := recvPositionEnvelope(t, send); p.Fee != 0.1 || p.Side != "long" {
		t.Fatalf("after partial reduce, Fee/Side = %v/%q, want 0.1/long", p.Fee, p.Side)
	}

	// An unrelated delta push that doesn't mention this symbol at all (e.g. a
	// trade-only push for a different market, or simply an empty delta) must
	// NOT reset the ledger — this is the exact scenario that reproduced the
	// live bug. Position must keep reporting correctly too (republished from
	// the persisted lastPositions view, not just this push's empty data).
	pushAccount(map[string]wsAccountPosition{})
	if p := recvPositionEnvelope(t, send); p.Fee != 0.1 || p.Side != "long" || p.Size != 1 {
		t.Fatalf("after unrelated delta, Fee/Side/Size = %v/%q/%v, want 0.1/long/1 (must survive an unrelated push)", p.Fee, p.Side, p.Size)
	}

	// Flattens — explicit size 0. This is now the only reliable reset signal,
	// and (unlike the old "absent from push" path) publishes a flat envelope
	// immediately rather than only being observable indirectly on reopen.
	pushAccount(map[string]wsAccountPosition{"0": {Sign: 0, Position: "0"}})
	if p := recvPositionEnvelope(t, send); p.Side != "flat" {
		t.Fatalf("after explicit flatten, Side = %q, want flat", p.Side)
	}

	// Reopen — no fee yet since the reset.
	pushAccount(map[string]wsAccountPosition{"0": {Sign: 1, Position: "1", AvgEntryPrice: "3000"}})
	if p := recvPositionEnvelope(t, send); p.Fee != 0 {
		t.Fatalf("after reopen, Fee = %v, want 0", p.Fee)
	}
	mgr.feeSeedCh <- feeDelta{symbol: "ETH-USDC", delta: 0.05}
	if p := recvPositionEnvelope(t, send); p.Fee != 0.05 {
		t.Fatalf("after reopen + feeSeedCh delta, Fee = %v, want 0.05", p.Fee)
	}
}
