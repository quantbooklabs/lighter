package main

import (
	"encoding/json"
	"math"
	"testing"
)

// orderEvent builds a fake durable order-lifecycle envelope for
// reconstructFeeLedger tests. ts is nanoseconds; envelopes are intentionally
// passed to reconstructFeeLedger out of order in some tests to confirm its
// internal sort, mirroring how /replay?direction=desc actually returns
// results.
func orderEvent(id string, ts int64, orderID, side string, filledQty, fee float64) *Envelope {
	raw, _ := json.Marshal(OrderPayload{
		OrderID:   orderID,
		Symbol:    "ETH-USDC",
		Side:      side,
		FilledQty: filledQty,
		Fee:       fee,
		Status:    "partial",
	})
	return &Envelope{ID: id, TS: ts, Payload: raw}
}

func TestReconstructFeeLedger_EmptyInput(t *testing.T) {
	if got := reconstructFeeLedger(nil, 0); got != 0 {
		t.Errorf("got %v, want 0", got)
	}
}

func TestReconstructFeeLedger_StillOpenAccumulatesAcrossPartials(t *testing.T) {
	events := []*Envelope{
		orderEvent("a", 1, "o1", "buy", 5, 0.1),  // first partial: filled 0->5, fee 0->0.1
		orderEvent("b", 2, "o1", "buy", 10, 0.2), // second partial: filled 5->10, fee 0.1->0.2
	}
	got := reconstructFeeLedger(events, 10) // anchor: currently long 10, matching the events
	if want := 0.2; got != want {
		t.Errorf("got %v, want %v (position still open, fee accumulates)", got, want)
	}
}

func TestReconstructFeeLedger_ExactCloseResetsToZero(t *testing.T) {
	events := []*Envelope{
		orderEvent("a", 1, "o1", "buy", 10, 0.1),   // open long 10, fee 0.1
		orderEvent("b", 2, "o2", "sell", 10, 0.15), // close exactly — net qty back to 0
	}
	got := reconstructFeeLedger(events, 0) // anchor: currently flat, matching the events
	if got != 0 {
		t.Errorf("got %v, want 0 (position flattened, ledger resets)", got)
	}
}

func TestReconstructFeeLedger_ReopenAfterCloseOnlyCountsSinceFlatten(t *testing.T) {
	events := []*Envelope{
		orderEvent("a", 1, "o1", "buy", 10, 0.1),   // open long 10, fee 0.1
		orderEvent("b", 2, "o2", "sell", 10, 0.15), // close — reset to 0
		orderEvent("c", 3, "o3", "buy", 4, 0.05),   // reopen — fee since flatten
	}
	got := reconstructFeeLedger(events, 4) // anchor: currently long 4, matching the events
	if want := 0.05; got != want {
		t.Errorf("got %v, want %v (only fee since the last flatten)", got, want)
	}
}

func TestReconstructFeeLedger_MultipleOrdersSameDirectionSum(t *testing.T) {
	events := []*Envelope{
		orderEvent("a", 1, "o1", "buy", 5, 0.1),
		orderEvent("b", 2, "o2", "buy", 5, 0.08), // separate order, same side — still open, sums
	}
	got := reconstructFeeLedger(events, 10) // anchor: currently long 10, matching the events
	if want := 0.18; got != want {
		t.Errorf("got %v, want %v (fee from both orders, position still open)", got, want)
	}
}

func TestReconstructFeeLedger_UnsortedInputSortsByTS(t *testing.T) {
	// Same three events as the reopen-after-close case, but shuffled — the
	// function must sort by TS internally rather than trust input order,
	// since /replay?direction=desc returns newest-first.
	events := []*Envelope{
		orderEvent("c", 3, "o3", "buy", 4, 0.05),
		orderEvent("a", 1, "o1", "buy", 10, 0.1),
		orderEvent("b", 2, "o2", "sell", 10, 0.15),
	}
	got := reconstructFeeLedger(events, 4) // anchor: currently long 4, matching the events
	if want := 0.05; got != want {
		t.Errorf("got %v, want %v (out-of-order input must still sort chronologically)", got, want)
	}
}

func TestReconstructFeeLedger_TieBreaksOnID(t *testing.T) {
	// Two events sharing a timestamp (possible when merging results from
	// different lifecycle subtopics) must fall back to ID ordering rather
	// than being processed in arbitrary/input order.
	events := []*Envelope{
		orderEvent("b", 100, "o1", "buy", 10, 0.2), // second by ID, ends still-open
		orderEvent("a", 100, "o1", "buy", 5, 0.1),  // first by ID
	}
	got := reconstructFeeLedger(events, 10) // anchor: currently long 10, matching the events
	if want := 0.2; got != want {
		t.Errorf("got %v, want %v (deterministic tie-break by ID)", got, want)
	}
}

func TestReconstructFeeLedger_MalformedEnvelopeSkipped(t *testing.T) {
	events := []*Envelope{
		{ID: "a", TS: 1, Payload: []byte(`not json`)},
		{ID: "b", TS: 2, Payload: []byte(`{}`)}, // valid JSON, but no order_id — also skipped
		orderEvent("c", 3, "o1", "buy", 10, 0.1),
	}
	got := reconstructFeeLedger(events, 10) // anchor: currently long 10, matching the events
	if want := 0.1; got != want {
		t.Errorf("got %v, want %v (malformed/empty-order_id envelopes skipped, not fatal)", got, want)
	}
}

// TestReconstructFeeLedger_AnchorFindsFlattenInvisibleToNaiveZeroStart
// reproduces the real bug this anchor mechanism fixes, confirmed live against
// a hyperliquid testnet account (identical reconstruction algorithm here): a
// position opened to +10 *before* the replay window (invisible to this
// function), then within the window sells 10 (a genuine flatten) and reopens
// with a buy of 6. A zero-anchored walk would compute netQty -10 after the
// sell (never landing on zero, since it doesn't know about the invisible +10
// baseline) and so never reset — permanently merging the closed lot's fee
// into the reopened position's total. Anchoring against the known-true
// current size (6) must discover the in-window flatten and only count fee
// since it.
func TestReconstructFeeLedger_AnchorFindsFlattenInvisibleToNaiveZeroStart(t *testing.T) {
	events := []*Envelope{
		orderEvent("a", 1, "o1", "sell", 10, 0.2), // closes the invisible +10 baseline exactly
		orderEvent("b", 2, "o2", "buy", 6, 0.05),  // reopens — fee since this flatten only
	}
	got := reconstructFeeLedger(events, 6) // anchor: currently long 6 (the true, live-queried size)
	if want := 0.05; got != want {
		t.Errorf("got %v, want %v (anchor must find the flatten the events alone don't reveal)", got, want)
	}
}

// TestReconstructFeeLedger_AnchorNoResetWhenNeverFlatInWindow covers the case
// where many trades occur within the window, the position never genuinely
// flattens at all, and the anchor should just make feeAcc equal the sum of
// every visible fee, with no spurious reset.
func TestReconstructFeeLedger_AnchorNoResetWhenNeverFlatInWindow(t *testing.T) {
	events := []*Envelope{
		orderEvent("a", 1, "o1", "buy", 5, 0.1),
		orderEvent("b", 2, "o2", "sell", 2, 0.04), // reduces but doesn't flatten: net 5-2=3
		orderEvent("c", 3, "o3", "buy", 4, 0.08),  // net 3+4=7
	}
	got := reconstructFeeLedger(events, 7) // anchor matches the naive zero-start trajectory exactly
	if want := 0.22; math.Abs(got-want) > 1e-9 {
		t.Errorf("got %v, want %v (no flatten ever occurs, all fees sum)", got, want)
	}
}
