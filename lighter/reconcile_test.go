package main

import (
	"context"
	"encoding/json"
	"testing"
)

func orderEnv(topic string, payload OrderPayload) *Envelope {
	raw, _ := json.Marshal(payload)
	return &Envelope{Type: TypeOrder, Topic: topic, Payload: raw}
}

func TestLatestOrderState_EmptyEvents(t *testing.T) {
	_, _, ok := latestOrderState(nil)
	if ok {
		t.Fatal("expected ok=false for empty events")
	}
}

func TestLatestOrderState_MalformedLastPayload(t *testing.T) {
	events := []*Envelope{{Payload: json.RawMessage(`not json`)}}
	_, _, ok := latestOrderState(events)
	if ok {
		t.Fatal("expected ok=false for malformed last payload")
	}
}

func TestLatestOrderState_ReturnsLatestPayloadAndCloidFromAnyEvent(t *testing.T) {
	events := []*Envelope{
		orderEnv("order.lighter.r1.ETH-USDC", OrderPayload{OrderID: "o1", Status: "relaying", Meta: map[string]any{"cloid": float64(42)}}),
		orderEnv("order.lighter.r1.ETH-USDC.open", OrderPayload{OrderID: "o1", Status: "open"}), // no meta — later event
	}
	p, cloid, ok := latestOrderState(events)
	if !ok {
		t.Fatal("expected ok=true")
	}
	if p.Status != "open" {
		t.Errorf("status = %q, want %q (payload from the LAST event)", p.Status, "open")
	}
	if cloid != 42 {
		t.Errorf("cloid = %d, want 42 (found by searching every event, not just the last)", cloid)
	}
}

func TestLatestOrderState_NoCloidAnywhere(t *testing.T) {
	events := []*Envelope{
		orderEnv("order.lighter.r1.ETH-USDC", OrderPayload{OrderID: "o1", Status: "exception", Meta: map[string]any{"message": "no adapter"}}),
	}
	p, cloid, ok := latestOrderState(events)
	if !ok || p.Status != "exception" {
		t.Fatalf("got p=%+v ok=%v, want status=exception ok=true", p, ok)
	}
	if cloid != 0 {
		t.Errorf("cloid = %d, want 0 (never recorded)", cloid)
	}
}

func testOrderManager(t *testing.T) (*orderManager, chan *Envelope) {
	t.Helper()
	send := make(chan *Envelope, 8)
	cfg := &Config{Venue: "lighter", Name: "lighter"}
	return &orderManager{cfg: cfg, accountIndex: 1, send: send}, send
}

func TestResolveVenueOrder_NotFoundOnVenue(t *testing.T) {
	m, send := testOrderManager(t)
	p := OrderPayload{OrderID: "o1", Symbol: "ETH-USDC", Qty: 10}

	m.resolveVenueOrder(context.Background(), "order.lighter.r1.ETH-USDC", p, 42, nil, "reconcile")

	env := <-send
	if env.Topic != "order.lighter.r1.ETH-USDC.exception" {
		t.Errorf("topic = %q, want the .exception topic", env.Topic)
	}
	var pl OrderPayload
	json.Unmarshal(env.Payload, &pl)
	if pl.Meta["action"] != "reconcile" {
		t.Errorf("meta.action = %v, want %q", pl.Meta["action"], "reconcile")
	}
}

func TestResolveVenueOrder_OpenViaSync_RegistersAndPublishes(t *testing.T) {
	m, send := testOrderManager(t)
	p := OrderPayload{OrderID: "o1", Symbol: "ETH-USDC", Qty: 10}
	order := &restOrder{Status: "open", InitialBaseAmount: "10", FilledBaseAmount: "0"}

	m.resolveVenueOrder(context.Background(), "order.lighter.r1.ETH-USDC", p, 42, order, "sync")

	if _, ok := m.orderMap.Load(int64(42)); !ok {
		t.Error("orderMap not re-registered for cloid 42")
	}
	if _, ok := m.cloidMap.Load("o1"); !ok {
		t.Error("cloidMap not re-registered for order o1")
	}
	select {
	case env := <-send:
		if env.Topic != "order.lighter.r1.ETH-USDC.open" {
			t.Errorf("topic = %q, want the .open topic", env.Topic)
		}
	default:
		t.Fatal("sync must publish a confirmation envelope for a still-open order")
	}
}

// TestResolveVenueOrder_OpenViaReconcile_RegistersSilently is the key
// regression guard for reconcileOpenOrders' startup behavior: Quantbook already
// believes the order is open (that's why it was a reconciliation candidate),
// so re-confirming it on every single restart would mint a redundant seq
// entry into the order's history forever — only "sync" (an explicit user
// action expecting a response) should publish.
func TestResolveVenueOrder_OpenViaReconcile_RegistersSilently(t *testing.T) {
	m, send := testOrderManager(t)
	p := OrderPayload{OrderID: "o1", Symbol: "ETH-USDC", Qty: 10}
	order := &restOrder{Status: "open", InitialBaseAmount: "10", FilledBaseAmount: "0"}

	m.resolveVenueOrder(context.Background(), "order.lighter.r1.ETH-USDC", p, 42, order, "reconcile")

	if _, ok := m.orderMap.Load(int64(42)); !ok {
		t.Error("orderMap not re-registered for cloid 42")
	}
	if _, ok := m.cloidMap.Load("o1"); !ok {
		t.Error("cloidMap not re-registered for order o1")
	}
	select {
	case env := <-send:
		t.Fatalf("reconcile must not publish for a still-open order, got %+v", env)
	default:
	}
}

func TestResolveVenueOrder_Filled_ResolvesTerminal(t *testing.T) {
	m, send := testOrderManager(t)
	p := OrderPayload{OrderID: "o1", Symbol: "ETH-USDC", Qty: 10}
	m.orderMap.Store(int64(42), &activeOrder{orig: p, cloid: 42})
	m.cloidMap.Store("o1", int64(42))
	order := &restOrder{Status: "filled", InitialBaseAmount: "10", FilledBaseAmount: "10", Price: "3000"}

	m.resolveVenueOrder(context.Background(), "order.lighter.r1.ETH-USDC", p, 42, order, "reconcile")

	if _, ok := m.orderMap.Load(int64(42)); ok {
		t.Error("orderMap entry should be removed once resolved as filled")
	}
	if _, ok := m.cloidMap.Load("o1"); ok {
		t.Error("cloidMap entry should be removed once resolved as filled")
	}
	env := <-send
	if env.Topic != "order.lighter.r1.ETH-USDC.filled" {
		t.Errorf("topic = %q, want the .filled topic", env.Topic)
	}
	var pl OrderPayload
	json.Unmarshal(env.Payload, &pl)
	if pl.Status != "filled" || pl.FilledQty != 10 {
		t.Errorf("payload = %+v, want status=filled filled_qty=10", pl)
	}
	if pl.Meta["source"] != "reconcile" {
		t.Errorf("meta.source = %v, want %q", pl.Meta["source"], "reconcile")
	}
}

func TestResolveVenueOrder_Cancelled_ResolvesTerminalWithRemainder(t *testing.T) {
	m, send := testOrderManager(t)
	p := OrderPayload{OrderID: "o1", Symbol: "ETH-USDC", Qty: 10}
	order := &restOrder{Status: "canceled-post-only", InitialBaseAmount: "10", FilledBaseAmount: "4"}

	m.resolveVenueOrder(context.Background(), "order.lighter.r1.ETH-USDC", p, 42, order, "reconcile")

	env := <-send
	if env.Topic != "order.lighter.r1.ETH-USDC.cancelled" {
		t.Errorf("topic = %q, want the .cancelled topic", env.Topic)
	}
	var pl OrderPayload
	json.Unmarshal(env.Payload, &pl)
	if pl.LeavesQty != 6 {
		t.Errorf("leaves_qty = %v, want 6 (10 initial - 4 filled)", pl.LeavesQty)
	}
	if pl.Meta["cancel_reason"] != "canceled-post-only" {
		t.Errorf("meta.cancel_reason = %v, want the venue's raw status", pl.Meta["cancel_reason"])
	}
}

func TestResolveVenueOrder_UnhandledStatus_PublishesException(t *testing.T) {
	m, send := testOrderManager(t)
	p := OrderPayload{OrderID: "o1", Symbol: "ETH-USDC", Qty: 10}
	order := &restOrder{Status: "pending"}

	m.resolveVenueOrder(context.Background(), "order.lighter.r1.ETH-USDC", p, 42, order, "reconcile")

	env := <-send
	if env.Topic != "order.lighter.r1.ETH-USDC.exception" {
		t.Errorf("topic = %q, want the .exception topic", env.Topic)
	}
}
