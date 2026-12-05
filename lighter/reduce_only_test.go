package main

import (
	"context"
	"encoding/json"
	"testing"
)

func TestCheckReduceOnly_RejectsWhenFlat(t *testing.T) {
	m, _ := testOrderManager(t)
	m.positions.Store("ETH-USDC", 0.0)

	msg := m.checkReduceOnly(OrderPayload{Symbol: "ETH-USDC", Side: "sell", ReduceOnly: true})
	if msg == "" {
		t.Fatal("expected a rejection message for a flat position")
	}
}

func TestCheckReduceOnly_RejectsWrongSide(t *testing.T) {
	m, _ := testOrderManager(t)

	m.positions.Store("ETH-USDC", 5.0) // long
	if msg := m.checkReduceOnly(OrderPayload{Symbol: "ETH-USDC", Side: "buy", ReduceOnly: true}); msg == "" {
		t.Error("expected rejection: a buy while long would increase the position")
	}

	m.positions.Store("ETH-USDC", -5.0) // short
	if msg := m.checkReduceOnly(OrderPayload{Symbol: "ETH-USDC", Side: "sell", ReduceOnly: true}); msg == "" {
		t.Error("expected rejection: a sell while short would increase the position")
	}
}

func TestCheckReduceOnly_AllowsCorrectSide(t *testing.T) {
	m, _ := testOrderManager(t)

	m.positions.Store("ETH-USDC", 5.0) // long
	if msg := m.checkReduceOnly(OrderPayload{Symbol: "ETH-USDC", Side: "sell", ReduceOnly: true}); msg != "" {
		t.Errorf("expected no rejection selling to reduce a long position, got %q", msg)
	}

	m.positions.Store("ETH-USDC", -5.0) // short
	if msg := m.checkReduceOnly(OrderPayload{Symbol: "ETH-USDC", Side: "buy", ReduceOnly: true}); msg != "" {
		t.Errorf("expected no rejection buying to reduce a short position, got %q", msg)
	}
}

func TestCheckReduceOnly_AllowsUnknownSymbol(t *testing.T) {
	m, _ := testOrderManager(t)

	msg := m.checkReduceOnly(OrderPayload{Symbol: "UNSEEN-USDC", Side: "sell", ReduceOnly: true})
	if msg != "" {
		t.Errorf("expected fail-open (no rejection) for a symbol with no position snapshot yet, got %q", msg)
	}
}

func TestCheckReduceOnly_IgnoresNonReduceOnly(t *testing.T) {
	m, _ := testOrderManager(t)
	m.positions.Store("ETH-USDC", 0.0)

	msg := m.checkReduceOnly(OrderPayload{Symbol: "ETH-USDC", Side: "buy", ReduceOnly: false})
	if msg != "" {
		t.Errorf("expected no rejection when reduce_only is false, got %q", msg)
	}
}

func TestHandle_RejectsReduceOnlyWithNoPosition(t *testing.T) {
	m, send := testOrderManager(t)
	m.positions.Store("ETH-USDC", 0.0)

	env := orderEnv("order.lighter.r1.ETH-USDC", OrderPayload{
		OrderID: "o1", Symbol: "ETH-USDC", Side: "sell", Qty: 1, Price: 100, Status: "new", ReduceOnly: true,
	})
	m.handle(context.Background(), env)

	select {
	case gotEnv := <-send:
		if gotEnv.Topic != "order.lighter.r1.ETH-USDC.exception" {
			t.Errorf("topic = %q, want the .exception topic", gotEnv.Topic)
		}
		var p OrderPayload
		json.Unmarshal(gotEnv.Payload, &p)
		if p.Meta["action"] != "place" {
			t.Errorf("meta.action = %v, want %q", p.Meta["action"], "place")
		}
	default:
		t.Fatal("expected an exception envelope, got none — the order was not rejected")
	}
	select {
	case extra := <-send:
		t.Fatalf("unexpected extra envelope (order should never have been relayed): %+v", extra)
	default:
	}
}
