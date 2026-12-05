package main

import (
	"math"
	"testing"
	"time"
)

func TestFundingAmountSign(t *testing.T) {
	if got := fundingAmount("long", 2, 100, 0.001); math.Abs(got+0.2) > 1e-12 {
		t.Fatalf("long: %v", got)
	}
	if got := fundingAmount("short", 2, 100, 0.001); math.Abs(got-0.2) > 1e-12 {
		t.Fatalf("short: %v", got)
	}
	if got := fundingAmount("long", 2, 100, -0.001); got <= 0 {
		t.Fatalf("long negative rate: %v", got)
	}
}

func TestApplyFunding(t *testing.T) {
	ms := &marketStatsState{}
	p := &PositionPayload{Side: "short", Size: 1, MarkPrice: 10}
	applyFunding(p, ms, time.Unix(0, 0).UTC())
	if p.NextFundingTime != 0 {
		t.Fatal("expected no-op before a rate arrives")
	}
	ms.setFunding(0.0001, 20000)
	applyFunding(p, ms, time.Unix(0, 0).UTC())
	if math.Abs(p.NextFundingAmount-2) > 1e-9 || p.NextFundingTime != 3600000 {
		t.Fatalf("unexpected %+v", p)
	}
}
