package main

import (
	"math"
	"testing"
)

func TestScaleRoundTrip(t *testing.T) {
	cases := []struct {
		name  string
		value float64
		scale float64
	}{
		{"ETH price 3000.50", 3000.50, ScaleUSDC},
		{"ETH size 0.1", 0.1, ScaleETH},
		{"ETH size 1.23456789", 1.23456789, ScaleETH},
		{"small price 0.000001", 0.000001, ScaleUSDC},
		{"large price 99999.99", 99999.99, ScaleUSDC},
		{"zero", 0.0, ScaleETH},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			scaled := scaleBase(tc.value, tc.scale)
			got := unscaleBase(scaled, tc.scale)
			// Tolerate rounding error of one unit in the last scaled place.
			tol := 1.0 / tc.scale
			if math.Abs(got-tc.value) > tol {
				t.Errorf("round-trip: in=%v scale=%v scaled=%d out=%v diff=%v (tol %v)",
					tc.value, tc.scale, scaled, got, math.Abs(got-tc.value), tol)
			}
		})
	}
}

func TestScalePriceRoundTrip(t *testing.T) {
	cases := []struct {
		name  string
		price float64
		scale float64
	}{
		{"ETH-USDC bid 2999.123456", 2999.123456, ScaleUSDC},
		{"ETH-USDC ask 3001.000001", 3001.000001, ScaleUSDC},
		{"whole number 1000.0", 1000.0, ScaleUSDC},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			scaled := scalePrice(tc.price, tc.scale)
			got := unscalePrice(scaled, tc.scale)
			tol := 1.0 / tc.scale
			if math.Abs(got-tc.price) > tol {
				t.Errorf("round-trip: in=%v scale=%v scaled=%d out=%v diff=%v (tol %v)",
					tc.price, tc.scale, scaled, got, math.Abs(got-tc.price), tol)
			}
		})
	}
}

func TestScaleBaseIsAsk(t *testing.T) {
	// Verify that scaleBase and scalePrice produce stable values used in signing.
	// ETH-USDC: price=$2000.50 → 2000500000 (1e6 scale), size=0.05 ETH → 5000000 (1e8 scale)
	price := scalePrice(2000.50, ScaleUSDC)
	if price != 2000500000 {
		t.Errorf("scalePrice(2000.50, 1e6) = %d, want 2000500000", price)
	}
	base := scaleBase(0.05, ScaleETH)
	if base != 5000000 {
		t.Errorf("scaleBase(0.05, 1e8) = %d, want 5000000", base)
	}
}
