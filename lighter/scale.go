package main

import "math"

// Per-asset scale factors (float → scaled integer).
// Source: lighter-python signer_client.py L253-260.
const (
	ScaleETH  = 1e8
	ScaleUSDC = 1e6
	ScaleLIT  = 1e8
	ScaleLINK = 1e8
	ScaleUNI  = 1e8
	ScaleAAVE = 1e8
	ScaleSKY  = 1e8
	ScaleLDO  = 1e8
)

// scalePrice converts a human-readable price to the scaled integer Lighter expects (uint32).
func scalePrice(f, scale float64) uint32 {
	return uint32(math.Round(f * scale))
}

// scaleBase converts a human-readable base-asset quantity to the scaled integer Lighter expects (int64).
func scaleBase(f, scale float64) int64 {
	return int64(math.Round(f * scale))
}

// unscalePrice converts a scaled price integer back to a human-readable float.
func unscalePrice(i uint32, scale float64) float64 {
	return float64(i) / scale
}

// unscaleBase converts a scaled base-asset integer back to a human-readable float.
func unscaleBase(i int64, scale float64) float64 {
	return float64(i) / scale
}
