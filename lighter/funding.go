package main

import "time"

// nextHourlyFunding returns the unix-ms time of the next top of the hour,
// when Lighter settles funding.
func nextHourlyFunding(now time.Time) int64 {
	return now.Truncate(time.Hour).Add(time.Hour).UnixMilli()
}

// fundingAmount is the estimated signed amount a position receives (+) or
// pays (-) at the next settlement. Longs pay when rate > 0.
func fundingAmount(side string, size, price, rate float64) float64 {
	switch side {
	case "long":
		return -size * price * rate
	case "short":
		return size * price * rate
	}
	return 0
}

// applyFunding fills payload's next-funding fields from the market's live
// funding rate and index price (falling back to the payload's mark price).
// No-op for flat positions or when no funding rate has been received yet.
func applyFunding(payload *PositionPayload, ms *marketStatsState, now time.Time) {
	if payload.Side == "flat" || payload.Size == 0 {
		return
	}
	rate, index, ok := ms.getFunding()
	if !ok {
		return
	}
	price := index
	if price <= 0 {
		price = payload.MarkPrice
	}
	payload.FundingRate = rate
	payload.NextFundingTime = nextHourlyFunding(now)
	payload.NextFundingAmount = fundingAmount(payload.Side, payload.Size, price, rate)
}
