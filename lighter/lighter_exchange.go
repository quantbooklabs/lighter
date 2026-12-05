package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

type respSendTx struct {
	Code                     int    `json:"code"`
	Message                  string `json:"message"`
	TxHash                   string `json:"tx_hash"`
	PredictedExecutionTimeMs int    `json:"predicted_execution_time_ms"`
	VolumeQuotaRemaining     int    `json:"volume_quota_remaining"`
}

type exchangeClient struct {
	signer  *lighterClient
	restURL string
}

func newExchangeClient(lc *lighterClient) *exchangeClient {
	return &exchangeClient{signer: lc, restURL: lc.cfg.LighterRestURL}
}

// postTx sends a signed transaction to POST /api/v1/sendTx. Any failure —
// transport error, HTTP error status, or a non-200 rejection from the venue
// (invalid nonce included) — invalidates the signer's cached nonce, since the
// local counter was already optimistically advanced when this tx was signed
// and can no longer be trusted to match the venue's actual state. The next
// signed transaction re-fetches the true value over REST instead of
// compounding the drift.
// txType and txInfo come from one of the signer's Sign* methods.
func (e *exchangeClient) postTx(ctx context.Context, txType uint8, txInfo string) (*respSendTx, error) {
	result, err := e.doPostTx(ctx, txType, txInfo)
	if err != nil {
		e.signer.invalidateNonce()
	}
	return result, err
}

func (e *exchangeClient) doPostTx(ctx context.Context, txType uint8, txInfo string) (*respSendTx, error) {
	form := url.Values{}
	form.Set("tx_type", strconv.Itoa(int(txType)))
	form.Set("tx_info", txInfo)

	endpoint := strings.TrimRight(e.restURL, "/") + "/api/v1/sendTx"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, fmt.Errorf("lighter: build sendTx request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("lighter: sendTx: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("lighter: sendTx read body: %w", err)
	}
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("lighter: sendTx HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var result respSendTx
	if err := json.Unmarshal(body, &result); err != nil {
		return nil, fmt.Errorf("lighter: sendTx parse: %w", err)
	}
	if result.Code != 200 {
		return nil, fmt.Errorf("lighter: sendTx rejected (code=%d): %s", result.Code, result.Message)
	}
	return &result, nil
}

// placeOrder signs and submits a GTC (or post-only) limit order.
// Returns the tx_hash for tracking. clientOrderIndex doubles as the cancel index.
func (e *exchangeClient) placeOrder(ctx context.Context, marketIndex int16, clientOrderIndex, baseAmount int64, price uint32, isAsk, reduceOnly, postOnly bool) (string, error) {
	txType, txInfo, err := e.signer.signCreateOrder(marketIndex, clientOrderIndex, baseAmount, price, isAsk, reduceOnly, postOnly)
	if err != nil {
		return "", err
	}
	resp, err := e.postTx(ctx, txType, txInfo)
	if err != nil {
		return "", err
	}
	return resp.TxHash, nil
}

// placeMarketOrder signs and submits an IOC market order with a protective price.
func (e *exchangeClient) placeMarketOrder(ctx context.Context, marketIndex int16, clientOrderIndex, baseAmount int64, price uint32, isAsk, reduceOnly bool) (string, error) {
	txType, txInfo, err := e.signer.signMarketOrder(marketIndex, clientOrderIndex, baseAmount, price, isAsk, reduceOnly)
	if err != nil {
		return "", err
	}
	resp, err := e.postTx(ctx, txType, txInfo)
	if err != nil {
		return "", err
	}
	return resp.TxHash, nil
}

// restOrder is the subset of Lighter's Order REST schema used for sync.
type restOrder struct {
	ClientOrderIndex  int64  `json:"client_order_index"`
	Status            string `json:"status"`
	InitialBaseAmount string `json:"initial_base_amount"`
	FilledBaseAmount  string `json:"filled_base_amount"`
	Price             string `json:"price"`
}

type restOrdersResp struct {
	Code   int         `json:"code"`
	Orders []restOrder `json:"orders"`
}

// getOrders fetches a page of orders from path (active or inactive) filtered by market.
// authToken must be a valid bearer token from lighterClient.authToken().
func (e *exchangeClient) getOrders(ctx context.Context, path string, accountIndex int64, marketIndex int16, authToken string) ([]restOrder, error) {
	u, _ := url.Parse(strings.TrimRight(e.restURL, "/") + path)
	q := u.Query()
	q.Set("account_index", strconv.FormatInt(accountIndex, 10))
	q.Set("market_id", strconv.Itoa(int(marketIndex)))
	q.Set("limit", "100")
	u.RawQuery = q.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("authorization", authToken)

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var result restOrdersResp
	if err := json.Unmarshal(body, &result); err != nil {
		return nil, err
	}
	return result.Orders, nil
}

// queryOrderByCloid looks up a single order by client_order_index, checking
// active orders first, then the first page of inactive orders.
// Returns the matching restOrder or (nil, nil) if not found.
func (e *exchangeClient) queryOrderByCloid(ctx context.Context, accountIndex int64, marketIndex int16, cloid int64) (*restOrder, error) {
	token, err := e.signer.authToken()
	if err != nil {
		return nil, fmt.Errorf("auth token: %w", err)
	}
	for _, path := range []string{"/api/v1/accountActiveOrders", "/api/v1/accountInactiveOrders"} {
		orders, err := e.getOrders(ctx, path, accountIndex, marketIndex, token)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		for i := range orders {
			if orders[i].ClientOrderIndex == cloid {
				return &orders[i], nil
			}
		}
	}
	return nil, nil
}

// restAccountPosition is one entry of GET /api/v1/account's positions array.
// sign is the position direction (1 = long, -1 = short, 0 = flat); position
// is the unsigned magnitude — see fetchSignedPositionSize.
type restAccountPosition struct {
	MarketID int16  `json:"market_id"`
	Sign     int    `json:"sign"`
	Position string `json:"position"`
}

type restAccountResp struct {
	Code     int `json:"code"`
	Accounts []struct {
		Positions []restAccountPosition `json:"positions"`
	} `json:"accounts"`
}

// fetchSignedPositionSize calls the public GET /api/v1/account endpoint and
// returns the current signed position size for marketIndex (positive = long,
// negative = short, 0 = flat or no open position). Used to anchor
// seedFeeLedgerForSymbol's replay-based fee reconstruction against a known
// ground truth, rather than assuming the position was flat at the oldest
// order visible in the replay window. Unlike order-placement/query calls,
// this endpoint is public and needs no auth token.
func (e *exchangeClient) fetchSignedPositionSize(ctx context.Context, accountIndex int64, marketIndex int16) (float64, error) {
	u, _ := url.Parse(strings.TrimRight(e.restURL, "/") + "/api/v1/account")
	q := u.Query()
	q.Set("by", "index")
	q.Set("value", strconv.FormatInt(accountIndex, 10))
	u.RawQuery = q.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return 0, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 400 {
		return 0, fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var result restAccountResp
	if err := json.Unmarshal(body, &result); err != nil {
		return 0, err
	}
	if len(result.Accounts) == 0 {
		return 0, fmt.Errorf("account index %d not found", accountIndex)
	}
	for _, p := range result.Accounts[0].Positions {
		if p.MarketID != marketIndex {
			continue
		}
		mag, err := strconv.ParseFloat(p.Position, 64)
		if err != nil {
			return 0, fmt.Errorf("parse position %q: %w", p.Position, err)
		}
		return float64(p.Sign) * mag, nil
	}
	return 0, nil // no entry for this market — flat
}

// restAccountLimitsResp is the response of GET /api/v1/accountLimits.
// UserTier is the account's fee-tier code ("std", "plus", or a Premium
// variant — see fetchAccountFeeRate). CurrentMakerFeeTick/CurrentTakerFeeTick
// were initially assumed to be raw per-trade fee amounts (mirrored on
// wsAccountTrade.MakerFee/TakerFee), but turned out to just echo this same
// tier/tick identifier, not a dollar amount — confirmed by a live testnet
// trade where the identifier (50) matched exactly but bore no clean scalar
// relationship to the actual USD fee charged. The real fee rate comes from
// Lighter's published account-tier schedule (docs/account-types.md), applied
// to notional client-side — see tierFeeRate.
type restAccountLimitsResp struct {
	Code         int    `json:"code"`
	UserTier     string `json:"user_tier"`
	UserTierName string `json:"user_tier_name"`
}

// tierFeeRate maps a Lighter account-tier code to its published flat
// maker/taker fee rate (fraction of notional, e.g. 0.00005 = 0.5bps), per
// https://apidocs.lighter.xyz/docs/account-types: Standard is 0%, Plus is a
// flat 0.5bps for both maker and taker. Premium's rate instead varies across
// 8 tiers by staked LIT (0.0040%/0.0280% down to 0.0028%/0.0196% maker/taker)
// and isn't looked up here — known is false for it (and for any unrecognized
// tier string), so the caller can log and fall back to 0 rather than risk
// silently misreporting a real fee.
func tierFeeRate(tier string) (rate float64, known bool) {
	switch tier {
	case "std", "standard":
		return 0, true
	case "plus":
		return 0.00005, true
	default:
		return 0, false
	}
}

// fetchAccountFeeRate calls GET /api/v1/accountLimits and returns the flat
// fee rate for accountIndex's current tier (see tierFeeRate). known is false
// for any tier this codebase doesn't have a verified rate for (currently:
// Premium, whose rate additionally depends on staked LIT) — callers should
// treat that as "fee tracking unsupported for this account" rather than
// silently reporting a wrong rate.
func (e *exchangeClient) fetchAccountFeeRate(ctx context.Context, accountIndex int64, authToken string) (rate float64, tier string, known bool, err error) {
	u, _ := url.Parse(strings.TrimRight(e.restURL, "/") + "/api/v1/accountLimits")
	q := u.Query()
	q.Set("account_index", strconv.FormatInt(accountIndex, 10))
	u.RawQuery = q.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return 0, "", false, err
	}
	req.Header.Set("authorization", authToken)

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, "", false, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 400 {
		return 0, "", false, fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var result restAccountLimitsResp
	if err := json.Unmarshal(body, &result); err != nil {
		return 0, "", false, err
	}
	rate, known = tierFeeRate(result.UserTier)
	return rate, result.UserTier, known, nil
}

// amendOrder signs and submits a modify transaction to change price and/or size of a resting order.
// cloid is the clientOrderIndex. newPrice and newBaseAmount are already scaled integers.
func (e *exchangeClient) amendOrder(ctx context.Context, marketIndex int16, cloid int64, newPrice uint32, newBaseAmount int64) (string, error) {
	txType, txInfo, err := e.signer.signModifyOrder(marketIndex, cloid, newBaseAmount, newPrice)
	if err != nil {
		return "", err
	}
	resp, err := e.postTx(ctx, txType, txInfo)
	if err != nil {
		return "", err
	}
	return resp.TxHash, nil
}

// cancelOrder signs and submits a cancel for an existing order.
// orderIndex must be the same value that was used as clientOrderIndex when placing.
func (e *exchangeClient) cancelOrder(ctx context.Context, marketIndex int16, orderIndex int64) error {
	txType, txInfo, err := e.signer.signCancelOrder(marketIndex, orderIndex)
	if err != nil {
		return err
	}
	_, err = e.postTx(ctx, txType, txInfo)
	return err
}
