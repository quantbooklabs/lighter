package main

import (
	"fmt"
	"sync"
	"time"

	"github.com/elliottech/lighter-go/client"
	lhttp "github.com/elliottech/lighter-go/client/http"
	"github.com/elliottech/lighter-go/types"
	"github.com/elliottech/lighter-go/types/txtypes"
)

const orderExpiry28Days = 28 * 24 * 60 * 60 * 1000 // milliseconds (SDK uses UnixMilli throughout)

func boolToUint8(b bool) uint8 {
	if b {
		return 1
	}
	return 0
}

// lighterClient signs transactions for one (account, api key) pair. It caches
// the next nonce locally (see reserveNonce/invalidateNonce) so most calls
// avoid the GetNextNonce REST round-trip that FullFillDefaultOps would
// otherwise make before every single order. Safe only because every sign*
// call for a given account is already serialized through that account's
// orderManager.run goroutine (cmd/lighter/orders.go) — nonceMu exists as a
// cheap guard against that invariant ever changing, not because concurrent
// callers are expected today.
type lighterClient struct {
	tx  *client.TxClient
	cfg *Config

	nonceMu   sync.Mutex
	nextNonce int64 // -1 = unseeded; reserveNonce fetches fresh via REST
}

// newLighterClient initialises the lighter-go signing client for one account.
// privateKeyHex is the L2 API private key (generated via lighter-go, not the Ethereum key).
func newLighterClient(cfg *Config, acct AccountConfig) (*lighterClient, error) {
	if acct.PrivateKeyHex == "" {
		return nil, fmt.Errorf("lighter: account %d: private_key_hex not set", acct.AccountIndex)
	}
	if acct.AccountIndex <= 0 {
		return nil, fmt.Errorf("lighter: account_index must be > 0, got %d", acct.AccountIndex)
	}
	httpCli := lhttp.NewClient(cfg.LighterRestURL)
	tx, err := client.CreateClient(httpCli, acct.PrivateKeyHex, cfg.chainID(), acct.APIKeyIndex, acct.AccountIndex)
	if err != nil {
		return nil, fmt.Errorf("lighter: account %d: create client: %w", acct.AccountIndex, err)
	}
	return &lighterClient{tx: tx, cfg: cfg, nextNonce: -1}, nil
}

// reserveNonce returns the next nonce to embed in a signed transaction,
// serving it from the local cache when seeded so signing doesn't pay a
// GetNextNonce REST round-trip on every order. Lazily seeds (and re-seeds
// after invalidateNonce) from the venue on first use.
func (c *lighterClient) reserveNonce() (int64, error) {
	c.nonceMu.Lock()
	defer c.nonceMu.Unlock()
	if c.nextNonce < 0 {
		n, err := c.tx.HTTP().GetNextNonce(c.tx.GetAccountIndex(), c.tx.GetApiKeyIndex())
		if err != nil {
			return 0, fmt.Errorf("fetch nonce: %w", err)
		}
		c.nextNonce = n
	}
	nonce := c.nextNonce
	c.nextNonce++
	return nonce, nil
}

// invalidateNonce discards the cached nonce so the next reserveNonce call
// re-fetches the venue's true next-expected value over REST instead of
// trusting a local counter that may now be ahead of it (e.g. a reserved
// nonce whose transaction was never actually accepted). Called after any
// failed sign or send — see lighter_exchange.go's postTx.
func (c *lighterClient) invalidateNonce() {
	c.nonceMu.Lock()
	c.nextNonce = -1
	c.nonceMu.Unlock()
}

// signCreateOrder signs a GTC (or post-only) limit order and returns the tx
// type byte and JSON tx_info string. postOnly selects the venue's genuine
// post-only time-in-force (txtypes.PostOnly) instead of GoodTillTime.
func (c *lighterClient) signCreateOrder(marketIndex int16, clientOrderIndex, baseAmount int64, price uint32, isAsk, reduceOnly, postOnly bool) (uint8, string, error) {
	isAskByte := uint8(0)
	if isAsk {
		isAskByte = 1
	}
	tif := uint8(txtypes.GoodTillTime)
	if postOnly {
		tif = txtypes.PostOnly
	}
	req := &types.CreateOrderTxReq{
		MarketIndex:      marketIndex,
		ClientOrderIndex: clientOrderIndex,
		BaseAmount:       baseAmount,
		Price:            price,
		IsAsk:            isAskByte,
		Type:             txtypes.LimitOrder,
		TimeInForce:      tif,
		ReduceOnly:       boolToUint8(reduceOnly),
		TriggerPrice:     txtypes.NilOrderTriggerPrice,
		OrderExpiry:      time.Now().UnixMilli() + orderExpiry28Days,
	}
	nonce, err := c.reserveNonce()
	if err != nil {
		return 0, "", fmt.Errorf("reserve nonce: %w", err)
	}
	txInfo, err := c.tx.GetCreateOrderTransaction(req, &types.TransactOpts{Nonce: &nonce})
	if err != nil {
		c.invalidateNonce()
		return 0, "", fmt.Errorf("sign create order: %w", err)
	}
	infoStr, err := txInfo.GetTxInfo()
	if err != nil {
		return 0, "", fmt.Errorf("encode create order tx_info: %w", err)
	}
	return txInfo.GetTxType(), infoStr, nil
}

// signMarketOrder signs an IOC market order with a protective price cap/floor.
// price is the slippage-adjusted worst acceptable price (ask+slippage for buys, bid-slippage for sells).
// Post-only has no meaning for an IOC market order, so there is no postOnly param here.
func (c *lighterClient) signMarketOrder(marketIndex int16, clientOrderIndex, baseAmount int64, price uint32, isAsk, reduceOnly bool) (uint8, string, error) {
	isAskByte := uint8(0)
	if isAsk {
		isAskByte = 1
	}
	req := &types.CreateOrderTxReq{
		MarketIndex:      marketIndex,
		ClientOrderIndex: clientOrderIndex,
		BaseAmount:       baseAmount,
		Price:            price,
		IsAsk:            isAskByte,
		Type:             txtypes.MarketOrder,
		TimeInForce:      txtypes.ImmediateOrCancel,
		ReduceOnly:       boolToUint8(reduceOnly),
		TriggerPrice:     txtypes.NilOrderTriggerPrice,
		OrderExpiry:      txtypes.NilOrderExpiry,
	}
	nonce, err := c.reserveNonce()
	if err != nil {
		return 0, "", fmt.Errorf("reserve nonce: %w", err)
	}
	txInfo, err := c.tx.GetCreateOrderTransaction(req, &types.TransactOpts{Nonce: &nonce})
	if err != nil {
		c.invalidateNonce()
		return 0, "", fmt.Errorf("sign market order: %w", err)
	}
	infoStr, err := txInfo.GetTxInfo()
	if err != nil {
		return 0, "", fmt.Errorf("encode market order tx_info: %w", err)
	}
	return txInfo.GetTxType(), infoStr, nil
}

// signModifyOrder signs a modify (amend) transaction and returns the tx type byte and JSON tx_info string.
// orderIndex is the clientOrderIndex used when placing. baseAmount and price are already scaled integers.
func (c *lighterClient) signModifyOrder(marketIndex int16, orderIndex, baseAmount int64, price uint32) (uint8, string, error) {
	req := &types.ModifyOrderTxReq{
		MarketIndex:  marketIndex,
		Index:        orderIndex,
		BaseAmount:   baseAmount,
		Price:        price,
		TriggerPrice: 0,
	}
	nonce, err := c.reserveNonce()
	if err != nil {
		return 0, "", fmt.Errorf("reserve nonce: %w", err)
	}
	txInfo, err := c.tx.GetModifyOrderTransaction(req, &types.TransactOpts{Nonce: &nonce})
	if err != nil {
		c.invalidateNonce()
		return 0, "", fmt.Errorf("sign modify order: %w", err)
	}
	infoStr, err := txInfo.GetTxInfo()
	if err != nil {
		return 0, "", fmt.Errorf("encode modify order tx_info: %w", err)
	}
	return txInfo.GetTxType(), infoStr, nil
}

// signCancelOrder signs a cancel and returns the tx type byte and JSON tx_info string.
// orderIndex is the same value that was used as clientOrderIndex when placing the order.
func (c *lighterClient) signCancelOrder(marketIndex int16, orderIndex int64) (uint8, string, error) {
	req := &types.CancelOrderTxReq{
		MarketIndex: marketIndex,
		Index:       orderIndex,
	}
	nonce, err := c.reserveNonce()
	if err != nil {
		return 0, "", fmt.Errorf("reserve nonce: %w", err)
	}
	txInfo, err := c.tx.GetCancelOrderTransaction(req, &types.TransactOpts{Nonce: &nonce})
	if err != nil {
		c.invalidateNonce()
		return 0, "", fmt.Errorf("sign cancel order: %w", err)
	}
	infoStr, err := txInfo.GetTxInfo()
	if err != nil {
		return 0, "", fmt.Errorf("encode cancel order tx_info: %w", err)
	}
	return txInfo.GetTxType(), infoStr, nil
}

// authToken returns a 10-minute bearer token for authenticated REST endpoints.
func (c *lighterClient) authToken() (string, error) {
	token, err := c.tx.GetAuthToken(time.Now().Add(10 * time.Minute))
	if err != nil {
		return "", fmt.Errorf("lighter: auth token: %w", err)
	}
	return token, nil
}
