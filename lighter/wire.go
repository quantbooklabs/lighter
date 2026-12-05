package main

// wire.go holds the subset of the Quantbook wire protocol this service speaks.
// Shapes and JSON tags match the published JSON Schemas in schema/; keep them
// byte-compatible with the schemas when changing anything here.

import (
	"encoding/json"
	"github.com/rs/xid"
	"net/http"
	"time"
)

// Envelope is the common wrapper for every message in the Quantbook protocol.
type Envelope struct {
	ID             string                 `json:"id"`
	Type           string                 `json:"type"`
	Version        string                 `json:"version"`
	TS             int64                  `json:"ts"`
	Seq            int64                  `json:"seq,omitempty"`
	Source         string                 `json:"source"`
	Topic          string                 `json:"topic"`
	Durable        bool                   `json:"durable,omitempty"`
	TTL            int                    `json:"ttl,omitempty"`
	PersistentMeta map[string]interface{} `json:"persistent_meta,omitempty"`
	Routing        *RoutingMeta           `json:"routing,omitempty"`
	Payload        json.RawMessage        `json:"payload"`
	Ack            *AckMeta               `json:"ack,omitempty"`
	ExplorerMeta   map[string]string      `json:"explorer_meta,omitempty"`
	Replayed       bool                   `json:"replayed,omitempty"`
	ReplayMeta     *ReplayMeta            `json:"replay_meta,omitempty"`
}

type RoutingMeta struct {
	ShardKey   string `json:"shard_key,omitempty"`
	Replayable *bool  `json:"replayable,omitempty"`
}

type AckMeta struct {
	ForID  string `json:"for_id"`
	Status string `json:"status"`
	Reason string `json:"reason,omitempty"`
}

type ReplayMeta struct {
	ReplayID   string `json:"replay_id"`
	OriginalTS int64  `json:"original_ts"`
}

// Message types.
const (
	TypeAccount      = "account"
	TypeChanges      = "changes"
	TypeControlAck   = "control.ack"
	TypeControlError = "control.error"
	TypeOrder        = "order"
	TypeOrderSync    = "order.sync"
	TypePosition     = "position"
	TypeSnapshot     = "snapshot"
	TypeTicker       = "ticker"
)

// APIKeyHeader returns the Authorization header used to authenticate the
// GET /ws dial with a per-service API key, or nil when key is empty.
func APIKeyHeader(key string) http.Header {
	if key == "" {
		return nil
	}
	return http.Header{"Authorization": {"Bearer " + key}}
}

// wireProtocolVersion is the Quantbook wire-protocol version ("major.minor")
// this module was built against — it must equal the "protocol" in this
// module's manifest.json (a test enforces it) and is sent on every named
// dial as X-Protocol-Version; the server rejects a missing or incompatible
// one.
const wireProtocolVersion = "1.1"

// ConnectHeaders builds the header set a service sends on its GET /ws dial:
// the optional API-key bearer header plus the service self-identification
// headers. cid is empty on a service's first-ever connect; afterwards it is
// the cid the server returned in the previous control.ack's Ack.Reason.
func ConnectHeaders(apiKey, name, cid string) http.Header {
	h := APIKeyHeader(apiKey)
	if h == nil {
		h = http.Header{}
	}
	if name != "" {
		h.Set("X-Service-Name", name)
		h.Set("X-Protocol-Version", wireProtocolVersion)
	}
	if cid != "" {
		h.Set("X-Service-Cid", cid)
	}
	return h
}

// OrderPayload is the domain body for type="order".
type OrderPayload struct {
	OrderID    string         `json:"order_id"`
	AccountID  string         `json:"account_id,omitempty"` // Quantbook account identifier for multi-account routing
	Symbol     string         `json:"symbol"`
	Side       string         `json:"side"`
	OrigQty    float64        `json:"orig_qty,omitempty"`   // original order size, never changes
	Qty        float64        `json:"qty"`                  // qty relevant to this specific event
	FilledQty  float64        `json:"filled_qty,omitempty"` // cumulative filled so far
	LeavesQty  float64        `json:"leaves_qty,omitempty"` // orig_qty - filled_qty
	Price      float64        `json:"price,omitempty"`
	ReduceOnly bool           `json:"reduce_only,omitempty"` // order may only reduce an existing position, never open/increase one
	PostOnly   bool           `json:"post_only,omitempty"`   // limit order must add liquidity only; ignored for market orders
	Fee        float64        `json:"fee,omitempty"`         // cumulative fee paid for this order so far, quote currency; negative = rebate
	FeeAsset   string         `json:"fee_asset,omitempty"`   // asset the fee is denominated in, when known (e.g. "USDC")
	Status     string         `json:"status"`
	Meta       map[string]any `json:"meta,omitempty"` // arbitrary per-state metadata (action, cloid, hl_oid, …)
}

// BookLevel is one price level in a snapshot order book.
type BookLevel struct {
	Price float64 `json:"price"`
	Size  float64 `json:"size"`
	Side  string  `json:"side"`
}

// SnapshotPayload is the domain body for type="snapshot".
type SnapshotPayload struct {
	Symbol string      `json:"symbol"`
	Book   []BookLevel `json:"book"`
}

// TickerPayload is the domain body for type="ticker".
type TickerPayload struct {
	Symbol    string  `json:"symbol"`
	Price     float64 `json:"price"`
	BestBid   float64 `json:"best_bid"`
	BestAsk   float64 `json:"best_ask"`
	LastSize  float64 `json:"last_size"`
	Side      string  `json:"side"`
	Volume24h float64 `json:"volume_24h"`
}

// ChangesPayload is the domain body for type="changes".
// It wraps any entity that was created, updated, or deleted.
// Data holds the full serialised entity; Deleted signals a removal.
type ChangesPayload struct {
	Deleted bool            `json:"deleted,omitempty"`
	Data    json.RawMessage `json:"data"`
}

// PositionPayload is the domain body for type="position".
type PositionPayload struct {
	Symbol        string  `json:"symbol"`
	Side          string  `json:"side"` // "long" | "short" | "flat"
	Size          float64 `json:"size"` // absolute position size
	EntryPrice    float64 `json:"entry_price,omitempty"`
	MarkPrice     float64 `json:"mark_price,omitempty"`
	LiqPrice      float64 `json:"liq_price,omitempty"`
	UnrealizedPnL float64 `json:"unrealized_pnl,omitempty"`
	Margin        float64 `json:"margin,omitempty"`
	Funding       float64 `json:"funding,omitempty"` // cumulative funding paid/received
	// Fee is the actual cumulative fee paid on this position since it was last
	// flat (resets to 0 whenever the position flattens, mirroring EntryPrice).
	// Only ever non-zero on hyperliquid/lighter/aster — sandbox has no real
	// fee concept and always leaves this 0.
	Fee float64 `json:"fee,omitempty"`
	// FeePercent is the matched route's configured estimated TAKER fee rate
	// (RouteConfig.TakerFeePercent), echoed here purely so the UI can
	// project an exit fee without needing its own copy of route config.
	// Sourced from the taker rate specifically because the only "close
	// position" action wired up client-side (flatten) always submits at
	// market. The route's maker rate (RouteConfig.MakerFeePercent) has
	// no position-level equivalent — it's used only at order-submission time
	// for limit orders (see OrderPayload.Meta's fee_percent key, §8.2).
	FeePercent float64 `json:"fee_percent,omitempty"`
	// FundingRate is the rate applying to the next funding settlement
	// (signed; positive means longs pay shorts), per the venue's own interval.
	FundingRate float64 `json:"funding_rate,omitempty"`
	// NextFundingTime is the unix-millisecond time of the next settlement.
	NextFundingTime int64 `json:"next_funding_time,omitempty"`
	// NextFundingAmount is the estimated signed quote amount this position
	// will receive (+) or pay (-) at the next settlement.
	NextFundingAmount float64 `json:"next_funding_amount,omitempty"`
}

// AccountPayload is the domain body for type="account". AccountID/Venue/Wallet/
// SlippagePct/BookDepth are static, config-derived identity fields; the rest are
// live venue data and are best-effort per venue (0/omitted where unavailable).
type AccountPayload struct {
	AccountID        string            `json:"account_id"`
	Venue            string            `json:"venue"`
	Wallet           string            `json:"wallet,omitempty"` // venue-native identity: address or account index
	SlippagePct      float64           `json:"slippage_pct,omitempty"`
	BookDepth        int               `json:"book_depth,omitempty"`
	Equity           float64           `json:"equity,omitempty"`
	Balance          float64           `json:"balance,omitempty"`
	MarginUsed       float64           `json:"margin_used,omitempty"`
	AvailableBalance float64           `json:"available_balance,omitempty"`
	UnrealizedPnL    float64           `json:"unrealized_pnl,omitempty"`
	Positions        []PositionPayload `json:"positions,omitempty"` // open positions only (side != "flat")
	// TotalFee sums Positions[].Fee (fee paid since each position was last
	// flat) — NOT a lifetime total. It only reflects currently-open
	// positions and drops a symbol's contribution the instant that position
	// closes, since PositionPayload.Fee itself resets on flatten.
	TotalFee float64 `json:"total_fee,omitempty"`
}

// Venue connection status values for VenueStatusData.Status.
const (
	VenueStatusConnected    = "connected"
	VenueStatusReconnecting = "reconnecting"
)

// VenueStatusData is the Data payload of a changes.service.<venue>.venue_status
// envelope — a connector's own report of whether its WebSocket to the exchange
// venue is currently up.
type VenueStatusData struct {
	Status string `json:"status"` // "connected" | "reconnecting"
	Since  int64  `json:"since"`  // unix nanos of the last status transition
}

// NewVenueStatusEvent builds a changes.service.<venue>.venue_status envelope.
// Free-form, non-durable, never replayed; source is the publishing
// connector's own service name.
func NewVenueStatusEvent(source, venue, status string, since int64) *Envelope {
	data, _ := json.Marshal(VenueStatusData{Status: status, Since: since})
	payload, _ := json.Marshal(ChangesPayload{Data: data})
	return &Envelope{
		ID:      xid.New().String(),
		Type:    TypeChanges,
		Version: "1.1",
		TS:      time.Now().UnixNano(),
		Source:  source,
		Topic:   "changes.service." + venue + ".venue_status",
		Payload: payload,
	}
}

// RouteTopics holds the canonical topic prefixes for a route.
type RouteTopics struct {
	Market string `json:"market"`
	Order  string `json:"order"`
}

// RouteConfig is a persistent binding of a symbol to a venue and route_id.
// Stored in BadgerDB under key "route:<route_id>".
type RouteConfig struct {
	RouteID         string  `json:"route_id"`
	AccountID       string  `json:"account_id,omitempty"` // optional: binds this route to a specific account
	Symbol          string  `json:"symbol"`
	Venue           string  `json:"venue"`
	TickSize        float64 `json:"tick_size"`
	BookDepth       int     `json:"book_depth"`
	MakerFeePercent float64 `json:"maker_fee_percent,omitempty"` // optional estimated maker fee rate, in percent — used for limit orders
	TakerFeePercent float64 `json:"taker_fee_percent,omitempty"` // optional estimated taker fee rate, in percent — used for market orders and position-close estimates
	SizeDecimals    int     `json:"size_decimals,omitempty"`     // display precision for order size inputs/ladder rows
	DefaultSize     float64 `json:"default_size,omitempty"`      // pre-filled order size in the order entry form, when DefaultOrderMode is "fixed"
	DefaultTTL      int     `json:"default_ttl,omitempty"`       // pre-filled order TTL in seconds (0 = GTC) in the order entry form

	DefaultOrderType  string `json:"default_order_type,omitempty"`  // pre-selected order type ("limit"/"market") in the order entry form
	DefaultPostOnly   bool   `json:"default_post_only,omitempty"`   // pre-checked post-only flag in the order entry form
	DefaultReduceOnly bool   `json:"default_reduce_only,omitempty"` // pre-checked reduce-only flag in the order entry form
	DefaultShowPnl    bool   `json:"default_show_pnl,omitempty"`    // pre-checked P&L display toggle in the order entry form
	DefaultShowRaw    bool   `json:"default_show_raw,omitempty"`    // pre-checked raw-book display toggle in the order entry form

	// DefaultOrderMode selects how the order entry form's default size and exit
	// target are computed: "balance" (default when empty) sizes them as a
	// percent of the account's available balance; "position" sizes them as a
	// percent of the open position's USD value (size * mark_price), falling
	// back to balance when flat; "fixed" uses DefaultSize/DefaultExitAmount
	// directly instead of a percent.
	DefaultOrderMode   string  `json:"default_order_mode,omitempty"`
	DefaultSizePercent float64 `json:"default_size_percent,omitempty"` // used when DefaultOrderMode is "balance"/"position"
	DefaultExitPercent float64 `json:"default_exit_percent,omitempty"` // used when DefaultOrderMode is "balance"/"position"

	DefaultExitAmount     float64 `json:"default_exit_amount,omitempty"`      // pre-filled profit-target amount for the Position tab's Position Map exit line, when DefaultOrderMode is "fixed"
	DefaultExitAmountUnit string  `json:"default_exit_amount_unit,omitempty"` // unit for DefaultExitAmount: "usd" (default when empty) or "asset"

	Topics       RouteTopics       `json:"topics"`
	ExplorerMeta map[string]string `json:"explorer_meta,omitempty"`
}
