# Lighter

Exchange connector for [Lighter](https://lighter.xyz) (zkLighter perps). Streams market data and manages orders, positions and account equity for one or more accounts.

This service is a **client of a Quantbook server**: it dials the server's WebSocket (`/ws`), publishes
market data, order updates, positions and account equity, and executes the orders the server routes to it.
It does not listen on any port of its own. You need a reachable Quantbook server before it is useful.

## Requirements

- A running Quantbook server (default `ws://localhost:8080/ws`).
- Lighter credentials (see [Credentials](#credentials)).
- At least one **route** on the Quantbook server whose `venue` equals this service's `name` (see [Routes](#routes)).
- Go 1.25+ if building from source.

## Build and run

```bash
go build -o lighter .                       # from this directory
cp config.example.yml config.yml           # then edit
LIGHTER_PRIVATE_KEY=0x... ./lighter -config ./config.yml
```

`-config` defaults to `services/lighter/config.yml` relative to the working directory, so pass it explicitly
when running standalone. Logs go to stdout/stderr. The service reconnects to both the Quantbook server and
the venue with exponential backoff (`reconnect_base_ms` → `reconnect_max_ms`). Config is read once at
startup; restart to apply changes. If you run it under the Quantbook server's process supervisor instead,
start/stop it from the Services panel, logs go to `logs.txt`, and `auto_start: false` stops it being
restarted automatically when the server restarts.

## Configuration

Copy `config.example.yml` (every option is commented there). The fields you will actually touch:

| Field | Meaning |
|---|---|
| `name` | Service identity; also the default `venue`. Must match your routes' `venue`. |
| `lighter_rest_url`, `lighter_ws_url` | Testnet by default. Mainnet: `https://mainnet.zklighter.elliot.ai`, `wss://mainnet.zklighter.elliot.ai/stream`. |
| `markets` | List of `{market_index, symbol, base_scale, price_scale}`. See below. |
| `publish_interval_ms` | Market-data publish cadence (default 200). |
| `market_order_slippage_pct` | Market-order slippage cap as a fraction (`0.005` = 0.5%). |
| `book_depth` | Price levels per side in each book snapshot. |
| `account_index`, `api_key_index`, `private_key_hex` | Single-account credentials. `account_address` is display-only. |
| `accounts` | Multi-account list (`account_id`, `account_index`, `api_key_index`, `private_key_hex`); overrides the single-account fields. |

**Market indexes and scales.** Take `market_index` and the scale factors from the venue's
`GET /api/v1/orderBooks` and match by **symbol**, not by index: testnet has been reseeded before, which
reassigns indexes. A stale index makes the venue reject the subscription (`Invalid Channel`, logged as
`lighter_ws: server error`). `base_scale = 10^size_decimals`, `price_scale = 10^price_decimals`.

### Credentials

- **`account_index`** is your Lighter account number; **`api_key_index`** selects which registered API key signs.
- **`private_key_hex`** is the **L2 API key** private key, not your L1 wallet key.
- Run several accounts with `accounts:` (give each an `account_id`) and point each route's `account_id` at one of them.

Never commit a config containing a real private key. Prefer the `LIGHTER_PRIVATE_KEY` environment variable, which always
overrides `private_key_hex` (single-account setups only), and `QUANTBOOK_API_KEY` for the server API key.

### Authenticating to the Quantbook server

If the server has a master password set, the WebSocket dial and the route lookup need an API key: generate one in
the server's Explorer → **API Keys** panel and set `quantbook_api_key` (or `QUANTBOOK_API_KEY`). Without it you
will see `websocket: bad handshake` (HTTP 401) in the logs.

## Routes

A route binds a symbol to this venue (and, optionally, an account) on the Quantbook server. At startup the
service fetches `GET <server>/routes` and keeps only routes with `venue == name`; it also watches
`changes.<venue>.>` for live route changes. **With no matching route, the service connects but trades nothing.**

```bash
curl -X POST http://localhost:8080/routes -H 'Content-Type: application/json' -d '{
  "route_id": "lighter-1",
  "venue": "lighter",
  "symbol": "ETH-USDC",
  "tick_size": 0.01,
  "book_depth": 20,
  "topics": {"market": "market.lighter.ETH-USDC", "order": "order.lighter.lighter-1.ETH-USDC"}
}'
```

`account_id` must match an `account_id` in the `accounts:` list when you run several accounts; leave it empty
for the single-account shorthand. Optional route fields: `maker_fee_percent` / `taker_fee_percent` (used for fee
estimates), `size_decimals`, and order-entry defaults for the terminal UI.

## What it publishes and consumes

| Direction | Topic | Content |
|---|---|---|
| publishes | `market.lighter.<symbol>` | `ticker` and `snapshot` (order book) envelopes |
| publishes | `order.lighter.<route_id>.<symbol>.<status>` | order lifecycle: `relaying`, `open`, `partial`, `filled`, `cancelled`, `exception` |
| publishes | `position.lighter.<route_id>.<symbol>` | live position: size, entry, mark, liquidation price, uPnL, funding, fees |
| publishes | `account.lighter.<account_id>` | equity, balance, margin used, available balance, open positions |
| publishes | `changes.service.lighter.venue_status` | `connected` / `reconnecting` for the venue socket |
| consumes | `order.lighter.>` | order requests; the topic suffix selects the action: none = place, `.cancel`, `.reprice`, `.resize`, `.sync` |
| consumes | `expiry.lighter.>` | TTL-expiry notices; the order is cancelled on the venue |
| consumes | `changes.lighter.>` | live route add/update/delete |

Orders carry `order_id`, `symbol`, `side` (`buy`/`sell`), `qty`, optional `price` (omit for market),
`reduce_only`, `post_only`. Market orders use `slippage_pct` as a protective cap.

On startup the service **reconciles** its believed-open orders against the venue's actual open orders, so a
restart does not lose track of resting orders.

## Troubleshooting

| Symptom | Likely cause |
|---|---|
| `websocket: bad handshake` | Server has auth on and `quantbook_api_key` is missing/revoked. |
| Connected but no market data | No route with `venue: lighter` for the configured symbol, or the symbol mapping in `symbols`/`markets` is wrong. |
| Orders rejected with `exception` | Check the `message` in the envelope and the logs: usually a signing/credential problem, size/price precision, or insufficient margin. |
| Positions/equity are zero | Wrong account address/index, or credentials belong to a different account than the one holding funds. |
