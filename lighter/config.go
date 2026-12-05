package main

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"

)

// MarketConfig maps a Lighter market to a Quantbook symbol with its scaling factors.
type MarketConfig struct {
	MarketIndex int16   `yaml:"market_index"` // Lighter market ID (0 = ETH-USDC perp)
	Symbol      string  `yaml:"symbol"`       // Quantbook topic symbol, e.g. "ETH-USDC"
	BaseScale   float64 `yaml:"base_scale"`   // Base asset scale factor, e.g. 1e8 for ETH
	PriceScale  float64 `yaml:"price_scale"`  // Price (quote) scale factor, e.g. 1e6 for USDC
}

// AccountConfig holds credentials for one Lighter account. AccountAddress is
// the L1 wallet address behind the account_index — display-only (Lighter's
// signing/query calls are all keyed by AccountIndex, not the address), used
// to show a recognizable identity in the Accounts tab instead of a bare
// numeric index.
type AccountConfig struct {
	AccountID      string `yaml:"account_id,omitempty"`
	AccountIndex   int64  `yaml:"account_index"`
	AccountAddress string `yaml:"account_address,omitempty"`
	APIKeyIndex    uint8  `yaml:"api_key_index"`
	PrivateKeyHex  string `yaml:"private_key_hex,omitempty"`
}

// Config drives the lighter service.
type Config struct {
	LighterRestURL string `yaml:"lighter_rest_url"`
	LighterWSURL   string `yaml:"lighter_ws_url"`
	// Name is this service's globally-unique identity — must match its
	// services/<name> directory name. Sent as X-Service-Name on the GET /ws
	// dial. Falls back to the process's working-directory basename when
	// absent (see loadConfig).
	Name string `yaml:"name,omitempty"`
	// Venue is optional and falls back to Name when empty.
	Venue          string         `yaml:"venue,omitempty"`
	Markets        []MarketConfig `yaml:"markets"`
	QuantbookWSURL     string         `yaml:"quantbook_ws_url"`
	// QuantbookAPIKey authenticates the GET /ws dial when the Quantbook server has
	// MASTER_PASSWORD set. Generate one via the Explorer "API Keys" panel.
	// Overridden by the QUANTBOOK_API_KEY env var if set.
	QuantbookAPIKey         string  `yaml:"quantbook_api_key,omitempty"`
	ReconnectBaseMs     int     `yaml:"reconnect_base_ms"`
	ReconnectMaxMs      int     `yaml:"reconnect_max_ms"`
	PublishIntervalMs   int     `yaml:"publish_interval_ms"`
	MarketOrderSlippage float64 `yaml:"market_order_slippage_pct"`
	BookDepth           int     `yaml:"book_depth"`

	// Accounts lists per-account credentials and route assignments.
	// When set, the top-level single-account shorthand fields are ignored.
	Accounts []AccountConfig `yaml:"accounts,omitempty"`

	// Single-account shorthand — used when Accounts is empty.
	// PrivateKeyHex is overridden by LIGHTER_PRIVATE_KEY env if set.
	AccountIndex   int64  `yaml:"account_index,omitempty"`
	AccountAddress string `yaml:"account_address,omitempty"`
	APIKeyIndex    uint8  `yaml:"api_key_index,omitempty"`
	PrivateKeyHex  string `yaml:"private_key_hex,omitempty"`

	// AccountTTLSeconds overrides, for this service only, how long durable
	// account snapshots are kept. 0 (the default) uses the Quantbook server's
	// account_ttl_seconds. Account snapshots are written on the periodic
	// durable tick only — see publishAccount.
	AccountTTLSeconds int `yaml:"account_ttl_seconds,omitempty"`

	// AutoStart controls whether the supervisor brings this service back up
	// on Quantbook server boot when its last desired state was "running".
	// Defaults to true; set false to opt out.
	AutoStart bool `yaml:"auto_start"`
}

// resolvedAccounts returns the effective account list. When Accounts is set it
// is returned as-is. Otherwise the top-level shorthand fields are wrapped in a
// single account.
func (cfg *Config) resolvedAccounts() []AccountConfig {
	if len(cfg.Accounts) > 0 {
		return cfg.Accounts
	}
	return []AccountConfig{{
		AccountIndex:   cfg.AccountIndex,
		AccountAddress: cfg.AccountAddress,
		APIKeyIndex:    cfg.APIKeyIndex,
		PrivateKeyHex:  cfg.PrivateKeyHex,
	}}
}

// chainID returns the Lighter chain ID derived from the REST URL.
// 304 = mainnet, 300 = testnet.
func (cfg *Config) chainID() uint32 {
	if strings.Contains(cfg.LighterRestURL, "testnet") {
		return 300
	}
	return 304
}

// marketBySymbol looks up a MarketConfig by Quantbook symbol.
func (cfg *Config) marketBySymbol(symbol string) (*MarketConfig, error) {
	for i := range cfg.Markets {
		if cfg.Markets[i].Symbol == symbol {
			return &cfg.Markets[i], nil
		}
	}
	return nil, fmt.Errorf("no market configured for symbol %q", symbol)
}

const defaultConfigPath = "services/lighter/config.yml"

func defaults() *Config {
	return &Config{
		LighterRestURL: "https://mainnet.zklighter.elliot.ai",
		LighterWSURL:   "wss://mainnet.zklighter.elliot.ai/stream",
		Name:           "lighter",
		Markets: []MarketConfig{
			{MarketIndex: 0, Symbol: "ETH-USDC", BaseScale: 1e8, PriceScale: 1e6},
		},
		QuantbookWSURL:          "ws://localhost:8080/ws",
		ReconnectBaseMs:     500,
		ReconnectMaxMs:      30000,
		PublishIntervalMs:   200,
		MarketOrderSlippage: 0.005,
		BookDepth:           25,
			AutoStart:           true,
	}
}

func loadConfig(path string) (*Config, error) {
	cfg := defaults()
	f, err := os.Open(path)
	if err == nil {
		defer f.Close()
		if err := DecodeReader(f, cfg); err != nil {
			return nil, err
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	applyIdentityFallback(cfg)
	if v := os.Getenv("LIGHTER_PRIVATE_KEY"); v != "" {
		cfg.PrivateKeyHex = v
		// Also propagate to the first account if using the accounts[] form.
		if len(cfg.Accounts) == 1 {
			cfg.Accounts[0].PrivateKeyHex = v
		}
	}
	if v := os.Getenv("QUANTBOOK_API_KEY"); v != "" {
		cfg.QuantbookAPIKey = v
	}
	return cfg, nil
}

// applyIdentityFallback fills in Name/Venue when config.yml (or defaults())
// left them unset. Name never hard-fails on a missing name: — the server-
// side enforcement backstop is ConnectionPolicy rejecting an unknown/over-
// limit dial, not the connector refusing to start.
func applyIdentityFallback(cfg *Config) {
	if cfg.Name == "" {
		if wd, err := os.Getwd(); err == nil {
			cfg.Name = filepath.Base(wd)
		}
		log.Printf("config: no `name:` set; falling back to %q (working directory) — set `name: %s` in config.yml", cfg.Name, cfg.Name)
	}
	if cfg.Venue == "" {
		cfg.Venue = cfg.Name
	}
}
