package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"time"

	"github.com/gorilla/websocket"
)

// lighterConn is a persistent bidirectional WS connection to the Quantbook server.
// The same instance is reused across reconnects; channels are never closed.
type lighterConn struct {
	send          chan *Envelope
	accountRoutes map[string]chan<- *Envelope
	changesCh     chan *Envelope
	// currentCid persists in memory across reconnect attempts within this
	// process's lifetime (not to disk — a process restart legitimately gets
	// a fresh cid). Empty on the very first dial.
	currentCid string
}

func newLighterConn() *lighterConn {
	return &lighterConn{
		send:          make(chan *Envelope, 256),
		accountRoutes: make(map[string]chan<- *Envelope),
		changesCh:     make(chan *Envelope, 64),
	}
}

func (c *lighterConn) addAccountRoute(accountID string, ch chan<- *Envelope) {
	c.accountRoutes[accountID] = ch
}

func (c *lighterConn) routeOrder(env *Envelope) {
	var p OrderPayload
	if json.Unmarshal(env.Payload, &p) == nil && p.AccountID != "" {
		ch, ok := c.accountRoutes[p.AccountID]
		if !ok {
			log.Printf("quantbook: no account for account_id=%s — check accounts config", p.AccountID)
			return
		}
		select {
		case ch <- env:
		default:
		}
		return
	}
	// No account_id in payload.
	// "" key is registered when the account has no account_id configured (default/single-account).
	if ch, ok := c.accountRoutes[""]; ok {
		select {
		case ch <- env:
		default:
		}
		return
	}
	// All accounts have explicit IDs — dispatch only if unambiguous.
	if len(c.accountRoutes) == 1 {
		for _, ch := range c.accountRoutes {
			select {
			case ch <- env:
			default:
			}
		}
		return
	}
	if len(c.accountRoutes) > 1 {
		log.Printf("quantbook: order on %s has no account_id — ambiguous across %d accounts, discarded", env.Topic, len(c.accountRoutes))
	}
}

type quantbookPubFrame struct {
	Cmd  string    `json:"cmd"`
	Body *Envelope `json:"body"`
}

// reconnectLoop dials the Quantbook server and retries with exponential backoff
// until ctx is cancelled.
func (c *lighterConn) reconnectLoop(ctx context.Context, cfg *Config) {
	backoff := cfg.ReconnectBaseMs
	for {
		if ctx.Err() != nil {
			return
		}
		start := time.Now()
		if err := c.connect(ctx, cfg); err != nil && ctx.Err() == nil {
			log.Printf("quantbook: %v — reconnecting in %dms", err, backoff)
		}
		if ctx.Err() != nil {
			return
		}
		if time.Since(start) > 10*time.Second {
			backoff = cfg.ReconnectBaseMs
		}
		jitter := int(float64(backoff) * (0.9 + 0.2*rand.Float64()))
		select {
		case <-time.After(time.Duration(jitter) * time.Millisecond):
		case <-ctx.Done():
			return
		}
		if backoff*2 < cfg.ReconnectMaxMs {
			backoff *= 2
		} else {
			backoff = cfg.ReconnectMaxMs
		}
	}
}

// connect manages one WS connection lifetime: handshake, subscribe, then
// pumping reads and writes until ctx is cancelled or an error occurs.
func (c *lighterConn) connect(ctx context.Context, cfg *Config) error {
	ws, resp, err := websocket.DefaultDialer.DialContext(ctx, cfg.QuantbookWSURL, ConnectHeaders(cfg.QuantbookAPIKey, cfg.Name, c.currentCid))
	if err != nil {
		if resp != nil && (resp.StatusCode == http.StatusConflict || resp.StatusCode == http.StatusBadRequest) {
			log.Printf("quantbook: REJECTED (%d): dial refused for service %q — check for a duplicate process or a misconfigured name; will keep retrying", resp.StatusCode, cfg.Name)
		}
		return fmt.Errorf("dial: %w", err)
	}
	defer ws.Close()

	// Read and validate the initial control.ack.
	ws.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, raw, err := ws.ReadMessage()
	if err != nil {
		return fmt.Errorf("handshake: %w", err)
	}
	ws.SetReadDeadline(time.Time{})

	var ack Envelope
	if json.Unmarshal(raw, &ack) != nil || ack.Type != TypeControlAck {
		return fmt.Errorf("expected control.ack, got type=%q", ack.Type)
	}
	if ack.Ack != nil {
		c.currentCid = ack.Ack.Reason
	}

	// Subscribe to order and changes events for this venue.
	for _, topic := range []string{
		"order." + cfg.Venue + ".>",
		"changes." + cfg.Venue + ".>",
		"expiry." + cfg.Venue + ".>",
	} {
		frame, _ := json.Marshal(map[string]string{"cmd": "sub", "topic": topic})
		if err := ws.WriteMessage(websocket.TextMessage, frame); err != nil {
			return fmt.Errorf("subscribe %s: %w", topic, err)
		}
	}
	log.Printf("quantbook: connected cid=%s", c.currentCid)

	// Close WS when ctx is cancelled so the read loop unblocks.
	go func() { <-ctx.Done(); ws.Close() }()

	// Write pump: drain the send channel and publish each envelope.
	go func() {
		defer ws.Close()
		for {
			select {
			case <-ctx.Done():
				return
			case env, ok := <-c.send:
				if !ok {
					return
				}
				data, err := json.Marshal(quantbookPubFrame{Cmd: "pub", Body: env})
				if err != nil {
					continue
				}
				ws.SetWriteDeadline(time.Now().Add(5 * time.Second))
				if err := ws.WriteMessage(websocket.TextMessage, data); err != nil {
					log.Printf("quantbook: write: %v", err)
					return
				}
			}
		}
	}()

	// Read loop: route incoming order envelopes by route_id.
	for {
		_, raw, err := ws.ReadMessage()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("read: %w", err)
		}
		var env Envelope
		if json.Unmarshal(raw, &env) != nil {
			continue
		}
		switch env.Type {
		case TypeOrder, TypeOrderSync:
			c.routeOrder(&env)
		case TypeChanges:
			select {
			case c.changesCh <- &env:
			default:
			}
		case TypeControlError:
			log.Printf("quantbook: control.error: %s", string(env.Payload))
		}
	}
}
