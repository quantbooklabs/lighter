package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/elliottech/lighter-go/client"
)

// fakeNonceHTTP is a minimal client.MinimalHTTPClient that counts
// GetNextNonce calls and returns an incrementing nonce sequence, standing in
// for the venue's REST endpoint in tests that only care about how often
// lighterClient hits it.
type fakeNonceHTTP struct {
	calls int
	next  int64
}

func (f *fakeNonceHTTP) GetNextNonce(accountIndex int64, apiKeyIndex uint8) (int64, error) {
	f.calls++
	n := f.next
	f.next++
	return n, nil
}

func (f *fakeNonceHTTP) GetApiKey(accountIndex int64, apiKeyIndex uint8) (string, error) {
	return "", nil
}

func (f *fakeNonceHTTP) InvalidateApiKeys(accountIndex int64) {}

// testPrivateKeyHex is an arbitrary 40-byte key acceptable to
// signer.NewKeyManager — its value doesn't matter, only its length, since
// these tests never verify a signature against the venue.
const testPrivateKeyHex = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f2021222324252627"

func newTestLighterClient(t *testing.T, http client.MinimalHTTPClient) *lighterClient {
	t.Helper()
	tx, err := client.NewTxClient(http, testPrivateKeyHex, 1, 0, 300)
	if err != nil {
		t.Fatalf("NewTxClient: %v", err)
	}
	return &lighterClient{tx: tx, cfg: &Config{}, nextNonce: -1}
}

func TestReserveNonce_CachesAcrossCalls(t *testing.T) {
	fake := &fakeNonceHTTP{next: 100}
	c := newTestLighterClient(t, fake)

	for i, want := range []int64{100, 101, 102} {
		got, err := c.reserveNonce()
		if err != nil {
			t.Fatalf("reserveNonce[%d]: %v", i, err)
		}
		if got != want {
			t.Fatalf("reserveNonce[%d] = %d, want %d", i, got, want)
		}
	}
	if fake.calls != 1 {
		t.Fatalf("GetNextNonce called %d times, want 1 (only the initial seed)", fake.calls)
	}
}

func TestInvalidateNonce_ForcesRefetch(t *testing.T) {
	fake := &fakeNonceHTTP{next: 5}
	c := newTestLighterClient(t, fake)

	if _, err := c.reserveNonce(); err != nil {
		t.Fatalf("reserveNonce: %v", err)
	}
	if fake.calls != 1 {
		t.Fatalf("GetNextNonce called %d times, want 1", fake.calls)
	}

	c.invalidateNonce()

	got, err := c.reserveNonce()
	if err != nil {
		t.Fatalf("reserveNonce after invalidate: %v", err)
	}
	if fake.calls != 2 {
		t.Fatalf("GetNextNonce called %d times, want 2 (one re-fetch after invalidate)", fake.calls)
	}
	// The venue's counter has moved on since the first (unconsumed) reservation.
	if got != 6 {
		t.Fatalf("reserveNonce after invalidate = %d, want 6", got)
	}
}

func TestPostTx_InvalidatesNonceOnRejection(t *testing.T) {
	fake := &fakeNonceHTTP{next: 1}
	lc := newTestLighterClient(t, fake)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"code": 21104, "message": "invalid nonce"})
	}))
	defer srv.Close()

	exchange := &exchangeClient{signer: lc, restURL: srv.URL}

	if _, err := exchange.placeOrder(context.Background(), 0, 1, 100, 200, false, false, false); err == nil {
		t.Fatal("placeOrder: expected error from rejected sendTx, got nil")
	} else if !strings.Contains(err.Error(), "invalid nonce") {
		t.Fatalf("placeOrder error = %v, want it to mention the venue's rejection", err)
	}
	if fake.calls != 1 {
		t.Fatalf("GetNextNonce called %d times after first rejected order, want 1", fake.calls)
	}

	if _, err := exchange.placeOrder(context.Background(), 0, 2, 100, 200, false, false, false); err == nil {
		t.Fatal("placeOrder: expected error from rejected sendTx, got nil")
	}
	if fake.calls != 2 {
		t.Fatalf("GetNextNonce called %d times after second order, want 2 (invalidateNonce should force a re-fetch)", fake.calls)
	}
}

func TestSignCreateOrder_ReduceOnlyAndPostOnly(t *testing.T) {
	fake := &fakeNonceHTTP{next: 1}
	c := newTestLighterClient(t, fake)

	cases := []struct {
		name           string
		reduceOnly     bool
		postOnly       bool
		wantReduceOnly float64
		wantTIF        float64
	}{
		{"neither", false, false, 0, 1 /* GoodTillTime */},
		{"reduceOnly", true, false, 1, 1},
		{"postOnly", false, true, 0, 2 /* PostOnly */},
		{"both", true, true, 1, 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, infoStr, err := c.signCreateOrder(0, 1, 100, 200, false, tc.reduceOnly, tc.postOnly)
			if err != nil {
				t.Fatalf("signCreateOrder: %v", err)
			}
			var got map[string]any
			if err := json.Unmarshal([]byte(infoStr), &got); err != nil {
				t.Fatalf("unmarshal tx_info: %v", err)
			}
			if got["ReduceOnly"] != tc.wantReduceOnly {
				t.Errorf("ReduceOnly = %v, want %v", got["ReduceOnly"], tc.wantReduceOnly)
			}
			if got["TimeInForce"] != tc.wantTIF {
				t.Errorf("TimeInForce = %v, want %v", got["TimeInForce"], tc.wantTIF)
			}
		})
	}
}

func TestSignMarketOrder_ReduceOnly(t *testing.T) {
	fake := &fakeNonceHTTP{next: 1}
	c := newTestLighterClient(t, fake)

	for _, reduceOnly := range []bool{false, true} {
		_, infoStr, err := c.signMarketOrder(0, 1, 100, 200, false, reduceOnly)
		if err != nil {
			t.Fatalf("signMarketOrder(reduceOnly=%v): %v", reduceOnly, err)
		}
		var got map[string]any
		if err := json.Unmarshal([]byte(infoStr), &got); err != nil {
			t.Fatalf("unmarshal tx_info: %v", err)
		}
		want := float64(0)
		if reduceOnly {
			want = 1
		}
		if got["ReduceOnly"] != want {
			t.Errorf("reduceOnly=%v: ReduceOnly = %v, want %v", reduceOnly, got["ReduceOnly"], want)
		}
	}
}

func TestPostTx_SuccessDoesNotRefetch(t *testing.T) {
	fake := &fakeNonceHTTP{next: 1}
	lc := newTestLighterClient(t, fake)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"code": 200, "tx_hash": "0xabc"})
	}))
	defer srv.Close()

	exchange := &exchangeClient{signer: lc, restURL: srv.URL}

	for i, cloid := range []int64{1, 2, 3} {
		if _, err := exchange.placeOrder(context.Background(), 0, cloid, 100, 200, false, false, false); err != nil {
			t.Fatalf("placeOrder[%d]: %v", i, err)
		}
	}
	if fake.calls != 1 {
		t.Fatalf("GetNextNonce called %d times across 3 successful orders, want 1", fake.calls)
	}
}
