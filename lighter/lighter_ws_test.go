package main

import (
	"encoding/json"
	"testing"
)

func TestMergeBook(t *testing.T) {
	t.Run("snapshot initialises empty book", func(t *testing.T) {
		book := &localBook{}
		mergeBook(book, lighterBookUpdate{
			Asks: []lighterLevel{{"3001.0", "1.0"}, {"3002.0", "2.0"}},
			Bids: []lighterLevel{{"2999.0", "1.5"}, {"2998.0", "0.5"}},
		})
		asks, bids := book.snapshot()
		if len(asks) != 2 || len(bids) != 2 {
			t.Fatalf("expected 2 asks, 2 bids; got %d, %d", len(asks), len(bids))
		}
	})

	t.Run("zero-size level is removed", func(t *testing.T) {
		book := &localBook{}
		mergeBook(book, lighterBookUpdate{
			Asks: []lighterLevel{{"3001.0", "1.0"}, {"3002.0", "2.0"}},
		})
		mergeBook(book, lighterBookUpdate{
			Asks: []lighterLevel{{"3001.0", "0"}},
		})
		asks, _ := book.snapshot()
		if len(asks) != 1 {
			t.Fatalf("expected 1 ask after removal; got %d", len(asks))
		}
		if asks[0].Price != "3002.0" {
			t.Errorf("remaining ask should be 3002.0, got %s", asks[0].Price)
		}
	})

	t.Run("existing level size is updated", func(t *testing.T) {
		book := &localBook{}
		mergeBook(book, lighterBookUpdate{
			Bids: []lighterLevel{{"2999.0", "1.0"}},
		})
		mergeBook(book, lighterBookUpdate{
			Bids: []lighterLevel{{"2999.0", "5.0"}},
		})
		_, bids := book.snapshot()
		if len(bids) != 1 || bids[0].Size != "5.0" {
			t.Errorf("expected bid size 5.0; got %v", bids)
		}
	})

	t.Run("new price level is appended", func(t *testing.T) {
		book := &localBook{}
		mergeBook(book, lighterBookUpdate{
			Bids: []lighterLevel{{"2999.0", "1.0"}},
		})
		mergeBook(book, lighterBookUpdate{
			Bids: []lighterLevel{{"2998.0", "2.0"}},
		})
		_, bids := book.snapshot()
		if len(bids) != 2 {
			t.Fatalf("expected 2 bids; got %d", len(bids))
		}
	})

	t.Run("zero-size 8-decimal notation is removed", func(t *testing.T) {
		book := &localBook{}
		mergeBook(book, lighterBookUpdate{
			Asks: []lighterLevel{{"3000.0", "1.0"}},
		})
		mergeBook(book, lighterBookUpdate{
			Asks: []lighterLevel{{"3000.0", "0.00000000"}},
		})
		asks, _ := book.snapshot()
		if len(asks) != 0 {
			t.Fatalf("expected empty asks after zero-decimal removal; got %v", asks)
		}
	})

	t.Run("zero-size in other decimal notations is removed, not stored", func(t *testing.T) {
		for _, zero := range []string{"0.0", "0.0000", "0E-8", "-0"} {
			book := &localBook{}
			mergeBook(book, lighterBookUpdate{
				Asks: []lighterLevel{{"3000.0", "1.0"}},
			})
			mergeBook(book, lighterBookUpdate{
				Asks: []lighterLevel{{"3000.0", zero}},
			})
			asks, _ := book.snapshot()
			if len(asks) != 0 {
				t.Fatalf("zero notation %q: expected empty asks after removal; got %v", zero, asks)
			}
		}
	})

	t.Run("snapshot replaces stale book instead of merging", func(t *testing.T) {
		// Pre-disconnect book: bid at 3000. Price fell while disconnected; the
		// reconnect snapshot has asks below the old bid. Merging (the old
		// behavior) would keep the stale 3000 bid and cross the book.
		book := &localBook{}
		mergeBook(book, lighterBookUpdate{
			Bids: []lighterLevel{{"3000.0", "1.0"}},
			Asks: []lighterLevel{{"3001.0", "1.0"}},
		})
		mergeBook(book, lighterBookUpdate{
			IsSnapshot: true,
			Offset:     100,
			Bids:       []lighterLevel{{"2849.0", "1.0"}},
			Asks:       []lighterLevel{{"2850.0", "1.0"}},
		})
		bid, ask := book.bestBidAsk()
		if bid != 2849.0 || ask != 2850.0 {
			t.Fatalf("snapshot should replace book: bid=%f ask=%f (crossed book means stale levels survived)", bid, ask)
		}
	})

	t.Run("snapshot drops zero-size levels", func(t *testing.T) {
		book := &localBook{}
		mergeBook(book, lighterBookUpdate{
			IsSnapshot: true,
			Asks:       []lighterLevel{{"3000.0", "0.00000000"}, {"3001.0", "1.0"}},
		})
		asks, _ := book.snapshot()
		if len(asks) != 1 || asks[0].Price != "3001.0" {
			t.Fatalf("expected only the non-zero ask; got %v", asks)
		}
	})

	t.Run("delta with non-increasing offset is skipped", func(t *testing.T) {
		book := &localBook{}
		mergeBook(book, lighterBookUpdate{
			IsSnapshot: true,
			Offset:     100,
			Asks:       []lighterLevel{{"3001.0", "1.0"}},
		})
		// duplicate/stale delta — must be ignored
		mergeBook(book, lighterBookUpdate{
			Offset: 100,
			Asks:   []lighterLevel{{"3001.0", "0"}},
		})
		asks, _ := book.snapshot()
		if len(asks) != 1 {
			t.Fatalf("stale-offset delta should be skipped; got %v", asks)
		}
		// newer delta applies
		mergeBook(book, lighterBookUpdate{
			Offset: 101,
			Asks:   []lighterLevel{{"3001.0", "0"}},
		})
		asks, _ = book.snapshot()
		if len(asks) != 0 {
			t.Fatalf("newer-offset delta should apply; got %v", asks)
		}
	})
}

func TestBestBidAsk(t *testing.T) {
	book := &localBook{}
	mergeBook(book, lighterBookUpdate{
		Asks: []lighterLevel{{"3002.0", "1.0"}, {"3001.0", "2.0"}},
		Bids: []lighterLevel{{"2998.0", "1.0"}, {"2999.0", "2.0"}},
	})
	bid, ask := book.bestBidAsk()
	if bid != 2999.0 {
		t.Errorf("best bid: want 2999.0, got %f", bid)
	}
	if ask != 3001.0 {
		t.Errorf("best ask: want 3001.0, got %f", ask)
	}
}

func TestSubscribeUserStats(t *testing.T) {
	w := newLighterWS(&Config{}, nil)
	ch := make(chan json.RawMessage, 1)
	w.subscribeUserStats(42, ch)
	if len(w.statsSubs) != 1 || w.statsSubs[0].accountIndex != 42 {
		t.Fatalf("statsSubs = %+v, want one entry for account 42", w.statsSubs)
	}
}

func TestParseChannelID(t *testing.T) {
	cases := []struct {
		channel string
		want    int
		wantErr bool
	}{
		{"order_book:0", 0, false},
		{"order_book:42", 42, false},
		{"account_all:123", 123, false},
		{"nocouldbecolon", 0, true},
	}
	for _, tc := range cases {
		id, err := parseChannelID(tc.channel)
		if tc.wantErr {
			if err == nil {
				t.Errorf("parseChannelID(%q): expected error", tc.channel)
			}
			continue
		}
		if err != nil {
			t.Errorf("parseChannelID(%q): unexpected error: %v", tc.channel, err)
			continue
		}
		if id != tc.want {
			t.Errorf("parseChannelID(%q) = %d, want %d", tc.channel, id, tc.want)
		}
	}
}
