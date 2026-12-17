package synccore

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestIdleCheckDoesNotRewriteHistory(t *testing.T) {
	cfg := taskConfig("example.tasks.v1")
	g, server := gateway(t, cfg)
	c, err := NewClient(t.TempDir(), cfg)
	must(t, err)
	defer c.Close()
	ctx := context.Background()
	must(t, c.Connect(ctx, server.URL, "synthetic-test-code"))
	must(t, c.Sync(ctx))
	local := c.engine
	g.mu.Lock()
	upstream := g.e
	g.mu.Unlock()
	must(t, c.Sync(ctx))
	g.mu.Lock()
	defer g.mu.Unlock()
	if local != c.engine || upstream != g.e {
		t.Fatal("idle exchange rebuilt the engine")
	}
	if _, _, err := Exchange(g.e, g.db, SyncRequest{Packet: Packet{RootID: "other"}}); err == nil {
		t.Fatal("wrong root accepted")
	}
}

func TestStalledExchangeKeepsOutbox(t *testing.T) {
	cfg := taskConfig("example.tasks.v1")
	g, _ := gateway(t, cfg)
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/login" {
			json.NewEncoder(w).Encode(map[string]any{"token": "test", "bundle": g.bundle})
			return
		}
		requests.Add(1)
		json.NewEncoder(w).Encode(SyncResponse{Packet: Packet{RootID: g.bundle.Root.Id}})
	}))
	defer server.Close()
	dir := t.TempDir()
	c, err := NewClient(dir, cfg)
	must(t, err)
	ctx := context.Background()
	must(t, c.Connect(ctx, server.URL, "test"))
	must(t, c.Apply([]Operation{{ID: RandomID(), Record: RandomID(), Kind: "task", Field: "title", Value: "Retained"}}))
	if err = c.Sync(ctx); ErrorCode(err) != "sync_incomplete" || requests.Load() != 1 {
		t.Fatalf("%v in %d requests", err, requests.Load())
	}
	must(t, c.Close())
	c, err = NewClient(dir, cfg)
	must(t, err)
	defer c.Close()
	view, err := c.View()
	must(t, err)
	if view.Pending != 1 || view.Records[0].Value("title") != "Retained" {
		t.Fatal("outbox lost")
	}
}
