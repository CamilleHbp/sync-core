package appclient

import (
	"context"
	"encoding/json"
	core "github.com/CamilleHbp/sync-core"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestTransientProvisionFailureRetriedUntilConclusive(t *testing.T) {
	cfg := core.Config{Namespace: "example.retry", ValidateOperation: func(core.Operation) error { return nil }}
	bundles, err := core.NewWorkspace(cfg, []string{"owner"})
	if err != nil {
		t.Fatal(err)
	}
	var attempts atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/login":
			json.NewEncoder(w).Encode(map[string]any{"token": "fixture", "bundle": bundles[0]})
		case "/api/v1/native":
			if attempts.Add(1) <= 2 {
				w.WriteHeader(503)
			} else {
				w.WriteHeader(404)
			}
		case "/api/v1/sync":
			json.NewEncoder(w).Encode(core.SyncResponse{Packet: core.Packet{RootID: bundles[0].Root.Id}})
		default:
			w.WriteHeader(404)
		}
	}))
	defer s.Close()
	c, err := New(t.TempDir(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx := context.Background()
	if c.Connect(ctx, s.URL, "test") == nil || c.Sync(ctx) == nil {
		t.Fatal("transient error hidden")
	}
	for range 2 {
		if err := c.Sync(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if attempts.Load() != 3 {
		t.Fatalf("expected 3 attempts, got %d", attempts.Load())
	}
}
