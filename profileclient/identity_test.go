package profileclient

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestAppScopedIdentity(t *testing.T) {
	code := strings.Repeat("x", 48)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct{ App, Code string }
		if r.URL.Path != "/api/v2/sync/identity" || json.NewDecoder(r.Body).Decode(&req) != nil || req.Code != code {
			w.WriteHeader(400)
			return
		}
		switch req.App {
		case "nutraide":
			json.NewEncoder(w).Encode(map[string]string{"account": "editor"})
		case "tasks":
			w.WriteHeader(401)
		default:
			w.WriteHeader(429)
		}
	}))
	defer srv.Close()
	t.Setenv("SYNC_PROFILE_ORIGIN", srv.URL)
	ctx := context.Background()
	if a, err := Resolve(ctx, "nutraide", " "+code+" "); err != nil || a != "editor" {
		t.Fatal(a, err)
	}
	if a, err := Resolve(ctx, "tasks", code); err != nil || a != "" {
		t.Fatal(a, err)
	}
	if _, err := Resolve(ctx, "other", code); err != ErrRateLimited {
		t.Fatal(err)
	}
}
