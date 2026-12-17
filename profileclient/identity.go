// Package profileclient resolves account keys for a configured application.
package profileclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

// Endpoint restricts profile requests to the configured HTTPS host or a local test server.
func Endpoint(path string) (string, error) {
	origin := strings.TrimRight(os.Getenv("SYNC_PROFILE_ORIGIN"), "/")
	u, err := url.Parse(origin)
	if err != nil || u.Host == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" || (u.Scheme != "https" && !(u.Scheme == "http" && (u.Hostname() == "localhost" || net.ParseIP(u.Hostname()).IsLoopback()))) {
		return "", errors.New("invalid sync profile origin")
	}
	return origin + path, nil
}

var ErrRateLimited = errors.New("profile rate limited")

// Resolve returns an empty account for an invalid key or an unconfigured service.
func Resolve(ctx context.Context, app, code string) (string, error) {
	code = strings.TrimSpace(code)
	if app == "" || os.Getenv("SYNC_PROFILE_ORIGIN") == "" || len(code) < 32 || len(code) > 128 {
		return "", nil
	}
	endpoint, err := Endpoint("/api/v2/sync/identity")
	if err != nil {
		return "", err
	}
	body, err := json.Marshal(map[string]string{"app": app, "code": code})
	if err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	client := http.Client{Timeout: 6 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	res, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer res.Body.Close()
	if res.StatusCode == http.StatusTooManyRequests {
		return "", ErrRateLimited
	}
	if res.StatusCode == http.StatusUnauthorized {
		return "", nil
	}
	if res.StatusCode != http.StatusOK {
		return "", errors.New("sync identity service unavailable")
	}
	var identity struct{ Account string }
	if err := json.NewDecoder(io.LimitReader(res.Body, 16384)).Decode(&identity); err != nil || identity.Account == "" {
		return "", errors.New("invalid sync identity response")
	}
	return identity.Account, nil
}
