package kafka

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestRefreshableOAuthTokenProviderRefreshesExpiringToken(t *testing.T) {
	var requests atomic.Int32
	issuer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		sequence := requests.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"access_token":"token-%d","token_type":"Bearer","expires_in":1}`, sequence)
	}))
	defer issuer.Close()

	provider, err := newOAuthTokenProvider(ClusterSecret{
		OAuthTokenURL: issuer.URL, OAuthClientID: "client", OAuthClientSecret: "secret",
	}, time.Second)
	if err != nil {
		t.Fatalf("new provider: %v", err)
	}
	first, err := provider.Token()
	if err != nil {
		t.Fatalf("first token: %v", err)
	}
	second, err := provider.Token()
	if err != nil {
		t.Fatalf("second token: %v", err)
	}
	if first.Token == second.Token || requests.Load() != 2 {
		t.Fatalf("tokens = %q, %q; requests = %d, want refresh", first.Token, second.Token, requests.Load())
	}
}

func TestRefreshableOAuthTokenProviderBoundsTokenRequest(t *testing.T) {
	issuer := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		time.Sleep(250 * time.Millisecond)
	}))
	defer issuer.Close()

	provider, err := newOAuthTokenProvider(ClusterSecret{
		OAuthTokenURL: issuer.URL, OAuthClientID: "client", OAuthClientSecret: "secret",
	}, 25*time.Millisecond)
	if err != nil {
		t.Fatalf("new provider: %v", err)
	}
	started := time.Now()
	_, err = provider.Token()
	if err == nil || !strings.Contains(err.Error(), "retrieve OAuth access token") {
		t.Fatalf("token error = %v", err)
	}
	if elapsed := time.Since(started); elapsed > 200*time.Millisecond {
		t.Fatalf("token request took %s, expected bounded timeout", elapsed)
	}
}

func TestOAuthClientCredentialsValidation(t *testing.T) {
	tests := []struct {
		name   string
		secret ClusterSecret
	}{
		{name: "missing endpoint", secret: ClusterSecret{OAuthClientID: "client", OAuthClientSecret: "secret"}},
		{name: "relative endpoint", secret: ClusterSecret{OAuthTokenURL: "/token", OAuthClientID: "client", OAuthClientSecret: "secret"}},
		{name: "endpoint user info", secret: ClusterSecret{OAuthTokenURL: "https://user@example.test/token", OAuthClientID: "client", OAuthClientSecret: "secret"}},
		{name: "duplicate scope", secret: ClusterSecret{OAuthTokenURL: "https://example.test/token", OAuthClientID: "client", OAuthClientSecret: "secret", OAuthScopes: []string{"read", "read"}}},
		{name: "scope whitespace", secret: ClusterSecret{OAuthTokenURL: "https://example.test/token", OAuthClientID: "client", OAuthClientSecret: "secret", OAuthScopes: []string{"not valid"}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if _, err := newOAuthTokenProvider(test.secret, time.Second); err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
}
