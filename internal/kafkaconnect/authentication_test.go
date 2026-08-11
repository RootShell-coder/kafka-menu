package kafkaconnect

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestListPluginsUsesBasicAuthentication(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		username, password, ok := r.BasicAuth()
		if !ok || username != "connect-user" || password != "connect-password" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte(`[]`))
	}))
	defer server.Close()

	plugins, err := NewService().ListPlugins(context.Background(), Config{
		URL: server.URL, AuthType: "basic", Username: "connect-user", Password: "connect-password",
	})
	if err != nil || len(plugins) != 0 {
		t.Fatalf("authenticated plugins=%#v err=%v", plugins, err)
	}
}
