package connectinstaller

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestInstallerURLUsesSelectedConnectHostAndFixedAgentPort(t *testing.T) {
	got, err := installerURL("https://connect-a.example:8083")
	if err != nil || got != "https://connect-a.example:8090" {
		t.Fatalf("url=%q err=%v", got, err)
	}
	if _, err := installerURL("http://user:secret@connect:8083"); err == nil {
		t.Fatal("credential-bearing Connect URL was accepted")
	}
}

func TestListDecodesManagedComponentManifests(t *testing.T) {
	client := NewClient(testToken)
	client.httpClient.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path != "/v1/plugins" || r.Header.Get("Authorization") != "Bearer "+testToken {
			t.Fatalf("path=%s authorization=%q", r.URL.Path, r.Header.Get("Authorization"))
		}
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{"components":[{"owner":"acme","name":"jdbc","version":"2.0.0"}]}`)), Header: make(http.Header)}, nil
	})
	components, err := client.List(context.Background(), "http://connect:8083")
	if err != nil || len(components) != 1 || components[0].Version != "2.0.0" {
		t.Fatalf("components=%+v err=%v", components, err)
	}
}

const testToken = "0123456789abcdef0123456789abcdef"

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) { return f(request) }
