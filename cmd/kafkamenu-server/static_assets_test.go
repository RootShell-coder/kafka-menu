package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestParseStaticAssetsConfigDefaultsToEmbedded(t *testing.T) {
	config, err := parseStaticAssetsConfig("", "")
	if err != nil {
		t.Fatalf("parse static assets config: %v", err)
	}
	if config.Mode != staticAssetsModeEmbedded {
		t.Fatalf("mode = %q, want embedded", config.Mode)
	}
}

func TestParseStaticAssetsConfigRejectsInvalidMode(t *testing.T) {
	_, err := parseStaticAssetsConfig("invalid", "")
	if err == nil {
		t.Fatal("invalid static assets mode should fail")
	}
}

func TestParseStaticAssetsConfigRequiresFilesystemDir(t *testing.T) {
	_, err := parseStaticAssetsConfig(staticAssetsModeFilesystem, "")
	if err == nil {
		t.Fatal("filesystem static assets mode should require a directory")
	}
}

func TestFilesystemStaticAssetsModeServesFiles(t *testing.T) {
	dir := t.TempDir()
	jsDir := filepath.Join(dir, "js")
	if err := os.MkdirAll(jsDir, 0o755); err != nil {
		t.Fatalf("create js dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "index.html"), []byte("<title>Filesystem UI</title>"), 0o644); err != nil {
		t.Fatalf("write index: %v", err)
	}
	if err := os.WriteFile(filepath.Join(jsDir, "main.js"), []byte("console.log('filesystem');"), 0o644); err != nil {
		t.Fatalf("write main.js: %v", err)
	}

	config, err := parseStaticAssetsConfig(staticAssetsModeFilesystem, dir)
	if err != nil {
		t.Fatalf("parse static assets config: %v", err)
	}
	handler := newHandler(serverConfig{Version: "test", StaticAssets: config}, serverDependencies{})

	for _, tc := range []struct {
		path    string
		content string
	}{
		{path: "/", content: "Filesystem UI"},
		{path: "/js/main.js", content: "filesystem"},
		{path: "/unknown-route", content: "Filesystem UI"},
	} {
		request := httptest.NewRequest(http.MethodGet, tc.path, nil)
		response := httptest.NewRecorder()

		handler.ServeHTTP(response, request)

		if response.Code != http.StatusOK {
			t.Fatalf("%s status = %d, want %d", tc.path, response.Code, http.StatusOK)
		}
		if !strings.Contains(response.Body.String(), tc.content) {
			t.Fatalf("%s body should contain %q", tc.path, tc.content)
		}
		if got := response.Header().Get("Cache-Control"); got != "no-cache" {
			t.Fatalf("%s Cache-Control = %q, want no-cache", tc.path, got)
		}
	}
}
