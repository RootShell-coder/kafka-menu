package main

import (
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"strings"

	webassets "github.com/RootShell-coder/kafka-menu/web/assets"
)

const (
	staticAssetsModeEmbedded   = "embedded"
	staticAssetsModeFilesystem = "filesystem"
)

type staticAssetsConfig struct {
	Mode string
	Dir  string
}

func parseStaticAssetsConfig(mode, dir string) (staticAssetsConfig, error) {
	mode = strings.ToLower(strings.TrimSpace(mode))
	dir = strings.TrimSpace(dir)
	if mode == "" {
		mode = staticAssetsModeEmbedded
	}

	switch mode {
	case staticAssetsModeEmbedded:
		return staticAssetsConfig{Mode: staticAssetsModeEmbedded}, nil
	case staticAssetsModeFilesystem:
		if dir == "" {
			return staticAssetsConfig{}, fmt.Errorf("STATIC_ASSETS_DIR is required when STATIC_ASSETS_MODE=filesystem")
		}
		info, err := os.Stat(dir)
		if err != nil {
			return staticAssetsConfig{}, fmt.Errorf("stat static assets dir %q: %w", dir, err)
		}
		if !info.IsDir() {
			return staticAssetsConfig{}, fmt.Errorf("static assets path %q is not a directory", dir)
		}
		return staticAssetsConfig{Mode: staticAssetsModeFilesystem, Dir: dir}, nil
	default:
		return staticAssetsConfig{}, fmt.Errorf("unsupported STATIC_ASSETS_MODE %q", mode)
	}
}

func (c staticAssetsConfig) fileSystem() http.FileSystem {
	if c.Mode == staticAssetsModeFilesystem {
		return http.Dir(c.Dir)
	}
	return webassets.StaticFileSystem()
}

func spaFileServer(fileSystem http.FileSystem) http.Handler {
	files := http.FileServer(fileSystem)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		// Asset names are stable across builds, so browsers must revalidate them.
		w.Header().Set("Cache-Control", "no-cache")

		path := strings.TrimPrefix(r.URL.Path, "/")
		if path == "" {
			path = "index.html"
		}
		file, err := fileSystem.Open(path)
		if err == nil {
			_ = file.Close()
			files.ServeHTTP(w, r)
			return
		}
		if !errors.Is(err, fs.ErrNotExist) {
			http.Error(w, "static file error", http.StatusInternalServerError)
			return
		}
		r2 := new(http.Request)
		*r2 = *r
		r2.URL.Path = "/"
		files.ServeHTTP(w, r2)
	})
}
