package assets

import (
	"embed"
	"io/fs"
	"net/http"
)

//go:embed static/*
var files embed.FS

func StaticFileSystem() http.FileSystem {
	static, err := fs.Sub(files, "static")
	if err != nil {
		panic(err)
	}
	return http.FS(static)
}
