//go:build frontend && !nofrontend

package main

import (
	"embed"
	"io/fs"
)

//go:embed all:web/out
var frontendEmbedFS embed.FS

func frontendFS() fs.FS {
	assets, err := fs.Sub(frontendEmbedFS, "web/out")
	if err != nil {
		panic(err) // The embed directive requires this directory at build time.
	}
	return assets
}
