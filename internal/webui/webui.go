// Package webui embeds the dependency-free local browser interface for ODmount.
package webui

import (
	"embed"
	"io/fs"
	"net/http"
)

//go:embed static
var assets embed.FS

//go:embed static/icon.png
var IconPNG []byte

// Handler returns an http.Handler serving the embedded ODmount browser UI.
func Handler() http.Handler {
	sub, err := fs.Sub(assets, "static")
	if err != nil {
		panic("webui: embedded static directory missing: " + err.Error())
	}
	return http.FileServer(http.FS(sub))
}
