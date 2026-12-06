// Package web embeds the admin console into the broker binary.
package web

import (
	"embed"
	"io/fs"
	"net/http"
)

//go:embed dist
var distFS embed.FS

// Handler returns the console assets. The console is a single page; every
// asset is served from the embedded filesystem so the broker needs no build
// step or external files at runtime.
func Handler() (http.Handler, error) {
	sub, err := fs.Sub(distFS, "dist")
	if err != nil {
		return nil, err
	}
	return http.FileServerFS(sub), nil
}
