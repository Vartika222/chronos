// Package ui embeds the built web console (npm run build → ui/dist) so chronos-server stays one binary.
package ui

import (
	"embed"
	"io/fs"
	"net/http"
	"strings"
)

//go:embed all:dist
var dist embed.FS

// Handler serves the console under /ui/. Before a build it serves a page saying how to build it.
func Handler() http.Handler {
	sub, _ := fs.Sub(dist, "dist") // cannot fail: "dist" is the embedded root
	if _, err := fs.Stat(sub, "index.html"); err != nil {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte("The Chronos UI is not built into this binary. Run: npm --prefix ui ci && npm --prefix ui run build, then rebuild chronos-server.\n"))
		})
	}
	files := http.StripPrefix("/ui/", http.FileServerFS(sub))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// index.html must be revalidated so a new binary's UI loads; assets have content hashes in their names.
		if strings.HasPrefix(r.URL.Path, "/ui/assets/") {
			w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
		} else {
			w.Header().Set("Cache-Control", "no-cache")
		}
		files.ServeHTTP(w, r)
	})
}
