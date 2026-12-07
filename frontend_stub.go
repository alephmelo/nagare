//go:build !frontend || nofrontend

package main

import "io/fs"

// A source-only build serves the API without bundled dashboard assets.
func frontendFS() fs.FS { return nil }
