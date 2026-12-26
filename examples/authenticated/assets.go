// Package assets contains only the example browser clients and demonstration UI.
package assets

import "embed"

// Files contains no application database, keys, passwords or server source.
//
//go:embed clients/cookie-sse.mjs clients/bearer-sse.mjs clients/retry.mjs clients/resync.mjs clients/sse-parser.mjs clients/events.mjs web/*.html web/*.mjs web/*.css
var Files embed.FS
