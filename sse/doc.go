// Package sse adapts a borrowed broadcast.Fanout to native server-sent events.
// Start owns the backend lifetime; Close joins streams without closing Fanout.
// Clients must refetch authoritative state after ready/reset; IDs are correlation
// values, never replay cursors. Exclude streams from buffering, compression and
// short request-timeout middleware. Writers must support ResponseController.
package sse
