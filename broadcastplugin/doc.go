// Package broadcastplugin optionally binds one validating broadcast Service and
// a native SSE gateway into Hypercube. The explicit application lifetime must
// also be passed to web.Server.Run so streams terminate before plugin cleanup.
// Injected publishers/fanout remain caller-owned and must be closed last.
package broadcastplugin
