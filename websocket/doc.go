// Package websocket supplies bounded native WebSocket protocol primitives for
// the shared broadcasting foundation. Commands are never replayed; a lost
// reply after execution has an unknown outcome. Application callbacks must
// honor contexts, and only explicit ClientError fields are safe for clients.
package websocket
