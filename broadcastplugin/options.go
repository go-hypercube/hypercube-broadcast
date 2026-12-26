package broadcastplugin

import (
	"context"
	"path"
	"reflect"
	"strings"

	"github.com/go-hypercube/go-hypercube/web"
	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/sse"
	ws "github.com/go-hypercube/hypercube-broadcast/websocket"
)

// Options enables a service-only plugin or an optional SSE/WebSocket transports. Lifetime
// is required for either adapter, and never defaults to a transient Boot context.
type Options struct {
	WebSocket           *ws.Options
	WebSocketPath       string
	WebSocketMiddleware []web.Middleware
	Service             broadcast.Options
	SSE                 *sse.Options
	Lifetime            context.Context
	Path                string
	Middleware          []web.Middleware
}

func validPath(value string) bool {
	return strings.HasPrefix(value, "/") && !strings.HasPrefix(value, "//") && path.Clean(value) == value && !strings.ContainsAny(value, "{}*?#%\\ \t\r\n")
}

func nilContext(ctx context.Context) bool {
	if ctx == nil {
		return true
	}
	v := reflect.ValueOf(ctx)
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface, reflect.Func, reflect.Map, reflect.Slice, reflect.Chan:
		return v.IsNil()
	}
	return false
}
