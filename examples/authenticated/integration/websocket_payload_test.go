package integration

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	memory "github.com/go-hypercube/hypercube-broadcast-memory"
	ws "github.com/go-hypercube/hypercube-broadcast/websocket"
)

// Exercise actual Go-produced Event/result encodings through the native client,
// preserving the foundation contract that application data is arbitrary JSON.
func TestWebSocketServerPayloadCompatibilityWithRealClient(t *testing.T) {
	a := authApp(t)
	f, err := memory.New(broadcast.FanoutOptions{Namespace: "payload-compatibility"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close(context.Background()) }()
	service, err := broadcast.NewService(broadcast.Options{Publisher: f})
	if err != nil {
		t.Fatal(err)
	}
	ready := make(chan struct{}, 1)
	o := websocketLifecycleOptions()
	o.Authenticate = a.AuthenticateWebSocket
	o.Authorize = a.Authorize
	o.AuthorizeMessage = func(context.Context, ws.Identity, ws.Request) error { return nil }
	o.Handler = ws.MessageHandlerFunc(func(ctx context.Context, _ ws.Identity, r ws.Request) (json.RawMessage, error) {
		if r.Action == "fixture.deep" {
			return []byte(strings.Repeat("[", 200) + "null" + strings.Repeat("]", 200)), nil
		}
		payload := json.RawMessage(`{"value":1,"value":2}`)
		if err := service.Publish(ctx, broadcast.Event{Channel: "room.7", Name: "fixture.changed", Data: payload}); err != nil {
			return nil, err
		}
		return payload, nil
	})
	o.OnHealth = func(_ context.Context, h ws.Health) {
		if h.State == ws.HealthConnected {
			select {
			case ready <- struct{}{}:
			default:
			}
		}
	}
	g, err := ws.New(f, o)
	if err != nil {
		t.Fatal(err)
	}
	if err = g.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = g.Close(context.Background()) }()
	<-ready
	tickets, err := a.NewTickets([]byte(strings.Repeat("t", 32)))
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle("/broadcast/ws", tickets.Wrap(g))
	mux.Handle("/broadcast/ws-ticket", tickets.Handler())
	s := httptest.NewServer(mux)
	defer s.Close()
	login, err := a.Login(t.Context(), "alice@example.test", "correct-example-password", true, "127.0.0.1")
	if err != nil {
		t.Fatal(err)
	}
	script := `
import {connectBearerWebSocket} from './clients/bearer-websocket.mjs';
let resolveEvent;const received=new Promise(resolve=>{resolveEvent=resolve});
const client=connectBearerWebSocket({url:process.env.WS_TEST_URL+'/broadcast/ws?channel=room.7',getToken:()=>process.env.WS_TEST_TOKEN,onEvent:e=>{if(e.data.value!==2)throw new Error('wrong application value');resolveEvent();}});
try{await client.ready();const duplicate=await client.request('fixture.duplicate',null);if(duplicate.value!==2)throw new Error('duplicate application keys rejected');await received;let deep=await client.request('fixture.deep',null);for(let i=0;i<200;i++)deep=deep[0];if(deep!==null)throw new Error('deep application data rejected');console.log('server payload compatibility passed');}finally{client.close();}
`
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	command := exec.CommandContext(ctx, "node", "--input-type=module", "-e", script)
	command.Dir = ".."
	command.Env = append(os.Environ(), "WS_TEST_URL="+s.URL, "WS_TEST_TOKEN="+login.Tokens.AccessToken)
	output := &childOutput{}
	command.Stdout = output
	command.Stderr = output
	if err = command.Run(); err != nil {
		t.Fatal("server accepted JSON was rejected by client", err, output.String())
	}
}
