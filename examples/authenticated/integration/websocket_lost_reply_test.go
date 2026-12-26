package integration

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"
)

// dropResultTransport preserves the real HTTP/1.1 Upgrade and native unmasked
// server frames. It deliberately loses ONE small final result after a commit;
// all copy loops, buffers and connections remain owned by failureProxy.
func dropResultTransport(dropped chan struct{}, stopped <-chan struct{}) func(net.Conn, net.Conn) {
	var once sync.Once
	return func(client, upstream net.Conn) {
		copied := make(chan struct{})
		go func() {
			defer close(copied)
			_, _ = io.Copy(upstream, client)
			_ = client.Close()
			_ = upstream.Close()
		}()
		defer func() { _ = client.Close(); _ = upstream.Close(); <-copied }()
		reader := bufio.NewReaderSize(upstream, 8192)
		header := make([]byte, 0, 8192)
		for {
			line, err := reader.ReadSlice('\n')
			if err != nil || len(header)+len(line) > 8192 {
				return
			}
			header = append(header, line...)
			if string(line) == "\r\n" {
				break
			}
		}
		if _, err := client.Write(header); err != nil {
			return
		}
		if !strings.HasPrefix(string(header), "HTTP/1.1 101 ") {
			_, _ = io.Copy(client, reader)
			return
		}
		for {
			prefix := make([]byte, 2)
			if _, err := io.ReadFull(reader, prefix); err != nil {
				return
			}
			if prefix[1]&128 != 0 {
				return
			}
			size := uint64(prefix[1] & 127)
			switch size {
			case 126:
				extra := make([]byte, 2)
				if _, err := io.ReadFull(reader, extra); err != nil {
					return
				}
				prefix = append(prefix, extra...)
				size = uint64(binary.BigEndian.Uint16(extra))
			case 127:
				extra := make([]byte, 8)
				if _, err := io.ReadFull(reader, extra); err != nil {
					return
				}
				prefix = append(prefix, extra...)
				size = binary.BigEndian.Uint64(extra)
			}
			if size > 65536+64 {
				return
			}
			payload := make([]byte, int(size))
			if _, err := io.ReadFull(reader, payload); err != nil {
				return
			}
			if prefix[0] == 0x81 {
				var envelope struct {
					Type string `json:"type"`
					ID   string `json:"id"`
				}
				if json.Unmarshal(payload, &envelope) == nil && envelope.Type == "result" && envelope.ID == "1" {
					once.Do(func() { close(dropped) })
					select {
					case <-stopped:
					case <-copied:
					}
					return
				}
			}
			if _, err := client.Write(append(prefix, payload...)); err != nil {
				return
			}
		}
	}
}

func TestWebSocketLostReplyReconnectsAcrossLoadBalancerWithoutReplay(t *testing.T) {
	endpoint := os.Getenv("BROADCAST_TEST_REDIS_ADDR")
	if endpoint == "" {
		endpoint = "127.0.0.1:16379"
	}
	a := authApp(t)
	gateway := buildBinary(t, "websocket")
	namespace := "ws-lost-reply-" + time.Now().Format("150405.000000000")
	first := startGateway(t, gateway, a, "redis", endpoint, namespace, "", "")
	second := startGateway(t, gateway, a, "redis", endpoint, namespace, "", "")
	dropped := make(chan struct{})
	cut := newTransportProxy(t, first.address, dropResultTransport(dropped, first.done))
	balancer := roundRobinGateway(t, cut.listener.Addr().String(), second.address)
	login, err := a.Login(t.Context(), "alice@example.test", "correct-example-password", true, "127.0.0.1")
	if err != nil {
		t.Fatal(err)
	}
	script := `
import {connectBearerWebSocket} from './clients/bearer-websocket.mjs';
import {OutcomeUnknown} from './clients/websocket-client.mjs';
const endpoint=process.env.WS_TEST_URL;let connections=0;
const client=connectBearerWebSocket({url:endpoint+'/broadcast/ws?channel=room.7',getToken:()=>process.env.WS_TEST_TOKEN,onState:s=>{if(s.status==='connected')connections++;},refetch:async()=>undefined});
try{
 await client.ready();let unknown=false;
 try{await client.request('chat.send',{roomId:'7',text:'Commit once, lose reply'});}catch(error){if(!(error instanceof OutcomeUnknown))throw error;unknown=true;}
 if(!unknown)throw new Error('lost reply was presented as confirmed');
 if(client.channels().length!==0)throw new Error('disconnected membership remained acknowledged');
 await client.ready();if(JSON.stringify(client.channels())!==JSON.stringify(['room.7']))throw new Error('fresh membership was not acknowledged');const state=await fetch(endpoint+'/demo/state?channel=room.7',{headers:{Authorization:'Bearer '+process.env.WS_TEST_TOKEN}}).then(r=>r.json());
 if(connections!==2||state.revision!==1)throw new Error('reconnect replayed side effect or did not refetch shared state');
 console.log(JSON.stringify({unknown,connections,revision:state.revision}));
}finally{client.close();}
`
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	controllerDone := make(chan struct{})
	go func() {
		defer close(controllerDone)
		select {
		case <-dropped:
			first.stop(t)
		case <-ctx.Done():
		}
	}()
	defer func() { cancel(); <-controllerDone }()
	command := exec.CommandContext(ctx, "node", "--input-type=module", "-e", script)
	command.Dir = ".."
	command.Env = append(os.Environ(), "WS_TEST_URL="+balancer.URL, "WS_TEST_TOKEN="+login.Tokens.AccessToken)
	output := &childOutput{}
	command.Stdout = output
	command.Stderr = output
	if err = command.Run(); err != nil {
		t.Fatal("real client reconnect", err, output.String())
	}
	select {
	case <-dropped:
	default:
		t.Fatal("test did not lose a real server result")
	}
	var count int
	if err = a.DB.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM broadcast_example_messages").Scan(&count); err != nil || count != 1 {
		t.Fatal("action replayed", count, err)
	}
	// Rolling restart: A can leave after its lost request; a new native connection
	// is accepted by B with the same credentials and current authoritative state.
	first.stop(t)
	cookie, err := a.Login(t.Context(), "alice@example.test", "correct-example-password", false, "127.0.0.1")
	if err != nil {
		t.Fatal(err)
	}
	wire := wsConnect(t, second.address, cookie.Cookie, []string{"room.7"})
	wsSend(t, wire, `{"type":"subscribe","id":"1","channels":["room.7"]}`)
	if string(wire.next(t)["type"]) != `"subscribed"` {
		t.Fatal("surviving instance lost credentials/membership")
	}
	second.stop(t)
}
