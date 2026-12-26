package websocket

import (
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
)

func (c *connection) command(cmd command) bool {
	c.take(cmd)
	if cmd.Type == "request" {
		return c.request(cmd)
	}
	return c.change(cmd)
}

func (c *connection) coordinate() {
	check := time.NewTicker(c.gateway.options.RecheckInterval)
	defer check.Stop()
	preferCommand := true
	for {
		// Terminal state and a due full policy check always precede more work.
		select {
		case <-c.client.Done():
			return
		case <-c.violation:
			return
		case <-c.ctx.Done():
			return
		default:
		}
		if _, err := c.client.Check(c.ctx, nil); err != nil {
			return
		}
		if preferCommand {
			select {
			case cmd := <-c.inbound:
				if !c.command(cmd) {
					return
				}
				preferCommand = false
				continue
			default:
			}
		}
		event, ok, err := c.client.Poll()
		if err != nil {
			return
		}
		if ok {
			if _, err = c.client.Check(c.ctx, &event); err != nil {
				return
			}
			raw, err := broadcast.EncodeEvent(event, c.gateway.options.MaxEventBytes)
			if err != nil {
				return
			}
			data := append([]byte(`{"type":"broadcast","event":`), raw...)
			data = append(data, '}')
			if c.write(c.ctx, data) != nil {
				return
			}
			preferCommand = true
			continue
		}
		select {
		case <-c.client.Done():
			return
		case <-c.violation:
			return
		case <-c.ctx.Done():
			return
		case <-c.readFailure:
			return
		case <-check.C:
		case <-c.client.Wake():
		case cmd := <-c.inbound:
			if !c.command(cmd) {
				return
			}
			preferCommand = false
		}
	}
}
