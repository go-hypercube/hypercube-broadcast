package websocket

import (
	"encoding/json"
	"errors"
	"sort"
)

// change uses the same registry primitive as admission. That primitive captures
// early additions and purges removals. The coordinator writes the complete ACK
// before dequeuing another event, establishing the protocol membership boundary.
func (c *connection) change(cmd command) bool {
	ctx, cancel := c.callbackContext(c.gateway.options.CallbackTimeout)
	var err error
	if cmd.Type == "subscribe" {
		err = c.client.Change(ctx, cmd.Channels, nil)
	} else {
		err = c.client.Change(ctx, nil, cmd.Channels)
	}
	cancel()
	if err != nil {
		if c.client.Termination().Reason == "" {
			code, message := "", ""
			switch {
			case errors.Is(err, ErrForbidden):
				code, message = "forbidden", "Channel is forbidden"
			case errors.Is(err, ErrCapacity):
				code, message = "capacity", "Channel capacity is exhausted"
			}
			if code != "" {
				return c.write(c.ctx, encodeError(cmd.ID, &ClientError{Code: code, Message: message}, c.gateway.options.MaxResultBytes)) == nil
			}
		}
		c.terminal()
		return false
	}
	members := make(map[string]bool, len(c.channels)+len(cmd.Channels))
	for _, ch := range c.channels {
		members[ch] = true
	}
	for _, ch := range cmd.Channels {
		if cmd.Type == "subscribe" {
			members[ch] = true
		} else {
			delete(members, ch)
		}
	}
	channels := make([]string, 0, len(members))
	for ch := range members {
		channels = append(channels, ch)
	}
	sort.Strings(channels)
	c.channels = channels
	kind := "subscribed"
	if cmd.Type == "unsubscribe" {
		kind = "unsubscribed"
	}
	frame, err := json.Marshal(struct {
		Type     string   `json:"type"`
		ID       string   `json:"id"`
		Channels []string `json:"channels"`
	}{kind, cmd.ID, channels})
	limit, _ := controlLimit(c.gateway.options.MaxChannelsPerConnection)
	if err != nil || len(frame) > limit {
		return false
	}
	return c.write(c.ctx, frame) == nil
}
