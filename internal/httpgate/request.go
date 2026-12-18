package httpgate

import (
	"net/http"
	"net/url"
	"sort"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
)

// Limits are finite input bounds; AllowEmpty is explicit for each transport.
type Limits struct {
	AllowEmpty               bool
	MaxURLBytes, MaxChannels int
}

// Validate checks raw query and explicit logical inputs before deduplication.
// It never interprets query fields as authenticated identity or credentials.
func Validate(r *http.Request, channels []string, limits Limits) error {
	if r == nil || r.URL == nil || limits.MaxURLBytes <= 0 || limits.MaxChannels <= 0 {
		return &requestError{400, broadcast.ErrInvalidEvent}
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		return &requestError{405, broadcast.ErrInvalidEvent}
	}
	uri := r.RequestURI
	if uri == "" {
		uri = r.URL.RequestURI()
	}
	if len(uri) > limits.MaxURLBytes {
		return &requestError{414, broadcast.ErrTooLarge}
	}
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || len(query["channel"]) > limits.MaxChannels {
		return &requestError{400, broadcast.ErrInvalidEvent}
	}
	if len(channels) > limits.MaxChannels || len(channels) == 0 && !limits.AllowEmpty {
		return &requestError{400, broadcast.ErrInvalidEvent}
	}
	for _, channel := range channels {
		if _, err := broadcast.ChannelTopic("validation", channel); err != nil {
			return &requestError{400, broadcast.ErrInvalidEvent}
		}
	}
	return nil
}

// Channels parses exact repeated channel values and returns sorted unique names.
// Raw duplicates count against the input bound before deduplication.
func Channels(r *http.Request, limits Limits) ([]string, error) {
	if r == nil || r.URL == nil {
		return nil, &requestError{400, broadcast.ErrInvalidEvent}
	}
	uri := r.RequestURI
	if uri == "" {
		uri = r.URL.RequestURI()
	}
	if len(uri) > limits.MaxURLBytes {
		return nil, &requestError{414, broadcast.ErrTooLarge}
	}
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return nil, &requestError{400, broadcast.ErrInvalidEvent}
	}
	channels := query["channel"]
	if err = Validate(r, channels, limits); err != nil {
		return nil, err
	}
	unique := make(map[string]bool, len(channels))
	for _, ch := range channels {
		unique[ch] = true
	}
	result := make([]string, 0, len(unique))
	for ch := range unique {
		result = append(result, ch)
	}
	sort.Strings(result)
	return result, nil
}
