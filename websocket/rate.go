package websocket

import (
	"sync"
	"time"
)

// rateBucket bounds both data messages and peer initiated Ping work. Pongs and
// closes remain available for required liveness/shutdown protocol processing.
type rateBucket struct {
	mu          sync.Mutex
	tokens      float64
	last        time.Time
	rate, burst float64
}

func newRateBucket(rate, burst int) *rateBucket {
	return &rateBucket{tokens: float64(burst), last: time.Now(), rate: float64(rate), burst: float64(burst)}
}

func (b *rateBucket) allow(now time.Time) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.tokens = min(b.burst, b.tokens+max(0, now.Sub(b.last).Seconds())*b.rate)
	b.last = now
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}
