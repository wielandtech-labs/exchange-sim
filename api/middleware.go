package api

import (
	"net"
	"net/http"
	"sync"
	"time"

	"golang.org/x/time/rate"
)

// ipLimiter applies a token bucket per client IP.
//
// The IP is that of the TCP peer. Forwarding headers are ignored because any
// client can set them, so clients behind one proxy share a bucket.
type ipLimiter struct {
	rps   rate.Limit
	burst int
	idle  time.Duration // How long an unused bucket is kept

	mu        sync.Mutex
	clients   map[string]*client
	lastSweep time.Time
}

type client struct {
	limiter  *rate.Limiter
	lastSeen time.Time
}

func newIPLimiter(rps float64, burst int) *ipLimiter {
	// A bucket idle for this long has refilled, so forgetting it changes nothing.
	refill := time.Duration(min(float64(burst)/rps, 24*3600) * float64(time.Second))
	return &ipLimiter{
		rps:     rate.Limit(rps),
		burst:   burst,
		idle:    max(time.Minute, refill),
		clients: make(map[string]*client),
	}
}

func (l *ipLimiter) allow(ip string, now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if now.Sub(l.lastSweep) > l.idle {
		for key, c := range l.clients {
			if now.Sub(c.lastSeen) > l.idle {
				delete(l.clients, key)
			}
		}
		l.lastSweep = now
	}
	c, ok := l.clients[ip]
	if !ok {
		c = &client{limiter: rate.NewLimiter(l.rps, l.burst)}
		l.clients[ip] = c
	}
	c.lastSeen = now
	return c.limiter.AllowN(now, 1)
}

func (l *ipLimiter) middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ip, _, err := net.SplitHostPort(r.RemoteAddr)
		if err != nil {
			ip = r.RemoteAddr
		}
		if !l.allow(ip, time.Now()) {
			writeError(w, &apiError{http.StatusTooManyRequests, "rate_limited", "too many requests"})
			return
		}
		next.ServeHTTP(w, r)
	})
}
