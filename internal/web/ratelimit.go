package web

import (
	"sync"
	"time"
)

const (
	actionLimitPerItem  = 10
	actionLimitPerActor = 60
	pairLimitPerClient  = 10
	rateWindow          = time.Minute
	// rateKeyCap bounds the limiter's memory: once the map grows past it, keys
	// idle for a window are dropped.
	rateKeyCap = 1024
)

type rateLimiter struct {
	mu   sync.Mutex
	hits map[string][]time.Time
	now  func() time.Time
}

func newRateLimiter() *rateLimiter {
	return &rateLimiter{hits: make(map[string][]time.Time), now: time.Now}
}

// check applies the per-item and the per-actor action limit together: a hit
// over either limit is recorded under neither.
func (l *rateLimiter) check(workItemID, actor string) (bool, int) {
	return l.allowN(limitKey{"item:" + workItemID, actionLimitPerItem}, limitKey{"actor:" + actor, actionLimitPerActor})
}

func (l *rateLimiter) allow(key string, limit int) (bool, int) {
	return l.allowN(limitKey{key, limit})
}

type limitKey struct {
	key   string
	limit int
}

// allowN reports whether the caller stays under every limit for the window,
// and records the hit under each key when it does. The second value is the
// seconds until the earliest hit leaves the window.
func (l *rateLimiter) allowN(keys ...limitKey) (bool, int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	cutoff := now.Add(-rateWindow)
	l.sweepLocked(cutoff)
	retryAfter := 0
	for _, k := range keys {
		fresh := pruneHits(l.hits[k.key], cutoff)
		if len(fresh) >= k.limit {
			if wait := int(fresh[0].Add(rateWindow).Sub(now).Seconds()) + 1; wait > retryAfter {
				retryAfter = wait
			}
		}
	}
	if retryAfter > 0 {
		return false, retryAfter
	}
	for _, k := range keys {
		l.hits[k.key] = append(pruneHits(l.hits[k.key], cutoff), now)
	}
	return true, 0
}

func (l *rateLimiter) sweepLocked(cutoff time.Time) {
	if len(l.hits) <= rateKeyCap {
		return
	}
	for key, hits := range l.hits {
		if fresh := pruneHits(hits, cutoff); len(fresh) > 0 {
			l.hits[key] = fresh
		} else {
			delete(l.hits, key)
		}
	}
}

func pruneHits(hits []time.Time, cutoff time.Time) []time.Time {
	i := 0
	for i < len(hits) && !hits[i].After(cutoff) {
		i++
	}
	return hits[i:]
}
