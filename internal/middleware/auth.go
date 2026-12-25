package middleware

import (
	"crypto/sha256"
	"crypto/subtle"
	"math"
	"net/http"
	"sort"
	"strconv"

	"golang.org/x/time/rate"
)

// APIKeyHeader carries the client's API key.
const APIKeyHeader = "X-API-Key"

// Auth checks API keys and limits how fast each key can make requests.
type Auth struct {
	keys     []storedKey
	limiters map[string]*rate.Limiter // by key name; the set is fixed, so it can't grow
}

type storedKey struct {
	name string
	hash [sha256.Size]byte
}

// NewAuth accepts the given keys (name to key). Each key may make rps requests
// per second on average, and up to burst at once.
func NewAuth(keys map[string]string, rps float64, burst int) *Auth {
	a := &Auth{limiters: make(map[string]*rate.Limiter, len(keys))}
	for name, key := range keys {
		a.keys = append(a.keys, storedKey{name: name, hash: sha256.Sum256([]byte(key))})
		a.limiters[name] = rate.NewLimiter(rate.Limit(rps), burst)
	}
	sort.Slice(a.keys, func(i, j int) bool { return a.keys[i].name < a.keys[j].name })
	return a
}

// Wrap requires a valid API key before calling next, then applies that key's
// rate limit.
func (a *Auth) Wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		given := r.Header.Get(APIKeyHeader)
		if given == "" {
			writeError(w, r, http.StatusUnauthorized, "unauthorized", "missing "+APIKeyHeader+" header")
			return
		}
		name, ok := a.lookup(given)
		if !ok {
			writeError(w, r, http.StatusUnauthorized, "unauthorized", "invalid API key")
			return
		}
		setClient(r.Context(), name)

		limiter := a.limiters[name]
		if !limiter.Allow() {
			w.Header().Set("Retry-After", strconv.Itoa(retryAfter(limiter)))
			writeError(w, r, http.StatusTooManyRequests, "rate_limited", "too many requests for this API key, slow down")
			return
		}
		next.ServeHTTP(w, r)
	})
}

// lookup finds the key's name. It compares SHA-256 hashes in constant time and
// always checks every key, so the response time doesn't reveal how much of a
// key was right, how long a key is, or which key matched.
func (a *Auth) lookup(given string) (string, bool) {
	hash := sha256.Sum256([]byte(given))
	match := ""
	for _, k := range a.keys {
		if subtle.ConstantTimeCompare(hash[:], k.hash[:]) == 1 {
			match = k.name
		}
	}
	return match, match != ""
}

// retryAfter is how many whole seconds until the key has a request available.
func retryAfter(l *rate.Limiter) int {
	res := l.Reserve()
	delay := res.Delay()
	res.Cancel() // only asking; give the token back
	return max(1, int(math.Ceil(delay.Seconds())))
}
