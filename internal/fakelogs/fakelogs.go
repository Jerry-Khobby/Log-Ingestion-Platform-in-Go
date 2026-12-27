// Package fakelogs makes realistic log events for load tests and benchmarks,
// following the build plan's payload rules: about 20 services, messages of
// 80–300 bytes, 0–5 metadata keys, and a fixed severity mix.
package fakelogs

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/logs"
)

// Services are the 20 service names events come from.
var Services = []string{
	"payment-service", "auth-service", "inventory-service", "order-service", "shipping-service",
	"notification-service", "search-service", "cart-service", "user-service", "billing-service",
	"pricing-service", "catalog-service", "review-service", "recommendation-service", "analytics-service",
	"gateway", "scheduler", "fraud-service", "email-service", "report-service",
}

// SeverityMix is the share of each severity, in percent.
var SeverityMix = []struct {
	Severity logs.Severity
	Percent  int
}{
	{logs.SeverityInfo, 70},
	{logs.SeverityDebug, 15},
	{logs.SeverityWarning, 10},
	{logs.SeverityError, 4},
	{logs.SeverityFatal, 1},
}

var actions = []string{
	"processed request", "updated record", "cache miss for key", "retrying call to upstream",
	"published message to queue", "validated input for", "rejected request from", "finished job",
	"opened connection to", "timed out waiting for", "loaded configuration from", "scheduled task",
}

var words = []string{
	"user", "order", "region", "eu-west-1", "shard", "batch", "token", "session", "account",
	"invoice", "warehouse", "item", "tenant", "replica", "partition", "attempt", "upstream",
}

var metadataKeys = []string{"request_id", "user_id", "region", "attempt", "duration_ms", "status_code", "trace_id"}

// Generator makes events. It is not safe for concurrent use; give each
// goroutine its own.
type Generator struct {
	r *rand.Rand
}

// New returns a generator. The same seed always gives the same events.
func New(seed uint64) *Generator {
	return &Generator{r: rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))}
}

// Event returns an event as a client would send it, timestamped at.
// ID and IngestedAt are left for the server to fill in.
func (g *Generator) Event(at time.Time) logs.LogEvent {
	return logs.LogEvent{
		ServiceName:    Services[g.r.IntN(len(Services))],
		Severity:       g.severity(),
		Message:        g.message(),
		Metadata:       g.metadata(),
		EventTimestamp: at.UTC(),
	}
}

func (g *Generator) severity() logs.Severity {
	n := g.r.IntN(100)
	for _, s := range SeverityMix {
		if n < s.Percent {
			return s.Severity
		}
		n -= s.Percent
	}
	return logs.SeverityInfo
}

// message is 80–300 bytes of plausible text.
func (g *Generator) message() string {
	target := 80 + g.r.IntN(221)
	var b strings.Builder
	b.WriteString(actions[g.r.IntN(len(actions))])
	for b.Len() < target {
		b.WriteByte(' ')
		b.WriteString(words[g.r.IntN(len(words))])
		fmt.Fprintf(&b, "-%d", g.r.IntN(100000))
	}
	// Never end on a space: the server trims it, which would make the
	// message shorter than intended.
	msg := []byte(b.String()[:target])
	if msg[len(msg)-1] == ' ' {
		msg[len(msg)-1] = 'x'
	}
	return string(msg)
}

// metadata has 0–5 keys, or nil for none.
func (g *Generator) metadata() map[string]any {
	n := g.r.IntN(6)
	if n == 0 {
		return nil
	}
	m := make(map[string]any, n)
	for _, i := range g.r.Perm(len(metadataKeys))[:n] {
		switch k := metadataKeys[i]; k {
		case "user_id", "attempt", "duration_ms", "status_code":
			m[k] = g.r.IntN(10000)
		default:
			m[k] = fmt.Sprintf("%s-%08x", k, g.r.Uint32())
		}
	}
	return m
}
