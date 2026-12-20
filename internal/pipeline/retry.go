package pipeline

import (
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// errClass says what to do about a failed write.
type errClass int

const (
	transient       errClass = iota // may work next time: wait and retry
	permanentData                   // an event the database will never accept: find it
	permanentSchema                 // the table is wrong: retrying can't help
)

func (c errClass) String() string {
	switch c {
	case permanentData:
		return "data"
	case permanentSchema:
		return "schema"
	}
	return "transient"
}

// classify tells a network blip from a bad event. Retrying a bad event wastes
// time, and giving up on a blip loses a good batch.
// The codes are Postgres SQLSTATEs: 22 is bad data, 23 a broken constraint,
// 42 a missing table or column.
func classify(err error) errClass {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch {
		case strings.HasPrefix(pgErr.Code, "22"), strings.HasPrefix(pgErr.Code, "23"):
			return permanentData
		case strings.HasPrefix(pgErr.Code, "42"):
			return permanentSchema
		}
	}
	return transient // network errors, timeouts, everything else
}

// backoff is how long to wait after a failed attempt, counted from 0. The upper
// limit doubles each time, up to max. The wait is random below that limit, so
// the workers don't all hit a recovering database at the same moment.
// rnd(n) returns a random number from 0 to n-1, like rand.Int64N.
func backoff(attempt int, base, max time.Duration, rnd func(int64) int64) time.Duration {
	d := base << attempt
	if d <= 0 || d > max { // d <= 0 means the shift overflowed
		d = max
	}
	return time.Duration(rnd(int64(d)) + 1)
}
