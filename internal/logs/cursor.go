package logs

import (
	"encoding/base64"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"
)

// Cursor marks a position in the list of events, which is sorted by
// event_timestamp then id, both newest first. The next page starts right
// after it. Clients treat it as an opaque string.
type Cursor struct {
	Timestamp time.Time
	ID        string
}

// CursorAfter returns the cursor for the page that follows e.
func CursorAfter(e LogEvent) Cursor {
	return Cursor{Timestamp: e.EventTimestamp, ID: e.ID}
}

// String encodes the cursor as URL-safe base64, so it can go in a query string
// without escaping.
func (c Cursor) String() string {
	return c.encodeRaw(c.Timestamp.UTC().Format(time.RFC3339Nano) + "," + c.ID)
}

func (Cursor) encodeRaw(raw string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

var errBadCursor = errors.New("not a valid cursor")

// ParseCursor reads a cursor made by String.
func ParseCursor(s string) (Cursor, error) {
	raw, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return Cursor{}, errBadCursor
	}
	ts, id, ok := strings.Cut(string(raw), ",")
	if !ok {
		return Cursor{}, errBadCursor
	}
	t, err := time.Parse(time.RFC3339Nano, ts)
	if err != nil {
		return Cursor{}, errBadCursor
	}
	u, err := uuid.Parse(id)
	if err != nil {
		return Cursor{}, errBadCursor
	}
	return Cursor{Timestamp: t.UTC(), ID: u.String()}, nil
}
