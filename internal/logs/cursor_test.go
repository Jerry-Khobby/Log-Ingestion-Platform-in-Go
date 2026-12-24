package logs

import (
	"strings"
	"testing"
	"time"
)

func TestCursorRoundTrip(t *testing.T) {
	c := Cursor{Timestamp: time.Date(2026, 12, 10, 10, 30, 0, 123456000, time.FixedZone("x", 3600)), ID: "01A27FF4-551D-782D-BFE0-491E3C0935D7"}
	s := c.String()
	if strings.ContainsAny(s, "+/=") {
		t.Errorf("cursor %q needs escaping in a URL", s)
	}
	got, err := ParseCursor(s)
	if err != nil {
		t.Fatal(err)
	}
	if !got.Timestamp.Equal(c.Timestamp) || got.Timestamp.Location() != time.UTC || got.ID != strings.ToLower(c.ID) {
		t.Errorf("got %+v, want the same time in UTC and a lower-case ID", got)
	}
}

func TestParseCursorRejectsBadInput(t *testing.T) {
	enc := func(s string) string { return Cursor{}.encodeRaw(s) }
	for _, s := range []string{
		"",
		"!!!",
		enc("no-comma"),
		enc("yesterday," + knownID),
		enc("2026-12-10T10:30:00Z,not-a-uuid"),
		enc("2026-12-10T10:30:00Z," + knownID + "' OR '1'='1"),
	} {
		if _, err := ParseCursor(s); err == nil {
			t.Errorf("ParseCursor(%q) = nil error, want one", s)
		}
	}
}
