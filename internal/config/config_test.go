package config

import (
	"strings"
	"testing"
)

func TestParseAPIKeys(t *testing.T) {
	keys, err := parseAPIKeys(" payments : pay-key-0123456789abcdef , auth:auth-key-0123456789abc,")
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 2 || keys["payments"] != "pay-key-0123456789abcdef" || keys["auth"] != "auth-key-0123456789abc" {
		t.Errorf("keys = %v", keys)
	}

	if keys, err := parseAPIKeys(""); err != nil || len(keys) != 0 {
		t.Errorf("empty: got %v, %v; want no keys (auth off)", keys, err)
	}
}

func TestParseAPIKeysRejectsBadEntries(t *testing.T) {
	const secret = "secret-key-0123456789"
	for _, s := range []string{
		"no-colon",
		":" + secret,
		"short:abc123",
		"a:" + secret + ",a:other-key-0123456789",
		"a:" + secret + ",b:" + secret,
	} {
		_, err := parseAPIKeys(s)
		if err == nil {
			t.Errorf("parseAPIKeys(%q) = nil error, want one", s)
			continue
		}
		if strings.Contains(err.Error(), secret) || strings.Contains(err.Error(), "abc123") {
			t.Errorf("error %q reveals a key", err)
		}
	}
}

func TestRateLimitSettings(t *testing.T) {
	t.Setenv("RATE_LIMIT_RPS", "0")
	if _, err := Load(); err == nil {
		t.Error("RATE_LIMIT_RPS=0 accepted")
	}
	t.Setenv("RATE_LIMIT_RPS", "2.5")
	t.Setenv("RATE_LIMIT_BURST", "5")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.RateLimitRPS != 2.5 || cfg.RateLimitBurst != 5 {
		t.Errorf("got %v / %d", cfg.RateLimitRPS, cfg.RateLimitBurst)
	}
}
