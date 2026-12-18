package gateway

import (
	"testing"
	"time"

	"github.com/oriel-beck/dgw/test/fakediscord"
)

// The milestone 10 check: 64 shards start without breaking the login
// limits. dgw and the fake use the same interval, so any login sent early
// is refused (and counted) by the fake.
func TestSixtyFourShardsStart(t *testing.T) {
	const interval = time.Second
	var guilds []fakediscord.Guild
	for i := 0; i < 256; i++ {
		guilds = append(guilds, fakediscord.Guild{ID: uint64(1000+i) << 22})
	}
	start := time.Now()
	e := startGatewayWith(t, "shards64", fakediscord.Config{Shards: 64, MaxConcurrency: 16,
		IdentifyInterval: interval, Guilds: guilds, HeartbeatInterval: 2 * time.Second},
		func(c *Config) { c.IdentifyInterval = interval }, "GUILDS")
	took := time.Since(start)
	st := e.srv.Stats()
	if st.IdentifyRateLimited != 0 || st.Identifies != 64 {
		t.Fatalf("identifies %d, refused for the rate limit %d; want 64 and 0", st.Identifies, st.IdentifyRateLimited)
	}
	// 64 shards in 16 buckets: 4 rounds, the first one immediate.
	if min := 3 * interval; took < min {
		t.Fatalf("started in %s, faster than the limits allow (%s)", took, min)
	}
	t.Logf("64 shards started in %s", took.Round(time.Millisecond))
}
