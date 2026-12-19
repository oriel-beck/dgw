package fakediscord

import (
	"fmt"
	"testing"
	"time"
)

// Dispatch costs the same with 2 or 2,000 shards: it looks only at the
// owning shard's sessions.
func BenchmarkDispatch(b *testing.B) {
	for _, shards := range []int{2, 2000} {
		b.Run(fmt.Sprint("shards=", shards), func(b *testing.B) {
			s := New(Config{ReplayBuffer: 1000})
			defer s.Close()
			s.mu.Lock()
			for i := range shards {
				ss := &session{id: fmt.Sprint(i), shardID: i, shardCount: shards, intents: 1 << 9, disconnectedAt: time.Now()}
				s.sessions[ss.id] = ss
				s.indexLocked(ss)
			}
			s.mu.Unlock()
			data := []byte(`{"id":"1","channel_id":"2","content":"hello"}`)
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				if s.Dispatch(Event{Name: "MESSAGE_CREATE", GuildID: uint64(i) << 22, Data: data}) != 1 {
					b.Fatal("not delivered to one session")
				}
			}
		})
	}
}
