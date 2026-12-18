package control

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"
)

type sent struct {
	shard, op int
	d         string
}

type fakeCommander struct {
	mu   sync.Mutex
	n    int
	down map[int]bool
	sent []sent
}

func (f *fakeCommander) ShardIDs() []int {
	ids := make([]int, f.n)
	for i := range ids {
		ids[i] = i
	}
	return ids
}

func (f *fakeCommander) GuildShard(g uint64) int { return int((g >> 22) % uint64(f.n)) }

func (f *fakeCommander) Send(_ context.Context, id, op int, d json.RawMessage) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.down[id] {
		return errors.New("not connected")
	}
	f.sent = append(f.sent, sent{id, op, string(d)})
	return nil
}

func commandServer(c Commander) (*Server, *time.Time) {
	now := time.Unix(1000, 0)
	s := &Server{cfg: Config{Commands: c}, log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		now: func() time.Time { return now }, limiter: commandLimiter{sent: map[int][]time.Time{}},
		chunks: newChunkRouter(time.Now)}
	return s, &now
}

func cmd(op int, d string) Request {
	return Request{Type: TypeCommand, V: 1, Service: "svc", InstanceID: "i1", Op: op, D: json.RawMessage(d)}
}

func TestCommandValidation(t *testing.T) {
	s, _ := commandServer(&fakeCommander{n: 2})
	for _, c := range []struct {
		op int
		d  string
	}{
		{1, `{}`},                                // heartbeat
		{2, `{}`},                                // identify
		{8, `{"guild_id":"x","query":""}`},       // not a snowflake
		{8, `{"guild_id":["1","2"],"query":""}`}, // one guild only
		{8, `{"guild_id":"4194304"}`},            // neither query nor user_ids
		{3, `[]`},
	} {
		if _, rej := s.command(context.Background(), cmd(c.op, c.d), "q", "1"); rej == nil || rej.code != CodeBadRequest {
			t.Errorf("op %d %s: %v", c.op, c.d, rej)
		}
	}
	if _, rej := s.command(context.Background(), cmd(8, `{"guild_id":"4194304","query":""}`), "", ""); rej == nil {
		t.Error("op 8 without reply_to accepted")
	}
}

func TestCommandRouting(t *testing.T) {
	f := &fakeCommander{n: 4}
	s, _ := commandServer(f)
	rep, rej := s.command(context.Background(), cmd(8, `{"guild_id":"12582912","query":"","limit":0,"nonce":"mine"}`), "q", "7")
	if rej != nil || rep.Status != StatusOK || !strings.HasPrefix(rep.Nonce, "dgw") || len(rep.Nonce) > 32 {
		t.Fatalf("%+v %v", rep, rej)
	}
	// Guild 12582912 is shard 3 of 4; the caller's nonce is replaced.
	if len(f.sent) != 1 || f.sent[0].shard != 3 || !strings.Contains(f.sent[0].d, `"nonce":"`+rep.Nonce+`"`) {
		t.Fatalf("sent %+v", f.sent)
	}
	if _, rej := s.command(context.Background(), cmd(3, `{"status":"idle","activities":[],"since":null,"afk":false}`), "", ""); rej != nil {
		t.Fatal(rej)
	}
	if len(f.sent) != 5 {
		t.Fatalf("presence went to %d shards", len(f.sent)-1)
	}

	// Chunks with the nonce go to the requester only, until the last one.
	for i := 0; i < 2; i++ {
		d := `{"guild_id":"12582912","nonce":"` + rep.Nonce + `","chunk_index":` + string(rune('0'+i)) + `,"chunk_count":2}`
		if !s.OnChunk(json.RawMessage(d)) {
			t.Fatalf("chunk %d not taken", i)
		}
		c := <-s.chunks.out
		if c.to.replyTo != "q" || c.to.correlationID != "7" || string(c.data) != d {
			t.Fatalf("chunk %+v", c)
		}
	}
	// A late duplicate is dropped, not published; foreign nonces are published.
	if !s.OnChunk(json.RawMessage(`{"nonce":"` + rep.Nonce + `","chunk_index":1,"chunk_count":2}`)) {
		t.Fatal("late chunk would be published")
	}
	if len(s.chunks.out) != 0 {
		t.Fatal("late chunk forwarded")
	}
	if s.OnChunk(json.RawMessage(`{"nonce":"someone-else"}`)) || s.OnChunk(json.RawMessage(`{}`)) {
		t.Fatal("foreign chunk taken")
	}
}

func TestCommandRateLimit(t *testing.T) {
	f := &fakeCommander{n: 2}
	s, now := commandServer(f)
	presence := `{"status":"online"}`
	members := func(gid string) *rejection {
		_, rej := s.command(context.Background(), cmd(8, `{"guild_id":"`+gid+`","query":""}`), "q", "1")
		return rej
	}
	for i := 0; i < CommandsPerMinute; i++ {
		if rej := members("4194304"); rej != nil { // shard 1
			t.Fatalf("command %d: %v", i, rej)
		}
		*now = now.Add(100 * time.Millisecond)
	}
	rej := members("4194304")
	if rej == nil || rej.code != CodeRateLimited || rej.retryAfter <= 0 || rej.retryAfter > time.Minute {
		t.Fatalf("61st: %v", rej)
	}
	if r := rej.reply(); r.RetryAfterMs != rej.retryAfter.Milliseconds() || r.Code != CodeRateLimited {
		t.Fatalf("reply %+v", r)
	}
	// Shard 0 still has room, but a presence needs every shard.
	if rej := members("0"); rej != nil {
		t.Fatal(rej)
	}
	if _, rej := s.command(context.Background(), cmd(3, presence), "", ""); rej == nil || rej.code != CodeRateLimited {
		t.Fatalf("presence: %v", rej)
	}
	*now = now.Add(time.Minute)
	if rej := members("4194304"); rej != nil {
		t.Fatalf("after a minute: %v", rej)
	}
}

func TestCommandShardDown(t *testing.T) {
	f := &fakeCommander{n: 2, down: map[int]bool{1: true}}
	s, _ := commandServer(f)
	_, rej := s.command(context.Background(), cmd(8, `{"guild_id":"4194304","query":""}`), "q", "1")
	if rej == nil || rej.code != CodeNotConnected {
		t.Fatalf("%v", rej)
	}
	if len(s.chunks.pending) != 0 {
		t.Fatal("nonce kept for a command never sent")
	}
	rep, rej := s.command(context.Background(), cmd(3, `{"status":"dnd"}`), "", "")
	if rej != nil || !strings.Contains(rep.Message, "1 of 2") {
		t.Fatalf("%+v %v", rep, rej)
	}
}
