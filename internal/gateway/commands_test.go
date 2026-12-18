package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/oriel-beck/dgw/internal/broker"
	"github.com/oriel-beck/dgw/internal/control"
	"github.com/oriel-beck/dgw/test/fakediscord"
)

type memberChunk struct {
	GuildID    string `json:"guild_id"`
	Nonce      string `json:"nonce"`
	ChunkIndex int    `json:"chunk_index"`
	ChunkCount int    `json:"chunk_count"`
	Members    []struct {
		User struct {
			ID string `json:"id"`
		} `json:"user"`
	} `json:"members"`
}

// requestMembers sends a command on its own connection and collects the
// reply and every message after it with the same correlation ID.
func requestMembers(t *testing.T, ns, guild string, wait time.Duration) (control.Reply, []memberChunk, int) {
	conn, err := amqp.Dial(rabbit.URL)
	if err != nil {
		t.Error(err)
		return control.Reply{}, nil, 0
	}
	defer conn.Close()
	ch, _ := conn.Channel()
	msgs, err := ch.Consume("amq.rabbitmq.reply-to", "", true, false, false, false, nil)
	if err != nil {
		t.Error(err)
		return control.Reply{}, nil, 0
	}
	names := broker.Names{Namespace: ns}
	body, _ := json.Marshal(map[string]any{"type": "command", "v": 1, "service": "svc", "instanceId": "i" + guild,
		"op": 8, "d": map[string]any{"guild_id": guild, "query": "", "limit": 0}})
	corr := fmt.Sprintf("c-%p", ch)
	if err := ch.PublishWithContext(context.Background(), names.Control(), broker.ControlKey, false, false,
		amqp.Publishing{ReplyTo: "amq.rabbitmq.reply-to", CorrelationId: corr, Body: body}); err != nil {
		t.Error(err)
		return control.Reply{}, nil, 0
	}
	var rep control.Reply
	var chunks []memberChunk
	others := 0
	deadline := time.After(wait)
	for {
		select {
		case d := <-msgs:
			switch {
			case d.CorrelationId != corr:
				others++
			case d.Type == "GUILD_MEMBERS_CHUNK":
				var c memberChunk
				_ = json.Unmarshal(d.Body, &c)
				chunks = append(chunks, c)
				if len(chunks) == c.ChunkCount {
					// All there: wait a little longer for stray messages.
					deadline = time.After(300 * time.Millisecond)
				}
			default:
				_ = json.Unmarshal(d.Body, &rep)
			}
		case <-deadline:
			return rep, chunks, others
		}
	}
}

// Two instances requesting the same guild's members at once each get only
// their own chunks, and none is published as an event.
func TestMemberRequestsGoToTheirCaller(t *testing.T) {
	const guild = 5 << 22
	e := startGatewayWith(t, "members", fakediscord.Config{Guilds: []fakediscord.Guild{{ID: guild, Members: 2500}}},
		nil, "GUILD_MESSAGES")
	newRPC(t, "members") // control is consuming

	type result struct {
		rep    control.Reply
		chunks []memberChunk
		others int
	}
	results := make([]result, 2)
	var wg sync.WaitGroup
	for i := range results {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, c, o := requestMembers(t, "members", fmt.Sprint(guild), 15*time.Second)
			results[i] = result{r, c, o}
		}()
	}
	wg.Wait()
	for i, r := range results {
		if r.rep.Status != control.StatusOK || r.rep.Nonce == "" {
			t.Fatalf("caller %d reply %+v", i, r.rep)
		}
		if r.others != 0 || len(r.chunks) != 3 {
			t.Fatalf("caller %d: %d chunks, %d foreign messages", i, len(r.chunks), r.others)
		}
		seen := map[string]bool{}
		for _, c := range r.chunks {
			if c.Nonce != r.rep.Nonce || c.ChunkCount != 3 {
				t.Fatalf("caller %d got chunk %+v", i, c)
			}
			for _, m := range c.Members {
				seen[m.User.ID] = true
			}
		}
		if len(seen) != 2500 {
			t.Fatalf("caller %d: %d members", i, len(seen))
		}
	}
	if results[0].rep.Nonce == results[1].rep.Nonce {
		t.Fatal("same nonce twice")
	}
	// Nothing reached the events exchange.
	select {
	case d := <-e.msgs:
		t.Fatalf("published %s", d.Type)
	case <-time.After(300 * time.Millisecond):
	}
}

// A presence goes to every shard; the 61st command in a minute on a
// shard is refused.
func TestCommandsLimited(t *testing.T) {
	e := startGatewayWith(t, "cmdlimit", fakediscord.Config{Shards: 2}, func(c *Config) { c.Shards = 2 }, "GUILD_MESSAGES")
	r := newRPC(t, "cmdlimit")
	presence := map[string]any{"since": nil, "activities": []any{}, "status": "idle", "afk": false}
	rep := r.do(map[string]any{"type": "command", "service": "svc", "instanceId": "i1", "op": 3, "d": presence})
	if rep.Status != control.StatusOK {
		t.Fatalf("presence: %+v", rep)
	}
	waitFor(t, "presence on both shards", func() bool { return len(e.srv.Commands()) == 2 })
	for i := 1; i < control.CommandsPerMinute; i++ {
		if rep := r.do(map[string]any{"type": "command", "service": "svc", "instanceId": "i1", "op": 3, "d": presence}); rep.Status != control.StatusOK {
			t.Fatalf("command %d: %+v", i, rep)
		}
	}
	rep = r.do(map[string]any{"type": "command", "service": "svc", "instanceId": "i1", "op": 3, "d": presence})
	if rep.Status != control.StatusRejected || rep.Code != control.CodeRateLimited || rep.RetryAfterMs <= 0 {
		t.Fatalf("61st: %+v", rep)
	}
	rep = r.do(map[string]any{"type": "command", "service": "svc", "instanceId": "i1", "op": 2, "d": map[string]any{}})
	if rep.Code != control.CodeBadRequest {
		t.Fatalf("identify: %+v", rep)
	}
}
