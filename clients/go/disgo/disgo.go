// Package dgwdisgo attaches a disgoorg/disgo Client to dgw without opening
// a Gateway WebSocket.
package dgwdisgo

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/disgoorg/disgo/bot"
	"github.com/disgoorg/disgo/gateway"

	dgw "github.com/oriel-beck/dgw/clients/go"
)

// Options configures Attach.
type Options struct {
	dgw.Options
	// SkipReady skips fetching GET /dgw/v1/ready on start-up.
	SkipReady bool
	// Shard and Shards select the virtual shard for GET /dgw/v1/ready (default 0 of 1).
	Shard  int
	Shards int
}

// Attached holds the dgw client and the disgo client.
type Attached struct {
	Bot    *dgw.Client
	Client bot.Client
}

// Close unregisters from dgw and closes the underlying connection.
func (a *Attached) Close(ctx context.Context) error {
	return a.Bot.Close(ctx)
}

var intentBits = []struct {
	bit  gateway.Intents
	name string
}{
	{gateway.IntentGuilds, "GUILDS"},
	{gateway.IntentGuildMembers, "GUILD_MEMBERS"},
	{gateway.IntentGuildModeration, "GUILD_MODERATION"},
	{gateway.IntentGuildExpressions, "GUILD_EMOJIS_AND_STICKERS"},
	{gateway.IntentGuildIntegrations, "GUILD_INTEGRATIONS"},
	{gateway.IntentGuildWebhooks, "GUILD_WEBHOOKS"},
	{gateway.IntentGuildInvites, "GUILD_INVITES"},
	{gateway.IntentGuildVoiceStates, "GUILD_VOICE_STATES"},
	{gateway.IntentGuildPresences, "GUILD_PRESENCES"},
	{gateway.IntentGuildMessages, "GUILD_MESSAGES"},
	{gateway.IntentGuildMessageReactions, "GUILD_MESSAGE_REACTIONS"},
	{gateway.IntentGuildMessageTyping, "GUILD_MESSAGE_TYPING"},
	{gateway.IntentDirectMessages, "DIRECT_MESSAGES"},
	{gateway.IntentDirectMessageReactions, "DIRECT_MESSAGE_REACTIONS"},
	{gateway.IntentDirectMessageTyping, "DIRECT_MESSAGE_TYPING"},
	{gateway.IntentMessageContent, "MESSAGE_CONTENT"},
	{gateway.IntentGuildScheduledEvents, "GUILD_SCHEDULED_EVENTS"},
	{gateway.IntentAutoModerationConfiguration, "AUTO_MODERATION_CONFIGURATION"},
	{gateway.IntentAutoModerationExecution, "AUTO_MODERATION_EXECUTION"},
	{gateway.IntentGuildMessagePolls, "GUILD_MESSAGE_POLLS"},
	{gateway.IntentDirectMessagePolls, "DIRECT_MESSAGE_POLLS"},
}

// IntentNames converts a disgo gateway.Intents bitmask into dgw intent names.
func IntentNames(mask gateway.Intents) []string {
	var out []string
	for _, ib := range intentBits {
		if mask.Has(ib.bit) {
			out = append(out, ib.name)
		}
	}
	return out
}

// RewriteTransport returns an http.RoundTripper that redirects Discord REST
// requests to dgw's REST proxy URL and sets Authorization: Bot <restSecret>.
func RewriteTransport(restURL, restSecret string, next http.RoundTripper) (http.RoundTripper, error) {
	base, err := url.Parse(strings.TrimSuffix(restURL, "/"))
	if err != nil {
		return nil, err
	}
	if next == nil {
		next = http.DefaultTransport
	}
	return &rewriteTransport{base: base, secret: restSecret, next: next}, nil
}

// Attach connects a disgo bot.Client to dgw:
//   - connects via dgw.Connect
//   - loads GET /dgw/v1/ready into client.EventManager().HandleGatewayEvent
//   - feeds incoming RabbitMQ dispatches into client.EventManager().HandleGatewayEvent
func Attach(ctx context.Context, client bot.Client, opts Options) (*Attached, error) {
	dgwBot, err := dgw.Connect(ctx, opts.Options)
	if err != nil {
		return nil, err
	}

	if !opts.SkipReady && dgwBot.RestURL() != "" && dgwBot.RestSecret() != "" {
		shards := opts.Shards
		if shards <= 0 {
			shards = 1
		}
		lines, err := dgwBot.Ready(ctx, opts.Shard, shards)
		if err == nil {
			for _, l := range lines {
				if ed, err := gateway.UnmarshalEventData(l.D, gateway.EventType(l.T)); err == nil {
					client.EventManager().HandleGatewayEvent(gateway.EventType(l.T), 0, opts.Shard, ed)
				}
			}
		}
	}

	dgwBot.On("*", func(_ context.Context, data json.RawMessage, meta dgw.EventMeta) error {
		shardID := opts.Shard
		if meta.Shard != "" {
			if p := strings.SplitN(meta.Shard, "/", 2); len(p) > 0 {
				if n, err := strconv.Atoi(p[0]); err == nil {
					shardID = n
				}
			}
		}
		if ed, err := gateway.UnmarshalEventData(data, gateway.EventType(meta.Name)); err == nil {
			client.EventManager().HandleGatewayEvent(gateway.EventType(meta.Name), 0, shardID, ed)
		}
		return nil
	})

	return &Attached{Bot: dgwBot, Client: client}, nil
}

type rewriteTransport struct {
	base   *url.URL
	secret string
	next   http.RoundTripper
}

func (t *rewriteTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	clone.URL.Scheme = t.base.Scheme
	clone.URL.Host = t.base.Host
	if idx := strings.Index(clone.URL.Path, "/api/v"); idx >= 0 {
		rest := clone.URL.Path[idx+len("/api/v"):]
		if slash := strings.IndexByte(rest, '/'); slash >= 0 {
			clone.URL.Path = strings.TrimSuffix(t.base.Path, "/") + rest[slash:]
		}
	}
	clone.Host = t.base.Host
	if t.secret != "" {
		clone.Header.Set("Authorization", "Bot "+t.secret)
	}
	return t.next.RoundTrip(clone)
}
