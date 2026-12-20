// Package dgwdiscordgo attaches a bwmarrin/discordgo Session to dgw without
// opening a Gateway WebSocket.
package dgwdiscordgo

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"

	"github.com/bwmarrin/discordgo"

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
	// OnEvent is called for every delivered Discord event (in addition to updating s.State).
	OnEvent func(s *discordgo.Session, name string, data json.RawMessage)
}

// Attached holds the dgw client and the discordgo session.
type Attached struct {
	Bot     *dgw.Client
	Session *discordgo.Session
}

// Close unregisters from dgw and closes the underlying connection.
func (a *Attached) Close(ctx context.Context) error {
	return a.Bot.Close(ctx)
}

var intentBits = []struct {
	bit  discordgo.Intent
	name string
}{
	{discordgo.IntentsGuilds, "GUILDS"},
	{discordgo.IntentsGuildMembers, "GUILD_MEMBERS"},
	{discordgo.IntentsGuildBans, "GUILD_MODERATION"},
	{discordgo.IntentsGuildEmojis, "GUILD_EMOJIS_AND_STICKERS"},
	{discordgo.IntentsGuildIntegrations, "GUILD_INTEGRATIONS"},
	{discordgo.IntentsGuildWebhooks, "GUILD_WEBHOOKS"},
	{discordgo.IntentsGuildInvites, "GUILD_INVITES"},
	{discordgo.IntentsGuildVoiceStates, "GUILD_VOICE_STATES"},
	{discordgo.IntentsGuildPresences, "GUILD_PRESENCES"},
	{discordgo.IntentsGuildMessages, "GUILD_MESSAGES"},
	{discordgo.IntentsGuildMessageReactions, "GUILD_MESSAGE_REACTIONS"},
	{discordgo.IntentsGuildMessageTyping, "GUILD_MESSAGE_TYPING"},
	{discordgo.IntentsDirectMessages, "DIRECT_MESSAGES"},
	{discordgo.IntentsDirectMessageReactions, "DIRECT_MESSAGE_REACTIONS"},
	{discordgo.IntentsDirectMessageTyping, "DIRECT_MESSAGE_TYPING"},
	{discordgo.IntentsMessageContent, "MESSAGE_CONTENT"},
	{discordgo.IntentsGuildScheduledEvents, "GUILD_SCHEDULED_EVENTS"},
	{discordgo.Intent(1 << 20), "AUTO_MODERATION_CONFIGURATION"},
	{discordgo.Intent(1 << 21), "AUTO_MODERATION_EXECUTION"},
	{discordgo.Intent(1 << 24), "GUILD_MESSAGE_POLLS"},
	{discordgo.Intent(1 << 25), "DIRECT_MESSAGE_POLLS"},
}

// IntentNames converts a discordgo.Intent bitmask into dgw intent names.
func IntentNames(mask discordgo.Intent) []string {
	var out []string
	for _, ib := range intentBits {
		if mask&ib.bit != 0 {
			out = append(out, ib.name)
		}
	}
	return out
}

// Attach connects s to dgw:
//   - derives intents from s.Identify.Intents when opts.Intents is empty
//   - points s.Client and s.Token at dgw's rate-limited REST proxy
//   - loads GET /dgw/v1/ready into s.State
//   - feeds incoming RabbitMQ dispatches into s.State and opts.OnEvent
func Attach(ctx context.Context, s *discordgo.Session, opts Options) (*Attached, error) {
	if len(opts.Intents) == 0 && s.Identify.Intents != 0 {
		opts.Intents = IntentNames(s.Identify.Intents)
	}
	bot, err := dgw.Connect(ctx, opts.Options)
	if err != nil {
		return nil, err
	}

	if bot.RestURL() != "" && bot.RestSecret() != "" {
		s.Token = "Bot " + bot.RestSecret()
		base, err := url.Parse(strings.TrimSuffix(bot.RestURL(), "/"))
		if err != nil {
			_ = bot.Close(context.Background())
			return nil, err
		}
		next := http.DefaultTransport
		if s.Client != nil && s.Client.Transport != nil {
			next = s.Client.Transport
		}
		s.Client = &http.Client{Transport: &rewriteTransport{base: base, next: next}}
	}

	if !opts.SkipReady && bot.RestURL() != "" && bot.RestSecret() != "" {
		shards := opts.Shards
		if shards <= 0 {
			shards = 1
		}
		lines, err := bot.Ready(ctx, opts.Shard, shards)
		if err == nil {
			for _, l := range lines {
				applyEvent(s, l.T, l.D, opts.OnEvent)
			}
		}
	}

	bot.On("*", func(_ context.Context, data json.RawMessage, meta dgw.EventMeta) error {
		applyEvent(s, meta.Name, data, opts.OnEvent)
		return nil
	})

	return &Attached{Bot: bot, Session: s}, nil
}

func applyEvent(s *discordgo.Session, name string, data json.RawMessage, onEvent func(*discordgo.Session, string, json.RawMessage)) {
	if s.StateEnabled && s.State != nil {
		switch name {
		case "READY":
			var r discordgo.Ready
			if json.Unmarshal(data, &r) == nil {
				_ = s.State.OnInterface(s, &r)
			}
		case "GUILD_CREATE":
			var g discordgo.GuildCreate
			if json.Unmarshal(data, &g) == nil {
				_ = s.State.OnInterface(s, &g)
			}
		case "GUILD_UPDATE":
			var g discordgo.GuildUpdate
			if json.Unmarshal(data, &g) == nil {
				_ = s.State.OnInterface(s, &g)
			}
		case "GUILD_DELETE":
			var g discordgo.GuildDelete
			if json.Unmarshal(data, &g) == nil {
				_ = s.State.OnInterface(s, &g)
			}
		case "CHANNEL_CREATE":
			var c discordgo.ChannelCreate
			if json.Unmarshal(data, &c) == nil {
				_ = s.State.OnInterface(s, &c)
			}
		case "CHANNEL_UPDATE":
			var c discordgo.ChannelUpdate
			if json.Unmarshal(data, &c) == nil {
				_ = s.State.OnInterface(s, &c)
			}
		case "CHANNEL_DELETE":
			var c discordgo.ChannelDelete
			if json.Unmarshal(data, &c) == nil {
				_ = s.State.OnInterface(s, &c)
			}
		case "GUILD_ROLE_CREATE":
			var r discordgo.GuildRoleCreate
			if json.Unmarshal(data, &r) == nil {
				_ = s.State.OnInterface(s, &r)
			}
		case "GUILD_ROLE_UPDATE":
			var r discordgo.GuildRoleUpdate
			if json.Unmarshal(data, &r) == nil {
				_ = s.State.OnInterface(s, &r)
			}
		case "GUILD_ROLE_DELETE":
			var r discordgo.GuildRoleDelete
			if json.Unmarshal(data, &r) == nil {
				_ = s.State.OnInterface(s, &r)
			}
		}
	}
	if onEvent != nil {
		onEvent(s, name, data)
	}
}

type rewriteTransport struct {
	base *url.URL
	next http.RoundTripper
}

func (t *rewriteTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	clone.URL.Scheme = t.base.Scheme
	clone.URL.Host = t.base.Host
	// Rewrite /api/v9/... or /api/v10/... to t.base.Path + rest.
	if idx := strings.Index(clone.URL.Path, "/api/v"); idx >= 0 {
		rest := clone.URL.Path[idx+len("/api/v"):]
		if slash := strings.IndexByte(rest, '/'); slash >= 0 {
			clone.URL.Path = strings.TrimSuffix(t.base.Path, "/") + rest[slash:]
		}
	}
	clone.Host = t.base.Host
	return t.next.RoundTrip(clone)
}
