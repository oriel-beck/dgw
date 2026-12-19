// Package discord is a minimal client for the few Discord REST calls dgw
// makes for itself. Bots' own REST calls go through the REST proxy.
package discord

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// DefaultAPIURL is Discord's REST API base.
const DefaultAPIURL = "https://discord.com/api/v10"

// UserAgent is sent with every request, in the format Discord asks for.
const UserAgent = "DiscordBot (dgw, 0.1)"

// Client calls Discord's REST API with the bot token.
type Client struct {
	// BaseURL defaults to DefaultAPIURL.
	BaseURL string
	Token   string
	HTTP    *http.Client
}

// GatewayBot is the response of GET /gateway/bot.
type GatewayBot struct {
	URL               string            `json:"url"`
	Shards            int               `json:"shards"`
	SessionStartLimit SessionStartLimit `json:"session_start_limit"`
}

// SessionStartLimit is the login budget.
type SessionStartLimit struct {
	Total          int `json:"total"`
	Remaining      int `json:"remaining"`
	ResetAfter     int `json:"reset_after"` // milliseconds
	MaxConcurrency int `json:"max_concurrency"`
}

// Application is the part of GET /applications/@me dgw uses.
type Application struct {
	ID    string `json:"id"`
	Flags uint64 `json:"flags"`
}

// APIError is a non-2xx response.
type APIError struct {
	Status int
	Body   string
	// Local is set when dgw's REST proxy answered (X-Dgw-Local: true),
	// not Discord: a wrong secret or a proxy limit, never a token Discord
	// rejected.
	Local bool
}

func (e *APIError) Error() string {
	return fmt.Sprintf("discord API: HTTP %d: %s", e.Status, e.Body)
}

// GatewayBot calls GET /gateway/bot.
func (c *Client) GatewayBot(ctx context.Context) (GatewayBot, error) {
	var gb GatewayBot
	err := c.get(ctx, "/gateway/bot", &gb)
	if err == nil && gb.SessionStartLimit.MaxConcurrency < 1 {
		gb.SessionStartLimit.MaxConcurrency = 1
	}
	return gb, err
}

// Application calls GET /applications/@me.
func (c *Client) Application(ctx context.Context) (Application, error) {
	var app Application
	return app, c.get(ctx, "/applications/@me", &app)
}

func (c *Client) get(ctx context.Context, path string, out any) error {
	base := c.BaseURL
	if base == "" {
		base = DefaultAPIURL
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimSuffix(base, "/")+path, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bot "+c.Token)
	req.Header.Set("User-Agent", UserAgent)
	hc := c.HTTP
	if hc == nil {
		hc = &http.Client{Timeout: 30 * time.Second}
	}
	resp, err := hc.Do(req)
	if err != nil {
		return fmt.Errorf("discord API %s: %w", path, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode/100 != 2 {
		return &APIError{Status: resp.StatusCode, Body: string(body), Local: resp.Header.Get("X-Dgw-Local") == "true"}
	}
	if err := json.Unmarshal(body, out); err != nil {
		return fmt.Errorf("discord API %s: %w", path, err)
	}
	return nil
}

// Application flags that enable privileged intents (GATEWAY_*; the
// _LIMITED variants are for unverified bots under 100 servers).
const (
	FlagGatewayPresence              = 1 << 12
	FlagGatewayPresenceLimited       = 1 << 13
	FlagGatewayGuildMembers          = 1 << 14
	FlagGatewayGuildMembersLimited   = 1 << 15
	FlagGatewayMessageContent        = 1 << 18
	FlagGatewayMessageContentLimited = 1 << 19
	intentGuildMembers               = 1 << 1
	intentGuildPresences             = 1 << 8
	intentMessageContent             = 1 << 15
)

// PrivilegedIntentMask is the intents that need an application flag:
// GUILD_PRESENCES, GUILD_MEMBERS and MESSAGE_CONTENT.
const PrivilegedIntentMask = intentGuildPresences | intentGuildMembers | intentMessageContent

// PrivilegedIntents returns the privileged intents the application flags
// enable.
func (a Application) PrivilegedIntents() uint64 {
	var m uint64
	if a.Flags&(FlagGatewayPresence|FlagGatewayPresenceLimited) != 0 {
		m |= intentGuildPresences
	}
	if a.Flags&(FlagGatewayGuildMembers|FlagGatewayGuildMembersLimited) != 0 {
		m |= intentGuildMembers
	}
	if a.Flags&(FlagGatewayMessageContent|FlagGatewayMessageContentLimited) != 0 {
		m |= intentMessageContent
	}
	return m
}
