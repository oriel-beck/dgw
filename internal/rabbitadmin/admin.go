// Package rabbitadmin is a small client for the RabbitMQ management HTTP
// API: the vhosts, users, permissions, limits and policies dgw creates for
// each bot. Every call is repeatable: creating what exists updates it, and
// deleting what is gone succeeds.
package rabbitadmin

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Client talks to one RabbitMQ management API.
type Client struct {
	base       *url.URL // without credentials
	user, pass string
	http       *http.Client
}

// New parses the admin URL: http(s)://user:password@host:15672 (a path
// prefix is kept, for a management API behind a proxy).
func New(rawURL string) (*Client, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("RABBITMQ_ADMIN_URL: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("RABBITMQ_ADMIN_URL: scheme %q: want http or https", u.Scheme)
	}
	if u.User == nil {
		return nil, errors.New("RABBITMQ_ADMIN_URL: no user and password")
	}
	c := &Client{user: u.User.Username(), http: &http.Client{Timeout: 15 * time.Second}}
	c.pass, _ = u.User.Password()
	u.User = nil
	u.Path = strings.TrimSuffix(u.Path, "/")
	c.base = u
	return c, nil
}

// String is the URL without the password.
func (c *Client) String() string { return c.base.String() }

// Error is a refused call.
type Error struct {
	Method, Path string
	Status       int
	Body         string
}

func (e *Error) Error() string {
	return fmt.Sprintf("RabbitMQ management API: %s %s: %d %s", e.Method, e.Path, e.Status, strings.TrimSpace(e.Body))
}

// do calls the API. path segments must already be escaped.
func (c *Client) do(ctx context.Context, method, path string, body any, out any) error {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base.String()+"/api"+path, rd)
	if err != nil {
		return err
	}
	req.SetBasicAuth(c.user, c.pass)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("RabbitMQ management API: %s %s: %w", method, path, err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if method == http.MethodDelete && resp.StatusCode == http.StatusNotFound {
		return nil
	}
	if resp.StatusCode/100 != 2 {
		return &Error{Method: method, Path: path, Status: resp.StatusCode, Body: string(data)}
	}
	if out != nil {
		return json.Unmarshal(data, out)
	}
	return nil
}

func esc(s string) string { return url.PathEscape(s) }

// Check confirms the API answers and the account may manage vhosts and
// users (the administrator tag).
func (c *Client) Check(ctx context.Context) error {
	var who struct {
		Name string `json:"name"`
		Tags any    `json:"tags"` // a list in 4.x, a comma-separated string before
	}
	if err := c.do(ctx, http.MethodGet, "/whoami", nil, &who); err != nil {
		return err
	}
	var tags []string
	switch t := who.Tags.(type) {
	case string:
		tags = strings.Split(t, ",")
	case []any:
		for _, v := range t {
			if s, ok := v.(string); ok {
				tags = append(tags, s)
			}
		}
	}
	for _, t := range tags {
		if strings.TrimSpace(t) == "administrator" {
			return nil
		}
	}
	return fmt.Errorf("RabbitMQ management API: user %q lacks the administrator tag", who.Name)
}

// PutVhost creates a vhost.
func (c *Client) PutVhost(ctx context.Context, vhost string) error {
	return c.do(ctx, http.MethodPut, "/vhosts/"+esc(vhost), map[string]any{}, nil)
}

// DeleteVhost deletes a vhost and everything in it.
func (c *Client) DeleteVhost(ctx context.Context, vhost string) error {
	return c.do(ctx, http.MethodDelete, "/vhosts/"+esc(vhost), nil, nil)
}

// VhostExists reports whether a vhost exists.
func (c *Client) VhostExists(ctx context.Context, vhost string) (bool, error) {
	err := c.do(ctx, http.MethodGet, "/vhosts/"+esc(vhost), nil, nil)
	var e *Error
	if errors.As(err, &e) && e.Status == http.StatusNotFound {
		return false, nil
	}
	return err == nil, err
}

// PutUser creates a user, or sets its password. It has no tags, so it
// cannot use the management API.
func (c *Client) PutUser(ctx context.Context, user, password string) error {
	return c.do(ctx, http.MethodPut, "/users/"+esc(user), map[string]any{"password": password, "tags": ""}, nil)
}

// DeleteUser deletes a user; RabbitMQ closes its connections.
func (c *Client) DeleteUser(ctx context.Context, user string) error {
	return c.do(ctx, http.MethodDelete, "/users/"+esc(user), nil, nil)
}

// Users lists user names starting with prefix.
func (c *Client) Users(ctx context.Context, prefix string) ([]string, error) {
	var users []struct {
		Name string `json:"name"`
	}
	if err := c.do(ctx, http.MethodGet, "/users", nil, &users); err != nil {
		return nil, err
	}
	var out []string
	for _, u := range users {
		if strings.HasPrefix(u.Name, prefix) {
			out = append(out, u.Name)
		}
	}
	return out, nil
}

// Permissions are regular expressions over resource names.
type Permissions struct {
	Configure string `json:"configure"`
	Write     string `json:"write"`
	Read      string `json:"read"`
}

// PutPermissions sets a user's permissions on a vhost.
func (c *Client) PutPermissions(ctx context.Context, vhost, user string, p Permissions) error {
	return c.do(ctx, http.MethodPut, "/permissions/"+esc(vhost)+"/"+esc(user), p, nil)
}

// PutVhostLimit sets a vhost limit (max-connections, max-queues).
func (c *Client) PutVhostLimit(ctx context.Context, vhost, name string, value int) error {
	return c.do(ctx, http.MethodPut, "/vhost-limits/"+esc(vhost)+"/"+esc(name), map[string]any{"value": value}, nil)
}

// PutUserLimit sets a user limit (max-connections, max-channels).
func (c *Client) PutUserLimit(ctx context.Context, user, name string, value int) error {
	return c.do(ctx, http.MethodPut, "/user-limits/"+esc(user)+"/"+esc(name), map[string]any{"value": value}, nil)
}

// Policy is a RabbitMQ policy.
type Policy struct {
	Pattern    string         `json:"pattern"`
	ApplyTo    string         `json:"apply-to"`
	Priority   int            `json:"priority"`
	Definition map[string]any `json:"definition"`
}

// PutPolicy sets a policy on a vhost.
func (c *Client) PutPolicy(ctx context.Context, vhost, name string, p Policy) error {
	return c.do(ctx, http.MethodPut, "/policies/"+esc(vhost)+"/"+esc(name), p, nil)
}
