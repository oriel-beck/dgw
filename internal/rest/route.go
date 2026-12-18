// Package rest is the REST proxy: every call to Discord's REST API goes
// through it, so all instances and dgw itself share one view of the rate
// limits.
package rest

import (
	"strconv"
	"strings"
)

// route describes a request path for rate limiting and logging.
type route struct {
	// key is the method and the path with IDs replaced by ":id", except the
	// major parameter. Requests with the same key are queued together, in
	// order. It may hold a webhook token: never log it.
	key string
	// major is the channel, guild or webhook ID (with the webhook token,
	// which Discord counts as part of the major parameter).
	major string
	// log is key with tokens replaced, safe to log.
	log string
	// ownToken: the path carries its own token (interaction callbacks,
	// webhooks with a token), so no bot token is sent and no secret needed.
	ownToken bool
	// callback: an interaction callback, sent at once without queueing.
	callback bool
}

// parseRoute parses a path below /api/v10 (without that prefix).
func parseRoute(method, path string) route {
	parts := strings.Split(strings.Trim(path, "/"), "/")
	logParts := make([]string, len(parts))
	var major []string
	for i, p := range parts {
		logParts[i] = p
		prev, prev2 := "", ""
		if i > 0 {
			prev = parts[i-1]
		}
		if i > 1 {
			prev2 = parts[i-2]
		}
		switch {
		case prev == "channels" || prev == "guilds" || prev == "webhooks":
			if i == 1 { // only a leading resource is a major parameter
				major = append(major, p)
				continue
			}
		case prev2 == "webhooks" && i == 2:
			major = append(major, p)
			logParts[i] = ":token"
			continue
		case prev2 == "interactions" && i == 2:
			parts[i] = ":token"
			logParts[i] = ":token"
			continue
		}
		if isID(p) {
			parts[i] = ":id"
			logParts[i] = ":id"
		}
	}
	r := route{key: method + " /" + strings.Join(parts, "/"), major: strings.Join(major, "/"),
		log: method + " /" + strings.Join(logParts, "/")}
	r.callback = len(parts) == 4 && parts[0] == "interactions" && parts[3] == "callback"
	r.ownToken = r.callback || (len(parts) >= 3 && parts[0] == "webhooks")
	return r
}

func isID(s string) bool {
	if s == "" || len(s) > 20 {
		return false
	}
	_, err := strconv.ParseUint(s, 10, 64)
	return err == nil
}

// OwnToken reports whether a path below Prefix carries its own token
// (interaction callbacks, webhooks with a token), so it needs no REST
// secret. webhookID is the webhook's ID for webhook paths: for
// interaction follow-ups it is the application ID.
func OwnToken(method, path string) (ok bool, webhookID uint64) {
	path = strings.TrimPrefix(path, Prefix)
	r := parseRoute(method, path)
	if !r.ownToken {
		return false, 0
	}
	parts := strings.Split(strings.Trim(path, "/"), "/")
	if len(parts) > 1 && parts[0] == "webhooks" {
		webhookID, _ = strconv.ParseUint(parts[1], 10, 64)
	}
	return true, webhookID
}
