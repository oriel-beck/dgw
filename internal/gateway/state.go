package gateway

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"

	"github.com/oriel-beck/dgw/internal/broker"
	"github.com/oriel-beck/dgw/internal/cache"
)

// StatePrefix is where the guild state is served, next to the REST proxy.
const StatePrefix = "/dgw/v1"

// stateHandler serves the cached state to instances that hold the REST
// secret:
//
//	GET /dgw/v1/self                                  the bot user and application
//	GET /dgw/v1/guilds/{id}                           one guild
//	GET /dgw/v1/guilds?partition=p&partitions=n       every guild whose slot % n == p, one per line
//	GET /dgw/v1/ready?shard=p&shards=n                READY, then GUILD_CREATE per guild, one dispatch per line
//
// Each object carries the position of its last change ("epoch-seq", like
// x-dgw-pos). Instances consume first and fetch second; per object, the
// highest position wins.
func stateHandler(current func() cache.Cache, authorized func(string) bool) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+StatePrefix+"/self", func(w http.ResponseWriter, r *http.Request) {
		c := current()
		self, err := c.Self(r.Context())
		if err != nil {
			stateError(w, http.StatusServiceUnavailable, "CACHE_UNAVAILABLE", err.Error())
			return
		}
		if self == nil {
			stateError(w, http.StatusServiceUnavailable, "NOT_READY", "no session has been ready yet")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(self)
	})
	mux.HandleFunc("GET "+StatePrefix+"/guilds/{id}", func(w http.ResponseWriter, r *http.Request) {
		c := current()
		if !c.Enabled() {
			stateError(w, http.StatusNotFound, "CACHE_OFF", "the guild cache is off (CACHE=off)")
			return
		}
		id, err := strconv.ParseUint(r.PathValue("id"), 10, 64)
		if err != nil {
			stateError(w, http.StatusBadRequest, "BAD_REQUEST", "the guild id is not a snowflake")
			return
		}
		g, ok, err := c.Guild(r.Context(), id)
		if err != nil {
			stateError(w, http.StatusServiceUnavailable, "CACHE_UNAVAILABLE", err.Error())
			return
		}
		if !ok {
			stateError(w, http.StatusNotFound, "UNKNOWN_GUILD", "the bot is not in this guild")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(g)
	})
	mux.HandleFunc("GET "+StatePrefix+"/guilds", func(w http.ResponseWriter, r *http.Request) {
		c := current()
		if !c.Enabled() {
			stateError(w, http.StatusNotFound, "CACHE_OFF", "the guild cache is off (CACHE=off)")
			return
		}
		p, n := 0, 1
		q := r.URL.Query()
		var err error
		if s := q.Get("partitions"); s != "" {
			if n, err = strconv.Atoi(s); err != nil || n < 1 || n > broker.Slots {
				stateError(w, http.StatusBadRequest, "BAD_REQUEST", "partitions must be 1 to 64")
				return
			}
		}
		if s := q.Get("partition"); s != "" {
			if p, err = strconv.Atoi(s); err != nil || p < 0 || p >= n {
				stateError(w, http.StatusBadRequest, "BAD_REQUEST", "partition must be 0 to partitions-1")
				return
			}
		}
		ids, err := c.GuildIDs(r.Context(), func(id uint64) bool { return broker.Slot(id)%n == p })
		if err != nil {
			stateError(w, http.StatusServiceUnavailable, "CACHE_UNAVAILABLE", err.Error())
			return
		}
		w.Header().Set("Content-Type", "application/x-ndjson")
		enc := json.NewEncoder(w) // one object per line
		flusher, _ := w.(http.Flusher)
		for i, id := range ids {
			g, ok, err := c.Guild(r.Context(), id)
			if err != nil {
				return // the stream ends early; the client sees a cut line or fewer guilds
			}
			if !ok {
				continue // left since the list was taken
			}
			if err := enc.Encode(g); err != nil {
				return
			}
			if flusher != nil && i%100 == 99 {
				flusher.Flush()
			}
		}
	})
	mux.HandleFunc("GET "+StatePrefix+"/ready", func(w http.ResponseWriter, r *http.Request) {
		c := current()
		if !c.Enabled() {
			stateError(w, http.StatusNotFound, "CACHE_OFF", "the guild cache is off (CACHE=off)")
			return
		}
		p, n, ok := shardQuery(w, r)
		if !ok {
			return
		}
		self, err := c.Self(r.Context())
		if err != nil {
			stateError(w, http.StatusServiceUnavailable, "CACHE_UNAVAILABLE", err.Error())
			return
		}
		if self == nil {
			stateError(w, http.StatusServiceUnavailable, "NOT_READY", "no session has been ready yet")
			return
		}
		ids, err := c.GuildIDs(r.Context(), func(id uint64) bool { return shardOf(id, n) == p })
		if err != nil {
			stateError(w, http.StatusServiceUnavailable, "CACHE_UNAVAILABLE", err.Error())
			return
		}
		ready, err := readyData(self, p, n, ids)
		if err != nil {
			stateError(w, http.StatusServiceUnavailable, "CACHE_UNAVAILABLE", err.Error())
			return
		}
		w.Header().Set("Content-Type", "application/x-ndjson")
		enc := json.NewEncoder(w) // one dispatch per line
		if enc.Encode(dispatch{T: "READY", D: ready}) != nil {
			return
		}
		flusher, _ := w.(http.Flusher)
		for i, id := range ids {
			g, found, err := c.Guild(r.Context(), id)
			if err != nil {
				return // the stream ends early: READY lists guilds that did not arrive
			}
			if !found || g.Unavailable {
				continue // left since the list was taken, or unavailable (READY lists it)
			}
			d, err := cache.GuildCreate(g)
			if err != nil {
				return
			}
			if enc.Encode(dispatch{T: "GUILD_CREATE", D: d, AsOf: g.AsOf.String()}) != nil {
				return
			}
			if flusher != nil && i%100 == 99 {
				flusher.Flush()
			}
		}
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !authorized(r.Header.Get("Authorization")) {
			stateError(w, http.StatusUnauthorized, "UNAUTHORIZED", "send Authorization: Bot <REST secret>")
			return
		}
		if current() == nil {
			stateError(w, http.StatusServiceUnavailable, "NOT_READY", "dgw is starting")
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func stateError(w http.ResponseWriter, status int, code, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"code": code, "message": msg})
}

// discordGatewayVersion is the Gateway version of the READY payloads.
const discordGatewayVersion = 10

// maxShards bounds ?shards= on the ready endpoint.
const maxShards = 65535

// dispatch is one line of GET /dgw/v1/ready: a Discord dispatch. AsOf is
// set on GUILD_CREATE lines: the position of the guild's last change.
type dispatch struct {
	T    string          `json:"t"`
	D    json.RawMessage `json:"d"`
	AsOf string          `json:"asOf,omitempty"`
}

// readyPayload is the d of a READY line.
type readyPayload struct {
	V           int                `json:"v"`
	User        json.RawMessage    `json:"user"`
	Application json.RawMessage    `json:"application"`
	Shard       [2]int             `json:"shard"`
	Guilds      []unavailableGuild `json:"guilds"`
}

type unavailableGuild struct {
	ID          string `json:"id"`
	Unavailable bool   `json:"unavailable"`
}

// readyData builds the READY payload of shard p of n from the saved
// READY's user and application, listing the shard's guilds as unavailable
// the way Discord does (a GUILD_CREATE follows each available one).
// session_id and resume_gateway_url are left out: the sessions are dgw's,
// and a client must not resume them.
func readyData(self json.RawMessage, p, n int, ids []uint64) (json.RawMessage, error) {
	var s struct {
		User        json.RawMessage `json:"user"`
		Application json.RawMessage `json:"application"`
	}
	if err := json.Unmarshal(self, &s); err != nil {
		return nil, fmt.Errorf("saved READY: %w", err)
	}
	guilds := make([]unavailableGuild, 0, len(ids))
	for _, id := range ids {
		guilds = append(guilds, unavailableGuild{ID: strconv.FormatUint(id, 10), Unavailable: true})
	}
	return json.Marshal(readyPayload{V: discordGatewayVersion, User: s.User, Application: s.Application,
		Shard: [2]int{p, n}, Guilds: guilds})
}

// shardOf is the shard a guild is on, of n shards.
func shardOf(id uint64, n int) int { return int((id >> 22) % uint64(n)) }

// shardQuery reads ?shard=p&shards=n (default shard 0 of 1). It writes the
// error and returns false when they are out of range.
func shardQuery(w http.ResponseWriter, r *http.Request) (p, n int, ok bool) {
	n = 1
	q := r.URL.Query()
	var err error
	if s := q.Get("shards"); s != "" {
		if n, err = strconv.Atoi(s); err != nil || n < 1 || n > maxShards {
			stateError(w, http.StatusBadRequest, "BAD_REQUEST", "shards must be 1 to 65535")
			return 0, 0, false
		}
	}
	if s := q.Get("shard"); s != "" {
		if p, err = strconv.Atoi(s); err != nil || p < 0 || p >= n {
			stateError(w, http.StatusBadRequest, "BAD_REQUEST", "shard must be 0 to shards-1")
			return 0, 0, false
		}
	}
	return p, n, true
}
