package gateway

import (
	"encoding/json"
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
//
// Each object carries the position of its last change ("epoch-seq", like
// x-dgw-pos). Instances consume first and fetch second; per object, the
// highest position wins.
func stateHandler(c *cache.Cache, authorized func(string) bool) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+StatePrefix+"/self", func(w http.ResponseWriter, r *http.Request) {
		self := c.Self()
		if self == nil {
			stateError(w, http.StatusServiceUnavailable, "NOT_READY", "no session has been ready yet")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(self)
	})
	mux.HandleFunc("GET "+StatePrefix+"/guilds/{id}", func(w http.ResponseWriter, r *http.Request) {
		if !c.Guilds() {
			stateError(w, http.StatusNotFound, "CACHE_OFF", "the guild cache is off (CACHE=off)")
			return
		}
		id, err := strconv.ParseUint(r.PathValue("id"), 10, 64)
		if err != nil {
			stateError(w, http.StatusBadRequest, "BAD_REQUEST", "the guild id is not a snowflake")
			return
		}
		g, ok := c.Guild(id)
		if !ok {
			stateError(w, http.StatusNotFound, "UNKNOWN_GUILD", "the bot is not in this guild")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(g)
	})
	mux.HandleFunc("GET "+StatePrefix+"/guilds", func(w http.ResponseWriter, r *http.Request) {
		if !c.Guilds() {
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
		ids := c.GuildIDs(func(id uint64) bool { return broker.Slot(id)%n == p })
		w.Header().Set("Content-Type", "application/x-ndjson")
		enc := json.NewEncoder(w) // one object per line
		flusher, _ := w.(http.Flusher)
		for i, id := range ids {
			g, ok := c.Guild(id)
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
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !authorized(r.Header.Get("Authorization")) {
			stateError(w, http.StatusUnauthorized, "UNAUTHORIZED", "send Authorization: Bot <REST secret>")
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
