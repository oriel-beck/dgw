package cache

import (
	"context"
	"encoding/json"
	"os"
	"sort"
	"testing"

	"github.com/valkey-io/valkey-go"

	"github.com/oriel-beck/dgw/internal/store"
	"github.com/oriel-beck/dgw/internal/testutil"
)

func TestMain(m *testing.M) {
	code := m.Run()
	testutil.StopServices()
	os.Exit(code)
}

func names(t *testing.T, es []Entry) []string {
	t.Helper()
	var out []string
	for _, e := range es {
		var d struct {
			ID   string `json:"id"`
			Name string `json:"name"`
		}
		if err := json.Unmarshal(e.Data, &d); err != nil {
			t.Fatal(err)
		}
		out = append(out, d.ID+":"+d.Name)
	}
	sort.Strings(out)
	return out
}

func eq(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// guildID 4194304 is shard 1 of 2 (4194304 >> 22 = 1).
const guildCreate = `{"id":"4194304","name":"g","member_count":3,
	"channels":[{"id":"10","name":"general","type":0},{"id":"11","name":"voice","type":2}],
	"roles":[{"id":"4194304","name":"@everyone"}],
	"threads":[{"id":"20","name":"t","parent_id":"10","guild_id":"4194304","thread_metadata":{"archived":false}}],
	"members":[{"user":{"id":"1"}}],"presences":[],"voice_states":[]}`

func TestApply(t *testing.T) { eachBackend(t, testApply) }

func testApply(t *testing.T, newCache func(writer int64) Cache) {
	c := newCache(1)
	pos := func(s int64) Pos { return Pos{7, s} }
	c.Apply("GUILD_CREATE", json.RawMessage(guildCreate), pos(1))
	g, ok := guildOf(t, c, 4194304)
	if !ok {
		t.Fatal("guild missing")
	}
	var base map[string]any
	_ = json.Unmarshal(g.Guild.Data, &base)
	if base["name"] != "g" || base["members"] != nil || base["channels"] != nil || g.Guild.Pos != pos(1) {
		t.Fatalf("base: %s %v", g.Guild.Data, g.Guild.Pos)
	}
	if got := names(t, g.Channels); !eq(got, []string{"10:general", "11:voice"}) {
		t.Fatalf("channels: %v", got)
	}

	c.Apply("CHANNEL_UPDATE", json.RawMessage(`{"id":"10","guild_id":"4194304","name":"chat"}`), pos(2))
	c.Apply("CHANNEL_CREATE", json.RawMessage(`{"id":"12","guild_id":"4194304","name":"new"}`), pos(3))
	c.Apply("CHANNEL_CREATE", json.RawMessage(`{"id":"99","name":"dm","type":1}`), pos(4))
	c.Apply("GUILD_ROLE_CREATE", json.RawMessage(`{"guild_id":"4194304","role":{"id":"30","name":"mod"}}`), pos(5))
	c.Apply("GUILD_ROLE_DELETE", json.RawMessage(`{"guild_id":"4194304","role_id":"4194304"}`), pos(6))
	c.Apply("THREAD_CREATE", json.RawMessage(`{"id":"21","guild_id":"4194304","parent_id":"12","name":"t2"}`), pos(7))
	c.Apply("GUILD_UPDATE", json.RawMessage(`{"id":"4194304","name":"renamed"}`), pos(8))
	g, _ = guildOf(t, c, 4194304)
	if got := names(t, g.Channels); !eq(got, []string{"10:chat", "11:voice", "12:new"}) {
		t.Fatalf("channels: %v", got)
	}
	if got := names(t, g.Roles); !eq(got, []string{"30:mod"}) {
		t.Fatalf("roles: %v", got)
	}
	if got := names(t, g.Threads); !eq(got, []string{"20:t", "21:t2"}) {
		t.Fatalf("threads: %v", got)
	}
	if g.Guild.Pos != pos(8) || !json.Valid(g.Guild.Data) {
		t.Fatalf("guild: %+v", g.Guild)
	}
	for _, ch := range g.Channels {
		if names(t, []Entry{ch})[0] == "10:chat" && ch.Pos != pos(2) {
			t.Fatalf("channel pos %v", ch.Pos)
		}
	}

	// Deleting a channel drops its threads; archiving drops a thread.
	c.Apply("CHANNEL_DELETE", json.RawMessage(`{"id":"12","guild_id":"4194304"}`), pos(9))
	c.Apply("THREAD_UPDATE", json.RawMessage(`{"id":"20","guild_id":"4194304","parent_id":"10","thread_metadata":{"archived":true}}`), pos(10))
	g, _ = guildOf(t, c, 4194304)
	if len(g.Threads) != 0 || len(g.Channels) != 2 {
		t.Fatalf("after deletes: %+v", g)
	}
	if g.AsOf != pos(10) {
		t.Fatalf("asOf %v, want the last delete's position", g.AsOf)
	}

	// A sync for channel 10 replaces its threads only.
	c.Apply("THREAD_CREATE", json.RawMessage(`{"id":"22","guild_id":"4194304","parent_id":"11","name":"keep"}`), pos(11))
	c.Apply("THREAD_LIST_SYNC", json.RawMessage(`{"guild_id":"4194304","channel_ids":["10"],
		"threads":[{"id":"23","parent_id":"10","name":"synced"}]}`), pos(12))
	g, _ = guildOf(t, c, 4194304)
	if got := names(t, g.Threads); !eq(got, []string{"22:keep", "23:synced"}) {
		t.Fatalf("threads after sync: %v", got)
	}

	c.Apply("GUILD_DELETE", json.RawMessage(`{"id":"4194304","unavailable":true}`), pos(13))
	if g, ok := guildOf(t, c, 4194304); !ok || !g.Unavailable {
		t.Fatalf("outage: %+v %v", g, ok)
	}
	c.Apply("GUILD_DELETE", json.RawMessage(`{"id":"4194304"}`), pos(14))
	if _, ok := guildOf(t, c, 4194304); ok {
		t.Fatal("left guild still cached")
	}
}

func TestReady(t *testing.T) { eachBackend(t, testReady) }

func testReady(t *testing.T, newCache func(writer int64) Cache) {
	c := newCache(1)
	for _, id := range []string{"4194304", "8388608", "12582912"} { // shards 1, 0, 1 of 2
		c.Apply("GUILD_CREATE", json.RawMessage(`{"id":"`+id+`"}`), Pos{1, 1})
	}
	c.Ready(1, 2, json.RawMessage(`{"user":{"id":"5","username":"bot"},"application":{"id":"6"},
		"guilds":[{"id":"4194304","unavailable":true}]}`))
	if got := len(idsOf(t, c)); got != 2 {
		t.Fatalf("guilds: %v", idsOf(t, c))
	}
	if _, ok := guildOf(t, c, 8388608); !ok {
		t.Fatal("other shard's guild dropped")
	}
	if _, ok := guildOf(t, c, 12582912); ok {
		t.Fatal("left guild kept")
	}
	var self struct {
		User        struct{ Username string } `json:"user"`
		Application struct{ ID string }       `json:"application"`
	}
	if err := json.Unmarshal(selfOf(t, c), &self); err != nil || self.User.Username != "bot" || self.Application.ID != "6" {
		t.Fatalf("self: %s %v", selfOf(t, c), err)
	}
}

func TestSaveAndLoad(t *testing.T) { eachBackend(t, testSaveAndLoad) }

func testSaveAndLoad(t *testing.T, newCache func(writer int64) Cache) {
	ctx := context.Background()
	c := newCache(1)
	c.Ready(0, 1, json.RawMessage(`{"user":{"id":"5"},"application":{"id":"6"},"guilds":[]}`))
	c.Apply("GUILD_CREATE", json.RawMessage(guildCreate), Pos{1, 1})
	c.Apply("GUILD_CREATE", json.RawMessage(`{"id":"8388608","channels":[{"id":"40","name":"x"}]}`), Pos{1, 2})
	if err := c.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	// Single-row changes after the first save.
	c.Apply("CHANNEL_UPDATE", json.RawMessage(`{"id":"10","guild_id":"4194304","name":"chat"}`), Pos{1, 3})
	c.Apply("GUILD_ROLE_DELETE", json.RawMessage(`{"guild_id":"4194304","role_id":"4194304"}`), Pos{1, 4})
	c.Apply("GUILD_DELETE", json.RawMessage(`{"id":"8388608"}`), Pos{1, 5})
	c.Apply("GUILD_CREATE", json.RawMessage(`{"id":"12582912"}`), Pos{1, 6})
	c.Apply("GUILD_DELETE", json.RawMessage(`{"id":"12582912","unavailable":true}`), Pos{1, 7})
	if err := c.Flush(ctx); err != nil {
		t.Fatal(err)
	}

	d := newCache(1)
	if err := d.Load(ctx); err != nil {
		t.Fatal(err)
	}
	want, _ := guildOf(t, c, 4194304)
	got, ok := guildOf(t, d, 4194304)
	if !ok {
		t.Fatal("not loaded")
	}
	if !eq(names(t, got.Channels), names(t, want.Channels)) || len(got.Roles) != 0 ||
		!eq(names(t, got.Threads), names(t, want.Threads)) || string(got.Guild.Data) != string(want.Guild.Data) {
		t.Fatalf("loaded %+v, want %+v", got, want)
	}
	for _, ch := range got.Channels {
		if names(t, []Entry{ch})[0] == "10:chat" && ch.Pos != (Pos{1, 3}) {
			t.Fatalf("pos %v", ch.Pos)
		}
	}
	if _, ok := guildOf(t, d, 8388608); ok {
		t.Fatal("deleted guild loaded")
	}
	if g, ok := guildOf(t, d, 12582912); !ok || !g.Unavailable {
		t.Fatalf("outage not kept: %+v %v", g, ok)
	}
	if string(selfOf(t, d)) != string(selfOf(t, c)) {
		t.Fatalf("self %s", selfOf(t, d))
	}
}

func TestPosJSON(t *testing.T) {
	b, _ := json.Marshal(Pos{12, 34})
	var p Pos
	if string(b) != `"12-34"` || json.Unmarshal(b, &p) != nil || p != (Pos{12, 34}) {
		t.Fatalf("%s %v", b, p)
	}
	if json.Unmarshal([]byte(`"12"`), &p) == nil || !(Pos{1, 9}).Less(Pos{2, 0}) || (Pos{2, 1}).Less(Pos{2, 1}) {
		t.Fatal("bad positions accepted or misordered")
	}
}

func guildOf(t *testing.T, c Cache, id uint64) (Guild, bool) {
	t.Helper()
	flush(t, c)
	g, ok, err := c.Guild(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	return g, ok
}

func idsOf(t *testing.T, c Cache) []uint64 {
	t.Helper()
	flush(t, c)
	ids, err := c.GuildIDs(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	return ids
}

func selfOf(t *testing.T, c Cache) json.RawMessage {
	t.Helper()
	flush(t, c)
	s, err := c.Self(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// The Memory backend is a Cache.
var _ Cache = (*Memory)(nil)

// Rows carry this process's writer epoch; a lower one cannot undo them.
func TestWriterEpoch(t *testing.T) { testutil.EachStore(t, testWriterEpoch) }

func testWriterEpoch(t *testing.T, db testutil.StoreDB) {
	ctx := context.Background()
	st := db.Open(t)
	newer := NewMemory(st, 9, nil)
	newer.Apply("GUILD_CREATE", json.RawMessage(guildCreate), Pos{1, 1})
	if err := newer.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	// A process with an older writer epoch that still thinks it owns the
	// shard deletes the guild: refused.
	older := NewMemory(st, 3, nil)
	older.Apply("GUILD_CREATE", json.RawMessage(guildCreate), Pos{1, 2})
	older.Apply("GUILD_DELETE", json.RawMessage(`{"id":"4194304"}`), Pos{1, 3})
	if err := older.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	rows, _ := st.LoadCache(ctx)
	if len(rows) == 0 {
		t.Fatal("an older writer deleted the guild")
	}
	for _, r := range rows {
		if r.Writer != 9 {
			t.Fatalf("row %+v", r)
		}
	}
}

// rebuild puts a served guild back together as a GUILD_CREATE payload.
func rebuild(t *testing.T, g Guild) map[string]any {
	t.Helper()
	var out map[string]any
	if err := json.Unmarshal(g.Guild.Data, &out); err != nil {
		t.Fatal(err)
	}
	for field, es := range map[string][]Entry{"channels": g.Channels, "roles": g.Roles, "threads": g.Threads} {
		list := []any{}
		for _, e := range es {
			var o any
			if err := json.Unmarshal(e.Data, &o); err != nil {
				t.Fatal(err)
			}
			list = append(list, o)
		}
		out[field] = list
	}
	return normalize(out).(map[string]any)
}

// normalize sorts lists of objects by id (or sound_id), so payloads compare
// regardless of order.
func normalize(v any) any {
	switch x := v.(type) {
	case map[string]any:
		for k, e := range x {
			x[k] = normalize(e)
		}
	case []any:
		for i, e := range x {
			x[i] = normalize(e)
		}
		idOf := func(e any) string {
			m, _ := e.(map[string]any)
			for _, k := range []string{"id", "sound_id"} {
				if s, ok := m[k].(string); ok {
					return s
				}
			}
			return ""
		}
		sort.SliceStable(x, func(i, j int) bool { return idOf(x[i]) < idOf(x[j]) })
	}
	return v
}

func decode(t *testing.T, s string) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal([]byte(s), &m); err != nil {
		t.Fatal(err)
	}
	return normalize(m).(map[string]any)
}

// The guild-state conformance fixture: a GUILD_CREATE with every field
// Discord sends, then every event that changes a cached field, rebuilds to
// the payload a new GUILD_CREATE would carry (members, presences and voice
// states aside: not cached). The TypeScript client runs the same fixture.
func TestRebuildGuildCreate(t *testing.T) {
	raw, err := os.ReadFile("../../spec/testdata/guild-state.json")
	if err != nil {
		t.Fatal(err)
	}
	var fx struct {
		Create json.RawMessage `json:"create"`
		Events []fixtureEvent  `json:"events"`
		Want   json.RawMessage `json:"want"`
	}
	if err := json.Unmarshal(raw, &fx); err != nil {
		t.Fatal(err)
	}
	want := decode(t, string(fx.Want))
	eachBackend(t, func(t *testing.T, newCache func(int64) Cache) { testRebuild(t, newCache, fx.Create, want, fx.Events) })
}

type fixtureEvent = struct {
	Name string          `json:"name"`
	Data json.RawMessage `json:"data"`
}

func testRebuild(t *testing.T, newCache func(int64) Cache, create json.RawMessage, want map[string]any, events []fixtureEvent) {
	fx := struct {
		Create json.RawMessage
		Events []fixtureEvent
	}{create, events}
	apply := func(c Cache) {
		c.Apply("GUILD_CREATE", fx.Create, Pos{1, 1})
		for i, e := range fx.Events {
			c.Apply(e.Name, e.Data, Pos{1, int64(i + 2)})
		}
	}

	// GUILD_CREATE alone keeps every field.
	c := newCache(1)
	c.Apply("GUILD_CREATE", fx.Create, Pos{1, 1})
	g, _ := guildOf(t, c, 4194304)
	created := decode(t, string(fx.Create))
	for _, f := range []string{"members", "presences", "voice_states"} {
		delete(created, f)
	}
	if got := rebuild(t, g); !jsonEqual(got, created) {
		t.Fatalf("after GUILD_CREATE:\n got %v\nwant %v", got, created)
	}

	c = newCache(1)
	apply(c)
	g, _ = guildOf(t, c, 4194304)
	if got := rebuild(t, g); !jsonEqual(got, want) {
		gb, _ := json.MarshalIndent(got, "", " ")
		wb, _ := json.MarshalIndent(want, "", " ")
		t.Fatalf("after the events:\n got %s\nwant %s", gb, wb)
	}
	if g.AsOf != (Pos{1, int64(len(fx.Events) + 1)}) {
		t.Fatalf("asOf %v", g.AsOf)
	}

	// The saved snapshot holds the same.
	c3 := newCache(2)
	if err := c3.Load(context.Background()); err != nil {
		t.Fatal(err)
	}
	g, _ = guildOf(t, c3, 4194304)
	if got := rebuild(t, g); !jsonEqual(got, want) {
		t.Fatalf("after a restart: %v", got)
	}
}

func jsonEqual(a, b any) bool {
	ab, _ := json.Marshal(a)
	bb, _ := json.Marshal(b)
	return string(ab) == string(bb)
}

func openTestStore(t *testing.T) store.Store {
	t.Helper()
	st := testutil.NewStoreDB(t).Open(t)
	return st
}

// eachBackend runs f once per Cache backend: Memory saving to a store
// (DGW_TEST_STORE picks which), and Redis. The caches one run of f makes
// share their saved state, as the processes of a cluster or a restarted
// process do.
func eachBackend(t *testing.T, f func(t *testing.T, newCache func(writer int64) Cache)) {
	t.Run("memory", func(t *testing.T) {
		st := openTestStore(t)
		f(t, func(w int64) Cache { return NewMemory(st, w, nil) })
	})
	t.Run("redis", func(t *testing.T) {
		rdb, app := redisClient(t)
		f(t, func(w int64) Cache { return NewRedis(rdb, app, w, nil) })
	})
}

func redisClient(t *testing.T) (valkey.Client, uint64) {
	t.Helper()
	url, app := testutil.RedisApp(t)
	rdb, err := OpenRedis(url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rdb.Close)
	return rdb, app
}

func flush(t *testing.T, c Cache) {
	t.Helper()
	if err := c.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// Who is in voice is known from SetVoices on, follows the events, and is never saved.
func TestVoices(t *testing.T) {
	c := NewMemory(nil, 1, nil)
	users := func() any {
		g, _ := guildOf(t, c, 4194304)
		if g.VoiceStates == nil {
			return nil
		}
		out := map[string]string{}
		for _, e := range *g.VoiceStates {
			var v struct {
				User    string `json:"user_id"`
				Channel string `json:"channel_id"`
			}
			if err := json.Unmarshal(e.Data, &v); err != nil {
				t.Fatal(err)
			}
			out[v.User] = v.Channel
		}
		b, _ := json.Marshal(out)
		return string(b)
	}
	is := func(want any) {
		t.Helper()
		if got := users(); got != want {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
	create := json.RawMessage(`{"id":"4194304","voice_states":[{"user_id":"1","channel_id":"11"},{"user_id":"2","channel_id":"11"}]}`)
	c.Apply("GUILD_CREATE", create, Pos{1, 1})
	is(nil) // the session may not have the intent
	c.Apply("VOICE_STATE_UPDATE", json.RawMessage(`{"guild_id":"4194304","user_id":"3","channel_id":"11"}`), Pos{1, 2})
	is(nil)
	c.SetVoices(create, Pos{1, 3})
	is(`{"1":"11","2":"11"}`)
	c.Apply("VOICE_STATE_UPDATE", json.RawMessage(`{"guild_id":"4194304","user_id":"1","channel_id":null}`), Pos{1, 4})
	c.Apply("VOICE_STATE_UPDATE", json.RawMessage(`{"guild_id":"4194304","user_id":"2","channel_id":"12"}`), Pos{1, 5})
	is(`{"2":"12"}`)
	c.Apply("VOICE_STATE_UPDATE", json.RawMessage(`{"guild_id":"4194304","user_id":"2","channel_id":null}`), Pos{1, 6})
	is(`{}`)           // nobody, and that is known
	c.DropVoices(0, 2) // another shard
	is(`{}`)
	c.DropVoices(1, 2)
	is(nil)
}
