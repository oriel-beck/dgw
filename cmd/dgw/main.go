// Command dgw is a self-hosted Discord gateway that publishes events to
// RabbitMQ.
//
//	dgw all                       run every role in one process (standalone)
//	dgw control|gateway|rest      run one role of a cluster
//	dgw keygen [--own]            make a join key, its hash and a TOKEN_KEY
//	dgw join-info                 print the bootstrap address and password for instances
//	dgw bot-key [--app ID]        print a joined bot's key, for its instances
//	dgw intents status|approve    show or approve a pending intent change
//	dgw shards status|double      show the shards, or double their count
//	dgw health                    exit 0 if the running dgw is ready (container health checks)
//	dgw version                   print the version
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/oriel-beck/dgw/internal/cache"
	"github.com/oriel-beck/dgw/internal/config"
	"github.com/oriel-beck/dgw/internal/control"
	"github.com/oriel-beck/dgw/internal/gateway"
	"github.com/oriel-beck/dgw/internal/membroker"
	"github.com/oriel-beck/dgw/internal/rabbitadmin"
	"github.com/oriel-beck/dgw/internal/session"
	"github.com/oriel-beck/dgw/internal/store"
	"github.com/valkey-io/valkey-go"
)

// stdin is read for confirmations; tests replace it.
var stdin io.Reader = os.Stdin

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

const usage = `usage: dgw <command>

commands:
  all                     run the gateway in one process (standalone)
  control                 cluster: manage the bots and assign shards to gateway workers (one active)
  gateway                 cluster: run the shards control assigns to this worker
  rest                    cluster: proxy REST calls and serve the cached state (one active)
  keygen [--own]          make a join key (or hash your own, read from stdin) and a TOKEN_KEY
  join-info               print the bootstrap vhost, user and password bot instances connect with
  bot-key [--app ID]      print a joined bot's key: instances register with it instead of the token
  intents status [--app ID]          show the intents and any change waiting for approval
  intents approve [--yes] [--app ID] approve the waiting change (shows its cost first);
                                     --app picks the bot when the state file has several
  shards status [--app ID]           show the shards and their server counts
  shards double [--yes] [--app ID]   double the shard count without a gap (shows its cost first)
  health                  exit 0 if the dgw on REST_LISTEN is ready
  version                 print the version

Settings come from the environment. Required: JOIN_KEY_HASH and TOKEN_KEY
(both from dgw keygen) and AMQP_URL, or TRANSPORT=gateway to run without
RabbitMQ: instances then connect to dgw's own address (REST_LISTEN).
A bot joins when an instance registers with the join key and the bot's
token; dgw keeps the token sealed with TOKEN_KEY and gives the bot a key,
which its other instances register with instead of the token. Sessions are saved in SQLITE_PATH (default dgw.db),
or in PostgreSQL when DATABASE_URL is set.

A cluster runs dgw control, dgw gateway and dgw rest processes (two of
control and rest for failover, as many gateway workers as needed). They
share PostgreSQL (DATABASE_URL, required) and Redis or Valkey (REDIS_URL;
CACHE=off runs without a guild cache). dgw control also needs JOIN_KEY_HASH
and REST_URL (the rest processes' address, for instances). Optional:
DGW_ID (this process's name), WORKER_CAPACITY (shards per worker, default
32) and REST_ADVERTISE_URL (how the other rest process reaches this one).
`

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// testHooks adjust the gateway config. Only test builds (-tags dgwtest)
// add any; see crash_dgwtest.go.
var testHooks []func(*gateway.Config)

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) > 0 && args[0] == "intents" {
		return runIntents(args[1:], stdin, stdout, stderr)
	}
	if len(args) > 0 && args[0] == "keygen" {
		return runKeygen(args[1:], stdin, stdout, stderr)
	}
	if len(args) > 0 && args[0] == "bot-key" {
		return runBotKey(args[1:], stdout, stderr)
	}
	if len(args) > 0 && args[0] == "join-info" {
		return runJoinInfo(args[1:], stdout, stderr)
	}
	if len(args) > 0 && args[0] == "shards" {
		return runShards(args[1:], stdin, stdout, stderr)
	}
	if len(args) != 1 {
		fmt.Fprint(stderr, usage)
		return 2
	}
	switch args[0] {
	case "version":
		fmt.Fprintln(stdout, "dgw", version)
		return 0
	case "health":
		return runHealth(stdout, stderr)
	case config.RoleAll, config.RoleControl, config.RoleGateway, config.RoleRest:
	case "-h", "--help", "help":
		fmt.Fprint(stdout, usage)
		return 0
	default:
		fmt.Fprintf(stderr, "dgw: unknown command %q\n\n%s", args[0], usage)
		return 2
	}

	role := args[0]
	cfg, err := config.LoadRole(role, os.LookupEnv)
	if err != nil {
		fmt.Fprintf(stderr, "dgw: bad settings:\n%v\n", err)
		return 2
	}
	opts := &slog.HandlerOptions{Level: cfg.LogLevel}
	var h slog.Handler = slog.NewTextHandler(stderr, opts)
	if cfg.LogFormat == "json" {
		h = slog.NewJSONHandler(stderr, opts)
	}
	log := slog.New(h)
	log.Info("dgw starting", "version", version, "config", cfg)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	st, where, err := openState(ctx, cfg.DatabaseURL, cfg.SQLitePath, false)
	if err != nil {
		log.Error("opening the store failed", "store", where, "err", err)
		return 1
	}
	defer st.Close()
	var rdb valkey.Client
	if cfg.Cache == "redis" {
		rdb, err = cache.OpenRedis(cfg.RedisURL)
		if err != nil {
			log.Error("the guild cache's Redis server is unreachable", "url", config.RedactURL(cfg.RedisURL), "err", err)
			return 1
		}
		defer rdb.Close()
	}
	switch role {
	case config.RoleGateway:
		err = gateway.RunWorker(ctx, gateway.WorkerConfig{
			ID: cfg.ID, Capacity: cfg.WorkerCapacity, Store: st, Redis: rdb, NoCache: cfg.Cache == "off",
			AMQPURL: cfg.AMQPURL, Namespace: cfg.Namespace, Isolation: cfg.Isolation, Box: cfg.Box,
			Listen: cfg.RESTListen, Session: sessionConfig(cfg), Logger: log,
		})
	case config.RoleRest:
		err = gateway.RunREST(ctx, gateway.RESTRoleConfig{
			ID: cfg.ID, Store: st, Box: cfg.Box, Redis: rdb,
			Listen: cfg.RESTListen, AdvertiseURL: cfg.RESTAdvertiseURL, APIURL: cfg.APIURL,
			RESTGlobalPerSecond: cfg.RESTGlobalPerSecond, RESTMaxBody: cfg.RESTMaxBody, RESTMaxTotalBody: cfg.RESTMaxTotalBody,
			Logger: log,
		})
	default:
		bcfg, code := botsConfig(cfg, st, log)
		if code != 0 {
			return code
		}
		bcfg.Bot.Redis = rdb
		for _, hook := range testHooks {
			hook(&bcfg.Bot)
		}
		if role == config.RoleControl {
			err = gateway.RunControl(ctx, gateway.ControlConfig{Bots: bcfg, ID: cfg.ID})
		} else {
			err = gateway.RunBots(ctx, bcfg)
		}
	}
	if err != nil && !errors.Is(err, context.Canceled) {
		log.Error("dgw stopped", "err", err)
		return 1
	}
	log.Info("dgw stopped")
	return 0
}

// sessionConfig applies COMPRESSION to every Discord connection.
func sessionConfig(cfg config.Config) func(*session.Config) {
	return func(c *session.Config) { c.NoCompression = cfg.Compression == "off" }
}

// botsConfig is the bot manager's config, for dgw all and dgw control.
func botsConfig(cfg config.Config, st store.Store, log *slog.Logger) (gateway.BotsConfig, int) {
	bcfg := gateway.BotsConfig{
		Bot: gateway.Config{
			APIURL: cfg.APIURL, AMQPURL: cfg.AMQPURL, Namespace: cfg.Namespace,
			Intents: cfg.Intents, AllowedIntents: cfg.AllowedIntents, IntentPolicy: cfg.IntentPolicy,
			Shards: cfg.Shards, AutoReshard: cfg.AutoReshard, ReshardWarn: cfg.ReshardAt, NoCache: cfg.Cache == "off",
			Control:    func(c *control.Config) { c.QueueType, c.ServiceTTL = cfg.QueueType, cfg.ServiceTTL },
			Session:    sessionConfig(cfg),
			RESTListen: cfg.RESTListen, RESTURL: cfg.RESTURL,
			RESTGlobalPerSecond: cfg.RESTGlobalPerSecond, RESTMaxBody: cfg.RESTMaxBody, RESTMaxTotalBody: cfg.RESTMaxTotalBody,
		},
		Store: st, JoinKeys: cfg.JoinKeys, Box: cfg.Box, Isolation: cfg.Isolation,
		BootstrapPassword: cfg.BootstrapPassword, AllowTokens: cfg.AllowTokens, BotTTL: cfg.BotTTL,
		Limits: gateway.BotLimits{MaxConnections: cfg.BotMaxConnections, MaxChannels: cfg.BotMaxChannels, MaxQueues: cfg.BotMaxQueues},
		Logger: log,
	}
	if cfg.Transport == gateway.TransportGateway {
		bcfg.Memory = membroker.New(membroker.Config{MaxBytes: cfg.MemoryMax, Logger: log})
		return bcfg, 0
	}
	if cfg.Isolation == gateway.IsolationVhost {
		admin, err := rabbitadmin.New(cfg.AdminURL)
		if err != nil {
			log.Error("RABBITMQ_ADMIN_URL", "err", err)
			return bcfg, 2
		}
		bcfg.Admin = admin
	}
	return bcfg, 0
}
