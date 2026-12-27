package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strconv"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/oriel-beck/dgw/internal/broker"
	"github.com/oriel-beck/dgw/internal/store"
	"github.com/oriel-beck/dgw/spec"
)

// Config configures the control server.
type Config struct {
	// AMQPURL and Names are where requests arrive: the control exchange
	// and queue, and the replies.
	AMQPURL string
	Names   broker.Names
	// Bot is where the bot's exchanges, queues, bindings and status
	// messages are. Zero: AMQPURL and Names.
	Bot   broker.Endpoint
	Store store.Store
	// Intents are always requested, registered or not (INTENTS).
	Intents uint64
	// Allowed are the intents registrations may ask for (ALLOWED_INTENTS).
	// Zero: every normal intent plus the privileged ones AppIntents reports.
	Allowed uint64
	// AppIntents returns the privileged intents enabled for the
	// application (its flags in GET /applications/@me). They are read
	// again when a registration would be refused for one, at most every
	// AppCheckMin (default 10s), and every AppRefresh (default 1m) while
	// Discord has refused an intent, so enabling an intent in the
	// Developer Portal needs no restart.
	AppIntents  func(ctx context.Context) (uint64, error)
	AppCheckMin time.Duration
	AppRefresh  time.Duration
	// BlockBackoffMax caps the wait before retrying an intent Discord
	// refused although the application flags enable it. Default 1h.
	BlockBackoffMax time.Duration
	// Policy is auto (default), approve or locked (INTENT_POLICY).
	Policy string
	// Fleet changes the shards' intents and Budget reads Discord's login
	// budget. Without a Fleet, intents never change (tests).
	Fleet  Fleet
	Budget func(ctx context.Context) (Budget, error)
	// ChangeDelay waits for more registrations after the desired intents
	// grow (default 5s), at most ChangeDelayMax (default 15s).
	// ChangeRetry is the wait after a postponed change (default 1m).
	ChangeDelay, ChangeDelayMax, ChangeRetry time.Duration
	// IdentifyInterval is the time between logins per bucket, for
	// estimates. Default 5s.
	IdentifyInterval time.Duration
	// QueueType is "classic" (default) or "quorum".
	QueueType string
	// HeartbeatInterval is what instances are told (default 15s);
	// InstanceTimeout removes a silent instance (default 60s); ServiceTTL
	// removes a service and its queues once it has had no instances that
	// long (default 24h).
	HeartbeatInterval time.Duration
	InstanceTimeout   time.Duration
	ServiceTTL        time.Duration
	// Observe, if set, sees every request and its reply (tests check them
	// against spec/).
	Observe func(request []byte, reply Reply)
	// ExpiryInterval is how often expiry is checked. Default 1s.
	ExpiryInterval time.Duration
	// ShardsReady returns how many shards are connected, of how many.
	ShardsReady func() (ready, total int)
	// Latencies, if set, returns the heartbeat latency of each shard, by
	// shard ID; 0 is not known.
	Latencies func() []time.Duration
	// Reshard asks for the shard count to double (a reshard request).
	// Without it, reshard requests are refused. A *ReshardRefused error
	// becomes RESHARD_REFUSED; other errors UNAVAILABLE.
	Reshard func(ctx context.Context) (ReshardResult, error)
	// RestURL is the REST proxy's base URL, passed to instances. RestSecret,
	// if set, is passed too (only for a secret dgw generated itself).
	RestURL, RestSecret string
	// Commands sends gateway commands. Without it, command requests are
	// refused.
	Commands               Commander
	MinBackoff, MaxBackoff time.Duration
	ConnectionName         string
	Logger                 *slog.Logger

	// Requests, if set, delivers the bot's requests instead of a control
	// queue on AMQPURL: several bots share one control queue, and the bot
	// manager passes each its own. Replies go to Inbound.Done; Send
	// publishes the GUILD_MEMBERS_CHUNK messages that follow a command.
	Requests <-chan Inbound
	Send     func(ctx context.Context, replyTo, correlationID, typ string, body []byte) error
	// Memory, if set, is where the bot's exchanges and queues are, instead
	// of RabbitMQ (TRANSPORT=gateway). Needs Requests.
	Memory broker.Channel
	// Live, if set, is called with the number of live instances (every
	// service) when control starts and whenever it changes.
	Live func(n int)
}

// Inbound is one request passed by the bot manager.
type Inbound struct {
	Body                   []byte
	ReplyTo, CorrelationID string
	// Done gets the reply.
	Done func(Reply)
}

// Server answers control requests. It keeps all state in one goroutine.
type Server struct {
	cfg      Config
	log      *slog.Logger
	services map[string]*service
	// desiredNow is desired() as of the loop's last look (DesiredNow).
	desiredNow atomic.Uint64
	topo       *topology
	now        func() time.Time
	intents    intentState
	results    chan outcome
	// appPriv are the privileged intents the application flags enable,
	// read at appChecked.
	appPriv    uint64
	appChecked time.Time
	limiter    commandLimiter
	chunks     *chunkRouter
	lastLive   int
}

// New loads the saved services.
func New(ctx context.Context, cfg Config) (*Server, error) {
	if cfg.QueueType == "" {
		cfg.QueueType = "classic"
	}
	if cfg.QueueType != "classic" && cfg.QueueType != "quorum" {
		return nil, fmt.Errorf("control: queue type %q: want classic or quorum", cfg.QueueType)
	}
	if cfg.Bot.URL == "" && cfg.Memory == nil {
		cfg.Bot = broker.Endpoint{URL: cfg.AMQPURL, Names: cfg.Names}
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = 15 * time.Second
	}
	if cfg.InstanceTimeout <= 0 {
		cfg.InstanceTimeout = 60 * time.Second
	}
	if cfg.ServiceTTL <= 0 {
		cfg.ServiceTTL = 24 * time.Hour
	}
	if cfg.ExpiryInterval <= 0 {
		cfg.ExpiryInterval = time.Second
	}
	if cfg.MinBackoff <= 0 {
		cfg.MinBackoff = 200 * time.Millisecond
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = 15 * time.Second
	}
	if cfg.Policy == "" {
		cfg.Policy = PolicyAuto
	}
	if cfg.Policy != PolicyAuto && cfg.Policy != PolicyApprove && cfg.Policy != PolicyLocked {
		return nil, fmt.Errorf("control: intent policy %q: want auto, approve or locked", cfg.Policy)
	}
	if cfg.AppCheckMin <= 0 {
		cfg.AppCheckMin = 10 * time.Second
	}
	if cfg.AppRefresh <= 0 {
		cfg.AppRefresh = time.Minute
	}
	if cfg.BlockBackoffMax <= 0 {
		cfg.BlockBackoffMax = time.Hour
	}
	if cfg.Requests != nil && cfg.Send == nil {
		return nil, errors.New("control: Requests needs Send")
	}
	if cfg.Memory != nil && cfg.Requests == nil {
		return nil, errors.New("control: Memory needs Requests")
	}
	if cfg.Fleet != nil && cfg.Budget == nil {
		return nil, errors.New("control: a Fleet needs a Budget")
	}
	if cfg.ChangeDelay <= 0 {
		cfg.ChangeDelay = 5 * time.Second
	}
	if cfg.ChangeDelayMax <= 0 {
		cfg.ChangeDelayMax = 15 * time.Second
	}
	if cfg.ChangeRetry <= 0 {
		cfg.ChangeRetry = time.Minute
	}
	if cfg.IdentifyInterval <= 0 {
		cfg.IdentifyInterval = 5 * time.Second
	}
	if cfg.ConnectionName == "" {
		cfg.ConnectionName = "dgw control"
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	s := &Server{cfg: cfg, log: cfg.Logger.With("component", "control"), services: map[string]*service{}, now: time.Now, lastLive: -1,
		results: make(chan outcome, 1), limiter: commandLimiter{sent: map[int][]time.Time{}},
		chunks: newChunkRouter(time.Now)}
	saved, err := cfg.Store.LoadServices(ctx)
	if err != nil {
		return nil, fmt.Errorf("control: load services: %w", err)
	}
	for _, r := range saved {
		sv, err := unmarshalService(r.Data, s.now())
		if err != nil {
			s.log.Error("ignoring a saved service that cannot be read", "service", r.Name, "err", err)
			continue
		}
		s.services[sv.Name] = sv
	}
	if cfg.AppIntents != nil {
		if err := s.refreshApp(ctx); err != nil {
			return nil, fmt.Errorf("control: reading the application's privileged intents: %w", err)
		}
	}
	s.intents.lastDesired = s.desired()
	return s, nil
}

// Run serves requests until ctx is done, reconnecting to RabbitMQ as
// needed. Events keep flowing while control is down; only registrations
// wait.
func (s *Server) Run(ctx context.Context) error {
	failures := 0
	for {
		healthy, err := s.serve(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if healthy {
			failures = 0
		}
		failures++
		wait := min(s.cfg.MaxBackoff, s.cfg.MinBackoff<<min(failures-1, 16))
		wait = wait/2 + rand.N(wait/2+1)
		s.log.Warn("control disconnected from RabbitMQ; retrying", "in", wait.Round(time.Millisecond), "err", err)
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return nil
		}
	}
}

// serve runs one connection. healthy reports whether it got as far as
// consuming requests.
func (s *Server) serve(ctx context.Context) (healthy bool, err error) {
	// The bot's own connection: its topology and status messages.
	var (
		botClosed chan *amqp.Error
		openCh    = func() (broker.Channel, error) { return s.cfg.Memory, nil }
	)
	if s.cfg.Memory == nil {
		botConn, err := amqp.DialConfig(s.cfg.Bot.URL, amqp.Config{
			Properties: amqp.Table{"connection_name": s.cfg.ConnectionName + " (bot)"},
		})
		if err != nil {
			return false, err
		}
		defer botConn.Close()
		openCh = amqpChannels(botConn)
		botClosed = botConn.NotifyClose(make(chan *amqp.Error, 1))
	}
	bch, err := openCh()
	if err != nil {
		return false, err
	}
	if err := broker.DeclareExchanges(bch, s.cfg.Bot.Names, broker.BotExchanges(s.cfg.Bot.Names)...); err != nil {
		return false, err
	}
	// Requests: from the bot manager, or from a control queue of our own.
	var (
		reqs   <-chan amqp.Delivery
		closed chan *amqp.Error
		ch     *amqp.Channel
	)
	if s.cfg.Requests == nil {
		conn, err := amqp.DialConfig(s.cfg.AMQPURL, amqp.Config{
			Properties: amqp.Table{"connection_name": s.cfg.ConnectionName},
		})
		if err != nil {
			return false, err
		}
		defer conn.Close()
		if ch, err = conn.Channel(); err != nil {
			return false, err
		}
		if err := broker.DeclareExchanges(ch, s.cfg.Names, broker.ControlExchange(s.cfg.Names)); err != nil {
			return false, err
		}
		q := s.cfg.Names.ControlQueue()
		// Requests are answered within seconds or not at all; an old one
		// is useless to the instance that sent it.
		if _, err := ch.QueueDeclare(q, true, false, false, false, amqp.Table{"x-message-ttl": int64(30000)}); err != nil {
			return false, err
		}
		if err := ch.QueueBind(q, broker.ControlKey, s.cfg.Names.Control(), false, nil); err != nil {
			return false, err
		}
		if err := ch.Qos(50, 0, false); err != nil {
			return false, err
		}
		if reqs, err = ch.Consume(q, "", false, true, false, false, nil); err != nil {
			return false, err
		}
		closed = conn.NotifyClose(make(chan *amqp.Error, 1))
	}
	s.topo = &topology{open: openCh, names: s.cfg.Bot.Names, queueType: s.cfg.QueueType}
	now := s.now()
	for _, sv := range s.services {
		// Heartbeats could not arrive while control was disconnected.
		for _, in := range sv.Instances {
			in.lastSeen = now
		}
		if err := s.topo.ensure(sv); err != nil {
			s.log.Error("declaring a saved service failed", "service", sv.Name, "err", err)
			if !errors.Is(err, errConflict) {
				return false, err
			}
		}
	}
	s.noteLive()
	s.log.Info("control ready", "services", len(s.services))
	tick := time.NewTicker(s.cfg.ExpiryInterval)
	defer tick.Stop()
	send := func(replyTo, corr, typ string, body []byte) error {
		pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		if s.cfg.Send != nil {
			return s.cfg.Send(pctx, replyTo, corr, typ, body)
		}
		return ch.PublishWithContext(pctx, "", replyTo, false, false, amqp.Publishing{
			ContentType: "application/json", CorrelationId: corr, Type: typ, Body: body,
		})
	}
	for {
		select {
		case <-ctx.Done():
			return true, nil
		case e := <-closed:
			if e == nil {
				return true, errors.New("connection closed")
			}
			return true, e
		case e := <-botClosed:
			if e == nil {
				return true, errors.New("bot connection closed")
			}
			return true, e
		case <-tick.C:
			s.expire(ctx)
			s.noteLive()
			if s.intents.blocked != 0 && s.now().Sub(s.appChecked) >= s.cfg.AppRefresh {
				if err := s.refreshApp(ctx); err != nil {
					s.log.Warn("reading the application's privileged intents failed", "err", err)
				}
			}
			s.evaluate(ctx)
		case o := <-s.results:
			s.finish(ctx, bch, o)
		case c := <-s.chunks.out:
			if err := send(c.to.replyTo, c.to.correlationID, "GUILD_MEMBERS_CHUNK", c.data); err != nil {
				if s.cfg.Send != nil {
					s.log.Warn("a member chunk was not sent", "err", err)
					continue
				}
				return true, err
			}
		case in := <-s.cfg.Requests:
			reply := s.handle(ctx, in.Body, in.ReplyTo, in.CorrelationID)
			if s.cfg.Observe != nil {
				s.cfg.Observe(in.Body, reply)
			}
			s.noteLive()
			if in.Done != nil {
				in.Done(reply)
			}
		case d, ok := <-reqs:
			if !ok {
				return true, errors.New("request channel closed")
			}
			reply := s.handle(ctx, d.Body, d.ReplyTo, d.CorrelationId)
			if s.cfg.Observe != nil {
				s.cfg.Observe(d.Body, reply)
			}
			s.noteLive()
			if d.ReplyTo != "" {
				if err := s.reply(ctx, ch, d, reply); err != nil {
					return true, err
				}
			}
			_ = d.Ack(false)
		}
	}
}

// noteLive reports the number of live instances when it changed.
func (s *Server) noteLive() {
	if s.cfg.Live == nil {
		return
	}
	n := 0
	for _, sv := range s.services {
		n += len(sv.Instances)
	}
	if n != s.lastLive {
		s.lastLive = n
		s.cfg.Live(n)
	}
}

func (s *Server) reply(ctx context.Context, ch *amqp.Channel, d amqp.Delivery, r Reply) error {
	body, err := json.Marshal(r)
	if err != nil {
		return err
	}
	pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return ch.PublishWithContext(pctx, "", d.ReplyTo, false, false, amqp.Publishing{
		ContentType: "application/json", CorrelationId: d.CorrelationId, Body: body,
	})
}

// handle answers one request.
func (s *Server) handle(ctx context.Context, body []byte, replyTo, correlationID string) Reply {
	r, rej := decode(body)
	if rej != nil {
		s.log.Info("request rejected", "code", rej.code, "err", rej.msg)
		return rej.reply()
	}
	var (
		reply Reply
		err   *rejection
	)
	switch r.Type {
	case TypeRegister:
		reply, err = s.register(ctx, r)
	case TypeHeartbeat:
		reply, err = s.heartbeat(r)
	case TypeUnregister:
		reply, err = s.unregister(ctx, r)
	case TypeCommand:
		reply, err = s.command(ctx, r, replyTo, correlationID)
	case TypeReshard:
		reply, err = s.reshard(ctx)
	}
	if err != nil {
		s.log.Info("request rejected", "type", r.Type, "service", r.Service, "instance", r.InstanceID, "code", err.code, "err", err.msg)
		return err.reply()
	}
	return reply
}

func (s *Server) register(ctx context.Context, r Request) (Reply, *rejection) {
	start := s.now()
	g, rej := validateRegister(r)
	if rej != nil {
		return Reply{}, rej
	}
	if rej := s.checkIntents(ctx, g.intents); rej != nil {
		return Reply{}, rej
	}
	sv, exists := s.services[g.service]
	if exists && sv.conflicts(g) {
		return Reply{}, reject(CodeQueueConfigConflict,
			"service %s exists with other queue settings (mode %s, ordering %s, %d partitions, TTL %ds, %d bytes); remove it first",
			sv.Name, sv.Mode, sv.Ordering, sv.Partitions, sv.TTLMs/1000, sv.MaxBytes)
	}
	if !exists {
		sv = newService(g)
	}
	in := sv.Instances[g.instance]
	if in == nil {
		in = &instance{Registered: s.now().UnixMilli()}
	}
	prev := sv.Instances[g.instance]
	in.Intents, in.Events, in.lastSeen = g.intents, g.events, s.now()
	sv.Instances[g.instance] = in
	sv.EmptySince = 0

	undo := func() {
		if !exists {
			return
		}
		if prev == nil {
			delete(sv.Instances, g.instance)
		}
	}
	// An existing service was declared when control connected.
	if !exists {
		if err := s.topo.ensure(sv); err != nil {
			undo()
			if errors.Is(err, errConflict) {
				return Reply{}, reject(CodeQueueConfigConflict, "%v", err)
			}
			return Reply{}, reject(CodeBadRequest, "declaring queues failed: %v", err)
		}
	}
	if sv.Mode == ModeBroadcast {
		if err := s.topo.instance(sv, g.instance); err != nil {
			undo()
			return Reply{}, reject(CodeQueueConfigConflict, "%v", err)
		}
	}
	keys, interactions, _ := sv.wanted()
	if err := s.topo.bind(sv, keys, interactions); err != nil {
		undo()
		return Reply{}, reject(CodeBadRequest, "binding failed: %v", err)
	}
	s.services[sv.Name] = sv
	in.lastSeen = s.now() // declaring may have taken a while
	sv.updateIntents()
	s.noteDesired()
	s.save(ctx, sv)
	s.log.Info("instance registered", "service", sv.Name, "instance", g.instance,
		"instances", len(sv.Instances), "intents", spec.Names(g.intents), "took", s.now().Sub(start).Round(time.Millisecond))
	return s.active(sv, g.instance), nil
}

func (s *Server) heartbeat(r Request) (Reply, *rejection) {
	sv := s.services[r.Service]
	if sv == nil || sv.Instances[r.InstanceID] == nil {
		return Reply{}, reject(CodeUnknownInstance, "register again")
	}
	sv.Instances[r.InstanceID].lastSeen = s.now()
	return s.active(sv, r.InstanceID), nil
}

func (s *Server) unregister(ctx context.Context, r Request) (Reply, *rejection) {
	removed := Reply{Status: StatusRemoved, Queues: []string{}, Partitions: []int{}, MissingIntents: []string{}, BlockedIntents: []string{}}
	sv := s.services[r.Service]
	if sv == nil {
		return removed, nil
	}
	if r.RemoveService {
		s.removeService(ctx, sv, "removed by instance "+r.InstanceID)
		return removed, nil
	}
	if sv.Instances[r.InstanceID] == nil {
		return removed, nil
	}
	s.dropInstance(ctx, sv, r.InstanceID, true)
	return removed, nil
}

// dropInstance removes an instance and updates the bindings.
func (s *Server) dropInstance(ctx context.Context, sv *service, id string, deleteQueue bool) {
	delete(sv.Instances, id)
	if sv.Mode == ModeBroadcast && deleteQueue {
		if err := s.topo.removeInstance(sv, id); err != nil {
			s.log.Error("deleting an instance queue failed", "service", sv.Name, "instance", id, "err", err)
		}
	}
	sv.updateIntents()
	if len(sv.Instances) == 0 {
		sv.EmptySince = s.now().UnixMilli()
	} else {
		keys, interactions, _ := sv.wanted()
		if err := s.topo.bind(sv, keys, interactions); err != nil {
			s.log.Error("updating bindings failed", "service", sv.Name, "err", err)
		}
	}
	s.save(ctx, sv)
	s.log.Info("instance removed", "service", sv.Name, "instance", id, "instances", len(sv.Instances))
}

func (s *Server) removeService(ctx context.Context, sv *service, why string) {
	if err := s.topo.remove(sv); err != nil {
		s.log.Error("deleting a service's queues failed", "service", sv.Name, "err", err)
		return
	}
	delete(s.services, sv.Name)
	s.noteDesired()
	if err := s.cfg.Store.DeleteService(ctx, sv.Name); err != nil {
		s.log.Error("forgetting a service failed", "service", sv.Name, "err", err)
	}
	s.log.Info("service removed", "service", sv.Name, "reason", why)
}

// expire removes silent instances, and services empty for ServiceTTL.
func (s *Server) expire(ctx context.Context) {
	now := s.now()
	for _, sv := range s.services {
		for id, in := range sv.Instances {
			if now.Sub(in.lastSeen) > s.cfg.InstanceTimeout {
				s.log.Warn("instance stopped sending heartbeats", "service", sv.Name, "instance", id)
				// A broadcast queue keeps what arrives until it expires
				// unused, in case the instance comes back.
				s.dropInstance(ctx, sv, id, false)
			}
		}
		if len(sv.Instances) == 0 && sv.EmptySince != 0 &&
			now.Sub(time.UnixMilli(sv.EmptySince)) > s.cfg.ServiceTTL {
			s.removeService(ctx, sv, "no instances for "+s.cfg.ServiceTTL.String())
		}
	}
}

func (s *Server) save(ctx context.Context, sv *service) {
	if err := s.cfg.Store.SaveService(ctx, sv.Name, sv.marshal()); err != nil {
		s.log.Error("saving a service failed", "service", sv.Name, "err", err)
	}
}

// active is the reply for a live instance: what it should consume now.
func (s *Server) active(sv *service, id string) Reply {
	r := Reply{Queues: []string{},
		HeartbeatSeconds: max(1, int(s.cfg.HeartbeatInterval/time.Second)),
		RestURL:          s.cfg.RestURL, RestSecret: s.cfg.RestSecret}
	if in := sv.Instances[id]; in != nil {
		s.statusFor(&r, in.Intents)
	}
	r.Partitions = sv.partitionsFor(id)
	if sv.Mode == ModeBroadcast {
		r.Queues = append(r.Queues, s.cfg.Bot.Names.InstanceQueue(sv.Name, id))
	}
	for _, p := range r.Partitions {
		r.Queues = append(r.Queues, s.cfg.Bot.Names.PartitionQueue(sv.Name, p))
	}
	if sv.Interactions {
		r.InteractionsQueue = s.cfg.Bot.Names.InteractionsQueue(sv.Name)
	}
	if s.cfg.ShardsReady != nil {
		ready, total := s.cfg.ShardsReady()
		r.ShardsReady = strconv.Itoa(ready) + "/" + strconv.Itoa(total)
	}
	if s.cfg.Latencies != nil {
		for _, d := range s.cfg.Latencies() {
			var ms *int64
			if d > 0 {
				n := max(d.Milliseconds(), 1)
				ms = &n
			}
			r.GatewayLatencyMs = append(r.GatewayLatencyMs, ms)
		}
	}
	return r
}

func intentNames(mask uint64) []string {
	names := spec.Names(mask)
	if unknown := mask &^ spec.Known(); unknown != 0 {
		names = append(names, strconv.FormatUint(unknown, 10))
	}
	return names
}
