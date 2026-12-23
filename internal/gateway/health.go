package gateway

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/oriel-beck/dgw/internal/broker"
	"github.com/oriel-beck/dgw/internal/cache"
	"github.com/oriel-beck/dgw/internal/rest"
	"github.com/oriel-beck/dgw/internal/shard"
)

// status is what health checks and metrics read. The parts are set as Run
// creates them; until then dgw is not ready.
type status struct {
	mu    sync.Mutex
	app   string // the application ID, once known
	proxy *rest.Proxy
	state atomic.Pointer[cache.Cache] // set once the bot is known
	pub   atomic.Pointer[eventBus]
	fleet atomic.Pointer[fleet]
}

func (s *status) setApp(id string) {
	s.mu.Lock()
	s.app = id
	s.mu.Unlock()
}

func (s *status) appID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.app
}

// cache returns the bot's cache, or nil before it is known.
func (s *status) cache() cache.Cache {
	if c := s.state.Load(); c != nil {
		return *c
	}
	return nil
}

// Readiness is the body of GET /readyz.
type Readiness struct {
	Ready       bool   `json:"ready"`
	ShardsReady string `json:"shardsReady"`
	Broker      bool   `json:"broker"`
	Token       bool   `json:"token"`
	// Standby is set by a standby control process, which runs no bots.
	Standby bool `json:"standby,omitempty"`
	// Bots holds each bot's own readiness, by application ID, in the
	// combined answer of GET /readyz.
	Bots map[string]Readiness `json:"bots,omitempty"`
}

func (s *status) readiness() Readiness {
	r := Readiness{Token: s.proxy.Healthy(), ShardsReady: "0/0"}
	if p := s.pub.Load(); p != nil {
		r.Broker = (*p).Connected()
	}
	ready, total := 0, 0
	if f := s.fleet.Load(); f != nil {
		ready, total = f.ready()
	}
	r.ShardsReady = fmt.Sprintf("%d/%d", ready, total)
	r.Ready = r.Token && r.Broker && total > 0 && ready == total
	return r
}

// eventsPublished counts events handed to RabbitMQ (or, with
// TRANSPORT=gateway, to the queues in memory), by type.
var eventsPublished = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "dgw_events_published_total", Help: "Events handed to RabbitMQ, by type (confirmed or not).",
}, []string{"app", "type"})

// eventLatency measures how long dgw holds an event: from reading it off
// the WebSocket to handing it to the publisher (queued) and to RabbitMQ's
// confirm (confirmed). With TRANSPORT=gateway an event is confirmed once
// the instances have handled it.
var eventLatency = prometheus.NewHistogramVec(prometheus.HistogramOpts{
	Name:    "dgw_event_latency_seconds",
	Help:    "Time from reading an event off the Gateway to handing it to the publisher (stage queued) and to RabbitMQ's confirm (stage confirmed).",
	Buckets: []float64{.0005, .001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10},
}, []string{"app", "stage"})

// countingPublisher counts and times what the shards publish.
type countingPublisher struct {
	shard.Publisher
	app string
}

func (c countingPublisher) Publish(ctx context.Context, m broker.Message) error {
	eventsPublished.WithLabelValues(c.app, m.Publishing.Type).Inc()
	if at := m.Publishing.Timestamp; !at.IsZero() {
		eventLatency.WithLabelValues(c.app, "queued").Observe(time.Since(at).Seconds())
		confirmed := eventLatency.WithLabelValues(c.app, "confirmed")
		done := m.Confirmed
		m.Confirmed = func() {
			confirmed.Observe(time.Since(at).Seconds())
			if done != nil {
				done()
			}
		}
	}
	return c.Publisher.Publish(ctx, m)
}

var (
	descShardConnected = prometheus.NewDesc("dgw_shard_connected", "1 if the shard's session is connected.", []string{"app", "shard"}, nil)
	descShardConfirmed = prometheus.NewDesc("dgw_shard_confirmed_seq", "The shard's confirmed sequence.", []string{"app", "shard"}, nil)
	descBroker         = prometheus.NewDesc("dgw_broker_connected", "1 if the publisher is connected to RabbitMQ.", []string{"app"}, nil)
	descPending        = prometheus.NewDesc("dgw_broker_pending_bytes", "Bytes of events waiting for RabbitMQ confirms.", []string{"app"}, nil)
	descToken          = prometheus.NewDesc("dgw_token_valid", "0 once Discord rejected the bot token.", []string{"app"}, nil)
	descGuilds         = prometheus.NewDesc("dgw_cache_guilds", "Guilds in the guild cache.", []string{"app"}, nil)
	descREST           = prometheus.NewDesc("dgw_rest_requests_total", "REST proxy requests by service (X-Dgw-Service) and result.", []string{"app", "service", "result"}, nil)
)

// With TRANSPORT=gateway only.
var (
	descMemory      = prometheus.NewDesc("dgw_memory_held_bytes", "Event bodies held in memory for every bot (MEMORY_MAX_MB bounds it).", nil, nil)
	descConnections = prometheus.NewDesc("dgw_instance_connections", "Instances connected to GET /dgw/v1/gateway.", nil, nil)
	descWaiting     = prometheus.NewDesc("dgw_memory_waiting_events", "Events in the bot's queues, not delivered yet.", []string{"app"}, nil)
	descUnacked     = prometheus.NewDesc("dgw_memory_unacked_events", "Events delivered and not acknowledged yet.", []string{"app"}, nil)
	descDropped     = prometheus.NewDesc("dgw_memory_dropped_events_total", "Events lost to a size limit (queue or MEMORY_MAX_MB).", []string{"app"}, nil)
)

// collector reads every bot's gauges when scraped. front is nil in tests.
type collector struct {
	bots  func() []*botHTTP
	front *front
}

func (c *collector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{descShardConnected, descShardConfirmed, descBroker, descPending, descToken, descGuilds, descREST,
		descMemory, descConnections, descWaiting, descUnacked, descDropped} {
		ch <- d
	}
}

func boolValue(b bool) float64 {
	if b {
		return 1
	}
	return 0
}

func (c *collector) Collect(ch chan<- prometheus.Metric) {
	if c.front != nil {
		if m, l := c.front.memory.Load(), c.front.link.Load(); m != nil && l != nil {
			ch <- prometheus.MustNewConstMetric(descMemory, prometheus.GaugeValue, float64(m.Bytes()))
			ch <- prometheus.MustNewConstMetric(descConnections, prometheus.GaugeValue, float64(l.Connections()))
		}
	}
	for _, b := range c.bots() {
		c.collect(ch, b.status)
	}
}

func (c *collector) collect(ch chan<- prometheus.Metric, s *status) {
	app := s.appID()
	if app == "" {
		app = "unknown" // before Discord accepted the token
	}
	if f := s.fleet.Load(); f != nil {
		for _, x := range f.list() {
			id := strconv.Itoa(x.ID())
			ch <- prometheus.MustNewConstMetric(descShardConnected, prometheus.GaugeValue, boolValue(x.Connected()), app, id)
			ch <- prometheus.MustNewConstMetric(descShardConfirmed, prometheus.GaugeValue, float64(x.Confirmed()), app, id)
		}
	}
	if p := s.pub.Load(); p != nil {
		ch <- prometheus.MustNewConstMetric(descBroker, prometheus.GaugeValue, boolValue((*p).Connected()), app)
		ch <- prometheus.MustNewConstMetric(descPending, prometheus.GaugeValue, float64((*p).PendingBytes()), app)
		if m, ok := (*p).(memBus); ok {
			st := m.Stats()
			ch <- prometheus.MustNewConstMetric(descWaiting, prometheus.GaugeValue, float64(st.Ready), app)
			ch <- prometheus.MustNewConstMetric(descUnacked, prometheus.GaugeValue, float64(st.Unacked), app)
			ch <- prometheus.MustNewConstMetric(descDropped, prometheus.CounterValue, float64(st.Dropped), app)
		}
	}
	ch <- prometheus.MustNewConstMetric(descToken, prometheus.GaugeValue, boolValue(s.proxy.Healthy()), app)
	if c := s.cache(); c != nil && c.Enabled() {
		if ids, err := c.GuildIDs(context.Background(), nil); err == nil {
			ch <- prometheus.MustNewConstMetric(descGuilds, prometheus.GaugeValue, float64(len(ids)), app)
		}
	}
	for svc, st := range s.proxy.Stats() {
		for result, n := range map[string]int{"answered": st.Requests, "local_429": st.Local429, "retried_429": st.Retried429,
			"upstream_error": st.Errors, "rejected": st.Rejected, "dropped": st.Dropped} {
			ch <- prometheus.MustNewConstMetric(descREST, prometheus.CounterValue, float64(n), app, svc, result)
		}
	}
}
