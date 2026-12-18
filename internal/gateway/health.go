package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"sync/atomic"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/oriel-beck/dgw/internal/broker"
	"github.com/oriel-beck/dgw/internal/cache"
	"github.com/oriel-beck/dgw/internal/rest"
	"github.com/oriel-beck/dgw/internal/shard"
)

// status is what health checks and metrics read. The parts are set as Run
// creates them; until then dgw is not ready.
type status struct {
	proxy  *rest.Proxy
	state  atomic.Pointer[cache.Cache] // set once the bot is known
	pub    atomic.Pointer[broker.Publisher]
	shards atomic.Pointer[[]*shard.Shard]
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
}

func (s *status) readiness() Readiness {
	r := Readiness{Token: s.proxy.Healthy(), ShardsReady: "0/0"}
	if p := s.pub.Load(); p != nil {
		r.Broker = p.Connected()
	}
	ready, total := 0, 0
	if sh := s.shards.Load(); sh != nil {
		total = len(*sh)
		for _, x := range *sh {
			if x != nil && x.Connected() {
				ready++
			}
		}
	}
	r.ShardsReady = fmt.Sprintf("%d/%d", ready, total)
	r.Ready = r.Token && r.Broker && total > 0 && ready == total
	return r
}

// healthHandler serves, without the REST secret:
//
//	GET /healthz   200 while the process runs
//	GET /readyz    200 when every shard is connected, RabbitMQ is
//	               connected and Discord accepts the token; 503 otherwise
//	GET /metrics   Prometheus metrics
func healthHandler(s *status) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		rd := s.readiness()
		w.Header().Set("Content-Type", "application/json")
		if !rd.Ready {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		_ = json.NewEncoder(w).Encode(rd)
	})
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		&collector{s: s}, eventsPublished)
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	return mux
}

// eventsPublished counts events handed to RabbitMQ, by type.
var eventsPublished = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "dgw_events_published_total", Help: "Events handed to RabbitMQ, by type (confirmed or not).",
}, []string{"type"})

// countingPublisher counts what the shards publish.
type countingPublisher struct{ *broker.Publisher }

func (c countingPublisher) Publish(ctx context.Context, m broker.Message) error {
	eventsPublished.WithLabelValues(m.Publishing.Type).Inc()
	return c.Publisher.Publish(ctx, m)
}

var (
	descShardConnected = prometheus.NewDesc("dgw_shard_connected", "1 if the shard's session is connected.", []string{"shard"}, nil)
	descShardConfirmed = prometheus.NewDesc("dgw_shard_confirmed_seq", "The shard's confirmed sequence.", []string{"shard"}, nil)
	descBroker         = prometheus.NewDesc("dgw_broker_connected", "1 if the publisher is connected to RabbitMQ.", nil, nil)
	descPending        = prometheus.NewDesc("dgw_broker_pending_bytes", "Bytes of events waiting for RabbitMQ confirms.", nil, nil)
	descToken          = prometheus.NewDesc("dgw_token_valid", "0 once Discord rejected the bot token.", nil, nil)
	descGuilds         = prometheus.NewDesc("dgw_cache_guilds", "Guilds in the guild cache.", nil, nil)
	descREST           = prometheus.NewDesc("dgw_rest_requests_total", "REST proxy requests by service (X-Dgw-Service) and result.", []string{"service", "result"}, nil)
)

// collector reads the gauges when scraped.
type collector struct{ s *status }

func (c *collector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{descShardConnected, descShardConfirmed, descBroker, descPending, descToken, descGuilds, descREST} {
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
	s := c.s
	if sh := s.shards.Load(); sh != nil {
		for i, x := range *sh {
			if x == nil {
				continue
			}
			id := strconv.Itoa(i)
			ch <- prometheus.MustNewConstMetric(descShardConnected, prometheus.GaugeValue, boolValue(x.Connected()), id)
			ch <- prometheus.MustNewConstMetric(descShardConfirmed, prometheus.GaugeValue, float64(x.Confirmed()), id)
		}
	}
	if p := s.pub.Load(); p != nil {
		ch <- prometheus.MustNewConstMetric(descBroker, prometheus.GaugeValue, boolValue(p.Connected()))
		ch <- prometheus.MustNewConstMetric(descPending, prometheus.GaugeValue, float64(p.PendingBytes()))
	}
	ch <- prometheus.MustNewConstMetric(descToken, prometheus.GaugeValue, boolValue(s.proxy.Healthy()))
	if c := s.cache(); c != nil && c.Enabled() {
		if ids, err := c.GuildIDs(context.Background(), nil); err == nil {
			ch <- prometheus.MustNewConstMetric(descGuilds, prometheus.GaugeValue, float64(len(ids)))
		}
	}
	for svc, st := range s.proxy.Stats() {
		for result, n := range map[string]int{"answered": st.Requests, "local_429": st.Local429, "retried_429": st.Retried429,
			"upstream_error": st.Errors, "rejected": st.Rejected, "dropped": st.Dropped} {
			ch <- prometheus.MustNewConstMetric(descREST, prometheus.CounterValue, float64(n), svc, result)
		}
	}
}
