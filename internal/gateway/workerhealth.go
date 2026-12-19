package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// readiness is the worker's GET /readyz: every shard it runs connected
// and every bot's publisher connected. A worker with no shards is ready
// (it waits for control to assign some).
func (w *worker) readiness() Readiness {
	w.mu.Lock()
	defer w.mu.Unlock()
	r := Readiness{Broker: true, Token: true}
	ready, total := 0, 0
	for _, ws := range w.shards {
		if ws.planned || ws.lost || ws.ended || ws.sh == nil {
			continue
		}
		total++
		if ws.sh.Connected() {
			ready++
		}
	}
	for _, b := range w.bots {
		if b.pub != nil && !b.pub.Connected() {
			r.Broker = false
		}
	}
	r.ShardsReady = fmt.Sprintf("%d/%d", ready, total)
	r.Ready = r.Broker && ready == total
	return r
}

// serveHealth serves /healthz, /readyz and /metrics on cfg.Listen until
// ctx ends (as dgw all does on REST_LISTEN, without the REST proxy).
func (w *worker) serveHealth(ctx context.Context) error {
	ln, err := net.Listen("tcp", w.cfg.Listen)
	if err != nil {
		return fmt.Errorf("gateway worker: health endpoint: %w", err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(rw http.ResponseWriter, r *http.Request) {
		rw.Header().Set("Content-Type", "text/plain")
		_, _ = rw.Write([]byte("ok\n"))
	})
	mux.HandleFunc("GET /readyz", func(rw http.ResponseWriter, r *http.Request) {
		rd := w.readiness()
		rw.Header().Set("Content-Type", "application/json")
		if !rd.Ready {
			rw.WriteHeader(http.StatusServiceUnavailable)
		}
		_ = json.NewEncoder(rw).Encode(rd)
	})
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}), eventsPublished, eventLatency)
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(sctx)
	}()
	w.log.Info("serving health and metrics", "listen", ln.Addr().String())
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			w.log.Error("health endpoint stopped", "err", err)
		}
	}()
	return nil
}
