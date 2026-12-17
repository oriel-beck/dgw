package main

import (
	"bytes"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestHealthCommand(t *testing.T) {
	ready := true
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/readyz" {
			http.NotFound(w, r)
			return
		}
		if !ready {
			w.WriteHeader(503)
		}
		_, _ = w.Write([]byte(`{"ready":true}`))
	}))
	defer srv.Close()
	_, port, _ := net.SplitHostPort(srv.Listener.Addr().String())
	// An unspecified listen address is checked on loopback.
	t.Setenv("REST_LISTEN", "0.0.0.0:"+port)
	var out, errb bytes.Buffer
	if code := run([]string{"health"}, &out, &errb); code != 0 || out.String() != `{"ready":true}` {
		t.Fatalf("ready: %d %q %q", code, out.String(), errb.String())
	}
	ready = false
	if code := run([]string{"health"}, &out, &errb); code != 1 {
		t.Fatalf("unready: %d", code)
	}
	srv.Close()
	if code := run([]string{"health"}, &out, &errb); code != 1 {
		t.Fatalf("down: %d", code)
	}
}
