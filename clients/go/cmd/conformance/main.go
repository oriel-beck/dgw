// Command conformance adapts the Go dgw client core for cmd/dgw-conformance.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	dgw "github.com/oriel-beck/dgw/clients/go"
)

func main() {
	scenario := envOr("DGW_SCENARIO", "listen")
	label := envOr("LABEL", "conf")
	partitions, _ := strconv.Atoi(envOr("PARTITIONS", "1"))
	var intents []string
	for _, s := range strings.Split(os.Getenv("INTENTS"), ",") {
		if s != "" {
			intents = append(intents, s)
		}
	}
	opts := dgw.Options{
		AMQPURL:        os.Getenv("AMQP_URL"),
		Namespace:      envOr("NAMESPACE", "dgw"),
		Service:        envOr("SERVICE", "conf"),
		Intents:        intents,
		Partitions:     partitions,
		Token:          os.Getenv("BOT_TOKEN"),
		JoinKey:        os.Getenv("JOIN_KEY"),
		BotKey:         os.Getenv("BOT_KEY"),
		ConnectTimeout: 20 * time.Second,
	}

	ctx := context.Background()
	if scenario == "join-expect-error" {
		c, err := dgw.Connect(ctx, opts)
		if err == nil {
			_ = c.Close(ctx)
			fmt.Fprintln(os.Stderr, "expected rejection, but connected")
			os.Exit(1)
		}
		var de *dgw.Error
		if errors.As(err, &de) {
			fmt.Printf("rejected %s\n", de.Code)
			return
		}
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	c, err := dgw.Connect(ctx, opts)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	switch scenario {
	case "commands":
		if err := c.SetPresence(ctx, map[string]any{
			"status": "online", "activities": []any{}, "since": nil, "afk": false,
		}); err != nil {
			fmt.Fprintln(os.Stderr, err)
			_ = c.Close(ctx)
			os.Exit(1)
		}
		_ = c.Close(ctx)
		return

	case "rest-ratelimit":
		var wg sync.WaitGroup
		errCh := make(chan error, 8)
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func(n int) {
				defer wg.Done()
				resp, err := c.REST(ctx, http.MethodPost, "/channels/12345/messages", map[string]any{
					"content": fmt.Sprintf("burst-%d", n),
				})
				if err != nil {
					errCh <- err
					return
				}
				resp.Body.Close()
				if resp.StatusCode/100 != 2 {
					errCh <- fmt.Errorf("HTTP %d", resp.StatusCode)
				}
			}(i)
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			fmt.Fprintln(os.Stderr, err)
			_ = c.Close(ctx)
			os.Exit(1)
		}
		_ = c.Close(ctx)
		return
	}

	sinkURL := os.Getenv("SINK_URL")
	httpClient := &http.Client{Timeout: 10 * time.Second}
	c.On("*", func(ctx context.Context, data json.RawMessage, meta dgw.EventMeta) error {
		payload, _ := json.Marshal(map[string]any{
			"instance":  label,
			"service":   opts.Service,
			"name":      meta.Name,
			"messageId": meta.MessageID,
			"shard":     meta.Shard,
			"pos":       meta.Position,
			"data":      data,
		})
		resp, err := httpClient.Post(sinkURL, "application/json", bytes.NewReader(payload))
		if err != nil {
			return err
		}
		resp.Body.Close()
		return nil
	})
	c.OnError(func(err error) { fmt.Fprintf(os.Stderr, "%s: %v\n", label, err) })

	qs, _ := json.Marshal(c.Queues())
	fmt.Printf("ready %s %s\n", qs, c.Status())
	if os.Getenv("PRINT_BOT_KEY") != "" {
		fmt.Printf("botkey %s\n", c.BotKey())
	}

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
	<-sig
	_ = c.Close(context.Background())
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
