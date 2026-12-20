// A minimal disgo bot attached to dgw: "!ping" gets "pong" back.
//
// Run with:
//
//	AMQP_URL=amqp://dgw-bootstrap:<password>@localhost:5672/dgw-bootstrap \
//	DGW_BOT_KEY=<bot key> go run .
//
// Or pass DISCORD_TOKEN and JOIN_KEY on every run. The client uses the
// bot key from the register reply for later requests.
package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/disgoorg/disgo"
	"github.com/disgoorg/disgo/bot"
	"github.com/disgoorg/disgo/discord"
	"github.com/disgoorg/disgo/events"
	"github.com/disgoorg/disgo/gateway"
	"github.com/disgoorg/disgo/rest"

	dgw "github.com/oriel-beck/dgw/core/go"
	dgwdisgo "github.com/oriel-beck/dgw/wrappers/disgo"
)

func envOr(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}

func required(name string) string {
	v := os.Getenv(name)
	if v == "" {
		log.Fatalf("%s is required", name)
	}
	return v
}

func main() {
	intents := gateway.IntentGuilds | gateway.IntentGuildMessages | gateway.IntentMessageContent
	httpClient := &http.Client{}

	client, err := disgo.New("",
		bot.WithRestClientConfigOpts(rest.WithHTTPClient(httpClient)),
		bot.WithEventListenerFunc(func(e *events.MessageCreate) {
			if e.Message.Author.Bot || e.Message.Content != "!ping" {
				return
			}
			if _, err := e.Client().Rest().CreateMessage(e.ChannelID, discord.NewMessageCreateBuilder().SetContent("pong").Build()); err != nil {
				log.Printf("send pong: %v", err)
			}
		}),
	)
	if err != nil {
		log.Fatal(err)
	}

	opts := dgwdisgo.Options{
		Options: dgw.Options{
			AMQPURL:   required("AMQP_URL"),
			Namespace: envOr("NAMESPACE", "dgw"),
			Service:   envOr("SERVICE", "disgo-example"),
			Intents:   dgwdisgo.IntentNames(intents),
			Events:    []string{"MESSAGE_CREATE"},
		},
	}
	if key := os.Getenv("DGW_BOT_KEY"); key != "" {
		opts.BotKey = key
	} else {
		opts.Token = required("DISCORD_TOKEN")
		opts.JoinKey = required("JOIN_KEY")
	}

	ctx := context.Background()
	attached, err := dgwdisgo.Attach(ctx, client, opts)
	if err != nil {
		log.Fatal(err)
	}
	if attached.Bot.RestURL() != "" && attached.Bot.RestSecret() != "" {
		rt, err := dgwdisgo.RewriteTransport(attached.Bot.RestURL(), attached.Bot.RestSecret(), nil)
		if err != nil {
			log.Fatal(err)
		}
		httpClient.Transport = rt
	}
	log.Printf("ready; say \"!ping\"")

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig

	closeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := attached.Close(closeCtx); err != nil {
		log.Printf("close: %v", err)
	}
}
