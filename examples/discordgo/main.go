// A minimal discordgo bot attached to dgw: "!ping" gets "pong" back.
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
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/bwmarrin/discordgo"

	dgw "github.com/oriel-beck/dgw/core/go"
	dgwdiscordgo "github.com/oriel-beck/dgw/wrappers/discordgo"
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
	s, err := discordgo.New("")
	if err != nil {
		log.Fatal(err)
	}
	s.Identify.Intents = discordgo.IntentsGuilds | discordgo.IntentsGuildMessages | discordgo.IntentsMessageContent

	opts := dgwdiscordgo.Options{
		Options: dgw.Options{
			AMQPURL:   required("AMQP_URL"),
			Namespace: envOr("NAMESPACE", "dgw"),
			Service:   envOr("SERVICE", "discordgo-example"),
			Events:    []string{"MESSAGE_CREATE"},
		},
		OnEvent: func(s *discordgo.Session, name string, data json.RawMessage) {
			if name != "MESSAGE_CREATE" {
				return
			}
			var m discordgo.MessageCreate
			if err := json.Unmarshal(data, &m); err != nil {
				log.Printf("unmarshal MESSAGE_CREATE: %v", err)
				return
			}
			if m.Author == nil || m.Author.Bot || m.Content != "!ping" {
				return
			}
			if _, err := s.ChannelMessageSend(m.ChannelID, "pong"); err != nil {
				log.Printf("send pong: %v", err)
			}
		},
	}
	if key := os.Getenv("DGW_BOT_KEY"); key != "" {
		opts.BotKey = key
	} else {
		opts.Token = required("DISCORD_TOKEN")
		opts.JoinKey = required("JOIN_KEY")
	}

	ctx := context.Background()
	attached, err := dgwdiscordgo.Attach(ctx, s, opts)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("ready (guilds=%d); say \"!ping\"", len(s.State.Guilds))

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig

	closeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := attached.Close(closeCtx); err != nil {
		log.Printf("close: %v", err)
	}
}
