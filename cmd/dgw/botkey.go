package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/oriel-beck/dgw/internal/gateway"
	"github.com/oriel-beck/dgw/internal/joinkey"
)

// runBotKey prints a joined bot's key, which instances may register with
// instead of the Discord token and join key. It needs TOKEN_KEY to open it.
func runBotKey(args []string, stdout, stderr io.Writer) int {
	tk := strings.TrimSpace(os.Getenv("TOKEN_KEY"))
	if tk == "" {
		fmt.Fprint(stderr, "dgw bot-key: TOKEN_KEY is required to open the saved key\n")
		return 2
	}
	box, err := joinkey.NewBox(tk)
	if err != nil {
		fmt.Fprintf(stderr, "dgw bot-key: %v\n", err)
		return 2
	}
	st, app, _, done, code := openBot(args, stderr)
	if done == nil {
		return code
	}
	defer done()
	raw, ok, err := st.LoadValue(context.Background(), gateway.KeyBotKey)
	if err != nil {
		fmt.Fprintf(stderr, "dgw bot-key: %v\n", err)
		return 1
	}
	if !ok {
		fmt.Fprintf(stderr, "dgw bot-key: bot %d has no key yet: register an instance with its token and the join key first\n", app)
		return 1
	}
	var rec struct {
		Key []byte `json:"key"`
	}
	if err := json.Unmarshal(raw, &rec); err != nil {
		fmt.Fprintf(stderr, "dgw bot-key: %v\n", err)
		return 1
	}
	key, err := box.Open(gateway.BotKeyLabel(app), rec.Key)
	if err != nil {
		fmt.Fprintf(stderr, "dgw bot-key: the saved key does not open with this TOKEN_KEY: %v\n", err)
		return 1
	}
	fmt.Fprintf(stdout, "Bot %d's key. Instances can register with it (bot.key, DGW_BOT_KEY in the\n"+
		"examples) instead of the Discord token and join key; keep it secret:\n\n  %s\n", app, key)
	return 0
}
