// Command fakeclick sends a signed Slack button click to Auspex, the way
// Slack's interactivity Request URL would, for testing without Slack:
//
//	go run ./cmd/fakeclick -watch 9 -decision rollback -user U123
//	go run ./cmd/fakeclick -watch 9 -decision rollback -repeat 2   # double click
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"time"

	"auspex/internal/notify"
	"auspex/internal/slackbot"
)

func main() {
	target := flag.String("url", "http://localhost:8081/webhooks/slack", "Auspex Slack endpoint")
	secret := flag.String("secret", os.Getenv("SLACK_SIGNING_SECRET"), "signing secret (default $SLACK_SIGNING_SECRET)")
	watchID := flag.Int64("watch", 0, "watch ID (required)")
	decision := flag.String("decision", "rollback", "rollback, flag_off or resume")
	user := flag.String("user", "U_LOCAL", "Slack user ID of the clicker")
	repeat := flag.Int("repeat", 1, "click this many times (each a separate click)")
	flag.Parse()

	if *secret == "" || *watchID == 0 {
		fail("need -watch and a signing secret (SLACK_SIGNING_SECRET or -secret)")
	}
	actionID := ""
	for id, d := range notify.Decisions {
		if d == *decision {
			actionID = id
		}
	}
	if actionID == "" {
		fail("unknown decision " + *decision)
	}

	for i := 0; i < *repeat; i++ {
		now := time.Now()
		payload, _ := json.Marshal(map[string]any{
			"type": "block_actions",
			"user": map[string]any{"id": *user, "name": "local"},
			"actions": []any{map[string]any{
				"type": "button", "action_id": actionID, "block_id": notify.ActionsBlockID,
				"value":     strconv.FormatInt(*watchID, 10),
				"action_ts": fmt.Sprintf("%d.%06d", now.Unix(), now.Nanosecond()/1000),
			}},
		})
		body := []byte("payload=" + url.QueryEscape(string(payload)))
		ts := strconv.FormatInt(now.Unix(), 10)
		req, _ := http.NewRequest(http.MethodPost, *target, bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("X-Slack-Request-Timestamp", ts)
		req.Header.Set("X-Slack-Signature", fmt.Sprintf("v0=%x", slackbot.Sign(*secret, ts, body)))
		start := time.Now()
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			fail(err.Error())
		}
		out, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		fmt.Printf("%d %s (%s)\n", resp.StatusCode, bytes.TrimSpace(out), time.Since(start).Round(time.Millisecond))
	}
}

func fail(msg string) {
	fmt.Fprintln(os.Stderr, "fakeclick:", msg)
	os.Exit(1)
}
