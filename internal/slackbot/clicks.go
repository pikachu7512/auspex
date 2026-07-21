package slackbot

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/slack-go/slack"
	"github.com/slack-go/slack/socketmode"

	"auspex/internal/notify"
	"auspex/internal/watch"
)

// Clicks turns Slack button clicks into decisions. Every replica runs one;
// Slack delivers each click to one of them, and Postgres makes sure a watch
// is decided once.
type Clicks struct {
	DB *pgxpool.Pool
	// Approvers are the Slack user IDs allowed to decide (design: "only
	// members of an approvers group"). Checked here, server-side, for every
	// click. Empty: nobody can.
	Approvers map[string]bool
	Log       *slog.Logger
	HTTP      *http.Client // for response_url; default http.DefaultClient
}

// Handle processes one interaction payload. It returns once the decision is
// recorded (or refused) and the message has been updated.
func (c *Clicks) Handle(ctx context.Context, cb slack.InteractionCallback) {
	if cb.Type != slack.InteractionTypeBlockActions {
		return
	}
	for _, a := range cb.ActionCallback.BlockActions {
		choice, ok := notify.Decisions[a.ActionID]
		if !ok {
			continue
		}
		id, err := strconv.ParseInt(a.Value, 10, 64)
		if err != nil {
			c.Log.Warn("slack click: bad watch id", "value", a.Value)
			continue
		}
		d := watch.Decision{WatchID: id, Choice: choice, User: cb.User.ID, UserName: cb.User.Name, Key: a.ActionTs}
		if !c.Approvers[cb.User.ID] {
			why := "Only Auspex approvers can decide on a paused canary."
			c.Log.Warn("slack click refused: not an approver", "watch", id, "decision", choice, "user", cb.User.ID)
			if err := watch.RecordRefusedClick(ctx, c.DB, d, why); err != nil {
				c.Log.Error("audit refused click", "err", err)
			}
			c.respond(ctx, cb.ResponseURL, ephemeral(why))
			continue
		}
		res, err := watch.Decide(ctx, c.DB, d)
		if err != nil {
			c.Log.Error("slack click: decide failed", "watch", id, "err", err)
			c.respond(ctx, cb.ResponseURL, ephemeral("Auspex could not record that, please try again: "+err.Error()))
			continue
		}
		c.Log.Info("slack click", "watch", id, "decision", choice, "user", cb.User.ID, "accepted", res.Accepted)
		if res.Accepted {
			c.respond(ctx, cb.ResponseURL, replaceButtons(cb.Message, res.Message))
		} else {
			c.respond(ctx, cb.ResponseURL, ephemeral(res.Message))
		}
	}
}

// replaceButtons is the original message with its buttons swapped for a
// line saying who chose what, so nobody clicks again.
func replaceButtons(m slack.Message, line string) map[string]any {
	var blocks []slack.Block
	for _, b := range m.Blocks.BlockSet {
		if a, ok := b.(*slack.ActionBlock); ok && a.BlockID == notify.ActionsBlockID {
			continue
		}
		blocks = append(blocks, b)
	}
	blocks = append(blocks, slack.NewSectionBlock(slack.NewTextBlockObject(slack.MarkdownType, line, false, false), nil, nil))
	return map[string]any{"replace_original": true, "text": m.Text, "blocks": blocks}
}

func ephemeral(text string) map[string]any {
	return map[string]any{"response_type": "ephemeral", "replace_original": false, "text": text}
}

func (c *Clicks) respond(ctx context.Context, responseURL string, body map[string]any) {
	if responseURL == "" {
		return
	}
	b, _ := json.Marshal(body)
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, responseURL, bytes.NewReader(b))
	if err != nil {
		c.Log.Warn("slack response_url", "err", err)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	hc := c.HTTP
	if hc == nil {
		hc = http.DefaultClient
	}
	resp, err := hc.Do(req)
	if err != nil {
		c.Log.Warn("slack response_url", "err", err)
		return
	}
	resp.Body.Close()
}

// RunSocketMode receives clicks over a Socket Mode websocket (no public URL
// needed) until ctx ends. Each replica opens its own connection; Slack sends
// each click to one of them.
func (c *Clicks) RunSocketMode(ctx context.Context, botToken, appToken string) error {
	api := slack.New(botToken, slack.OptionAppLevelToken(appToken))
	sm := socketmode.New(api)
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case evt, ok := <-sm.Events:
				if !ok {
					return
				}
				switch evt.Type {
				case socketmode.EventTypeConnected:
					c.Log.Info("slack socket mode connected")
				case socketmode.EventTypeConnectionError:
					c.Log.Warn("slack socket mode connection error", "err", evt.Data)
				case socketmode.EventTypeInteractive:
					cb, ok := evt.Data.(slack.InteractionCallback)
					if !ok || evt.Request == nil {
						continue
					}
					// Ack first: Slack wants it within 3 s, and the
					// decision is answered through response_url anyway.
					if err := sm.Ack(*evt.Request); err != nil {
						c.Log.Warn("slack ack", "err", err)
					}
					c.Handle(ctx, cb)
				}
			}
		}
	}()
	return sm.RunContext(ctx)
}

// HTTP handles POST /webhooks/slack (Slack's interactivity Request URL),
// for installations that can be reached from the internet.
type HTTP struct {
	Clicks        *Clicks
	SigningSecret string
	Now           func() time.Time // tests
}

func (h *HTTP) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		http.Error(w, "body too large", http.StatusRequestEntityTooLarge)
		return
	}
	now := time.Now
	if h.Now != nil {
		now = h.Now
	}
	if err := Verify(h.SigningSecret, r.Header, body, now()); err != nil {
		h.Clicks.Log.Warn("slack request rejected", "err", err, "remote", r.RemoteAddr)
		http.Error(w, "bad signature", http.StatusUnauthorized)
		return
	}
	form, err := url.ParseQuery(string(body))
	if err != nil {
		http.Error(w, "bad form", http.StatusBadRequest)
		return
	}
	var cb slack.InteractionCallback
	if err := json.Unmarshal([]byte(form.Get("payload")), &cb); err != nil {
		http.Error(w, "bad payload", http.StatusBadRequest)
		return
	}
	// Recording the decision takes milliseconds, well inside Slack's 3 s.
	h.Clicks.Handle(r.Context(), cb)
	w.WriteHeader(http.StatusOK)
}

// MaxSkew is how old a signed Slack request may be (replay protection).
const MaxSkew = 5 * time.Minute

// Verify checks Slack's request signature: X-Slack-Signature =
// "v0=" + hex(HMAC-SHA256(secret, "v0:" + timestamp + ":" + body)), with
// X-Slack-Request-Timestamp within MaxSkew of now.
func Verify(secret string, header http.Header, body []byte, now time.Time) error {
	if secret == "" {
		return fmt.Errorf("no signing secret configured")
	}
	tsText := header.Get("X-Slack-Request-Timestamp")
	ts, err := strconv.ParseInt(tsText, 10, 64)
	if err != nil {
		return fmt.Errorf("missing or bad timestamp")
	}
	if d := now.Sub(time.Unix(ts, 0)); d > MaxSkew || d < -MaxSkew {
		return fmt.Errorf("timestamp %s off by %s: possible replay", tsText, d.Round(time.Second))
	}
	got, ok := strings.CutPrefix(header.Get("X-Slack-Signature"), "v0=")
	if !ok {
		return fmt.Errorf("missing signature")
	}
	gotMAC, err := hex.DecodeString(got)
	if err != nil {
		return fmt.Errorf("bad signature encoding")
	}
	if !hmac.Equal(gotMAC, Sign(secret, tsText, body)) {
		return fmt.Errorf("signature mismatch")
	}
	return nil
}

// Sign computes Slack's v0 signature.
func Sign(secret, timestamp string, body []byte) []byte {
	m := hmac.New(sha256.New, []byte(secret))
	fmt.Fprintf(m, "v0:%s:", timestamp)
	m.Write(body)
	return m.Sum(nil)
}
