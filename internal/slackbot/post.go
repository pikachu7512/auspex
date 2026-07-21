// Package slackbot is Auspex's Slack app: it posts verdict messages (for the
// action executor) and receives button clicks, over Socket Mode or signed
// HTTP requests, and records them as decisions (watch.Decide).
package slackbot

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/slack-go/slack"

	"auspex/internal/executor"
)

// metadataType marks messages Auspex posted; the payload carries the
// outbox idempotency key.
const metadataType = "auspex_action"

// Client posts to one channel with the bot token.
type Client struct {
	API     *slack.Client
	Channel string // channel ID
}

// NewClient returns a poster for channel. opts are for tests (OptionAPIURL).
func NewClient(botToken, channel string, opts ...slack.Option) *Client {
	return &Client{API: slack.New(botToken, opts...), Channel: channel}
}

// Post sends m, tagged with f.Key in the message metadata. Slack has no
// idempotency key, so the target-side duplicate check is a search: if a
// message carrying f.Key is already among the channel's (or thread's)
// latest messages, it is returned instead (applied = false). That covers a
// resend after "posted, crashed before marking sent". Slack can't check
// fencing tokens; the executor's Postgres check stops stale owners.
func (c *Client) Post(ctx context.Context, m executor.SlackMessage, f executor.Fence) (executor.SlackRef, bool, error) {
	channel := m.Channel
	if channel == "" {
		channel = c.Channel
	}
	if ts, err := c.find(ctx, channel, m.ThreadTS, f.Key); err != nil {
		return executor.SlackRef{}, false, fmt.Errorf("slack: look for an earlier post: %w", err)
	} else if ts != "" {
		return executor.SlackRef{Channel: channel, TS: ts}, false, nil
	}
	opts := []slack.MsgOption{
		slack.MsgOptionText(m.Text, false),
		slack.MsgOptionMetadata(slack.SlackMetadata{EventType: metadataType, EventPayload: map[string]any{
			"key": f.Key, "watch": f.WatchID, "fencing_token": f.Token,
		}}),
	}
	if len(m.Blocks) > 0 {
		var blocks slack.Blocks
		if err := json.Unmarshal(m.Blocks, &blocks); err != nil {
			return executor.SlackRef{}, false, fmt.Errorf("slack blocks: %w", err)
		}
		opts = append(opts, slack.MsgOptionBlocks(blocks.BlockSet...))
	}
	if m.ThreadTS != "" {
		opts = append(opts, slack.MsgOptionTS(m.ThreadTS))
	}
	ch, ts, err := c.API.PostMessageContext(ctx, channel, opts...)
	if err != nil {
		return executor.SlackRef{}, false, fmt.Errorf("slack: post: %w", err)
	}
	return executor.SlackRef{Channel: ch, TS: ts}, true, nil
}

// find returns the ts of a recent message carrying key ("" if none).
func (c *Client) find(ctx context.Context, channel, threadTS, key string) (string, error) {
	var msgs []slack.Message
	if threadTS != "" {
		var err error
		msgs, _, _, err = c.API.GetConversationRepliesContext(ctx, &slack.GetConversationRepliesParameters{
			ChannelID: channel, Timestamp: threadTS, Limit: 100, IncludeAllMetadata: true,
		})
		if err != nil {
			return "", err
		}
	} else {
		h, err := c.API.GetConversationHistoryContext(ctx, &slack.GetConversationHistoryParameters{
			ChannelID: channel, Limit: 100, IncludeAllMetadata: true,
		})
		if err != nil {
			return "", err
		}
		msgs = h.Messages
	}
	for _, m := range msgs {
		if m.Metadata.EventType == metadataType && m.Metadata.EventPayload["key"] == key {
			return m.Timestamp, nil
		}
	}
	return "", nil
}
