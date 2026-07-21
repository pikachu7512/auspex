// Package linear files bugs in Linear and finds the ticket linked to a PR,
// through Linear's GraphQL API.
package linear

import (
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"auspex/internal/executor"
)

// Client calls the Linear API with a personal API key.
type Client struct {
	URL    string // https://api.linear.app/graphql
	APIKey string
	TeamID string // team new issues go to
	Repo   string // owner/name, to build PR URLs for Ticket
	HTTP   *http.Client
}

// New returns a client for the public Linear API.
func New(apiKey, teamID, repo string) *Client {
	return &Client{URL: "https://api.linear.app/graphql", APIKey: apiKey, TeamID: teamID, Repo: repo,
		HTTP: &http.Client{Timeout: 15 * time.Second}}
}

// IssueID turns an outbox idempotency key into the issue's UUID, so every
// resend of the same action names the same issue.
func IssueID(key string) string {
	h := sha1.Sum([]byte("auspex/linear/" + key))
	h[6] = h[6]&0x0f | 0x50 // version 5 (name-based, SHA-1)
	h[8] = h[8]&0x3f | 0x80 // RFC 4122 variant
	return fmt.Sprintf("%x-%x-%x-%x-%x", h[0:4], h[4:6], h[6:8], h[8:10], h[10:16])
}

// CreateIssue files a bug. Its ID comes from f.Key: if an issue with that ID
// already exists (a resend after "created, not yet marked sent"), it is
// returned and applied is false.
func (c *Client) CreateIssue(ctx context.Context, title, description string, f executor.Fence) (ref string, applied bool, err error) {
	id := IssueID(f.Key)
	var found struct {
		Issue *issue `json:"issue"`
	}
	err = c.query(ctx, `query($id: String!) { issue(id: $id) { identifier url } }`,
		map[string]any{"id": id}, &found)
	if err == nil && found.Issue != nil {
		return found.Issue.ref(), false, nil
	}
	if err != nil && !isNotFound(err) {
		return "", false, err
	}
	var created struct {
		IssueCreate struct {
			Success bool   `json:"success"`
			Issue   *issue `json:"issue"`
		} `json:"issueCreate"`
	}
	err = c.query(ctx, `mutation($input: IssueCreateInput!) {
		issueCreate(input: $input) { success issue { identifier url } } }`,
		map[string]any{"input": map[string]any{
			"id": id, "teamId": c.TeamID, "title": title, "description": description,
		}}, &created)
	if err != nil {
		return "", false, err
	}
	if !created.IssueCreate.Success || created.IssueCreate.Issue == nil {
		return "", false, fmt.Errorf("linear: issueCreate did not succeed")
	}
	return created.IssueCreate.Issue.ref(), true, nil
}

// Ticket returns the Linear issue linked to a PR (via Linear's GitHub
// integration, which attaches PR URLs to issues), for the agent's
// get_ticket tool.
func (c *Client) Ticket(ctx context.Context, pr int) (string, error) {
	if c.Repo == "" {
		return "", fmt.Errorf("AUSPEX_GITHUB_REPO is not set, so the PR URL is unknown")
	}
	url := fmt.Sprintf("https://github.com/%s/pull/%d", c.Repo, pr)
	var out struct {
		AttachmentsForURL struct {
			Nodes []struct {
				Issue struct {
					Identifier  string `json:"identifier"`
					Title       string `json:"title"`
					Description string `json:"description"`
					State       struct {
						Name string `json:"name"`
					} `json:"state"`
				} `json:"issue"`
			} `json:"nodes"`
		} `json:"attachmentsForURL"`
	}
	err := c.query(ctx, `query($url: String!) { attachmentsForURL(url: $url) {
		nodes { issue { identifier title description state { name } } } } }`,
		map[string]any{"url": url}, &out)
	if err != nil {
		return "", err
	}
	nodes := out.AttachmentsForURL.Nodes
	if len(nodes) == 0 {
		return "no Linear ticket is linked to " + url, nil
	}
	var b strings.Builder
	for _, n := range nodes {
		desc := n.Issue.Description
		if len(desc) > 1500 {
			desc = desc[:1500] + " …(truncated)"
		}
		fmt.Fprintf(&b, "%s: %s [%s]\n%s\n\n", n.Issue.Identifier, n.Issue.Title, n.Issue.State.Name, desc)
	}
	return strings.TrimSpace(b.String()), nil
}

type issue struct {
	Identifier string `json:"identifier"`
	URL        string `json:"url"`
}

func (i issue) ref() string { return i.Identifier + " " + i.URL }

type gqlError struct {
	Message    string `json:"message"`
	Extensions struct {
		Code string `json:"code"`
		Type string `json:"type"`
	} `json:"extensions"`
}

type apiError []gqlError

func (e apiError) Error() string {
	msgs := make([]string, len(e))
	for i, g := range e {
		msgs[i] = g.Message
	}
	return "linear: " + strings.Join(msgs, "; ")
}

func isNotFound(err error) bool {
	ae, ok := err.(apiError)
	if !ok {
		return false
	}
	for _, g := range ae {
		m := strings.ToLower(g.Message + " " + g.Extensions.Code + " " + g.Extensions.Type)
		if strings.Contains(m, "not found") || strings.Contains(m, "not_found") {
			return true
		}
	}
	return false
}

func (c *Client) query(ctx context.Context, q string, vars map[string]any, out any) error {
	body, err := json.Marshal(map[string]any{"query": q, "variables": vars})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.URL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", c.APIKey) // personal API keys go without "Bearer"
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return fmt.Errorf("linear: %w", err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	var res struct {
		Data   json.RawMessage `json:"data"`
		Errors apiError        `json:"errors"`
	}
	if err := json.Unmarshal(raw, &res); err != nil {
		return fmt.Errorf("linear: HTTP %d: %.200s", resp.StatusCode, raw)
	}
	if len(res.Errors) > 0 {
		return res.Errors
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("linear: HTTP %d: %.200s", resp.StatusCode, raw)
	}
	return json.Unmarshal(res.Data, out)
}
