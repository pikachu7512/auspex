// Package github reads pull requests (title, description, changed files and
// their patches) for the agent's get_diff tool. Read-only.
package github

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"
)

// Client reads one repository's pull requests.
type Client struct {
	BaseURL string // https://api.github.com
	Repo    string // owner/name
	Token   string // read-only token; empty works for public repos (low rate limit)
	HTTP    *http.Client
}

func New(repo, token string) *Client {
	return &Client{BaseURL: "https://api.github.com", Repo: repo, Token: token,
		HTTP: &http.Client{Timeout: 20 * time.Second}}
}

// File is one changed file of a pull request.
type File struct {
	Path      string `json:"path"`
	Status    string `json:"status"` // added, modified, removed, renamed
	Additions int    `json:"additions"`
	Deletions int    `json:"deletions"`
	Patch     string `json:"patch,omitempty"` // unified diff hunk(s); GitHub omits very large ones
}

// PR is a pull request with its changed files.
type PR struct {
	Number int    `json:"number"`
	Title  string `json:"title"`
	Body   string `json:"body"`
	Author string `json:"author"`
	Merged string `json:"merged_at,omitempty"`
	Files  []File `json:"files"`
}

// PullRequest fetches PR number and its changed files (up to 100).
func (c *Client) PullRequest(ctx context.Context, number int) (PR, error) {
	var pr struct {
		Number   int    `json:"number"`
		Title    string `json:"title"`
		Body     string `json:"body"`
		MergedAt string `json:"merged_at"`
		User     struct {
			Login string `json:"login"`
		} `json:"user"`
	}
	if err := c.get(ctx, fmt.Sprintf("/repos/%s/pulls/%d", c.Repo, number), &pr); err != nil {
		return PR{}, err
	}
	var files []struct {
		Filename  string `json:"filename"`
		Status    string `json:"status"`
		Additions int    `json:"additions"`
		Deletions int    `json:"deletions"`
		Patch     string `json:"patch"`
	}
	if err := c.get(ctx, fmt.Sprintf("/repos/%s/pulls/%d/files?per_page=100", c.Repo, number), &files); err != nil {
		return PR{}, err
	}
	out := PR{Number: pr.Number, Title: pr.Title, Body: pr.Body, Author: pr.User.Login, Merged: pr.MergedAt}
	for _, f := range files {
		out.Files = append(out.Files, File{Path: f.Filename, Status: f.Status,
			Additions: f.Additions, Deletions: f.Deletions, Patch: f.Patch})
	}
	return out, nil
}

func (c *Client) get(ctx context.Context, path string, into any) error {
	if c.Repo == "" || !strings.Contains(c.Repo, "/") {
		return fmt.Errorf("github: no repository configured (AUSPEX_GITHUB_REPO=owner/name)")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL+path, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", "2022-11-28")
	if c.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.Token)
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return fmt.Errorf("github: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("github: GET %s: HTTP %d", path, resp.StatusCode)
	}
	if err := json.NewDecoder(resp.Body).Decode(into); err != nil {
		return fmt.Errorf("github: decode: %w", err)
	}
	return nil
}
