// Package flagd turns feature flags off in the OpenTelemetry Demo's flagd.
//
// flagd reads its flags from a file that only the flagd UI edits (the
// ConfigMap is copied once at pod start), so changes go through the UI's API:
// GET <base>/api/read returns the whole file and POST <base>/api/write
// {"data": <file>} replaces it.
//
// Turning a flag off is idempotent, so the target needs no fence of its own:
// a resend, or a late send by a zombie, sets the same value again. The
// executor's Postgres check still stops a stale owner before it sends.
package flagd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"auspex/internal/executor"
)

// Client talks to the flagd UI.
type Client struct {
	BaseURL string // e.g. http://localhost:8080/feature
	HTTP    *http.Client
}

// New returns a client for the flagd UI at baseURL.
func New(baseURL string) *Client {
	return &Client{BaseURL: strings.TrimRight(baseURL, "/"), HTTP: &http.Client{Timeout: 10 * time.Second}}
}

// ErrUnknownFlag means the flag is not in flagd's file.
var ErrUnknownFlag = errors.New("flag not found in flagd")

// TurnOff sets flag's default variant to its "off" variant. applied is false
// if it already was.
func (c *Client) TurnOff(ctx context.Context, flag string, _ executor.Fence) (applied bool, err error) {
	var doc map[string]any
	if err := c.do(ctx, http.MethodGet, "/api/read", nil, &doc); err != nil {
		return false, err
	}
	flags, _ := doc["flags"].(map[string]any)
	def, ok := flags[flag].(map[string]any)
	if !ok {
		return false, fmt.Errorf("%w: %q", ErrUnknownFlag, flag)
	}
	off, err := offVariant(def)
	if err != nil {
		return false, fmt.Errorf("flag %q: %w", flag, err)
	}
	if def["defaultVariant"] == off {
		return false, nil
	}
	def["defaultVariant"] = off
	// The whole file is written back. Another edit between our read and
	// write would be lost; the flagd UI offers nothing better, and the
	// window is a few milliseconds.
	if err := c.do(ctx, http.MethodPost, "/api/write", map[string]any{"data": doc}, nil); err != nil {
		return false, err
	}
	return true, nil
}

// offVariant picks the variant that means "off": one named "off", else the
// only variant whose value is false.
func offVariant(def map[string]any) (string, error) {
	variants, _ := def["variants"].(map[string]any)
	if _, ok := variants["off"]; ok {
		return "off", nil
	}
	var found []string
	for name, v := range variants {
		if v == false {
			found = append(found, name)
		}
	}
	if len(found) == 1 {
		return found[0], nil
	}
	return "", errors.New(`no "off" variant`)
}

// Flag returns flag's current default variant ("" if the flag is unknown).
func (c *Client) Flag(ctx context.Context, flag string) (string, error) {
	var doc struct {
		Flags map[string]struct {
			DefaultVariant string `json:"defaultVariant"`
		} `json:"flags"`
	}
	if err := c.do(ctx, http.MethodGet, "/api/read", nil, &doc); err != nil {
		return "", err
	}
	return doc.Flags[flag].DefaultVariant, nil
}

func (c *Client) do(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.BaseURL+path, body)
	if err != nil {
		return err
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return fmt.Errorf("flagd %s: %w", path, err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("flagd %s: HTTP %d: %.200s", path, resp.StatusCode, b)
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(b, out)
}

// Set sets flag's default variant (used by the week-9 scenarios to start a
// traffic spike). Not used by Auspex itself, which only turns flags off.
func (c *Client) Set(ctx context.Context, flag, variant string) error {
	var doc map[string]any
	if err := c.do(ctx, http.MethodGet, "/api/read", nil, &doc); err != nil {
		return err
	}
	flags, _ := doc["flags"].(map[string]any)
	def, ok := flags[flag].(map[string]any)
	if !ok {
		return fmt.Errorf("%w: %q", ErrUnknownFlag, flag)
	}
	if variants, _ := def["variants"].(map[string]any); variants[variant] == nil {
		return fmt.Errorf("flag %q has no variant %q", flag, variant)
	}
	def["defaultVariant"] = variant
	return c.do(ctx, http.MethodPost, "/api/write", map[string]any{"data": doc}, nil)
}
