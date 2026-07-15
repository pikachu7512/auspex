// Package jaeger reads traces from the OTel Demo's Jaeger: failed spans per
// ReplicaSet (to find error types that only the canary produces) and the
// service dependency graph. Week 7 uses it in place of Sentry (no account
// yet; see docs/decisions.md): every span carries k8s.replicaset.name, so
// canary and stable errors can be told apart the same way.
package jaeger

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Client talks to Jaeger's query API under BaseURL, e.g.
// http://localhost:8080/jaeger/ui (the demo serves it behind frontend-proxy).
type Client struct {
	BaseURL string
	HTTP    *http.Client
}

func New(baseURL string) *Client {
	return &Client{BaseURL: strings.TrimRight(baseURL, "/"), HTTP: &http.Client{Timeout: 20 * time.Second}}
}

// ErrorGroup is one kind of failure: same operation, same status message
// (numbers masked) and exception type.
type ErrorGroup struct {
	ID            string `json:"id"`
	Operation     string `json:"operation"`
	Message       string `json:"message"`
	ExceptionType string `json:"exception_type,omitempty"`
	CanaryCount   int    `json:"canary_count"`
	StableCount   int    `json:"stable_count"`
	CanaryOnly    bool   `json:"canary_only"`
	Sample        Detail `json:"-"`
}

// Detail is one failed span, for get_error_detail.
type Detail struct {
	Operation  string            `json:"operation"`
	ReplicaSet string            `json:"replicaset"`
	Pod        string            `json:"pod"`
	Status     string            `json:"status_message"`
	Exception  map[string]string `json:"exception,omitempty"` // type, message, stacktrace
	Attributes map[string]string `json:"attributes,omitempty"`
	At         time.Time         `json:"at"`
	TraceID    string            `json:"trace_id"`
}

// ErrorGroups lists the failed spans of service over the last window, split
// between the canary and stable ReplicaSets, most frequent first.
func (c *Client) ErrorGroups(ctx context.Context, service, canaryRS, stableRS string, window time.Duration) ([]ErrorGroup, error) {
	end := time.Now()
	start := end.Add(-window)
	// Ask for failed traces first; if the filter finds nothing (or this Jaeger
	// ignores it), look through a plain sample too and keep the failures.
	spans, err := c.failedSpans(ctx, service, start, end, true)
	if err != nil {
		return nil, err
	}
	if len(spans) == 0 {
		if spans, err = c.failedSpans(ctx, service, start, end, false); err != nil {
			return nil, err
		}
	}
	groups := map[string]*ErrorGroup{}
	for _, d := range spans {
		var side *int
		key := d.Operation + "|" + maskNumbers(d.Status) + "|" + d.Exception["type"]
		g := groups[key]
		if g == nil {
			sum := sha1.Sum([]byte(key))
			g = &ErrorGroup{ID: "err-" + hex.EncodeToString(sum[:])[:8], Operation: d.Operation,
				Message: truncate(maskNumbers(d.Status), 200), ExceptionType: d.Exception["type"], Sample: d}
			groups[key] = g
		}
		switch d.ReplicaSet {
		case canaryRS:
			side = &g.CanaryCount
			// Prefer a canary sample, and one with a stack trace (the best evidence).
			if g.Sample.ReplicaSet != canaryRS || (g.Sample.Exception["stacktrace"] == "" && d.Exception["stacktrace"] != "") {
				g.Sample = d
			}
		case stableRS:
			side = &g.StableCount
		default:
			continue
		}
		*side++
	}
	out := make([]ErrorGroup, 0, len(groups))
	for _, g := range groups {
		if g.CanaryCount+g.StableCount == 0 {
			continue
		}
		g.CanaryOnly = g.CanaryCount > 0 && g.StableCount == 0
		out = append(out, *g)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].CanaryCount+out[i].StableCount > out[j].CanaryCount+out[j].StableCount
	})
	return out, nil
}

func (c *Client) failedSpans(ctx context.Context, service string, start, end time.Time, onlyErrors bool) ([]Detail, error) {
	q := url.Values{
		"query.service_name":   {service},
		"query.start_time_min": {start.UTC().Format(time.RFC3339)},
		"query.start_time_max": {end.UTC().Format(time.RFC3339)},
		"query.search_depth":   {"100"},
	}
	if onlyErrors {
		q.Set("query.attributes", `{"error":"true"}`)
	}
	var body struct {
		Result struct {
			ResourceSpans []struct {
				Resource struct {
					Attributes []attr `json:"attributes"`
				} `json:"resource"`
				ScopeSpans []struct {
					Spans []struct {
						TraceID           string `json:"traceId"`
						Name              string `json:"name"`
						StartTimeUnixNano string `json:"startTimeUnixNano"`
						Status            struct {
							Code    any    `json:"code"`
							Message string `json:"message"`
						} `json:"status"`
						Attributes []attr `json:"attributes"`
						Events     []struct {
							Name       string `json:"name"`
							Attributes []attr `json:"attributes"`
						} `json:"events"`
					} `json:"spans"`
				} `json:"scopeSpans"`
			} `json:"resourceSpans"`
		} `json:"result"`
		Error *struct {
			HTTPCode int    `json:"httpCode"`
			Message  string `json:"message"`
		} `json:"error"`
	}
	if err := c.get(ctx, "/api/v3/traces?"+q.Encode(), &body); err != nil {
		return nil, err
	}
	if body.Error != nil {
		if body.Error.HTTPCode == http.StatusNotFound { // "No traces found"
			return nil, nil
		}
		return nil, fmt.Errorf("jaeger: %s", body.Error.Message)
	}
	var out []Detail
	for _, rs := range body.Result.ResourceSpans {
		res := attrMap(rs.Resource.Attributes)
		if res["service.name"] != service {
			continue
		}
		for _, ss := range rs.ScopeSpans {
			for _, s := range ss.Spans {
				if !isError(s.Status.Code) {
					continue
				}
				d := Detail{
					Operation: s.Name, ReplicaSet: res["k8s.replicaset.name"], Pod: res["k8s.pod.name"],
					Status: s.Status.Message, Attributes: attrMap(s.Attributes), TraceID: s.TraceID,
				}
				if ns, err := strconv.ParseInt(s.StartTimeUnixNano, 10, 64); err == nil {
					d.At = time.Unix(0, ns).UTC()
				}
				for _, e := range s.Events {
					if e.Name != "exception" {
						continue
					}
					ex := attrMap(e.Attributes)
					d.Exception = map[string]string{
						"type": ex["exception.type"], "message": ex["exception.message"],
						"stacktrace": truncate(ex["exception.stacktrace"], 3000),
					}
					if d.Status == "" {
						d.Status = ex["exception.message"]
					}
					break
				}
				out = append(out, d)
			}
		}
	}
	return out, nil
}

// Dependencies returns the services that call service (upstream) and the
// ones it calls (downstream), with call counts, over the last window.
func (c *Client) Dependencies(ctx context.Context, service string, window time.Duration) (upstream, downstream map[string]int, err error) {
	q := url.Values{
		"endTs":    {strconv.FormatInt(time.Now().UnixMilli(), 10)},
		"lookback": {strconv.FormatInt(window.Milliseconds(), 10)},
	}
	var body struct {
		Data []struct {
			Parent    string `json:"parent"`
			Child     string `json:"child"`
			CallCount int    `json:"callCount"`
		} `json:"data"`
	}
	if err := c.get(ctx, "/api/dependencies?"+q.Encode(), &body); err != nil {
		return nil, nil, err
	}
	upstream, downstream = map[string]int{}, map[string]int{}
	for _, d := range body.Data {
		if d.Child == service && d.Parent != service {
			upstream[d.Parent] += d.CallCount
		}
		if d.Parent == service && d.Child != service {
			downstream[d.Child] += d.CallCount
		}
	}
	return upstream, downstream, nil
}

func (c *Client) get(ctx context.Context, path string, into any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL+path, nil)
	if err != nil {
		return err
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return fmt.Errorf("jaeger: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 500 {
		return fmt.Errorf("jaeger: HTTP %d", resp.StatusCode)
	}
	if err := json.NewDecoder(resp.Body).Decode(into); err != nil {
		return fmt.Errorf("jaeger: decode (HTTP %d): %w", resp.StatusCode, err)
	}
	return nil
}

type attr struct {
	Key   string         `json:"key"`
	Value map[string]any `json:"value"`
}

func attrMap(as []attr) map[string]string {
	m := make(map[string]string, len(as))
	for _, a := range as {
		for _, v := range a.Value { // one of stringValue, intValue, boolValue, ...
			m[a.Key] = fmt.Sprint(v)
		}
	}
	return m
}

// isError: OTLP JSON encodes the status code as 2 or "STATUS_CODE_ERROR".
func isError(code any) bool {
	switch v := code.(type) {
	case float64:
		return v == 2
	case string:
		return v == "STATUS_CODE_ERROR" || v == "2"
	}
	return false
}

var numbers = regexp.MustCompile(`\d+`)

func maskNumbers(s string) string { return numbers.ReplaceAllString(s, "N") }

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}
