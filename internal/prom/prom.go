// Package prom reads canary and stable traffic from Prometheus. The numbers
// come from the OTel collector's span metrics, labelled by Argo ReplicaSet
// (k8s_replicaset_name = <rollout>-<pod-template-hash>), so each version is
// counted separately over the same window.
package prom

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"auspex/internal/analyzer"
)

// Client queries one Prometheus server.
type Client struct {
	URL  string // e.g. http://localhost:9090
	HTTP *http.Client
}

// New returns a client with a 10-second timeout per query.
func New(baseURL string) *Client {
	return &Client{URL: strings.TrimRight(baseURL, "/"), HTTP: &http.Client{Timeout: 10 * time.Second}}
}

// Series is one element of an instant-vector result.
type Series struct {
	Labels map[string]string
	Value  float64
}

// Query runs an instant query and returns the vector result.
func (c *Client) Query(ctx context.Context, q string) ([]Series, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.URL+"/api/v1/query",
		strings.NewReader(url.Values{"query": {q}}.Encode()))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, fmt.Errorf("prometheus: %w", err)
	}
	defer resp.Body.Close()

	var body struct {
		Status string `json:"status"`
		Error  string `json:"error"`
		Data   struct {
			ResultType string `json:"resultType"`
			Result     []struct {
				Metric map[string]string `json:"metric"`
				Value  [2]any            `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return nil, fmt.Errorf("prometheus: decode (HTTP %d): %w", resp.StatusCode, err)
	}
	if body.Status != "success" {
		return nil, fmt.Errorf("prometheus: %s (HTTP %d)", body.Error, resp.StatusCode)
	}
	if body.Data.ResultType != "vector" {
		return nil, fmt.Errorf("prometheus: want vector, got %s", body.Data.ResultType)
	}
	out := make([]Series, 0, len(body.Data.Result))
	for _, r := range body.Data.Result {
		s, _ := r.Value[1].(string)
		v, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return nil, fmt.Errorf("prometheus: bad value %q", s)
		}
		out = append(out, Series{Labels: r.Metric, Value: v})
	}
	return out, nil
}

// Window identifies the two versions to compare and the time span.
type Window struct {
	Service    string // OTel service.name, e.g. product-catalog
	Rollout    string
	StableHash string
	CanaryHash string
	Length     time.Duration
}

// Samples returns canary and stable request counts, error counts and latency
// histograms over the window (server spans only).
func (c *Client) Samples(ctx context.Context, w Window) (canary, stable analyzer.Sample, err error) {
	canaryRS := w.Rollout + "-" + w.CanaryHash
	stableRS := w.Rollout + "-" + w.StableHash
	sel := fmt.Sprintf(`service_name=%q, span_kind="SPAN_KIND_SERVER", k8s_replicaset_name=~%q`,
		w.Service, regexpQuote(canaryRS)+"|"+regexpQuote(stableRS))
	rng := fmt.Sprintf("[%ds]", int(w.Length.Seconds()))

	calls, err := c.Query(ctx, `sum by (k8s_replicaset_name, status_code) (increase(traces_span_metrics_calls_total{`+sel+`}`+rng+`))`)
	if err != nil {
		return canary, stable, err
	}
	buckets, err := c.Query(ctx, `sum by (k8s_replicaset_name, le) (increase(traces_span_metrics_duration_milliseconds_bucket{`+sel+`}`+rng+`))`)
	if err != nil {
		return canary, stable, err
	}

	samples := map[string]*analyzer.Sample{canaryRS: &canary, stableRS: &stable}
	for _, s := range calls {
		smp := samples[s.Labels["k8s_replicaset_name"]]
		if smp == nil {
			continue
		}
		n := count(s.Value)
		smp.Requests += n
		if s.Labels["status_code"] == "STATUS_CODE_ERROR" {
			smp.Errors += n
		}
	}
	canary.Latency = histogram(buckets, canaryRS)
	stable.Latency = histogram(buckets, stableRS)
	return canary, stable, nil
}

// histogram turns cumulative le-buckets for one ReplicaSet into per-bucket counts.
func histogram(series []Series, rs string) analyzer.Histogram {
	type bucket struct{ le, cum float64 }
	var bs []bucket
	for _, s := range series {
		if s.Labels["k8s_replicaset_name"] != rs {
			continue
		}
		le, err := strconv.ParseFloat(s.Labels["le"], 64) // handles "+Inf"
		if err != nil {
			continue
		}
		bs = append(bs, bucket{le, s.Value})
	}
	sort.Slice(bs, func(i, j int) bool { return bs[i].le < bs[j].le })
	h := analyzer.Histogram{}
	prev := 0.0
	for _, b := range bs {
		// increase() extrapolates, so cumulative counts can dip slightly; clamp.
		cum := math.Max(b.cum, prev)
		h.Bounds = append(h.Bounds, b.le)
		h.Counts = append(h.Counts, float64(count(cum-prev)))
		prev = cum
	}
	return h
}

// count rounds an extrapolated increase() to a whole number of requests.
func count(v float64) int64 {
	if v <= 0 || math.IsNaN(v) {
		return 0
	}
	return int64(math.Round(v))
}

func regexpQuote(s string) string {
	var b strings.Builder
	for _, r := range s {
		if strings.ContainsRune(`\.+*?()|[]{}^$`, r) {
			b.WriteByte('\\')
		}
		b.WriteRune(r)
	}
	return b.String()
}
