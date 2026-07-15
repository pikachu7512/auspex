package prom

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Point is one value of a range query.
type Point struct {
	At    time.Time
	Value float64
}

// RangeSeries is one series of a range query.
type RangeSeries struct {
	Labels map[string]string
	Points []Point
}

// QueryRange runs a PromQL range query.
func (c *Client) QueryRange(ctx context.Context, q string, start, end time.Time, step time.Duration) ([]RangeSeries, error) {
	form := url.Values{
		"query": {q},
		"start": {strconv.FormatInt(start.Unix(), 10)},
		"end":   {strconv.FormatInt(end.Unix(), 10)},
		"step":  {strconv.Itoa(int(step.Seconds()))},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.URL+"/api/v1/query_range", strings.NewReader(form.Encode()))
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
				Values [][2]any          `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return nil, fmt.Errorf("prometheus: decode (HTTP %d): %w", resp.StatusCode, err)
	}
	if body.Status != "success" {
		return nil, fmt.Errorf("prometheus: %s (HTTP %d)", body.Error, resp.StatusCode)
	}
	if body.Data.ResultType != "matrix" {
		return nil, fmt.Errorf("prometheus: want matrix, got %s", body.Data.ResultType)
	}
	out := make([]RangeSeries, 0, len(body.Data.Result))
	for _, r := range body.Data.Result {
		rs := RangeSeries{Labels: r.Metric}
		for _, v := range r.Values {
			ts, _ := v[0].(float64)
			s, _ := v[1].(string)
			f, err := strconv.ParseFloat(s, 64)
			if err != nil {
				return nil, fmt.Errorf("prometheus: bad value %q", s)
			}
			if math.IsNaN(f) || math.IsInf(f, 0) {
				continue
			}
			rs.Points = append(rs.Points, Point{At: time.Unix(int64(ts), 0), Value: f})
		}
		out = append(out, rs)
	}
	return out, nil
}

// Metric names the per-minute series the agent can ask for.
type Metric string

const (
	RequestRate Metric = "request_rate"   // requests per second
	ErrorRate   Metric = "error_rate"     // share of requests that failed, 0–1
	P95Latency  Metric = "p95_latency_ms" // 95th percentile latency
)

// MetricQuery is one query_metric request. If Rollout and both hashes are set
// the series are split into "canary" and "stable"; otherwise one "all" series.
type MetricQuery struct {
	Service                         string
	Metric                          Metric
	Window                          time.Duration
	Rollout, CanaryHash, StableHash string
}

// MetricSeries returns one value per minute over the window, keyed by
// "canary"/"stable" or "all". Span metrics arrive about once a minute, so
// rates use a 2-minute range.
func (c *Client) MetricSeries(ctx context.Context, q MetricQuery) (map[string][]Point, error) {
	sel := fmt.Sprintf(`service_name=%q, span_kind="SPAN_KIND_SERVER"`, q.Service)
	by := ""
	names := map[string]string{"": "all"}
	if q.Rollout != "" && q.CanaryHash != "" && q.StableHash != "" {
		canaryRS, stableRS := q.Rollout+"-"+q.CanaryHash, q.Rollout+"-"+q.StableHash
		sel += fmt.Sprintf(`, k8s_replicaset_name=~%q`, regexpQuote(canaryRS)+"|"+regexpQuote(stableRS))
		by = "k8s_replicaset_name"
		names = map[string]string{canaryRS: "canary", stableRS: "stable"}
	}
	calls := `traces_span_metrics_calls_total{` + sel + `}`
	var expr string
	switch q.Metric {
	case RequestRate:
		expr = fmt.Sprintf(`sum by (%s) (rate(%s[2m]))`, by, calls)
	case ErrorRate:
		errs := `traces_span_metrics_calls_total{` + sel + `, status_code="STATUS_CODE_ERROR"}`
		expr = fmt.Sprintf(`(sum by (%[1]s) (rate(%[2]s[2m])) or (0 * sum by (%[1]s) (rate(%[3]s[2m])))) / sum by (%[1]s) (rate(%[3]s[2m]))`, by, errs, calls)
	case P95Latency:
		byLE := "le"
		if by != "" {
			byLE = by + ", le"
		}
		expr = fmt.Sprintf(`histogram_quantile(0.95, sum by (%s) (rate(traces_span_metrics_duration_milliseconds_bucket{%s}[2m])))`, byLE, sel)
	default:
		return nil, fmt.Errorf("unknown metric %q", q.Metric)
	}
	end := time.Now()
	series, err := c.QueryRange(ctx, expr, end.Add(-q.Window), end, time.Minute)
	if err != nil {
		return nil, err
	}
	out := map[string][]Point{}
	for _, s := range series {
		name, ok := names[s.Labels[by]]
		if by == "" {
			name, ok = "all", true
		}
		if ok {
			out[name] = s.Points
		}
	}
	return out, nil
}
