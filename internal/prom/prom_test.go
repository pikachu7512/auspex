package prom

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func vector(rows ...string) string {
	return `{"status":"success","data":{"resultType":"vector","result":[` + strings.Join(rows, ",") + `]}}`
}

func row(labels string, v float64) string {
	return fmt.Sprintf(`{"metric":{%s},"value":[1797000000,"%g"]}`, labels, v)
}

func TestSamples(t *testing.T) {
	var queries []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.ParseForm()
		q := r.Form.Get("query")
		queries = append(queries, q)
		switch {
		case strings.Contains(q, "calls_total"):
			fmt.Fprint(w, vector(
				row(`"k8s_replicaset_name":"pc-new","status_code":"STATUS_CODE_UNSET"`, 380.6),
				row(`"k8s_replicaset_name":"pc-new","status_code":"STATUS_CODE_ERROR"`, 20.2),
				row(`"k8s_replicaset_name":"pc-old","status_code":"STATUS_CODE_UNSET"`, 7990),
				row(`"k8s_replicaset_name":"pc-old","status_code":"STATUS_CODE_ERROR"`, 10),
			))
		case strings.Contains(q, "_bucket"):
			fmt.Fprint(w, vector(
				row(`"k8s_replicaset_name":"pc-new","le":"+Inf"`, 401),
				row(`"k8s_replicaset_name":"pc-new","le":"10"`, 300),
				row(`"k8s_replicaset_name":"pc-new","le":"5"`, 100),
				row(`"k8s_replicaset_name":"pc-new","le":"20"`, 299.6), // extrapolation dip
				row(`"k8s_replicaset_name":"pc-old","le":"5"`, 8000),
				row(`"k8s_replicaset_name":"pc-old","le":"+Inf"`, 8000),
			))
		}
	}))
	defer srv.Close()

	c := New(srv.URL)
	canary, stable, err := c.Samples(context.Background(), Window{
		Service: "product-catalog", Rollout: "pc", StableHash: "old", CanaryHash: "new", Length: 5 * time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	if canary.Requests != 401 || canary.Errors != 20 || stable.Requests != 8000 || stable.Errors != 10 {
		t.Fatalf("counts: canary %d/%d stable %d/%d", canary.Errors, canary.Requests, stable.Errors, stable.Requests)
	}
	wantBounds := []float64{5, 10, 20, math.Inf(1)}
	wantCounts := []float64{100, 200, 0, 101}
	for i := range wantBounds {
		if canary.Latency.Bounds[i] != wantBounds[i] || canary.Latency.Counts[i] != wantCounts[i] {
			t.Fatalf("canary histogram = %v / %v", canary.Latency.Bounds, canary.Latency.Counts)
		}
	}
	if len(queries) != 2 || !strings.Contains(queries[0], `k8s_replicaset_name=~"pc-new|pc-old"`) ||
		!strings.Contains(queries[0], "[300s]") {
		t.Fatalf("queries = %q", queries)
	}
}

func TestQueryErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		fmt.Fprint(w, `{"status":"error","error":"parse error"}`)
	}))
	defer srv.Close()
	if _, err := New(srv.URL).Query(context.Background(), "up{"); err == nil || !strings.Contains(err.Error(), "parse error") {
		t.Fatalf("err = %v", err)
	}
	if _, err := New("http://127.0.0.1:1").Query(context.Background(), "up"); err == nil {
		t.Fatal("unreachable Prometheus gave no error")
	}
}
