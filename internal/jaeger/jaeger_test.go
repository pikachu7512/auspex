package jaeger

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// One canary span failing with an exception, one stable span failing with a
// different message, one ok span, and a span from another service.
const tracesJSON = `{"result":{"resourceSpans":[
 {"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"product-catalog"}},
   {"key":"k8s.replicaset.name","value":{"stringValue":"product-catalog-canary1"}},
   {"key":"k8s.pod.name","value":{"stringValue":"product-catalog-canary1-x"}}]},
  "scopeSpans":[{"spans":[
   {"traceId":"t1","name":"GetProduct","startTimeUnixNano":"1765530000000000000","status":{"code":"STATUS_CODE_ERROR","message":"db timeout after 5ms"},
    "attributes":[{"key":"demo.product.id","value":{"stringValue":"OLJCESPC7Z"}}],
    "events":[{"name":"exception","attributes":[{"key":"exception.type","value":{"stringValue":"TimeoutError"}},
      {"key":"exception.stacktrace","value":{"stringValue":"main.getProduct\n\tsrc/catalog.go:88"}}]}]},
   {"traceId":"t2","name":"GetProduct","status":{"code":2,"message":"db timeout after 7ms"},
    "events":[{"name":"exception","attributes":[{"key":"exception.type","value":{"stringValue":"TimeoutError"}}]}]},
   {"traceId":"t3","name":"ListProducts","status":{}}]}]},
 {"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"product-catalog"}},
   {"key":"k8s.replicaset.name","value":{"stringValue":"product-catalog-stable1"}}]},
  "scopeSpans":[{"spans":[{"traceId":"t4","name":"GetProduct","status":{"code":2,"message":"not found"}}]}]},
 {"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"frontend"}}]},
  "scopeSpans":[{"spans":[{"traceId":"t5","name":"x","status":{"code":2}}]}]}]}}`

func TestErrorGroups(t *testing.T) {
	var queries []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		queries = append(queries, r.URL.RawQuery)
		w.Write([]byte(tracesJSON))
	}))
	defer srv.Close()
	groups, err := New(srv.URL).ErrorGroups(context.Background(), "product-catalog",
		"product-catalog-canary1", "product-catalog-stable1", 10*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if len(groups) != 2 {
		t.Fatalf("groups = %+v", groups)
	}
	g := groups[0] // the two timeouts group together (numbers masked)
	if g.Message != "db timeout after Nms" || g.CanaryCount != 2 || g.StableCount != 0 || !g.CanaryOnly ||
		!strings.Contains(g.Sample.Exception["stacktrace"], "catalog.go:88") || g.Sample.Attributes["demo.product.id"] != "OLJCESPC7Z" {
		t.Fatalf("timeout group = %+v", g)
	}
	if groups[1].StableCount != 1 || groups[1].CanaryOnly {
		t.Fatalf("stable group = %+v", groups[1])
	}
	if !strings.Contains(queries[0], "query.attributes") || !strings.Contains(queries[0], "query.service_name=product-catalog") {
		t.Fatalf("query = %s", queries[0])
	}
}

func TestNoTracesIsNotAnError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"error":{"httpCode":404,"message":"No traces found"}}`))
	}))
	defer srv.Close()
	groups, err := New(srv.URL).ErrorGroups(context.Background(), "s", "a", "b", time.Minute)
	if err != nil || len(groups) != 0 {
		t.Fatalf("groups %v err %v", groups, err)
	}
}

func TestDependencies(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"data":[{"parent":"frontend","child":"product-catalog","callCount":10},
			{"parent":"recommendation","child":"product-catalog","callCount":3},
			{"parent":"product-catalog","child":"postgres","callCount":7},
			{"parent":"cart","child":"flagd","callCount":1}]}`))
	}))
	defer srv.Close()
	up, down, err := New(srv.URL).Dependencies(context.Background(), "product-catalog", time.Hour)
	if err != nil || up["frontend"] != 10 || up["recommendation"] != 3 || down["postgres"] != 7 || len(up)+len(down) != 3 {
		t.Fatalf("up %v down %v err %v", up, down, err)
	}
}
