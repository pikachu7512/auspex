// Command fakehook sends Auspex a signed GitHub deployment_status webhook, the
// same shape GitHub sends after our deploy workflow sets a new image. Use it to
// drive Auspex locally before the GitHub App is set up.
//
//	go run ./cmd/fakehook -service product-catalog -pr 42
//	go run ./cmd/fakehook -service product-catalog -deployment 7 -repeat 5   # replay test
package main

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"

	"auspex/internal/ingest"
)

func main() {
	url := flag.String("url", "http://localhost:8081/webhooks/github", "Auspex webhook URL")
	secret := flag.String("secret", os.Getenv("GITHUB_WEBHOOK_SECRET"), "webhook secret (default $GITHUB_WEBHOOK_SECRET)")
	service := flag.String("service", "product-catalog", "service in the deploy payload")
	pr := flag.Int("pr", 0, "PR number (0 = none)")
	flagKey := flag.String("flag", "", "feature flag the change is behind (flagd key; empty = none)")
	sha := flag.String("sha", "", "commit SHA (default random)")
	deployment := flag.Int64("deployment", time.Now().UnixNano()%1e9, "GitHub deployment ID")
	state := flag.String("state", "success", "deployment status state")
	delivery := flag.String("delivery", "", "X-GitHub-Delivery (default random; fixed with -repeat)")
	repeat := flag.Int("repeat", 1, "send the same delivery this many times")
	badSig := flag.Bool("bad-signature", false, "sign with the wrong secret")
	flag.Parse()

	if *secret == "" {
		fail("no secret: set GITHUB_WEBHOOK_SECRET or pass -secret")
	}
	if *sha == "" {
		*sha = randomHex(20)
	}
	if *delivery == "" {
		*delivery = randomHex(16)
	}

	payload := ingest.DeployPayload{Service: *service, Flag: *flagKey}
	if *pr != 0 {
		payload.PR = pr
	}
	body, _ := json.Marshal(map[string]any{
		"action":            "created",
		"deployment_status": map[string]any{"id": *deployment*10 + 1, "state": *state},
		"deployment": map[string]any{
			"id": *deployment, "sha": *sha, "environment": "production", "payload": payload,
		},
		"repository": map[string]any{"full_name": "local/auspex-demo"},
	})

	key := []byte(*secret)
	if *badSig {
		key = []byte("wrong-" + *secret)
	}
	sig := "sha256=" + hex.EncodeToString(ingest.Sign(key, body))

	for i := 0; i < *repeat; i++ {
		req, _ := http.NewRequest(http.MethodPost, *url, bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-GitHub-Event", "deployment_status")
		req.Header.Set("X-GitHub-Delivery", *delivery)
		req.Header.Set("X-Hub-Signature-256", sig)
		start := time.Now()
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			fail(err.Error())
		}
		out, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		fmt.Printf("%d  %s  (%s)\n", resp.StatusCode, bytes.TrimSpace(out), time.Since(start).Round(time.Millisecond))
	}
}

func randomHex(n int) string {
	b := make([]byte, n)
	rand.Read(b)
	return hex.EncodeToString(b)
}

func fail(msg string) {
	fmt.Fprintln(os.Stderr, "fakehook:", msg)
	os.Exit(1)
}
