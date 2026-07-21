// Package ingest receives GitHub webhooks (Slack clicks: package slackbot). It only
// verifies, deduplicates and records; all slow work happens later in the
// watch runner, so every request is answered well within the 1-second SLO.
package ingest

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"auspex/internal/watch"
)

const maxBody = 5 << 20 // GitHub caps webhook payloads at 25 MB; deploy events are tiny.

// GitHub handles POST /webhooks/github.
type GitHub struct {
	DB               *pgxpool.Pool
	Secret           []byte // the GitHub App's webhook secret
	DefaultNamespace string // used when the deploy payload doesn't name one
	Log              *slog.Logger
}

// DeployPayload is the JSON our deploy workflow puts in the GitHub
// deployment's payload field.
type DeployPayload struct {
	Service   string `json:"service"`             // required
	Rollout   string `json:"rollout,omitempty"`   // defaults to Service
	Namespace string `json:"namespace,omitempty"` // defaults to DefaultNamespace
	PR        *int   `json:"pr,omitempty"`
	Flag      string `json:"flag,omitempty"` // feature flag the change is behind (flagd key)
}

type deploymentStatusEvent struct {
	DeploymentStatus struct {
		ID    int64  `json:"id"`
		State string `json:"state"`
	} `json:"deployment_status"`
	Deployment struct {
		ID          int64           `json:"id"`
		SHA         string          `json:"sha"`
		Environment string          `json:"environment"`
		Payload     json.RawMessage `json:"payload"`
	} `json:"deployment"`
}

func (h *GitHub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	if err != nil {
		http.Error(w, "body too large or unreadable", http.StatusRequestEntityTooLarge)
		return
	}
	if !ValidSignature(h.Secret, body, r.Header.Get("X-Hub-Signature-256")) {
		h.Log.Warn("github webhook: bad signature", "remote", r.RemoteAddr)
		http.Error(w, "bad signature", http.StatusUnauthorized)
		return
	}
	delivery := r.Header.Get("X-GitHub-Delivery")
	event := r.Header.Get("X-GitHub-Event")
	if delivery == "" || event == "" {
		http.Error(w, "missing X-GitHub-Delivery or X-GitHub-Event", http.StatusBadRequest)
		return
	}

	var (
		status = http.StatusOK
		result string
	)
	err = pgx.BeginFunc(r.Context(), h.DB, func(tx pgx.Tx) error {
		tag, err := tx.Exec(r.Context(),
			`INSERT INTO webhook_deliveries (delivery_id, source, event) VALUES ($1, 'github', $2)
			 ON CONFLICT (delivery_id) DO NOTHING`, delivery, event)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			result = "duplicate delivery, ignored"
			return nil
		}
		if event != "deployment_status" {
			result = "event " + event + " ignored"
			return nil
		}
		status, result, err = h.deploymentStatus(r.Context(), tx, body)
		return err
	})
	if err != nil {
		var bad badRequest
		if errors.As(err, &bad) {
			h.Log.Warn("github webhook rejected", "delivery", delivery, "err", err)
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		h.Log.Error("github webhook failed", "delivery", delivery, "err", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	h.Log.Info("github webhook", "delivery", delivery, "event", event, "result", result)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]string{"result": result}) //nolint:errcheck
}

// badRequest marks a payload we understood but can't use. Returning it rolls
// back the delivery record, so a corrected redelivery is not dropped as a duplicate.
type badRequest struct{ msg string }

func (e badRequest) Error() string { return e.msg }

func (h *GitHub) deploymentStatus(ctx context.Context, tx pgx.Tx, body []byte) (int, string, error) {
	var ev deploymentStatusEvent
	if err := json.Unmarshal(body, &ev); err != nil {
		return 0, "", badRequest{"invalid JSON: " + err.Error()}
	}
	// The deploy workflow reports "success" once the new image is set, which
	// is when Argo starts the canary.
	if ev.DeploymentStatus.State != "success" {
		return http.StatusOK, "deployment status " + ev.DeploymentStatus.State + " ignored", nil
	}
	p, err := parsePayload(ev.Deployment.Payload)
	if err != nil {
		return 0, "", badRequest{err.Error()}
	}
	if ev.Deployment.ID == 0 || ev.Deployment.SHA == "" {
		return 0, "", badRequest{"deployment id and sha are required"}
	}
	n := watch.NewWatch{
		Service:            p.Service,
		Namespace:          orDefault(p.Namespace, h.DefaultNamespace),
		Rollout:            orDefault(p.Rollout, p.Service),
		PR:                 p.PR,
		SHA:                ev.Deployment.SHA,
		GitHubDeploymentID: ev.Deployment.ID,
		Flag:               strings.TrimSpace(p.Flag),
	}
	id, created, err := watch.Create(ctx, tx, n, "github")
	if err != nil {
		return 0, "", err
	}
	if !created {
		return http.StatusOK, "watch for this deployment already exists", nil
	}
	return http.StatusAccepted, fmt.Sprintf("watch %d created", id), nil
}

// parsePayload accepts the deployment payload as a JSON object, or as a JSON
// string holding one (what GitHub returns when it was created as a string).
func parsePayload(raw json.RawMessage) (DeployPayload, error) {
	var p DeployPayload
	if len(raw) > 0 && raw[0] == '"' {
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return p, fmt.Errorf("deployment payload: %w", err)
		}
		raw = json.RawMessage(s)
	}
	if len(raw) == 0 || string(raw) == "null" {
		return p, errors.New(`deployment payload is empty; it must include {"service": ...}`)
	}
	if err := json.Unmarshal(raw, &p); err != nil {
		return p, fmt.Errorf("deployment payload: %w", err)
	}
	if strings.TrimSpace(p.Service) == "" {
		return p, errors.New(`deployment payload must include "service"`)
	}
	return p, nil
}

// ValidSignature checks GitHub's X-Hub-Signature-256 header ("sha256=<hex>")
// against an HMAC-SHA256 of the body, in constant time.
func ValidSignature(secret, body []byte, header string) bool {
	if len(secret) == 0 {
		return false // never accept unsigned webhooks
	}
	got, ok := strings.CutPrefix(header, "sha256=")
	if !ok {
		return false
	}
	gotMAC, err := hex.DecodeString(got)
	if err != nil {
		return false
	}
	return hmac.Equal(gotMAC, Sign(secret, body))
}

// Sign returns the HMAC-SHA256 of body, as GitHub computes it.
func Sign(secret, body []byte) []byte {
	m := hmac.New(sha256.New, secret)
	m.Write(body)
	return m.Sum(nil)
}

func orDefault(v, def string) string {
	if v != "" {
		return v
	}
	return def
}
