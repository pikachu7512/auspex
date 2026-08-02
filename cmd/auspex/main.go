// Command auspex is the single binary every Auspex replica runs.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/anthropics/anthropic-sdk-go/v2"
	"github.com/jackc/pgx/v5/pgxpool"

	"auspex/internal/agent"
	"auspex/internal/argo"
	"auspex/internal/executor"
	"auspex/internal/flagd"
	"auspex/internal/github"
	"auspex/internal/ingest"
	"auspex/internal/jaeger"
	"auspex/internal/lease"
	"auspex/internal/linear"
	"auspex/internal/prom"
	"auspex/internal/slackbot"
	"auspex/internal/store"
	"auspex/internal/watch"
)

var version = "dev"

func main() {
	addr := flag.String("addr", envOr("AUSPEX_ADDR", ":8081"), "HTTP listen address")
	replica := flag.String("replica", envOr("AUSPEX_REPLICA", hostname()), "replica ID, unique per process")
	showVersion := flag.Bool("version", false, "print version and exit")
	flag.Parse()

	if *showVersion {
		fmt.Println("auspex", version)
		return
	}

	log := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("replica", *replica)
	if err := run(log, *addr, *replica); err != nil {
		log.Error("exiting", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger, addr, replica string) error {
	dbURL := os.Getenv("DATABASE_URL")
	secret := os.Getenv("GITHUB_WEBHOOK_SECRET")
	if dbURL == "" || secret == "" {
		return errors.New("DATABASE_URL and GITHUB_WEBHOOK_SECRET must be set (see .env.example)")
	}
	checkInterval, err := time.ParseDuration(envOr("AUSPEX_CHECK_INTERVAL", "60s"))
	if err != nil {
		return fmt.Errorf("AUSPEX_CHECK_INTERVAL: %w", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	db, err := store.Open(ctx, dbURL)
	if err != nil {
		return err
	}
	defer db.Close()

	rollouts, err := argo.New(os.Getenv("AUSPEX_KUBE_CONTEXT"))
	if err != nil {
		return err
	}

	github := &ingest.GitHub{
		DB:               db,
		Secret:           []byte(secret),
		DefaultNamespace: envOr("AUSPEX_NAMESPACE", "otel-demo"),
		Log:              log,
	}
	runner := &watch.Runner{
		DB:       db,
		Rollouts: rollouts,
		Metrics:  prom.New(envOr("PROMETHEUS_URL", "http://localhost:9090")),
		Exec: &executor.Executor{DB: db, Argo: rollouts, Replica: replica, Log: log,
			Flags: flagd.New(envOr("FLAGD_UI_URL", "http://localhost:8080/feature"))},
		Replica:    replica,
		Log:        log,
		Config:     watch.Config{CheckInterval: checkInterval, LeaseTTL: lease.DefaultTTL},
		GitHubRepo: os.Getenv("AUSPEX_GITHUB_REPO"),
	}
	var tickets *linear.Client
	if key := os.Getenv("LINEAR_API_KEY"); key != "" {
		tickets = linear.New(key, os.Getenv("LINEAR_TEAM_ID"), os.Getenv("AUSPEX_GITHUB_REPO"))
		if os.Getenv("LINEAR_TEAM_ID") != "" {
			runner.Exec.Tickets = tickets // file bugs; without a team, only get_ticket
		}
	}
	log.Info("linear", "get_ticket", tickets != nil, "file_bugs", runner.Exec.Tickets != nil)
	metrics := runner.Metrics.(*prom.Client)
	if inv := newInvestigator(log, db, metrics, tickets); inv != nil {
		runner.Agent = inv
	}
	clicks, slackHTTP := setupSlack(log, db, runner.Exec)
	if fp := os.Getenv("AUSPEX_FAILPOINT"); fp != "" {
		// Chaos testing only: die at this point of a step, like a crash.
		log.Warn("failpoint armed", "failpoint", fp)
		runner.Failpoint = func(name string) bool {
			if name == fp {
				log.Error("failpoint reached: exiting", "failpoint", name)
				os.Exit(3)
			}
			return false
		}
	}
	heartbeat := &lease.Heartbeat{
		DB: db, Replica: replica, TTL: lease.DefaultTTL, Interval: lease.DefaultRenew, Log: log,
	}

	srv := &http.Server{
		Addr:              addr,
		Handler:           newMux(replica, github, slackHTTP),
		ReadHeaderTimeout: 5 * time.Second,
	}

	var wg sync.WaitGroup
	wg.Go(func() { runner.Run(ctx) })
	wg.Go(func() { heartbeat.Run(ctx) })
	if clicks != nil { // Socket Mode
		wg.Go(func() {
			if err := clicks.RunSocketMode(ctx, os.Getenv("SLACK_BOT_TOKEN"), os.Getenv("SLACK_APP_TOKEN")); err != nil && ctx.Err() == nil {
				log.Error("slack socket mode stopped", "err", err)
			}
		})
	}
	go func() {
		log.Info("listening", "addr", addr, "version", version)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("server failed", "err", err)
			stop()
		}
	}()

	<-ctx.Done()
	log.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err = srv.Shutdown(shutdownCtx)
	wg.Wait()
	// Hand our watches back now instead of making the others wait 15 s.
	if n, rerr := lease.Release(shutdownCtx, db, replica); rerr != nil {
		log.Warn("releasing leases failed; they will expire", "err", rerr)
	} else {
		log.Info("released leases", "count", n)
	}
	return err
}

func newMux(replica string, github, slack http.Handler) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"status":"ok","replica":%q,"version":%q}`+"\n", replica, version)
	})
	if github != nil {
		mux.Handle("POST /webhooks/github", github)
	}
	if slack != nil {
		mux.Handle("POST /webhooks/slack", slack)
	}
	return mux
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// newInvestigator builds the AI investigator, or returns nil (statistics-only
// verdicts) when AUSPEX_AGENT is "off", or "auto" (the default) without
// ANTHROPIC_API_KEY / ANTHROPIC_AUTH_TOKEN. "on" also uses an `ant auth login`
// profile.
func newInvestigator(log *slog.Logger, db *pgxpool.Pool, metrics *prom.Client, tickets *linear.Client) *agent.Investigator {
	mode := envOr("AUSPEX_AGENT", "auto")
	hasKey := os.Getenv("ANTHROPIC_API_KEY") != "" || os.Getenv("ANTHROPIC_AUTH_TOKEN") != ""
	if mode == "off" || (mode == "auto" && !hasKey) {
		log.Info("AI investigation off: paused canaries get statistics-only verdicts", "AUSPEX_AGENT", mode)
		return nil
	}
	client := anthropic.NewClient()
	b := agent.Backends{
		Metrics: metrics,
		Traces:  jaeger.New(envOr("JAEGER_URL", "http://localhost:8080/jaeger/ui")),
		Deploys: agent.DBDeploys{DB: db},
	}
	if repo := os.Getenv("AUSPEX_GITHUB_REPO"); repo != "" {
		b.Code = github.New(repo, os.Getenv("GITHUB_TOKEN"))
	}
	if dir := os.Getenv("AUSPEX_PR_DIR"); dir != "" {
		b.Code = github.LocalPRs{Dir: dir} // local scenario PRs (week 9) instead of GitHub
	}
	if tickets != nil {
		b.Tickets = tickets
	}
	log.Info("AI investigation on", "model", agent.DefaultModel, "ambiguous_model", agent.AmbiguousModel,
		"github_repo", os.Getenv("AUSPEX_GITHUB_REPO"), "pr_dir", os.Getenv("AUSPEX_PR_DIR"))
	return &agent.Investigator{Messages: &client.Beta.Messages, Backends: b, Log: log}
}

// setupSlack configures posting (SLACK_BOT_TOKEN + SLACK_CHANNEL) and click
// handling: Socket Mode when SLACK_APP_TOKEN is set, and the signed HTTP
// endpoint POST /webhooks/slack when SLACK_SIGNING_SECRET is set (that one
// also works without a bot token, e.g. with `make click`). Without a bot
// token verdicts are saved but not posted.
func setupSlack(log *slog.Logger, db *pgxpool.Pool, exec *executor.Executor) (*slackbot.Clicks, http.Handler) {
	bot, channel := os.Getenv("SLACK_BOT_TOKEN"), os.Getenv("SLACK_CHANNEL")
	posting := bot != "" && channel != ""
	if posting {
		exec.Slack = slackbot.NewClient(bot, channel)
	}
	approvers := map[string]bool{}
	for _, id := range strings.Split(os.Getenv("AUSPEX_SLACK_APPROVERS"), ",") {
		if id = strings.TrimSpace(id); id != "" {
			approvers[id] = true
		}
	}
	clicks := &slackbot.Clicks{DB: db, Approvers: approvers, Log: log}
	var h http.Handler
	if secret := os.Getenv("SLACK_SIGNING_SECRET"); secret != "" {
		h = &slackbot.HTTP{Clicks: clicks, SigningSecret: secret}
	}
	socket := posting && os.Getenv("SLACK_APP_TOKEN") != ""
	if !posting && h == nil {
		log.Info("slack off: verdicts are saved but not posted (set SLACK_BOT_TOKEN and SLACK_CHANNEL)")
		return nil, nil
	}
	if len(approvers) == 0 {
		log.Warn("AUSPEX_SLACK_APPROVERS is empty: nobody can approve a rollback")
	}
	log.Info("slack on", "posting", posting, "channel", channel, "approvers", len(approvers),
		"socket_mode", socket, "http_endpoint", h != nil)
	if !socket {
		return nil, h
	}
	return clicks, h
}

func hostname() string {
	h, err := os.Hostname()
	if err != nil {
		return "unknown"
	}
	return h
}
