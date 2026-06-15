-- Auspex schema v1: the six tables from the design doc (page 4–5).
-- The watches row is the single source of truth for each deploy watch.

-- Drops duplicate GitHub and Slack deliveries.
CREATE TABLE webhook_deliveries (
    delivery_id text        PRIMARY KEY,
    source      text        NOT NULL CHECK (source IN ('github', 'slack')),
    event       text        NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now()
);

-- One row per deploy: where it is in the workflow and who owns it.
CREATE TABLE watches (
    id                   bigserial   PRIMARY KEY,
    service              text        NOT NULL,
    namespace            text        NOT NULL,
    rollout              text        NOT NULL,
    pr                   integer,
    sha                  text        NOT NULL,
    github_deployment_id bigint      UNIQUE,
    state                text        NOT NULL DEFAULT 'received' CHECK (state IN (
                             'received', 'gathering_context', 'watching', 'healthy',
                             'paused', 'investigating', 'awaiting_approval',
                             'rolled_back', 'flag_off', 'superseded')),
    state_changed_at     timestamptz NOT NULL DEFAULT now(),
    next_run_at          timestamptz NOT NULL DEFAULT now(),
    attempts             integer     NOT NULL DEFAULT 0,  -- failed tries of the current step
    last_error           text,
    stable_hash          text,       -- Argo pod-template hash of the stable version
    canary_hash          text,       -- ... and of the canary this watch is about
    -- Leases and fencing (used from week 5).
    owner_replica        text,
    lease_expires_at     timestamptz,
    fencing_token        bigint      NOT NULL DEFAULT 0,
    created_at           timestamptz NOT NULL DEFAULT now()
);

-- The job queue: watches that still have work to do, by when it is due.
CREATE INDEX watches_due ON watches (next_run_at)
    WHERE state NOT IN ('healthy', 'rolled_back', 'flag_off', 'superseded');

-- Each 60-second canary vs stable comparison (week 4).
CREATE TABLE checks (
    id              bigserial   PRIMARY KEY,
    watch_id        bigint      NOT NULL REFERENCES watches (id),
    at              timestamptz NOT NULL DEFAULT now(),
    stable_requests bigint,
    stable_errors   bigint,
    canary_requests bigint,
    canary_errors   bigint,
    stable_p95_ms   double precision,
    canary_p95_ms   double precision,
    p_values        jsonb,
    worse           boolean     NOT NULL,
    details         jsonb
);
CREATE INDEX checks_watch ON checks (watch_id, at);

-- The AI agent's output (week 7).
CREATE TABLE verdicts (
    id          bigserial   PRIMARY KEY,
    watch_id    bigint      NOT NULL REFERENCES watches (id),
    verdict     text        NOT NULL,
    cause_pr    integer,
    cause_file  text,
    confidence  text,
    evidence    jsonb       NOT NULL DEFAULT '[]',
    model       text,
    cost_usd    numeric(10, 6),
    created_at  timestamptz NOT NULL DEFAULT now()
);

-- Actions waiting to be sent, written in the same transaction as the state change (week 6).
CREATE TABLE outbox (
    id              bigserial   PRIMARY KEY,
    watch_id        bigint      NOT NULL REFERENCES watches (id),
    action          text        NOT NULL,
    payload         jsonb       NOT NULL DEFAULT '{}',
    idempotency_key text        NOT NULL UNIQUE,
    fencing_token   bigint      NOT NULL,
    status          text        NOT NULL DEFAULT 'pending'
                                CHECK (status IN ('pending', 'sent', 'failed', 'fenced')),
    attempts        integer     NOT NULL DEFAULT 0,
    created_at      timestamptz NOT NULL DEFAULT now(),
    sent_at         timestamptz
);
CREATE INDEX outbox_pending ON outbox (created_at) WHERE status = 'pending';

-- Append-only history of every decision and click.
CREATE TABLE audit_log (
    id            bigserial   PRIMARY KEY,
    watch_id      bigint      REFERENCES watches (id),
    event         text        NOT NULL,
    actor         text        NOT NULL,
    fencing_token bigint,
    details       jsonb       NOT NULL DEFAULT '{}',
    at            timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX audit_log_watch ON audit_log (watch_id, id);

CREATE FUNCTION audit_log_is_append_only() RETURNS trigger AS $$
BEGIN
    RAISE EXCEPTION 'audit_log is append-only';
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER audit_log_append_only
    BEFORE UPDATE OR DELETE ON audit_log
    FOR EACH ROW EXECUTE FUNCTION audit_log_is_append_only();
