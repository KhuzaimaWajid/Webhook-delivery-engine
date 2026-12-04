-- Webhook delivery engine schema.
--
-- PostgreSQL is both the system of record and the work queue:
--   events      one row per accepted event (stored once)
--   deliveries  one row per (event, subscribed endpoint); unfinished rows ARE the queue
--   delivery_attempts  append-only history of every attempt, for debugging and replay
--
-- All scheduling uses the database clock (now()), so clock skew between worker
-- machines cannot make a job run early or late.

CREATE TABLE tenants (
    id            UUID        PRIMARY KEY,
    name          TEXT        NOT NULL,
    -- SHA-256 of the API key. API keys are 32 random bytes, so a fast hash is
    -- enough (no brute-force risk) and it can be looked up through an index.
    api_key_hash  TEXT        NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT tenants_api_key_hash_uk UNIQUE (api_key_hash)
);

CREATE TABLE endpoints (
    id                          UUID        PRIMARY KEY,
    tenant_id                   UUID        NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    url                         TEXT        NOT NULL,
    -- Signing secrets ("whsec_" + base64). During a rotation both the new and the
    -- previous secret sign every request, so receivers can switch with no downtime.
    secret                      TEXT        NOT NULL,
    previous_secret             TEXT,
    previous_secret_expires_at  TIMESTAMPTZ,
    -- Empty array = subscribed to every event type.
    event_types                 TEXT[]      NOT NULL DEFAULT '{}',
    status                      TEXT        NOT NULL DEFAULT 'ACTIVE',
    -- Circuit breaker state. Closed: consecutive_failures < threshold.
    -- Open: threshold reached and paused_until in the future.
    -- Half-open: threshold reached and paused_until in the past (one probe allowed).
    consecutive_failures        INTEGER     NOT NULL DEFAULT 0,
    paused_until                TIMESTAMPTZ,
    created_at                  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at                  TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT endpoints_status_ck CHECK (status IN ('ACTIVE', 'DISABLED'))
);

CREATE INDEX endpoints_tenant_idx ON endpoints (tenant_id);

CREATE TABLE events (
    id               UUID        PRIMARY KEY,
    tenant_id        UUID        NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    type             TEXT        NOT NULL,
    payload          JSONB       NOT NULL,
    -- Same key twice from the same tenant = same event, never a duplicate.
    idempotency_key  TEXT        NOT NULL,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT events_idempotency_uk UNIQUE (tenant_id, idempotency_key)
);

CREATE TABLE deliveries (
    id                UUID        PRIMARY KEY,
    event_id          UUID        NOT NULL REFERENCES events (id) ON DELETE CASCADE,
    endpoint_id       UUID        NOT NULL REFERENCES endpoints (id) ON DELETE CASCADE,
    -- PENDING -> IN_FLIGHT -> DELIVERED | PENDING (retry) | DEAD (dead-letter)
    status            TEXT        NOT NULL DEFAULT 'PENDING',
    -- Incremented when a worker claims the row, so attempts that die with a
    -- crashed worker still count toward the limit (no infinite crash loops).
    attempt_count     INTEGER     NOT NULL DEFAULT 0,
    -- PENDING: when the row becomes due.
    -- IN_FLIGHT: equal to locked_until, so a crashed worker's row becomes due
    -- again by itself once the lease runs out.
    next_attempt_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    locked_by         TEXT,
    locked_until      TIMESTAMPTZ,
    -- Fencing token: a new random value on every claim. A worker may only record
    -- a result while the row still carries its token.
    lease_token       UUID,
    last_http_status  INTEGER,
    last_error        TEXT,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    delivered_at      TIMESTAMPTZ,
    dead_at           TIMESTAMPTZ,
    CONSTRAINT deliveries_status_ck CHECK (status IN ('PENDING', 'IN_FLIGHT', 'DELIVERED', 'DEAD')),
    CONSTRAINT deliveries_event_endpoint_uk UNIQUE (event_id, endpoint_id)
);

-- The queue index. Claiming walks endpoints and, for each one, reads its oldest
-- due rows from this index. It is partial, so finished rows (most of the table
-- over time) never make it bigger or slower.
CREATE INDEX deliveries_due_idx
    ON deliveries (endpoint_id, next_attempt_at)
    WHERE status IN ('PENDING', 'IN_FLIGHT');

-- Used to count how many deliveries an endpoint has in flight (the per-endpoint
-- concurrency cap) without scanning that endpoint's whole backlog.
CREATE INDEX deliveries_in_flight_idx
    ON deliveries (endpoint_id, locked_until)
    WHERE status = 'IN_FLIGHT';

CREATE INDEX deliveries_dead_idx
    ON deliveries (dead_at)
    WHERE status = 'DEAD';

-- deliveries is a queue table: every row is updated several times and then
-- leaves the partial indexes. Vacuum it far more often than the default 20%
-- so dead index entries don't slow down claiming.
ALTER TABLE deliveries SET (
    autovacuum_vacuum_scale_factor = 0.02,
    autovacuum_analyze_scale_factor = 0.02
);

CREATE TABLE delivery_attempts (
    id              BIGINT      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    delivery_id     UUID        NOT NULL REFERENCES deliveries (id) ON DELETE CASCADE,
    attempt_number  INTEGER     NOT NULL,
    worker_id       TEXT,
    http_status     INTEGER,
    latency_ms      INTEGER,
    error           TEXT,
    attempted_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX delivery_attempts_delivery_idx ON delivery_attempts (delivery_id, attempted_at);
