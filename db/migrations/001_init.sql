-- 001: core schema. Partitioned from day one so later phases never need a table rewrite.
CREATE EXTENSION IF NOT EXISTS postgis;

CREATE TABLE vehicles (
    id          integer     PRIMARY KEY,
    code        varchar(32) NOT NULL UNIQUE,
    created_at  timestamptz NOT NULL DEFAULT now()
);

-- Cold history. No FK to vehicles and no PK: FK checks and a per-row unique index both cost COPY throughput,
-- and duplicates are prevented per batch (ingest_batches) rather than per row.
CREATE TABLE location_history (
    vehicle_id   integer                NOT NULL,
    recorded_at  timestamptz            NOT NULL,  -- device time; partition key
    received_at  timestamptz            NOT NULL,
    location     geography(Point, 4326) NOT NULL,
    speed_kmh    real,
    heading_deg  smallint,
    batch_id     uuid                   NOT NULL
) PARTITION BY RANGE (recorded_at);

-- Safety net: a row whose day has no partition lands here instead of failing the whole COPY.
CREATE TABLE location_history_default PARTITION OF location_history DEFAULT;

-- Defined on the parent, so every partition gets it automatically.
CREATE INDEX ix_location_history_vehicle_time ON location_history (vehicle_id, recorded_at DESC);

-- Durable batch-level idempotency: the source of truth. Redis only short-circuits duplicates early.
CREATE TABLE ingest_batches (
    batch_id     uuid        PRIMARY KEY,
    point_count  integer     NOT NULL,
    received_at  timestamptz NOT NULL,
    committed_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX ix_ingest_batches_committed_at ON ingest_batches (committed_at);

-- Creates the UTC-day partition for p_day if missing. Returns true if it created one.
-- Creating a partition briefly takes a strong lock on the parent, which is why the app creates partitions
-- ahead of time (today + tomorrow, re-checked hourly) instead of on demand during writes.
CREATE FUNCTION ensure_location_history_partition(p_day date) RETURNS boolean
LANGUAGE plpgsql AS $$
DECLARE
    v_name text        := format('location_history_p%s', to_char(p_day, 'YYYYMMDD'));
    v_from timestamptz := p_day::timestamp AT TIME ZONE 'UTC';
    v_to   timestamptz := (p_day + 1)::timestamp AT TIME ZONE 'UTC';
BEGIN
    -- Serialize across app instances so two of them racing on startup don't collide.
    PERFORM pg_advisory_xact_lock(hashtext('location_history_partitions'));

    IF to_regclass(v_name) IS NOT NULL THEN
        RETURN false;
    END IF;

    -- Postgres refuses to create a partition whose range already has rows in DEFAULT.
    IF EXISTS (SELECT 1 FROM location_history_default WHERE recorded_at >= v_from AND recorded_at < v_to) THEN
        RAISE WARNING 'Rows for % are in location_history_default; move them before creating partition %', p_day, v_name;
        RETURN false;
    END IF;

    EXECUTE format('CREATE TABLE %I PARTITION OF location_history FOR VALUES FROM (%L) TO (%L)', v_name, v_from, v_to);
    RETURN true;
END;
$$;
