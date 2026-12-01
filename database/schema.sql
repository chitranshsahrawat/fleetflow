-- ─────────────────────────────────────────────────────────────────────────────
-- FleetFlow Database Schema
-- Designed for high-write telemetry workloads with efficient analytical queries.
-- Uses table partitioning on ingested_at for time-range pruning at scale.
-- ─────────────────────────────────────────────────────────────────────────────

CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS "pg_trgm";  -- for fuzzy vehicle ID search

-- ── Vehicles Registry ────────────────────────────────────────────────────────
-- Source of truth for all registered fleet vehicles.

CREATE TABLE vehicles (
    id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    vehicle_id      VARCHAR(20) UNIQUE NOT NULL,   -- internal identifier e.g. "VH-0042"
    make            VARCHAR(50) NOT NULL,
    model           VARCHAR(50) NOT NULL,
    year            SMALLINT NOT NULL,
    vin             VARCHAR(17) UNIQUE,             -- masked in API responses (privacy)
    region          VARCHAR(50) NOT NULL,           -- operational zone
    status          VARCHAR(20) DEFAULT 'active' CHECK (status IN ('active','inactive','maintenance')),
    registered_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    metadata        JSONB DEFAULT '{}'::jsonb
);

CREATE INDEX idx_vehicles_region   ON vehicles (region);
CREATE INDEX idx_vehicles_status   ON vehicles (status);

-- ── Telemetry (partitioned by day) ──────────────────────────────────────────
-- High-frequency writes (~120 vehicles × 2/sec = ~14,400 rows/min).
-- Partitioned by ingested_at so old partitions can be dropped cheaply.

CREATE TABLE telemetry (
    id                  BIGSERIAL,
    vehicle_id          VARCHAR(20) NOT NULL,
    -- GPS: coordinates are BLURRED (privacy layer rounds to 3 decimal places)
    lat                 DOUBLE PRECISION,
    lon                 DOUBLE PRECISION,
    speed_kmh           FLOAT NOT NULL,
    engine_temp_c       FLOAT NOT NULL,
    fuel_level_pct      FLOAT,
    battery_voltage     FLOAT,
    rpm                 INTEGER,
    odometer_km         FLOAT,
    brake_pressure      FLOAT,
    -- Processed quality flags
    is_valid            BOOLEAN DEFAULT TRUE,
    anomaly_score       FLOAT DEFAULT 0.0,          -- 0..1, higher = more anomalous
    -- Anonymization audit
    privacy_applied     BOOLEAN DEFAULT FALSE,
    -- Timing
    vehicle_timestamp   TIMESTAMPTZ NOT NULL,       -- time at vehicle (may drift)
    ingested_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (id, ingested_at)
) PARTITION BY RANGE (ingested_at);

-- Create today's partition automatically; in production a cron job handles this
CREATE TABLE telemetry_default PARTITION OF telemetry DEFAULT;

-- Indexes tuned for common query patterns
CREATE INDEX idx_tel_vehicle_time    ON telemetry (vehicle_id, ingested_at DESC);
CREATE INDEX idx_tel_anomaly         ON telemetry (anomaly_score DESC) WHERE anomaly_score > 0.7;
CREATE INDEX idx_tel_ingested        ON telemetry (ingested_at DESC);

-- ── Alerts ───────────────────────────────────────────────────────────────────

CREATE TABLE alerts (
    id              BIGSERIAL PRIMARY KEY,
    vehicle_id      VARCHAR(20) NOT NULL,
    alert_type      VARCHAR(50) NOT NULL,          -- e.g. 'ENGINE_OVERHEAT', 'HARD_BRAKE'
    severity        VARCHAR(10) NOT NULL CHECK (severity IN ('warning','critical')),
    value           FLOAT,                          -- triggering metric value
    threshold       FLOAT,                          -- threshold that was breached
    message         TEXT,
    acknowledged    BOOLEAN DEFAULT FALSE,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_alerts_vehicle     ON alerts (vehicle_id, created_at DESC);
CREATE INDEX idx_alerts_severity    ON alerts (severity, created_at DESC);
CREATE INDEX idx_alerts_unacked     ON alerts (acknowledged, created_at DESC) WHERE NOT acknowledged;

-- ── Aggregated Metrics (materialized per vehicle per minute) ─────────────────
-- Pre-aggregated to avoid scanning raw telemetry for dashboard queries.

CREATE TABLE vehicle_metrics_minutely (
    vehicle_id          VARCHAR(20) NOT NULL,
    bucket              TIMESTAMPTZ NOT NULL,       -- truncated to minute
    avg_speed_kmh       FLOAT,
    max_speed_kmh       FLOAT,
    avg_engine_temp_c   FLOAT,
    max_engine_temp_c   FLOAT,
    avg_fuel_level_pct  FLOAT,
    sample_count        INTEGER,
    alert_count         INTEGER DEFAULT 0,
    PRIMARY KEY (vehicle_id, bucket)
);

CREATE INDEX idx_metrics_bucket ON vehicle_metrics_minutely (bucket DESC);

-- ── Privacy Audit Log ────────────────────────────────────────────────────────
-- Compliance requirement: every anonymization event must be traceable.

CREATE TABLE privacy_audit_log (
    id              BIGSERIAL PRIMARY KEY,
    telemetry_id    BIGINT,
    action          VARCHAR(50) NOT NULL,          -- e.g. 'GPS_BLUR', 'ID_HASH'
    field_name      VARCHAR(50),
    original_hash   VARCHAR(64),                   -- SHA-256 of original (not stored raw)
    processed_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ── Helper views ─────────────────────────────────────────────────────────────

CREATE VIEW live_fleet_status AS
SELECT
    v.vehicle_id,
    v.region,
    t.lat,
    t.lon,
    t.speed_kmh,
    t.engine_temp_c,
    t.anomaly_score,
    t.ingested_at,
    CASE
        WHEN NOW() - t.ingested_at > INTERVAL '30 seconds' THEN 'offline'
        WHEN t.anomaly_score > 0.8 THEN 'critical'
        WHEN t.anomaly_score > 0.5 THEN 'warning'
        ELSE 'normal'
    END AS status
FROM vehicles v
LEFT JOIN LATERAL (
    SELECT * FROM telemetry
    WHERE vehicle_id = v.vehicle_id
    ORDER BY ingested_at DESC
    LIMIT 1
) t ON TRUE
WHERE v.status = 'active';

-- Seed some vehicles
INSERT INTO vehicles (vehicle_id, make, model, year, region) VALUES
    ('VH-0001', 'Toyota', 'Camry', 2023, 'north'),
    ('VH-0002', 'Tesla', 'Model 3', 2024, 'south'),
    ('VH-0003', 'Ford', 'F-150', 2022, 'east'),
    ('VH-0004', 'BMW', 'iX', 2023, 'west'),
    ('VH-0005', 'Honda', 'Civic', 2023, 'north');
-- Additional vehicles are auto-created by the simulator service
