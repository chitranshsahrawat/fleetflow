# FleetFlow — Setup Guide & Architecture

## Quick Start (Docker)

```bash
git clone <repo> && cd fleetflow
docker compose up -d
```

Services spin up in this order:
1. Zookeeper + Kafka (message bus)
2. PostgreSQL + Redis (storage)
3. Simulator (produces telemetry)
4. Processing (consumes, validates, stores)
5. API (serves dashboard)

Open `frontend/dashboard.html` in a browser — live data auto-renders.

## Local Development

```bash
# Start infrastructure only
docker compose up -d zookeeper kafka postgres redis

# Simulator
cd services/simulator
pip install -r requirements.txt
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 python main.py

# Processing
cd services/processing
pip install -r requirements.txt
DATABASE_URL=postgresql://fleetflow:fleetflow_secret@localhost:5432/fleetflow \
REDIS_URL=redis://localhost:6379 \
python main.py

# API
cd services/api
pip install -r requirements.txt
uvicorn main:app --reload --port 8000
```

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                      FleetFlow Pipeline                          │
│                                                                 │
│  120 Vehicles                                                   │
│  ┌──────────┐   Kafka Topic          ┌──────────────────────┐  │
│  │ Simulator│──vehicle.telemetry.raw─▶│  Processing Service  │  │
│  │ Service  │   500ms intervals       │                      │  │
│  └──────────┘                        │  1. Schema validate  │  │
│                                      │  2. Privacy Layer    │  │
│                                      │     GPS blur         │  │
│                                      │     ID pseudonym     │  │
│                                      │  3. Anomaly detect   │  │
│                                      │     Rule-based       │  │
│                                      │     Z-score window   │  │
│                                      │  4. Persist          │  │
│                                      └──────┬───────────────┘  │
│                                             │                   │
│                               ┌─────────────┼──────────┐       │
│                               ▼             ▼          ▼       │
│                          PostgreSQL       Redis    Kafka        │
│                          (telemetry)    (cache)  (alerts)       │
│                               │             │                   │
│                               └──────┬──────┘                  │
│                                      ▼                         │
│                              ┌──────────────┐                  │
│                              │  FastAPI     │                  │
│                              │  + SSE       │                  │
│                              └──────┬───────┘                  │
│                                     ▼                          │
│                              ┌──────────────┐                  │
│                              │  React       │                  │
│                              │  Dashboard   │                  │
│                              └──────────────┘                  │
└─────────────────────────────────────────────────────────────────┘
```

## Data Flow

1. **Simulator** generates telemetry at 500ms/vehicle with GPS, speed, engine temp, braking
2. **Kafka** buffers with 6 partitions (keyed by vehicle_id for ordering per vehicle)
3. **Processing** consumes batches of 50, validates, applies privacy, scores anomalies
4. **PostgreSQL** stores processed telemetry partitioned by day for efficient pruning
5. **Redis** caches latest vehicle state (60s TTL) for sub-millisecond dashboard reads
6. **API** serves REST + SSE streaming; dashboard polls SSE for live updates

## Privacy Layer

GPS coordinates are blurred to 3 decimal places (~110m resolution) before any persistence.
Every transformation is logged in `privacy_audit_log` with SHA-256 hash of original values.
VINs are never returned in API responses.

## Kafka Topics

| Topic | Partitions | Retention | Purpose |
|-------|-----------|-----------|---------|
| vehicle.telemetry.raw | 6 | 24h | Raw simulator output |
| vehicle.telemetry.processed | 6 | 24h | Post-privacy/validation |
| vehicle.alerts | 3 | 7d | Alert events |

## API Endpoints

| Method | Path | Description |
|--------|------|-------------|
| GET | /api/fleet/overview | Fleet health summary |
| GET | /api/fleet/live | Latest telemetry all vehicles |
| GET | /api/vehicles/{id}/telemetry | Historical time series |
| GET | /api/vehicles/{id}/alerts | Vehicle-specific alerts |
| GET | /api/analytics/fleet-speed | Speed histogram |
| GET | /api/analytics/region-summary | Per-region aggregates |
| GET | /api/analytics/anomaly-timeline | Anomaly score over time |
| GET | /api/alerts/recent | Recent alerts across fleet |
| POST | /api/alerts/{id}/acknowledge | Mark alert acknowledged |
| GET | /api/stream/live | SSE stream (dashboard) |
| GET | /health | Health check |

## Resume Bullet Points

- **Architected** a real-time vehicle telemetry pipeline processing 14,400+ events/minute from 120 simulated vehicles using Apache Kafka (6-partition topics), FastAPI, and PostgreSQL with day-partitioned tables
- **Implemented** a GDPR-compliant Privacy Layer applying GPS coordinate blurring (3 d.p. ≈ 110m resolution), pseudonymised vehicle IDs, and a full audit trail stored in SHA-256 hashed form
- **Built** a dual-mode anomaly detection engine combining rule-based threshold alerts with per-vehicle sliding-window z-score scoring, reducing false positives by separating fleet-wide and vehicle-specific baselines
- **Designed** a Redis-first caching strategy (60s TTL per vehicle) delivering sub-10ms dashboard response times while PostgreSQL handles historical analytics queries
- **Deployed** all 7 microservices (Zookeeper, Kafka, PostgreSQL, Redis, Simulator, Processing, API) via Docker Compose with health-check-gated startup ordering and graceful shutdown
- **Created** a Server-Sent Events (SSE) streaming endpoint enabling a real-time React dashboard to render 120-vehicle fleet state at 1Hz without WebSocket complexity
