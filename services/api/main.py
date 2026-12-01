"""
FleetFlow — API Service
------------------------
FastAPI application exposing:
  - REST endpoints for fleet data, analytics, and alerts
  - Server-Sent Events (SSE) stream for real-time dashboard updates
  - WebSocket endpoint for live telemetry per vehicle

Performance notes:
  - Redis is the primary source for live/latest data (sub-ms reads)
  - PostgreSQL for historical queries and analytics aggregations
  - asyncpg for fully async DB access (no connection blocking)
"""

import asyncio
import json
import logging
import os
import time
from contextlib import asynccontextmanager
from typing import AsyncGenerator, Optional

import asyncpg
import redis.asyncio as aioredis
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from pydantic import BaseModel

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("api")

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://fleetflow:fleetflow_secret@localhost:5432/fleetflow")
REDIS_URL    = os.getenv("REDIS_URL",    "redis://localhost:6379")
CORS_ORIGINS = os.getenv("CORS_ORIGINS", "http://localhost:3000").split(",")

# ── Application Lifespan ─────────────────────────────────────────────────────

@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.pool  = await asyncpg.create_pool(DATABASE_URL, min_size=5, max_size=20)
    app.state.redis = await aioredis.from_url(REDIS_URL, decode_responses=True)
    logger.info("FleetFlow API ready")
    yield
    await app.state.pool.close()
    await app.state.redis.aclose()


app = FastAPI(
    title="FleetFlow API",
    description="Real-time vehicle telemetry pipeline — Toyota Arene style",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=CORS_ORIGINS,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# ── Helpers ──────────────────────────────────────────────────────────────────

def get_pool(request: Request) -> asyncpg.Pool:
    return request.app.state.pool

def get_redis(request: Request) -> aioredis.Redis:
    return request.app.state.redis


# ── Fleet Overview ────────────────────────────────────────────────────────────

@app.get("/api/fleet/overview", tags=["Fleet"])
async def fleet_overview(request: Request):
    """
    High-level fleet health snapshot.
    Primary source: Redis (live data) + PostgreSQL (counts/aggregates).
    """
    pool  = get_pool(request)
    redis = get_redis(request)

    # Active vehicles from Redis sorted set
    active_ids = await redis.zrangebyscore(
        "vehicles:active", time.time() - 30, "+inf"
    )

    # Fleet-wide stats from DB
    stats = await pool.fetchrow("""
        SELECT
            COUNT(DISTINCT vehicle_id)              AS total_vehicles,
            COUNT(*) FILTER (WHERE NOT acknowledged) AS open_alerts,
            COUNT(*) FILTER (WHERE severity = 'critical' AND NOT acknowledged) AS critical_alerts,
            COUNT(*) FILTER (WHERE severity = 'warning' AND NOT acknowledged)  AS warning_alerts
        FROM alerts
        WHERE created_at > NOW() - INTERVAL '5 minutes'
    """)

    avg_metrics = await pool.fetchrow("""
        SELECT
            AVG(speed_kmh)       AS avg_speed,
            AVG(engine_temp_c)   AS avg_temp,
            AVG(anomaly_score)   AS avg_anomaly
        FROM telemetry
        WHERE ingested_at > NOW() - INTERVAL '1 minute'
    """)

    return {
        "active_vehicles":  len(active_ids),
        "total_vehicles":   stats["total_vehicles"] or 0,
        "open_alerts":      stats["open_alerts"] or 0,
        "critical_alerts":  stats["critical_alerts"] or 0,
        "warning_alerts":   stats["warning_alerts"] or 0,
        "avg_speed_kmh":    round(float(avg_metrics["avg_speed"] or 0), 1),
        "avg_engine_temp":  round(float(avg_metrics["avg_temp"] or 0), 1),
        "avg_anomaly_score":round(float(avg_metrics["avg_anomaly"] or 0), 3),
        "timestamp":        time.time(),
    }


@app.get("/api/fleet/live", tags=["Fleet"])
async def fleet_live(request: Request, limit: int = Query(120, le=500)):
    """
    Latest telemetry for ALL active vehicles from Redis cache.
    Designed for map/grid rendering — returns in <10ms.
    """
    redis    = get_redis(request)
    veh_ids  = await redis.zrangebyscore("vehicles:active", time.time() - 60, "+inf")

    pipeline = redis.pipeline()
    for vid in veh_ids[:limit]:
        pipeline.get(f"vehicle:latest:{vid}")
    results = await pipeline.execute()

    vehicles = []
    for raw in results:
        if raw:
            try:
                vehicles.append(json.loads(raw))
            except json.JSONDecodeError:
                pass

    return {"vehicles": vehicles, "count": len(vehicles), "timestamp": time.time()}


# ── Vehicle Detail ────────────────────────────────────────────────────────────

@app.get("/api/vehicles/{vehicle_id}/telemetry", tags=["Vehicle"])
async def vehicle_telemetry(
    vehicle_id: str,
    request: Request,
    minutes: int = Query(10, le=60),
    limit: int   = Query(200, le=1000),
):
    """Historical telemetry for a specific vehicle (time series for charts)."""
    pool = get_pool(request)
    rows = await pool.fetch("""
        SELECT
            extract(epoch FROM ingested_at) * 1000 AS ts,
            speed_kmh, engine_temp_c, fuel_level_pct,
            rpm, brake_pressure, anomaly_score, lat, lon
        FROM telemetry
        WHERE vehicle_id = $1
          AND ingested_at > NOW() - ($2 || ' minutes')::interval
        ORDER BY ingested_at DESC
        LIMIT $3
    """, vehicle_id, str(minutes), limit)

    if not rows:
        raise HTTPException(404, f"No telemetry found for vehicle {vehicle_id}")

    return {
        "vehicle_id": vehicle_id,
        "data": [dict(r) for r in reversed(rows)],  # oldest first for charting
        "count": len(rows),
    }


@app.get("/api/vehicles/{vehicle_id}/alerts", tags=["Vehicle"])
async def vehicle_alerts(
    vehicle_id: str,
    request: Request,
    hours: int = Query(1, le=24),
    unacked_only: bool = False,
):
    pool = get_pool(request)
    query = """
        SELECT id, alert_type, severity, value, threshold, message,
               acknowledged, created_at
        FROM alerts
        WHERE vehicle_id = $1
          AND created_at > NOW() - ($2 || ' hours')::interval
    """
    params = [vehicle_id, str(hours)]
    if unacked_only:
        query += " AND NOT acknowledged"
    query += " ORDER BY created_at DESC LIMIT 100"

    rows = await pool.fetch(query, *params)
    return {"vehicle_id": vehicle_id, "alerts": [dict(r) for r in rows]}


# ── Analytics ────────────────────────────────────────────────────────────────

@app.get("/api/analytics/fleet-speed", tags=["Analytics"])
async def fleet_speed_histogram(request: Request):
    """Speed distribution across the fleet for the last 5 minutes."""
    pool = get_pool(request)
    rows = await pool.fetch("""
        SELECT
            width_bucket(speed_kmh, 0, 200, 20) AS bucket,
            COUNT(*) AS count,
            (width_bucket(speed_kmh, 0, 200, 20) - 1) * 10 AS speed_min,
            width_bucket(speed_kmh, 0, 200, 20) * 10 AS speed_max
        FROM telemetry
        WHERE ingested_at > NOW() - INTERVAL '5 minutes'
          AND speed_kmh BETWEEN 0 AND 200
        GROUP BY bucket
        ORDER BY bucket
    """)
    return {"histogram": [dict(r) for r in rows]}


@app.get("/api/analytics/region-summary", tags=["Analytics"])
async def region_summary(request: Request):
    """Per-region aggregated metrics."""
    pool = get_pool(request)
    rows = await pool.fetch("""
        SELECT
            v.region,
            COUNT(DISTINCT t.vehicle_id)    AS active_vehicles,
            AVG(t.speed_kmh)               AS avg_speed,
            AVG(t.engine_temp_c)           AS avg_temp,
            COUNT(a.id)                    AS recent_alerts
        FROM vehicles v
        JOIN telemetry t ON t.vehicle_id = v.vehicle_id
        LEFT JOIN alerts a ON a.vehicle_id = v.vehicle_id
            AND a.created_at > NOW() - INTERVAL '5 minutes'
        WHERE t.ingested_at > NOW() - INTERVAL '5 minutes'
        GROUP BY v.region
        ORDER BY active_vehicles DESC
    """)
    return {"regions": [dict(r) for r in rows]}


@app.get("/api/analytics/anomaly-timeline", tags=["Analytics"])
async def anomaly_timeline(request: Request, vehicle_id: Optional[str] = None):
    """Anomaly score over time (useful for the main chart)."""
    pool = get_pool(request)

    if vehicle_id:
        rows = await pool.fetch("""
            SELECT
                date_trunc('minute', ingested_at) AS minute,
                AVG(anomaly_score) AS avg_score,
                MAX(anomaly_score) AS max_score
            FROM telemetry
            WHERE vehicle_id = $1
              AND ingested_at > NOW() - INTERVAL '30 minutes'
            GROUP BY minute
            ORDER BY minute
        """, vehicle_id)
    else:
        rows = await pool.fetch("""
            SELECT
                date_trunc('minute', ingested_at) AS minute,
                AVG(anomaly_score) AS avg_score,
                MAX(anomaly_score) AS max_score,
                COUNT(*) AS sample_count
            FROM telemetry
            WHERE ingested_at > NOW() - INTERVAL '30 minutes'
            GROUP BY minute
            ORDER BY minute
        """)

    return {"timeline": [dict(r) for r in rows]}


# ── Recent Alerts ─────────────────────────────────────────────────────────────

@app.get("/api/alerts/recent", tags=["Alerts"])
async def recent_alerts(
    request: Request,
    limit: int  = Query(50, le=200),
    severity: Optional[str] = None,
):
    pool  = get_pool(request)
    query = """
        SELECT id, vehicle_id, alert_type, severity, value, threshold,
               message, acknowledged, created_at
        FROM alerts
        WHERE created_at > NOW() - INTERVAL '1 hour'
    """
    params = []
    if severity:
        query += f" AND severity = ${len(params)+1}"
        params.append(severity)
    query += f" ORDER BY created_at DESC LIMIT ${len(params)+1}"
    params.append(limit)

    rows = await pool.fetch(query, *params)
    return {"alerts": [dict(r) for r in rows], "count": len(rows)}


@app.post("/api/alerts/{alert_id}/acknowledge", tags=["Alerts"])
async def acknowledge_alert(alert_id: int, request: Request):
    pool = get_pool(request)
    result = await pool.execute(
        "UPDATE alerts SET acknowledged = TRUE WHERE id = $1", alert_id
    )
    if result == "UPDATE 0":
        raise HTTPException(404, f"Alert {alert_id} not found")
    return {"acknowledged": True, "alert_id": alert_id}


# ── Server-Sent Events Stream ────────────────────────────────────────────────

async def live_event_generator(request: Request) -> AsyncGenerator[str, None]:
    """
    SSE stream: pushes fleet snapshot every 1 second.
    Client reconnects automatically on disconnect (SSE spec).
    Redis-first: avoids DB polling on the hot path.
    """
    redis = get_redis(request)

    while True:
        if await request.is_disconnected():
            break

        try:
            # Fetch active vehicles from Redis
            veh_ids = await redis.zrangebyscore(
                "vehicles:active", time.time() - 30, "+inf"
            )

            pipeline = redis.pipeline()
            for vid in veh_ids[:120]:
                pipeline.get(f"vehicle:latest:{vid}")
            results = await pipeline.execute()

            vehicles = []
            for raw in results:
                if raw:
                    try:
                        vehicles.append(json.loads(raw))
                    except json.JSONDecodeError:
                        pass

            # Emit SSE event
            data = json.dumps({
                "vehicles": vehicles,
                "count":    len(vehicles),
                "ts":       time.time(),
            })
            yield f"data: {data}\n\n"

        except Exception as e:
            logger.warning(f"SSE error: {e}")
            yield f"data: {json.dumps({'error': str(e)})}\n\n"

        await asyncio.sleep(1)


@app.get("/api/stream/live", tags=["Streaming"])
async def live_stream(request: Request):
    """
    Server-Sent Events endpoint for real-time dashboard.
    Dashboard connects once; server pushes fleet state every second.
    """
    return StreamingResponse(
        live_event_generator(request),
        media_type="text/event-stream",
        headers={
            "Cache-Control":    "no-cache",
            "X-Accel-Buffering": "no",  # disable nginx buffering
        },
    )


# ── Health ────────────────────────────────────────────────────────────────────

@app.get("/health", tags=["Ops"])
async def health(request: Request):
    redis = get_redis(request)
    pool  = get_pool(request)
    try:
        await redis.ping()
        await pool.fetchval("SELECT 1")
        return {"status": "healthy", "timestamp": time.time()}
    except Exception as e:
        raise HTTPException(503, f"Unhealthy: {e}")
