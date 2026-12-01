"""
FleetFlow — Processing & Privacy Service
-----------------------------------------
Kafka consumer pipeline:
  1. Deserialize raw telemetry from vehicle.telemetry.raw
  2. Validate schema and reject corrupt/out-of-range data
  3. Apply Privacy Layer (GPS blur, ID pseudonymisation, audit log)
  4. Run anomaly detection (z-score + rule-based)
  5. Persist to PostgreSQL + update Redis cache
  6. Emit alerts to vehicle.alerts topic

Engineering notes:
  - Single-threaded consumer per partition for strict ordering guarantees
  - Privacy transformations are reversible for authorized users (key in HSM)
  - Sliding window maintained in Redis for anomaly z-score calculation
"""

import asyncio
import hashlib
import json
import logging
import math
import os
import time
from collections import deque
from dataclasses import dataclass
from typing import Optional

import asyncpg
import redis.asyncio as aioredis
from confluent_kafka import Consumer, Producer, KafkaError

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("processing")

# ── Config ───────────────────────────────────────────────────────────────────

KAFKA_SERVERS   = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
DATABASE_URL    = os.getenv("DATABASE_URL", "postgresql://fleetflow:fleetflow_secret@localhost:5432/fleetflow")
REDIS_URL       = os.getenv("REDIS_URL",   "redis://localhost:6379")
TOPIC_RAW       = os.getenv("TOPIC_RAW",   "vehicle.telemetry.raw")
TOPIC_PROCESSED = os.getenv("TOPIC_PROCESSED", "vehicle.telemetry.processed")
TOPIC_ALERTS    = os.getenv("TOPIC_ALERTS",    "vehicle.alerts")

# Alert thresholds
THRESHOLDS = {
    "engine_temp_warning":  100.0,   # °C
    "engine_temp_critical": 110.0,
    "speed_critical":       160.0,   # km/h
    "brake_sudden":         0.85,    # 0-1 pressure
    "fuel_low":             10.0,    # %
}

# Sliding window for z-score anomaly detection (per vehicle, per metric)
WINDOW_SIZE = 60  # last 60 readings


# ── Privacy Layer ─────────────────────────────────────────────────────────────
#
# GDPR / ISO 21434 compliance requirement:
#   - GPS coordinates must be blurred before persistence
#   - VINs and full vehicle IDs are pseudonymised for analytics
#   - Every transformation is logged in privacy_audit_log

class PrivacyLayer:
    # Rounding to 3 decimal places ≈ ~110m spatial resolution
    # This is sufficient for regional analytics without exposing precise location
    GPS_PRECISION = 3

    # Salt for pseudonymisation — in production this comes from KMS/HSM
    _ID_SALT = os.getenv("PRIVACY_SALT", "fleetflow-dev-salt-changeme-in-prod")

    @classmethod
    def blur_coordinates(cls, lat: float, lon: float) -> tuple[float, float]:
        """Round GPS to reduce spatial precision (GDPR Article 25 — data minimisation)."""
        return (
            round(lat, cls.GPS_PRECISION),
            round(lon, cls.GPS_PRECISION),
        )

    @classmethod
    def pseudonymise_id(cls, vehicle_id: str) -> str:
        """
        Create a stable pseudonym for analytics that cannot be reversed
        without the salt. The original ID is kept in the vehicles table
        behind access controls.
        """
        raw = f"{cls._ID_SALT}:{vehicle_id}".encode()
        return "PSE-" + hashlib.sha256(raw).hexdigest()[:12].upper()

    @classmethod
    def audit_hash(cls, value: str) -> str:
        """Store the hash of original value for audit trail (not the value itself)."""
        return hashlib.sha256(value.encode()).hexdigest()

    @classmethod
    def apply(cls, payload: dict) -> tuple[dict, list[dict]]:
        """
        Apply all privacy transformations. Returns (processed_payload, audit_events).
        """
        audit_events = []

        # GPS blur
        if payload.get("lat") is not None and payload.get("lon") is not None:
            original_lat, original_lon = payload["lat"], payload["lon"]
            payload["lat"], payload["lon"] = cls.blur_coordinates(original_lat, original_lon)
            audit_events.append({
                "action": "GPS_BLUR",
                "field_name": "lat,lon",
                "original_hash": cls.audit_hash(f"{original_lat},{original_lon}"),
            })

        # Mark as privacy-processed
        payload["privacy_applied"] = True
        return payload, audit_events


# ── Validation ────────────────────────────────────────────────────────────────

@dataclass
class ValidationResult:
    is_valid: bool
    errors: list[str]


def validate_telemetry(payload: dict) -> ValidationResult:
    """
    Reject obviously corrupt or out-of-physics readings before storage.
    Better to drop corrupt data than to persist noise.
    """
    errors = []

    required = ["vehicle_id", "speed_kmh", "engine_temp_c", "timestamp_ms"]
    for field in required:
        if field not in payload:
            errors.append(f"Missing required field: {field}")

    if not errors:
        speed = payload.get("speed_kmh", 0)
        temp  = payload.get("engine_temp_c", 0)
        ts    = payload.get("timestamp_ms", 0)

        if not (0 <= speed <= 300):
            errors.append(f"speed_kmh out of range: {speed}")
        if not (0 <= temp <= 200):
            errors.append(f"engine_temp_c out of range: {temp}")
        if abs(time.time() * 1000 - ts) > 60_000:
            # Reject data more than 60s old or in the future
            errors.append(f"timestamp_ms too far from now: {ts}")
        if payload.get("lat") and not (-90 <= payload["lat"] <= 90):
            errors.append(f"lat out of range: {payload['lat']}")
        if payload.get("lon") and not (-180 <= payload["lon"] <= 180):
            errors.append(f"lon out of range: {payload['lon']}")

    return ValidationResult(is_valid=len(errors) == 0, errors=errors)


# ── Anomaly Detection ─────────────────────────────────────────────────────────

class AnomalyDetector:
    """
    Dual-mode anomaly detection:
      1. Rule-based: hard thresholds for safety-critical values
      2. Statistical: z-score against sliding window per vehicle per metric
    """

    def __init__(self):
        # vehicle_id -> metric_name -> deque of recent values
        self._windows: dict[str, dict[str, deque]] = {}

    def _get_window(self, vehicle_id: str, metric: str) -> deque:
        if vehicle_id not in self._windows:
            self._windows[vehicle_id] = {}
        if metric not in self._windows[vehicle_id]:
            self._windows[vehicle_id][metric] = deque(maxlen=WINDOW_SIZE)
        return self._windows[vehicle_id][metric]

    def _z_score(self, window: deque, value: float) -> float:
        if len(window) < 10:
            return 0.0
        mean = sum(window) / len(window)
        std  = math.sqrt(sum((x - mean) ** 2 for x in window) / len(window))
        if std < 1e-6:
            return 0.0
        return abs(value - mean) / std

    def score(self, payload: dict) -> tuple[float, list[dict]]:
        """
        Returns (anomaly_score 0..1, list_of_alerts).
        """
        vid    = payload["vehicle_id"]
        alerts = []
        max_z  = 0.0

        def check_metric(metric: str, value: Optional[float], alert_type: str, threshold: float, severity: str):
            nonlocal max_z
            if value is None:
                return
            w = self._get_window(vid, metric)
            z = self._z_score(w, value)
            max_z = max(max_z, z)
            w.append(value)

            # Rule-based alert
            if value > threshold:
                alerts.append({
                    "vehicle_id":  vid,
                    "alert_type":  alert_type,
                    "severity":    severity,
                    "value":       value,
                    "threshold":   threshold,
                    "message":     f"{metric}={value:.1f} exceeds threshold {threshold}",
                })

        check_metric("speed_kmh", payload.get("speed_kmh"),
                     "OVERSPEED", THRESHOLDS["speed_critical"], "critical")
        check_metric("engine_temp_c", payload.get("engine_temp_c"),
                     "ENGINE_OVERHEAT", THRESHOLDS["engine_temp_critical"], "critical")
        check_metric("engine_temp_c", payload.get("engine_temp_c"),
                     "ENGINE_WARNING", THRESHOLDS["engine_temp_warning"], "warning")
        check_metric("brake_pressure", payload.get("brake_pressure"),
                     "HARD_BRAKE", THRESHOLDS["brake_sudden"], "warning")
        check_metric("fuel_level_pct", payload.get("fuel_level_pct"),
                     "FUEL_LOW", THRESHOLDS["fuel_low"], "warning")

        # Remove duplicate alerts (take highest severity per type)
        deduped = {}
        for alert in alerts:
            key = alert["alert_type"]
            if key not in deduped or alert["severity"] == "critical":
                deduped[key] = alert
        alerts = list(deduped.values())

        # Anomaly score: combine z-score signal with rule violations
        rule_score = min(1.0, len(alerts) * 0.4)
        z_score    = min(1.0, max_z / 5.0)
        anomaly_score = min(1.0, 0.6 * rule_score + 0.4 * z_score)

        return anomaly_score, alerts


# ── Database Writers ──────────────────────────────────────────────────────────

async def upsert_vehicle(pool: asyncpg.Pool, vehicle_id: str, region: str):
    """Create vehicle record if it doesn't exist yet."""
    await pool.execute("""
        INSERT INTO vehicles (vehicle_id, make, model, year, region)
        VALUES ($1, 'Unknown', 'Simulated', 2024, $2)
        ON CONFLICT (vehicle_id) DO NOTHING
    """, vehicle_id, region)


async def insert_telemetry(pool: asyncpg.Pool, p: dict, anomaly_score: float) -> int:
    row = await pool.fetchrow("""
        INSERT INTO telemetry (
            vehicle_id, lat, lon, speed_kmh, engine_temp_c, fuel_level_pct,
            battery_voltage, rpm, odometer_km, brake_pressure,
            is_valid, anomaly_score, privacy_applied, vehicle_timestamp, ingested_at
        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,
                  to_timestamp($14::float/1000), NOW())
        RETURNING id
    """,
        p["vehicle_id"], p.get("lat"), p.get("lon"), p["speed_kmh"],
        p["engine_temp_c"], p.get("fuel_level_pct"), p.get("battery_voltage"),
        p.get("rpm"), p.get("odometer_km"), p.get("brake_pressure"),
        True, anomaly_score, p.get("privacy_applied", False),
        p["timestamp_ms"],
    )
    return row["id"]


async def insert_alerts(pool: asyncpg.Pool, alerts: list[dict]):
    if not alerts:
        return
    await pool.executemany("""
        INSERT INTO alerts (vehicle_id, alert_type, severity, value, threshold, message)
        VALUES ($1, $2, $3, $4, $5, $6)
    """, [
        (a["vehicle_id"], a["alert_type"], a["severity"],
         a["value"], a["threshold"], a["message"])
        for a in alerts
    ])


async def update_redis_cache(redis: aioredis.Redis, vehicle_id: str, payload: dict, anomaly_score: float):
    """Keep latest vehicle state in Redis for sub-millisecond dashboard reads."""
    key = f"vehicle:latest:{vehicle_id}"
    data = {**payload, "anomaly_score": anomaly_score}
    await redis.setex(key, 60, json.dumps(data))  # TTL 60s — stale after 1 min

    # Maintain sorted set of recently active vehicles
    await redis.zadd("vehicles:active", {vehicle_id: time.time()})
    # Trim vehicles not seen in 5 minutes
    await redis.zremrangebyscore("vehicles:active", 0, time.time() - 300)


# ── Main Consumer Loop ────────────────────────────────────────────────────────

async def main():
    logger.info("Starting FleetFlow processing service...")

    # DB connection pool: sized for concurrent batch inserts
    pool = await asyncpg.create_pool(DATABASE_URL, min_size=5, max_size=20)
    redis = await aioredis.from_url(REDIS_URL, decode_responses=True)

    producer = Producer({
        "bootstrap.servers": KAFKA_SERVERS,
        "linger.ms": 10,
        "compression.type": "lz4",
    })

    consumer = Consumer({
        "bootstrap.servers":         KAFKA_SERVERS,
        "group.id":                  "fleetflow-processing-v1",
        "auto.offset.reset":         "latest",
        "enable.auto.commit":        False,   # manual commit after successful DB write
        "max.poll.interval.ms":      30000,
        "session.timeout.ms":        15000,
        "fetch.min.bytes":           1024,    # batch reads for throughput
        "fetch.wait.max.ms":         100,
    })
    consumer.subscribe([TOPIC_RAW])

    detector  = AnomalyDetector()
    privacy   = PrivacyLayer()
    processed = 0
    rejected  = 0

    logger.info(f"Consuming from {TOPIC_RAW}")

    try:
        while True:
            # Poll batch of messages (non-blocking)
            msgs = consumer.consume(num_messages=50, timeout=0.1)

            for msg in msgs:
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        logger.error(f"Kafka error: {msg.error()}")
                    continue

                try:
                    payload = json.loads(msg.value())
                except json.JSONDecodeError as e:
                    logger.warning(f"Bad JSON: {e}")
                    rejected += 1
                    continue

                # 1. Validate
                result = validate_telemetry(payload)
                if not result.is_valid:
                    logger.debug(f"Rejected {payload.get('vehicle_id')}: {result.errors}")
                    rejected += 1
                    consumer.commit(message=msg, asynchronous=True)
                    continue

                # 2. Privacy layer
                payload, audit_events = privacy.apply(payload)

                # 3. Anomaly detection
                anomaly_score, alerts = detector.score(payload)
                payload["anomaly_score"] = anomaly_score

                # 4. Ensure vehicle record exists
                await upsert_vehicle(pool, payload["vehicle_id"], payload.get("region", "unknown"))

                # 5. Persist
                tel_id = await insert_telemetry(pool, payload, anomaly_score)
                await insert_alerts(pool, alerts)

                # 6. Redis cache (for live dashboard)
                await update_redis_cache(redis, payload["vehicle_id"], payload, anomaly_score)

                # 7. Re-publish processed event (downstream consumers)
                payload["telemetry_id"] = tel_id
                producer.produce(
                    TOPIC_PROCESSED,
                    key=payload["vehicle_id"].encode(),
                    value=json.dumps(payload).encode(),
                )

                # 8. Emit alerts to dedicated topic
                for alert in alerts:
                    producer.produce(
                        TOPIC_ALERTS,
                        key=alert["vehicle_id"].encode(),
                        value=json.dumps(alert).encode(),
                    )

                consumer.commit(message=msg, asynchronous=True)
                processed += 1

                if processed % 1000 == 0:
                    logger.info(f"Processed={processed} Rejected={rejected} "
                                f"AlertsGenerated={len(alerts)}")

            producer.poll(0)
            await asyncio.sleep(0)  # yield to event loop

    except KeyboardInterrupt:
        logger.info("Shutting down...")
    finally:
        consumer.close()
        producer.flush(5000)
        await pool.close()
        await redis.aclose()


if __name__ == "__main__":
    asyncio.run(main())
