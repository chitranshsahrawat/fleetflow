"""
FleetFlow — Vehicle Telemetry Simulator
----------------------------------------
Simulates N vehicles driving real-world-like routes and sending continuous
telemetry to Kafka. Each vehicle maintains state (position, speed, engine
temp) that evolves realistically between ticks.

Design decisions:
  - Each vehicle runs as an async coroutine (not a thread) for low overhead
  - State machine per vehicle: DRIVING, IDLE, STOPPED
  - GPS drift model: small random walk anchored to a region center
  - Engine temp: rises with speed+RPM, cools at idle (thermal model)
  - Periodic fault injection: ~2% chance of anomalous readings
"""

import asyncio
import json
import logging
import math
import os
import random
import time
from dataclasses import dataclass, asdict
from enum import Enum
from typing import Optional

from confluent_kafka import Producer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("simulator")

# ── Configuration ────────────────────────────────────────────────────────────

KAFKA_SERVERS   = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
VEHICLE_COUNT   = int(os.getenv("VEHICLE_COUNT", "120"))
EMIT_INTERVAL   = float(os.getenv("EMIT_INTERVAL_MS", "500")) / 1000  # seconds
TOPIC_RAW       = os.getenv("TOPIC_RAW", "vehicle.telemetry.raw")

# Simulated geographic regions (lat_center, lon_center, radius_deg)
REGIONS = {
    "north": (37.8, -122.4, 0.3),   # SF Bay
    "south": (34.0, -118.2, 0.4),   # LA
    "east":  (40.7, -74.0, 0.25),   # NYC
    "west":  (47.6, -122.3, 0.3),   # Seattle
}

# ── State Machine ────────────────────────────────────────────────────────────

class VehicleState(str, Enum):
    DRIVING = "driving"
    IDLE    = "idle"
    STOPPED = "stopped"


@dataclass
class VehiclePhysics:
    """Holds mutable physics state for a simulated vehicle."""
    lat: float
    lon: float
    speed_kmh: float = 0.0
    engine_temp_c: float = 90.0
    fuel_level_pct: float = 100.0
    battery_voltage: float = 12.6
    rpm: int = 800
    odometer_km: float = 0.0
    brake_pressure: float = 0.0
    heading_deg: float = 0.0   # direction of travel
    state: VehicleState = VehicleState.IDLE
    state_ticks_remaining: int = 0


class VehicleSimulator:
    """
    Single-vehicle simulator. Maintains realistic physics state and
    emits telemetry payloads on each tick.
    """

    IDLE_TEMP     = 85.0   # °C at idle
    MAX_TEMP      = 115.0  # °C when overheating
    NORMAL_SPEED  = (30, 110)
    FAULT_PROB    = 0.02   # 2% chance of fault injection per vehicle per tick

    def __init__(self, vehicle_id: str, region: str):
        self.vehicle_id = vehicle_id
        self.region     = region
        lat_c, lon_c, radius = REGIONS[region]
        self.physics = VehiclePhysics(
            lat=lat_c + random.uniform(-radius, radius),
            lon=lon_c + random.uniform(-radius, radius),
            engine_temp_c=random.uniform(80, 95),
            fuel_level_pct=random.uniform(30, 100),
            odometer_km=random.uniform(0, 50000),
            heading_deg=random.uniform(0, 360),
        )
        self._transition_state()

    # ── State transitions ─────────────────────────────────────────────────

    def _transition_state(self) -> None:
        """Randomly pick next driving state and its duration."""
        roll = random.random()
        if roll < 0.65:
            self.physics.state = VehicleState.DRIVING
            self.physics.state_ticks_remaining = random.randint(20, 200)
        elif roll < 0.85:
            self.physics.state = VehicleState.IDLE
            self.physics.state_ticks_remaining = random.randint(5, 30)
        else:
            self.physics.state = VehicleState.STOPPED
            self.physics.state_ticks_remaining = random.randint(5, 20)

    # ── Physics update ────────────────────────────────────────────────────

    def tick(self) -> dict:
        """Advance physics by one time step and return telemetry payload."""
        p = self.physics

        # Decrement state timer and maybe transition
        p.state_ticks_remaining -= 1
        if p.state_ticks_remaining <= 0:
            self._transition_state()

        # Update speed
        if p.state == VehicleState.DRIVING:
            target_speed = random.uniform(*self.NORMAL_SPEED)
            p.speed_kmh += (target_speed - p.speed_kmh) * 0.1
            p.brake_pressure = 0.0
        elif p.state == VehicleState.IDLE:
            p.speed_kmh = max(0, p.speed_kmh - random.uniform(2, 8))
            p.brake_pressure = random.uniform(0, 0.3)
        else:
            p.speed_kmh = 0.0
            p.brake_pressure = random.uniform(0.5, 1.0)

        p.speed_kmh = max(0.0, p.speed_kmh)

        # RPM follows speed
        p.rpm = int(800 + (p.speed_kmh / 130) * 3200 + random.gauss(0, 50))
        p.rpm = max(600, min(6500, p.rpm))

        # Engine temperature: thermal model
        heat_in  = (p.rpm / 6500) * 0.8 + 0.2
        heat_out = 0.3 if p.state == VehicleState.DRIVING else 0.6
        p.engine_temp_c += (heat_in - heat_out) * random.uniform(0.3, 0.7)
        p.engine_temp_c = max(60, min(self.MAX_TEMP, p.engine_temp_c))

        # GPS drift (small random walk)
        dist_per_tick = (p.speed_kmh / 3600) * EMIT_INTERVAL  # km
        lat_c, lon_c, _ = REGIONS[self.region]
        lat_delta = dist_per_tick * math.cos(math.radians(p.heading_deg)) / 111.0
        lon_delta = dist_per_tick * math.sin(math.radians(p.heading_deg)) / (111.0 * math.cos(math.radians(p.lat)))
        p.lat += lat_delta + random.gauss(0, 0.0001)
        p.lon += lon_delta + random.gauss(0, 0.0001)
        # Drift heading
        p.heading_deg = (p.heading_deg + random.gauss(0, 5)) % 360
        # Keep within region (soft boundary)
        _, _, radius = REGIONS[self.region]
        if abs(p.lat - lat_c) > radius or abs(p.lon - lon_c) > radius * 1.5:
            p.heading_deg = math.degrees(math.atan2(lon_c - p.lon, lat_c - p.lat)) % 360

        # Fuel consumption
        p.fuel_level_pct -= (p.speed_kmh / 100000) * random.uniform(0.5, 1.2)
        p.fuel_level_pct = max(0.0, p.fuel_level_pct)

        # Battery
        p.battery_voltage = 12.6 + random.gauss(0, 0.05)
        if p.speed_kmh > 5:
            p.battery_voltage = 14.2 + random.gauss(0, 0.1)  # alternator charging

        # Odometer
        p.odometer_km += (p.speed_kmh * EMIT_INTERVAL) / 3600

        # Fault injection (makes anomaly detection interesting)
        fault_injected = False
        if random.random() < self.FAULT_PROB:
            fault_injected = True
            fault_type = random.choice(["overheat", "speed_spike", "brake_fault"])
            if fault_type == "overheat":
                p.engine_temp_c = random.uniform(115, 130)
            elif fault_type == "speed_spike":
                p.speed_kmh = random.uniform(180, 220)
            elif fault_type == "brake_fault":
                p.brake_pressure = random.uniform(0.9, 1.0)

        return {
            "vehicle_id":       self.vehicle_id,
            "region":           self.region,
            "lat":              round(p.lat, 6),       # full precision before privacy layer
            "lon":              round(p.lon, 6),
            "speed_kmh":        round(p.speed_kmh, 2),
            "engine_temp_c":    round(p.engine_temp_c, 2),
            "fuel_level_pct":   round(p.fuel_level_pct, 2),
            "battery_voltage":  round(p.battery_voltage, 3),
            "rpm":              p.rpm,
            "odometer_km":      round(p.odometer_km, 3),
            "brake_pressure":   round(p.brake_pressure, 3),
            "vehicle_state":    p.state.value,
            "fault_injected":   fault_injected,
            "timestamp_ms":     int(time.time() * 1000),
            "schema_version":   "1.0",
        }


# ── Kafka Producer ───────────────────────────────────────────────────────────

def create_producer() -> Producer:
    return Producer({
        "bootstrap.servers": KAFKA_SERVERS,
        # High-throughput producer config
        "linger.ms":            5,       # batch within 5ms window
        "batch.size":           65536,   # 64KB batch
        "compression.type":     "lz4",  # fast compression
        "acks":                 "1",     # leader ack (speed > durability for telemetry)
        "retries":              3,
        "request.timeout.ms":   5000,
    })


def delivery_callback(err, msg):
    if err:
        logger.warning(f"Delivery failed for {msg.key()}: {err}")


# ── Async Simulation Loop ────────────────────────────────────────────────────

async def run_vehicle(vehicle: VehicleSimulator, producer: Producer, semaphore: asyncio.Semaphore):
    """Coroutine: emit telemetry for one vehicle indefinitely."""
    while True:
        async with semaphore:
            payload = vehicle.tick()
            producer.produce(
                TOPIC_RAW,
                key=payload["vehicle_id"].encode(),
                value=json.dumps(payload).encode(),
                callback=delivery_callback,
            )
            # poll() must be called periodically to handle delivery callbacks
            producer.poll(0)
        await asyncio.sleep(EMIT_INTERVAL)


async def main():
    logger.info(f"Starting FleetFlow simulator: {VEHICLE_COUNT} vehicles, "
                f"{EMIT_INTERVAL*1000:.0f}ms interval → topic={TOPIC_RAW}")

    producer  = create_producer()
    semaphore = asyncio.Semaphore(50)  # max concurrent produce calls

    # Distribute vehicles across regions
    regions = list(REGIONS.keys())
    vehicles = [
        VehicleSimulator(
            vehicle_id=f"VH-{str(i).zfill(4)}",
            region=regions[i % len(regions)],
        )
        for i in range(1, VEHICLE_COUNT + 1)
    ]

    # Stagger startup to avoid thundering herd
    tasks = []
    for i, vehicle in enumerate(vehicles):
        delay = (i / VEHICLE_COUNT) * EMIT_INTERVAL
        await asyncio.sleep(delay / VEHICLE_COUNT)
        tasks.append(asyncio.create_task(run_vehicle(vehicle, producer, semaphore)))

    logger.info(f"All {VEHICLE_COUNT} vehicles running.")

    try:
        # Progress log every 10 seconds
        while True:
            await asyncio.sleep(10)
            logger.info(f"Fleet active | vehicles={VEHICLE_COUNT} | "
                        f"queue={producer.flush(0)} msgs pending")
    except asyncio.CancelledError:
        logger.info("Shutting down simulator...")
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        producer.flush(5000)


if __name__ == "__main__":
    asyncio.run(main())
