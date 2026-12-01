# FleetFlow: Real-Time Fleet Telemetry Platform

A distributed, event-driven telemetry platform that simulates **120 connected vehicles** publishing live data every **500 ms** (about 240 events per second), streams it through **Apache Kafka**, processes it with validation, GPS privacy filtering and anomaly detection, and shows it on a live browser dashboard.

▶ **Demo video:** [Watch on YouTube](https://youtu.be/9SPzrDDnMfc)

![Dashboard](docs/dashboard.png)

## Features

- **Event streaming:** vehicle telemetry flows through Kafka, so services stay decoupled and can scale independently
- **Schema validation:** malformed or incomplete telemetry is rejected before it is stored
- **GPS privacy filtering:** location data is filtered before it reaches storage and the dashboard
- **Anomaly detection:** abnormal readings are flagged in real time
- **Redis caching:** the latest vehicle state is served from cache for a fast dashboard
- **Persistent storage:** PostgreSQL keeps telemetry history
- **One-command setup:** the whole stack runs with Docker Compose

## Architecture

```mermaid
flowchart LR
    A[Simulator<br/>120 vehicles / 500 ms] -->|vehicle.telemetry.raw| B[(Apache Kafka)]
    B --> C[Processing Service<br/>validation, GPS privacy filter,<br/>anomaly detection]
    C -->|vehicle.telemetry.processed<br/>vehicle.alerts| B
    C --> D[(PostgreSQL)]
    C --> E[(Redis cache)]
    D --> F[API Service<br/>FastAPI :8000]
    E --> F
    F --> G[Live Dashboard<br/>browser]
```

## Services

| Service | Role |
|---|---|
| `services/simulator` | Generates live telemetry for 120 simulated vehicles and publishes it to Kafka |
| `services/processing` | Consumes events, validates the schema, applies GPS privacy filtering, detects anomalies, writes to PostgreSQL and Redis |
| `services/api` | FastAPI backend that serves vehicle data to the dashboard |
| `frontend/dashboard.html` | Browser-based live telemetry dashboard |
| `database/` | Database setup files |

## Tech Stack

**Backend:** Python, FastAPI
**Streaming:** Apache Kafka (with Zookeeper), Kafka UI
**Data:** PostgreSQL, Redis
**Infra:** Docker, Docker Compose, AWS EC2 (originally deployed)
**Frontend:** HTML, CSS, JavaScript

## Run Locally

Requirements: [Docker](https://www.docker.com/products/docker-desktop/) with Docker Compose.

```bash
git clone https://github.com/chitranshsahrawat/fleetflow.git
cd fleetflow
docker compose up --build
```

Once the containers are healthy:

| What | Where |
|---|---|
| API | http://localhost:8000 (interactive docs at `/docs`) |
| Kafka UI | http://localhost:8080 |

To open the live dashboard, serve the `frontend` folder in a second terminal:

```bash
cd frontend
python -m http.server 3000
```

Then open **http://localhost:3000/dashboard.html**

To stop everything:

```bash
docker compose down
```

## Kafka Topics

| Topic | Purpose |
|---|---|
| `vehicle.telemetry.raw` | Raw telemetry published by the simulator |
| `vehicle.telemetry.processed` | Validated and privacy-filtered telemetry |
| `vehicle.alerts` | Anomaly alerts |

Topics use 6 partitions with 24-hour log retention.

## Project Structure

```
fleetflow/
├── docker-compose.yml
├── database/
├── docs/
├── frontend/
│   └── dashboard.html
└── services/
    ├── simulator/
    ├── processing/
    └── api/
```

## What I Learned

- Designing an event-driven system with Kafka and decoupled services
- Handling real-time data with caching (Redis) and persistent storage (PostgreSQL)
- Containerising a multi-service app and deploying it on AWS EC2

## Authors

- **Chitransh Sahrawat**: [GitHub](https://github.com/chitranshsahrawat)
- **Aditya Tiwari**: [GitHub](https://github.com/Adityatiwari86)
