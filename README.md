# 🚀 Oeya Real-Time Data Platform

A comprehensive real-time streaming data platform for mobility and ride-hailing services, built with **Apache Kafka**, **Apache Flink**, **Redis**, **PostgreSQL (TimescaleDB)**, **FastAPI**, and **Grafana**.

## 📋 Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Features](#features)
- [Prerequisites](#prerequisites)
- [Quick Start](#quick-start)
- [Project Structure](#project-structure)
- [API Documentation](#api-documentation)
- [Monitoring](#monitoring)
- [Configuration](#configuration)
- [Sample Outputs](#sample-outputs)
- [Troubleshooting](#troubleshooting)

---

## 🎯 Overview

This project implements a **production-grade real-time data infrastructure** that:

- ✅ Ingests **199K+ trip events** from historical data
- ✅ Simulates **real-time streaming** with 5-minute windows
- ✅ Performs **real-time aggregations** on multiple dimensions:
  - Overall trip metrics
  - Per-driver performance
  - Per-passenger activity
  - Per-location demand (hot spots)
  - Per-vehicle-type comparisons
- ✅ Stores data in **TimescaleDB** for time-series optimization
- ✅ Caches real-time metrics in **Redis** for low-latency access
- ✅ Exposes **RESTful API** for data consumption
- ✅ Visualizes metrics with **Grafana** dashboards

---

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                      Data Sources (Parquet)                      │
│                 trips.parquet | drivers.parquet                  │
│                        passengers.parquet                         │
└────────────────────────┬────────────────────────────────────────┘
                         │
                         ▼
┌─────────────────────────────────────────────────────────────────┐
│                    Data Simulator (Python)                       │
│         Splits data into 5-min windows → Kafka Producer          │
└────────────────────────┬────────────────────────────────────────┘
                         │
                         ▼
┌─────────────────────────────────────────────────────────────────┐
│                      Apache Kafka (Message Broker)               │
│                     Topic: trip-events                           │
└────────────────────────┬────────────────────────────────────────┘
                         │
                         ▼
┌─────────────────────────────────────────────────────────────────┐
│                Apache Flink (Stream Processing)                  │
│  - 5-minute tumbling windows                                     │
│  - Multiple aggregation jobs:                                    │
│    • Overall metrics                                             │
│    • Driver aggregations                                         │
│    • Passenger aggregations                                      │
│    • Location aggregations                                       │
│    • Vehicle type aggregations                                   │
└──────────────┬────────────────────────────────┬─────────────────┘
               │                                │
               ▼                                ▼
┌──────────────────────────────┐  ┌───────────────────────────────┐
│   PostgreSQL (TimescaleDB)   │  │      Redis (Cache Layer)      │
│   - Time-series optimized     │  │   - Ultra-low latency reads   │
│   - Historical analytics      │  │   - Latest metrics            │
│   - Continuous aggregates     │◄─┤   - Active counts            │
└──────────────┬───────────────┘  └───────────────────────────────┘
               │                                │
               └────────────┬───────────────────┘
                            │
                            ▼
┌─────────────────────────────────────────────────────────────────┐
│                       FastAPI (REST API)                         │
│   GET /api/v1/metrics/realtime                                   │
│   GET /api/v1/aggregations/trip                                  │
│   GET /api/v1/aggregations/driver/{driver_id}                    │
│   GET /api/v1/aggregations/drivers/top                           │
│   GET /api/v1/aggregations/vehicle-types                         │
│   GET /api/v1/aggregations/locations/hot                         │
│   GET /api/v1/stats/summary                                      │
└────────────────────────┬────────────────────────────────────────┘
                         │
                         ▼
┌─────────────────────────────────────────────────────────────────┐
│               Grafana (Visualization & Dashboards)               │
│   - Real-time metrics                                            │
│   - Time-series charts                                           │
│   - Vehicle type breakdown                                       │
│   - Performance monitoring                                       │
└─────────────────────────────────────────────────────────────────┘
```

### 🔄 Data Flow

1. **Ingestion Layer**: Simulator reads parquet files and sends trip events to Kafka
2. **Processing Layer**: Flink consumes from Kafka, performs windowed aggregations
3. **Storage Layer**: 
   - Aggregated data → PostgreSQL (TimescaleDB)
   - Real-time metrics → Redis
4. **API Layer**: FastAPI serves data from both PostgreSQL and Redis
5. **Visualization Layer**: Grafana dashboards for real-time monitoring

---

## ✨ Features

### 🎯 Real-Time Aggregations

- **5-minute tumbling windows** for all aggregations
- **Multiple dimensions**: driver, passenger, location, vehicle type
- **Metrics calculated**:
  - Total trips count
  - Total revenue
  - Average distance (km)
  - Average duration (minutes)
  - Average price

### 🚀 Performance

- **Low-latency reads** via Redis caching
- **Time-series optimization** with TimescaleDB
- **Scalable processing** with Flink parallelism
- **Fault tolerance** with Flink checkpointing

### 📊 Analytics Ready

- **Historical data** stored in PostgreSQL
- **Continuous aggregates** for hourly stats
- **Query-friendly schema** for ML/BI tools
- **Partitioned by time** for efficient queries

### 🔌 API Features

- **RESTful endpoints** with FastAPI
- **OpenAPI documentation** (Swagger UI)
- **CORS enabled** for frontend integration
- **Health checks** for all services

---

## 🔧 Prerequisites

- **Docker** (version 20.10+)
- **Docker Compose** (version 2.0+)
- **8GB+ RAM** recommended
- **10GB+ free disk space**

---

## 🚀 Quick Start

### 1. Clone & Navigate

```bash
cd /Users/okan/Desktop/oeya
```

### 2. Start All Services

```bash
docker-compose up -d
```

This will start:
- ✅ Zookeeper
- ✅ Kafka + Kafka UI
- ✅ PostgreSQL (TimescaleDB)
- ✅ Redis
- ✅ Flink (JobManager + TaskManagers)
- ✅ Grafana
- ✅ FastAPI Backend
- ✅ Data Simulator
- ✅ Redis Updater

### 3. Check Service Status

```bash
docker-compose ps
```

All services should be in "Up" state.

### 4. Start the Simulation

```bash
# Start simulator (if not auto-started)
docker-compose up simulator

# Or run with faster speed (10x)
docker-compose run -e SIMULATION_SPEED=10 simulator
```

### 5. Access the Platform

| Service | URL | Credentials |
|---------|-----|-------------|
| **FastAPI (API)** | http://localhost:8000 | - |
| **API Docs (Swagger)** | http://localhost:8000/docs | - |
| **Grafana** | http://localhost:3000 | admin / admin123 |
| **Kafka UI** | http://localhost:8080 | - |
| **Flink Dashboard** | http://localhost:8081 | - |

---

## 📁 Project Structure

```
oeya/
├── docker-compose.yml          # Main orchestration file
├── init-db.sql                 # Database initialization
├── trips.parquet               # Trip data (199K records)
├── drivers.parquet             # Driver data (500 drivers)
├── passengers.parquet          # Passenger data (5K passengers)
│
├── api/                        # FastAPI Backend
│   ├── Dockerfile
│   ├── requirements.txt
│   └── main.py                 # API implementation
│
├── simulator/                  # Data Simulator
│   ├── Dockerfile
│   ├── requirements.txt
│   └── simulator.py            # Kafka producer
│
├── flink-jobs/                 # Flink Stream Processing
│   ├── Dockerfile
│   ├── streaming_aggregations.py
│   └── submit_jobs.sh
│
├── redis-updater/              # Redis Cache Updater
│   ├── Dockerfile
│   ├── requirements.txt
│   └── redis_updater.py
│
├── grafana/
│   ├── provisioning/
│   │   ├── datasources/
│   │   │   └── datasources.yml
│   │   └── dashboards/
│   │       └── dashboards.yml
│   └── dashboards/
│       └── overview.json       # Main dashboard
│
└── README.md                   # This file
```

---

## 📡 API Documentation

### Base URL
```
http://localhost:8000
```

### Endpoints

#### 1. Health Check
```bash
GET /health
```

**Response:**
```json
{
  "status": "healthy",
  "redis_connected": true,
  "postgres_connected": true,
  "timestamp": "2023-11-25T10:30:00"
}
```

#### 2. Real-Time Metrics (from Redis)
```bash
GET /api/v1/metrics/realtime
```

**Response:**
```json
{
  "total_trips": 150000,
  "total_revenue": 2340000.50,
  "active_drivers": 450,
  "active_passengers": 4200,
  "avg_trip_duration": 12.5,
  "avg_trip_distance": 2.8,
  "timestamp": "2023-11-25T10:30:00"
}
```

#### 3. Trip Aggregations
```bash
GET /api/v1/aggregations/trip?hours=24
```

Returns 5-minute windowed aggregations for the last 24 hours.

#### 4. Driver Metrics
```bash
GET /api/v1/aggregations/driver/D0215?hours=24
```

#### 5. Top Drivers
```bash
GET /api/v1/aggregations/drivers/top?limit=10&hours=24
```

#### 6. Vehicle Type Metrics
```bash
GET /api/v1/aggregations/vehicle-types?hours=24
```

**Response:**
```json
[
  {
    "vehicle_type": "standard",
    "total_trips": 120000,
    "total_revenue": 1800000.00,
    "avg_distance_km": 2.45,
    "avg_duration_min": 11.8,
    "avg_price": 15.00
  },
  {
    "vehicle_type": "premium",
    "total_trips": 30000,
    "total_revenue": 540000.00,
    "avg_distance_km": 2.80,
    "avg_duration_min": 13.2,
    "avg_price": 18.00
  }
]
```

#### 7. Hot Locations
```bash
GET /api/v1/aggregations/locations/hot?limit=10&hours=24
```

#### 8. Summary Statistics
```bash
GET /api/v1/stats/summary?hours=24
```

### 📖 Interactive API Documentation

Visit **http://localhost:8000/docs** for interactive Swagger UI documentation.

---

## 📊 Monitoring

### Grafana Dashboards

1. **Access**: http://localhost:3000
2. **Login**: admin / admin123
3. **Dashboard**: "Oeya Real-Time Overview"

**Panels include:**
- Total trips (24h)
- Total revenue (24h)
- Trips over time (line chart)
- Trips by vehicle type (pie chart)

### Flink Dashboard

- **URL**: http://localhost:8081
- Monitor job status, checkpoints, and task managers

### Kafka UI

- **URL**: http://localhost:8080
- Monitor topics, messages, and consumer groups

---

## ⚙️ Configuration

### Environment Variables

Edit `docker-compose.yml` to customize:

```yaml
# Simulator Speed (1.0 = real-time, 10.0 = 10x faster)
SIMULATION_SPEED: 1

# Window Size (minutes)
WINDOW_MINUTES: 5

# Redis Update Interval (seconds)
UPDATE_INTERVAL: 5
```

### Database Configuration

PostgreSQL credentials in `docker-compose.yml`:
```yaml
POSTGRES_DB: oeya_analytics
POSTGRES_USER: oeya
POSTGRES_PASSWORD: oeya123
```

---

## 📄 Sample Outputs

### Trip Aggregations (PostgreSQL)

```sql
SELECT * FROM trip_aggregations 
ORDER BY window_start DESC 
LIMIT 5;
```

| window_start | window_end | total_trips | total_revenue | avg_distance_km | avg_duration_min | avg_price |
|--------------|------------|-------------|---------------|-----------------|------------------|-----------|
| 2023-01-01 00:00:00 | 2023-01-01 00:05:00 | 245 | 3822.50 | 2.48 | 12.01 | 15.60 |
| 2023-01-01 00:05:00 | 2023-01-01 00:10:00 | 238 | 3715.20 | 2.52 | 11.95 | 15.61 |

### Driver Aggregations

```sql
SELECT * FROM driver_aggregations 
WHERE driver_id = 'D0215' 
ORDER BY window_start DESC 
LIMIT 5;
```

### Vehicle Type Comparison

```sql
SELECT 
    vehicle_type,
    SUM(total_trips) as trips,
    SUM(total_revenue) as revenue
FROM vehicle_type_aggregations
GROUP BY vehicle_type;
```

| vehicle_type | trips | revenue |
|--------------|-------|---------|
| standard | 162179 | 2530392.40 |
| premium | 36907 | 575031.20 |

### Export Sample Data

```bash
# Export JSON sample
curl http://localhost:8000/api/v1/stats/summary?hours=24 > sample_output.json

# Export from PostgreSQL
docker exec oeya-postgres psql -U oeya -d oeya_analytics \
  -c "COPY (SELECT * FROM trip_aggregations LIMIT 100) TO STDOUT WITH CSV HEADER" \
  > sample_aggregations.csv
```

---

## 🔍 Troubleshooting

### Services not starting?

```bash
# Check logs
docker-compose logs -f [service-name]

# Example
docker-compose logs -f kafka
docker-compose logs -f flink-jobmanager
docker-compose logs -f api
```

### Kafka connection issues?

```bash
# Restart Kafka
docker-compose restart kafka zookeeper

# Check Kafka topics
docker exec oeya-kafka kafka-topics --list --bootstrap-server localhost:9092
```

### No data in Grafana?

1. Check if simulator is running: `docker-compose logs simulator`
2. Check if Flink jobs are running: Visit http://localhost:8081
3. Check if PostgreSQL has data:
```bash
docker exec oeya-postgres psql -U oeya -d oeya_analytics \
  -c "SELECT COUNT(*) FROM trip_aggregations;"
```

### Reset everything?

```bash
# Stop and remove all containers + volumes
docker-compose down -v

# Restart fresh
docker-compose up -d
```

---

## 🎯 Deliverables Checklist

✅ **docker-compose.yml** - Complete orchestration with all services  
✅ **README.md** - Comprehensive setup and usage instructions  
✅ **Aggregated output samples** - Available via API and SQL queries  
✅ **API** - FastAPI with multiple endpoints  
✅ **Bonus Features**:
- ✅ Apache Flink for stream processing
- ✅ Redis for low-latency caching
- ✅ Kafka for message streaming
- ✅ TimescaleDB for time-series optimization
- ✅ Multi-vehicle support (standard/premium)
- ✅ Proper checkpointing & fault tolerance
- ✅ Query-friendly output for ML/BI

---

## 🏆 Bonus Features Implemented

1. ✅ **Apache Flink** - Stream processing with SQL
2. ✅ **Redis** - Real-time metrics caching
3. ✅ **Kafka** - Message broker
4. ✅ **TimescaleDB** - Time-series database
5. ✅ **Multi-vehicle support** - Standard vs Premium filtering
6. ✅ **Checkpointing** - Flink fault tolerance (60s intervals)
7. ✅ **Partitioning** - TimescaleDB hypertables
8. ✅ **Continuous Aggregates** - Hourly materialized views
9. ✅ **Grafana Dashboards** - Real-time visualization
10. ✅ **FastAPI** - Production-ready REST API
11. ✅ **Health Checks** - All services monitored
12. ✅ **Kafka UI** - Visual monitoring

---

## 📚 Data Summary

- **Trips**: 199,086 records (Jan-May 2023)
- **Drivers**: 500 drivers (81.4% standard, 18.6% premium)
- **Passengers**: 5,000 passengers
- **Time span**: 150 days
- **Avg trip**: 2.5 km, 12 min, $15.60
- **Total revenue**: $3,105,423.60

---

## 🛠️ Tech Stack Summary

| Layer | Technology | Purpose |
|-------|-----------|---------|
| **Ingestion** | Apache Kafka | Message streaming |
| **Processing** | Apache Flink | Real-time aggregations |
| **Storage** | PostgreSQL (TimescaleDB) | Time-series analytics |
| **Cache** | Redis | Low-latency reads |
| **API** | FastAPI | REST endpoints |
| **Visualization** | Grafana | Dashboards |
| **Orchestration** | Docker Compose | Container management |
| **Monitoring** | Kafka UI, Flink Dashboard | System monitoring |

---

## 🎓 Learning Resources

- [Apache Kafka](https://kafka.apache.org/documentation/)
- [Apache Flink](https://flink.apache.org/)
- [TimescaleDB](https://docs.timescale.com/)
- [FastAPI](https://fastapi.tiangolo.com/)
- [Grafana](https://grafana.com/docs/)

---

## 📝 License

This project is created for educational purposes as part of a Data Engineering.

---

## 👨‍💻 Author

Created by **Okan** for Oeya Data Engineering.

---

## 🚀 Next Steps

1. **Start the platform**: `docker-compose up -d`
2. **Run simulation**: `docker-compose up simulator`
3. **Open Grafana**: http://localhost:3000
4. **Explore API**: http://localhost:8000/docs
5. **Monitor Flink**: http://localhost:8081

**Happy Streaming! 🎉**

