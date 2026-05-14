# 🚦 Real-Time Road Accident Risk Scorer — India (NH-44)

A production-grade real-time streaming analytics project that scores accident risk
on highway segments using **100% live API data** — no simulation, no random values.

Built by **Deepadharsini K** as a data engineering portfolio project.

---

## 📌 Project Overview

Traditional road safety systems report accidents after they happen.
This project predicts risk **before** accidents occur by fusing three live data streams:

| Stream | Source | Data |
|--------|--------|------|
| 🌤️ Weather | OpenWeatherMap Current Weather API | Rain intensity, fog, temperature, humidity, wind |
| 🚗 Traffic | Ola Maps Directions API | Live road speed (km/h), congestion level from travel advisory |
| 🚨 Incidents | TomTom Traffic Incidents API v5 | Real accidents, road works, jams, closures — by bounding box |

The pipeline calculates a **Risk Score (0–100)** per segment every 10 seconds and
writes results to PostgreSQL for Power BI visualization.

---

## 🏗️ System Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│  WINDOWS                                                        │
│                                                                 │
│  OpenWeatherMap API ──┐                                         │
│  Ola Maps API ────────┼──▶  producer_realtime.py               │
│  TomTom Incidents API─┘         │                              │
│                                 ▼                              │
│                         Kafka Broker :9092 (Docker)            │
│                         ├── weather-raw                        │
│                         ├── traffic-raw                        │
│                         └── incidents-raw                      │
└─────────────────────────────────────────────────────────────────┘
                                  │
                    host.docker.internal:9092
                                  │
┌─────────────────────────────────────────────────────────────────┐
│  WSL (Ubuntu)                                                   │
│                                                                 │
│  Apache Spark Structured Streaming                              │
│    pipeline_realtime.py                                         │
│    ├── Reads 3 Kafka topics                                     │
│    ├── Calculates per-stream risk contributions                 │
│    ├── Unions + aggregates per segment                          │
│    └── Writes to PostgreSQL :5432                               │
│                                                                 │
│  PostgreSQL → risk_scores_realtime table                        │
│                    │                                            │
│                    ▼                                            │
│              Power BI Dashboard                                 │
└─────────────────────────────────────────────────────────────────┘
```

---

## 📊 Risk Score Formula

| Factor | Condition | Points |
|--------|-----------|--------|
| 🌧️ Rain | > 5 mm/h | +40 |
| | 1–5 mm/h | +25 |
| | < 1 mm/h | 0 |
| 🚗 Speed | < 20 km/h | +35 |
| | 20–40 km/h | +20 |
| | 40–60 km/h | +10 |
| | > 60 km/h | 0 |
| 🚨 Incidents | severity ≥ 3 (accident/flood/ice) | +25 |
| | severity ≥ 1 (roadwork/jam) | +15 |
| | 0 incidents | 0 |
| 🌫️ Fog | Present | +15 |

**Max score: 100**

| Score | Level |
|-------|-------|
| 0–29 | 🟢 LOW |
| 30–59 | 🟡 MEDIUM |
| 60–100 | 🔴 HIGH |

---

## 🛠️ Tech Stack

| Layer | Technology |
|-------|------------|
| Language | Python 3.11+ |
| Message Broker | Apache Kafka (Docker, Confluent 7.4.0) |
| Stream Processing | Apache Spark Structured Streaming 3.5+ |
| Storage | PostgreSQL 15+ |
| Visualization | Power BI Desktop |
| Weather API | OpenWeatherMap Current Weather API |
| Traffic API | Ola Maps Directions API (POST, travel_advisory) |
| Incidents API | TomTom Traffic Incidents API v5 (bbox query) |
| Environment | Windows (Docker + Producer) + WSL2 Ubuntu (Spark) |

---

## 📁 Project Structure

```
D:\RoadSafetyProject\
│
├── producer_realtime.py      ← Main producer (ALL REAL DATA)
├── pipeline_realtime.py      ← Spark pipeline → PostgreSQL
├── test_all_apis.py          ← Smoke-test all 3 API keys
│
├── docker-compose.yml        ← Kafka + Zookeeper
├── .env                      ← API keys
├── requirements.txt          ← Python dependencies
│
└── output/
    └── risk_scores/          ← CSV output (optional)
```

---

## 🚀 Getting Started

### 1. Prerequisites

| Software | Version |
|----------|---------|
| Docker Desktop | Latest |
| Python | 3.11+ |
| Apache Spark | 3.5+ |
| WSL2 Ubuntu | Latest |
| PostgreSQL | 15+ (in WSL) |
| Power BI Desktop | Latest |

### 2. Configure API Keys

Create `.env` in the project root:

```env
OPENWEATHER_API_KEY=your_openweathermap_key
OLAMAPS_API_KEY=your_olamaps_key
TOMTOMAPIKEY=your_tomtom_key
```

### 3. Install Python Dependencies

```bash
pip install kafka-python pyspark requests psycopg2-binary python-dotenv
```

### 4. Start Kafka

```bash
docker-compose up -d
```

### 5. Create Kafka Topics

```bash
docker exec -it kafka kafka-topics --create --topic weather-raw   --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
docker exec -it kafka kafka-topics --create --topic traffic-raw   --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
docker exec -it kafka kafka-topics --create --topic incidents-raw --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
```

### 6. Verify API Keys

```bash
python test_all_apis.py
```

All three should show ✅.

### 7. Run the Producer (Windows PowerShell)

```bash
python producer_realtime.py
```

Publishes real weather, traffic, and incident data to Kafka every 60–120 seconds.

### 8. Setup PostgreSQL (WSL)

```bash
sudo apt update && sudo apt install postgresql postgresql-contrib -y
sudo service postgresql start
sudo -u postgres psql -c "ALTER USER postgres WITH PASSWORD 'root';"
sudo -u postgres createdb road_risk_db
```

### 9. Run the Spark Pipeline (WSL)

```bash
cd /mnt/d/RoadSafetyProject
source venv/bin/activate

spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  --master local[*] \
  pipeline_realtime.py
```

### 10. Connect Power BI

1. Open Power BI Desktop → Get Data → PostgreSQL Database
2. Server: `localhost` | Database: `road_risk_db`
3. Username: `postgres` | Password: `root`
4. Select table: `risk_scores_realtime`
5. Build dashboard

---

## 📈 Power BI Dashboard Pages

| Page | Visuals |
|------|---------|
| Executive Overview | HIGH risk count, avg score, active incidents, weather status |
| Live Risk Map | Segment map with risk level color coding |
| Weather Analytics | Rain vs risk, fog frequency, temperature trends |
| Traffic Analytics | Speed distribution, congestion heatmap |
| Incident Analytics | Incident type breakdown, severity by location |

---

## 🔄 Data Flow

```
producer_realtime.py
  ├── OpenWeatherMap → weather-raw (every 60s)
  ├── Ola Maps       → traffic-raw (every 120s, 0.6s/segment rate limit)
  └── TomTom         → incidents-raw (every 120s, only when incidents exist)
          │
          ▼
    Kafka Topics
          │
          ▼
    Spark Structured Streaming (pipeline_realtime.py)
          │
          ▼
    Risk Score Calculation (per segment, every 10s trigger)
          │
          ▼
    PostgreSQL: risk_scores_realtime
          │
          ▼
    Power BI Dashboard
```

---

## ⚠️ Real Data Policy

- **No simulation. No `random` values. No fallback fake data.**
- If an API call fails for a segment, that segment is **skipped** and logged.
- The `source` field in every Kafka message identifies the API that provided the data.
- Incidents topic only receives messages when TomTom reports real incidents in a segment's bounding box.

---

## 📌 Route Details

| Property | Value |
|----------|-------|
| Highway | NH-44 |
| Start | Coimbatore (11.0168°N, 76.9558°E) |
| End | Kanyakumari (8.0883°N, 77.5385°E) |
| Total Distance | ~435 km |
| Segments | 50 (each ~8.7 km) |
| Key Cities | Madukkarai, Pollachi, Palani, Dindigul, Madurai, Virudhunagar, Tirunelveli |

---

## 👩‍💻 Author

**Deepadharsini K**

Real-time data engineering project — Apache Kafka + Spark Structured Streaming + PostgreSQL + Power BI, powered by live OpenWeatherMap, Ola Maps, and TomTom APIs.

---

## 📜 License

MIT License
