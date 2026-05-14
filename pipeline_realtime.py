"""
Road Safety Project — Real-Time Spark Streaming Pipeline
Route  : Coimbatore → Kanyakumari (NH-44, 50 segments)
Author : Deepadharsini K

Architecture:
  Each Kafka topic is read as a separate stream.
  foreachBatch writes each stream's data into a staging table in PostgreSQL.
  A merged view (risk_scores_realtime) is computed from the 3 staging tables.

  This avoids:
    - stream-stream join complexity
    - union + groupBy on current_timestamp (causes exploding incident_risk)
    - two sinks on the same stateful DataFrame

Tables:
  weather_staging    ← latest weather per segment
  traffic_staging    ← latest traffic per segment
  incident_staging   ← latest incidents per segment
  risk_scores_realtime ← merged risk score (view / materialized by trigger)

Run from WSL:
  spark-submit \\
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \\
    --master local[*] \\
    pipeline_realtime.py
"""

import os
import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, LongType, FloatType, BooleanType, IntegerType,
)

# ── Load environment variables ─────────────────────────────────────────────────
# dotenv is not available in spark-submit context, so we read .env manually
def load_env(path=".env"):
    """Parse .env file and set environment variables."""
    try:
        with open(path) as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                key, _, val = line.partition("=")
                os.environ.setdefault(key.strip(), val.strip().strip('"').strip("'"))
    except FileNotFoundError:
        pass  # env vars may already be set in the shell

load_env("/mnt/d/RoadSafetyProject/.env")

# ── Spark Session ──────────────────────────────────────────────────────────────
spark = (
    SparkSession.builder
    .appName("RoadSafety_CBE_KNY_Realtime")
    .config("spark.sql.streaming.checkpointLocation", "./checkpoints_realtime")
    .config("spark.sql.adaptive.enabled", "false")
    .master("local[*]")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

print("=" * 65)
print("  🚦  ROAD SAFETY PIPELINE — REAL-TIME (CBE → KNY)")
print("=" * 65)

# ── PostgreSQL Config ──────────────────────────────────────────────────────────
PG = dict(
    host     = os.getenv("PG_HOST",     "localhost"),
    port     = int(os.getenv("PG_PORT", "5432")),
    database = os.getenv("PG_DATABASE", "road_risk_db"),
    user     = os.getenv("PG_USER",     "postgres"),
    password = os.getenv("PG_PASSWORD", ""),
)

KAFKA_BROKER = os.getenv("KAFKA_BROKER_PIPELINE", "host.docker.internal:9092")
print(f"  Kafka   : {KAFKA_BROKER}")
print(f"  Postgres: {PG['host']}:{PG['port']}/{PG['database']}")

# ── Schemas ────────────────────────────────────────────────────────────────────
weather_schema = StructType([
    StructField("segment_id",                 StringType(),  True),
    StructField("segment_name",               StringType(),  True),
    StructField("timestamp",                  LongType(),    True),
    StructField("source",                     StringType(),  True),
    StructField("rain_intensity_mm_per_hour",  FloatType(),  True),
    StructField("fog_alert",                  BooleanType(), True),
    StructField("temperature_c",              FloatType(),   True),
    StructField("humidity_pct",               IntegerType(), True),
    StructField("wind_speed_kmh",             FloatType(),   True),
    StructField("weather_description",        StringType(),  True),
])

traffic_schema = StructType([
    StructField("segment_id",      StringType(),  True),
    StructField("segment_name",    StringType(),  True),
    StructField("timestamp",       LongType(),    True),
    StructField("source",          StringType(),  True),
    StructField("live_speed_kmh",  FloatType(),   True),
    StructField("congestion_level", IntegerType(), True),
    StructField("delay_ratio",     FloatType(),   True),
    StructField("distance_km",     FloatType(),   True),
])

incident_schema = StructType([
    StructField("segment_id",    StringType(),  True),
    StructField("segment_name",  StringType(),  True),
    StructField("timestamp",     LongType(),    True),
    StructField("source",        StringType(),  True),
    StructField("incident_type", StringType(),  True),
    StructField("severity",      IntegerType(), True),
    StructField("description",   StringType(),  True),
    StructField("from",          StringType(),  True),
    StructField("to",            StringType(),  True),
    StructField("inc_lat",       FloatType(),   True),
    StructField("inc_lon",       FloatType(),   True),
])

# ── Read Kafka Streams ─────────────────────────────────────────────────────────
def read_stream(topic, schema):
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
        .select(F.from_json(F.col("value").cast("string"), schema).alias("d"))
        .select("d.*")
    )

weather_stream  = read_stream("weather-raw",   weather_schema)
traffic_stream  = read_stream("traffic-raw",   traffic_schema)
incident_stream = read_stream("incidents-raw", incident_schema)

print("  ✅ Kafka streams connected")

# ── PostgreSQL Init ────────────────────────────────────────────────────────────
def init_postgres():
    conn = psycopg2.connect(**PG)
    cur  = conn.cursor()

    # Staging tables — UPSERT on segment_id keeps only latest value per segment
    cur.execute("""
        CREATE TABLE IF NOT EXISTS weather_staging (
            segment_id            VARCHAR(20) PRIMARY KEY,
            segment_name          VARCHAR(100),
            received_at           TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            rain_mm_per_hour      FLOAT,
            fog_alert             BOOLEAN,
            temperature_c         FLOAT,
            humidity_pct          INTEGER,
            wind_speed_kmh        FLOAT,
            weather_description   VARCHAR(100),
            weather_risk          INTEGER
        );
    """)

    cur.execute("""
        CREATE TABLE IF NOT EXISTS traffic_staging (
            segment_id       VARCHAR(20) PRIMARY KEY,
            segment_name     VARCHAR(100),
            received_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            live_speed_kmh   FLOAT,
            congestion_level INTEGER,
            delay_ratio      FLOAT,
            distance_km      FLOAT,
            traffic_risk     INTEGER
        );
    """)

    cur.execute("""
        CREATE TABLE IF NOT EXISTS incident_staging (
            segment_id            VARCHAR(20) PRIMARY KEY,
            segment_name          VARCHAR(100),
            received_at           TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            incident_count        INTEGER,
            max_severity          INTEGER,
            incident_types        TEXT,
            incident_risk         INTEGER
        );
    """)

    # Final risk scores table
    cur.execute("""
        CREATE TABLE IF NOT EXISTS risk_scores_realtime (
            id                    SERIAL PRIMARY KEY,
            segment_id            VARCHAR(20)  NOT NULL,
            segment_name          VARCHAR(100),
            event_time            TIMESTAMP,
            weather_risk          INTEGER,
            traffic_risk          INTEGER,
            incident_risk         INTEGER,
            risk_score            INTEGER,
            risk_level            VARCHAR(10),
            rain_mm_per_hour      FLOAT,
            fog_alert             BOOLEAN,
            temperature_c         FLOAT,
            humidity_pct          INTEGER,
            wind_speed_kmh        FLOAT,
            live_speed_kmh        FLOAT,
            congestion_level      INTEGER,
            incident_count        INTEGER,
            max_incident_severity INTEGER,
            inserted_at           TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
    """)

    cur.execute("""
        CREATE INDEX IF NOT EXISTS idx_rsr_segment_time
        ON risk_scores_realtime (segment_id, event_time DESC);
    """)

    conn.commit()
    cur.close()
    conn.close()
    print("  ✅ PostgreSQL tables ready")

init_postgres()

# ── Risk Score Calculator (called after each staging upsert) ───────────────────
def compute_and_insert_risk(conn, segment_id):
    """
    Reads latest staging data for a segment, computes risk score,
    inserts one row into risk_scores_realtime.
    """
    cur = conn.cursor()
    cur.execute("""
        SELECT
            COALESCE(w.segment_name, t.segment_name, i.segment_name) AS segment_name,
            COALESCE(w.weather_risk,  0)  AS weather_risk,
            COALESCE(t.traffic_risk,  0)  AS traffic_risk,
            COALESCE(i.incident_risk, 0)  AS incident_risk,
            w.rain_mm_per_hour,
            w.fog_alert,
            w.temperature_c,
            w.humidity_pct,
            w.wind_speed_kmh,
            t.live_speed_kmh,
            t.congestion_level,
            COALESCE(i.incident_count, 0) AS incident_count,
            COALESCE(i.max_severity,   0) AS max_severity
        FROM
            (SELECT * FROM weather_staging  WHERE segment_id = %s) w
            FULL OUTER JOIN
            (SELECT * FROM traffic_staging  WHERE segment_id = %s) t ON TRUE
            FULL OUTER JOIN
            (SELECT * FROM incident_staging WHERE segment_id = %s) i ON TRUE
    """, (segment_id, segment_id, segment_id))

    row = cur.fetchone()
    if row is None:
        cur.close()
        return

    (segment_name, weather_risk, traffic_risk, incident_risk,
     rain, fog, temp, humidity, wind,
     speed, congestion, inc_count, max_sev) = row

    risk_score = min(100, weather_risk + traffic_risk + incident_risk)
    risk_level = "HIGH" if risk_score >= 60 else "MEDIUM" if risk_score >= 30 else "LOW"

    cur.execute("""
        INSERT INTO risk_scores_realtime (
            segment_id, segment_name, event_time,
            weather_risk, traffic_risk, incident_risk,
            risk_score, risk_level,
            rain_mm_per_hour, fog_alert, temperature_c,
            humidity_pct, wind_speed_kmh,
            live_speed_kmh, congestion_level,
            incident_count, max_incident_severity
        ) VALUES (
            %s, %s, NOW(),
            %s, %s, %s,
            %s, %s,
            %s, %s, %s,
            %s, %s,
            %s, %s,
            %s, %s
        )
    """, (
        segment_id, segment_name,
        weather_risk, traffic_risk, incident_risk,
        risk_score, risk_level,
        rain, fog, temp,
        humidity, wind,
        speed, congestion,
        inc_count, max_sev,
    ))

    print(f"  📊 {segment_id:<14} risk={risk_score:>3}  {risk_level:<6}  "
          f"W={weather_risk} T={traffic_risk} I={incident_risk}")
    cur.close()

# ── Batch Writers ──────────────────────────────────────────────────────────────
def write_weather_batch(batch_df, batch_id):
    rows = batch_df.collect()
    if not rows:
        return
    try:
        conn = psycopg2.connect(**PG)
        cur  = conn.cursor()
        segments_updated = set()
        for row in rows:
            if not row.segment_id:
                continue
            rain  = row.rain_intensity_mm_per_hour or 0.0
            fog   = row.fog_alert or False
            w_risk = (40 if rain > 5 else 25 if rain > 1 else 0) + (15 if fog else 0)

            cur.execute("""
                INSERT INTO weather_staging
                    (segment_id, segment_name, received_at,
                     rain_mm_per_hour, fog_alert, temperature_c,
                     humidity_pct, wind_speed_kmh, weather_description, weather_risk)
                VALUES (%s,%s,NOW(), %s,%s,%s, %s,%s,%s,%s)
                ON CONFLICT (segment_id) DO UPDATE SET
                    segment_name        = EXCLUDED.segment_name,
                    received_at         = EXCLUDED.received_at,
                    rain_mm_per_hour    = EXCLUDED.rain_mm_per_hour,
                    fog_alert           = EXCLUDED.fog_alert,
                    temperature_c       = EXCLUDED.temperature_c,
                    humidity_pct        = EXCLUDED.humidity_pct,
                    wind_speed_kmh      = EXCLUDED.wind_speed_kmh,
                    weather_description = EXCLUDED.weather_description,
                    weather_risk        = EXCLUDED.weather_risk
            """, (
                row.segment_id, row.segment_name,
                rain, fog, row.temperature_c,
                row.humidity_pct, row.wind_speed_kmh,
                row.weather_description, w_risk,
            ))
            segments_updated.add(row.segment_id)

        conn.commit()

        # Compute and insert risk score for each updated segment
        for seg_id in segments_updated:
            compute_and_insert_risk(conn, seg_id)
        conn.commit()
        cur.close()
        conn.close()
        print(f"  ✅ Weather batch {batch_id}: {len(rows)} rows, "
              f"{len(segments_updated)} segments updated")
    except Exception as e:
        print(f"  ❌ Weather batch {batch_id} error: {e}")


def write_traffic_batch(batch_df, batch_id):
    rows = batch_df.collect()
    if not rows:
        return
    try:
        conn = psycopg2.connect(**PG)
        cur  = conn.cursor()
        segments_updated = set()
        for row in rows:
            if not row.segment_id:
                continue
            speed = row.live_speed_kmh or 0.0
            t_risk = (35 if speed < 20 else
                      20 if speed < 40 else
                      10 if speed < 60 else 0)

            cur.execute("""
                INSERT INTO traffic_staging
                    (segment_id, segment_name, received_at,
                     live_speed_kmh, congestion_level, delay_ratio,
                     distance_km, traffic_risk)
                VALUES (%s,%s,NOW(), %s,%s,%s, %s,%s)
                ON CONFLICT (segment_id) DO UPDATE SET
                    segment_name     = EXCLUDED.segment_name,
                    received_at      = EXCLUDED.received_at,
                    live_speed_kmh   = EXCLUDED.live_speed_kmh,
                    congestion_level = EXCLUDED.congestion_level,
                    delay_ratio      = EXCLUDED.delay_ratio,
                    distance_km      = EXCLUDED.distance_km,
                    traffic_risk     = EXCLUDED.traffic_risk
            """, (
                row.segment_id, row.segment_name,
                speed, row.congestion_level, row.delay_ratio,
                row.distance_km, t_risk,
            ))
            segments_updated.add(row.segment_id)

        conn.commit()

        for seg_id in segments_updated:
            compute_and_insert_risk(conn, seg_id)
        conn.commit()
        cur.close()
        conn.close()
        print(f"  ✅ Traffic batch {batch_id}: {len(rows)} rows, "
              f"{len(segments_updated)} segments updated")
    except Exception as e:
        print(f"  ❌ Traffic batch {batch_id} error: {e}")


def write_incident_batch(batch_df, batch_id):
    rows = batch_df.collect()
    if not rows:
        return
    try:
        conn = psycopg2.connect(**PG)
        cur  = conn.cursor()

        # Group incidents by segment_id
        from collections import defaultdict
        seg_incidents = defaultdict(list)
        for row in rows:
            if row.segment_id:
                seg_incidents[row.segment_id].append(row)

        segments_updated = set()
        for seg_id, inc_rows in seg_incidents.items():
            max_sev   = max(r.severity or 0 for r in inc_rows)
            inc_count = len(inc_rows)
            inc_types = ", ".join(set(r.incident_type for r in inc_rows if r.incident_type))
            seg_name  = inc_rows[0].segment_name
            i_risk    = 25 if max_sev >= 3 else 15 if max_sev >= 1 else 0

            cur.execute("""
                INSERT INTO incident_staging
                    (segment_id, segment_name, received_at,
                     incident_count, max_severity, incident_types, incident_risk)
                VALUES (%s,%s,NOW(), %s,%s,%s,%s)
                ON CONFLICT (segment_id) DO UPDATE SET
                    segment_name   = EXCLUDED.segment_name,
                    received_at    = EXCLUDED.received_at,
                    incident_count = EXCLUDED.incident_count,
                    max_severity   = EXCLUDED.max_severity,
                    incident_types = EXCLUDED.incident_types,
                    incident_risk  = EXCLUDED.incident_risk
            """, (seg_id, seg_name, inc_count, max_sev, inc_types, i_risk))
            segments_updated.add(seg_id)

        conn.commit()

        for seg_id in segments_updated:
            compute_and_insert_risk(conn, seg_id)
        conn.commit()
        cur.close()
        conn.close()
        print(f"  ✅ Incident batch {batch_id}: {len(rows)} incidents, "
              f"{len(segments_updated)} segments updated")
    except Exception as e:
        print(f"  ❌ Incident batch {batch_id} error: {e}")


print("  ✅ Risk contributions configured")
print("  ✅ Final risk scoring configured")

# ── Output Queries — one sink per stream ──────────────────────────────────────
weather_query = (
    weather_stream.writeStream
    .outputMode("append")
    .foreachBatch(write_weather_batch)
    .option("checkpointLocation", "./checkpoints_realtime/weather")
    .trigger(processingTime="15 seconds")
    .start()
)

traffic_query = (
    traffic_stream.writeStream
    .outputMode("append")
    .foreachBatch(write_traffic_batch)
    .option("checkpointLocation", "./checkpoints_realtime/traffic")
    .trigger(processingTime="15 seconds")
    .start()
)

incident_query = (
    incident_stream.writeStream
    .outputMode("append")
    .foreachBatch(write_incident_batch)
    .option("checkpointLocation", "./checkpoints_realtime/incidents")
    .trigger(processingTime="15 seconds")
    .start()
)

print("\n" + "=" * 65)
print("  🎯  PIPELINE RUNNING")
print("=" * 65)
print(f"  Kafka  : {KAFKA_BROKER}")
print(f"  Output : PostgreSQL → risk_scores_realtime")
print()
print("  Staging tables  : weather_staging | traffic_staging | incident_staging")
print("  Final table     : risk_scores_realtime")
print()
print("  Risk thresholds:")
print("    🟢 LOW    0–29")
print("    🟡 MEDIUM 30–59")
print("    🔴 HIGH   60–100")
print()
print("  Press Ctrl+C to stop")
print("=" * 65 + "\n")

spark.streams.awaitAnyTermination()
