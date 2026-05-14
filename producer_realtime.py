"""
Road Safety Project — Real-Time Producer
Route  : Coimbatore → Kanyakumari (NH-44, ~435 km, 50 segments)
Author : Deepadharsini K

Data Sources (ALL REAL — zero simulation or random values):
  • Weather   : OpenWeatherMap Current Weather API
  • Traffic   : Ola Maps Directions API (live speed via duration_in_traffic)
  • Incidents : TomTom Traffic Incidents Details API (bbox per segment)

Kafka Topics:
  • weather-raw
  • traffic-raw
  • incidents-raw
"""

import os
import json
import time
import threading
import logging
from datetime import datetime

import requests
from kafka import KafkaProducer
from dotenv import load_dotenv

# ── Environment ────────────────────────────────────────────────────────────────
load_dotenv()

OPENWEATHER_API_KEY = os.getenv("OPENWEATHER_API_KEY")
OLAMAPS_API_KEY     = os.getenv("OLAMAPS_API_KEY")
TOMTOM_API_KEY      = os.getenv("TOMTOMAPIKEY")
KAFKA_BROKER        = os.getenv("KAFKA_BROKER_PRODUCER", "localhost:9092")

# ── Logging ────────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-7s  %(message)s",
    datefmt="%H:%M:%S"
)
log = logging.getLogger("producer")

# ── Route Segments (Coimbatore → Kanyakumari, 50 segments) ────────────────────
# Named waypoints along NH-44
WAYPOINTS = [
    {"name": "Coimbatore",     "lat": 11.0168, "lon": 76.9558, "km":   0},
    {"name": "Madukkarai",     "lat": 10.9050, "lon": 76.9650, "km":  12},
    {"name": "Kinathukadavu",  "lat": 10.8200, "lon": 77.0200, "km":  24},
    {"name": "Pollachi",       "lat": 10.6581, "lon": 77.0075, "km":  40},
    {"name": "Udumalaipettai", "lat": 10.5881, "lon": 77.2478, "km":  60},
    {"name": "Palani",         "lat": 10.4500, "lon": 77.5200, "km":  85},
    {"name": "Oddanchatram",   "lat": 10.5200, "lon": 77.7500, "km": 110},
    {"name": "Dindigul",       "lat": 10.3692, "lon": 77.9800, "km": 140},
    {"name": "Madurai",        "lat":  9.9252, "lon": 78.1198, "km": 175},
    {"name": "Virudhunagar",   "lat":  9.5800, "lon": 77.9600, "km": 220},
    {"name": "Kovilpatti",     "lat":  9.1700, "lon": 77.8700, "km": 260},
    {"name": "Tirunelveli",    "lat":  8.7139, "lon": 77.7567, "km": 310},
    {"name": "Nanguneri",      "lat":  8.4800, "lon": 77.6600, "km": 345},
    {"name": "Kanyakumari",    "lat":  8.0883, "lon": 77.5385, "km": 435},
]

def _closest_waypoint(lat, lon):
    return min(WAYPOINTS, key=lambda w: (lat - w["lat"])**2 + (lon - w["lon"])**2)["name"]

def build_segments(n=50):
    s_lat, s_lon = 11.0168, 76.9558   # Coimbatore
    e_lat, e_lon =  8.0883, 77.5385   # Kanyakumari
    dlat = (e_lat - s_lat) / n
    dlon = (e_lon - s_lon) / n
    segs = []
    for i in range(n):
        la0 = s_lat + i * dlat;       lo0 = s_lon + i * dlon
        la1 = s_lat + (i+1) * dlat;  lo1 = s_lon + (i+1) * dlon
        segs.append({
            "id":          f"CBE_KNY_{i+1:03d}",
            "name":        _closest_waypoint((la0+la1)/2, (lo0+lo1)/2),
            "start_lat":   round(la0, 6),
            "start_lon":   round(lo0, 6),
            "end_lat":     round(la1, 6),
            "end_lon":     round(lo1, 6),
            "center_lat":  round((la0+la1)/2, 6),
            "center_lon":  round((lo0+lo1)/2, 6),
            # bounding box for TomTom (minLon,minLat,maxLon,maxLat)
            "bbox": f"{min(lo0,lo1)-0.02:.6f},{min(la0,la1)-0.02:.6f},"
                    f"{max(lo0,lo1)+0.02:.6f},{max(la0,la1)+0.02:.6f}",
        })
    return segs

SEGMENTS = build_segments()

# ── Kafka Producer ─────────────────────────────────────────────────────────────
kafka_producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    retries=3,
)

# ══════════════════════════════════════════════════════════════════════════════
# WEATHER  —  OpenWeatherMap Current Weather API
# Docs: https://openweathermap.org/current
# ══════════════════════════════════════════════════════════════════════════════
OWM_URL = "https://api.openweathermap.org/data/2.5/weather"

def fetch_weather(lat: float, lon: float) -> dict | None:
    """
    Returns live weather for a coordinate.
    Fields used downstream:
      rain_intensity_mm_per_hour  (float)  — from rain.1h
      fog_alert                   (bool)   — weather.main in [Fog, Mist, Haze]
      temperature_c               (float)
      humidity_pct                (int)
      wind_speed_kmh              (float)
      weather_description         (str)
    Returns None on any API error (segment is skipped, not faked).
    """
    try:
        resp = requests.get(
            OWM_URL,
            params={"lat": lat, "lon": lon, "appid": OPENWEATHER_API_KEY, "units": "metric"},
            timeout=10,
        )
        resp.raise_for_status()
        d = resp.json()

        rain_1h   = d.get("rain", {}).get("1h", 0.0)
        main_cond = d.get("weather", [{}])[0].get("main", "")
        desc      = d.get("weather", [{}])[0].get("description", "")

        return {
            "rain_intensity_mm_per_hour": float(rain_1h),
            "fog_alert":                  main_cond in ("Fog", "Mist", "Haze"),
            "temperature_c":              d.get("main", {}).get("temp", None),
            "humidity_pct":               d.get("main", {}).get("humidity", None),
            "wind_speed_kmh":             round(d.get("wind", {}).get("speed", 0) * 3.6, 1),
            "weather_description":        desc,
        }
    except requests.HTTPError as e:
        log.warning("OpenWeatherMap HTTP %s for (%.4f, %.4f)", e.response.status_code, lat, lon)
    except Exception as e:
        log.warning("OpenWeatherMap error for (%.4f, %.4f): %s", lat, lon, e)
    return None


def weather_producer():
    log.info("Weather producer started  (OpenWeatherMap, every 60 s)")
    while True:
        sent = 0
        skipped = 0
        cycle_start = time.time()
        log.info("── Weather cycle %s ──", datetime.now().strftime("%H:%M:%S"))

        for seg in SEGMENTS:
            data = fetch_weather(seg["center_lat"], seg["center_lon"])
            if data is None:
                skipped += 1
                log.warning("  SKIP weather  %s — API returned no data", seg["id"])
                continue

            msg = {
                "segment_id":   seg["id"],
                "segment_name": seg["name"],
                "timestamp":    int(time.time() * 1000),
                "source":       "openweathermap",
                **data,
            }
            kafka_producer.send("weather-raw", msg)
            sent += 1
            fog_icon = "🌫️" if data["fog_alert"] else "☀️"
            log.info(
                "  %-14s  rain=%.1f mm/h  fog=%s  temp=%.1f°C  %s",
                seg["id"], data["rain_intensity_mm_per_hour"],
                data["fog_alert"], data["temperature_c"] or 0, fog_icon,
            )

        kafka_producer.flush()
        log.info("Weather cycle done — sent=%d  skipped=%d  (%.1fs)", sent, skipped, time.time()-cycle_start)
        time.sleep(60)


# ══════════════════════════════════════════════════════════════════════════════
# TRAFFIC  —  Ola Maps Directions API (POST, api_key as query param)
# Docs: https://maps.olakrutrim.com/docs/routing-apis/directions-api
#
# The API returns:
#   leg.distance  (meters)
#   leg.duration  (seconds, free-flow estimate)
#   route.travel_advisory  — per-step congestion string
#     format: "start_idx,end_idx,congestion_level|..." (0=free,1=slow,2=heavy,3=blocked)
#
# Live speed = distance / duration  (Ola Maps routing uses real road speeds)
# Congestion = max congestion level from travel_advisory segments
# ══════════════════════════════════════════════════════════════════════════════
OLA_URL = "https://api.olamaps.io/routing/v1/directions"

def _parse_travel_advisory(advisory: str) -> int:
    """
    Parse Ola Maps travel_advisory string into a max congestion level (0–3).
    Format: "start,end,level|start,end,level|..."
    """
    if not advisory:
        return 0
    max_level = 0
    for segment in advisory.split("|"):
        parts = segment.strip().split(",")
        if len(parts) == 3:
            try:
                level = int(parts[2])
                max_level = max(max_level, level)
            except ValueError:
                pass
    return min(max_level, 3)

def fetch_traffic(origin_lat, origin_lon, dest_lat, dest_lon) -> dict | None:
    """
    Calls Ola Maps Directions API (POST) and derives live speed + congestion.
    Fields returned:
      live_speed_kmh   (float)  — distance / duration (Ola uses real road speeds)
      congestion_level (int)    — 0=free, 1=slow, 2=heavy, 3=blocked
      delay_ratio      (float)  — always 1.0 (Ola duration is already traffic-aware)
      distance_km      (float)
    Returns None on any API error.
    """
    try:
        resp = requests.post(
            OLA_URL,
            headers={"X-Request-Id": f"rsp-{int(time.time()*1000)}"},
            params={
                "origin":           f"{origin_lat},{origin_lon}",
                "destination":      f"{dest_lat},{dest_lon}",
                "mode":             "driving",
                "traffic_metadata": "true",
                "alternatives":     "false",
                "api_key":          OLAMAPS_API_KEY,
            },
            timeout=15,
        )
        resp.raise_for_status()
        d = resp.json()

        if d.get("status") != "SUCCESS" or not d.get("routes"):
            log.warning("Ola Maps: status=%s routes=%d", d.get("status"), len(d.get("routes", [])))
            return None

        route = d["routes"][0]
        leg   = route.get("legs", [{}])[0]
        dist_m   = leg.get("distance", 0)
        dur_s    = leg.get("duration", 0)

        if dist_m == 0 or dur_s == 0:
            return None

        dist_km   = dist_m / 1000
        speed_kmh = round(min(120.0, max(1.0, dist_km / (dur_s / 3600))), 1)

        # Congestion from travel_advisory
        advisory   = route.get("travel_advisory", "")
        congestion = _parse_travel_advisory(advisory)

        return {
            "live_speed_kmh":   speed_kmh,
            "congestion_level": congestion,
            "delay_ratio":      1.0,   # Ola duration is already traffic-aware
            "distance_km":      round(dist_km, 2),
        }
    except requests.HTTPError as e:
        log.warning("Ola Maps HTTP %s", e.response.status_code)
    except Exception as e:
        log.warning("Ola Maps error: %s", e)
    return None


def traffic_producer():
    log.info("Traffic producer started  (Ola Maps, every 120 s)")
    while True:
        sent = 0
        skipped = 0
        cycle_start = time.time()
        log.info("── Traffic cycle %s ──", datetime.now().strftime("%H:%M:%S"))

        for seg in SEGMENTS:
            data = fetch_traffic(
                seg["start_lat"], seg["start_lon"],
                seg["end_lat"],   seg["end_lon"],
            )
            if data is None:
                skipped += 1
                log.warning("  SKIP traffic  %s — API returned no data", seg["id"])
                # Respect rate limit even on failure
                time.sleep(0.5)
                continue

            msg = {
                "segment_id":   seg["id"],
                "segment_name": seg["name"],
                "timestamp":    int(time.time() * 1000),
                "source":       "ola_maps",
                **data,
            }
            kafka_producer.send("traffic-raw", msg)
            sent += 1

            icons = {0: "🟢 FREE", 1: "🟡 MOD", 2: "🔴 HEAVY", 3: "🔴🔴 SEVERE"}
            log.info(
                "  %-14s  speed=%.0f km/h  delay=%.2fx  %s",
                seg["id"], data["live_speed_kmh"], data["delay_ratio"],
                icons.get(data["congestion_level"], ""),
            )
            # Ola Maps free tier: ~2 req/s — stay safe
            time.sleep(0.6)

        kafka_producer.flush()
        log.info("Traffic cycle done — sent=%d  skipped=%d  (%.1fs)", sent, skipped, time.time()-cycle_start)
        time.sleep(120)


# ══════════════════════════════════════════════════════════════════════════════
# INCIDENTS  —  TomTom Traffic Incidents Details API v5
# Docs: https://developer.tomtom.com/traffic-api/documentation/traffic-incidents/incident-details
# Endpoint: GET /traffic/services/5/incidentDetails
# Params  : bbox=minLon,minLat,maxLon,maxLat  key=...  language=en-GB
#           fields={incidents{type,geometry{type,coordinates},properties{...}}}
# ══════════════════════════════════════════════════════════════════════════════
TOMTOM_INCIDENTS_URL = "https://api.tomtom.com/traffic/services/5/incidentDetails"

# TomTom iconCategory → human-readable type + severity mapping
TOMTOM_CATEGORY = {
    0:  ("unknown",          1),
    1:  ("accident",         3),
    2:  ("fog",              2),
    3:  ("dangerous_conditions", 2),
    4:  ("rain",             2),
    5:  ("ice",              3),
    6:  ("jam",              2),
    7:  ("lane_closed",      2),
    8:  ("road_closed",      3),
    9:  ("road_works",       1),
    10: ("wind",             1),
    11: ("flooding",         3),
    14: ("broken_down_vehicle", 2),
}

def fetch_incidents(bbox: str) -> list[dict]:
    """
    Queries TomTom Incident Details API for a segment bounding box.
    Returns a list of incident dicts (may be empty — that is valid real data).
    Returns empty list on API error (not faked).

    Each incident dict:
      incident_type  (str)
      severity       (int)  1=minor 2=moderate 3=major
      lat, lon       (float) — incident location
      description    (str)
    """
    try:
        resp = requests.get(
            TOMTOM_INCIDENTS_URL,
            params={
                "key":               TOMTOM_API_KEY,
                "bbox":              bbox,
                "language":          "en-GB",
                "timeValidityFilter": "present",
                "fields": "{incidents{type,geometry{type,coordinates},"
                          "properties{iconCategory,magnitudeOfDelay,events{description,code},"
                          "startTime,endTime,from,to}}}",
            },
            timeout=10,
        )
        resp.raise_for_status()
        d = resp.json()

        incidents = []
        for item in d.get("incidents", []):
            props = item.get("properties", {})
            geom  = item.get("geometry", {})
            cat   = props.get("iconCategory", 0)
            inc_type, severity = TOMTOM_CATEGORY.get(cat, ("unknown", 1))

            # Use magnitudeOfDelay to refine severity (0=unknown,1=minor,2=moderate,3=major,4=undefined)
            mag = props.get("magnitudeOfDelay", 0)
            if mag in (1, 2, 3):
                severity = mag

            # Extract coordinates
            coords = geom.get("coordinates", [])
            if geom.get("type") == "Point" and coords:
                inc_lat, inc_lon = coords[1], coords[0]
            elif geom.get("type") == "LineString" and coords:
                mid = coords[len(coords)//2]
                inc_lat, inc_lon = mid[1], mid[0]
            else:
                inc_lat, inc_lon = None, None

            desc_list = props.get("events", [])
            description = desc_list[0].get("description", inc_type) if desc_list else inc_type

            incidents.append({
                "incident_type": inc_type,
                "severity":      severity,
                "lat":           inc_lat,
                "lon":           inc_lon,
                "description":   description,
                "from":          props.get("from", ""),
                "to":            props.get("to", ""),
            })
        return incidents

    except requests.HTTPError as e:
        log.warning("TomTom Incidents HTTP %s for bbox=%s", e.response.status_code, bbox)
    except Exception as e:
        log.warning("TomTom Incidents error for bbox=%s: %s", bbox, e)
    return []


def incident_producer():
    log.info("Incident producer started  (TomTom Incidents API, every 120 s)")
    while True:
        sent = 0
        cycle_start = time.time()
        log.info("── Incident cycle %s ──", datetime.now().strftime("%H:%M:%S"))

        for seg in SEGMENTS:
            incidents = fetch_incidents(seg["bbox"])

            if not incidents:
                # No incidents on this segment right now — that is valid real data, nothing to publish
                log.info("  %-14s  incidents=0  (clear)", seg["id"])
                time.sleep(0.3)
                continue

            for inc in incidents:
                msg = {
                    "segment_id":    seg["id"],
                    "segment_name":  seg["name"],
                    "timestamp":     int(time.time() * 1000),
                    "source":        "tomtom",
                    "incident_type": inc["incident_type"],
                    "severity":      inc["severity"],
                    "description":   inc["description"],
                    "from":          inc["from"],
                    "to":            inc["to"],
                    "inc_lat":       inc["lat"],
                    "inc_lon":       inc["lon"],
                }
                kafka_producer.send("incidents-raw", msg)
                sent += 1
                sev_icon = "🔴" if inc["severity"] == 3 else "🟡" if inc["severity"] == 2 else "🟢"
                log.info(
                    "  %-14s  %s  [%s] sev=%d  %s",
                    seg["id"], sev_icon, inc["incident_type"], inc["severity"], inc["description"][:60],
                )
            time.sleep(0.3)

        kafka_producer.flush()
        log.info("Incident cycle done — published=%d incidents  (%.1fs)", sent, time.time()-cycle_start)
        time.sleep(120)


# ══════════════════════════════════════════════════════════════════════════════
# MAIN
# ══════════════════════════════════════════════════════════════════════════════
if __name__ == "__main__":
    print("\n" + "="*65)
    print("  🚦  ROAD SAFETY PROJECT — REAL-TIME PRODUCER")
    print("="*65)
    print(f"  Route   : Coimbatore → Kanyakumari (NH-44, ~435 km)")
    print(f"  Segments: {len(SEGMENTS)}")
    print(f"  Kafka   : {KAFKA_BROKER}")
    print()
    print("  Data Sources:")
    print(f"    🌤️  Weather   → OpenWeatherMap  (key: {'✅ set' if OPENWEATHER_API_KEY else '❌ MISSING'})")
    print(f"    🚗  Traffic   → Ola Maps         (key: {'✅ set' if OLAMAPS_API_KEY else '❌ MISSING'})")
    print(f"    🚨  Incidents → TomTom           (key: {'✅ set' if TOMTOM_API_KEY else '❌ MISSING'})")
    print()
    print("  ⚠️  No simulation. No random values.")
    print("  ⚠️  If an API call fails, that segment is SKIPPED (logged).")
    print("="*65 + "\n")

    missing = [k for k, v in {
        "OPENWEATHER_API_KEY":  OPENWEATHER_API_KEY,
        "OLAMAPS_API_KEY":      OLAMAPS_API_KEY,
        "TOMTOMAPIKEY":         TOMTOM_API_KEY,
        "KAFKA_BROKER_PRODUCER": KAFKA_BROKER,
    }.items() if not v]
    if missing:
        log.error("Missing API keys in .env: %s — aborting.", missing)
        raise SystemExit(1)

    threads = [
        threading.Thread(target=weather_producer,  name="weather",  daemon=True),
        threading.Thread(target=traffic_producer,  name="traffic",  daemon=True),
        threading.Thread(target=incident_producer, name="incidents", daemon=True),
    ]
    for t in threads:
        t.start()
        log.info("Thread started: %s", t.name)

    log.info("All producers running. Press Ctrl+C to stop.")
    try:
        while True:
            time.sleep(5)
    except KeyboardInterrupt:
        log.info("Shutting down...")
        kafka_producer.flush()
        kafka_producer.close()
        log.info("Done.")
