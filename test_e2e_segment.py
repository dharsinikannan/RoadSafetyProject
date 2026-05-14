"""
End-to-end test: calls all 3 APIs for one segment and computes the real risk score.
Run: python test_e2e_segment.py
"""
import os, requests
from dotenv import load_dotenv

load_dotenv()
OWM_KEY    = os.getenv("OPENWEATHER_API_KEY")
OLA_KEY    = os.getenv("OLAMAPS_API_KEY")
TOMTOM_KEY = os.getenv("TOMTOMAPIKEY")

# Segment near Madurai (mid-route)
seg = {
    "id":         "CBE_KNY_025",
    "name":       "Madurai",
    "center_lat": 9.9252, "center_lon": 78.1198,
    "start_lat":  9.8700, "start_lon":  78.0800,
    "end_lat":    9.9800, "end_lon":    78.1600,
    "bbox":       "78.06,9.85,78.18,10.00",
}

print(f"\nSegment: {seg['id']} ({seg['name']})")
print("=" * 55)

# ── 1. Weather ─────────────────────────────────────────────────
r = requests.get(
    "https://api.openweathermap.org/data/2.5/weather",
    params={"lat": seg["center_lat"], "lon": seg["center_lon"],
            "appid": OWM_KEY, "units": "metric"},
    timeout=10,
)
d = r.json()
rain = d.get("rain", {}).get("1h", 0.0)
fog  = d["weather"][0]["main"] in ("Fog", "Mist", "Haze")
temp = d["main"]["temp"]
desc = d["weather"][0]["description"]
print(f"Weather  -> rain={rain} mm/h  fog={fog}  temp={temp}°C  ({desc})")
weather_risk = (40 if rain > 5 else 25 if rain > 1 else 0) + (15 if fog else 0)
print(f"           weather_risk = {weather_risk}")

# ── 2. Traffic ─────────────────────────────────────────────────
r2 = requests.post(
    "https://api.olamaps.io/routing/v1/directions",
    headers={"X-Request-Id": "e2e-test-025"},
    params={
        "origin":           f"{seg['start_lat']},{seg['start_lon']}",
        "destination":      f"{seg['end_lat']},{seg['end_lon']}",
        "mode":             "driving",
        "traffic_metadata": "true",
        "alternatives":     "false",
        "api_key":          OLA_KEY,
    },
    timeout=15,
)
d2 = r2.json()
if d2.get("status") == "SUCCESS":
    leg      = d2["routes"][0]["legs"][0]
    dist_km  = leg["distance"] / 1000
    dur_s    = leg["duration"]
    speed    = round(dist_km / (dur_s / 3600), 1)
    advisory = d2["routes"][0].get("travel_advisory", "")
    max_cong = max(
        (int(s.split(",")[2]) for s in advisory.split("|") if len(s.split(",")) == 3),
        default=0,
    )
    print(f"Traffic  -> speed={speed} km/h  congestion={max_cong}  dist={dist_km:.1f} km")
    traffic_risk = 35 if speed < 20 else 20 if speed < 40 else 10 if speed < 60 else 0
    print(f"           traffic_risk = {traffic_risk}")
else:
    print(f"Traffic  -> FAILED: {d2}")
    traffic_risk = 0

# ── 3. Incidents ───────────────────────────────────────────────
r3 = requests.get(
    "https://api.tomtom.com/traffic/services/5/incidentDetails",
    params={
        "key":                TOMTOM_KEY,
        "bbox":               seg["bbox"],
        "language":           "en-GB",
        "timeValidityFilter": "present",
        "fields": "{incidents{type,geometry{type,coordinates},"
                  "properties{iconCategory,magnitudeOfDelay,events{description},from,to}}}",
    },
    timeout=10,
)
d3 = r3.json()
incidents = d3.get("incidents", [])
print(f"Incidents-> count={len(incidents)}")
max_sev = 0
for inc in incidents:
    props = inc.get("properties", {})
    mag   = props.get("magnitudeOfDelay", 0)
    cat   = props.get("iconCategory", 0)
    sev   = mag if mag in (1, 2, 3) else (
        3 if cat in (1, 5, 8, 11) else
        2 if cat in (2, 3, 4, 6, 7, 14) else 1
    )
    max_sev = max(max_sev, sev)
    events  = props.get("events") or [{}]
    desc    = events[0].get("description", "")
    frm     = props.get("from", "")
    to      = props.get("to", "")
    print(f"           cat={cat} sev={sev}  {frm} → {to}  [{desc[:50]}]")
incident_risk = 25 if max_sev >= 3 else 15 if max_sev >= 1 else 0
print(f"           incident_risk = {incident_risk}")

# ── Final Score ────────────────────────────────────────────────
total = min(100, weather_risk + traffic_risk + incident_risk)
level = "HIGH" if total >= 60 else "MEDIUM" if total >= 30 else "LOW"
print()
print("=" * 55)
print(f"  RISK SCORE = {total}  →  {level}")
print(f"  weather={weather_risk}  traffic={traffic_risk}  incidents={incident_risk}")
print("=" * 55)
