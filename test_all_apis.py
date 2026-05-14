"""
Quick smoke-test for all 3 API keys.
Run: python test_all_apis.py
"""
import os, requests
from dotenv import load_dotenv

load_dotenv()

OWM_KEY    = os.getenv("OPENWEATHER_API_KEY")
OLA_KEY    = os.getenv("OLAMAPS_API_KEY")
TOMTOM_KEY = os.getenv("TOMTOMAPIKEY")

# Test coordinates — Madurai (mid-route)
LAT, LON = 9.9252, 78.1198

print("=" * 60)
print("  API KEY SMOKE TEST")
print("=" * 60)

# ── 1. OpenWeatherMap ──────────────────────────────────────────
print("\n1️⃣  OpenWeatherMap Current Weather")
try:
    r = requests.get(
        "https://api.openweathermap.org/data/2.5/weather",
        params={"lat": LAT, "lon": LON, "appid": OWM_KEY, "units": "metric"},
        timeout=10,
    )
    d = r.json()
    if r.status_code == 200:
        print(f"   ✅ Status 200")
        print(f"   Location   : {d.get('name')}")
        print(f"   Temp       : {d['main']['temp']} °C")
        print(f"   Weather    : {d['weather'][0]['description']}")
        print(f"   Rain (1h)  : {d.get('rain', {}).get('1h', 0.0)} mm")
        print(f"   Fog alert  : {d['weather'][0]['main'] in ('Fog','Mist','Haze')}")
    else:
        print(f"   ❌ HTTP {r.status_code}: {d.get('message')}")
except Exception as e:
    print(f"   ❌ Exception: {e}")

# ── 2. Ola Maps Directions ─────────────────────────────────────
print("\n2️⃣  Ola Maps Directions API (POST, traffic_metadata)")
try:
    r = requests.post(
        "https://api.olamaps.io/routing/v1/directions",
        headers={"X-Request-Id": "test-rsp-001"},
        params={
            "origin":           "11.0168,76.9558",   # Coimbatore
            "destination":      "9.9252,78.1198",    # Madurai (longer segment)
            "mode":             "driving",
            "traffic_metadata": "true",
            "alternatives":     "false",
            "api_key":          OLA_KEY,
        },
        timeout=15,
    )
    d = r.json()
    if r.status_code == 200 and d.get("status") == "SUCCESS":
        leg      = d["routes"][0]["legs"][0]
        advisory = d["routes"][0].get("travel_advisory", "")
        dist_km  = leg["distance"] / 1000
        dur_s    = leg["duration"]
        speed    = dist_km / (dur_s / 3600)
        # Parse max congestion from travel_advisory
        max_cong = max((int(s.split(",")[2]) for s in advisory.split("|")
                        if len(s.split(",")) == 3), default=0)
        print(f"   ✅ Status SUCCESS")
        print(f"   Distance          : {dist_km:.2f} km")
        print(f"   Duration          : {dur_s} s  ({dur_s//60} min)")
        print(f"   Derived speed     : {speed:.1f} km/h")
        print(f"   Max congestion    : {max_cong}  (0=free 1=slow 2=heavy 3=blocked)")
        print(f"   Travel advisory   : {advisory[:80]}...")
    else:
        print(f"   ❌ HTTP {r.status_code} / status={d.get('status')}: {r.text[:200]}")
except Exception as e:
    print(f"   ❌ Exception: {e}")

# ── 3. TomTom Traffic Incidents ────────────────────────────────
print("\n3️⃣  TomTom Traffic Incidents API v5")
# bbox around Madurai: minLon,minLat,maxLon,maxLat
BBOX = "78.08,9.90,78.16,9.96"
try:
    r = requests.get(
        "https://api.tomtom.com/traffic/services/5/incidentDetails",
        params={
            "key":                TOMTOM_KEY,
            "bbox":               BBOX,
            "language":           "en-GB",
            "timeValidityFilter": "present",
            "fields": "{incidents{type,geometry{type,coordinates},"
                      "properties{iconCategory,magnitudeOfDelay,"
                      "events{description,code},from,to}}}",
        },
        timeout=10,
    )
    d = r.json()
    if r.status_code == 200:
        incidents = d.get("incidents", [])
        print(f"   ✅ Status 200")
        print(f"   Incidents found: {len(incidents)}")
        for inc in incidents[:3]:
            props = inc.get("properties", {})
            print(f"   → category={props.get('iconCategory')}  "
                  f"delay={props.get('magnitudeOfDelay')}  "
                  f"from={props.get('from','')}  to={props.get('to','')}")
        if not incidents:
            print("   (No active incidents in this bbox right now — that is valid)")
    else:
        print(f"   ❌ HTTP {r.status_code}: {r.text[:300]}")
except Exception as e:
    print(f"   ❌ Exception: {e}")

print("\n" + "=" * 60)
print("  Done. Fix any ❌ before running the producer.")
print("=" * 60)
