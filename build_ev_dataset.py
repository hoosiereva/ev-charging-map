#!/usr/bin/env python3
"""
build_ev_dataset.py — Multi-source US EV Charging Station Pipeline

Downloads, normalizes, and deduplicates US EV charging stations from:
  1. US DOE / NLR Alternative Fuels Data Center (AFDC) API
  2. Open Charge Map (OCM) API
  3. OpenStreetMap (Overpass API, amenity=charging_station)

Outputs:
  - ev_stations_us.sqlite  (with SQLite R*Tree spatial index for mobile/desktop)
  - ev_stations_us.json    (compact JSON compatible with VoltMap US bulk import)
  - manifest.json          (version, counts, and SHA-256 checksums for sync)

Usage:
  export NREL_API_KEY="YOUR_API_DATA_GOV_KEY"   # or defaults to DEMO_KEY
  export OCM_API_KEY="YOUR_OCM_API_KEY"         # optional, skips OCM if unset
  python3 build_ev_dataset.py --out-dir ./dist
"""

import argparse
import datetime
import hashlib
import json
import math
import os
import sqlite3
import sys
import urllib.error
import urllib.parse
import urllib.request
from typing import Dict, List, Optional, Tuple

NREL_URL = "https://developer.nlr.gov/api/alt-fuel-stations/v1.json"
OCM_URL = "https://api.openchargemap.io/v3/poi/"
OVERPASS_URL = "https://overpass-api.de/api/interpreter"

DEDUP_RADIUS_METERS = 60.0
GRID_CELL_DEG = 0.001  # ~111 m lat cell for fast spatial bucketing


def haversine_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371000.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.atan2(math.sqrt(a), math.sqrt(1 - a))


def http_get_json(url: str, headers: Optional[Dict[str, str]] = None, timeout: int = 60):
    req = urllib.request.Request(url, headers=headers or {"User-Agent": "VoltMapUS-Sync/1.0"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def normalize_connectors(raw_list: List[str]) -> List[str]:
    out = []
    for item in raw_list:
        u = str(item).upper()
        if "TESLA" in u or "NACS" in u:
            if "NACS" not in out:
                out.append("NACS")
        elif "COMBO" in u or "CCS" in u:
            if "CCS" not in out:
                out.append("CCS")
        elif "CHADEMO" in u:
            if "CHAdeMO" not in out:
                out.append("CHAdeMO")
        elif "J1772" in u or "TYPE 1" in u:
            if "J1772" not in out:
                out.append("J1772")
    return out or ["J1772"]


def fetch_nrel(api_key: str, state: Optional[str] = None) -> List[Dict]:
    params = {
        "api_key": api_key,
        "fuel_type": "ELEC",
        "country": "US",
        "access": "public",
        "status": "E",
        "limit": "all",
    }
    if state:
        params["state"] = state
    url = f"{NREL_URL}?{urllib.parse.urlencode(params)}"
    print(f"[NREL] Fetching US stations ({state or 'all states'})...")
    data = http_get_json(url, timeout=120)
    stations = []
    for r in data.get("fuel_stations", []):
        lat, lon = r.get("latitude"), r.get("longitude")
        if lat is None or lon is None:
            continue
        dc = int(r.get("ev_dc_fast_num") or 0)
        l2 = int(r.get("ev_level2_evse_num") or 0)
        l1 = int(r.get("ev_level1_evse_num") or 0)
        ports = max(1, dc + l2 + l1)
        stations.append({
            "id": f"nrel-{r.get('id')}",
            "source": "NREL",
            "name": (r.get("station_name") or "EV Charging Station").strip(),
            "address": (r.get("street_address") or "").strip(),
            "city": (r.get("city") or "").strip(),
            "state": (r.get("state") or "").strip(),
            "zip": str(r.get("zip") or "").strip()[:10],
            "lat": float(lat),
            "lon": float(lon),
            "network": (r.get("ev_network") or "Non-Networked").strip(),
            "connectors": normalize_connectors(r.get("ev_connector_types") or []),
            "max_kw": 150 if dc > 0 else (19 if l2 > 0 else 7),
            "ports_total": ports,
            "hours": (r.get("access_days_time") or "Public").strip(),
            "updated": str(r.get("date_last_confirmed") or r.get("updated_at") or "")[:10],
        })
    print(f"[NREL] Loaded {len(stations):,} stations.")
    return stations


def fetch_ocm(api_key: str, max_results: int = 10000) -> List[Dict]:
    if not api_key:
        print("[OCM] Skipped (set OCM_API_KEY to include Open Charge Map).")
        return []
    params = {
        "output": "json",
        "countrycode": "US",
        "maxresults": str(max_results),
        "compact": "true",
        "verbose": "false",
        "key": api_key,
    }
    url = f"{OCM_URL}?{urllib.parse.urlencode(params)}"
    print("[OCM] Fetching US stations...")
    data = http_get_json(url, timeout=120)
    stations = []
    for r in data:
        addr = r.get("AddressInfo") or {}
        lat, lon = addr.get("Latitude"), addr.get("Longitude")
        if lat is None or lon is None:
            continue
        conns = r.get("Connections") or []
        max_kw = max([float(c.get("PowerKW") or 0) for c in conns] + [0])
        ports = sum([int(c.get("Quantity") or 1) for c in conns]) or 1
        conn_names = [str(c.get("ConnectionTypeID") or "") for c in conns]
        # OCM ConnectionTypeIDs: 1=J1772, 2=CHAdeMO, 27/30=Tesla, 32=CCS Type 1
        mapped = []
        for cid in conn_names:
            if cid in ("27", "30"):
                mapped.append("NACS")
            elif cid == "32":
                mapped.append("CCS")
            elif cid == "2":
                mapped.append("CHAdeMO")
            elif cid == "1":
                mapped.append("J1772")
        stations.append({
            "id": f"ocm-{r.get('ID')}",
            "source": "OCM",
            "name": (addr.get("Title") or "OCM Charging Station").strip(),
            "address": (addr.get("AddressLine1") or "").strip(),
            "city": (addr.get("Town") or "").strip(),
            "state": (addr.get("StateOrProvince") or "").strip(),
            "zip": str(addr.get("Postcode") or "").strip()[:10],
            "lat": float(lat),
            "lon": float(lon),
            "network": "Open Charge Map",
            "connectors": normalize_connectors(mapped),
            "max_kw": int(max_kw) if max_kw > 0 else 7,
            "ports_total": ports,
            "hours": "Public",
            "updated": str(r.get("DateLastStatusUpdate") or "")[:10],
        })
    print(f"[OCM] Loaded {len(stations):,} stations.")
    return stations


def fetch_osm_sample(state_abbr: Optional[str] = None) -> List[Dict]:
    # Query US (or specific state) charging stations from Overpass API
    area_filter = f'area["ISO3166-2"="US-{state_abbr}"];' if state_abbr else 'area["ISO3166-1"="US"];'
    query = f"""
    [out:json][timeout:60];
    {area_filter}
    node["amenity"="charging_station"](area);
    out body;
    """
    print(f"[OSM] Querying Overpass API ({state_abbr or 'US'})...")
    body = urllib.parse.urlencode({"data": query}).encode("utf-8")
    req = urllib.request.Request(
        OVERPASS_URL,
        data=body,
        headers={"User-Agent": "VoltMapUS-Sync/1.0", "Content-Type": "application/x-www-form-urlencoded"},
    )
    with urllib.request.urlopen(req, timeout=90) as resp:
        data = json.loads(resp.read().decode("utf-8"))

    stations = []
    for el in data.get("elements", []):
        lat, lon = el.get("lat"), el.get("lon")
        if lat is None or lon is None:
            continue
        tags = el.get("tags") or {}
        raw_conns = []
        if tags.get("socket:tesla_supercharger") or tags.get("socket:nacs"):
            raw_conns.append("NACS")
        if tags.get("socket:type1_combo") or tags.get("socket:ccs"):
            raw_conns.append("CCS")
        if tags.get("socket:chademo"):
            raw_conns.append("CHAdeMO")
        if tags.get("socket:type1"):
            raw_conns.append("J1772")

        cap = tags.get("capacity")
        ports = int(cap) if cap and str(cap).isdigit() else 2
        stations.append({
            "id": f"osm-{el.get('id')}",
            "source": "OSM",
            "name": tags.get("name") or tags.get("operator") or "OSM EV Charger",
            "address": tags.get("addr:street") or "",
            "city": tags.get("addr:city") or "",
            "state": tags.get("addr:state") or (state_abbr or ""),
            "zip": str(tags.get("addr:postcode") or "").strip()[:10],
            "lat": float(lat),
            "lon": float(lon),
            "network": tags.get("operator") or tags.get("network") or "Community / OSM",
            "connectors": normalize_connectors(raw_conns),
            "max_kw": 50 if ("CCS" in raw_conns or "NACS" in raw_conns) else 11,
            "ports_total": ports,
            "hours": tags.get("opening_hours") or "Public",
            "updated": datetime.date.today().isoformat(),
        })
    print(f"[OSM] Loaded {len(stations):,} stations.")
    return stations


def deduplicate_stations(sources: List[List[Dict]]) -> List[Dict]:
    grid: Dict[Tuple[int, int], List[Dict]] = {}
    merged: List[Dict] = []
    dupes = 0

    for source_list in sources:
        for st in source_list:
            gx = int(math.floor(st["lat"] / GRID_CELL_DEG))
            gy = int(math.floor(st["lon"] / GRID_CELL_DEG))
            matched = None

            for dx in (-1, 0, 1):
                for dy in (-1, 0, 1):
                    for candidate in grid.get((gx + dx, gy + dy), []):
                        if haversine_m(st["lat"], st["lon"], candidate["lat"], candidate["lon"]) <= DEDUP_RADIUS_METERS:
                            matched = candidate
                            break
                    if matched:
                        break
                if matched:
                    break

            if matched:
                dupes += 1
                # Enrich existing authoritative record with any missing connectors or higher power
                for c in st["connectors"]:
                    if c not in matched["connectors"]:
                        matched["connectors"].append(c)
                if st["max_kw"] > matched["max_kw"]:
                    matched["max_kw"] = st["max_kw"]
            else:
                merged.append(st)
                grid.setdefault((gx, gy), []).append(st)

    print(f"[DEDUP] Merged {len(merged):,} unique stations ({dupes:,} duplicates collapsed).")
    return merged


def write_sqlite(stations: List[Dict], db_path: str) -> None:
    if os.path.exists(db_path):
        os.remove(db_path)
    conn = sqlite3.connect(db_path)
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE stations (
            rowid_id INTEGER PRIMARY KEY AUTOINCREMENT,
            id TEXT UNIQUE NOT NULL,
            source TEXT NOT NULL,
            name TEXT NOT NULL,
            address TEXT,
            city TEXT,
            state TEXT,
            zip TEXT,
            lat REAL NOT NULL,
            lon REAL NOT NULL,
            network TEXT,
            connectors TEXT,
            max_kw INTEGER,
            ports_total INTEGER,
            hours TEXT,
            updated TEXT
        );
    """)
    cur.execute("""
        CREATE VIRTUAL TABLE stations_rtree USING rtree(
            id, min_lat, max_lat, min_lon, max_lon
        );
    """)

    for st in stations:
        cur.execute(
            """
            INSERT INTO stations (id, source, name, address, city, state, zip, lat, lon, network, connectors, max_kw, ports_total, hours, updated)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                st["id"], st["source"], st["name"], st["address"], st["city"], st["state"], st.get("zip", ""),
                st["lat"], st["lon"], st["network"], ",".join(st["connectors"]),
                st["max_kw"], st["ports_total"], st["hours"], st["updated"],
            ),
        )
        rid = cur.lastrowid
        cur.execute(
            "INSERT INTO stations_rtree (id, min_lat, max_lat, min_lon, max_lon) VALUES (?, ?, ?, ?, ?)",
            (rid, st["lat"], st["lat"], st["lon"], st["lon"]),
        )

    conn.commit()
    conn.execute("VACUUM;")
    conn.close()


def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def main() -> int:
    parser = argparse.ArgumentParser(description="Build offline US EV charging dataset from NREL, OCM, and OSM.")
    parser.add_argument("--out-dir", default="./dist", help="Output directory")
    parser.add_argument("--state", default=None, help="Optional 2-letter US state code (e.g., CA, IN) for faster testing")
    parser.add_argument("--skip-osm", action="store_true", help="Skip OpenStreetMap Overpass query")
    args = parser.parse_args()

    os.makedirs(args.out_dir, exist_ok=True)
    nrel_key = (os.environ.get("NREL_API_KEY") or "").strip() or "DEMO_KEY"
    ocm_key = (os.environ.get("OCM_API_KEY") or "").strip()

    try:
        nrel_stations = fetch_nrel(nrel_key, state=args.state)
    except Exception as exc:
        print(f"[NREL] Warning: fetch failed ({exc}). Continuing with other sources.")
        nrel_stations = []

    try:
        ocm_stations = fetch_ocm(ocm_key)
    except Exception as exc:
        print(f"[OCM] Warning: fetch failed ({exc}). Continuing with other sources.")
        ocm_stations = []

    if args.skip_osm:
        print("[OSM] Skipped (--skip-osm).")
        osm_stations = []
    else:
        try:
            osm_stations = fetch_osm_sample(state_abbr=args.state)
        except Exception as exc:
            print(f"[OSM] Warning: Overpass fetch failed ({exc}). Continuing without OSM.")
            osm_stations = []

    if not (nrel_stations or ocm_stations or osm_stations):
        print("[ERROR] All data sources failed; no stations fetched.", file=sys.stderr)
        return 1

    merged = deduplicate_stations([nrel_stations, ocm_stations, osm_stations])

    sqlite_path = os.path.join(args.out_dir, "ev_stations_us.sqlite")
    json_path = os.path.join(args.out_dir, "ev_stations_us.json")
    manifest_path = os.path.join(args.out_dir, "manifest.json")

    write_sqlite(merged, sqlite_path)

    # Export JSON compatible with VoltMap US Bulk Import (NREL-style fields)
    json_records = [
        {
            "id": s["id"],
            "station_name": s["name"],
            "street_address": s["address"],
            "city": s["city"],
            "state": s["state"],
            "zip": s.get("zip", ""),
            "latitude": s["lat"],
            "longitude": s["lon"],
            "ev_network": s["network"],
            "ev_connector_types": s["connectors"],
            "ev_dc_fast_num": s["ports_total"] if s["max_kw"] >= 50 else 0,
            "ev_level2_evse_num": s["ports_total"] if s["max_kw"] < 50 else 0,
            "access_days_time": s["hours"],
            "date_last_confirmed": s["updated"],
        }
        for s in merged
    ]
    with open(json_path, "w", encoding="utf-8") as f:
        json.dump(json_records, f, separators=(",", ":"))

    manifest = {
        "version": datetime.datetime.now(datetime.timezone.utc).strftime("v%Y.%m.%d"),
        "generated_at_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "station_count": len(merged),
        "sources": {
            "nrel_afdc": len(nrel_stations),
            "open_charge_map": len(ocm_stations),
            "openstreetmap": len(osm_stations),
        },
        "files": {
            "sqlite": {"filename": "ev_stations_us.sqlite", "bytes": os.path.getsize(sqlite_path), "sha256": sha256_file(sqlite_path)},
            "json": {"filename": "ev_stations_us.json", "bytes": os.path.getsize(json_path), "sha256": sha256_file(json_path)},
        },
    }
    with open(manifest_path, "w", encoding="utf-8") as f:
        json.dump(manifest, f, indent=2)

    print(f"[DONE] Wrote {len(merged):,} stations to {args.out_dir}/")
    return 0


if __name__ == "__main__":
    sys.exit(main())