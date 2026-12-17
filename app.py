import os
import re
import json
import time
import math
import socket
import sqlite3
import threading
import datetime
import urllib.request
import urllib.parse
import xml.etree.ElementTree as ET
from flask import Flask, request, jsonify, render_template_string, Response

app = Flask(__name__)

# --- CHEMINS & PERSISTANCE ---
DATA_DIR = "/data" if os.path.isdir("/data") else "."
os.makedirs(DATA_DIR, exist_ok=True)
CONFIG_PATH = os.path.join(DATA_DIR, "config.env")
DB_PATH = os.path.join(DATA_DIR, "logbook_mqs.db")
LOGS_DIR = "/logs" if os.path.isdir("/logs") else os.path.join(DATA_DIR, "logs")
os.makedirs(LOGS_DIR, exist_ok=True)

DEFAULT_CONFIG_TEMPLATE = """# --- STATION LOGBOOK MQS ---
MY_CALL=
MY_GRID=
SETUP_DONE=0

# --- QRZ.COM (Optionnel) ---
QRZ_API_KEY=
QRZ_USER=
QRZ_PASS=

# --- HAMQTH.COM (Optionnel) ---
HAMQTH_USER=
HAMQTH_PASS=

# --- RESEAU & UDP ---
UDP_PORT=2237
AUTO_LOG_UDP=1
"""

def ensure_config():
    if not os.path.exists(CONFIG_PATH):
        with open(CONFIG_PATH, "w", encoding="utf-8") as f:
            f.write(DEFAULT_CONFIG_TEMPLATE.strip() + "\n")

def read_config():
    ensure_config()
    cfg = {}
    with open(CONFIG_PATH, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            cfg[k.strip()] = v.strip()
    return cfg

def write_config(updates):
    cfg = read_config()
    cfg.update(updates)
    lines = [
        "# --- STATION LOGBOOK MQS ---",
        f"MY_CALL={cfg.get('MY_CALL', '')}",
        f"MY_GRID={cfg.get('MY_GRID', '')}",
        f"SETUP_DONE={cfg.get('SETUP_DONE', '0')}",
        "",
        "# --- QRZ.COM (Optionnel) ---",
        f"QRZ_API_KEY={cfg.get('QRZ_API_KEY', '')}",
        f"QRZ_USER={cfg.get('QRZ_USER', '')}",
        f"QRZ_PASS={cfg.get('QRZ_PASS', '')}",
        "",
        "# --- HAMQTH.COM (Optionnel) ---",
        f"HAMQTH_USER={cfg.get('HAMQTH_USER', '')}",
        f"HAMQTH_PASS={cfg.get('HAMQTH_PASS', '')}",
        "",
        "# --- RESEAU & UDP ---",
        f"UDP_PORT={cfg.get('UDP_PORT', '2237')}",
        f"AUTO_LOG_UDP={cfg.get('AUTO_LOG_UDP', '1')}",
    ]
    with open(CONFIG_PATH, "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    return cfg

# --- BASE DE DONNEES SQLITE ---
def get_db():
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn

def init_db():
    conn = get_db()
    conn.execute("""
        CREATE TABLE IF NOT EXISTS qsos (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            call TEXT NOT NULL,
            qso_date TEXT NOT NULL,
            time_on TEXT NOT NULL,
            band TEXT,
            freq TEXT,
            mode TEXT,
            rst_sent TEXT,
            rst_rcvd TEXT,
            gridsquare TEXT,
            name TEXT,
            country TEXT,
            lat REAL,
            lon REAL,
            comment TEXT,
            source TEXT DEFAULT 'MANUAL',
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)
    conn.commit()
    conn.close()

ensure_config()
init_db()

# --- OUTILS GEODESIQUES & MAIDENHEAD ---
def grid_to_latlon(grid):
    if not grid:
        return None, None
    g = grid.strip().upper()
    if len(g) < 4:
        return None, None
    try:
        lon = (ord(g[0]) - ord('A')) * 20.0 - 180.0
        lat = (ord(g[1]) - ord('A')) * 10.0 - 90.0
        lon += int(g[2]) * 2.0
        lat += int(g[3]) * 1.0
        if len(g) >= 6:
            lon += (ord(g[4]) - ord('A')) * (2.0 / 24.0) + (1.0 / 24.0)
            lat += (ord(g[5]) - ord('A')) * (1.0 / 24.0) + (0.5 / 24.0)
        else:
            lon += 1.0
            lat += 0.5
        return round(lat, 5), round(lon, 5)
    except Exception:
        return None, None

def haversine_km(lat1, lon1, lat2, lon2):
    if None in (lat1, lon1, lat2, lon2):
        return None
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return round(2 * r * math.atan2(math.sqrt(a), math.sqrt(1 - a)))

def bearing_deg(lat1, lon1, lat2, lon2):
    if None in (lat1, lon1, lat2, lon2):
        return None
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dl = math.radians(lon2 - lon1)
    x = math.sin(dl) * math.cos(p2)
    y = math.cos(p1) * math.sin(p2) - math.sin(p1) * math.cos(p2) * math.cos(dl)
    return round((math.degrees(math.atan2(x, y)) + 360) % 360)

def freq_to_band(freq_mhz):
    try:
        f = float(freq_mhz)
        if 1.8 <= f <= 2.0: return "160m"
        if 3.5 <= f <= 4.0: return "80m"
        if 5.0 <= f <= 5.5: return "60m"
        if 7.0 <= f <= 7.3: return "40m"
        if 10.1 <= f <= 10.15: return "30m"
        if 14.0 <= f <= 14.35: return "20m"
        if 18.068 <= f <= 18.168: return "17m"
        if 21.0 <= f <= 21.45: return "15m"
        if 24.89 <= f <= 24.99: return "12m"
        if 28.0 <= f <= 29.7: return "10m"
        if 50.0 <= f <= 54.0: return "6m"
        if 144.0 <= f <= 148.0: return "2m"
        if 430.0 <= f <= 440.0: return "70cm"
    except Exception:
        pass
    return ""

# --- RECHERCHE INDICATIFS EN CASCADE (QRZ -> HAMQTH -> HAMDB) ---
_qrz_session = {"key": None, "ts": 0}
_hamqth_session = {"id": None, "ts": 0}

def lookup_qrz(call, cfg):
    user = cfg.get("QRZ_USER", "")
    pwd = cfg.get("QRZ_PASS", "")
    if not user or not pwd:
        return None
    try:
        if not _qrz_session["key"] or (time.time() - _qrz_session["ts"] > 3000):
            url = f"https://xmldata.qrz.com/xml/current/?username={urllib.parse.quote(user)};password={urllib.parse.quote(pwd)};agent=logbook_mqs"
            xml_data = urllib.request.urlopen(url, timeout=6).read()
            root = ET.fromstring(xml_data)
            ns = {"q": "http://xmldata.qrz.com"}
            key_el = root.find(".//q:Key", ns)
            if key_el is not None and key_el.text:
                _qrz_session["key"] = key_el.text
                _qrz_session["ts"] = time.time()
        if not _qrz_session["key"]:
            return None
        url = f"https://xmldata.qrz.com/xml/current/?s={_qrz_session['key']};callsign={urllib.parse.quote(call)}"
        xml_data = urllib.request.urlopen(url, timeout=6).read()
        root = ET.fromstring(xml_data)
        ns = {"q": "http://xmldata.qrz.com"}
        cs = root.find(".//q:Callsign", ns)
        if cs is None:
            return None
        def get_t(tag):
            el = cs.find(f"q:{tag}", ns)
            return el.text.strip() if el is not None and el.text else ""
        fname = get_t("fname")
        lname = get_t("name")
        grid = get_t("grid")
        lat, lon = get_t("lat"), get_t("lon")
        lat_f = float(lat) if lat else None
        lon_f = float(lon) if lon else None
        if (lat_f is None or lon_f is None) and grid:
            lat_f, lon_f = grid_to_latlon(grid)
        return {
            "source": "QRZ.com",
            "call": call.upper(),
            "name": f"{fname} {lname}".strip(),
            "country": get_t("country"),
            "grid": grid,
            "lat": lat_f,
            "lon": lon_f,
            "qth": get_t("addr2")
        }
    except Exception:
        _qrz_session["key"] = None
        return None

def lookup_hamqth(call, cfg):
    user = cfg.get("HAMQTH_USER", "")
    pwd = cfg.get("HAMQTH_PASS", "")
    if not user or not pwd:
        return None
    try:
        if not _hamqth_session["id"] or (time.time() - _hamqth_session["ts"] > 3000):
            url = f"https://www.hamqth.com/xml.php?u={urllib.parse.quote(user)}&p={urllib.parse.quote(pwd)}&prg=logbook_mqs"
            xml_data = urllib.request.urlopen(url, timeout=6).read()
            root = ET.fromstring(xml_data)
            ns = {"h": "https://www.hamqth.com"}
            sid = root.find(".//h:session_id", ns)
            if sid is not None and sid.text:
                _hamqth_session["id"] = sid.text
                _hamqth_session["ts"] = time.time()
        if not _hamqth_session["id"]:
            return None
        url = f"https://www.hamqth.com/xml.php?id={_hamqth_session['id']}&callsign={urllib.parse.quote(call)}&prg=logbook_mqs"
        xml_data = urllib.request.urlopen(url, timeout=6).read()
        root = ET.fromstring(xml_data)
        ns = {"h": "https://www.hamqth.com"}
        srch = root.find(".//h:search", ns)
        if srch is None:
            return None
        def get_t(tag):
            el = srch.find(f"h:{tag}", ns)
            return el.text.strip() if el is not None and el.text else ""
        grid = get_t("grid")
        lat, lon = get_t("latitude"), get_t("longitude")
        lat_f = float(lat) if lat else None
        lon_f = float(lon) if lon else None
        if (lat_f is None or lon_f is None) and grid:
            lat_f, lon_f = grid_to_latlon(grid)
        return {
            "source": "HamQTH",
            "call": call.upper(),
            "name": get_t("nick") or get_t("adr_name"),
            "country": get_t("country"),
            "grid": grid,
            "lat": lat_f,
            "lon": lon_f,
            "qth": get_t("qth")
        }
    except Exception:
        _hamqth_session["id"] = None
        return None

def lookup_hamdb(call):
    try:
        url = f"https://api.hamdb.org/v1/{urllib.parse.quote(call)}/json/logbook_mqs"
        req = urllib.request.Request(url, headers={"User-Agent": "logbook_mqs/1.0"})
        data = json.loads(urllib.request.urlopen(req, timeout=6).read().decode("utf-8"))
        cs = data.get("hamdb", {}).get("callsign", {})
        if not cs or cs.get("call") == "NOT_FOUND":
            return None
        grid = cs.get("grid", "")
        lat = float(cs["lat"]) if cs.get("lat") else None
        lon = float(cs["lon"]) if cs.get("lon") else None
        if (lat is None or lon is None) and grid:
            lat, lon = grid_to_latlon(grid)
        return {
            "source": "HamDB",
            "call": call.upper(),
            "name": f"{cs.get('fname', '')} {cs.get('name', '')}".strip(),
            "country": cs.get("country", ""),
            "grid": grid,
            "lat": lat,
            "lon": lon,
            "qth": cs.get("addr2", "")
        }
    except Exception:
        return None

def cascade_lookup(call):
    clean = call.strip().upper()
    if not clean:
        return {"found": False}
    cfg = read_config()
    res = lookup_qrz(clean, cfg) or lookup_hamqth(clean, cfg) or lookup_hamdb(clean)
    if not res:
        res = {"source": "Local", "call": clean, "name": "", "country": "", "grid": "", "lat": None, "lon": None, "qth": ""}
    my_lat, my_lon = grid_to_latlon(cfg.get("MY_GRID", ""))
    res["distance_km"] = haversine_km(my_lat, my_lon, res.get("lat"), res.get("lon"))
    res["bearing"] = bearing_deg(my_lat, my_lon, res.get("lat"), res.get("lon"))
    res["found"] = True
    return res

# --- PARSEUR ADIF ---
def parse_adif_records(content):
    records = []
    parts = re.split(r"<eor>", content, flags=re.IGNORECASE)
    for part in parts[:-1]:
        if "<eoh>" in part.lower():
            part = re.split(r"<eoh>", part, flags=re.IGNORECASE)[-1]
        fields = {}
        for m in re.finditer(r"<([a-zA-Z0-9_]+):(\d+)(?::[^>]*)?>", part):
            tag = m.group(1).lower()
            length = int(m.group(2))
            start = m.end()
            val = part[start:start + length].strip()
            fields[tag] = val
        if fields.get("call"):
            records.append(fields)
    return records

def insert_qso_dict(d, source="MANUAL"):
    call = (d.get("call") or "").strip().upper()
    if not call:
        return False
    qso_date = (d.get("qso_date") or datetime.datetime.utcnow().strftime("%Y%m%d")).replace("-", "")
    time_on = (d.get("time_on") or datetime.datetime.utcnow().strftime("%H%M")).replace(":", "")[:4]
    freq = str(d.get("freq") or "").strip()
    band = (d.get("band") or "").strip().lower()
    if not band and freq:
        band = freq_to_band(freq)
    mode = (d.get("mode") or "SSB").strip().upper()
    rst_sent = str(d.get("rst_sent") or ("599" if mode in ("CW", "RTTY") else ("-10" if mode in ("FT8", "FT4", "JS8") else "59"))).strip()
    rst_rcvd = str(d.get("rst_rcvd") or rst_sent).strip()
    grid = (d.get("gridsquare") or d.get("grid") or "").strip()
    name = (d.get("name") or "").strip()
    country = (d.get("country") or "").strip()
    comment = (d.get("comment") or "").strip()
    lat = d.get("lat")
    lon = d.get("lon")
    if (lat is None or lon is None) and grid:
        lat, lon = grid_to_latlon(grid)

    conn = get_db()
    dup = conn.execute(
        "SELECT id FROM qsos WHERE call=? AND qso_date=? AND substr(time_on,1,4)=? AND mode=?",
        (call, qso_date, time_on, mode)
    ).fetchone()
    if dup:
        conn.close()
        return False
    conn.execute(
        """INSERT INTO qsos (call, qso_date, time_on, band, freq, mode, rst_sent, rst_rcvd, gridsquare, name, country, lat, lon, comment, source)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
        (call, qso_date, time_on, band, freq, mode, rst_sent, rst_rcvd, grid, name, country, lat, lon, comment, source)
    )
    conn.commit()
    conn.close()
    return True

# --- ECOUTEUR UDP WSJT-X / JTDX (PORT 2237) ---
udp_live_events = []
udp_status = {"listening": False, "port": 2237, "last_client": "", "last_mode": "", "last_freq": "", "rx_count": 0}

class QDataStreamReader:
    def __init__(self, buf):
        self.buf = buf
        self.pos = 0

    def u8(self):
        v = self.buf[self.pos]
        self.pos += 1
        return v

    def u32(self):
        v = int.from_bytes(self.buf[self.pos:self.pos+4], "big")
        self.pos += 4
        return v

    def i32(self):
        v = int.from_bytes(self.buf[self.pos:self.pos+4], "big", signed=True)
        self.pos += 4
        return v

    def u64(self):
        v = int.from_bytes(self.buf[self.pos:self.pos+8], "big")
        self.pos += 8
        return v

    def bool(self):
        return self.u8() != 0

    def utf8(self):
        length = self.u32()
        if length == 0xFFFFFFFF or length == 0:
            return ""
        s = self.buf[self.pos:self.pos+length].decode("utf-8", errors="ignore")
        self.pos += length
        return s

def udp_listener_loop():
    cfg = read_config()
    port = int(cfg.get("UDP_PORT") or 2237)
    udp_status["port"] = port
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        sock.bind(("0.0.0.0", port))
        udp_status["listening"] = True
    except Exception as e:
        udp_status["listening"] = False
        udp_status["error"] = str(e)
        return

    while True:
        try:
            data, addr = sock.recvfrom(4096)
            if len(data) < 12:
                continue
            magic = int.from_bytes(data[0:4], "big")
            if magic != 0xADBCCBDA:
                continue
            r = QDataStreamReader(data[8:])
            msg_type = r.u32()
            client_id = r.utf8()
            udp_status["last_client"] = client_id or addr[0]
            udp_status["rx_count"] += 1

            if msg_type == 1:  # Status
                dial_freq = r.u64()
                mode = r.utf8()
                dx_call = r.utf8()
                report = r.utf8()
                tx_mode = r.utf8()
                tx_enabled = r.bool()
                transmitting = r.bool()
                decoding = r.bool()
                freq_mhz = f"{dial_freq / 1e6:.6f}".rstrip("0").rstrip(".")
                udp_status["last_mode"] = mode
                udp_status["last_freq"] = freq_mhz
                udp_live_events.insert(0, {
                    "ts": datetime.datetime.utcnow().strftime("%H:%M:%S"),
                    "type": "STATUS",
                    "client": client_id,
                    "call": dx_call,
                    "mode": mode,
                    "freq": freq_mhz,
                    "msg": f"TX={transmitting} | DX={dx_call or '-'} | {freq_mhz} MHz ({mode})"
                })
            elif msg_type == 2:  # Decode
                is_new = r.bool()
                ms_midnight = r.u32()
                snr = r.i32()
                dt = int.from_bytes(r.buf[r.pos:r.pos+8], "big")
                r.pos += 8
                df = r.u32()
                mode = r.utf8()
                message = r.utf8()
                udp_live_events.insert(0, {
                    "ts": datetime.datetime.utcnow().strftime("%H:%M:%S"),
                    "type": "DECODE",
                    "client": client_id,
                    "snr": f"{snr:+d} dB",
                    "df": f"{df} Hz",
                    "mode": mode,
                    "msg": message
                })
            elif msg_type == 5:  # QSO Logged
                r.pos += 13  # QDateTime off
                dx_call = r.utf8()
                dx_grid = r.utf8()
                tx_freq = r.u64()
                mode = r.utf8()
                rst_sent = r.utf8()
                rst_rcvd = r.utf8()
                tx_power = r.utf8()
                comments = r.utf8()
                name = r.utf8()
                freq_mhz = f"{tx_freq / 1e6:.6f}".rstrip("0").rstrip(".")
                info = cascade_lookup(dx_call) if dx_call else {}
                qso_payload = {
                    "call": dx_call,
                    "freq": freq_mhz,
                    "band": freq_to_band(freq_mhz),
                    "mode": mode,
                    "rst_sent": rst_sent,
                    "rst_rcvd": rst_rcvd,
                    "gridsquare": dx_grid or info.get("grid", ""),
                    "name": name or info.get("name", ""),
                    "country": info.get("country", ""),
                    "lat": info.get("lat"),
                    "lon": info.get("lon"),
                    "comment": comments
                }
                if read_config().get("AUTO_LOG_UDP", "1") == "1":
                    insert_qso_dict(qso_payload, source=client_id or "WSJT-X/JTDX")
                udp_live_events.insert(0, {
                    "ts": datetime.datetime.utcnow().strftime("%H:%M:%S"),
                    "type": "QSO_LOGGED",
                    "client": client_id,
                    "call": dx_call,
                    "mode": mode,
                    "freq": freq_mhz,
                    "msg": f"QSO enregistré : {dx_call} ({mode} {freq_mhz} MHz) {dx_grid}"
                })
            elif msg_type == 12:  # Logged ADIF
                adif_str = r.utf8()
                for rec in parse_adif_records(adif_str):
                    if read_config().get("AUTO_LOG_UDP", "1") == "1":
                        insert_qso_dict(rec, source=client_id or "ADIF-UDP")
                    udp_live_events.insert(0, {
                        "ts": datetime.datetime.utcnow().strftime("%H:%M:%S"),
                        "type": "ADIF_LOGGED",
                        "client": client_id,
                        "call": rec.get("call", ""),
                        "msg": f"ADIF UDP reçu : {rec.get('call', '')}"
                    })

            if len(udp_live_events) > 80:
                del udp_live_events[80:]
        except Exception:
            time.sleep(0.2)

threading.Thread(target=udp_listener_loop, daemon=True).start()

# --- ROUTES API ---
@app.route("/api/config", methods=["GET", "POST"])
def api_config():
    if request.method == "POST":
        data = request.get_json(force=True) or {}
        if "MY_CALL" in data:
            data["MY_CALL"] = data["MY_CALL"].strip().upper()
        if "MY_GRID" in data:
            data["MY_GRID"] = data["MY_GRID"].strip()
        cfg = write_config(data)
        lat, lon = grid_to_latlon(cfg.get("MY_GRID", ""))
        cfg["MY_LAT"] = lat
        cfg["MY_LON"] = lon
        return jsonify(cfg)
    cfg = read_config()
    lat, lon = grid_to_latlon(cfg.get("MY_GRID", ""))
    cfg["MY_LAT"] = lat
    cfg["MY_LON"] = lon
    return jsonify(cfg)

@app.route("/api/lookup/<path:call>")
def api_lookup(call):
    return jsonify(cascade_lookup(call))

@app.route("/api/qsos", methods=["GET", "POST"])
def api_qsos():
    if request.method == "POST":
        data = request.get_json(force=True) or {}
        ok = insert_qso_dict(data, source="MANUAL")
        return jsonify({"ok": ok})
    conn = get_db()
    rows = conn.execute("SELECT * FROM qsos ORDER BY qso_date DESC, time_on DESC, id DESC").fetchall()
    conn.close()
    cfg = read_config()
    my_lat, my_lon = grid_to_latlon(cfg.get("MY_GRID", ""))
    result = []
    for r in rows:
        item = dict(r)
        if (item.get("lat") is None or item.get("lon") is None) and item.get("gridsquare"):
            item["lat"], item["lon"] = grid_to_latlon(item["gridsquare"])
        item["distance_km"] = haversine_km(my_lat, my_lon, item.get("lat"), item.get("lon"))
        item["bearing"] = bearing_deg(my_lat, my_lon, item.get("lat"), item.get("lon"))
        result.append(item)
    return jsonify(result)

@app.route("/api/qsos/<int:qso_id>", methods=["DELETE"])
def api_delete_qso(qso_id):
    conn = get_db()
    conn.execute("DELETE FROM qsos WHERE id=?", (qso_id,))
    conn.commit()
    conn.close()
    return jsonify({"ok": True})

@app.route("/api/import_adif", methods=["POST"])
def api_import_adif():
    if "file" in request.files:
        raw = request.files["file"].read()
        try:
            content = raw.decode("utf-8")
        except UnicodeDecodeError:
            content = raw.decode("latin-1", errors="ignore")
    else:
        content = (request.get_json(force=True) or {}).get("adif", "")

    recs = parse_adif_records(content)
    total = len(recs)

    def generate():
        imported = 0
        skipped = 0
        step = max(1, total // 40) if total else 1
        for i, r in enumerate(recs, 1):
            if insert_qso_dict(r, source="ADIF"):
                imported += 1
            else:
                skipped += 1
            if i % step == 0 or i == total:
                pct = int((i / total) * 100) if total else 100
                yield json.dumps({
                    "done": False,
                    "current": i,
                    "total": total,
                    "imported": imported,
                    "skipped": skipped,
                    "pct": pct
                }) + "\n"
        yield json.dumps({
            "done": True,
            "current": total,
            "total": total,
            "imported": imported,
            "skipped": skipped,
            "pct": 100
        }) + "\n"

    return Response(generate(), mimetype="application/x-ndjson")

@app.route("/api/export_adif")
def api_export_adif():
    conn = get_db()
    rows = conn.execute("SELECT * FROM qsos ORDER BY qso_date ASC, time_on ASC").fetchall()
    conn.close()
    out = ["Generated by logbook_mqs\n<adif_ver:5>3.1.4\n<programid:11>logbook_mqs\n<eoh>\n"]
    for r in rows:
        line = ""
        for k in ("call", "qso_date", "time_on", "band", "freq", "mode", "rst_sent", "rst_rcvd", "gridsquare", "name", "country", "comment"):
            val = str(r[k] or "").strip()
            if val:
                line += f"<{k}:{len(val)}>{val} "
        line += "<eor>\n"
        out.append(line)
    return Response("".join(out), mimetype="text/plain", headers={"Content-Disposition": "attachment; filename=logbook_mqs_export.adi"})

@app.route("/api/dxspots")
def api_dxspots():
    try:
        url = "https://www.hamqth.com/dxc_csv.php?limit=45"
        req = urllib.request.Request(url, headers={"User-Agent": "logbook_mqs/1.0"})
        raw = urllib.request.urlopen(req, timeout=8).read().decode("utf-8", errors="ignore")
        spots = []
        for line in raw.splitlines():
            parts = line.split("^")
            if len(parts) >= 5:
                freq_khz = parts[1].strip()
                try:
                    freq_mhz = f"{float(freq_khz)/1000.0:.3f}"
                except Exception:
                    freq_mhz = freq_khz
                spots.append({
                    "spotter": parts[0].strip(),
                    "freq_khz": freq_khz,
                    "freq_mhz": freq_mhz,
                    "band": freq_to_band(freq_mhz),
                    "dx_call": parts[2].strip(),
                    "comment": parts[3].strip(),
                    "time": parts[4].strip(),
                    "country": parts[8].strip() if len(parts) > 8 else ""
                })
        return jsonify({"ok": True, "spots": spots})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e), "spots": []})

@app.route("/api/udp_status")
def api_udp_status():
    return jsonify({"status": udp_status, "events": udp_live_events[:40]})

# --- INTERFACE WEB COMPLETE ---
HTML_PAGE = r"""<!DOCTYPE html>
<html lang="fr">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>logbook_mqs — Station Radioamateur</title>
<link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css"/>
<script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js"></script>
<script src="https://unpkg.com/@joergdietrich/leaflet.terminator@1.1.0/L.Terminator.js"></script>
<style>
  :root {
    --bg: #0b1120;
    --panel: #131c31;
    --panel-2: #1a2642;
    --border: #263554;
    --accent: #38bdf8;
    --accent-2: #10b981;
    --warn: #f59e0b;
    --danger: #ef4444;
    --text: #e2e8f0;
    --muted: #94a3b8;
  }
  * { box-sizing: border-box; margin: 0; padding: 0; }
  body { font-family: 'Segoe UI', system-ui, -apple-system, sans-serif; background: var(--bg); color: var(--text); min-height: 100vh; }

  /* BANDEAU DEFILANT BIENVENUE */
  .welcome-overlay {
    position: fixed; inset: 0; background: radial-gradient(circle at top, #172554, #090d16 75%);
    z-index: 9999; display: none; flex-direction: column; align-items: center; justify-content: center; padding: 20px;
  }
  .marquee-wrap {
    width: 100%; max-width: 900px; overflow: hidden; border-top: 1px solid #334155; border-bottom: 1px solid #334155;
    padding: 12px 0; margin-bottom: 24px; background: rgba(15, 23, 42, 0.75); border-radius: 8px;
  }
  .marquee-track {
    display: inline-block; white-space: nowrap; font-size: 1.25rem; font-weight: 700; color: var(--accent);
    animation: scrollWelcome 22s linear infinite;
  }
  @keyframes scrollWelcome {
    0% { transform: translateX(100%); }
    100% { transform: translateX(-100%); }
  }
  .welcome-card {
    background: var(--panel); border: 1px solid var(--border); border-radius: 16px;
    padding: 28px; width: 100%; max-width: 520px; box-shadow: 0 25px 60px rgba(0,0,0,0.6);
  }
  .welcome-card h1 { font-size: 1.5rem; margin-bottom: 8px; color: #fff; }
  .welcome-card p { color: var(--muted); font-size: 0.92rem; margin-bottom: 20px; line-height: 1.5; }

  /* NAVIGATION UNIQUE EN HAUT */
  nav.top-nav {
    display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: 8px;
    padding: 10px 18px; background: #0f172a; border-bottom: 1px solid var(--border);
  }
  .tabs-group {
    display: flex; flex-wrap: wrap; align-items: center; gap: 6px;
  }
  .tab-btn {
    background: var(--panel); color: var(--muted); border: 1px solid var(--border); padding: 8px 13px;
    border-radius: 8px; cursor: pointer; font-weight: 600; font-size: 0.87rem; transition: 0.15s;
    text-decoration: none; display: inline-flex; align-items: center; gap: 5px;
  }
  .tab-btn:hover { color: #fff; border-color: var(--accent); }
  .tab-btn.active { background: var(--accent); color: #08101e; border-color: var(--accent); }
  .tab-btn.adif-btn { background: var(--panel-2); color: var(--text); }
  .utc-clock { font-family: monospace; font-size: 0.98rem; color: var(--accent-2); font-weight: 700; white-space: nowrap; }

  /* BADGE STATION GRAVE SOUS ENREGISTRER */
  .station-badge {
    margin-top: 14px;
    padding: 12px 18px;
    border-radius: 12px;
    border: 1.5px solid rgba(212, 175, 55, 0.55);
    background: linear-gradient(135deg, #1b2838 0%, #0f1c2e 55%, #1c3144 100%);
    box-shadow: 0 0 14px rgba(56, 189, 248, 0.18), inset 0 1px 0 rgba(255, 255, 255, 0.14);
    display: flex;
    align-items: center;
    justify-content: center;
    gap: 10px;
    font-size: 1.05rem;
    color: #e6c677;
    letter-spacing: 0.4px;
  }
  .station-badge strong { color: #ffffff; }
  .station-flag {
    height: 20px;
    width: auto;
    border-radius: 3px;
    box-shadow: 0 0 4px rgba(0, 0, 0, 0.5);
  }

  main { padding: 16px 18px; max-width: 1600px; margin: 0 auto; }
  .tab-panel { display: none; }
  .tab-panel.active { display: block; }

  /* GRILLES & CARTES */
  .grid-2 { display: grid; grid-template-columns: 1.35fr 1fr; gap: 16px; }
  @media (max-width: 1050px) { .grid-2 { grid-template-columns: 1fr; } }
  .card { background: var(--panel); border: 1px solid var(--border); border-radius: 12px; padding: 16px; margin-bottom: 16px; }
  .card h2 { font-size: 1.05rem; margin-bottom: 12px; color: #fff; display: flex; align-items: center; justify-content: space-between; flex-wrap: wrap; gap: 10px; }

  #map { height: 430px; width: 100%; border-radius: 10px; border: 1px solid var(--border); background: #070d19; }

  /* FORMULAIRES */
  .form-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(120px, 1fr)); gap: 10px; }
  label { display: block; font-size: 0.78rem; color: var(--muted); margin-bottom: 4px; font-weight: 600; }
  input, select, textarea {
    width: 100%; background: #0b1222; border: 1px solid var(--border); color: #fff;
    padding: 8px 10px; border-radius: 7px; font-size: 0.9rem;
  }
  input:focus, select:focus, textarea:focus { outline: none; border-color: var(--accent); }
  .btn {
    background: var(--accent); color: #07101d; border: none; padding: 9px 15px; border-radius: 8px;
    font-weight: 700; cursor: pointer; font-size: 0.9rem; display: inline-flex; align-items: center; gap: 6px;
  }
  .btn:hover { filter: brightness(1.08); }
  .btn-green { background: var(--accent-2); color: #04130d; }
  .btn-warn { background: var(--warn); color: #160d00; }
  .btn-danger { background: var(--danger); color: #fff; padding: 4px 8px; font-size: 0.78rem; }
  .btn-ghost { background: var(--panel-2); color: var(--text); border: 1px solid var(--border); }

  /* TABLEAUX */
  .table-wrap { overflow-x: auto; max-height: 460px; }
  table { width: 100%; border-collapse: collapse; font-size: 0.86rem; }
  th, td { padding: 9px 10px; border-bottom: 1px solid var(--border); text-align: left; white-space: nowrap; }
  th { background: #0f172a; color: var(--muted); position: sticky; top: 0; z-index: 2; }
  tr:hover { background: rgba(56, 189, 248, 0.06); }
  .badge { padding: 2px 8px; border-radius: 999px; font-size: 0.75rem; font-weight: 700; background: var(--panel-2); color: var(--accent); }

  /* STATS KPI */
  .kpi-row { display: grid; grid-template-columns: repeat(auto-fit, minmax(170px, 1fr)); gap: 12px; margin-bottom: 16px; }
  .kpi { background: var(--panel); border: 1px solid var(--border); border-radius: 12px; padding: 14px; }
  .kpi .val { font-size: 1.7rem; font-weight: 800; color: var(--accent); }
  .kpi .lbl { font-size: 0.82rem; color: var(--muted); margin-top: 2px; }

  .prop-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(320px, 1fr)); gap: 16px; }
  .prop-grid img { width: 100%; border-radius: 10px; border: 1px solid var(--border); background: #000; }
</style>
</head>
<body>

<!-- ASSISTANT DE BIENVENUE MULTILINGUE -->
<div class="welcome-overlay" id="welcomeOverlay">
  <div class="marquee-wrap">
    <div class="marquee-track">
      73 • مرحبا بكم في سجل الاتصالات • Bienvenue sur votre Carnet de Trafic • Welcome to logbook_mqs • Bienvenidos • Benvenuti • Willkommen • 73 DX !
    </div>
  </div>
  <div class="welcome-card">
    <h1>Configuration initiale de la station</h1>
    <p>Renseignez votre indicatif radioamateur et votre Maidenhead Locator pour centrer la carte mondiale, calculer les distances DX et activer le journal de trafic.</p>
    <div style="margin-bottom:14px;">
      <label>Mon Indicatif (Callsign) *</label>
      <input type="text" id="wizCall" placeholder="Ex: CN8DN" style="text-transform:uppercase; font-weight:700;">
    </div>
    <div style="margin-bottom:20px;">
      <label>Mon Locator (Maidenhead Grid) *</label>
      <input type="text" id="wizGrid" placeholder="Ex: IM53rf">
    </div>
    <button class="btn btn-green" style="width:100%; justify-content:center; font-size:1rem; padding:12px;" onclick="finishWizard()">
      Suivant / Next ➔
    </button>
  </div>
</div>

<!-- BARRE D'ONGLETS UNIQUE EN HAUT (SANS TITRE logbook_mqs A GAUCHE) -->
<nav class="top-nav">
  <div class="tabs-group">
    <button class="tab-btn active" onclick="openTab('tab-map', this)">🌍 Carte & Trafic</button>
    <button class="tab-btn" onclick="openTab('tab-dx', this)">📍 DX Spots</button>
    <button class="tab-btn" onclick="openTab('tab-udp', this)">📡 JTDX / WSJT-X</button>
    <button class="tab-btn" onclick="openTab('tab-stats', this)">📊 Statistiques</button>
    <button class="tab-btn" onclick="openTab('tab-prop', this)">☀️ Propagation</button>
    <button class="tab-btn" onclick="openTab('tab-contact', this)">✉️ Contact @</button>
    <button class="tab-btn" onclick="openTab('tab-settings', this)">⚙️ Réglages</button>
    <label class="tab-btn adif-btn" style="margin:0;">
      📥 Import ADIF <input type="file" accept=".adi,.adif" style="display:none;" onchange="importAdifFile(this)">
    </label>
    <a href="/api/export_adif" class="tab-btn adif-btn">📤 Export ADIF</a>
  </div>
  <span class="utc-clock" id="utcClock">00:00:00 UTC</span>
</nav>

<main>
  <!-- ONGLET 1 : CARTE & TRAFIC -->
  <section id="tab-map" class="tab-panel active">
    <div class="grid-2">
      <div class="card">
        <h2>
          <span>Carte Mondiale & Terminateur Gris</span>
          <span style="font-size:0.8rem; color:var(--muted);" id="mapCounter">0 QSO tracés</span>
        </h2>
        <div id="map"></div>
      </div>

      <div class="card">
        <h2>Nouveau QSO (Recherche en cascade QRZ / HamQTH / HamDB)</h2>
        <div class="form-grid" style="margin-bottom:10px;">
          <div>
            <label>Indicatif DX *</label>
            <input type="text" id="qCall" placeholder="Ex: F5ABC" style="text-transform:uppercase; font-weight:700;" onkeydown="if(event.key==='Enter') lookupCall()">
          </div>
          <div style="display:flex; align-items:flex-end;">
            <button class="btn" style="width:100%; justify-content:center;" onclick="lookupCall()">🔍 Rechercher</button>
          </div>
          <div>
            <label>Fréquence (MHz)</label>
            <input type="text" id="qFreq" placeholder="14.07
