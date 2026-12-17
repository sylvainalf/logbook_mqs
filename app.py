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

  .grid-2 { display: grid; grid-template-columns: 1.35fr 1fr; gap: 16px; }
  @media (max-width: 1050px) { .grid-2 { grid-template-columns: 1fr; } }
  .card { background: var(--panel); border: 1px solid var(--border); border-radius: 12px; padding: 16px; margin-bottom: 16px; }
  .card h2 { font-size: 1.05rem; margin-bottom: 12px; color: #fff; display: flex; align-items: center; justify-content: space-between; flex-wrap: wrap; gap: 10px; }

  #map { height: 430px; width: 100%; border-radius: 10px; border: 1px solid var(--border); background: #070d19; }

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

  .table-wrap { overflow-x: auto; max-height: 460px; }
  table { width: 100%; border-collapse: collapse; font-size: 0.86rem; }
  th, td { padding: 9px 10px; border-bottom: 1px solid var(--border); text-align: left; white-space: nowrap; }
  th { background: #0f172a; color: var(--muted); position: sticky; top: 0; z-index: 2; }
  tr:hover { background: rgba(56, 189, 248, 0.06); }
  .badge { padding: 2px 8px; border-radius: 999px; font-size: 0.75rem; font-weight: 700; background: var(--panel-2); color: var(--accent); }

  .kpi-row { display: grid; grid-template-columns: repeat(auto-fit, minmax(170px, 1fr)); gap: 12px; margin-bottom: 16px; }
  .kpi { background: var(--panel); border: 1px solid var(--border); border-radius: 12px; padding: 14px; }
  .kpi .val { font-size: 1.7rem; font-weight: 800; color: var(--accent); }
  .kpi .lbl { font-size: 0.82rem; color: var(--muted); margin-top: 2px; }

  .prop-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(320px, 1fr)); gap: 16px; }
  .prop-grid img { width: 100%; border-radius: 10px; border: 1px solid var(--border); background: #000; }
</style>
</head>
<body>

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
            <input type="text" id="qFreq" placeholder="14.074" oninput="autoBand()">
          </div>
          <div>
            <label>Bande</label>
            <select id="qBand">
              <option value="">Auto</option>
              <option>160m</option><option>80m</option><option>60m</option><option>40m</option>
              <option>30m</option><option>20m</option><option>17m</option><option>15m</option>
              <option>12m</option><option>10m</option><option>6m</option><option>2m</option><option>70cm</option>
            </select>
          </div>
          <div>
            <label>Mode</label>
            <select id="qMode">
              <option>FT8</option><option>FT4</option><option>SSB</option><option>CW</option>
              <option>RTTY</option><option>PSK31</option><option>JS8</option><option>SSTV</option><option>FM</option><option>AM</option>
            </select>
          </div>
          <div>
            <label>RST Envoyé</label>
            <input type="text" id="qRstS" value="-05">
          </div>
          <div>
            <label>RST Reçu</label>
            <input type="text" id="qRstR" value="-08">
          </div>
          <div>
            <label>Locator DX</label>
            <input type="text" id="qGrid" placeholder="JN18eu">
          </div>
          <div>
            <label>Prénom / Nom</label>
            <input type="text" id="qName">
          </div>
          <div>
            <label>Pays / DXCC</label>
            <input type="text" id="qCountry">
          </div>
        </div>
        <div style="margin-bottom:10px;">
          <label>Commentaire / QSL</label>
          <input type="text" id="qComment" placeholder="Notes de trafic...">
        </div>
        <div id="lookupBanner" style="font-size:0.84rem; color:var(--accent-2); margin-bottom:10px; min-height:20px;"></div>
        <button class="btn btn-green" style="width:100%; justify-content:center;" onclick="saveQso()">💾 Enregistrer le QSO</button>

        <div class="station-badge">
          <span>📡</span>
          <span>Station <strong id="badgeCall">CN8DN</strong> (<span id="badgeGrid">IM53RF</span>)</span>
          <img id="badgeFlag" src="https://flagcdn.com/w40/ma.png" alt="Drapeau" class="station-flag">
        </div>
      </div>
    </div>

    <div class="card">
      <h2>
        <span>Carnet de Trafic (Logbook)</span>
        <div style="display:flex; gap:8px; flex-wrap:wrap;">
          <input type="text" id="filterText" placeholder="Filtrer indicatif, pays, mode..." style="width:210px;" oninput="renderQsoTable()">
          <select id="filterMode" style="width:130px;" onchange="renderQsoTable()">
            <option value="">Tous modes</option>
          </select>
        </div>
      </h2>

      <div id="adifProgressWrap" style="display:none; margin-bottom:12px; background:#0b1222; border:1px solid var(--border); border-radius:8px; padding:10px;">
        <div style="display:flex; justify-content:space-between; font-size:0.84rem; margin-bottom:6px;">
          <span id="adifProgressText">Préparation de l'import ADIF...</span>
          <span id="adifProgressPct" style="font-weight:700; color:var(--accent);">0%</span>
        </div>
        <div style="width:100%; height:10px; background:#1e293b; border-radius:999px; overflow:hidden;">
          <div id="adifProgressBar" style="width:0%; height:100%; background:var(--accent); transition:width 0.15s ease;"></div>
        </div>
      </div>

      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>Date (UTC)</th><th>Heure</th><th>Indicatif</th><th>Bande</th><th>Fréq</th>
              <th>Mode</th><th>RST S/R</th><th>Locator</th><th>Distance</th><th>Azimut</th><th>Nom / Pays</th><th>Source</th><th>Action</th>
            </tr>
          </thead>
          <tbody id="qsoTbody"></tbody>
        </table>
      </div>
    </div>
  </section>

  <section id="tab-dx" class="tab-panel">
    <div class="card">
      <h2>
        <span>DX Cluster Temps Réel (HamQTH)</span>
        <button class="btn" onclick="loadDxSpots()">🔄 Actualiser les Spots</button>
      </h2>
      <div class="table-wrap">
        <table>
          <thead>
            <tr><th>Heure UTC</th><th>DX Indicatif</th><th>Fréquence</th><th>Bande</th><th>Spotter</th><th>Commentaire</th><th>Action</th></tr>
          </thead>
          <tbody id="dxTbody"></tbody>
        </table>
      </div>
    </div>
  </section>

  <section id="tab-udp" class="tab-panel">
    <div class="card">
      <h2>
        <span>Flux UDP Temps Réel (WSJT-X / JTDX — Port 2237)</span>
        <span class="badge" id="udpBadge">En attente de paquets UDP...</span>
      </h2>
      <p style="color:var(--muted); font-size:0.88rem; margin-bottom:12px;">
        Dans WSJT-X ou JTDX : <b>Paramètres &gt; Reporting &gt; Serveur UDP</b>, indiquez l'IP de votre NAS QNAP et le port <b>2237</b>. Les QSO validés s'enregistrent automatiquement.
      </p>
      <div class="table-wrap">
        <table>
          <thead>
            <tr><th>Heure UTC</th><th>Type</th><th>Client</th><th>Fréq / Mode</th><th>Message</th></tr>
          </thead>
          <tbody id="udpTbody"></tbody>
        </table>
      </div>
    </div>
  </section>

  <section id="tab-stats" class="tab-panel">
    <div class="kpi-row">
      <div class="kpi"><div class="val" id="stTotal">0</div><div class="lbl">Total QSO enregistrés</div></div>
      <div class="kpi"><div class="val" id="stCountries">0</div><div class="lbl">Pays / DXCC contactés</div></div>
      <div class="kpi"><div class="val" id="stMaxDist">0 km</div><div class="lbl">Plus longue distance DX</div></div>
      <div class="kpi"><div class="val" id="stTopMode">-</div><div class="lbl">Mode le plus utilisé</div></div>
    </div>
    <div class="grid-2">
      <div class="card"><h2>Répartition par Bande</h2><div id="statsBands"></div></div>
      <div class="card"><h2>Répartition par Mode</h2><div id="statsModes"></div></div>
    </div>
  </section>

  <section id="tab-prop" class="tab-panel">
    <div class="prop-grid">
      <div class="card">
        <h2>Indices Solaires & Propagation HF (N0NBH)</h2>
        <img src="https://www.hamqsl.com/solar101vhf.php" alt="Indices Solaires HF">
      </div>
      <div class="card">
        <h2>Carte Ionosphérique MUF Mondiale (KC2G)</h2>
        <img src="https://prop.kc2g.com/renders/current/mufd-normal-now.svg" alt="Carte MUF Mondiale">
      </div>
      <div class="card">
        <h2>Globe Propagation & Zones d'Éclairement (Soleil)</h2>
        <img src="https://www.hamqsl.com/solarglobe.php" alt="Globe Propagation">
      </div>
    </div>
  </section>

  <section id="tab-contact" class="tab-panel">
    <div class="card" style="max-width:640px;">
      <h2>Contact & Support — logbook_mqs</h2>
      <p style="color:var(--muted); line-height:1.6; margin-bottom:14px;">
        Pour toute suggestion, retour d'expérience radioamateur ou question technique concernant <b>logbook_mqs</b> :
      </p>
      <p style="font-size:1.05rem; margin-bottom:16px;">
        ✉️ E-mail : <a href="mailto:cn8dn@cn8dn.ma" style="color:var(--accent); font-weight:700;">cn8dn@cn8dn.ma</a>
      </p>
      <p style="color:var(--muted); font-size:0.85rem;">73 de CN8DN !</p>
    </div>
  </section>

  <section id="tab-settings" class="tab-panel">
    <div class="card" style="max-width:720px;">
      <h2>Configuration de la Station & Services Externes</h2>
      <div class="form-grid" style="margin-bottom:14px;">
        <div><label>Mon Indicatif (MY_CALL)</label><input type="text" id="cfgCall" style="text-transform:uppercase;"></div>
        <div><label>Mon Locator (MY_GRID)</label><input type="text" id="cfgGrid"></div>
        <div><label>Utilisateur QRZ.com</label><input type="text" id="cfgQrzUser"></div>
        <div><label>Mot de passe QRZ.com</label><input type="password" id="cfgQrzPass"></div>
        <div><label>Utilisateur HamQTH</label><input type="text" id="cfgHamqthUser"></div>
        <div><label>Mot de passe HamQTH</label><input type="password" id="cfgHamqthPass"></div>
        <div><label>Port UDP WSJT-X / JTDX</label><input type="number" id="cfgUdpPort" value="2237"></div>
        <div>
          <label>Log auto UDP</label>
          <select id="cfgAutoUdp"><option value="1">Activé</option><option value="0">Désactivé</option></select>
        </div>
      </div>
      <div style="display:flex; gap:10px; flex-wrap:wrap;">
        <button class="btn btn-green" onclick="saveSettings()">💾 Enregistrer la configuration</button>
        <button class="btn btn-warn" onclick="reopenWizard()">👋 Revoir l'écran de bienvenue</button>
      </div>
    </div>
  </section>
</main>

<script>
let appConfig = {};
let allQsos = [];
let map, stationMarker, qsoLayerGroup, terminatorLayer;

function detectIsoFromCallsign(call) {
  const c = (call || '').trim().toUpperCase();
  const mapPrefixes = [
    ['CN', 'ma'], ['5C', 'ma'], ['5D', 'ma'], ['5E', 'ma'], ['5F', 'ma'], ['5G', 'ma'],
    ['FG', 'gp'], ['FM', 'mq'], ['FY', 'gf'], ['FK', 'nc'], ['FO', 'pf'],
    ['7X', 'dz'], ['3V', 'tn'], ['HB', 'ch'],
    ['DL', 'de'], ['DA', 'de'], ['DB', 'de'], ['DC', 'de'], ['DD', 'de'], ['DE', 'de'],
    ['DF', 'de'], ['DG', 'de'], ['DH', 'de'], ['DI', 'de'], ['DJ', 'de'], ['DK', 'de'],
    ['DM', 'de'], ['DN', 'de'], ['DO', 'de'], ['DP', 'de'], ['DQ', 'de'], ['DR', 'de'],
    ['EA', 'es'], ['EB', 'es'], ['EC', 'es'], ['ED', 'es'], ['EE', 'es'], ['EF', 'es'], ['EG', 'es'], ['EH', 'es'],
    ['ON', 'be'], ['OO', 'be'], ['OP', 'be'], ['OQ', 'be'], ['OR', 'be'], ['OS', 'be'], ['OT', 'be'],
    ['CT', 'pt'], ['CS', 'pt'],
    ['PA', 'nl'], ['PB', 'nl'], ['PC', 'nl'], ['PD', 'nl'], ['PE', 'nl'], ['PF', 'nl'], ['PG', 'nl'], ['PH', 'nl'], ['PI', 'nl'],
    ['VE', 'ca'], ['VA', 'ca'], ['VO', 'ca'], ['VY', 'ca'],
    ['PY', 'br'], ['PP', 'br'], ['PQ', 'br'], ['PR', 'br'], ['PS', 'br'], ['PT', 'br'], ['PU', 'br'],
    ['VK', 'au'], ['2E', 'gb'],
    ['JA', 'jp'], ['JB', 'jp'], ['JC', 'jp'], ['JD', 'jp'], ['JE', 'jp'], ['JF', 'jp'], ['JG', 'jp'], ['JH', 'jp'], ['JI', 'jp'], ['JJ', 'jp'],
    ['AA', 'us'], ['AB', 'us'], ['AC', 'us'], ['AD', 'us'], ['AE', 'us'], ['AF', 'us'], ['AG', 'us'], ['AH', 'us'], ['AI', 'us'], ['AJ', 'us'], ['AK', 'us'], ['AL', 'us'],
    ['TM', 'fr'], ['TK', 'fr'], ['TO', 'fr'], ['TX', 'fr'],
    ['F', 'fr'], ['K', 'us'], ['N', 'us'], ['W', 'us'], ['G', 'gb'], ['M', 'gb'], ['I', 'it']
  ];
  for (const [prefix, iso] of mapPrefixes) {
    if (c.startsWith(prefix)) return iso;
  }
  return 'un';
}

function updateStationBadge(callsign, locator) {
  const c = (callsign || 'NON CONFIGURÉ').toUpperCase();
  const g = (locator || '------').toUpperCase();
  document.getElementById('badgeCall').textContent = c;
  document.getElementById('badgeGrid').textContent = g;
  const iso = detectIsoFromCallsign(c);
  document.getElementById('badgeFlag').src = `https://flagcdn.com/w40/${iso}.png`;
}

function updateClock() {
  const now = new Date();
  document.getElementById('utcClock').textContent = now.toISOString().substr(11, 8) + ' UTC';
}
setInterval(updateClock, 1000);
updateClock();

function openTab(id, btn) {
  document.querySelectorAll('.tab-panel').forEach(p => p.classList.remove('active'));
  document.querySelectorAll('.tab-btn').forEach(b => b.classList.remove('active'));
  document.getElementById(id).classList.add('active');
  if (btn) btn.classList.add('active');
  if (id === 'tab-map' && map) setTimeout(() => map.invalidateSize(), 150);
  if (id === 'tab-dx') loadDxSpots();
}

function initMap() {
  map = L.map('map', { worldCopyJump: true }).setView([33.5, -7.6], 3);
  L.tileLayer('https://server.arcgisonline.com/ArcGIS/rest/services/NatGeo_World_Map/MapServer/tile/{z}/{y}/{x}', {
    attribution: 'Tiles &copy; Esri &mdash; National Geographic',
    maxZoom: 16
  }).addTo(map);
  qsoLayerGroup = L.layerGroup().addTo(map);
  try {
    terminatorLayer = L.terminator({ fillOpacity: 0.28, color: '#38bdf8', weight: 1 }).addTo(map);
    setInterval(() => { if (terminatorLayer) terminatorLayer.setTime(); }, 60000);
  } catch (e) {}
}

async function loadConfig() {
  const res = await fetch('/api/config');
  appConfig = await res.json();
  document.getElementById('cfgCall').value = appConfig.MY_CALL || '';
  document.getElementById('cfgGrid').value = appConfig.MY_GRID || '';
  document.getElementById('cfgQrzUser').value = appConfig.QRZ_USER || '';
  document.getElementById('cfgQrzPass').value = appConfig.QRZ_PASS || '';
  document.getElementById('cfgHamqthUser').value = appConfig.HAMQTH_USER || '';
  document.getElementById('cfgHamqthPass').value = appConfig.HAMQTH_PASS || '';
  document.getElementById('cfgUdpPort').value = appConfig.UDP_PORT || '2237';
  document.getElementById('cfgAutoUdp').value = appConfig.AUTO_LOG_UDP || '1';

  if (!appConfig.MY_CALL || !appConfig.MY_GRID || appConfig.SETUP_DONE !== '1') {
    document.getElementById('wizCall').value = appConfig.MY_CALL || '';
    document.getElementById('wizGrid').value = appConfig.MY_GRID || '';
    document.getElementById('welcomeOverlay').style.display = 'flex';
  } else {
    document.getElementById('welcomeOverlay').style.display = 'none';
  }

  updateStationBadge(appConfig.MY_CALL, appConfig.MY_GRID);

  if (map && appConfig.MY_LAT && appConfig.MY_LON) {
    if (stationMarker) map.removeLayer(stationMarker);
    stationMarker = L.circleMarker([appConfig.MY_LAT, appConfig.MY_LON], {
      radius: 7, color: '#10b981', fillColor: '#10b981', fillOpacity: 1
    }).addTo(map).bindPopup(`<b>Ma Station : ${appConfig.MY_CALL}</b><br>${appConfig.MY_GRID}`);
    map.setView([appConfig.MY_LAT, appConfig.MY_LON], 3);
  }
}

async function finishWizard() {
  const call = document.getElementById('wizCall').value.trim().toUpperCase();
  const grid = document.getElementById('wizGrid').value.trim();
  if (!call || !grid) {
    alert('Veuillez renseigner votre indicatif et votre locator.');
    return;
  }
  await fetch('/api/config', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ MY_CALL: call, MY_GRID: grid, SETUP_DONE: '1' })
  });
  await loadConfig();
  await loadQsos();
}

async function reopenWizard() {
  await fetch('/api/config', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ SETUP_DONE: '0' })
  });
  await loadConfig();
}

async function saveSettings() {
  const payload = {
    MY_CALL: document.getElementById('cfgCall').value.trim().toUpperCase(),
    MY_GRID: document.getElementById('cfgGrid').value.trim(),
    QRZ_USER: document.getElementById('cfgQrzUser').value.trim(),
    QRZ_PASS: document.getElementById('cfgQrzPass').value.trim(),
    HAMQTH_USER: document.getElementById('cfgHamqthUser').value.trim(),
    HAMQTH_PASS: document.getElementById('cfgHamqthPass').value.trim(),
    UDP_PORT: document.getElementById('cfgUdpPort').value.trim() || '2237',
    AUTO_LOG_UDP: document.getElementById('cfgAutoUdp').value,
    SETUP_DONE: (document.getElementById('cfgCall').value.trim() && document.getElementById('cfgGrid').value.trim()) ? '1' : '0'
  };
  await fetch('/api/config', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload)
  });
  await loadConfig();
  await loadQsos();
  alert('Configuration enregistrée.');
}

function autoBand() {
  const f = parseFloat(document.getElementById('qFreq').value);
  const sel = document.getElementById('qBand');
  if (!f) return;
  const mapB = [
    [1.8,2.0,'160m'],[3.5,4.0,'80m'],[5.0,5.5,'60m'],[7.0,7.3,'40m'],
    [10.1,10.15,'30m'],[14.0,14.35,'20m'],[18.068,18.168,'17m'],
    [21.0,21.45,'15m'],[24.89,24.99,'12m'],[28.0,29.7,'10m'],[50,54,'6m'],[144,148,'2m'],[430,440,'70cm']
  ];
  for (const [a, b, name] of mapB) {
    if (f >= a && f <= b) { sel.value = name; break; }
  }
}

async function lookupCall() {
  const call = document.getElementById('qCall').value.trim().toUpperCase();
  if (!call) return;
  const banner = document.getElementById('lookupBanner');
  banner.textContent = `Recherche de ${call} en cours...`;
  const res = await fetch('/api/lookup/' + encodeURIComponent(call));
  const d = await res.json();
  if (d.grid) document.getElementById('qGrid').value = d.grid;
  if (d.name) document.getElementById('qName').value = d.name;
  if (d.country) document.getElementById('qCountry').value = d.country;
  const distTxt = d.distance_km ? ` • ${d.distance_km} km (${d.bearing}°)` : '';
  banner.textContent = `Source : ${d.source} | ${d.name || 'Opérateur'} — ${d.country || ''}${distTxt}`;
}

async function saveQso() {
  const call = document.getElementById('qCall').value.trim().toUpperCase();
  if (!call) { alert('Indiquez un indicatif.'); return; }
  const payload = {
    call: call,
    freq: document.getElementById('qFreq').value.trim(),
    band: document.getElementById('qBand').value,
    mode: document.getElementById('qMode').value,
    rst_sent: document.getElementById('qRstS').value.trim(),
    rst_rcvd: document.getElementById('qRstR').value.trim(),
    gridsquare: document.getElementById('qGrid').value.trim(),
    name: document.getElementById('qName').value.trim(),
    country: document.getElementById('qCountry').value.trim(),
    comment: document.getElementById('qComment').value.trim()
  };
  await fetch('/api/qsos', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload)
  });
  document.getElementById('qCall').value = '';
  document.getElementById('qGrid').value = '';
  document.getElementById('qName').value = '';
  document.getElementById('qCountry').value = '';
  document.getElementById('qComment').value = '';
  document.getElementById('lookupBanner').textContent = '';
  await loadQsos();
}

async function deleteQso(id) {
  if (!confirm('Supprimer ce QSO ?')) return;
  await fetch('/api/qsos/' + id, { method: 'DELETE' });
  await loadQsos();
}

async function importAdifFile(input) {
  if (!input.files || !input.files[0]) return;
  openTab('tab-map', document.querySelectorAll('.tab-btn')[0]);

  const wrap = document.getElementById('adifProgressWrap');
  const bar = document.getElementById('adifProgressBar');
  const txt = document.getElementById('adifProgressText');
  const pctEl = document.getElementById('adifProgressPct');

  wrap.style.display = 'block';
  bar.style.width = '5%';
  bar.style.background = 'var(--accent)';
  pctEl.textContent = '0%';
  txt.textContent = `Lecture de ${input.files[0].name}...`;

  const fd = new FormData();
  fd.append('file', input.files[0]);

  try {
    const res = await fetch('/api/import_adif', { method: 'POST', body: fd });
    if (!res.ok) throw new Error('Erreur serveur HTTP ' + res.status);

    const reader = res.body.getReader();
    const decoder = new TextDecoder();
    let buffer = '';
    let last = { imported: 0, skipped: 0, total: 0 };

    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });
      const lines = buffer.split('\n');
      buffer = lines.pop();
      for (const line of lines) {
        if (!line.trim()) continue;
        const d = JSON.parse(line);
        last = d;
        bar.style.width = d.pct + '%';
        pctEl.textContent = d.pct + '%';
        txt.textContent = `Traitement : ${d.current}/${d.total} — ${d.imported} ajoutés, ${d.skipped} doublons`;
      }
    }

    bar.style.width = '100%';
    bar.style.background = 'var(--accent-2)';
    pctEl.textContent = '100%';
    txt.textContent = `✅ Import terminé : ${last.imported} ajoutés, ${last.skipped} doublons ignorés (sur ${last.total} lus).`;
    await loadQsos();
  } catch (err) {
    bar.style.width = '100%';
    bar.style.background = 'var(--danger)';
    pctEl.textContent = 'Erreur';
    txt.textContent = `❌ Échec de l'import ADIF : ${err.message}`;
  } finally {
    input.value = '';
  }
}

async function loadQsos() {
  const res = await fetch('/api/qsos');
  allQsos = await res.json();
  const modes = [...new Set(allQsos.map(q => q.mode).filter(Boolean))].sort();
  const sel = document.getElementById('filterMode');
  const cur = sel.value;
  sel.innerHTML = '<option value="">Tous modes</option>' + modes.map(m => `<option value="${m}">${m}</option>`).join('');
  sel.value = cur;
  renderQsoTable();
  renderMapMarkers();
  renderStats();
}

function renderQsoTable() {
  const txt = document.getElementById('filterText').value.toLowerCase();
  const mod = document.getElementById('filterMode').value;
  const filtered = allQsos.filter(q => {
    if (mod && q.mode !== mod) return false;
    if (txt) {
      const hay = `${q.call} ${q.country} ${q.name} ${q.gridsquare} ${q.band} ${q.mode}`.toLowerCase();
      if (!hay.includes(txt)) return false;
    }
    return true;
  });
  document.getElementById('qsoTbody').innerHTML = filtered.map(q => `
    <tr>
      <td>${q.qso_date}</td>
      <td>${q.time_on}</td>
      <td><b>${q.call}</b></td>
      <td><span class="badge">${q.band || '-'}</span></td>
      <td>${q.freq || '-'}</td>
      <td>${q.mode}</td>
      <td>${q.rst_sent} / ${q.rst_rcvd}</td>
      <td>${q.gridsquare || '-'}</td>
      <td>${q.distance_km ? q.distance_km + ' km' : '-'}</td>
      <td>${q.bearing !== null && q.bearing !== undefined ? q.bearing + '°' : '-'}</td>
      <td>${q.name || ''} ${q.country ? '(' + q.country + ')' : ''}</td>
      <td>${q.source}</td>
      <td><button class="btn btn-danger" onclick="deleteQso(${q.id})">✕</button></td>
    </tr>
  `).join('');
}

function renderMapMarkers() {
  if (!qsoLayerGroup) return;
  qsoLayerGroup.clearLayers();
  let plotted = 0;
  allQsos.forEach(q => {
    if (q.lat !== null && q.lon !== null) {
      plotted++;
      L.circleMarker([q.lat, q.lon], {
        radius: 5, color: '#38bdf8', fillColor: '#38bdf8', fillOpacity: 0.85
      }).addTo(qsoLayerGroup).bindPopup(`<b>${q.call}</b> (${q.mode} ${q.band || ''})<br>${q.gridsquare || ''} — ${q.country || ''}`);
      if (appConfig.MY_LAT && appConfig.MY_LON) {
        L.polyline([[appConfig.MY_LAT, appConfig.MY_LON], [q.lat, q.lon]], {
          color: '#38bdf8', weight: 1.3, opacity: 0.45
        }).addTo(qsoLayerGroup);
      }
    }
  });
  document.getElementById('mapCounter').textContent = `${plotted} QSO tracés`;
}

function renderStats() {
  document.getElementById('stTotal').textContent = allQsos.length;
  const countries = new Set(allQsos.map(q => q.country).filter(Boolean));
  document.getElementById('stCountries').textContent = countries.size;
  const maxD = allQsos.reduce((m, q) => Math.max(m, q.distance_km || 0), 0);
  document.getElementById('stMaxDist').textContent = maxD + ' km';

  const byMode = {}, byBand = {};
  allQsos.forEach(q => {
    if (q.mode) byMode[q.mode] = (byMode[q.mode] || 0) + 1;
    if (q.band) byBand[q.band] = (byBand[q.band] || 0) + 1;
  });
  const topM = Object.entries(byMode).sort((a,b) => b[1]-a[1])[0];
  document.getElementById('stTopMode').textContent = topM ? `${topM[0]} (${topM[1]})` : '-';

  const renderBars = (obj) => Object.entries(obj).sort((a,b) => b[1]-a[1]).map(([k, v]) => {
    const pct = allQsos.length ? Math.round((v / allQsos.length) * 100) : 0;
    return `<div style="margin-bottom:8px;">
      <div style="display:flex; justify-content:space-between; font-size:0.85rem;"><span><b>${k}</b></span><span>${v} (${pct}%)</span></div>
      <div style="background:#0b1222; height:8px; border-radius:4px; overflow:hidden; margin-top:3px;">
        <div style="background:var(--accent); width:${pct}%; height:100%;"></div>
      </div>
    </div>`;
  }).join('') || '<p style="color:var(--muted);">Aucune donnée</p>';

  document.getElementById('statsBands').innerHTML = renderBars(byBand);
  document.getElementById('statsModes').innerHTML = renderBars(byMode);
}

async function loadDxSpots() {
  const tbody = document.getElementById('dxTbody');
  tbody.innerHTML = '<tr><td colspan="7">Chargement des spots DX...</td></tr>';
  const res = await fetch('/api/dxspots');
  const d = await res.json();
  if (!d.ok || !d.spots.length) {
    tbody.innerHTML = '<tr><td colspan="7">Aucun spot disponible.</td></tr>';
    return;
  }
  tbody.innerHTML = d.spots.map(s => `
    <tr>
      <td>${s.time}</td>
      <td><b>${s.dx_call}</b></td>
      <td>${s.freq_mhz} MHz</td>
      <td><span class="badge">${s.band || '-'}</span></td>
      <td>${s.spotter}</td>
      <td>${s.comment}</td>
      <td><button class="btn" style="padding:4px 9px; font-size:0.78rem;" onclick="prepareFromSpot('${s.dx_call}','${s.freq_mhz}','${s.band}')">Logger</button></td>
    </tr>
  `).join('');
}

function prepareFromSpot(call, freq, band) {
  openTab('tab-map', document.querySelectorAll('.tab-btn')[0]);
  document.getElementById('qCall').value = call;
  document.getElementById('qFreq').value = freq;
  if (band) document.getElementById('qBand').value = band;
  lookupCall();
}

async function pollUdp() {
  try {
    const res = await fetch('/api/udp_status');
    const d = await res.json();
    const st = d.status;
    document.getElementById('udpBadge').textContent = st.listening
      ? `Écoute UDP :${st.port} | Paquets : ${st.rx_count} | Client : ${st.last_client || '-'}`
      : `Port UDP ${st.port} occupé`;
    document.getElementById('udpTbody').innerHTML = (d.events || []).map(ev => `
      <tr>
        <td>${ev.ts}</td>
        <td><span class="badge">${ev.type}</span></td>
        <td>${ev.client || '-'}</td>
        <td>${ev.freq || ''} ${ev.mode || ''}</td>
        <td>${ev.msg}</td>
      </tr>
    `).join('');
  } catch (e) {}
}
setInterval(pollUdp, 3000);

window.addEventListener('DOMContentLoaded', async () => {
  initMap();
  await loadConfig();
  await loadQsos();
  pollUdp();
});
</script>
</body>
</html>
"""

@app.route("/")
def index():
    return render_template_string(HTML_PAGE)

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8088, debug=False)
