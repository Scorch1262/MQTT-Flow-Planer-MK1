"""
MQTT-Ablauf- und Verschaltungsplaner
=====================================
Ein lokal laufendes Web-Tool, um MQTT-gestuetzte Automatisierungen als
Blockschaltbild zu entwerfen - aehnlich wie in Node-RED oder im
"Ablaufplan"-Programm: Bloecke (Ereignis, Aktion, Wartezeit, Bedingung)
werden per Drag & Drop auf einer Flaeche platziert und durch Linien zu
einem Ablauf verschaltet.

Block-Typen:
  - MQTT Empfangen (Ereignis/Trigger): abonniert ein Topic bei einem
    Broker und startet den nachfolgenden Ablauf, sobald eine passende
    Nachricht ankommt.
  - MQTT Senden (Aktion): veroeffentlicht eine Nachricht auf einem
    Topic bei einem Broker. "{payload}" im Text wird durch die zuletzt
    empfangene Nachricht des ausloesenden Ereignisses ersetzt.
  - Wartezeit: pausiert den Ablauf fuer eine einstellbare Dauer.
  - Bedingung: prueft entweder die zuletzt empfangene Nachricht
    (Payload-Vergleich), die Uhrzeit, den Sonnenstand (aufgegangen/
    untergegangen), den Wochentag oder das Datum und verzweigt den
    Ablauf nach "Ja" oder "Nein".

  - Merker: speichert einen Wert (Text oder Zahl, wie ein Merker in einer
    SPS). Laeuft ein Ablauf in den Block, wird seine Aktion ausgefuehrt
    (setzen, umschalten, hoch-/herunterzaehlen, zuruecksetzen). Bedingungen
    koennen den Wert auswerten, Wartezeiten ihn als Dauer verwenden. Auf
    Wunsch bleibt der Wert nach einem Neustart erhalten (markers.json).

  - Bedingung: zwei oder mehr Eingaenge, zwei Ausgaenge (Ja/Nein). Im
    Standardtyp "Eingaenge vergleichen" werden die Werte der angeschlossenen
    Bloecke (MQTT-Empfang, Merker, Rechnen, Wetter ...) verglichen.

  - UND / ODER: eigenstaendig, zwei oder mehr Eingaenge, ein Ausgang. Jeder
    Block (auch Merker, MQTT-Empfang, Wetter, Rechnen) kann direkt als
    Eingang angeschlossen werden - es ist keine Bedingung noetig.

  - Rechnen: verrechnet die Werte von zwei oder mehr Eingaengen
    (+, -, *, /, Rest, Potenz, Minimum, Maximum, Mittelwert).

Die komplette Verschaltung (Broker, Bloecke, Verbindungen, Ansicht)
wird menschenlesbar in "config.json" gespeichert, die im selben
Verzeichnis wie das Skript / die exe liegt - Handbearbeitung bleibt
damit jederzeit moeglich.

Start (Entwicklung):   python app.py
Erreichbar unter:      http://<IP-DES-PCS>:8020  (im gesamten LAN)
"""

# Versionsnummer (semantische Versionierung: MAJOR.MINOR.PATCH).
# Einzige Quelle der Wahrheit fuer die Version - wird vom GitHub-Actions-
# Workflow per Regex ausgelesen, um Release-Tag und Dateinamen zu
# erzeugen, und zusaetzlich auf der Webseite angezeigt (/api/version).
# Bei jeder ausgelieferten Aenderung hier erhoehen:
#   PATCH (x.x.+1) -> Bugfix, keine neuen Funktionen
#   MINOR (x.+1.0) -> neue Funktion, abwaertskompatibel
#   MAJOR (+1.0.0) -> Breaking Change (z. B. Config-Format aendert sich)
APP_VERSION = "1.9.1"

import os
import sys
import json
import base64
import ssl
import time
import copy
import uuid
import math
import re
import threading
import types
from datetime import datetime, timedelta, timezone

from flask import Flask, request, jsonify, Response

try:
    import urllib.request as urlrequest
except ImportError:  # pragma: no cover - manche OpenWrt-Installationen: opkg install python3-urllib
    urlrequest = None
try:
    import certifi  # aktuelle CA-Zertifikate (v. a. fuer die macOS-App noetig)
except ImportError:  # pragma: no cover
    certifi = None

try:
    import paho.mqtt.client as mqtt
    import paho.mqtt.publish as mqtt_publish
    MQTT_AVAILABLE = True
except ImportError:  # pragma: no cover
    mqtt = None
    mqtt_publish = None
    MQTT_AVAILABLE = False


# --------------------------------------------------------------------------
# Pfade (wichtig fuer PyInstaller --onefile / .app)
# --------------------------------------------------------------------------
def base_dir() -> str:
    """Verzeichnis, in dem die exe/app liegt (bzw. das Skript im
    Dev-Betrieb). Hier wird die config.json gespeichert."""
    if getattr(sys, "frozen", False):
        return os.path.dirname(sys.executable)
    return os.path.dirname(os.path.abspath(__file__))


CONFIG_PATH = os.path.join(base_dir(), "config.json")
MARKERS_PATH = os.path.join(base_dir(), "markers.json")  # remanente Merker-Werte
LOCK = threading.RLock()


def new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:8]}"


DEFAULT_CONFIG = {
    "_kommentar": "Diese Datei wird vom MQTT-Ablaufplaner gelesen und "
                  "geschrieben. Manuelle Aenderungen sind moeglich, aber "
                  "bitte gueltiges JSON beibehalten.",
    "server": {"host": "0.0.0.0", "port": 8020},
    "location": {"lat": 51.1657, "lon": 10.4515},
    "pages": [{"id": "page_1", "name": "Seite 1"}],
    "weather": {"interval_min": 10},
    "schema": 2,
    "brokers": [],
    "nodes": [],
    "connections": []
}


def load_config() -> dict:
    if not os.path.exists(CONFIG_PATH):
        save_config(DEFAULT_CONFIG)
        return copy.deepcopy(DEFAULT_CONFIG)
    try:
        with open(CONFIG_PATH, "r", encoding="utf-8") as f:
            cfg = json.load(f)
    except Exception as exc:  # noqa: BLE001
        print(f"[WARNUNG] config.json konnte nicht gelesen werden ({exc}). "
              f"Erzeuge neue Standardkonfiguration.")
        save_config(DEFAULT_CONFIG)
        return copy.deepcopy(DEFAULT_CONFIG)

    cfg.setdefault("server", copy.deepcopy(DEFAULT_CONFIG["server"]))
    cfg.setdefault("brokers", [])
    cfg.setdefault("nodes", [])
    cfg.setdefault("connections", [])
    cfg.setdefault("location", copy.deepcopy(DEFAULT_CONFIG["location"]))
    for c in cfg["connections"]:
        c.setdefault("from_port", "out")
        c.setdefault("to_port", "in")
    if int(cfg.get("schema", 1) or 1) < 2:
        # Umstellung v1.9.0: keine Datenlinien/Ergebnis-Ausgaenge mehr. UND/ODER
        # haben beliebig viele Eingaenge und genau einen Ausgang. Alte Linien, die
        # nur den Ablauf in ein UND/ODER fuehrten, bleiben reine Ausloeser
        # (trigger_only), damit sich bestehende Ablaeufe nicht veraendern.
        gates = {n["id"] for n in cfg["nodes"] if n.get("type") in ("and", "or")}
        migrated = []
        for c in cfg["connections"]:
            if c.get("to_port") == "data":
                c["to_port"] = "in"
                if c.get("from_port") == "result":
                    c["from_port"] = "true"
            elif c.get("to") in gates:
                c["trigger_only"] = True
            if c.get("from") in gates:
                if c.get("from_port") == "false":
                    continue
                c["from_port"] = "out"
            migrated.append(c)
        cfg["connections"] = migrated
        cfg["schema"] = 2
    if not isinstance(cfg.get("weather"), dict):
        cfg["weather"] = {"interval_min": 10}
    cfg["weather"].setdefault("interval_min", 10)
    # Seiten: jedes Element gehoert zu genau einer Seite (aeltere Dateien: Seite 1)
    if not isinstance(cfg.get("pages"), list) or not cfg["pages"]:
        cfg["pages"] = [{"id": "page_1", "name": "Seite 1"}]
    for p in cfg["pages"]:
        p.setdefault("id", new_id("page"))
        p.setdefault("name", "Seite")
    valid_pages = {p["id"] for p in cfg["pages"]}
    for n in cfg["nodes"]:
        if n.get("page") not in valid_pages:
            n["page"] = cfg["pages"][0]["id"]

    for b in cfg["brokers"]:
        b.setdefault("port", 1883)
        b.setdefault("username", "")
        b.setdefault("password", "")
        b.setdefault("tls", False)

    for n in cfg["nodes"]:
        n.setdefault("x", 40)
        n.setdefault("y", 40)
        n.setdefault("label", "")
        n.setdefault("broker_id", "")
        n.setdefault("topic", "")
        n.setdefault("payload", "")
        n.setdefault("qos", 0)
        n.setdefault("retain", False)
        n.setdefault("delay_sec", 1.0)
        n.setdefault("operator", "eq")
        n.setdefault("compare_value", "")
        n.setdefault("cond_type", "payload")
        n.setdefault("time_mode", "between")
        n.setdefault("time_from", "08:00")
        n.setdefault("time_to", "18:00")
        n.setdefault("sun_state", "up")
        n.setdefault("sun_offset_min", 0)
        n.setdefault("weekdays", [0, 1, 2, 3, 4])
        n.setdefault("date_mode", "equal")
        n.setdefault("date_from", "")
        n.setdefault("date_to", "")
        n.setdefault("date_yearly", False)
        n.setdefault("marker_initial", "0")
        n.setdefault("marker_action", "set")
        n.setdefault("marker_value", "1")
        n.setdefault("marker_retain", False)
        n.setdefault("marker_id", "")
        n.setdefault("marker_op", "eq")
        n.setdefault("marker_cmp", "")
        n.setdefault("delay_source", "fixed")
        n.setdefault("delay_marker_id", "")
        n.setdefault("delay_marker_unit", "s")
        n.setdefault("weather_metric", "temperature")
        n.setdefault("weather_op", "gt")
        n.setdefault("weather_value", "25")
        n.setdefault("weather_state", "rain")
        n.setdefault("weather_mode", "rise")
        n.setdefault("weather_fire_start", False)
        n.setdefault("math_op", "add")
        n.setdefault("math_const", "0")
        n.setdefault("math_round", "")
        n.setdefault("gate_output", "true")

    return cfg


def save_config(cfg: dict) -> None:
    with LOCK:
        tmp_path = CONFIG_PATH + ".tmp"
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(cfg, f, indent=2, ensure_ascii=False)
        os.replace(tmp_path, CONFIG_PATH)


# --------------------------------------------------------------------------
# Zeit-/Sonnen-/Datums-Bedingungen
# --------------------------------------------------------------------------
NODE_TITLES = {"mqtt_in": "MQTT Empfangen", "mqtt_out": "MQTT Senden", "delay": "Wartezeit",
               "condition": "Bedingung", "marker": "Merker", "weather_in": "Wetter",
               "and": "UND", "or": "ODER", "math": "Rechnen"}
COND_LABELS = {"inputs": "Eingaenge", "payload": "Payload", "time": "Uhrzeit", "sun": "Sonnenstand",
               "weekday": "Wochentag", "date": "Datum", "marker": "Merker", "weather": "Wetter"}


def _parse_hhmm(text):
    try:
        h, m = str(text).strip().split(":")[:2]
        h, m = int(h), int(m)
        if 0 <= h < 24 and 0 <= m < 60:
            return h * 60 + m
    except Exception:
        pass
    return None


def _parse_date(text):
    try:
        return datetime.strptime(str(text).strip(), "%Y-%m-%d").date()
    except Exception:
        return None


def sun_times(day, lat, lon):
    """Sonnenauf-/-untergang fuer ein Datum (NOAA-Naeherung, rein lokal
    berechnet - keine Internetverbindung noetig). Gibt (aufgang, untergang,
    polar) zurueck; aufgang/untergang sind zeitzonenbewusste datetime-Werte
    in der lokalen Zeitzone. polar ist None, "day" (Mitternachtssonne) oder
    "night" (Polarnacht); dann sind aufgang/untergang None."""
    lat = max(-89.9, min(89.9, float(lat)))
    n = day.timetuple().tm_yday
    g = 2 * math.pi / 365.0 * (n - 1)
    eqtime = 229.18 * (0.000075 + 0.001868 * math.cos(g) - 0.032077 * math.sin(g)
                       - 0.014615 * math.cos(2 * g) - 0.040849 * math.sin(2 * g))
    decl = (0.006918 - 0.399912 * math.cos(g) + 0.070257 * math.sin(g)
            - 0.006758 * math.cos(2 * g) + 0.000907 * math.sin(2 * g)
            - 0.002697 * math.cos(3 * g) + 0.00148 * math.sin(3 * g))
    lat_r = math.radians(lat)
    cos_ha = (math.cos(math.radians(90.833)) / (math.cos(lat_r) * math.cos(decl))
              - math.tan(lat_r) * math.tan(decl))
    if cos_ha > 1:
        return None, None, "night"
    if cos_ha < -1:
        return None, None, "day"
    ha = math.degrees(math.acos(cos_ha))
    base = datetime(day.year, day.month, day.day, tzinfo=timezone.utc)
    rise = (base + timedelta(minutes=720 - 4 * (lon + ha) - eqtime)).astimezone()
    sett = (base + timedelta(minutes=720 - 4 * (lon - ha) - eqtime)).astimezone()
    return rise, sett, None


def is_sun_up(now, lat, lon, offset_min=0):
    """True, wenn die Sonne zum Zeitpunkt `now` (zeitzonenbewusst) aufgegangen
    ist. offset_min verschiebt Auf- und Untergang (z. B. +30 = 30 Minuten
    spaeter, -30 = 30 Minuten frueher)."""
    off = timedelta(minutes=offset_min)
    polar = None
    for delta in (-1, 0, 1):
        rise, sett, pol = sun_times((now + timedelta(days=delta)).date(), lat, lon)
        if delta == 0:
            polar = pol
        if rise is None:
            continue
        if rise + off <= now < sett + off:
            return True
    return polar == "day"


_PLACEHOLDER = re.compile(r"\{payload(?:\.([^{}]+))?\}")


# ---- Wetter aus dem Internet (Open-Meteo: kostenlos, ohne Anmeldung) ----
WEATHER_API = os.environ.get("ABLAUF_WEATHER_API", "https://api.open-meteo.com/v1/forecast")
WEATHER_FIELDS = ("temperature_2m,relative_humidity_2m,apparent_temperature,is_day,precipitation,"
                  "rain,showers,snowfall,weather_code,cloud_cover,wind_speed_10m,wind_gusts_10m")
RAIN_CODES = {51, 53, 55, 56, 57, 61, 63, 65, 66, 67, 80, 81, 82, 95, 96, 99}
SNOW_CODES = {71, 73, 75, 77, 85, 86}
WMO_TEXT = {
    0: "klar", 1: "überwiegend klar", 2: "teils bewölkt", 3: "bedeckt", 45: "Nebel", 48: "Nebel mit Reif",
    51: "leichter Nieselregen", 53: "Nieselregen", 55: "starker Nieselregen",
    56: "leichter gefrierender Nieselregen", 57: "gefrierender Nieselregen",
    61: "leichter Regen", 63: "Regen", 65: "starker Regen", 66: "leichter gefrierender Regen",
    67: "gefrierender Regen", 71: "leichter Schneefall", 73: "Schneefall", 75: "starker Schneefall",
    77: "Schneegriesel", 80: "leichte Regenschauer", 81: "Regenschauer", 82: "heftige Regenschauer",
    85: "leichte Schneeschauer", 86: "starke Schneeschauer", 95: "Gewitter",
    96: "Gewitter mit leichtem Hagel", 99: "Gewitter mit starkem Hagel",
}
WEATHER_METRICS = {"temperature": "temperature", "apparent_temperature": "apparent", "humidity": "humidity",
                   "wind": "wind", "gusts": "gusts", "precipitation": "precipitation", "cloud": "cloud"}


def weather_interval_sec(cfg):
    try:
        minutes = int((cfg.get("weather") or {}).get("interval_min", 10))
    except (TypeError, ValueError):
        minutes = 10
    return max(5, min(120, minutes)) * 60


def _ssl_context():
    if certifi:
        try:
            return ssl.create_default_context(cafile=certifi.where())
        except Exception:  # noqa: BLE001
            pass
    return ssl.create_default_context()


GEOCODE_API = os.environ.get("ABLAUF_GEOCODE_API", "https://geocoding-api.open-meteo.com/v1/search")


def geocode_city(query, count=6, timeout=8):
    """Sucht Orte nach Namen (Open-Meteo-Geocoding, kein Schluessel noetig).
    Gibt eine Liste mit name, label, lat, lon zurueck."""
    if urlrequest is None:
        raise RuntimeError("urllib.request fehlt (OpenWrt: opkg install python3-urllib)")
    from urllib.parse import quote
    url = f"{GEOCODE_API}?name={quote(query.strip())}&count={int(count)}&language=de&format=json"
    request_obj = urlrequest.Request(url, headers={"User-Agent": "MQTT-Ablaufplaner"})
    kwargs = {"timeout": timeout}
    if url.startswith("https"):
        kwargs["context"] = _ssl_context()
    with urlrequest.urlopen(request_obj, **kwargs) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
    out = []
    for r in payload.get("results") or []:
        try:
            lat, lon = float(r["latitude"]), float(r["longitude"])
        except (KeyError, TypeError, ValueError):
            continue
        parts = [r.get("name") or "", r.get("admin1") or "", r.get("country") or ""]
        label = ", ".join(p for p in parts if p)
        out.append({"name": r.get("name") or label, "label": label, "lat": round(lat, 4), "lon": round(lon, 4)})
    return out


def fetch_weather(lat, lon, timeout=8):
    """Ruft das aktuelle Wetter fuer eine Position ab (Open-Meteo, JSON)."""
    if urlrequest is None:
        raise RuntimeError("urllib.request fehlt (OpenWrt: opkg install python3-urllib)")
    url = (f"{WEATHER_API}?latitude={lat:.4f}&longitude={lon:.4f}&current={WEATHER_FIELDS}"
           f"&timezone=auto&wind_speed_unit=kmh")
    request_obj = urlrequest.Request(url, headers={"User-Agent": "MQTT-Ablaufplaner"})
    kwargs = {"timeout": timeout}
    if url.startswith("https"):
        kwargs["context"] = _ssl_context()
    with urlrequest.urlopen(request_obj, **kwargs) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
    cur = payload.get("current")
    if not isinstance(cur, dict):
        raise ValueError("Antwort ohne aktuelle Wetterdaten")

    def num(key):
        value = cur.get(key)
        return float(value) if isinstance(value, (int, float)) else None

    code = cur.get("weather_code")
    code = int(code) if isinstance(code, (int, float)) else -1
    flags = {
        "rain": code in RAIN_CODES or (num("rain") or 0) > 0 or (num("showers") or 0) > 0,
        "snow": code in SNOW_CODES or (num("snowfall") or 0) > 0,
        "thunder": code in (95, 96, 99),
        "fog": code in (45, 48),
        "clear": code in (0, 1),
        "cloudy": code in (2, 3),
    }
    return {"temperature": num("temperature_2m"), "apparent": num("apparent_temperature"),
            "humidity": num("relative_humidity_2m"), "wind": num("wind_speed_10m"),
            "gusts": num("wind_gusts_10m"), "precipitation": num("precipitation"),
            "cloud": num("cloud_cover"), "code": code, "text": WMO_TEXT.get(code, "unbekannt"),
            "flags": flags, "is_day": bool(cur.get("is_day")), "time": cur.get("time"),
            "lat": lat, "lon": lon, "fetched": time.time()}


def evaluate_weather(spec, data):
    """Wertet eine Wetter-Angabe (Bedingung bzw. Ausloeser) gegen die aktuellen
    Wetterdaten aus. Gibt (trifft_zu, Wert_als_Text) zurueck."""
    metric = spec.get("weather_metric", "temperature")
    if metric == "state":
        has = bool(data["flags"].get(spec.get("weather_state", "rain"), False))
        return (not has if spec.get("weather_op") == "not" else has), data["text"]
    value = data.get(WEATHER_METRICS.get(metric, "temperature"))
    if value is None:
        return False, ""
    return _compare(spec.get("weather_op", "gt"), value, spec.get("weather_value", "")), _fmt_num(float(value))


def extract_json_field(payload_text, path):
    """Liest ein Feld aus einer JSON-Nachricht. path: "temperature",
    "sensor.temp" oder "werte.0" (Listenindex). Gibt (True, Text) oder
    (False, Fehlergrund) zurueck."""
    try:
        data = json.loads(payload_text)
    except Exception:
        return False, "Nachricht ist kein JSON"
    cur = data
    for part in [p for p in str(path).strip().split(".") if p != ""]:
        if isinstance(cur, dict) and part in cur:
            cur = cur[part]
        elif (isinstance(cur, list) and part.lstrip("-").isdigit()
              and -len(cur) <= int(part) < len(cur)):
            cur = cur[int(part)]
        else:
            return False, f"Feld '{path}' nicht gefunden"
    if isinstance(cur, bool):
        return True, "true" if cur else "false"
    if cur is None:
        return True, ""
    if isinstance(cur, (dict, list)):
        return True, json.dumps(cur, ensure_ascii=False)
    return True, str(cur)


def fill_payload(template, payload_ctx):
    """Ersetzt {payload} durch die empfangene Nachricht und {payload.feld}
    durch ein Feld aus einer JSON-Nachricht (fehlt das Feld: leerer Text)."""
    def sub(match):
        path = match.group(1)
        if not path:
            return payload_ctx
        ok, value = extract_json_field(payload_ctx, path)
        return value if ok else ""
    return _PLACEHOLDER.sub(sub, str(template))


TRUE_WORDS = ("1", "true", "on", "an", "ein", "ja", "yes", "wahr")


def is_truthy(value):
    """Merker-Wert als Wahrheitswert (1 / true / on / an / ein / ja / yes / wahr)."""
    return str(value).strip().lower() in TRUE_WORDS


def _to_float(value):
    """Zahl aus Text (Komma oder Punkt als Dezimaltrenner) oder None."""
    try:
        number = float(str(value).strip().replace(",", "."))
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _fmt_num(number):
    if number == int(number):
        return str(int(number))
    return ("%f" % number).rstrip("0").rstrip(".")


def _compare(op, left, right):
    """Vergleicht zwei Werte als Text bzw. (bei Zahlen) numerisch."""
    left, right = str(left), str(right)
    a, b = _to_float(left), _to_float(right)
    both = a is not None and b is not None
    if op == "eq":
        return left == right or (both and a == b)
    if op == "neq":
        return not (left == right or (both and a == b))
    if op == "contains":
        return right in left
    if op in ("gt", "gte", "lt", "lte"):
        if not both:
            return False
        return {"gt": a > b, "gte": a >= b, "lt": a < b, "lte": a <= b}[op]
    return False


def value_truthy(value):
    """Wahrheitswert eines beliebigen Werts: Zahl ungleich 0 oder 1/true/on/an/ja ..."""
    if value is None:
        return False
    number = _to_float(value)
    if number is not None:
        return number != 0
    return is_truthy(value)


def _short(value, limit=24):
    text = "-" if value is None else str(value)
    return text if len(text) <= limit else text[:limit - 1] + "..."


MATH_SYMBOLS = {"add": "+", "sub": "-", "mul": "*", "div": "/", "mod": "mod", "pow": "^",
                "min": "min", "max": "max", "avg": "Mittel"}
CMP_SYMBOLS = {"eq": "=", "neq": "!=", "contains": "enthaelt", "gt": ">", "gte": ">=",
               "lt": "<", "lte": "<=", "true": "ist wahr", "false": "ist falsch"}
LETTERS = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"


def math_fold(op, nums):
    """Verrechnet mehrere Zahlen von links nach rechts."""
    if op == "add":
        result = sum(nums)
    elif op == "sub":
        result = nums[0] - sum(nums[1:])
    elif op == "mul":
        result = 1.0
        for n in nums:
            result *= n
    elif op in ("div", "mod"):
        result = nums[0]
        for n in nums[1:]:
            if n == 0:
                raise ZeroDivisionError("Division durch 0")
            result = result / n if op == "div" else result % n
    elif op == "pow":
        result = nums[0]
        for n in nums[1:]:
            result = result ** n
        if isinstance(result, complex):
            raise ValueError("Ergebnis ist keine reelle Zahl")
    elif op == "min":
        result = min(nums)
    elif op == "max":
        result = max(nums)
    elif op == "avg":
        result = sum(nums) / len(nums)
    else:
        raise ValueError(f"Unbekannte Rechenart {op!r}")
    if not math.isfinite(result):
        raise ValueError("Ergebnis ist keine endliche Zahl")
    return result


def format_math(result, digits):
    """Zahl als Text: auf 'digits' Nachkommastellen gerundet (None = automatisch)."""
    try:
        d = None if digits in (None, "") else max(0, min(6, int(float(digits))))
    except (TypeError, ValueError):
        d = None
    return _fmt_num(round(result, 6 if d is None else d))


def evaluate_condition(node, payload_ctx, location, now=None, markers=None, weather=None):
    """Wertet einen Bedingungs-Block aus und gibt True ("Ja") oder False
    ("Nein") zurueck."""
    try:
        now = now or datetime.now().astimezone()
        ctype = node.get("cond_type", "payload")

        if ctype == "time":
            cur = now.hour * 60 + now.minute
            a = _parse_hhmm(node.get("time_from"))
            b = _parse_hhmm(node.get("time_to"))
            mode = node.get("time_mode", "between")
            if a is None:
                return False
            if mode == "after":
                return cur >= a
            if mode == "before":
                return cur < a
            if b is None:
                return False
            if a <= b:
                return a <= cur < b
            return cur >= a or cur < b  # Zeitfenster ueber Mitternacht

        if ctype == "sun":
            lat = float((location or {}).get("lat", 51.1657))
            lon = float((location or {}).get("lon", 10.4515))
            off = int(float(node.get("sun_offset_min", 0) or 0))
            up = is_sun_up(now, lat, lon, off)
            return up if node.get("sun_state", "up") == "up" else not up

        if ctype == "weekday":
            days = [int(d) for d in (node.get("weekdays") or [])]
            return now.weekday() in days  # 0 = Montag ... 6 = Sonntag

        if ctype == "date":
            d1 = _parse_date(node.get("date_from"))
            d2 = _parse_date(node.get("date_to"))
            yearly = bool(node.get("date_yearly"))
            today = now.date()
            if d1 is None:
                return False
            if node.get("date_mode", "equal") == "equal":
                if yearly:
                    return (today.month, today.day) == (d1.month, d1.day)
                return today == d1
            if d2 is None:
                return False
            if yearly:
                t = (today.month, today.day)
                a = (d1.month, d1.day)
                b = (d2.month, d2.day)
                return a <= t <= b if a <= b else (t >= a or t <= b)
            return d1 <= today <= d2

        if ctype == "weather":
            data = weather() if callable(weather) else weather
            if not data:
                return False
            return evaluate_weather(node, data)[0]

        if ctype == "marker":
            values = markers or {}
            mid = node.get("marker_id")
            if mid not in values:
                return False
            current = values[mid]
            op = node.get("marker_op", "eq")
            if op == "true":
                return is_truthy(current)
            if op == "false":
                return not is_truthy(current)
            return _compare(op, current, node.get("marker_cmp", ""))

        # Standard: Vergleich mit der zuletzt empfangenen Nachricht
        return _compare(node.get("operator", "eq"), payload_ctx, node.get("compare_value", ""))
    except Exception:
        return False


# --------------------------------------------------------------------------
# MQTT: einmaliges Veroeffentlichen (kurzlebige Verbindung pro Aufruf, damit
# gleichzeitig laufende Ablaeufe sich nicht gegenseitig blockieren koennen)
# --------------------------------------------------------------------------
def make_mqtt_client(client_id):
    """Erzeugt einen MQTT-Client und funktioniert sowohl mit paho-mqtt 2.x
    als auch mit aelteren 1.x-Versionen (z. B. aus den opkg-Paketen von
    OpenWrt/GL.iNet-Routern)."""
    if hasattr(mqtt, "CallbackAPIVersion"):
        return mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
                           client_id=client_id, protocol=mqtt.MQTTv311)
    return mqtt.Client(client_id=client_id, protocol=mqtt.MQTTv311)


def mqtt_publish_once(broker: dict, topic: str, payload: str, qos: int = 0,
                       retain: bool = False, timeout: float = 5.0) -> None:
    if not MQTT_AVAILABLE:
        raise RuntimeError(
            "Das Python-Paket 'paho-mqtt' ist nicht installiert. "
            "Bitte 'pip install paho-mqtt' ausfuehren."
        )

    done = threading.Event()
    result = {"error": None}
    client = make_mqtt_client(f"flow-{uuid.uuid4().hex[:8]}")

    if broker.get("username"):
        client.username_pw_set(broker.get("username"), broker.get("password") or None)
    if broker.get("tls"):
        ctx = ssl._create_unverified_context()
        client.tls_set_context(ctx)
        client.tls_insecure_set(True)

    def on_connect(c, userdata, flags, reason_code=None, properties=None):
        if reason_code == 0:
            c.publish(topic, payload, qos=qos, retain=retain)
        else:
            result["error"] = f"Verbindung zum Broker fehlgeschlagen ({reason_code})"
            done.set()

    def on_publish(c, userdata, mid, reason_code=None, properties=None):
        done.set()

    client.on_connect = on_connect
    client.on_publish = on_publish

    try:
        client.connect(broker["host"], int(broker.get("port", 1883)), keepalive=10)
    except Exception as e:
        raise RuntimeError(f"Verbindung zu {broker['host']}:{broker.get('port', 1883)} fehlgeschlagen: {e}")

    client.loop_start()
    finished_in_time = done.wait(timeout)
    client.loop_stop()
    try:
        client.disconnect()
    except Exception:
        pass

    if result["error"]:
        raise RuntimeError(result["error"])
    if not finished_in_time:
        raise RuntimeError("Zeitueberschreitung beim Senden der Nachricht.")


# --------------------------------------------------------------------------
# Laufzeit-Engine: haelt dauerhafte MQTT-Verbindungen fuer alle
# "MQTT Empfangen"-Bloecke offen und fuehrt bei ankommenden Nachrichten den
# angeschlossenen Ablauf aus.
# --------------------------------------------------------------------------
class FlowEngine:
    def __init__(self):
        self._clients = {}     # broker_id -> mqtt.Client
        self._lock = threading.RLock()
        self.last_events = []  # kleine Historie fuer die Oberflaeche
        self._events_lock = threading.RLock()
        self.markers = {}          # Merker-ID -> aktueller Wert (Text)
        self._marker_init = {}     # zuletzt gesehener Startwert je Merker
        self._mlock = threading.RLock()
        self._persisted = self._load_persisted_markers()
        self._tl = threading.local()          # Lauf-ID je Ablauf-Thread
        self._trace_lock = threading.RLock()
        self._trace_events = []               # Ablauf-Protokoll fuer die Anzeige
        self._trace_seq = 0
        self._wlock = threading.RLock()       # Wetter-Zwischenspeicher
        self._wfetch_lock = threading.Lock()  # nur ein Abruf gleichzeitig
        self._weather = None
        self._weather_error = ""
        self._weather_state = {}              # Ausloeser-ID -> letztes Ergebnis
        self._weather_seen = {}               # Ausloeser-ID -> zuletzt gesehener Abruf
        self._weather_kick = threading.Event()
        self._values = {}                     # zuletzt empfangener Wert je Block (z. B. MQTT-Empfang)

    def log_event(self, text: str) -> None:
        with self._events_lock:
            self.last_events.insert(0, {
                "time": datetime.now().strftime("%H:%M:%S"),
                "text": text
            })
            self.last_events = self.last_events[:50]

    def get_events(self):
        with self._events_lock:
            return list(self.last_events)

    def rebuild(self, cfg: dict) -> None:
        try:
            self.sync_markers(cfg)
        except Exception as exc:  # noqa: BLE001
            self.log_event(f"Merker konnten nicht abgeglichen werden: {exc}")
        self._weather_kick.set()
        with self._lock:
            in_nodes = [n for n in cfg["nodes"] if n["type"] == "mqtt_in" and n.get("broker_id") and n.get("topic")]
            needed_broker_ids = {n["broker_id"] for n in in_nodes}

            for bid in list(self._clients.keys()):
                if bid not in needed_broker_ids:
                    self._stop_client(bid)

            brokers_by_id = {b["id"]: b for b in cfg["brokers"]}
            for bid in needed_broker_ids:
                broker = brokers_by_id.get(bid)
                if not broker:
                    continue
                if bid not in self._clients:
                    try:
                        self._start_client(bid, broker)
                    except Exception as exc:  # noqa: BLE001 - Webseite soll trotzdem starten
                        self.log_event(f"Fehler beim Start der MQTT-Verbindung "
                                       f"'{broker.get('name', bid)}': {exc}")
                else:
                    topics = {n["topic"] for n in in_nodes if n["broker_id"] == bid}
                    for t in topics:
                        try:
                            self._clients[bid].subscribe(t)
                        except Exception:
                            pass

    def _start_client(self, bid: str, broker: dict) -> None:
        if not MQTT_AVAILABLE:
            return
        client = make_mqtt_client(f"engine-{bid}-{uuid.uuid4().hex[:6]}")
        if broker.get("username"):
            client.username_pw_set(broker.get("username"), broker.get("password") or None)
        if broker.get("tls"):
            ctx = ssl._create_unverified_context()
            client.tls_set_context(ctx)
            client.tls_insecure_set(True)

        def on_connect(c, userdata, flags, reason_code=None, properties=None):
            if reason_code == 0:
                cfg = load_config()
                topics = {n["topic"] for n in cfg["nodes"]
                          if n["type"] == "mqtt_in" and n.get("broker_id") == bid and n.get("topic")}
                for t in topics:
                    try:
                        c.subscribe(t)
                    except Exception:
                        pass

        def on_message(c, userdata, msg):
            try:
                payload_str = msg.payload.decode("utf-8", errors="replace")
            except Exception:
                payload_str = ""
            cfg = load_config()
            matches = [n for n in cfg["nodes"]
                       if n["type"] == "mqtt_in" and n.get("broker_id") == bid and n.get("topic") == msg.topic]
            for node in matches:
                self._values[node["id"]] = payload_str      # Wert steht danach als Eingang bereit
                required = (node.get("payload") or "").strip()
                if not required or payload_str == required:
                    self.log_event(f"Ereignis '{node.get('label') or node['id']}' ausgeloest ({msg.topic})")
                    threading.Thread(target=self.run_flow_from, args=(node["id"], payload_str, "out"),
                                      daemon=True).start()

        client.on_connect = on_connect
        client.on_message = on_message
        client.reconnect_delay_set(min_delay=1, max_delay=15)
        try:
            client.connect(broker["host"], int(broker.get("port", 1883)), keepalive=30)
            client.loop_start()
            self._clients[bid] = client
        except Exception:
            # Verbindung derzeit nicht moeglich - naechster rebuild() (z. B.
            # nach dem Speichern) versucht es erneut.
            pass

    def _stop_client(self, bid: str) -> None:
        client = self._clients.pop(bid, None)
        if client:
            try:
                client.loop_stop()
                client.disconnect()
            except Exception:
                pass

    # ---- Wetter -----------------------------------------------------------
    def get_weather(self, cfg=None, force=False):
        """Liefert (Daten oder None, Fehlertext). Die Daten werden hoechstens im
        eingestellten Intervall neu abgerufen; schlaegt ein Abruf fehl, werden
        aeltere Daten (bis 1 Stunde) weiter verwendet."""
        cfg = cfg or load_config()
        loc = cfg.get("location") or {}
        try:
            lat, lon = float(loc.get("lat")), float(loc.get("lon"))
        except (TypeError, ValueError):
            return None, "Standort ungueltig"
        ttl = weather_interval_sec(cfg)

        def fresh(d):
            return d is not None and d["lat"] == lat and d["lon"] == lon and time.time() - d["fetched"] < ttl

        with self._wlock:
            if not force and fresh(self._weather):
                return self._weather, ""
        with self._wfetch_lock:
            with self._wlock:
                if not force and fresh(self._weather):    # ein anderer Thread war schneller
                    return self._weather, ""
            try:
                data = fetch_weather(lat, lon)
            except Exception as exc:  # noqa: BLE001
                message = str(exc) or exc.__class__.__name__
                with self._wlock:
                    self._weather_error = message
                    old = self._weather
                    if old and old["lat"] == lat and old["lon"] == lon and time.time() - old["fetched"] < 3600:
                        return old, message
                return None, message
            with self._wlock:
                self._weather = data
                self._weather_error = ""
            return data, ""

    def weather_data(self):
        """Fuer Bedingungen: Wetterdaten oder None (mit Meldung im Protokoll)."""
        data, err = self.get_weather()
        if data is None:
            self.log_event(f"Wetterdaten nicht verfuegbar: {err}")
        return data

    def weather_summary(self):
        with self._wlock:
            d = self._weather
            return {"ok": d is not None and not self._weather_error, "error": self._weather_error,
                    "data": d, "age": int(time.time() - d["fetched"]) if d else None}

    def start_weather_poller(self):
        threading.Thread(target=self._weather_loop, daemon=True).start()

    def _weather_loop(self):
        logged = None
        while True:
            try:
                cfg = load_config()
                nodes = [n for n in cfg["nodes"] if n["type"] == "weather_in"]
                ids = {n["id"] for n in nodes}
                for nid in list(self._weather_state):
                    if nid not in ids:
                        self._weather_state.pop(nid, None)
                        self._weather_seen.pop(nid, None)
                if nodes:
                    data, err = self.get_weather(cfg)
                    if err and err != logged:
                        self.log_event(f"Wetter: Abruf fehlgeschlagen - {err}")
                    logged = err or None
                    if data:
                        self._check_weather_triggers(nodes, data)
            except Exception as exc:  # noqa: BLE001
                self.log_event(f"Wetter-Abfrage: {exc}")
            self._weather_kick.wait(60)
            self._weather_kick.clear()

    def _check_weather_triggers(self, nodes, data):
        for n in nodes:
            result, value = evaluate_weather(n, data)
            prev = self._weather_state.get(n["id"])
            new_data = self._weather_seen.get(n["id"]) != data["fetched"]
            self._weather_seen[n["id"]] = data["fetched"]
            mode = n.get("weather_mode", "rise")
            if prev is None:                      # erster Abruf: nur auf Wunsch ausloesen
                fire = result and bool(n.get("weather_fire_start"))
            elif mode == "any":
                fire = result != prev
            elif mode == "while":
                fire = result and new_data
            else:
                fire = result and not prev
            self._weather_state[n["id"]] = result
            if fire:
                self.log_event(f"Wetter-Ausloeser '{n.get('label') or 'Wetter'}' ausgeloest (Wert: {value})")
                threading.Thread(target=self.run_flow_from, args=(n["id"], value, "out"), daemon=True).start()

    # ---- Ablauf-Anzeige -------------------------------------------------
    def _trace(self, kind, **data):
        """Haelt fest, was der Ablauf gerade tut (Kante durchlaufen, Block
        betreten/verlassen ...) - die Weboberflaeche zeigt es als wandernden
        Punkt und leuchtenden Block an."""
        with self._trace_lock:
            self._trace_seq += 1
            event = {"seq": self._trace_seq, "t": round(time.time(), 3),
                     "run": getattr(self._tl, "run", ""), "kind": kind}
            event.update(data)
            self._trace_events.append(event)
            if len(self._trace_events) > 400:
                del self._trace_events[:100]

    def get_trace(self, since):
        with self._trace_lock:
            if since < 0:
                return [], self._trace_seq
            if since > self._trace_seq:      # Server wurde neu gestartet
                since = 0
            return [e for e in self._trace_events if e["seq"] > since], self._trace_seq

    # ---- Merker --------------------------------------------------------
    def _load_persisted_markers(self):
        try:
            with open(MARKERS_PATH, "r", encoding="utf-8") as f:
                data = json.load(f)
            return {str(k): str(v) for k, v in data.items()} if isinstance(data, dict) else {}
        except Exception:
            return {}

    def _save_persisted_markers(self):
        try:
            tmp = MARKERS_PATH + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(self._persisted, f, indent=2, ensure_ascii=False)
            os.replace(tmp, MARKERS_PATH)
        except Exception as exc:  # noqa: BLE001
            self.log_event(f"Merker konnten nicht gespeichert werden: {exc}")

    def sync_markers(self, cfg: dict) -> None:
        """Gleicht die Laufzeit-Werte mit der Konfiguration ab: neue Merker
        bekommen ihren Startwert (bzw. den gespeicherten Wert, wenn remanent),
        gelöschte Merker verschwinden, und eine geaenderte Startwert-Angabe
        wird sofort uebernommen."""
        with self._mlock:
            nodes = {n["id"]: n for n in cfg["nodes"] if n["type"] == "marker"}
            for mid in list(self.markers):
                if mid not in nodes:
                    del self.markers[mid]
                    self._marker_init.pop(mid, None)
            changed = False
            for mid, n in nodes.items():
                init = str(n.get("marker_initial", ""))
                retain = bool(n.get("marker_retain"))
                if mid not in self.markers:
                    self.markers[mid] = self._persisted[mid] if (retain and mid in self._persisted) else init
                elif self._marker_init.get(mid) != init:
                    self.markers[mid] = init
                self._marker_init[mid] = init
                if retain:
                    if self._persisted.get(mid) != self.markers[mid]:
                        self._persisted[mid] = self.markers[mid]
                        changed = True
                elif mid in self._persisted:
                    del self._persisted[mid]
                    changed = True
            for mid in list(self._persisted):
                if mid not in nodes:
                    del self._persisted[mid]
                    changed = True
            if changed:
                self._save_persisted_markers()

    def get_markers(self) -> dict:
        with self._mlock:
            return dict(self.markers)

    def set_marker(self, node: dict, value) -> str:
        value = str(value)
        with self._mlock:
            self.markers[node["id"]] = value
            if node.get("marker_retain"):
                self._persisted[node["id"]] = value
                self._save_persisted_markers()
        return value

    def apply_marker_action(self, node: dict, payload_ctx: str) -> str:
        action = node.get("marker_action", "set")
        with self._mlock:
            current = self.markers.get(node["id"], str(node.get("marker_initial", "")))
            if action == "set":
                new = fill_payload(node.get("marker_value", ""), payload_ctx)
            elif action == "store":
                # Empfangenen Wert (ganze Nachricht oder ein JSON-Feld) speichern
                path = str(node.get("marker_value", "")).strip()
                if path:
                    found, value = extract_json_field(payload_ctx, path)
                    if not found:
                        raise ValueError(f"{value} (Nachricht: {payload_ctx[:60]!r})")
                    new = value
                else:
                    new = payload_ctx
            elif action == "toggle":
                new = "0" if is_truthy(current) else "1"
            elif action in ("inc", "dec"):
                step = _to_float(node.get("marker_value", "1"))
                base = _to_float(current)
                step = 1.0 if step is None else step
                base = 0.0 if base is None else base
                new = _fmt_num(base + step if action == "inc" else base - step)
            elif action == "reset":
                new = str(node.get("marker_initial", ""))
            else:
                new = current
            return self.set_marker(node, new)

    # ---- Eingaenge / Werte (Bedingung, UND/ODER, Rechnen) -------------
    @staticmethod
    def _node_name(node):
        return node.get("label") or NODE_TITLES.get(node["type"], node["type"])

    @staticmethod
    def _inputs_of(node, g):
        """Alle Linien, die in den Block fuehren (in der Reihenfolge der Konfiguration =
        A, B, C ...). Reine Ausloeser-Linien aelterer Dateien zaehlen nicht."""
        return [c for c in g.conns if c.get("to") == node["id"] and not c.get("trigger_only")
                and g.nodes.get(c.get("from"))]

    def _emit_input(self, conn, result, label):
        """Zeigt in der Weboberflaeche, dass ueber diese Linie ein Wert gelesen wurde."""
        if conn.get("id") and conn.get("id") != getattr(self._tl, "edge", None):
            self._trace("data", conn=conn["id"], result=result, label=label)

    def _value(self, src, ctx, g, stack=()):
        """Aktueller Wert eines Blocks als Text (None = noch kein Wert)."""
        if src["id"] in stack:
            return None
        stack = tuple(stack) + (src["id"],)
        t = src["type"]
        if t == "marker":
            with self._mlock:
                return self.markers.get(src["id"])
        if t == "weather_in":
            data = self.weather_data()
            return evaluate_weather(src, data)[1] if data else None
        if t == "math":
            return self._math(src, ctx, g, stack)[0]
        if t == "condition":
            return "1" if self._cond_result(src, ctx, g, stack)[0] else "0"
        if t in ("and", "or"):
            return "1" if self._gate(src, ctx, g, stack)[0] else "0"
        return self._values.get(src["id"])

    def _truth(self, src, port, ctx, g, stack):
        """Ja/Nein-Wert eines Blocks, wenn er als Eingang eines UND/ODER dient."""
        if src["id"] in stack:
            return False
        t = src["type"]
        inner = tuple(stack) + (src["id"],)
        if t == "condition":
            result = self._cond_result(src, ctx, g, inner)[0]
            return (not result) if port == "false" else result
        if t in ("and", "or"):
            return self._gate(src, ctx, g, inner)[0]
        if t == "weather_in":
            data = self.weather_data()
            return bool(data) and evaluate_weather(src, data)[0]
        return value_truthy(self._value(src, ctx, g, stack))

    def _cond_result(self, node, ctx, g, stack, emit=False):
        """Wertet eine Bedingung aus. Gibt (Ja/Nein, Detailtext) zurueck."""
        ctype = node.get("cond_type", "payload")
        if ctype != "inputs":
            if ctype == "marker" and node.get("marker_id") and emit:
                self._trace("ref", marker=node["marker_id"], target=node["id"])
            ok = evaluate_condition(node, ctx, g.location, markers=self.get_markers(),
                                    weather=self.weather_data)
            return ok, ""
        ins = self._inputs_of(node, g)
        op = node.get("operator", "eq")
        values = []
        for c in ins:
            src = g.nodes[c["from"]]
            values.append(self._value(src, ctx, g, stack))
        if values and values[0] is None:
            values[0] = ctx                      # Eingang ohne eigenen Wert: Wert des laufenden Ablaufs
        for c, v in zip(ins, values):
            if emit:
                self._emit_input(c, None, _short(v, 12))
        if not ins:
            return False, "keine Eingaenge"
        for i, v in enumerate(values):
            if v is None:
                return False, f"Eingang {LETTERS[i % 26]} ({self._node_name(g.nodes[ins[i]['from']])}) hat noch keinen Wert"
        sym = CMP_SYMBOLS.get(op, op)
        if op in ("true", "false"):
            want = op == "true"
            ok = all(value_truthy(v) == want for v in values)
            return ok, " ; ".join(f"{LETTERS[i % 26]}={_short(v)}" for i, v in enumerate(values)) + f" {sym}"
        if len(values) == 1:
            other = node.get("compare_value", "")
            return _compare(op, values[0], other), f"{_short(values[0])} {sym} {_short(other)}"
        ok = all(_compare(op, values[i], values[i + 1]) for i in range(len(values) - 1))
        return ok, f" {sym} ".join(_short(v) for v in values)

    def _gate(self, node, ctx, g, stack, emit=False):
        """UND/ODER: Gibt (Ergebnis, [(Name, Ja/Nein), ...]) zurueck."""
        details = []
        for c in self._inputs_of(node, g):
            src = g.nodes[c["from"]]
            res = self._truth(src, c.get("from_port", "out"), ctx, g, stack)
            details.append((self._node_name(src), res))
            if emit:
                self._emit_input(c, res, "Ja" if res else "Nein")
        if not details:
            return False, []
        values = [r for _name, r in details]
        return (all(values) if node["type"] == "and" else any(values)), details

    def _math(self, node, ctx, g, stack, emit=False):
        """Rechnen: Gibt (Ergebnis-Text oder None, Detailtext/Fehlergrund) zurueck."""
        ins = self._inputs_of(node, g)
        if not ins:
            return None, "keine Eingaenge verbunden"
        nums = []
        for i, c in enumerate(ins):
            src = g.nodes[c["from"]]
            raw = self._value(src, ctx, g, stack)
            if emit:
                self._emit_input(c, None, _short(raw, 12))
            letter = LETTERS[i % 26]
            if raw is None:
                return None, f"Eingang {letter} ({self._node_name(src)}) hat noch keinen Wert"
            number = _to_float(raw)
            if number is None:
                return None, f"Eingang {letter} ({self._node_name(src)}) ist keine Zahl: {_short(raw, 30)!r}"
            nums.append(number)
        op = node.get("math_op", "add")
        if len(nums) == 1:
            const = _to_float(node.get("math_const", "0"))
            if const is None:
                return None, f"Konstante {node.get('math_const')!r} ist keine Zahl"
            nums.append(const)
        try:
            result = math_fold(op, nums)
        except (ArithmeticError, ValueError) as exc:
            return None, str(exc)
        text = format_math(result, node.get("math_round", ""))
        sym = MATH_SYMBOLS.get(op, op)
        if op in ("min", "max", "avg"):
            expr = f"{sym}({'; '.join(_fmt_num(n) for n in nums)})"
        else:
            expr = f" {sym} ".join(_fmt_num(n) for n in nums)
        return text, f"{expr} = {text}"

    def _delay_seconds(self, node: dict) -> float:
        """Wartezeit in Sekunden - als Festwert oder aus einem Merker-Wert."""
        fixed = max(0.0, float(node.get("delay_sec", 1.0) or 0))
        if node.get("delay_source", "fixed") != "marker":
            return fixed
        self._trace("ref", marker=node.get("delay_marker_id"), target=node["id"])
        with self._mlock:
            raw = self.markers.get(node.get("delay_marker_id"))
        factor = {"ms": 0.001, "s": 1.0, "min": 60.0, "h": 3600.0}.get(
            node.get("delay_marker_unit", "s"), 1.0)
        number = _to_float(raw)
        if number is None or number < 0:
            self.log_event(f"Wartezeit '{node.get('label') or node['id']}': Merker-Wert {raw!r} "
                           f"ist keine gueltige Dauer - verwende Festwert {fixed:g} s")
            return fixed
        return min(number * factor, 7 * 86400.0)  # hoechstens 7 Tage

    # ---- Ablauf-Ausfuehrung -------------------------------------------
    def run_flow_from(self, start_node_id: str, payload_ctx: str, start_port: str) -> None:
        self._tl.run = uuid.uuid4().hex[:6]
        self._trace("start", node=start_node_id)
        cfg = load_config()
        nodes_by_id = {n["id"]: n for n in cfg["nodes"]}
        brokers_by_id = {b["id"]: b for b in cfg["brokers"]}
        visited = set()
        self._tl.g = types.SimpleNamespace(nodes=nodes_by_id, brokers=brokers_by_id,
                                           conns=cfg["connections"], location=cfg.get("location") or {})
        self._tl.edge = None
        self._values[start_node_id] = payload_ctx
        self._walk(start_node_id, start_port, payload_ctx, nodes_by_id, brokers_by_id,
                   cfg["connections"], visited)

    def _walk(self, node_id, from_port, payload_ctx, nodes_by_id, brokers_by_id, connections, visited):
        edges = [c for c in connections if c["from"] == node_id and c.get("from_port", "out") == from_port]
        for edge in edges:
            target = nodes_by_id.get(edge["to"])
            if not target:
                continue
            guard = (target["id"], payload_ctx)
            if guard in visited:
                continue  # einfache Zyklen-Bremse
            visited.add(guard)
            self._trace("edge", conn=edge.get("id", ""), frm=node_id, port=from_port, to=target["id"])
            self._trace("enter", node=target["id"])
            self._tl.edge = edge.get("id")
            self._tl.out_payload = None
            next_port = self._execute(target, payload_ctx, brokers_by_id, nodes_by_id, connections)
            out_payload = self._tl.out_payload
            next_ctx = payload_ctx if out_payload is None else out_payload
            self._values[target["id"]] = next_ctx
            self._trace("leave", node=target["id"], result=next_port or "stop")
            if next_port:
                self._walk(target["id"], next_port, next_ctx, nodes_by_id, brokers_by_id, connections, visited)

    def _execute(self, node: dict, payload_ctx: str, brokers_by_id: dict,
                 nodes_by_id: dict = None, connections: list = None) -> str:
        """Fuehrt einen einzelnen Block aus und gibt den Ausgangs-Port
        zurueck, ueber den der Ablauf weitergehen soll ("out", "true",
        "false") - oder None, um den Zweig zu beenden."""
        ntype = node["type"]
        try:
            if ntype == "mqtt_out":
                broker = brokers_by_id.get(node.get("broker_id"))
                if not broker:
                    self.log_event(f"Fehler: Aktion '{node.get('label') or node['id']}' hat keinen gueltigen Broker.")
                    return None
                text = fill_payload(node.get("payload") or "", payload_ctx)
                mqtt_publish_once(broker, node.get("topic", ""), text,
                                   qos=int(node.get("qos", 0) or 0), retain=bool(node.get("retain")))
                self.log_event(f"Gesendet: {node.get('topic')} = {text!r}")
                return "out"

            if ntype == "delay":
                time.sleep(self._delay_seconds(node))
                return "out"

            g = getattr(self._tl, "g", None) or types.SimpleNamespace(
                nodes=nodes_by_id or {}, brokers=brokers_by_id, conns=connections or [],
                location=load_config().get("location") or {})
            name = node.get("label") or node["id"]

            if ntype == "condition":
                ok, detail = self._cond_result(node, payload_ctx, g, (node["id"],), emit=True)
                ctype = node.get("cond_type", "payload")
                extra = f" [{detail}]" if detail else ""
                self.log_event(f"Bedingung '{name}' ({COND_LABELS.get(ctype, ctype)}){extra}: "
                               f"{'Ja' if ok else 'Nein'}")
                return "true" if ok else "false"

            if ntype in ("and", "or"):
                ok, details = self._gate(node, payload_ctx, g, (node["id"],), emit=True)
                title = "UND" if ntype == "and" else "ODER"
                if details:
                    parts = "; ".join(d_name + "=" + ("Ja" if d_res else "Nein") for d_name, d_res in details)
                    self.log_event(f"{title} '{name}' ({parts}): {'Ja' if ok else 'Nein'}")
                else:
                    self.log_event(f"{title} '{name}': keine Eingaenge verbunden - Ergebnis Nein")
                if node.get("gate_output") == "always":
                    self._tl.out_payload = "1" if ok else "0"
                    return "out"
                return "out" if ok else None

            if ntype == "math":
                text, detail = self._math(node, payload_ctx, g, (node["id"],), emit=True)
                if text is None:
                    self.log_event(f"Rechnen '{name}': {detail} - Zweig beendet")
                    return None
                self.log_event(f"Rechnen '{name}': {detail}")
                self._tl.out_payload = text
                return "out"

            if ntype == "marker":
                new = self.apply_marker_action(node, payload_ctx)
                self.log_event(f"Merker '{node.get('label') or node['id']}' = {new!r}")
                return "out"

            if ntype == "mqtt_in":
                # Ein Ereignis-Block als Zwischenstation macht inhaltlich
                # keinen Sinn, wird aber sicherheitshalber übersprungen.
                return "out"

        except Exception as exc:  # noqa: BLE001
            self.log_event(f"Fehler in Block '{node.get('label') or node['id']}': {exc}")
            return None

        return None


ENGINE = FlowEngine()


# --------------------------------------------------------------------------
# Flask-App
# --------------------------------------------------------------------------
app = Flask(__name__)


@app.route("/api/version")
def api_version():
    return jsonify({"version": APP_VERSION})


@app.route("/api/config", methods=["GET"])
def api_get_config():
    cfg = load_config()
    cfg["_events"] = ENGINE.get_events()
    cfg["_markers"] = ENGINE.get_markers()
    return jsonify(cfg)


@app.route("/api/config", methods=["POST"])
def api_save_config():
    data = request.get_json(force=True, silent=True)
    if not isinstance(data, dict):
        return jsonify({"error": "Ungueltige Daten"}), 400
    data.setdefault("server", DEFAULT_CONFIG["server"])
    data.setdefault("brokers", [])
    data.setdefault("nodes", [])
    data.setdefault("connections", [])
    data.setdefault("location", DEFAULT_CONFIG["location"])
    data.setdefault("pages", DEFAULT_CONFIG["pages"])
    data.setdefault("weather", DEFAULT_CONFIG["weather"])
    data["schema"] = 2
    save_config(data)
    ENGINE.rebuild(data)
    return jsonify({"status": "ok"})


@app.route("/api/mqtt-test", methods=["POST"])
def api_mqtt_test():
    """Sendet einmalig eine Testnachricht - fuer den 'Jetzt senden'-Knopf
    an einem Aktions-Block sowie fuer freie Tests."""
    data = request.get_json(force=True, silent=True) or {}
    broker_id = data.get("broker_id")
    cfg = load_config()
    broker = next((b for b in cfg["brokers"] if b["id"] == broker_id), None)
    if not broker:
        return jsonify({"error": "Broker nicht gefunden."}), 404
    try:
        mqtt_publish_once(broker, data.get("topic", ""), data.get("payload", ""),
                           qos=int(data.get("qos", 0) or 0), retain=bool(data.get("retain")))
    except Exception as exc:  # noqa: BLE001
        return jsonify({"error": str(exc)}), 502
    return jsonify({"status": "ok"})


@app.route("/api/nodes/<node_id>/simulate", methods=["POST"])
def api_simulate(node_id):
    """Simuliert ein ankommendes Ereignis, ohne auf eine echte MQTT-
    Nachricht zu warten - nuetzlich zum Testen eines Ablaufs."""
    data = request.get_json(force=True, silent=True) or {}
    payload_ctx = str(data.get("payload", ""))
    cfg = load_config()
    node = next((n for n in cfg["nodes"] if n["id"] == node_id), None)
    if not node:
        return jsonify({"error": "Block nicht gefunden."}), 404
    if node["type"] == "weather_in" and not payload_ctx:   # aktuellen Wetterwert mitgeben
        weather_now, _err = ENGINE.get_weather(cfg)
        if weather_now:
            payload_ctx = evaluate_weather(node, weather_now)[1]
    ENGINE.log_event(f"Simuliert: '{node.get('label') or node_id}'")
    threading.Thread(target=ENGINE.run_flow_from, args=(node_id, payload_ctx, "out"), daemon=True).start()
    return jsonify({"status": "ok"})


@app.route("/api/geocode")
def api_geocode():
    q = (request.args.get("q") or "").strip()
    if len(q) < 2:
        return jsonify({"ok": False, "error": "Bitte mindestens 2 Zeichen eingeben.", "results": []})
    try:
        return jsonify({"ok": True, "error": "", "results": geocode_city(q)})
    except Exception as exc:  # noqa: BLE001
        return jsonify({"ok": False, "error": f"Ortssuche nicht moeglich: {exc}", "results": []})


@app.route("/api/weather")
def api_weather():
    if request.args.get("refresh"):
        ENGINE.get_weather(force=True)
        ENGINE._weather_kick.set()      # Ausloeser sofort mit den neuen Daten pruefen
    return jsonify(ENGINE.weather_summary())


@app.route("/api/trace")
def api_trace():
    try:
        since = int(request.args.get("since", "-1"))
    except ValueError:
        since = -1
    events, last = ENGINE.get_trace(since)
    return jsonify({"events": events, "last": last})


@app.route("/api/markers", methods=["GET"])
def api_get_markers():
    return jsonify({"markers": ENGINE.get_markers()})


@app.route("/api/markers/<marker_id>", methods=["POST"])
def api_set_marker(marker_id):
    """Setzt den Wert eines Merkers von Hand (z. B. zum Testen)."""
    data = request.get_json(force=True, silent=True) or {}
    cfg = load_config()
    node = next((n for n in cfg["nodes"] if n["id"] == marker_id and n["type"] == "marker"), None)
    if not node:
        return jsonify({"error": "Merker nicht gefunden (noch nicht gespeichert?)."}), 404
    ENGINE.set_marker(node, data.get("value", ""))
    ENGINE.log_event(f"Merker '{node.get('label') or marker_id}' von Hand auf {str(data.get('value', ''))!r} gesetzt")
    return jsonify({"status": "ok"})


@app.route("/api/events")
def api_events():
    return jsonify({"events": ENGINE.get_events(), "markers": ENGINE.get_markers(),
                    "weather": ENGINE.weather_summary()})


# --------------------------------------------------------------------------
# App-Symbol (Startbildschirm-Symbol auf iPad/iPhone, Browser-Tab, Web-App)
# --------------------------------------------------------------------------
ICON_APPLE_180 = base64.b64decode(
    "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"
    "RU5ErkJggg=="
)
ICON_192 = base64.b64decode(
    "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"
    "gg=="
)
ICON_512 = base64.b64decode(
    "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"
    "gg=="
)
ICON_FAVICON = base64.b64decode(
    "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"
)

WEB_MANIFEST = {
    "name": "MQTT-Ablaufplaner",
    "short_name": "Ablaufplaner",
    "description": "MQTT Ablauf- und Verschaltungsplaner",
    "start_url": "/",
    "scope": "/",
    "display": "standalone",
    "background_color": "#0a0c0f",
    "theme_color": "#0a0c0f",
    "icons": [
        {"src": "/icon-192.png", "sizes": "192x192", "type": "image/png", "purpose": "any"},
        {"src": "/icon-512.png", "sizes": "512x512", "type": "image/png", "purpose": "any"},
    ],
}


def _png_response(data):
    resp = Response(data, mimetype="image/png")
    resp.headers["Cache-Control"] = "public, max-age=86400"
    return resp


@app.route("/apple-touch-icon.png")
@app.route("/apple-touch-icon-precomposed.png")
@app.route("/apple-touch-icon-180x180.png")
def route_apple_icon():
    return _png_response(ICON_APPLE_180)


@app.route("/icon-192.png")
def route_icon_192():
    return _png_response(ICON_192)


@app.route("/icon-512.png")
def route_icon_512():
    return _png_response(ICON_512)


@app.route("/favicon.ico")
@app.route("/favicon.png")
def route_favicon():
    return _png_response(ICON_FAVICON)


@app.route("/manifest.webmanifest")
def route_manifest():
    return Response(json.dumps(WEB_MANIFEST), mimetype="application/manifest+json")


@app.route("/")
def index():
    return Response(INDEX_HTML, mimetype="text/html")


# --------------------------------------------------------------------------
# Frontend
# --------------------------------------------------------------------------
INDEX_HTML = r"""
<!DOCTYPE html>
<html lang="de">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>MQTT-Ablaufplaner</title>
<link rel="icon" type="image/png" href="/favicon.png">
<link rel="apple-touch-icon" sizes="180x180" href="/apple-touch-icon.png">
<link rel="manifest" href="/manifest.webmanifest">
<meta name="apple-mobile-web-app-capable" content="yes">
<meta name="mobile-web-app-capable" content="yes">
<meta name="apple-mobile-web-app-title" content="Ablaufplaner">
<meta name="apple-mobile-web-app-status-bar-style" content="black">
<meta name="theme-color" content="#0a0c0f">
<style>
  :root{
    --bg:#0a0c0f; --panel:#12151a; --panel-2:#171b21; --border:#242a33;
    --text:#e5e8ec; --text-dim:#8891a0;
    --accent:#ff9142; --accent-2:#3ddc97; --accent-3:#b48cff; --danger:#ff5d5d;
    --mono:'JetBrains Mono','Consolas','SFMono-Regular',monospace;
    --sans:'Inter','Segoe UI',system-ui,sans-serif;
  }
  *{box-sizing:border-box;}
  html,body{ height:100%; margin:0; }
  body{ background:var(--bg); color:var(--text); font-family:var(--sans); overflow:hidden; }
  header{
    display:flex; align-items:center; justify-content:space-between;
    padding:14px 22px; border-bottom:1px solid var(--border);
    background:linear-gradient(180deg,#0d1014,#0a0c0f);
  }
  header h1{ font-size:16px; font-weight:600; margin:0; letter-spacing:.5px; text-transform:uppercase; }
  header h1 span{ color:var(--accent); }
  .ver-badge{ font-family:var(--mono); font-size:11px; color:var(--text-dim); margin-left:8px; }
  .header-actions{ display:flex; gap:8px; align-items:center; }
  .btn{ background:var(--accent); color:#12100c; border:none; border-radius:6px; padding:8px 14px;
        font-weight:600; font-size:12.5px; cursor:pointer; }
  .btn:hover{ filter:brightness(1.1); }
  .btn-ghost{ background:transparent; color:var(--text-dim); border:1px solid var(--border);
              border-radius:6px; padding:8px 12px; font-size:12.5px; cursor:pointer; }
  .btn-ghost:hover{ color:var(--text); border-color:#3a4250; }
  .btn-mini{ background:#1b2027; color:var(--text); border:1px solid var(--border); border-radius:5px;
             padding:4px 9px; font-size:11px; cursor:pointer; font-family:var(--mono); }
  .btn-mini:hover{ border-color:var(--accent-2); }

  .layout{ display:flex; height:calc(100% - 53px); }
  .palette{ width:190px; border-right:1px solid var(--border); background:var(--panel);
            padding:14px 12px; overflow-y:auto; flex-shrink:0; }
  .palette h3{ font-size:11px; color:var(--text-dim); text-transform:uppercase; letter-spacing:.5px;
               margin:14px 0 8px; }
  .palette h3:first-child{ margin-top:0; }
  .pal-item{ display:flex; align-items:center; gap:8px; padding:9px 10px; margin-bottom:6px;
             background:var(--panel-2); border:1px solid var(--border); border-radius:7px;
             font-size:12.5px; cursor:pointer; user-select:none; }
  .pal-item:hover{ border-color:var(--accent); }
  .pal-dot{ width:9px; height:9px; border-radius:50%; flex-shrink:0; }
  .dot-in{ background:var(--accent-2); } .dot-out{ background:var(--accent); }
  .dot-delay{ background:var(--text-dim); } .dot-cond{ background:var(--accent-3); }
  .dot-marker{ background:#4cc9f0; } .dot-gate{ background:#f4d35e; } .dot-weather{ background:#7fd1ff; } .dot-math{ background:#ff8fd1; }

  .center{ flex:1; min-width:0; display:flex; flex-direction:column; }
  .tabs{ display:flex; align-items:flex-end; gap:2px; padding:6px 10px 0; background:var(--panel);
         border-bottom:1px solid var(--border); overflow-x:auto; flex-shrink:0; }
  .tab{ display:flex; align-items:center; gap:7px; padding:6px 12px; font-size:12px; color:var(--text-dim);
        border:1px solid transparent; border-bottom:none; border-radius:7px 7px 0 0; cursor:pointer;
        white-space:nowrap; user-select:none; }
  .tab:hover{ color:var(--text); }
  .tab.active{ background:var(--bg); color:var(--text); border-color:var(--border); }
  .tab-x{ color:var(--text-dim); font-size:14px; line-height:1; } .tab-x:hover{ color:var(--danger); }
  .tab-add{ font-weight:700; font-size:14px; } .tab-spacer{ flex:1; }
  .tab-move{ color:var(--accent-2); }
  .tab.run{ color:var(--accent); animation:tabflash .9s; }
  @keyframes tabflash{ 0%,100%{ background:transparent; } 50%{ background:#ff914233; } }
  .canvas-wrap{ flex:1; min-height:0; position:relative; overflow:auto; background:var(--bg); }
  .canvas{ position:relative; width:6000px; height:4000px;
           background:radial-gradient(circle, #1c212a 1px, transparent 1px) 0 0/22px 22px; }
  .flow-node{ transition:box-shadow .15s; }
  .flow-node.running{ box-shadow:0 0 0 2px #ff9142, 0 0 18px #ff914299; }
  .flow-node.pulse, .flow-node.res-true{ box-shadow:0 0 0 2px #3ddc97, 0 0 16px #3ddc9799; }
  .flow-node.res-false{ box-shadow:0 0 0 2px #ff5d5d, 0 0 16px #ff5d5d99; }
  .flow-node.res-out{ box-shadow:0 0 0 2px #3ddc97aa; }
  .flow-node.res-stop{ box-shadow:0 0 0 2px #8891a0; }
  .marker-val{ color:#4cc9f0; font-size:12px; }
  svg.conn-layer{ position:absolute; inset:0; width:100%; height:100%; pointer-events:none; }
  svg.conn-layer path{ pointer-events:stroke; cursor:pointer; }

  .flow-node{ position:absolute; width:190px; background:var(--panel); border:1.5px solid var(--border);
              border-radius:9px; box-shadow:0 4px 14px rgba(0,0,0,.35); user-select:none; }
  .flow-node.selected{ border-color:var(--accent); box-shadow:0 0 0 2px #ff914255; }
  .flow-node.type-mqtt_in{ border-left:4px solid var(--accent-2); }
  .flow-node.type-mqtt_out{ border-left:4px solid var(--accent); }
  .flow-node.type-delay{ border-left:4px solid var(--text-dim); }
  .flow-node.type-condition{ border-left:4px solid var(--accent-3); }
  .flow-node.type-marker{ border-left:4px solid #4cc9f0; }
  .flow-node.type-and, .flow-node.type-or{ border-left:4px solid #f4d35e; }
  .flow-node.type-weather_in{ border-left:4px solid #7fd1ff; }
  .flow-node.type-math{ border-left:4px solid #ff8fd1; }
  .node-head{ display:flex; align-items:center; justify-content:space-between; padding:8px 10px;
              background:var(--panel-2); border-bottom:1px solid var(--border); border-radius:8px 8px 0 0;
              cursor:grab; font-size:12px; font-weight:600; }
  .node-head:active{ cursor:grabbing; }
  .node-head > span:first-child{ flex:1; min-width:0; overflow:hidden; text-overflow:ellipsis;
                                 white-space:nowrap; padding-right:28px; }
  .node-del{ flex:none; }
  .node-del{ color:var(--text-dim); cursor:pointer; font-size:14px; line-height:1; }
  .node-del:hover{ color:var(--danger); }
  .node-body{ padding:8px 10px 10px; font-family:var(--mono); font-size:10.5px; color:var(--text-dim);
              line-height:1.5; cursor:pointer; overflow:hidden; overflow-wrap:anywhere;
              word-break:break-word; box-sizing:border-box; max-width:100%; }
  .node-body b{ color:var(--text); font-weight:500; }
  .node-play{ position:absolute; top:6px; right:24px; font-size:11px; color:var(--text-dim); cursor:pointer; }
  .node-play:hover{ color:var(--accent-2); }

  .port{ position:absolute; width:11px; height:11px; border-radius:50%; background:#1b2027;
         border:2px solid var(--text-dim); cursor:crosshair; }
  .port:hover{ border-color:var(--accent); background:var(--accent); }
  .port-out{ right:-6px; top:50%; margin-top:-5.5px; }
  .port-in{ left:-6px; top:50%; margin-top:-5.5px; }
  .port-true{ right:-6px; top:34%; margin-top:-5.5px; border-color:var(--accent-2); }
  .port-false{ right:-6px; top:66%; margin-top:-5.5px; border-color:var(--danger); }
  .port-label{ position:absolute; font-family:var(--mono); font-size:9px; color:var(--text-dim); }
  .port-label.true{ right:14px; top:28%; color:var(--accent-2); }
  .port-label.false{ right:14px; top:60%; color:var(--danger); }

  .side{ width:270px; border-left:1px solid var(--border); background:var(--panel); padding:14px;
         overflow-y:auto; flex-shrink:0; }
  .side h3{ font-size:11px; color:var(--text-dim); text-transform:uppercase; margin:0 0 10px; }
  .log-item{ font-family:var(--mono); font-size:11px; color:var(--text-dim); padding:6px 0;
             border-bottom:1px dashed var(--border); }
  .log-item .t{ color:var(--accent-2); margin-right:6px; }

  .modal-backdrop{ display:none; position:fixed; inset:0; background:rgba(0,0,0,.6); align-items:center;
                    justify-content:center; z-index:60; padding:20px; }
  .modal-backdrop.show{ display:flex; }
  .modal{ background:var(--panel); border:1px solid var(--border); border-radius:10px; padding:22px;
          width:100%; max-width:420px; max-height:88vh; overflow-y:auto; }
  .modal h2{ margin:0 0 16px; font-size:15px; }
  .modal label{ display:block; font-size:11.5px; color:var(--text-dim); margin:12px 0 5px; }
  .modal input, .modal select, .modal textarea{
    width:100%; background:var(--panel-2); border:1px solid var(--border); border-radius:6px;
    color:var(--text); padding:8px 10px; font-size:13px; font-family:var(--sans);
  }
  .modal textarea{ font-family:var(--mono); min-height:60px; resize:vertical; }
  .modal .row{ display:flex; gap:10px; }
  .modal .row > div{ flex:1; }
  .modal .actions{ display:flex; justify-content:flex-end; gap:8px; margin-top:20px; }
  .modal .danger-zone{ margin-top:16px; }
  .checkbox-line{ display:flex; align-items:center; gap:8px; margin-top:12px; }
  .checkbox-line input{ width:auto; }
  .modal-error{ font-family:var(--mono); font-size:11.5px; color:var(--danger); background:#2a1414;
                border:1px solid #4a1f1f; border-radius:6px; padding:8px 10px; margin-top:12px; display:none; }

  table.broker-table{ width:100%; border-collapse:collapse; font-size:12px; margin-top:10px; }
  table.broker-table th, table.broker-table td{ text-align:left; padding:6px 4px; border-bottom:1px solid var(--border); }
  table.broker-table th{ color:var(--text-dim); font-weight:500; font-size:11px; }

  .canvas{ user-select:none; }
  .marquee{ position:absolute; border:1px dashed var(--accent); background:#ff914222;
            pointer-events:none; z-index:20; }
  .wd-row{ display:flex; gap:8px; flex-wrap:wrap; margin-top:4px; }
  .wd-row label{ display:flex; align-items:center; gap:4px; margin:0; font-size:12px; color:var(--text); }
  .wd-row input{ width:auto; }
  .hint{ font-size:11.5px; color:var(--text-dim); line-height:1.5; margin-top:8px; }
  .toast-container{ position:fixed; top:14px; right:14px; z-index:80; display:flex; flex-direction:column;
                     gap:8px; max-width:320px; }
  .toast{ background:var(--panel); border:1px solid var(--border); border-radius:8px; padding:10px 12px;
          font-size:12.5px; box-shadow:0 6px 18px rgba(0,0,0,.45); }
  .toast.ok{ border-color:#2bb98755; color:var(--accent-2); }
  .toast.err{ border-color:#c0392b55; color:var(--danger); }
</style>
</head>
<body>
<header>
  <h1>MQTT-<span>Ablaufplaner</span><span class="ver-badge" id="verBadge"></span></h1>
  <div class="header-actions">
    <button class="btn-ghost" onclick="openBrokerModal()">Broker</button>
    <button class="btn-ghost" onclick="openLocationModal()">Standort</button>
    <button class="btn-ghost" onclick="openWeatherModal()">Wetter</button>
    <button class="btn" onclick="saveConfig(true)">Speichern</button>
  </div>
</header>

<div class="layout">
  <div class="palette">
    <h3>Bloecke</h3>
    <div class="pal-item" onclick="addNode('mqtt_in')"><span class="pal-dot dot-in"></span>MQTT Empfangen</div>
    <div class="pal-item" onclick="addNode('mqtt_out')"><span class="pal-dot dot-out"></span>MQTT Senden</div>
    <div class="pal-item" onclick="addNode('delay')"><span class="pal-dot dot-delay"></span>Wartezeit</div>
    <div class="pal-item" onclick="addNode('condition')"><span class="pal-dot dot-cond"></span>Bedingung</div>
    <div class="pal-item" onclick="addNode('marker')"><span class="pal-dot dot-marker"></span>Merker</div>
    <div class="pal-item" onclick="addNode('and')"><span class="pal-dot dot-gate"></span>UND</div>
    <div class="pal-item" onclick="addNode('or')"><span class="pal-dot dot-gate"></span>ODER</div>
    <div class="pal-item" onclick="addNode('math')"><span class="pal-dot dot-math"></span>Rechnen</div>
    <div class="pal-item" onclick="addNode('weather_in')"><span class="pal-dot dot-weather"></span>Wetter (Auslöser)</div>
    <h3>Hinweise</h3>
    <div style="font-size:11.5px; color:var(--text-dim); line-height:1.6;">
      Block ziehen: am Kopf anfassen.<br>
      Mehrere Bloecke: auf leerer Flaeche einen Rahmen aufziehen und die markierten Bloecke gemeinsam am Kopf ziehen. Umschalt/Strg + Klick auf den Kopf fuegt hinzu bzw. entfernt, Strg+A waehlt alle, Esc hebt die Auswahl auf.<br>
      Verbinden: am rechten Punkt ziehen, auf linken Punkt eines anderen Blocks loslassen.<br>
      Bearbeiten: auf den Blockinhalt klicken.<br>
      Eingaenge: Jeder Block kann an den linken Punkt von Bedingung, UND, ODER und Rechnen angeschlossen werden (auch mehrere). Bei Bedingung und Rechnen stehen A, B, C ... an den Linien.<br>
      Bedingung: zwei oder mehr Eingaenge, Ausgaenge Ja/Nein. UND/ODER: beliebig viele Eingaenge, ein Ausgang. Rechnen: +, -, *, / usw. der Eingangswerte.<br>
      Merker: laesst sich ueberall anschliessen - als Eingang (sein Wert) und als Ziel (setzen, speichern ...). Bedingungen und Wartezeiten koennen ihn auch ueber den Dialog waehlen (gestrichelte Linie automatisch).<br>
      Wetter (Internet): als Auslöser-Block oder als Bedingung (Typ Wetter); Standort über den Knopf oben rechts einstellen.<br>
      Seiten: oben mit + eine neue Seite anlegen, Doppelklick auf den Reiter benennt um. Merker gelten auf allen Seiten.<br>
      Loeschen: Block/Linie anklicken, dann &times; bzw. Entf.
    </div>
  </div>

  <div class="center">
    <div class="tabs" id="pageTabs"></div>
    <div class="canvas-wrap" id="canvasWrap">
      <div class="canvas" id="canvas">
        <svg class="conn-layer" id="connLayer"></svg>
      </div>
    </div>
  </div>

  <div class="side">
    <h3>Ereignisprotokoll</h3>
    <div id="logList"></div>
  </div>
</div>

<div class="toast-container" id="toasts"></div>

<!-- Node-Editor-Modal -->
<div class="modal-backdrop" id="nodeModal">
  <div class="modal">
    <h2 id="nodeModalTitle">Block bearbeiten</h2>
    <label>Bezeichnung</label>
    <input id="n_label" placeholder="z. B. Taster Wohnzimmer">
    <div id="fields_mqtt_in">
      <label>Broker</label><select id="in_broker"></select>
      <label>Topic</label><input id="in_topic" placeholder="z. B. haus/taster/1">
      <label>Erwartete Payload (leer = jede Nachricht loest aus)</label>
      <input id="in_payload" placeholder="z. B. PRESSED">
    </div>
    <div id="fields_mqtt_out">
      <label>Broker</label><select id="out_broker"></select>
      <label>Topic</label><input id="out_topic" placeholder="z. B. haus/lampe/1/set">
      <label>Payload ({payload} = zuletzt empfangene Nachricht)</label>
      <textarea id="out_payload" placeholder="z. B. ON"></textarea>
      <div class="row">
        <div><label>QoS</label>
          <select id="out_qos"><option value="0">0</option><option value="1">1</option><option value="2">2</option></select>
        </div>
        <div class="checkbox-line" style="margin-top:28px;">
          <input type="checkbox" id="out_retain"><label style="margin:0;">Retain</label>
        </div>
      </div>
      <div class="actions" style="justify-content:flex-start; margin-top:14px;">
        <button class="btn-mini" onclick="fireTest()">&#9654; Jetzt senden (Test)</button>
      </div>
    </div>
    <div id="fields_delay">
      <label>Dauer aus</label>
      <select id="delay_source" onchange="onDelaySourceChange()">
        <option value="fixed">Festwert</option>
        <option value="marker">Merker</option>
      </select>
      <div id="delay_fixed_wrap">
        <label id="delay_sec_lbl">Wartezeit (Sekunden)</label>
        <input id="delay_sec" type="number" min="0" step="0.5">
      </div>
      <div id="delay_marker_wrap">
        <label>Merker (sein Wert ist die Dauer)</label>
        <select id="delay_marker"></select>
        <label>Einheit des Merker-Werts</label>
        <select id="delay_unit">
          <option value="ms">Millisekunden</option>
          <option value="s">Sekunden</option>
          <option value="min">Minuten</option>
          <option value="h">Stunden</option>
        </select>
        <div class="hint">Ist der Merker-Wert keine gültige Zahl, wird stattdessen der Ersatzwert verwendet.</div>
      </div>
    </div>
    <div id="fields_condition">
      <label>Bedingung prüfen auf</label>
      <select id="cond_type" onchange="onCondTypeChange()">
        <option value="inputs">Eingänge vergleichen (einfach)</option>
        <option value="payload">Nachrichteninhalt (Payload)</option>
        <option value="time">Uhrzeit</option>
        <option value="sun">Sonne aufgegangen / untergegangen</option>
        <option value="weekday">Wochentag</option>
        <option value="date">Datum</option>
        <option value="marker">Merker</option>
        <option value="weather">Wetter (Internet)</option>
      </select>

      <div id="cond_inputs">
        <div class="hint" id="ci_info" style="margin-top:0;"></div>
        <label>Vergleich</label>
        <select id="ci_op" onchange="onCondTypeChange()">
          <option value="eq">ist gleich (=)</option>
          <option value="neq">ist ungleich (≠)</option>
          <option value="contains">enthält</option>
          <option value="gt">ist größer als (&gt;)</option>
          <option value="gte">ist größer oder gleich (≥)</option>
          <option value="lt">ist kleiner als (&lt;)</option>
          <option value="lte">ist kleiner oder gleich (≤)</option>
          <option value="true">ist wahr (1 / true / on / Zahl ≠ 0)</option>
          <option value="false">ist falsch (0 / off / leer)</option>
        </select>
        <div id="ci_value_wrap">
          <label>Vergleichswert (wird genutzt, wenn nur ein Eingang angeschlossen ist)</label>
          <input id="ci_value" placeholder="z. B. 25">
        </div>
        <div class="hint">Zwei Eingänge: A wird mit B verglichen (z. B. A &gt; B). Bei drei oder mehr Eingängen muss der Vergleich für jedes aufeinanderfolgende Paar gelten (A &lt; B &lt; C). Die Eingänge sind die Werte der angeschlossenen Blöcke: MQTT-Empfang (letzte Nachricht), Merker, Rechnen, Wetter ...</div>
        <button class="btn-mini" type="button" onclick="swapInputs(editingNodeId); document.getElementById('ci_info').innerHTML = inputsInfoHtml(editingNodeId)">Eingänge A/B tauschen</button>
      </div>

      <div id="cond_payload">
        <label>Vergleichsoperator</label>
        <select id="cond_op">
          <option value="eq">ist gleich</option>
          <option value="neq">ist ungleich</option>
          <option value="contains">enthaelt</option>
          <option value="gt">ist groesser als (Zahl)</option>
          <option value="gte">ist groesser oder gleich (Zahl)</option>
          <option value="lt">ist kleiner als (Zahl)</option>
          <option value="lte">ist kleiner oder gleich (Zahl)</option>
        </select>
        <label>Vergleichswert</label>
        <input id="cond_value" placeholder="z. B. 25">
      </div>

      <div id="cond_time">
        <label>Modus</label>
        <select id="time_mode" onchange="onCondTypeChange()">
          <option value="between">zwischen (von - bis)</option>
          <option value="after">ab Uhrzeit</option>
          <option value="before">vor Uhrzeit</option>
        </select>
        <div class="row">
          <div><label id="time_from_lbl">Von</label><input id="time_from" type="time"></div>
          <div id="time_to_wrap"><label>Bis</label><input id="time_to" type="time"></div>
        </div>
        <div class="hint">Zeitfenster über Mitternacht sind möglich (z. B. 22:00 bis 06:00).</div>
      </div>

      <div id="cond_sun">
        <label>Zustand</label>
        <select id="sun_state">
          <option value="up">Sonne ist aufgegangen (Tag)</option>
          <option value="down">Sonne ist untergegangen (Nacht)</option>
        </select>
        <label>Zeitversatz in Minuten (+ später, - früher)</label>
        <input id="sun_offset" type="number" step="1" value="0">
        <div class="hint">Berechnet lokal anhand des Standorts (Knopf „Standort“ oben rechts) und der Zeitzone des Rechners.</div>
      </div>

      <div id="cond_weekday">
        <label>Wochentage, an denen die Bedingung „Ja“ ist</label>
        <div class="wd-row">
          <label><input type="checkbox" value="0">Mo</label>
          <label><input type="checkbox" value="1">Di</label>
          <label><input type="checkbox" value="2">Mi</label>
          <label><input type="checkbox" value="3">Do</label>
          <label><input type="checkbox" value="4">Fr</label>
          <label><input type="checkbox" value="5">Sa</label>
          <label><input type="checkbox" value="6">So</label>
        </div>
      </div>

      <div id="cond_marker">
        <label>Merker</label>
        <select id="cond_marker_sel"></select>
        <label>Bedingung</label>
        <select id="cond_m_op" onchange="onCondTypeChange()">
          <option value="eq">ist gleich</option>
          <option value="neq">ist ungleich</option>
          <option value="gt">ist groesser als (Zahl)</option>
          <option value="gte">ist groesser oder gleich (Zahl)</option>
          <option value="lt">ist kleiner als (Zahl)</option>
          <option value="lte">ist kleiner oder gleich (Zahl)</option>
          <option value="contains">enthaelt</option>
          <option value="true">ist wahr (1 / true / an / ja)</option>
          <option value="false">ist falsch</option>
        </select>
        <div id="cond_m_value_wrap">
          <label>Vergleichswert</label>
          <input id="cond_m_value" placeholder="z. B. 3">
        </div>
      </div>

      <div id="cond_weather"></div>

      <div id="cond_date">
        <label>Modus</label>
        <select id="date_mode" onchange="onCondTypeChange()">
          <option value="equal">an einem bestimmten Datum</option>
          <option value="between">in einem Zeitraum (von - bis)</option>
        </select>
        <div class="row">
          <div><label id="date_from_lbl">Datum</label><input id="date_from" type="date"></div>
          <div id="date_to_wrap"><label>Bis</label><input id="date_to" type="date"></div>
        </div>
        <div class="checkbox-line"><input type="checkbox" id="date_yearly"><label style="margin:0;">jährlich wiederkehrend (Jahr ignorieren)</label></div>
      </div>
    </div>
    <div id="fields_weather_in">
      <div class="hint" style="margin-top:0;">Löst den Ablauf aus, sobald das Wetter laut Internet die Angabe erfüllt. Der Wert (z. B. 26.4 oder „Regen“) steht im Ablauf als {payload} zur Verfügung.</div>
      <div id="wt_spec"></div>
      <label>Auslösen</label>
      <select id="wt_mode">
        <option value="rise">einmal, sobald die Angabe zutrifft</option>
        <option value="any">bei jedem Wechsel (zutreffend / nicht zutreffend)</option>
        <option value="while">bei jedem Abruf, solange sie zutrifft</option>
      </select>
      <div class="checkbox-line"><input type="checkbox" id="wt_start"><label style="margin:0;">auch auslösen, wenn sie beim ersten Abruf schon zutrifft</label></div>
    </div>
    <div id="fields_and"><div class="hint" style="margin-top:0;">UND: Beliebig viele Blöcke (Bedingung, Merker, MQTT-Empfang, Wetter, Rechnen, UND/ODER ...) direkt an den linken Punkt anschließen. Der Ausgang löst aus, wenn <b>alle</b> Eingänge Ja ergeben. Als „Ja“ gilt: Bedingung erfüllt, Merker bzw. Nachricht wahr (1 / true / on / Zahl ≠ 0), Wetter trifft zu. Geprüft wird, sobald über eine der Linien ein Ablauf ankommt.</div></div>
    <div id="fields_or"><div class="hint" style="margin-top:0;">ODER: Beliebig viele Blöcke (Bedingung, Merker, MQTT-Empfang, Wetter, Rechnen, UND/ODER ...) direkt an den linken Punkt anschließen. Der Ausgang löst aus, wenn <b>mindestens ein</b> Eingang Ja ergibt. Als „Ja“ gilt: Bedingung erfüllt, Merker bzw. Nachricht wahr (1 / true / on / Zahl ≠ 0), Wetter trifft zu. Geprüft wird, sobald über eine der Linien ein Ablauf ankommt.</div></div>
    <div id="fields_gate_opts">
      <label>Ausgang</label>
      <select id="gate_output">
        <option value="true">löst nur bei „Ja“ aus (Standard)</option>
        <option value="always">löst immer aus (Nachricht 1 = Ja, 0 = Nein)</option>
      </select>
    </div>
    <div id="fields_math">
      <div class="hint" id="math_info" style="margin-top:0;"></div>
      <label>Rechenart</label>
      <select id="math_op" onchange="onMathChange()">
        <option value="add">Addieren (A + B + ...)</option>
        <option value="sub">Subtrahieren (A − B − ...)</option>
        <option value="mul">Multiplizieren (A × B × ...)</option>
        <option value="div">Dividieren (A ÷ B ÷ ...)</option>
        <option value="mod">Rest der Division (A mod B)</option>
        <option value="pow">Potenz (A hoch B)</option>
        <option value="min">Minimum</option>
        <option value="max">Maximum</option>
        <option value="avg">Mittelwert</option>
      </select>
      <label>Konstante (wird genutzt, wenn nur ein Eingang angeschlossen ist)</label>
      <input id="math_const" placeholder="z. B. 10">
      <label>Nachkommastellen (leer = automatisch)</label>
      <input id="math_round" type="number" min="0" max="6" step="1" placeholder="automatisch">
      <div class="hint">Das Ergebnis läuft als Nachricht weiter (z. B. in „MQTT Senden“ als <code>{payload}</code>) und steht anderen Blöcken (Merker, Bedingung, weiteres Rechnen) als Wert zur Verfügung. Zwei oder mehr Eingänge: Werte von MQTT-Empfang, Merkern, Wetter oder anderem Rechnen.</div>
      <button class="btn-mini" type="button" onclick="swapInputs(editingNodeId); document.getElementById('math_info').innerHTML = inputsInfoHtml(editingNodeId)">Eingänge A/B tauschen</button>
    </div>
    <div id="fields_marker">
      <div class="hint" style="margin-top:0;">Ein Merker speichert einen Wert. Läuft ein Ablauf in diesen Block, wird die Aktion ausgeführt. Bedingungen und Wartezeiten können den Wert verwenden. Die Bezeichnung oben ist der Name des Merkers.</div>
      <label>Aktueller Wert (live)</label>
      <div class="row">
        <div><input id="m_current" oninput="mCurrentDirty = true" placeholder="-"></div>
        <div style="flex:0 0 auto;"><button class="btn-mini" style="margin-top:2px;" onclick="setMarkerNow()">Jetzt setzen</button></div>
      </div>
      <label>Startwert (leer = noch kein Wert)</label>
      <input id="m_initial" placeholder="z. B. 0">
      <label>Aktion, wenn der Ablauf den Block erreicht</label>
      <select id="m_action" onchange="onMarkerActionChange(true)">
        <option value="set">Wert setzen</option>
        <option value="store">Empfangenen Wert speichern (Nachricht / JSON-Feld)</option>
        <option value="toggle">Umschalten (0 / 1)</option>
        <option value="inc">Erhöhen (zählen)</option>
        <option value="dec">Verringern</option>
        <option value="reset">Auf Startwert zurücksetzen</option>
      </select>
      <div id="m_value_wrap">
        <label id="m_value_lbl">Wert</label>
        <input id="m_value" placeholder="z. B. 1">
      </div>
      <div class="checkbox-line"><input type="checkbox" id="m_retain"><label style="margin:0;">Wert nach einem Neustart behalten</label></div>
    </div>
    <div class="modal-error" id="nodeError"></div>
    <div class="actions">
      <button class="btn-ghost" onclick="closeNodeModal()">Abbrechen</button>
      <button class="btn" onclick="submitNode()">Speichern</button>
    </div>
  </div>
</div>

<!-- Broker-Modal -->
<div class="modal-backdrop" id="brokerModal">
  <div class="modal" style="max-width:520px;">
    <h2>MQTT-Broker</h2>
    <table class="broker-table" id="brokerTable"><thead>
      <tr><th>Name</th><th>Host</th><th>Port</th><th></th></tr>
    </thead><tbody></tbody></table>
    <label style="margin-top:18px;">Name</label><input id="b_name" placeholder="z. B. Haus-Broker">
    <div class="row">
      <div><label>Host/IP</label><input id="b_host" placeholder="192.168.1.10"></div>
      <div><label>Port</label><input id="b_port" type="number" value="1883"></div>
    </div>
    <div class="row">
      <div><label>Benutzername</label><input id="b_user"></div>
      <div><label>Passwort</label><input id="b_pass" type="password"></div>
    </div>
    <div class="checkbox-line"><input type="checkbox" id="b_tls"><label style="margin:0;">TLS/SSL</label></div>
    <div class="modal-error" id="brokerError"></div>
    <div class="actions">
      <button class="btn-ghost" onclick="closeBrokerModal()">Schliessen</button>
      <button class="btn" onclick="submitBroker()">Broker hinzufuegen</button>
    </div>
  </div>
</div>

<!-- Wetter -->
<div class="modal-backdrop" id="weatherModal">
  <div class="modal" style="max-width:460px;">
    <h2>Aktuelles Wetter (Internet)</h2>
    <div id="weatherBody"></div>
    <div class="modal-error" id="weatherError"></div>
    <div class="hint">Quelle: Open-Meteo (kostenlos, ohne Anmeldung) für den eingestellten Standort. Die Daten werden höchstens im eingestellten Intervall neu abgerufen.</div>
    <div class="actions">
      <button class="btn-ghost" onclick="closeWeatherModal()">Schließen</button>
      <button class="btn" onclick="refreshWeather(true)">Jetzt abrufen</button>
    </div>
  </div>
</div>

<!-- Auswahl verschieben -->
<div class="modal-backdrop" id="moveModal">
  <div class="modal">
    <h2>Markierte Elemente verschieben nach</h2>
    <div id="moveList"></div>
    <div class="hint">Linien zu Elementen, die auf der alten Seite bleiben, werden entfernt. Merker gelten seitenübergreifend.</div>
    <div class="actions"><button class="btn-ghost" onclick="closeMoveModal()">Abbrechen</button></div>
  </div>
</div>

<!-- Standort-Modal -->
<div class="modal-backdrop" id="locationModal">
  <div class="modal">
    <h2>Standort &amp; Wetter</h2>
    <label>Stadt oder Ort</label>
    <div style="display:flex;gap:8px;">
      <input id="loc_city" type="text" placeholder="z. B. Hamburg" style="flex:1"
             onkeydown="if(event.key==='Enter'){event.preventDefault();searchCity();}">
      <button class="btn-ghost" type="button" onclick="searchCity()">Suchen</button>
    </div>
    <select id="loc_results" size="1" style="display:none;margin-top:8px;width:100%" onchange="pickCity()"></select>
    <div class="hint" id="loc_hint">Ort eingeben und &quot;Suchen&quot; klicken (benötigt Internet) - die Koordinaten werden automatisch eingetragen. Alternativ unten von Hand eingeben.</div>
    <div class="row">
      <div><label>Breitengrad</label><input id="loc_lat" type="number" step="0.0001" min="-90" max="90" oninput="coordsEdited()"></div>
      <div><label>Längengrad</label><input id="loc_lon" type="number" step="0.0001" min="-180" max="180" oninput="coordsEdited()"></div>
    </div>
    <div class="hint">Beispiel Berlin: 52.5200 / 13.4050. Die Zeiten werden lokal berechnet (keine Internetverbindung nötig) und nutzen die Zeitzone des Rechners bzw. Routers.</div>
    <label>Wetterabruf alle (Minuten)</label>
    <input id="loc_interval" type="number" min="5" max="120" step="1">
    <div class="hint">Gilt für Wetter-Auslöser und -Bedingungen (5 bis 120 Minuten). Zu häufige Abrufe belasten den kostenlosen Dienst.</div>
    <div class="modal-error" id="locError"></div>
    <div class="actions">
      <button class="btn-ghost" onclick="closeLocationModal()">Abbrechen</button>
      <button class="btn" onclick="submitLocation()">Speichern</button>
    </div>
  </div>
</div>

<script>
let STATE = { brokers: [], nodes: [], connections: [], location: { lat: 51.1657, lon: 10.4515 },
              pages: [{ id: 'page_1', name: 'Seite 1' }], weather: { interval_min: 10 } };
let selectedIds = new Set(), selectedConnId = null, editingNodeId = null;
let dragGroup = null, marquee = null;
let MARKER_VALUES = {};
let currentPage = 'page_1';
const pageScroll = {};
let dragNode = null, dragOffset = {x:0,y:0};
let drawingConn = null; // {fromId, fromPort, x1, y1}
let saveTimer = null;

function toast(msg, ok=true){
  const c = document.getElementById('toasts');
  const el = document.createElement('div');
  el.className = 'toast ' + (ok ? 'ok' : 'err');
  el.textContent = msg;
  c.appendChild(el);
  setTimeout(()=> el.remove(), 3200);
}
function escapeHtml(s){
  return String(s ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
}

const NODE_META = {
  mqtt_in:    { title: 'MQTT Empfangen', hasIn:false, outs:['out'] },
  mqtt_out:   { title: 'MQTT Senden',    hasIn:true,  outs:['out'] },
  delay:      { title: 'Wartezeit',      hasIn:true,  outs:['out'] },
  condition:  { title: 'Bedingung',      hasIn:true,  outs:['true','false'] },
  marker:     { title: 'Merker',         hasIn:true,  outs:['out'] },
  weather_in: { title: 'Wetter-Auslöser', hasIn:false, outs:['out'] },
  and:        { title: 'UND',            hasIn:true,  outs:['out'] },
  or:         { title: 'ODER',           hasIn:true,  outs:['out'] },
  math:       { title: 'Rechnen',        hasIn:true,  outs:['out'] },
};

async function loadVersion(){
  try{
    const res = await fetch('/api/version');
    const data = await res.json();
    document.getElementById('verBadge').textContent = 'v' + data.version;
  } catch(e){}
}

async function loadConfig(){
  const res = await fetch('/api/config');
  const data = await res.json();
  STATE.brokers = data.brokers; STATE.nodes = data.nodes; STATE.connections = data.connections;
  if (data.pages && data.pages.length) STATE.pages = data.pages;
  if (data.weather) STATE.weather = data.weather;
  let savedPage = null;
  try { savedPage = localStorage.getItem('ablaufPage'); } catch(e) {}
  currentPage = STATE.pages.some(p => p.id === savedPage) ? savedPage : STATE.pages[0].id;
  if (data.location) STATE.location = data.location;
  MARKER_VALUES = data._markers || {};
  renderAll();
  renderPageTabs();
  renderLog(data._events || []);
}

function scheduleSave(){
  clearTimeout(saveTimer);
  saveTimer = setTimeout(() => saveConfig(false), 700);
}

async function saveConfig(showToast){
  const res = await fetch('/api/config', {
    method:'POST', headers:{'Content-Type':'application/json'},
    body: JSON.stringify({ server: {host:'0.0.0.0', port:8020}, brokers: STATE.brokers,
                           nodes: STATE.nodes, connections: STATE.connections,
                           location: STATE.location, pages: STATE.pages, weather: STATE.weather })
  });
  if (showToast){
    if (res.ok) toast('Gespeichert.'); else toast('Fehler beim Speichern.', false);
  }
}

// ---------------- Bloecke ----------------
function addNode(type){
  const count = STATE.nodes.filter(n => n.page === currentPage).length;
  const node = {
    id: 'node_' + Math.random().toString(16).slice(2,10),
    page: currentPage,
    type, x: 60 + (count % 6) * 40, y: 60 + Math.floor(count/6) * 120,
    label:'', broker_id:'', topic:'', payload:'', qos:0, retain:false,
    delay_sec:1.0, operator:'eq', compare_value:'',
    cond_type:'inputs', time_mode:'between', time_from:'08:00', time_to:'18:00',
    sun_state:'up', sun_offset_min:0, weekdays:[0,1,2,3,4],
    date_mode:'equal', date_from:'', date_to:'', date_yearly:false,
    marker_initial:'0', marker_action:'set', marker_value:'1', marker_retain:false,
    marker_id:'', marker_op:'eq', marker_cmp:'',
    delay_source:'fixed', delay_marker_id:'', delay_marker_unit:'s',
    weather_metric:'temperature', weather_op:'gt', weather_value:'25', weather_state:'rain',
    weather_mode:'rise', weather_fire_start:false,
    math_op:'add', math_const:'0', math_round:'', gate_output:'true'
  };
  if (type === 'marker') node.label = nextMarkerName();
  STATE.nodes.push(node);
  renderAll(); scheduleSave();
}

function nodeById(id){ return STATE.nodes.find(n => n.id === id); }

function renderAll(){
  updateCanvasSize();
  renderNodes();
  renderConnections();
}

function nodeSummary(n){
  const b = STATE.brokers.find(x => x.id === n.broker_id);
  if (n.type === 'mqtt_in') return `Broker: <b>${escapeHtml(b?b.name:'-')}</b><br>Topic: <b>${escapeHtml(n.topic||'-')}</b>`;
  if (n.type === 'mqtt_out') return `Broker: <b>${escapeHtml(b?b.name:'-')}</b><br>Topic: <b>${escapeHtml(n.topic||'-')}</b><br>Payload: <b>${escapeHtml(n.payload||'-')}</b>`;
  if (n.type === 'delay') return delaySummary(n);
  if (n.type === 'condition') return condSummary(n);
  if (n.type === 'marker') return markerSummary(n);
  if (n.type === 'and' || n.type === 'or') return gateSummary(n);
  if (n.type === 'math') return mathSummary(n);
  if (n.type === 'weather_in') return weatherTriggerSummary(n);
  return '';
}
function opLabel(op){
  return {eq:'=', neq:'&ne;', contains:'enthaelt', gt:'&gt;', lt:'&lt;'}[op] || op;
}

function renderNodes(){
  const canvas = document.getElementById('canvas');
  canvas.querySelectorAll('.flow-node').forEach(el => el.remove());
  STATE.nodes.filter(n => n.page === currentPage).forEach(n => {
    const meta = NODE_META[n.type];
    const div = document.createElement('div');
    div.className = 'flow-node type-' + n.type + (selectedIds.has(n.id) ? ' selected' : '');
    div.style.left = n.x + 'px'; div.style.top = n.y + 'px';
    div.dataset.id = n.id;

    const playBtn = (n.type === 'mqtt_in' || n.type === 'weather_in') ? `<span class="node-play" onclick="simulateNode('${n.id}', event)">&#9654;</span>`
                  : n.type === 'marker' ? `<span class="node-play" title="Wert von Hand setzen" onclick="editMarkerValue('${n.id}', event)">&#9998;</span>` : '';
    div.innerHTML = `
      <div class="node-head" onmousedown="startDrag(event,'${n.id}')">
        <span>${escapeHtml(n.label || meta.title)}</span>
        <span class="node-del" onclick="deleteNode('${n.id}', event)">&times;</span>
      </div>
      ${playBtn}
      <div class="node-body" onclick="openNodeModal('${n.id}')">${nodeSummary(n)}</div>
    `;
    if (meta.hasIn){
      const p = document.createElement('div');
      p.className='port port-in'; p.dataset.node=n.id; p.dataset.port='in';
      p.onmouseup = (e)=>finishConn(n.id, e, 'in');
      div.appendChild(p);
    }
    if (meta.outs.length === 1){
      const p = document.createElement('div');
      p.className='port port-out'; p.dataset.node=n.id; p.dataset.port='out';
      p.onmousedown = (e)=>startConn(n.id, 'out', e);
      div.appendChild(p);
    } else {
      meta.outs.forEach(portName => {
        const p = document.createElement('div');
        p.className = 'port port-' + portName; p.dataset.node=n.id; p.dataset.port=portName;
        p.onmousedown = (e)=>startConn(n.id, portName, e);
        div.appendChild(p);
        const lbl = document.createElement('div');
        lbl.className = 'port-label ' + portName;
        lbl.textContent = portName === 'true' ? 'Ja' : 'Nein';
        div.appendChild(lbl);
      });
    }
    canvas.appendChild(div);
  });
}

function nodePortPos(nodeId, port){
  const el = document.querySelector(`.flow-node[data-id="${nodeId}"]`);
  if (!el) return {x:0,y:0};
  const w = el.offsetWidth, h = el.offsetHeight;
  const x = el.offsetLeft, y = el.offsetTop;
  if (port === 'in') return {x: x, y: y + h/2};
  if (port === 'true') return {x: x + w, y: y + h*0.34};
  if (port === 'false') return {x: x + w, y: y + h*0.66};
  return {x: x + w, y: y + h/2}; // out
}

function pathBetween(p1, p2){
  const dx = Math.max(40, Math.abs(p2.x - p1.x) / 2);
  return `M ${p1.x} ${p1.y} C ${p1.x+dx} ${p1.y}, ${p2.x-dx} ${p2.y}, ${p2.x} ${p2.y}`;
}

function pathVertical(p1, p2, dir){
  const dy = Math.max(30, Math.abs(p2.y - p1.y) / 2) * (dir || 1);
  return `M ${p1.x} ${p1.y} C ${p1.x} ${p1.y + dy}, ${p2.x} ${p2.y - dy}, ${p2.x} ${p2.y}`;
}
function svgEl(tag, attrs){
  const el = document.createElementNS('http://www.w3.org/2000/svg', tag);
  for (const k in attrs) el.setAttribute(k, attrs[k]);
  return el;
}
function nodeBox(id){
  const el = document.querySelector(`.flow-node[data-id="${id}"]`);
  return el ? { x: el.offsetLeft, y: el.offsetTop, w: el.offsetWidth, h: el.offsetHeight } : null;
}
// Bedingungen und Wartezeiten, die den Wert eines Merkers auswerten
function markerReferences(){
  const refs = [];
  STATE.nodes.forEach(n => {
    if (n.type === 'condition' && n.cond_type === 'marker' && n.marker_id) refs.push({ marker: n.marker_id, target: n.id });
    if (n.type === 'delay' && n.delay_source === 'marker' && n.delay_marker_id) refs.push({ marker: n.delay_marker_id, target: n.id });
  });
  return refs.filter(r => { const m = nodeById(r.marker); return m && m.type === 'marker'; });
}
// Eingaenge eines Blocks = alle Linien, die in ihn fuehren (Reihenfolge = A, B, C ...)
function inputConns(id){
  return STATE.connections.filter(c => c.to === id && !c.trigger_only && nodeById(c.from));
}
function srcLabel(id){
  const m = nodeById(id);
  return m ? (m.label || NODE_META[m.type].title) : '?';
}
const LETTERS = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ';
function inputLetter(c){
  const t = nodeById(c.to);
  if (!t || !(t.type === 'math' || (t.type === 'condition' && t.cond_type === 'inputs'))) return '';
  const ins = inputConns(t.id);
  if (ins.length < 2) return '';
  const i = ins.findIndex(x => x.id === c.id);
  return i >= 0 ? LETTERS[i % 26] : '';
}
function inputsInfoHtml(id){
  const ins = inputConns(id);
  if (!ins.length) return 'Noch kein Eingang angeschlossen: einen Block mit dem Ausgang (rechter Punkt) auf den linken Punkt dieses Blocks ziehen.';
  return 'Eingänge: ' + ins.map((c, i) => `<b>${LETTERS[i % 26]}</b> = ${escapeHtml(srcLabel(c.from))}`).join(' &nbsp; ');
}
function swapInputs(id){
  const ins = inputConns(id);
  if (ins.length < 2){ toast('Zum Tauschen werden mindestens zwei Eingänge gebraucht.', false); return; }
  const i = STATE.connections.indexOf(ins[0]), j = STATE.connections.indexOf(ins[1]);
  [STATE.connections[i], STATE.connections[j]] = [STATE.connections[j], STATE.connections[i]];
  renderAll(); scheduleSave();
}
function gateSummary(n){
  const cnt = inputConns(n.id).length;
  const rule = n.type === 'and' ? 'Ja, wenn <b>alle</b> Eingänge Ja sind' : 'Ja, wenn <b>mindestens ein</b> Eingang Ja ist';
  const out = n.gate_output === 'always' ? 'Ausgang: <b>immer</b> (1 / 0)' : 'Ausgang: <b>nur bei Ja</b>';
  return `${rule}<br>Eingänge: <b>${cnt}</b><br>${out}`;
}
const MATH_SYM = { add:'+', sub:'−', mul:'×', div:'÷', mod:'mod', pow:'^' };
function mathSummary(n){
  const names = inputConns(n.id).map(c => escapeHtml(srcLabel(c.from)));
  const op = n.math_op || 'add';
  const c = escapeHtml(n.math_const || '0');
  if (!names.length) return 'Keine Eingänge angeschlossen';
  if (names.length === 1) names.push(c);
  if (['min','max','avg'].includes(op))
    return `${{min:'Minimum', max:'Maximum', avg:'Mittelwert'}[op]}(<b>${names.join('; ')}</b>)`;
  return `<b>${names.join(` ${MATH_SYM[op] || op} `)}</b>`;
}

function renderConnections(){
  const svg = document.getElementById('connLayer');
  svg.innerHTML = '';
  const defs = svgEl('defs', {});
  const arrow = svgEl('marker', { id:'arrowData', viewBox:'0 0 10 10', refX:'9', refY:'5',
                                  markerWidth:'7', markerHeight:'7', orient:'auto' });
  arrow.appendChild(svgEl('path', { d:'M 0 1 L 10 5 L 0 9 z', fill:'#4cc9f0' }));
  defs.appendChild(arrow); svg.appendChild(defs);

  // 1) Merker-Bezuege: entstehen automatisch, sobald eine Bedingung/Wartezeit einen Merker auswertet
  markerReferences().forEach(r => {
    const a = nodeBox(r.marker), b = nodeBox(r.target);
    if (!a || !b) return;
    const down = (b.y + b.h / 2) >= (a.y + a.h / 2);
    const p1 = { x: a.x + a.w * 0.5, y: down ? a.y + a.h : a.y };
    const p2 = { x: b.x + b.w * 0.25, y: down ? b.y : b.y + b.h };
    const path = svgEl('path', { d: pathVertical(p1, p2, down ? 1 : -1), fill:'none', stroke:'#4cc9f0aa',
      'stroke-width':'1.6', 'stroke-dasharray':'6,4', 'marker-end':'url(#arrowData)',
      'data-ref': r.marker + '>' + r.target, 'data-key': 'r:' + r.marker + '|' + r.target });
    path.style.pointerEvents = 'none';
    svg.appendChild(path);
  });

  // 2) Linien: jede Linie traegt Ablauf und Wert (Eingang A, B, C ... bei Bedingung/Rechnen beschriftet)
  STATE.connections.forEach(c => {
    if (!nodeBox(c.from) || !nodeBox(c.to)) return;   // Element liegt auf einer anderen Seite
    const p1 = nodePortPos(c.from, c.from_port || 'out');
    const p2 = nodePortPos(c.to, 'in');
    const sel = c.id === selectedConnId;
    const path = svgEl('path', { d: pathBetween(p1, p2), fill:'none',
      stroke: sel ? '#ff9142' : '#3ddc9799', 'stroke-width': sel ? '2.5' : '2', 'data-key': 'c:' + c.id });
    if (c.trigger_only) path.setAttribute('stroke-dasharray', '2,5');   // alte Linie: nur Ausloeser
    path.style.pointerEvents = 'stroke';
    path.onclick = () => { selectedConnId = c.id; selectedIds.clear(); renderAll(); };
    svg.appendChild(path);
    const letter = inputLetter(c);
    if (letter){
      const cnt = inputConns(c.to).length, idx = LETTERS.indexOf(letter);
      const t = svgEl('text', { x: p2.x - 18, y: p2.y + 4 + (idx - (cnt - 1) / 2) * 13, fill:'#ffd166', 'font-size':'11',
                                'font-family':'monospace', 'font-weight':'700' });
      t.textContent = letter; t.style.pointerEvents = 'none';
      svg.appendChild(t);
    }
  });
}

function renderLog(events){
  const el = document.getElementById('logList');
  el.innerHTML = events.map(e => `<div class="log-item"><span class="t">${escapeHtml(e.time)}</span>${escapeHtml(e.text)}</div>`).join('')
                 || '<div style="color:var(--text-dim); font-size:12px;">Noch keine Ereignisse.</div>';
}
async function pollLog(){
  try{
    const res = await fetch('/api/events');
    const data = await res.json();
    renderLog(data.events || []);
    if (data.markers){ MARKER_VALUES = data.markers; updateMarkerValues(); }
    if (data.weather){ WEATHER = data.weather; updateWeatherLive(); }
  } catch(e){}
}

// ---------------- Verschieben & Mehrfachauswahl ----------------
function setSelection(ids){
  selectedIds = new Set(ids);
  document.querySelectorAll('.flow-node').forEach(el => {
    el.classList.toggle('selected', selectedIds.has(el.dataset.id));
  });
}

function startDrag(e, id){
  if (e.target.closest('.node-del')) return; // Klick auf das x: kein Drag
  e.preventDefault();
  selectedConnId = null;
  if (e.shiftKey || e.ctrlKey || e.metaKey){      // Auswahl umschalten, kein Drag
    const ids = new Set(selectedIds);
    if (ids.has(id)) ids.delete(id); else ids.add(id);
    setSelection(ids); renderConnections();
    return;
  }
  if (!selectedIds.has(id)) setSelection([id]);   // sonst ganze Gruppe behalten
  const wrap = document.getElementById('canvasWrap');
  dragGroup = {
    sx: e.clientX + wrap.scrollLeft, sy: e.clientY + wrap.scrollTop, moved: false,
    items: [...selectedIds].map(i => nodeById(i)).filter(Boolean).map(n => ({ id: n.id, x: n.x, y: n.y }))
  };
  renderConnections();
}

function startMarquee(e){
  const canvas = document.getElementById('canvas');
  const rect = canvas.getBoundingClientRect();
  const additive = e.shiftKey || e.ctrlKey || e.metaKey;
  const el = document.createElement('div');
  el.className = 'marquee';
  canvas.appendChild(el);
  marquee = { el, x0: e.clientX - rect.left, y0: e.clientY - rect.top,
              base: additive ? new Set(selectedIds) : new Set() };
  if (!additive) setSelection([]);
  selectedConnId = null; renderConnections();
  updateMarquee(e);
}
function updateMarquee(e){
  const rect = document.getElementById('canvas').getBoundingClientRect();
  const x1 = e.clientX - rect.left, y1 = e.clientY - rect.top;
  const x = Math.min(marquee.x0, x1), y = Math.min(marquee.y0, y1);
  const w = Math.abs(x1 - marquee.x0), h = Math.abs(y1 - marquee.y0);
  Object.assign(marquee.el.style, { left: x + 'px', top: y + 'px', width: w + 'px', height: h + 'px' });
  const ids = new Set(marquee.base);
  document.querySelectorAll('.flow-node').forEach(el => {
    const l = el.offsetLeft, t = el.offsetTop, r = l + el.offsetWidth, b = t + el.offsetHeight;
    if (l < x + w && r > x && t < y + h && b > y) ids.add(el.dataset.id);
  });
  setSelection(ids);
}
function endMarquee(){ marquee.el.remove(); marquee = null; }

document.addEventListener('mousemove', (e) => {
  const wrap = document.getElementById('canvasWrap');
  if (dragGroup || marquee) autoScroll(e, wrap);
  if (dragGroup){
    let dx = e.clientX + wrap.scrollLeft - dragGroup.sx;
    let dy = e.clientY + wrap.scrollTop - dragGroup.sy;
    dx = Math.max(dx, -Math.min(...dragGroup.items.map(i => i.x)));   // nicht ueber den Rand schieben
    dy = Math.max(dy, -Math.min(...dragGroup.items.map(i => i.y)));
    dragGroup.items.forEach(it => {
      const n = nodeById(it.id);
      if (!n) return;
      n.x = it.x + dx; n.y = it.y + dy;
      const el = document.querySelector(`.flow-node[data-id="${it.id}"]`);
      if (el){ el.style.left = n.x + 'px'; el.style.top = n.y + 'px'; }
    });
    if (dx !== 0 || dy !== 0) dragGroup.moved = true;
    updateCanvasSize();
    renderConnections();
  }
  if (marquee) updateMarquee(e);
  if (drawingConn){
    const rect = document.getElementById('canvas').getBoundingClientRect();
    drawingConn.x2 = e.clientX - rect.left; drawingConn.y2 = e.clientY - rect.top;
    drawTempLine();
  }
});
document.addEventListener('mouseup', () => {
  if (dragGroup){ const moved = dragGroup.moved; dragGroup = null; if (moved) scheduleSave(); }
  if (marquee) endMarquee();
});

document.addEventListener('keydown', (e) => {
  const tag = document.activeElement.tagName;
  if (tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT') return;
  if (document.querySelector('.modal-backdrop.show')) return;
  if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === 'a'){
    e.preventDefault(); setSelection(STATE.nodes.filter(n => n.page === currentPage).map(n => n.id));
  } else if (e.key === 'Escape'){
    setSelection([]); selectedConnId = null; renderConnections();
  }
});

function deleteSelected(){
  const ids = new Set(selectedIds);
  if (!ids.size) return;
  warnMarkerUsed([...ids]);
  STATE.nodes = STATE.nodes.filter(n => !ids.has(n.id));
  STATE.connections = STATE.connections.filter(c => !ids.has(c.from) && !ids.has(c.to));
  selectedIds.clear();
  renderAll(); scheduleSave();
}

// ---------------- Verbinden ----------------
function startConn(nodeId, port, e){
  e.stopPropagation(); e.preventDefault();
  const pos = nodePortPos(nodeId, port);
  drawingConn = { fromId: nodeId, fromPort: port, x1: pos.x, y1: pos.y, x2: pos.x, y2: pos.y };
}
function drawTempLine(){
  let el = document.getElementById('tempConnLine');
  const svg = document.getElementById('connLayer');
  if (!el){
    el = document.createElementNS('http://www.w3.org/2000/svg','path');
    el.id = 'tempConnLine'; el.setAttribute('fill','none');
    el.setAttribute('stroke', '#ff9142'); el.setAttribute('stroke-width','2'); el.setAttribute('stroke-dasharray','5,4');
    svg.appendChild(el);
  }
  const a = {x:drawingConn.x1,y:drawingConn.y1}, b = {x:drawingConn.x2,y:drawingConn.y2};
  el.setAttribute('d', pathBetween(a, b));
}
function finishConn(targetId, e, toPort){
  e.stopPropagation();
  if (!drawingConn) return;
  const tmp = document.getElementById('tempConnLine');
  const abort = (msg) => { drawingConn = null; if (tmp) tmp.remove(); renderConnections(); if (msg) toast(msg, false); };
  if (drawingConn.fromId === targetId) return abort('Ein Block kann nicht mit sich selbst verbunden werden.');
  const exists = STATE.connections.some(c => c.from === drawingConn.fromId && c.from_port === drawingConn.fromPort
    && c.to === targetId);
  if (!exists){
    STATE.connections.push({ id:'conn_' + Math.random().toString(16).slice(2,10),
      from: drawingConn.fromId, from_port: drawingConn.fromPort, to: targetId, to_port: 'in' });
    scheduleSave();
  }
  drawingConn = null;
  if (tmp) tmp.remove();
  renderAll();
}
document.getElementById('canvasWrap').addEventListener('mouseup', () => {
  if (drawingConn){
    drawingConn = null;
    const tmp = document.getElementById('tempConnLine'); if (tmp) tmp.remove();
    renderConnections();
  }
});
document.getElementById('canvasWrap').addEventListener('mousedown', (e) => {
  if (e.button !== 0) return;
  if (e.target.id !== 'canvasWrap' && e.target.id !== 'canvas') return;
  const wrap = e.currentTarget, r = wrap.getBoundingClientRect();
  if (e.clientX > r.left + wrap.clientWidth || e.clientY > r.top + wrap.clientHeight) return; // Scrollbalken
  e.preventDefault();
  startMarquee(e);
});

document.addEventListener('keydown', (e) => {
  if ((e.key === 'Delete' || e.key === 'Backspace') && document.activeElement.tagName !== 'INPUT'
      && document.activeElement.tagName !== 'TEXTAREA'){
    if (document.querySelector('.modal-backdrop.show')) return;
    if (selectedIds.size){ deleteSelected(); }
    else if (selectedConnId){ deleteConnById(selectedConnId); }
  }
});

function deleteNode(id, e){
  if (e) e.stopPropagation();
  warnMarkerUsed([id]);
  STATE.nodes = STATE.nodes.filter(n => n.id !== id);
  STATE.connections = STATE.connections.filter(c => c.from !== id && c.to !== id);
  selectedIds.delete(id);
  renderAll(); scheduleSave();
}
function deleteConnById(id){
  STATE.connections = STATE.connections.filter(c => c.id !== id);
  selectedConnId = null;
  renderAll(); scheduleSave();
}

async function simulateNode(id, e){
  e.stopPropagation();
  const payload = (nodeById(id) || {}).type === 'weather_in' ? '' : prompt('Test-Payload fuer dieses Ereignis:', '');
  if (payload === null) return;
  await fetch(`/api/nodes/${id}/simulate`, { method:'POST', headers:{'Content-Type':'application/json'},
    body: JSON.stringify({ payload }) });
  toast('Ablauf simuliert.');
  setTimeout(pollLog, 400);
}

// ---------------- Node-Editor ----------------
function fillBrokerSelect(sel, selectedId){
  sel.innerHTML = STATE.brokers.length
    ? STATE.brokers.map(b => `<option value="${b.id}" ${b.id===selectedId?'selected':''}>${escapeHtml(b.name)} (${escapeHtml(b.host)})</option>`).join('')
    : `<option value="">-- zuerst einen Broker anlegen --</option>`;
}

function openNodeModal(id){
  editingNodeId = id;
  const n = nodeById(id);
  document.getElementById('nodeError').style.display = 'none';
  document.getElementById('nodeModalTitle').textContent = NODE_META[n.type].title + ' bearbeiten';
  document.getElementById('n_label').value = n.label || '';
  ['fields_mqtt_in','fields_mqtt_out','fields_delay','fields_condition','fields_marker','fields_and','fields_or','fields_weather_in','fields_math'].forEach(id2 => {
    document.getElementById(id2).style.display = (id2 === 'fields_' + n.type) ? 'block' : 'none';
  });
  document.getElementById('fields_gate_opts').style.display = (n.type === 'and' || n.type === 'or') ? 'block' : 'none';
  if (n.type === 'mqtt_in'){
    fillBrokerSelect(document.getElementById('in_broker'), n.broker_id);
    document.getElementById('in_topic').value = n.topic || '';
    document.getElementById('in_payload').value = n.payload || '';
  } else if (n.type === 'mqtt_out'){
    fillBrokerSelect(document.getElementById('out_broker'), n.broker_id);
    document.getElementById('out_topic').value = n.topic || '';
    document.getElementById('out_payload').value = n.payload || '';
    document.getElementById('out_qos').value = n.qos || 0;
    document.getElementById('out_retain').checked = !!n.retain;
  } else if (n.type === 'delay'){
    loadDelayFields(n);
  } else if (n.type === 'condition'){
    loadCondFields(n);
  } else if (n.type === 'marker'){
    loadMarkerFields(n);
  } else if (n.type === 'weather_in'){
    loadWeatherTrigger(n);
  } else if (n.type === 'and' || n.type === 'or'){
    document.getElementById('gate_output').value = n.gate_output || 'true';
  } else if (n.type === 'math'){
    loadMathFields(n);
  }
  document.getElementById('nodeModal').classList.add('show');
}
function closeNodeModal(){
  document.getElementById('nodeModal').classList.remove('show');
  editingNodeId = null;
}
function submitNode(){
  const n = nodeById(editingNodeId);
  const errEl = document.getElementById('nodeError');
  const prevLabel = n.label;
  n.label = document.getElementById('n_label').value.trim();
  if (n.type === 'mqtt_in'){
    const bid = document.getElementById('in_broker').value;
    const topic = document.getElementById('in_topic').value.trim();
    if (!bid || !topic){ errEl.textContent='Broker und Topic sind erforderlich.'; errEl.style.display='block'; return; }
    n.broker_id = bid; n.topic = topic; n.payload = document.getElementById('in_payload').value.trim();
  } else if (n.type === 'mqtt_out'){
    const bid = document.getElementById('out_broker').value;
    const topic = document.getElementById('out_topic').value.trim();
    if (!bid || !topic){ errEl.textContent='Broker und Topic sind erforderlich.'; errEl.style.display='block'; return; }
    n.broker_id = bid; n.topic = topic; n.payload = document.getElementById('out_payload').value;
    n.qos = parseInt(document.getElementById('out_qos').value)||0;
    n.retain = document.getElementById('out_retain').checked;
  } else if (n.type === 'delay'){
    if (!readDelayFields(n, errEl)) return;
  } else if (n.type === 'condition'){
    if (!readCondFields(n, errEl)) return;
  } else if (n.type === 'marker'){
    if (!readMarkerFields(n, errEl, prevLabel)) return;
  } else if (n.type === 'weather_in'){
    if (!readWeatherTrigger(n, errEl)) return;
  } else if (n.type === 'and' || n.type === 'or'){
    n.gate_output = document.getElementById('gate_output').value;
  } else if (n.type === 'math'){
    if (!readMathFields(n, errEl)) return;
  }
  closeNodeModal();
  renderAll(); scheduleSave();
  toast('Block aktualisiert.');
}
async function fireTest(){
  const n = nodeById(editingNodeId);
  if (!n || n.type !== 'mqtt_out') return;
  const bid = document.getElementById('out_broker').value;
  if (!bid){ toast('Bitte zuerst einen Broker waehlen.', false); return; }
  const res = await fetch('/api/mqtt-test', { method:'POST', headers:{'Content-Type':'application/json'},
    body: JSON.stringify({
      broker_id: bid, topic: document.getElementById('out_topic').value,
      payload: document.getElementById('out_payload').value,
      qos: parseInt(document.getElementById('out_qos').value)||0,
      retain: document.getElementById('out_retain').checked
    })});
  const data = await res.json();
  if (res.ok) toast('Testnachricht gesendet.'); else toast(data.error || 'Fehler beim Senden.', false);
}

const WD = ['Mo','Di','Mi','Do','Fr','Sa','So'];
function condSummary(n){
  const t = n.cond_type || 'payload';
  if (t === 'time'){
    if (n.time_mode === 'after') return `Uhrzeit ab <b>${escapeHtml(n.time_from||'-')}</b>`;
    if (n.time_mode === 'before') return `Uhrzeit vor <b>${escapeHtml(n.time_from||'-')}</b>`;
    return `Uhrzeit <b>${escapeHtml(n.time_from||'-')} - ${escapeHtml(n.time_to||'-')}</b>`;
  }
  if (t === 'sun'){
    const off = parseInt(n.sun_offset_min) || 0;
    const offTxt = off ? ` (${off > 0 ? '+' : ''}${off} min)` : '';
    return `Sonne ist <b>${n.sun_state === 'down' ? 'untergegangen' : 'aufgegangen'}</b>${offTxt}`;
  }
  if (t === 'weekday'){
    const days = (n.weekdays || []).map(Number).sort((a,b) => a-b).map(d => WD[d]).join(', ');
    return `Wochentag: <b>${escapeHtml(days || '-')}</b>`;
  }
  if (t === 'date'){
    const y = n.date_yearly ? ' (jährlich)' : '';
    if (n.date_mode === 'between') return `Datum <b>${escapeHtml(n.date_from||'-')} bis ${escapeHtml(n.date_to||'-')}</b>${y}`;
    return `Datum ist <b>${escapeHtml(n.date_from||'-')}</b>${y}`;
  }
  if (t === 'weather') return `Wetter (Internet): <b>${escapeHtml(weatherSpecText(n))}</b>`;
  const OPS = {eq:'=', neq:'&ne;', contains:'enthält', gt:'&gt;', gte:'&ge;', lt:'&lt;', lte:'&le;'};
  if (t === 'marker'){
    const m = nodeById(n.marker_id);
    const nm = escapeHtml(m ? markerLabelFor(m, n) : '(gelöscht)');
    if (n.marker_op === 'true') return `Merker <b>${nm}</b> ist wahr`;
    if (n.marker_op === 'false') return `Merker <b>${nm}</b> ist falsch`;
    return `Merker <b>${nm}</b> ${OPS[n.marker_op] || '='} <b>${escapeHtml(n.marker_cmp || '-')}</b>`;
  }
  const lbl = OPS[n.operator] || escapeHtml(n.operator || '');
  if (t === 'inputs'){
    const ins = inputConns(n.id).map(c => escapeHtml(srcLabel(c.from)));
    if (!ins.length) return 'Keine Eingänge angeschlossen';
    if (n.operator === 'true') return `<b>${ins.join(' und ')}</b> ist wahr`;
    if (n.operator === 'false') return `<b>${ins.join(' und ')}</b> ist falsch`;
    if (ins.length === 1) ins.push(escapeHtml(n.compare_value || '-'));
    return `<b>${ins.join(` ${OPS[n.operator] || '='} `)}</b>`;
  }
  return `Wenn Wert ${lbl} <b>${escapeHtml(n.compare_value||'-')}</b>`;
}

function onCondTypeChange(){
  const t = document.getElementById('cond_type').value;
  ['inputs','payload','time','sun','weekday','date','marker','weather'].forEach(k => {
    document.getElementById('cond_' + k).style.display = (k === t) ? 'block' : 'none';
  });
  const tm = document.getElementById('time_mode').value;
  document.getElementById('time_to_wrap').style.display = (tm === 'between') ? 'block' : 'none';
  document.getElementById('time_from_lbl').textContent = (tm === 'between') ? 'Von' : 'Uhrzeit';
  const dm = document.getElementById('date_mode').value;
  document.getElementById('date_to_wrap').style.display = (dm === 'between') ? 'block' : 'none';
  document.getElementById('date_from_lbl').textContent = (dm === 'between') ? 'Von' : 'Datum';
  const mop = document.getElementById('cond_m_op').value;
  document.getElementById('cond_m_value_wrap').style.display = (mop === 'true' || mop === 'false') ? 'none' : 'block';
  const iop = document.getElementById('ci_op').value;
  document.getElementById('ci_value_wrap').style.display = (iop === 'true' || iop === 'false') ? 'none' : 'block';
}

function loadCondFields(n){
  document.getElementById('cond_type').value = n.cond_type || 'payload';
  document.getElementById('ci_op').value = n.operator || 'eq';
  document.getElementById('ci_value').value = n.compare_value || '';
  document.getElementById('ci_info').innerHTML = inputsInfoHtml(n.id);
  document.getElementById('cond_op').value = n.operator || 'eq';
  document.getElementById('cond_value').value = n.compare_value || '';
  document.getElementById('time_mode').value = n.time_mode || 'between';
  document.getElementById('time_from').value = n.time_from || '08:00';
  document.getElementById('time_to').value = n.time_to || '18:00';
  document.getElementById('sun_state').value = n.sun_state || 'up';
  document.getElementById('sun_offset').value = n.sun_offset_min || 0;
  const days = (n.weekdays || [0,1,2,3,4]).map(Number);
  document.querySelectorAll('#cond_weekday input[type=checkbox]').forEach(cb => {
    cb.checked = days.includes(parseInt(cb.value));
  });
  document.getElementById('date_mode').value = n.date_mode || 'equal';
  document.getElementById('date_from').value = n.date_from || '';
  document.getElementById('date_to').value = n.date_to || '';
  document.getElementById('date_yearly').checked = !!n.date_yearly;
  fillMarkerSelect(document.getElementById('cond_marker_sel'), n.marker_id);
  document.getElementById('cond_m_op').value = n.marker_op || 'eq';
  document.getElementById('cond_m_value').value = n.marker_cmp || '';
  loadWeatherSpec('cw', n);
  onCondTypeChange();
}

function readCondFields(n, errEl){
  const t = document.getElementById('cond_type').value;
  const fail = (msg) => { errEl.textContent = msg; errEl.style.display = 'block'; return false; };
  if (t === 'time'){
    const mode = document.getElementById('time_mode').value;
    const from = document.getElementById('time_from').value;
    const to = document.getElementById('time_to').value;
    if (!from) return fail('Bitte eine Uhrzeit angeben.');
    if (mode === 'between' && !to) return fail('Bitte Start- und Endzeit angeben.');
    n.time_mode = mode; n.time_from = from; if (mode === 'between') n.time_to = to;
  } else if (t === 'sun'){
    n.sun_state = document.getElementById('sun_state').value;
    n.sun_offset_min = parseInt(document.getElementById('sun_offset').value) || 0;
  } else if (t === 'weekday'){
    const days = [];
    document.querySelectorAll('#cond_weekday input[type=checkbox]').forEach(cb => {
      if (cb.checked) days.push(parseInt(cb.value));
    });
    if (!days.length) return fail('Bitte mindestens einen Wochentag auswählen.');
    n.weekdays = days;
  } else if (t === 'date'){
    const mode = document.getElementById('date_mode').value;
    const from = document.getElementById('date_from').value;
    const to = document.getElementById('date_to').value;
    if (!from) return fail('Bitte ein Datum angeben.');
    if (mode === 'between' && !to) return fail('Bitte Start- und Enddatum angeben.');
    n.date_mode = mode; n.date_from = from; if (mode === 'between') n.date_to = to;
    n.date_yearly = document.getElementById('date_yearly').checked;
  } else if (t === 'weather'){
    if (!readWeatherSpec('cw', n, fail)) return false;
  } else if (t === 'marker'){
    const mid = document.getElementById('cond_marker_sel').value;
    if (!mid) return fail('Bitte einen Merker auswählen (zuerst einen Merker-Block platzieren).');
    const op = document.getElementById('cond_m_op').value;
    const val = document.getElementById('cond_m_value').value;
    if (['gt','gte','lt','lte'].includes(op) && isNaN(parseFloat(val.replace(',', '.'))))
      return fail('Für Größer-/Kleiner-Vergleiche bitte eine Zahl angeben.');
    n.marker_id = mid; n.marker_op = op; n.marker_cmp = val;
  } else if (t === 'inputs'){
    const op = document.getElementById('ci_op').value;
    const val = document.getElementById('ci_value').value;
    if (['gt','gte','lt','lte'].includes(op) && inputConns(n.id).length < 2 && isNaN(parseFloat(val.replace(',', '.'))))
      return fail('Für Größer-/Kleiner-Vergleiche mit nur einem Eingang bitte als Vergleichswert eine Zahl angeben.');
    n.operator = op; n.compare_value = val;
  } else {
    n.operator = document.getElementById('cond_op').value;
    n.compare_value = document.getElementById('cond_value').value;
  }
  n.cond_type = t;
  return true;
}

// ---------------- Rechnen ----------------
function onMathChange(){
  const op = document.getElementById('math_op').value;
  const ins = inputConns(editingNodeId || '').length;
  document.getElementById('math_info').innerHTML = inputsInfoHtml(editingNodeId)
    + (ins === 1 ? ' &nbsp; <b>B</b> = Konstante' : '');
}
function loadMathFields(n){
  document.getElementById('math_op').value = n.math_op || 'add';
  document.getElementById('math_const').value = n.math_const ?? '0';
  document.getElementById('math_round').value = n.math_round ?? '';
  onMathChange();
}
function readMathFields(n, errEl){
  const c = document.getElementById('math_const').value.trim();
  const r = document.getElementById('math_round').value.trim();
  if (c !== '' && isNaN(parseFloat(c.replace(',', '.')))){
    errEl.textContent = 'Die Konstante muss eine Zahl sein.'; errEl.style.display = 'block'; return false;
  }
  n.math_op = document.getElementById('math_op').value;
  n.math_const = c === '' ? '0' : c;
  n.math_round = r;
  return true;
}

// ---------------- Standort-Modal ----------------
let locFound = [];
function openLocationModal(){
  document.getElementById('locError').style.display = 'none';
  document.getElementById('loc_lat').value = STATE.location.lat;
  document.getElementById('loc_lon').value = STATE.location.lon;
  document.getElementById('loc_city').value = STATE.location.name || '';
  document.getElementById('loc_results').style.display = 'none';
  locFound = [];
  document.getElementById('loc_interval').value = (STATE.weather || {}).interval_min || 10;
  document.getElementById('locationModal').classList.add('show');
}
function closeLocationModal(){ document.getElementById('locationModal').classList.remove('show'); }
function coordsEdited(){ document.getElementById('loc_city').value = ''; }   // Koordinaten von Hand: Ortsname entfaellt
function applyCity(r){
  document.getElementById('loc_lat').value = r.lat;
  document.getElementById('loc_lon').value = r.lon;
  document.getElementById('loc_city').value = r.name;
  document.getElementById('loc_hint').textContent = 'Gefunden: ' + r.label + ' (' + r.lat + ' / ' + r.lon + ')';
}
async function findCity(){
  const q = document.getElementById('loc_city').value.trim();
  const errEl = document.getElementById('locError');
  errEl.style.display = 'none';
  const res = await fetch('/api/geocode?q=' + encodeURIComponent(q));
  const data = await res.json();
  if (!data.ok){ errEl.textContent = data.error; errEl.style.display = 'block'; return []; }
  if (!data.results.length){ errEl.textContent = 'Kein Ort "' + q + '" gefunden.'; errEl.style.display = 'block'; return []; }
  return data.results;
}
async function searchCity(){
  const sel = document.getElementById('loc_results');
  locFound = await findCity();
  if (!locFound.length){ sel.style.display = 'none'; return; }
  sel.innerHTML = '';
  locFound.forEach((r, i) => {
    const o = document.createElement('option');
    o.value = i; o.textContent = r.label + '  (' + r.lat + ' / ' + r.lon + ')';
    sel.appendChild(o);
  });
  sel.style.display = locFound.length > 1 ? 'block' : 'none';
  sel.size = Math.min(locFound.length, 6);
  sel.selectedIndex = 0;
  applyCity(locFound[0]);
}
function pickCity(){
  const r = locFound[parseInt(document.getElementById('loc_results').value)];
  if (r) applyCity(r);
}
async function submitLocation(){
  const errEl = document.getElementById('locError');
  // Stadt eingetragen, aber nicht gesucht/geaendert: beim Speichern automatisch das erste Ergebnis nehmen
  const city = document.getElementById('loc_city').value.trim();
  if (city && city !== (STATE.location.name || '') && !locFound.some(r => r.name === city)){
    const found = await findCity();
    if (!found.length) return;
    applyCity(found[0]);
  }
  const lat = parseFloat(document.getElementById('loc_lat').value);
  const lon = parseFloat(document.getElementById('loc_lon').value);
  if (isNaN(lat) || isNaN(lon) || lat < -90 || lat > 90 || lon < -180 || lon > 180){
    errEl.textContent = 'Bitte gültige Koordinaten eingeben (Breite -90..90, Länge -180..180).';
    errEl.style.display = 'block'; return;
  }
  const iv = parseInt(document.getElementById('loc_interval').value);
  STATE.weather = { interval_min: Math.min(120, Math.max(5, isNaN(iv) ? 10 : iv)) };
  STATE.location = { lat, lon };
  const nm = document.getElementById('loc_city').value.trim();
  if (nm) STATE.location.name = nm;
  closeLocationModal(); scheduleSave(); toast('Standort gespeichert.');
}

// ---------------- Merker ----------------
function nextMarkerName(){
  let i = 1;
  while (STATE.nodes.some(n => n.type === 'marker' && (n.label || '').toLowerCase() === ('Merker ' + i).toLowerCase())) i++;
  return 'Merker ' + i;
}
function fillMarkerSelect(sel, selectedId){
  const ms = STATE.nodes.filter(n => n.type === 'marker');
  sel.innerHTML = ms.length
    ? ms.map(m => `<option value="${m.id}" ${m.id === selectedId ? 'selected' : ''}>${escapeHtml(markerLabel(m))}</option>`).join('')
    : `<option value="">-- zuerst einen Merker-Block platzieren --</option>`;
}
function markerActionText(n){
  const v = escapeHtml(n.marker_value ?? '');
  return ({ set: `setzen auf ${v}`, toggle: 'umschalten', inc: `+ ${v || 1}`, dec: `- ${v || 1}`,
            reset: 'auf Startwert',
            store: v ? `speichern (Feld ${v})` : 'Nachricht speichern' })[n.marker_action || 'set'] || '';
}
function markerSummary(n){
  const cur = MARKER_VALUES[n.id];
  return `Wert: <b class="marker-val" data-id="${n.id}">${escapeHtml(cur ?? n.marker_initial ?? '')}</b><br>Aktion: <b>${markerActionText(n)}</b>`;
}
function delaySummary(n){
  if (n.delay_source === 'marker'){
    const m = nodeById(n.delay_marker_id);
    const unit = ({ ms:'ms', s:'s', min:'min', h:'h' })[n.delay_marker_unit] || 's';
    return `Dauer: Merker <b>${escapeHtml(m ? markerLabelFor(m, n) : '(gelöscht)')}</b> [${unit}]`;
  }
  return `Dauer: <b>${escapeHtml(n.delay_sec)} s</b>`;
}
function updateMarkerValues(){
  document.querySelectorAll('.marker-val').forEach(el => {
    const v = MARKER_VALUES[el.dataset.id];
    if (v !== undefined) el.textContent = v;
  });
  // Ist der Merker-Dialog offen, den Live-Wert nachfuehren (solange nicht von Hand geaendert)
  const mc = document.getElementById('m_current');
  if (mc && editingNodeId && !mCurrentDirty && document.activeElement !== mc
      && document.getElementById('nodeModal').classList.contains('show')){
    const n = nodeById(editingNodeId);
    if (n && n.type === 'marker' && MARKER_VALUES[n.id] !== undefined) mc.value = MARKER_VALUES[n.id];
  }
}
function warnMarkerUsed(ids){
  const used = ids.filter(id => {
    const n = nodeById(id);
    return n && n.type === 'marker' && STATE.nodes.some(o =>
      (o.type === 'condition' && o.cond_type === 'marker' && o.marker_id === id) ||
      (o.type === 'delay' && o.delay_source === 'marker' && o.delay_marker_id === id));
  });
  if (used.length) toast('Hinweis: Ein gelöschter Merker wurde noch von einer Bedingung oder Wartezeit verwendet.', false);
}
async function editMarkerValue(id, e){
  e.stopPropagation();
  const n = nodeById(id);
  const v = prompt(`Neuer Wert für Merker "${n.label || 'Merker'}":`, MARKER_VALUES[id] ?? '');
  if (v === null) return;
  const res = await fetch(`/api/markers/${id}`, { method:'POST', headers:{'Content-Type':'application/json'},
    body: JSON.stringify({ value: v }) });
  if (res.ok){ MARKER_VALUES[id] = v; updateMarkerValues(); toast('Merker gesetzt.'); }
  else toast('Merker noch nicht gespeichert - bitte kurz warten und erneut versuchen.', false);
}
let mCurrentDirty = false;
function onMarkerActionChange(userChanged){
  const a = document.getElementById('m_action').value;
  const valueEl = document.getElementById('m_value');
  document.getElementById('m_value_wrap').style.display = (a === 'toggle' || a === 'reset') ? 'none' : 'block';
  document.getElementById('m_value_lbl').textContent = ({
    set: 'Wert ({payload} = empfangene Nachricht, {payload.feld} = JSON-Feld)',
    store: 'JSON-Feld (leer = ganze Nachricht, z. B. temperature oder sensor.temp)'
  })[a] || 'Schrittweite';
  valueEl.placeholder = a === 'store' ? 'z. B. temperature' : 'z. B. 1';
  if (userChanged === true){
    if (a === 'store' && valueEl.value === '1') valueEl.value = '';
    else if (a !== 'store' && valueEl.value === '') valueEl.value = '1';
  }
}
function loadMarkerFields(n){
  document.getElementById('m_initial').value = n.marker_initial ?? '0';
  document.getElementById('m_action').value = n.marker_action || 'set';
  document.getElementById('m_value').value = n.marker_value ?? '1';
  document.getElementById('m_retain').checked = !!n.marker_retain;
  mCurrentDirty = false;
  document.getElementById('m_current').value = MARKER_VALUES[n.id] ?? '';
  onMarkerActionChange();
  fetch('/api/markers').then(r => r.json()).then(d => {      // aktuellen Wert frisch vom Server holen
    MARKER_VALUES = d.markers || MARKER_VALUES;
    if (!mCurrentDirty && editingNodeId === n.id && MARKER_VALUES[n.id] !== undefined)
      document.getElementById('m_current').value = MARKER_VALUES[n.id];
    updateMarkerValues();
  }).catch(() => {});
}
async function setMarkerNow(){
  const n = nodeById(editingNodeId);
  if (!n) return;
  const v = document.getElementById('m_current').value;
  await saveConfig(false);   // der Merker muss dem Server bekannt sein
  const res = await fetch(`/api/markers/${n.id}`, { method:'POST', headers:{'Content-Type':'application/json'},
    body: JSON.stringify({ value: v }) });
  if (res.ok){ MARKER_VALUES[n.id] = v; mCurrentDirty = false; updateMarkerValues(); toast('Merker gesetzt.'); }
  else toast('Merker konnte nicht gesetzt werden.', false);
}
function readMarkerFields(n, errEl, prevLabel){
  const fail = (msg) => { n.label = prevLabel; errEl.textContent = msg; errEl.style.display = 'block'; return false; };
  if (!n.label) return fail('Bitte einen Namen für den Merker angeben.');
  if (STATE.nodes.some(o => o.type === 'marker' && o.id !== n.id && (o.label || '').toLowerCase() === n.label.toLowerCase()))
    return fail('Ein Merker mit diesem Namen existiert bereits.');
  const action = document.getElementById('m_action').value;
  const value = document.getElementById('m_value').value;
  if ((action === 'inc' || action === 'dec') && value.trim() !== '' && isNaN(parseFloat(value.replace(',', '.'))))
    return fail('Die Schrittweite muss eine Zahl sein.');
  n.marker_initial = document.getElementById('m_initial').value;
  n.marker_action = action;
  n.marker_value = value;
  n.marker_retain = document.getElementById('m_retain').checked;
  return true;
}

// ---------------- Wartezeit ----------------
function onDelaySourceChange(){
  const src = document.getElementById('delay_source').value;
  document.getElementById('delay_marker_wrap').style.display = (src === 'marker') ? 'block' : 'none';
  document.getElementById('delay_sec_lbl').textContent =
    (src === 'marker') ? 'Ersatzwert in Sekunden (falls der Merker-Wert ungültig ist)' : 'Wartezeit (Sekunden)';
}
function loadDelayFields(n){
  document.getElementById('delay_source').value = n.delay_source || 'fixed';
  document.getElementById('delay_sec').value = n.delay_sec ?? 1.0;
  fillMarkerSelect(document.getElementById('delay_marker'), n.delay_marker_id);
  document.getElementById('delay_unit').value = n.delay_marker_unit || 's';
  onDelaySourceChange();
}
function readDelayFields(n, errEl){
  const src = document.getElementById('delay_source').value;
  const fixed = parseFloat(document.getElementById('delay_sec').value) || 0;
  if (src === 'marker'){
    const mid = document.getElementById('delay_marker').value;
    if (!mid){
      errEl.textContent = 'Bitte einen Merker auswählen (zuerst einen Merker-Block platzieren).';
      errEl.style.display = 'block'; return false;
    }
    n.delay_marker_id = mid; n.delay_marker_unit = document.getElementById('delay_unit').value;
  }
  n.delay_sec = fixed; n.delay_source = src;
  return true;
}

// ---------------- Seiten ----------------
function pageName(id){ const p = STATE.pages.find(x => x.id === id); return p ? p.name : '?'; }
function markerLabel(m){ return (m.label || 'Merker') + (STATE.pages.length > 1 ? ` [${pageName(m.page)}]` : ''); }
function markerLabelFor(m, ref){
  return (m.label || 'Merker') + ((STATE.pages.length > 1 && m.page !== ref.page) ? ` [${pageName(m.page)}]` : '');
}
function renderPageTabs(){
  const el = document.getElementById('pageTabs');
  el.innerHTML = STATE.pages.map(p =>
      `<div class="tab ${p.id === currentPage ? 'active' : ''}" data-page="${escapeHtml(p.id)}" title="Doppelklick: umbenennen">`
      + `<span>${escapeHtml(p.name)}</span>`
      + (STATE.pages.length > 1 ? `<span class="tab-x" title="Seite löschen">&times;</span>` : '') + `</div>`).join('')
    + `<div class="tab tab-add" title="Neue Seite">+</div><div class="tab-spacer"></div>`
    + `<div class="tab tab-move" title="Markierte Elemente auf eine andere Seite verschieben">Auswahl verschieben &rarr;</div>`;
}
document.getElementById('pageTabs').addEventListener('click', (e) => {
  const tab = e.target.closest('.tab');
  if (!tab) return;
  if (e.target.closest('.tab-x')){ deletePage(tab.dataset.page); return; }
  if (tab.classList.contains('tab-add')) addPage();
  else if (tab.classList.contains('tab-move')) openMoveModal();
  else switchPage(tab.dataset.page);
});
document.getElementById('pageTabs').addEventListener('dblclick', (e) => {
  const tab = e.target.closest('.tab');
  if (tab && tab.dataset.page) renamePage(tab.dataset.page);
});
function switchPage(id){
  if (id === currentPage || !STATE.pages.some(p => p.id === id)) return;
  const wrap = document.getElementById('canvasWrap');
  pageScroll[currentPage] = { x: wrap.scrollLeft, y: wrap.scrollTop };
  currentPage = id;
  try { localStorage.setItem('ablaufPage', id); } catch(e) {}
  selectedIds.clear(); selectedConnId = null;
  renderAll(); renderPageTabs();
  const sc = pageScroll[id] || { x: 0, y: 0 };
  wrap.scrollLeft = sc.x; wrap.scrollTop = sc.y;
}
function uniquePageName(base){
  let name = base, i = 2;
  while (STATE.pages.some(p => p.name.toLowerCase() === name.toLowerCase())) name = base + ' ' + (i++);
  return name;
}
function addPage(){
  const page = { id: 'page_' + Math.random().toString(16).slice(2,10), name: uniquePageName('Seite ' + (STATE.pages.length + 1)) };
  STATE.pages.push(page);
  scheduleSave();
  switchPage(page.id);
  renderPageTabs();
  return page;
}
function renamePage(id){
  const p = STATE.pages.find(x => x.id === id);
  if (!p) return;
  const name = prompt('Name der Seite:', p.name);
  if (name === null) return;
  const clean = name.trim();
  if (!clean) { toast('Der Name darf nicht leer sein.', false); return; }
  if (STATE.pages.some(x => x.id !== id && x.name.toLowerCase() === clean.toLowerCase())){
    toast('Eine Seite mit diesem Namen gibt es schon.', false); return;
  }
  p.name = clean; renderPageTabs(); renderAll(); scheduleSave();
}
function deletePage(id){
  if (STATE.pages.length < 2){ toast('Die letzte Seite kann nicht gelöscht werden.', false); return; }
  const p = STATE.pages.find(x => x.id === id);
  if (!p) return;
  const ids = STATE.nodes.filter(n => n.page === id).map(n => n.id);
  if (!confirm(`Seite "${p.name}" mit ${ids.length} Element(en) wirklich löschen?`)) return;
  warnMarkerUsed(ids);
  const gone = new Set(ids);
  STATE.nodes = STATE.nodes.filter(n => !gone.has(n.id));
  STATE.connections = STATE.connections.filter(c => !gone.has(c.from) && !gone.has(c.to));
  STATE.pages = STATE.pages.filter(x => x.id !== id);
  if (currentPage === id){
    currentPage = STATE.pages[0].id;
    try { localStorage.setItem('ablaufPage', currentPage); } catch(e) {}
  }
  selectedIds.clear(); selectedConnId = null;
  renderAll(); renderPageTabs(); scheduleSave();
}
function openMoveModal(){
  if (!selectedIds.size){ toast('Zuerst Elemente markieren (Rahmen aufziehen).', false); return; }
  document.getElementById('moveList').innerHTML =
    STATE.pages.filter(p => p.id !== currentPage)
      .map(p => `<div class="pal-item" data-page="${escapeHtml(p.id)}">${escapeHtml(p.name)}</div>`).join('')
    + `<div class="pal-item" data-page="__new__">+ Neue Seite</div>`;
  document.getElementById('moveModal').classList.add('show');
}
function closeMoveModal(){ document.getElementById('moveModal').classList.remove('show'); }
document.getElementById('moveList').addEventListener('click', (e) => {
  const item = e.target.closest('.pal-item');
  if (item) moveSelection(item.dataset.page);
});
function moveSelection(pageId){
  const ids = new Set(selectedIds);
  if (!ids.size) return;
  if (pageId === '__new__'){
    const page = { id: 'page_' + Math.random().toString(16).slice(2,10), name: uniquePageName('Seite ' + (STATE.pages.length + 1)) };
    STATE.pages.push(page); pageId = page.id;
  }
  STATE.nodes.forEach(n => { if (ids.has(n.id)) n.page = pageId; });
  const before = STATE.connections.length;
  STATE.connections = STATE.connections.filter(c => {
    const a = nodeById(c.from), b = nodeById(c.to);
    return a && b && a.page === b.page;
  });
  const removed = before - STATE.connections.length;
  selectedIds.clear(); closeMoveModal();
  renderAll(); renderPageTabs(); scheduleSave();
  toast(`${ids.size} Element(e) nach "${pageName(pageId)}" verschoben` + (removed ? `, ${removed} Linie(n) getrennt.` : '.'));
}

// ---------------- Arbeitsfläche ----------------
function updateCanvasSize(){
  const canvas = document.getElementById('canvas');
  let maxX = 0, maxY = 0;
  STATE.nodes.filter(n => n.page === currentPage).forEach(n => {
    maxX = Math.max(maxX, n.x + 260); maxY = Math.max(maxY, n.y + 200);
  });
  canvas.style.width = Math.max(6000, maxX + 1200) + 'px';     // wächst mit den Elementen
  canvas.style.height = Math.max(4000, maxY + 900) + 'px';
}
function autoScroll(e, wrap){
  const r = wrap.getBoundingClientRect(), edge = 40, step = 24;
  if (e.clientX > r.right - edge) wrap.scrollLeft += step; else if (e.clientX < r.left + edge) wrap.scrollLeft -= step;
  if (e.clientY > r.bottom - edge) wrap.scrollTop += step; else if (e.clientY < r.top + edge) wrap.scrollTop -= step;
}

// ---------------- Ablauf-Anzeige (wandernder Punkt) ----------------
let traceSince = -1;
const traceRuns = new Map();
const sleepMs = (ms) => new Promise(r => setTimeout(r, ms));
function nodeEl(id){ return document.querySelector(`.flow-node[data-id="${id}"]`); }
function nodeTitle(id){ const n = nodeById(id); return n ? (n.label || NODE_META[n.type].title) : ''; }
function touchTab(nodeId){
  const n = nodeById(nodeId);
  if (!n || n.page === currentPage) return;
  const t = document.querySelector(`.tab[data-page="${n.page}"]`);
  if (t){ t.classList.add('run'); setTimeout(() => t.classList.remove('run'), 1000); }
}
function travel(key, color, label, ms){
  return new Promise(resolve => {
    const svg = document.getElementById('connLayer');
    const path = svg.querySelector(`path[data-key="${key}"]`);
    if (!path || typeof path.getTotalLength !== 'function'){ resolve(); return; }
    const len = path.getTotalLength();
    const dot = svgEl('circle', { r:'6', fill: color, stroke:'#0a0c0f', 'stroke-width':'1.5', class:'trace-dot' });
    svg.appendChild(dot);
    let text = null;
    if (label){
      text = svgEl('text', { fill:'#e5e8ec', 'font-size':'10', 'font-family':'monospace', class:'trace-label' });
      text.textContent = label; svg.appendChild(text);
    }
    const t0 = performance.now();
    function step(now){
      const k = Math.min(1, (now - t0) / ms);
      const pt = path.getPointAtLength(len * k);
      dot.setAttribute('cx', pt.x); dot.setAttribute('cy', pt.y);
      if (text){ text.setAttribute('x', pt.x + 9); text.setAttribute('y', pt.y - 8); }
      if (k < 1) requestAnimationFrame(step);
      else { dot.remove(); if (text) text.remove(); resolve(); }
    }
    requestAnimationFrame(step);
  });
}
async function playTrace(ev){
  if (ev.kind === 'start'){
    touchTab(ev.node);
    const el = nodeEl(ev.node);
    if (el){ el.classList.add('pulse'); await sleepMs(450); el.classList.remove('pulse'); }
  } else if (ev.kind === 'edge'){
    touchTab(ev.to);
    await travel('c:' + ev.conn, '#ff9142', nodeTitle(ev.to), 650);
  } else if (ev.kind === 'data'){
    const col = (ev.result === null || ev.result === undefined) ? '#4cc9f0' : (ev.result ? '#3ddc97' : '#ff5d5d');
    await travel('c:' + ev.conn, col, ev.label || (ev.result ? 'Ja' : 'Nein'), 450);
  } else if (ev.kind === 'ref'){
    await travel('r:' + ev.marker + '|' + ev.target, '#4cc9f0', 'Wert', 450);
  } else if (ev.kind === 'enter'){
    const el = nodeEl(ev.node);
    if (el) el.classList.add('running');
    await sleepMs(250);
  } else if (ev.kind === 'leave'){
    const el = nodeEl(ev.node);
    if (el){
      el.classList.remove('running');
      const cls = 'res-' + (ev.result || 'out');
      el.classList.add(cls); setTimeout(() => el.classList.remove(cls), 900);
    }
    await sleepMs(250);
  }
}
function enqueueTrace(ev){
  const key = ev.run || 'x';
  traceRuns.set(key, (traceRuns.get(key) || Promise.resolve()).then(() => playTrace(ev)).catch(() => {}));
  if (traceRuns.size > 100) traceRuns.delete(traceRuns.keys().next().value);
}
async function pollTrace(){
  try{
    if (document.hidden){ traceSince = -1; return; }   // im Hintergrund nichts anstauen
    const res = await fetch('/api/trace?since=' + traceSince);
    const data = await res.json();
    if (traceSince < 0){ traceSince = data.last; return; }
    (data.events || []).forEach(ev => { traceSince = Math.max(traceSince, ev.seq); enqueueTrace(ev); });
    if (data.last < traceSince) traceSince = data.last;   // Server wurde neu gestartet
  } catch(e){}
}

// ---------------- Wetter (Internet) ----------------
let WEATHER = { ok: false, error: '', data: null, age: null };
const WEATHER_LABELS = {
  temperature: ['Temperatur', '°C'], apparent_temperature: ['Gefühlte Temperatur', '°C'],
  humidity: ['Luftfeuchtigkeit', '%'], wind: ['Wind', 'km/h'], gusts: ['Böen', 'km/h'],
  precipitation: ['Niederschlag', 'mm'], cloud: ['Bewölkung', '%']
};
const WEATHER_KEYS = { temperature:'temperature', apparent_temperature:'apparent', humidity:'humidity',
                       wind:'wind', gusts:'gusts', precipitation:'precipitation', cloud:'cloud' };
const WEATHER_STATES = { rain:'es regnet', snow:'es schneit', thunder:'Gewitter', fog:'Nebel',
                         clear:'klar / heiter', cloudy:'bewölkt' };

function weatherSpecText(n){
  const m = n.weather_metric || 'temperature';
  if (m === 'state') return (n.weather_op === 'not' ? 'nicht: ' : '') + (WEATHER_STATES[n.weather_state] || n.weather_state);
  const lbl = WEATHER_LABELS[m] || [m, ''];
  const ops = { gt:'>', gte:'≥', lt:'<', lte:'≤', eq:'=' };
  return `${lbl[0]} ${ops[n.weather_op] || '>'} ${n.weather_value} ${lbl[1]}`.trim();
}
function weatherNowText(metric){
  const d = WEATHER.data;
  if (!d) return '-';
  if (metric === 'state') return d.text || '-';
  const v = d[WEATHER_KEYS[metric]];
  return (v === null || v === undefined) ? '-' : `${v} ${(WEATHER_LABELS[metric] || ['', ''])[1]}`.trim();
}
function weatherTriggerSummary(n){
  const modes = { rise:'einmal beim Eintreten', any:'bei jedem Wechsel', while:'bei jedem Abruf, solange zutreffend' };
  const metric = n.weather_metric || 'temperature';
  return `Wenn <b>${escapeHtml(weatherSpecText(n))}</b><br>${modes[n.weather_mode || 'rise']}<br>`
       + `Jetzt: <b class="weather-now" data-metric="${metric}">${escapeHtml(weatherNowText(metric))}</b>`;
}
function updateWeatherLive(){
  document.querySelectorAll('.weather-now').forEach(el => { el.textContent = weatherNowText(el.dataset.metric); });
  if (document.getElementById('weatherModal').classList.contains('show')) renderWeatherModal();
}

function weatherSpecHtml(p){
  return `
    <label>Wetterwert</label>
    <select id="${p}_metric" onchange="onWeatherSpecChange('${p}')">
      <option value="temperature">Temperatur (°C)</option>
      <option value="apparent_temperature">Gefühlte Temperatur (°C)</option>
      <option value="humidity">Luftfeuchtigkeit (%)</option>
      <option value="wind">Windgeschwindigkeit (km/h)</option>
      <option value="gusts">Windböen (km/h)</option>
      <option value="precipitation">Niederschlag aktuell (mm)</option>
      <option value="cloud">Bewölkung (%)</option>
      <option value="state">Wetterlage (Regen, Schnee ...)</option>
    </select>
    <div id="${p}_num">
      <label>Bedingung</label>
      <select id="${p}_op">
        <option value="gt">größer als</option><option value="gte">größer oder gleich</option>
        <option value="lt">kleiner als</option><option value="lte">kleiner oder gleich</option>
        <option value="eq">gleich</option>
      </select>
      <label>Wert</label>
      <input id="${p}_value" placeholder="z. B. 25">
    </div>
    <div id="${p}_state">
      <label>Wetterlage</label>
      <select id="${p}_st">
        <option value="rain">es regnet (Regen, Nieselregen, Schauer, Gewitter)</option>
        <option value="snow">es schneit</option>
        <option value="thunder">Gewitter</option>
        <option value="fog">Nebel</option>
        <option value="clear">klar / überwiegend klar</option>
        <option value="cloudy">bewölkt / bedeckt</option>
      </select>
      <select id="${p}_is" style="margin-top:8px;">
        <option value="is">trifft zu</option><option value="not">trifft nicht zu</option>
      </select>
    </div>
    <div class="hint">Daten: Open-Meteo (Internet) für den Standort oben rechts („Standort“). Bei Ausfall der Verbindung gilt „Nein“.</div>`;
}
document.getElementById('cond_weather').innerHTML = weatherSpecHtml('cw');
document.getElementById('wt_spec').innerHTML = weatherSpecHtml('wt');

function onWeatherSpecChange(p){
  const state = document.getElementById(p + '_metric').value === 'state';
  document.getElementById(p + '_num').style.display = state ? 'none' : 'block';
  document.getElementById(p + '_state').style.display = state ? 'block' : 'none';
}
function loadWeatherSpec(p, n){
  const metric = n.weather_metric || 'temperature';
  document.getElementById(p + '_metric').value = metric;
  const opSel = document.getElementById(p + '_op');
  opSel.value = ['gt','gte','lt','lte','eq'].includes(n.weather_op) ? n.weather_op : 'gt';
  document.getElementById(p + '_value').value = n.weather_value ?? '25';
  document.getElementById(p + '_st').value = n.weather_state || 'rain';
  document.getElementById(p + '_is').value = n.weather_op === 'not' ? 'not' : 'is';
  onWeatherSpecChange(p);
}
function readWeatherSpec(p, n, fail){
  const metric = document.getElementById(p + '_metric').value;
  if (metric === 'state'){
    n.weather_state = document.getElementById(p + '_st').value;
    n.weather_op = document.getElementById(p + '_is').value;
  } else {
    const val = document.getElementById(p + '_value').value;
    if (isNaN(parseFloat(val.replace(',', '.')))) return fail('Bitte eine Zahl als Wert angeben.');
    n.weather_op = document.getElementById(p + '_op').value;
    n.weather_value = val;
  }
  n.weather_metric = metric;
  return true;
}
function loadWeatherTrigger(n){
  loadWeatherSpec('wt', n);
  document.getElementById('wt_mode').value = n.weather_mode || 'rise';
  document.getElementById('wt_start').checked = !!n.weather_fire_start;
}
function readWeatherTrigger(n, errEl){
  const fail = (msg) => { errEl.textContent = msg; errEl.style.display = 'block'; return false; };
  if (!readWeatherSpec('wt', n, fail)) return false;
  n.weather_mode = document.getElementById('wt_mode').value;
  n.weather_fire_start = document.getElementById('wt_start').checked;
  return true;
}

async function refreshWeather(force){
  try{
    const res = await fetch('/api/weather' + (force ? '?refresh=1' : ''));
    WEATHER = await res.json();
  } catch(e){ WEATHER = { ok:false, error:'Server nicht erreichbar', data:null, age:null }; }
  updateWeatherLive(); renderWeatherModal();
}
function openWeatherModal(){
  document.getElementById('weatherModal').classList.add('show');
  renderWeatherModal();
  refreshWeather(false);
}
function closeWeatherModal(){ document.getElementById('weatherModal').classList.remove('show'); }
function renderWeatherModal(){
  const body = document.getElementById('weatherBody'), err = document.getElementById('weatherError');
  err.style.display = WEATHER.error ? 'block' : 'none';
  err.textContent = WEATHER.error ? 'Abruf fehlgeschlagen: ' + WEATHER.error : '';
  const d = WEATHER.data;
  if (!d){ body.innerHTML = '<div class="hint">Noch keine Wetterdaten abgerufen.</div>'; return; }
  const f = (v, unit) => (v === null || v === undefined) ? '-' : `${v} ${unit}`;
  const rows = [['Wetterlage', d.text], ['Temperatur', f(d.temperature, '°C')], ['Gefühlt', f(d.apparent, '°C')],
    ['Luftfeuchtigkeit', f(d.humidity, '%')], ['Wind', f(d.wind, 'km/h')], ['Böen', f(d.gusts, 'km/h')],
    ['Niederschlag', f(d.precipitation, 'mm')], ['Bewölkung', f(d.cloud, '%')], ['Tag/Nacht', d.is_day ? 'Tag' : 'Nacht']];
  body.innerHTML = `<table class="broker-table">` + rows.map(r =>
      `<tr><td>${escapeHtml(r[0])}</td><td><b>${escapeHtml(String(r[1]))}</b></td></tr>`).join('') + `</table>`
    + `<div class="hint">Stand: vor ${WEATHER.age} s (Meldezeit ${escapeHtml(d.time || '-')}), Ort ${d.lat} / ${d.lon}</div>`;
}

// ---------------- Broker-Modal ----------------
function openBrokerModal(){
  document.getElementById('brokerError').style.display='none';
  renderBrokerTable();
  document.getElementById('brokerModal').classList.add('show');
}
function closeBrokerModal(){ document.getElementById('brokerModal').classList.remove('show'); }
function renderBrokerTable(){
  const tbody = document.querySelector('#brokerTable tbody');
  tbody.innerHTML = STATE.brokers.map(b => `
    <tr><td>${escapeHtml(b.name)}</td><td>${escapeHtml(b.host)}</td><td>${escapeHtml(b.port)}</td>
    <td><span class="btn-mini" onclick="deleteBroker('${b.id}')" style="color:var(--danger);">Loeschen</span></td></tr>
  `).join('') || `<tr><td colspan="4" style="color:var(--text-dim);">Noch keine Broker angelegt.</td></tr>`;
}
function submitBroker(){
  const errEl = document.getElementById('brokerError');
  const name = document.getElementById('b_name').value.trim();
  const host = document.getElementById('b_host').value.trim();
  if (!name || !host){ errEl.textContent='Name und Host/IP sind erforderlich.'; errEl.style.display='block'; return; }
  STATE.brokers.push({
    id: 'broker_' + Math.random().toString(16).slice(2,10), name, host,
    port: parseInt(document.getElementById('b_port').value)||1883,
    username: document.getElementById('b_user').value.trim(),
    password: document.getElementById('b_pass').value,
    tls: document.getElementById('b_tls').checked
  });
  document.getElementById('b_name').value=''; document.getElementById('b_host').value='';
  document.getElementById('b_port').value=1883; document.getElementById('b_user').value='';
  document.getElementById('b_pass').value=''; document.getElementById('b_tls').checked=false;
  renderBrokerTable();
  scheduleSave();
  toast('Broker hinzugefuegt.');
}
function deleteBroker(id){
  const inUse = STATE.nodes.some(n => n.broker_id === id);
  if (inUse){ toast('Dieser Broker wird noch von mindestens einem Block verwendet.', false); return; }
  if (!confirm('Diesen Broker wirklich loeschen?')) return;
  STATE.brokers = STATE.brokers.filter(b => b.id !== id);
  renderBrokerTable();
  scheduleSave();
  toast('Broker geloescht.');
}

loadVersion();
loadConfig();
setInterval(pollLog, 2000);
pollTrace();
setInterval(pollTrace, 350);
</script>
</body>
</html>
"""


# --------------------------------------------------------------------------
# Start
# --------------------------------------------------------------------------
def main():
    cfg = load_config()
    try:
        ENGINE.rebuild(cfg)
    except Exception as exc:  # noqa: BLE001
        print(f" [WARNUNG] MQTT-Engine konnte nicht gestartet werden: {exc}")
    ENGINE.start_weather_poller()
    host = cfg["server"].get("host", "0.0.0.0")
    port = int(cfg["server"].get("port", 8020))
    print("=" * 64)
    print(f" MQTT-ABLAUFPLANER  v{APP_VERSION}")
    print("=" * 64)
    print(f" Lokal:          http://127.0.0.1:{port}")
    print(f" Konfiguration:  {CONFIG_PATH}")
    if not MQTT_AVAILABLE:
        print(" [WARNUNG] paho-mqtt ist nicht installiert - MQTT-Funktionen sind deaktiviert.")
    print(" Zum Beenden dieses Fenster schliessen oder STRG+C druecken.")
    print("=" * 64)
    app.run(host=host, port=port, debug=False, threaded=True)


if __name__ == "__main__":
    main()
