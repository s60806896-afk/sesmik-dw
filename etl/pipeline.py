"""
ETL Data Warehouse Seismisitas & Mitigasi Risiko Bencana (Indonesia)

Alur:  EXTRACT (API USGS + BMKG)  ->  STAGING  ->  TRANSFORM  ->  LOAD (star schema)
       -> KORELASI antar-sumber -> EXPORT CSV (data mart)

Pemakaian lokal:
    python etl/pipeline.py --days 7
    python etl/pipeline.py --days 30 --min-mag 3.0
"""
import argparse
import csv
import hashlib
import json
import logging
import math
import re
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parent.parent
DB_PATH = ROOT / "data" / "warehouse.db"
SCHEMA_PATH = ROOT / "sql" / "schema.sql"
EXPORT_DIR = ROOT / "data" / "export"

USGS_URL = "https://earthquake.usgs.gov/fdsnws/event/1/query"
BMKG_URLS = {
    "autogempa": "https://data.bmkg.go.id/DataMKG/TEWS/autogempa.json",
    "gempaterkini": "https://data.bmkg.go.id/DataMKG/TEWS/gempaterkini.json",
    "gempadirasakan": "https://data.bmkg.go.id/DataMKG/TEWS/gempadirasakan.json",
}
# Kotak batas wilayah Indonesia (dipakai sebagai filter query USGS)
BBOX = {"minlatitude": -11.5, "maxlatitude": 6.5, "minlongitude": 94.5, "maxlongitude": 141.5}

WIB = timezone(timedelta(hours=7))
NAMA_BULAN = ["", "Januari", "Februari", "Maret", "April", "Mei", "Juni", "Juli",
              "Agustus", "September", "Oktober", "November", "Desember"]
NAMA_HARI = ["", "Senin", "Selasa", "Rabu", "Kamis", "Jumat", "Sabtu", "Minggu"]

# Parameter korelasi antar-sumber (kejadian yang sama di USGS & BMKG)
MAX_SELISIH_DETIK = 90
MAX_SELISIH_KM = 150

log = logging.getLogger("etl")


# ---------------------------------------------------------------------
# UTIL
# ---------------------------------------------------------------------
def haversine_km(lat1, lon1, lat2, lon2):
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dphi = p2 - p1
    dlmb = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dlmb / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def http_get_json(url, params=None, retries=3, timeout=60):
    last = None
    for i in range(retries):
        try:
            resp = requests.get(url, params=params, timeout=timeout,
                                headers={"User-Agent": "seismik-dw-etl/1.0 (tugas kuliah)"})
            resp.raise_for_status()
            return resp.json()
        except Exception as exc:  # noqa: BLE001
            last = exc
            wait = 2 ** (i + 1)
            log.warning("GET %s gagal (%s), coba lagi %ss", url, exc, wait)
            time.sleep(wait)
    raise RuntimeError(f"Gagal mengambil {url}: {last}")


# ---------------------------------------------------------------------
# EXTRACT
# ---------------------------------------------------------------------
def extract_usgs(days, min_mag):
    end = datetime.now(timezone.utc)
    start = end - timedelta(days=days)
    params = {
        "format": "geojson",
        "starttime": start.strftime("%Y-%m-%dT%H:%M:%S"),
        "endtime": end.strftime("%Y-%m-%dT%H:%M:%S"),
        "minmagnitude": min_mag,
        "orderby": "time",
        "limit": 20000,
        **BBOX,
    }
    data = http_get_json(USGS_URL, params=params)
    return data.get("features", [])


def extract_bmkg():
    """Ambil 3 feed BMKG dan gabungkan (duplikat dibuang lewat event_id)."""
    items = []
    errors = []
    for nama, url in BMKG_URLS.items():
        try:
            data = http_get_json(url)
            gempa = data.get("Infogempa", {}).get("gempa", [])
            if isinstance(gempa, dict):  # autogempa = 1 objek
                gempa = [gempa]
            items.extend(gempa)
        except Exception as exc:  # noqa: BLE001
            errors.append(f"{nama}: {exc}")
            log.warning("Feed BMKG %s gagal: %s", nama, exc)
    if not items and errors:
        raise RuntimeError("; ".join(errors))
    return items


# ---------------------------------------------------------------------
# TRANSFORM
# ---------------------------------------------------------------------
def klasifikasi_zona(lat, lon):
    """Pemetaan kasar koordinat -> zona kepulauan (kotak batas, bukan batas administratif)."""
    if -6.2 <= lat <= 6.2 and 94.5 <= lon <= 106.2 and not (lat < -5.5 and lon > 105.3):
        return "SUM"
    if -9.2 <= lat <= -5.5 and 105.0 <= lon <= 114.6:
        return "JAW"
    if -11.5 <= lat <= -8.0 and 114.6 <= lon <= 127.5:
        return "BNT"
    if -9.5 <= lat <= 1.5 and 125.5 <= lon <= 132.5 and not (lat < -8.0):
        return "MAL"
    if ((-5.0 <= lat <= 1.5 and 131.0 <= lon <= 141.5) or (-9.5 <= lat <= 1.5 and 132.5 <= lon <= 141.5)):
        return "PAP"
    if -6.0 <= lat <= 2.0 and 118.5 <= lon <= 125.5:
        return "SUL"
    if -4.5 <= lat <= 5.0 and 108.5 <= lon <= 118.5:
        return "KAL"
    return "LNY"


def hitung_skor_risiko(mag, depth_km, tsunami, felt):
    """Skor 0-100: magnitudo x faktor kedalaman + bonus tsunami + bonus laporan dirasakan."""
    dasar = max(0.0, (mag - 2.0) / 6.0) * 100
    faktor = 1.0 if depth_km < 70 else (0.65 if depth_km < 300 else 0.35)
    bonus = (10.0 if tsunami else 0.0) + min(10.0, (felt or 0) / 50.0)
    return round(min(100.0, dasar * faktor + bonus), 1)


def transform_usgs(features):
    ok, tolak = [], 0
    for f in features:
        try:
            p = f["properties"]
            lon, lat, depth = f["geometry"]["coordinates"][:3]
            if p.get("mag") is None:
                raise ValueError("magnitudo kosong")
            rec = {
                "event_id": f"USGS-{f['id']}",
                "sumber": "USGS",
                "waktu_utc": datetime.fromtimestamp(p["time"] / 1000, tz=timezone.utc),
                "lintang": float(lat),
                "bujur": float(lon),
                "magnitudo": float(p["mag"]),
                "kedalaman_km": float(depth if depth is not None else 0.0),
                "lokasi_teks": p.get("place"),
                "tsunami_flag": int(p.get("tsunami") or 0),
                "jumlah_dirasakan": p.get("felt"),
            }
            if valid(rec):
                ok.append(rec)
            else:
                tolak += 1
        except Exception:  # noqa: BLE001
            tolak += 1
    return ok, tolak


def _angka(teks):
    m = re.search(r"-?\d+(?:\.\d+)?", str(teks))
    if not m:
        raise ValueError(f"bukan angka: {teks}")
    return float(m.group())


def transform_bmkg(items):
    ok, tolak, seen = [], 0, set()
    for it in items:
        try:
            lat_s, lon_s = str(it["Coordinates"]).split(",")
            waktu = datetime.fromisoformat(str(it["DateTime"]).replace("Z", "+00:00"))
            if waktu.tzinfo is None:
                waktu = waktu.replace(tzinfo=timezone.utc)
            potensi = str(it.get("Potensi", "")).lower()
            tsunami = 1 if ("berpotensi tsunami" in potensi and "tidak berpotensi" not in potensi) else 0
            kunci = f"{it['DateTime']}|{it['Coordinates']}|{it['Magnitude']}"
            eid = "BMKG-" + hashlib.sha1(kunci.encode()).hexdigest()[:12]
            if eid in seen:
                continue
            seen.add(eid)
            rec = {
                "event_id": eid,
                "sumber": "BMKG",
                "waktu_utc": waktu.astimezone(timezone.utc),
                "lintang": float(lat_s),
                "bujur": float(lon_s),
                "magnitudo": _angka(it["Magnitude"]),
                "kedalaman_km": _angka(it["Kedalaman"]),
                "lokasi_teks": it.get("Wilayah"),
                "tsunami_flag": tsunami,
                "jumlah_dirasakan": None,
                "_raw": it,
            }
            if valid(rec):
                ok.append(rec)
            else:
                tolak += 1
        except Exception:  # noqa: BLE001
            tolak += 1
    return ok, tolak


def valid(rec):
    return (-90 <= rec["lintang"] <= 90 and -180 <= rec["bujur"] <= 180
            and 0 <= rec["magnitudo"] <= 10 and 0 <= rec["kedalaman_km"] <= 1000)


# ---------------------------------------------------------------------
# LOAD
# ---------------------------------------------------------------------
def init_db(conn):
    conn.executescript(SCHEMA_PATH.read_text(encoding="utf-8"))
    conn.commit()


def upsert_dim_tanggal(conn, dt_wib):
    d = dt_wib.date()
    key = int(d.strftime("%Y%m%d"))
    iso = d.isocalendar()
    conn.execute(
        "INSERT OR IGNORE INTO dim_tanggal VALUES (?,?,?,?,?,?,?,?,?,?)",
        (key, d.isoformat(), d.year, (d.month - 1) // 3 + 1, d.month, NAMA_BULAN[d.month],
         iso[1], iso[2], NAMA_HARI[iso[2]], 1 if iso[2] >= 6 else 0),
    )
    return key


def muat_dimensi_lookup(conn):
    zona = {r[1]: r[0] for r in conn.execute("SELECT zona_key, kode_zona FROM dim_zona")}
    sumber = {r[1]: r[0] for r in conn.execute("SELECT sumber_key, kode_sumber FROM dim_sumber")}
    mag = conn.execute("SELECT kat_mag_key, mag_min, mag_max FROM dim_kategori_magnitudo").fetchall()
    ked = conn.execute("SELECT kedalaman_key, km_min, km_max FROM dim_kedalaman").fetchall()
    rsk = conn.execute("SELECT risiko_key, skor_min, skor_max FROM dim_tingkat_risiko").fetchall()
    return zona, sumber, mag, ked, rsk


def cari_key(rentang, nilai):
    for key, lo, hi in rentang:
        if lo <= nilai < hi:
            return key
    return rentang[-1][0]


def load_fakta(conn, records):
    zona, sumber, mag_r, ked_r, rsk_r = muat_dimensi_lookup(conn)
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    dimuat = 0
    for r in records:
        wib = r["waktu_utc"].astimezone(WIB)
        skor = hitung_skor_risiko(r["magnitudo"], r["kedalaman_km"], r["tsunami_flag"], r["jumlah_dirasakan"])
        conn.execute(
            """INSERT INTO fact_gempa
               (event_id,tanggal_key,sumber_key,zona_key,kat_mag_key,kedalaman_key,risiko_key,
                waktu_utc,jam_wib,magnitudo,kedalaman_km,lintang,bujur,tsunami_flag,
                jumlah_dirasakan,skor_risiko,lokasi_teks,diperbarui_pada)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
               ON CONFLICT(event_id) DO UPDATE SET
                 magnitudo=excluded.magnitudo, kedalaman_km=excluded.kedalaman_km,
                 lintang=excluded.lintang, bujur=excluded.bujur,
                 kat_mag_key=excluded.kat_mag_key, kedalaman_key=excluded.kedalaman_key,
                 risiko_key=excluded.risiko_key, skor_risiko=excluded.skor_risiko,
                 tsunami_flag=excluded.tsunami_flag, jumlah_dirasakan=excluded.jumlah_dirasakan,
                 diperbarui_pada=excluded.diperbarui_pada""",
            (r["event_id"], upsert_dim_tanggal(conn, wib), sumber[r["sumber"]],
             zona[klasifikasi_zona(r["lintang"], r["bujur"])],
             cari_key(mag_r, r["magnitudo"]), cari_key(ked_r, r["kedalaman_km"]),
             cari_key(rsk_r, skor), r["waktu_utc"].isoformat(timespec="seconds"), wib.hour,
             r["magnitudo"], r["kedalaman_km"], r["lintang"], r["bujur"], r["tsunami_flag"],
             r["jumlah_dirasakan"], skor, r["lokasi_teks"], now),
        )
        dimuat += 1
    return dimuat


def simpan_staging(conn, sumber, pasangan):
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    for event_id, payload in pasangan:
        conn.execute(
            """INSERT INTO stg_gempa_raw (sumber,event_id,payload,diambil_pada) VALUES (?,?,?,?)
               ON CONFLICT(sumber,event_id) DO UPDATE SET payload=excluded.payload, diambil_pada=excluded.diambil_pada""",
            (sumber, event_id, json.dumps(payload, ensure_ascii=False), now),
        )


def bangun_korelasi(conn):
    """Cocokkan kejadian USGS vs BMKG: selisih waktu <= 90 dtk dan jarak <= 150 km."""
    conn.execute("DELETE FROM fact_korelasi_sumber")
    rows = conn.execute(
        "SELECT event_id, waktu_utc, lintang, bujur, magnitudo, kedalaman_km, sumber_key FROM fact_gempa"
    ).fetchall()
    usgs = [r for r in rows if r[6] == 1]
    bmkg = [r for r in rows if r[6] == 2]
    n = 0
    for b in bmkg:
        tb = datetime.fromisoformat(b[1])
        terbaik = None
        for u in usgs:
            dt = (tb - datetime.fromisoformat(u[1])).total_seconds()
            if abs(dt) > MAX_SELISIH_DETIK:
                continue
            km = haversine_km(b[2], b[3], u[2], u[3])
            if km > MAX_SELISIH_KM:
                continue
            if terbaik is None or km < terbaik[1]:
                terbaik = (u, km, dt)
        if terbaik:
            u, km, dt = terbaik
            conn.execute(
                "INSERT OR REPLACE INTO fact_korelasi_sumber VALUES (?,?,?,?,?,?)",
                (u[0], b[0], dt, round(km, 1), round(b[4] - u[4], 2), round(b[5] - u[5], 1)),
            )
            n += 1
    return n


def export_csv(conn):
    EXPORT_DIR.mkdir(parents=True, exist_ok=True)
    views = ["v_ringkasan_harian", "v_tren_bulanan", "v_hotspot_zona", "v_prioritas_mitigasi",
             "v_distribusi_magnitudo_kedalaman", "v_validasi_antar_sumber"]
    for v in views:
        cur = conn.execute(f"SELECT * FROM {v}")
        with open(EXPORT_DIR / f"{v}.csv", "w", newline="", encoding="utf-8") as fh:
            w = csv.writer(fh)
            w.writerow([c[0] for c in cur.description])
            w.writerows(cur.fetchall())


def catat_log(conn, mulai, sumber, diekstrak, ditolak, dimuat, status, pesan=None):
    conn.execute(
        "INSERT INTO etl_log (mulai,selesai,sumber,diekstrak,ditolak,dimuat,status,pesan) VALUES (?,?,?,?,?,?,?,?)",
        (mulai, datetime.now(timezone.utc).isoformat(timespec="seconds"), sumber,
         diekstrak, ditolak, dimuat, status, pesan),
    )


# ---------------------------------------------------------------------
# ORKESTRASI
# ---------------------------------------------------------------------
def proses_sumber(conn, nama, extract_fn, transform_fn, stg_fn):
    mulai = datetime.now(timezone.utc).isoformat(timespec="seconds")
    try:
        mentah = extract_fn()
        rec, tolak = transform_fn(mentah)
        simpan_staging(conn, nama, stg_fn(mentah, rec))
        dimuat = load_fakta(conn, rec)
        catat_log(conn, mulai, nama, len(mentah), tolak, dimuat, "SUKSES")
        conn.commit()
        log.info("%s: ekstrak=%d tolak=%d muat=%d", nama, len(mentah), tolak, dimuat)
        return True
    except Exception as exc:  # noqa: BLE001
        conn.rollback()
        catat_log(conn, mulai, nama, 0, 0, 0, "GAGAL", str(exc)[:500])
        conn.commit()
        log.error("%s GAGAL: %s", nama, exc)
        return False


def main(argv=None):
    ap = argparse.ArgumentParser(description="ETL seismisitas USGS + BMKG")
    ap.add_argument("--days", type=int, default=7, help="rentang hari ke belakang untuk USGS")
    ap.add_argument("--min-mag", type=float, default=2.5, help="magnitudo minimum USGS")
    ap.add_argument("--db", default=str(DB_PATH))
    args = ap.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    Path(args.db).parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(args.db)
    init_db(conn)

    ok_usgs = proses_sumber(
        conn, "USGS",
        lambda: extract_usgs(args.days, args.min_mag),
        transform_usgs,
        lambda mentah, rec: [(f"USGS-{f['id']}", f) for f in mentah],
    )
    ok_bmkg = proses_sumber(
        conn, "BMKG",
        extract_bmkg,
        transform_bmkg,
        lambda mentah, rec: [(r["event_id"], r["_raw"]) for r in rec],
    )

    pasangan = bangun_korelasi(conn)
    conn.commit()
    export_csv(conn)
    log.info("Korelasi USGS-BMKG: %d pasangan kejadian", pasangan)
    conn.close()

    if not (ok_usgs or ok_bmkg):
        log.error("Kedua sumber gagal.")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
