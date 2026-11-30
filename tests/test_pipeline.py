import sqlite3
import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "etl"))
import pipeline as p  # noqa: E402

USGS_SAMPLE = [
    {"id": "us7000test1",
     "properties": {"mag": 5.4, "place": "30 km SW of Cianjur, Indonesia", "time": 1795000000000,
                    "tsunami": 0, "felt": 120},
     "geometry": {"coordinates": [107.1, -7.0, 10.0]}},
    {"id": "us7000test2",
     "properties": {"mag": None, "place": "rusak", "time": 1795000100000},
     "geometry": {"coordinates": [100.0, 0.0, 10.0]}},
]

# waktu BMKG sengaja dibuat ~20 detik dari USGS sample pertama
_t = datetime.fromtimestamp(1795000000 + 20, tz=timezone.utc).isoformat()
BMKG_SAMPLE = [
    {"DateTime": _t, "Coordinates": "-7.05,107.12", "Magnitude": "5.6",
     "Kedalaman": "12 km", "Wilayah": "Pusat gempa darat 28 km BaratDaya Cianjur",
     "Potensi": "Tidak berpotensi tsunami"},
    {"DateTime": "bukan-tanggal", "Coordinates": "x", "Magnitude": "abc", "Kedalaman": "?"},
]


class TestTransform(unittest.TestCase):
    def test_usgs(self):
        ok, tolak = p.transform_usgs(USGS_SAMPLE)
        self.assertEqual(len(ok), 1)
        self.assertEqual(tolak, 1)
        self.assertEqual(ok[0]["event_id"], "USGS-us7000test1")

    def test_bmkg(self):
        ok, tolak = p.transform_bmkg(BMKG_SAMPLE)
        self.assertEqual(len(ok), 1)
        self.assertEqual(tolak, 1)
        self.assertEqual(ok[0]["kedalaman_km"], 12.0)
        self.assertEqual(ok[0]["tsunami_flag"], 0)

    def test_skor_dan_zona(self):
        self.assertGreater(p.hitung_skor_risiko(7.0, 10, 1, 0), p.hitung_skor_risiko(7.0, 400, 1, 0))
        self.assertEqual(p.klasifikasi_zona(-7.0, 107.1), "JAW")
        self.assertEqual(p.klasifikasi_zona(3.5, 96.0), "SUM")
        self.assertEqual(p.klasifikasi_zona(-2.5, 140.0), "PAP")
        self.assertEqual(p.klasifikasi_zona(0.5, 120.0), "SUL")


class TestLoad(unittest.TestCase):
    def setUp(self):
        self.conn = sqlite3.connect(":memory:")
        p.init_db(self.conn)

    def test_load_idempoten_dan_korelasi(self):
        u, _ = p.transform_usgs(USGS_SAMPLE)
        b, _ = p.transform_bmkg(BMKG_SAMPLE)
        for _ in range(2):  # jalankan 2x -> tidak boleh dobel
            p.load_fakta(self.conn, u + b)
        n = self.conn.execute("SELECT COUNT(*) FROM fact_gempa").fetchone()[0]
        self.assertEqual(n, 2)
        self.assertEqual(p.bangun_korelasi(self.conn), 1)
        row = self.conn.execute("SELECT selisih_magnitudo FROM fact_korelasi_sumber").fetchone()
        self.assertAlmostEqual(row[0], 0.2, places=2)

    def test_view_bisa_dibaca(self):
        u, _ = p.transform_usgs(USGS_SAMPLE)
        p.load_fakta(self.conn, u)
        for v in ["v_ringkasan_harian", "v_hotspot_zona", "v_prioritas_mitigasi",
                  "v_tren_bulanan", "v_distribusi_magnitudo_kedalaman", "v_validasi_antar_sumber"]:
            self.conn.execute(f"SELECT * FROM {v}").fetchall()


if __name__ == "__main__":
    unittest.main()
