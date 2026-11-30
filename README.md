# Seismik DW — Data Warehouse Seismisitas & Mitigasi Risiko Bencana

ETL Python otomatis (GitHub Actions) dari API USGS dan BMKG ke data warehouse SQLite (star schema).

## Struktur
- `etl/pipeline.py` — skrip ETL (extract, transform, load, korelasi, export)
- `sql/schema.sql` — DDL staging, dimensi, fakta, view analitik
- `sql/query_analitik.sql` — contoh query untuk laporan
- `tests/` — unit test offline
- `.github/workflows/etl.yml` — otomatisasi tiap 6 jam
- `data/warehouse.db` — hasil DW (dibuat otomatis); `data/export/*.csv` — data mart
- `docs/LAPORAN_SPESIFIKASI.md` — kerangka laporan

## Jalankan lokal
```
pip install -r requirements.txt
python -m unittest discover -s tests -v
python etl/pipeline.py --days 7
```
Lalu buka `data/warehouse.db` dengan DB Browser for SQLite.

Data milik USGS dan BMKG; sebutkan sumber saat dipakai.
