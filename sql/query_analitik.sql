-- Query analitik untuk ditunjukkan di laporan / demo (jalankan di DB Browser for SQLite)

-- 1. Hotspot zona: wilayah mana paling berisiko?
SELECT * FROM v_hotspot_zona;

-- 2. Tren harian 30 hari terakhir
SELECT * FROM v_ringkasan_harian ORDER BY tanggal DESC LIMIT 30;

-- 3. Daftar prioritas mitigasi (risiko Tinggi / Sangat Tinggi) + rekomendasi tindakan
SELECT tanggal, nama_zona, lokasi_teks, magnitudo, kedalaman_km, skor_risiko, nama_tingkat, rekomendasi_mitigasi
FROM v_prioritas_mitigasi LIMIT 20;

-- 4. Sebaran magnitudo x kedalaman
SELECT * FROM v_distribusi_magnitudo_kedalaman;

-- 5. Validasi silang: seberapa mirip pencatatan USGS dan BMKG?
SELECT * FROM v_validasi_antar_sumber;

-- 6. Pola jam kejadian (WIB)
SELECT jam_wib, COUNT(*) AS jumlah FROM fact_gempa GROUP BY jam_wib ORDER BY jam_wib;

-- 7. Gempa dangkal berkekuatan >= M5 per zona (paling merusak)
SELECT z.nama_zona, COUNT(*) AS jumlah
FROM fact_gempa f
JOIN dim_zona z ON z.zona_key = f.zona_key
JOIN dim_kedalaman d ON d.kedalaman_key = f.kedalaman_key
WHERE f.magnitudo >= 5 AND d.nama_kelas = 'Dangkal'
GROUP BY z.nama_zona ORDER BY jumlah DESC;

-- 8. Riwayat proses ETL
SELECT * FROM etl_log ORDER BY run_id DESC LIMIT 10;
