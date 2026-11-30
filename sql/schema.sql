-- =====================================================================
-- DATA WAREHOUSE SEISMISITAS & MITIGASI RISIKO BENCANA (INDONESIA)
-- Sumber data : API USGS (GeoJSON) + API terbuka BMKG (JSON)  -> BUKAN OLTP
-- DBMS        : SQLite (file tunggal: data/warehouse.db)
-- Model       : Star schema (1 fakta utama + 1 fakta korelasi, 5 dimensi)
-- =====================================================================
PRAGMA foreign_keys = ON;

-- ---------------------------------------------------------------------
-- 1. STAGING (data mentah apa adanya dari API, untuk audit / reprocess)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS stg_gempa_raw (
    stg_id        INTEGER PRIMARY KEY AUTOINCREMENT,
    sumber        TEXT NOT NULL,            -- 'USGS' / 'BMKG'
    event_id      TEXT NOT NULL,
    payload       TEXT NOT NULL,            -- JSON mentah
    diambil_pada  TEXT NOT NULL,            -- ISO timestamp UTC
    UNIQUE (sumber, event_id)
);

-- ---------------------------------------------------------------------
-- 2. DIMENSI
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_tanggal (
    tanggal_key   INTEGER PRIMARY KEY,      -- format YYYYMMDD (zona WIB)
    tanggal       TEXT NOT NULL,            -- YYYY-MM-DD
    tahun         INTEGER NOT NULL,
    kuartal       INTEGER NOT NULL,
    bulan         INTEGER NOT NULL,
    nama_bulan    TEXT NOT NULL,
    minggu_ke     INTEGER NOT NULL,
    hari_ke       INTEGER NOT NULL,         -- 1=Senin ... 7=Minggu
    nama_hari     TEXT NOT NULL,
    is_akhir_pekan INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_sumber (
    sumber_key    INTEGER PRIMARY KEY,
    kode_sumber   TEXT NOT NULL UNIQUE,
    nama_lembaga  TEXT NOT NULL,
    negara        TEXT NOT NULL,
    jenis_data    TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_zona (
    zona_key      INTEGER PRIMARY KEY,
    kode_zona     TEXT NOT NULL UNIQUE,
    nama_zona     TEXT NOT NULL,
    keterangan    TEXT
);

CREATE TABLE IF NOT EXISTS dim_kategori_magnitudo (
    kat_mag_key   INTEGER PRIMARY KEY,
    nama_kategori TEXT NOT NULL,
    mag_min       REAL NOT NULL,            -- inklusif
    mag_max       REAL NOT NULL,            -- eksklusif
    deskripsi     TEXT
);

CREATE TABLE IF NOT EXISTS dim_kedalaman (
    kedalaman_key INTEGER PRIMARY KEY,
    nama_kelas    TEXT NOT NULL,
    km_min        REAL NOT NULL,            -- inklusif
    km_max        REAL NOT NULL,            -- eksklusif
    deskripsi     TEXT
);

CREATE TABLE IF NOT EXISTS dim_tingkat_risiko (
    risiko_key    INTEGER PRIMARY KEY,
    nama_tingkat  TEXT NOT NULL,
    skor_min      REAL NOT NULL,            -- inklusif
    skor_max      REAL NOT NULL,            -- eksklusif
    rekomendasi_mitigasi TEXT NOT NULL
);

-- ---------------------------------------------------------------------
-- 3. FAKTA
-- ---------------------------------------------------------------------
-- Grain: 1 baris = 1 kejadian gempa dari 1 sumber
CREATE TABLE IF NOT EXISTS fact_gempa (
    event_id          TEXT PRIMARY KEY,     -- id unik kejadian (prefiks sumber)
    tanggal_key       INTEGER NOT NULL REFERENCES dim_tanggal(tanggal_key),
    sumber_key        INTEGER NOT NULL REFERENCES dim_sumber(sumber_key),
    zona_key          INTEGER NOT NULL REFERENCES dim_zona(zona_key),
    kat_mag_key       INTEGER NOT NULL REFERENCES dim_kategori_magnitudo(kat_mag_key),
    kedalaman_key     INTEGER NOT NULL REFERENCES dim_kedalaman(kedalaman_key),
    risiko_key        INTEGER NOT NULL REFERENCES dim_tingkat_risiko(risiko_key),
    waktu_utc         TEXT NOT NULL,
    jam_wib           INTEGER NOT NULL,
    magnitudo         REAL NOT NULL,        -- measure
    kedalaman_km      REAL NOT NULL,        -- measure
    lintang           REAL NOT NULL,
    bujur             REAL NOT NULL,
    tsunami_flag      INTEGER NOT NULL DEFAULT 0,
    jumlah_dirasakan  INTEGER,              -- laporan "Did You Feel It" (USGS)
    skor_risiko       REAL NOT NULL,        -- measure turunan (0-100)
    lokasi_teks       TEXT,
    diperbarui_pada   TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_fact_tanggal ON fact_gempa(tanggal_key);
CREATE INDEX IF NOT EXISTS ix_fact_zona    ON fact_gempa(zona_key);
CREATE INDEX IF NOT EXISTS ix_fact_risiko  ON fact_gempa(risiko_key);

-- Fakta pembanding: kejadian yang sama tercatat di USGS dan BMKG
CREATE TABLE IF NOT EXISTS fact_korelasi_sumber (
    usgs_event_id     TEXT NOT NULL REFERENCES fact_gempa(event_id),
    bmkg_event_id     TEXT NOT NULL REFERENCES fact_gempa(event_id),
    selisih_detik     REAL NOT NULL,
    selisih_km        REAL NOT NULL,
    selisih_magnitudo REAL NOT NULL,        -- BMKG - USGS
    selisih_kedalaman REAL NOT NULL,        -- BMKG - USGS (km)
    PRIMARY KEY (usgs_event_id, bmkg_event_id)
);

-- ---------------------------------------------------------------------
-- 4. LOG ETL
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS etl_log (
    run_id      INTEGER PRIMARY KEY AUTOINCREMENT,
    mulai       TEXT NOT NULL,
    selesai     TEXT,
    sumber      TEXT NOT NULL,
    diekstrak   INTEGER NOT NULL DEFAULT 0,
    ditolak     INTEGER NOT NULL DEFAULT 0,
    dimuat      INTEGER NOT NULL DEFAULT 0,
    status      TEXT NOT NULL,              -- SUKSES / GAGAL
    pesan       TEXT
);

-- ---------------------------------------------------------------------
-- 5. DATA SEED DIMENSI STATIS
-- ---------------------------------------------------------------------
INSERT OR IGNORE INTO dim_sumber VALUES
 (1,'USGS','United States Geological Survey','Amerika Serikat','Katalog global (GeoJSON)'),
 (2,'BMKG','Badan Meteorologi Klimatologi dan Geofisika','Indonesia','Gempa M5.0+ & dirasakan (JSON)');

INSERT OR IGNORE INTO dim_zona VALUES
 (1,'SUM','Sumatera','Sumatera dan pulau sekitar (Nias, Mentawai, Simeulue)'),
 (2,'JAW','Jawa','Pulau Jawa dan Madura'),
 (3,'BNT','Bali & Nusa Tenggara','Bali, NTB, NTT, Timor'),
 (4,'KAL','Kalimantan','Pulau Kalimantan'),
 (5,'SUL','Sulawesi','Pulau Sulawesi dan sekitar'),
 (6,'MAL','Maluku','Maluku dan Maluku Utara'),
 (7,'PAP','Papua','Papua dan Papua Barat'),
 (8,'LNY','Perairan & Luar Wilayah','Laut lepas / di luar kotak batas 7 zona');

INSERT OR IGNORE INTO dim_kategori_magnitudo VALUES
 (1,'Mikro',     0.0, 3.0,'Umumnya tidak dirasakan'),
 (2,'Minor',     3.0, 4.0,'Sering dirasakan, jarang merusak'),
 (3,'Ringan',    4.0, 5.0,'Getaran jelas, kerusakan kecil'),
 (4,'Sedang',    5.0, 6.0,'Dapat merusak bangunan lemah'),
 (5,'Kuat',      6.0, 7.0,'Merusak area luas'),
 (6,'Besar',     7.0, 8.0,'Kerusakan serius'),
 (7,'Dahsyat',   8.0,99.0,'Kerusakan masif, potensi tsunami');

INSERT OR IGNORE INTO dim_kedalaman VALUES
 (1,'Dangkal',    0,  70,'< 70 km, paling merusak di permukaan'),
 (2,'Menengah',  70, 300,'70-300 km'),
 (3,'Dalam',    300,1000,'> 300 km, dampak permukaan kecil');

INSERT OR IGNORE INTO dim_tingkat_risiko VALUES
 (1,'Rendah',        0, 20,'Pemantauan rutin; tidak perlu tindakan khusus.'),
 (2,'Sedang',       20, 40,'Informasikan ke BPBD setempat; cek kesiapan jalur evakuasi.'),
 (3,'Tinggi',       40, 60,'Siaga: aktifkan posko, inspeksi bangunan & infrastruktur vital, sebarkan peringatan ke masyarakat.'),
 (4,'Sangat Tinggi',60,101,'Darurat: aktifkan tanggap darurat, evakuasi area pesisir bila berpotensi tsunami, kerahkan tim SAR.');

-- ---------------------------------------------------------------------
-- 6. VIEW ANALITIK (data mart untuk pengambil keputusan mitigasi)
-- ---------------------------------------------------------------------
DROP VIEW IF EXISTS v_ringkasan_harian;
CREATE VIEW v_ringkasan_harian AS
SELECT t.tanggal,
       COUNT(*)                          AS jumlah_gempa,
       ROUND(AVG(f.magnitudo),2)         AS rata_magnitudo,
       MAX(f.magnitudo)                  AS magnitudo_maks,
       SUM(CASE WHEN r.nama_tingkat IN ('Tinggi','Sangat Tinggi') THEN 1 ELSE 0 END) AS jumlah_risiko_tinggi
FROM fact_gempa f
JOIN dim_tanggal t        ON t.tanggal_key = f.tanggal_key
JOIN dim_tingkat_risiko r ON r.risiko_key  = f.risiko_key
GROUP BY t.tanggal
ORDER BY t.tanggal;

DROP VIEW IF EXISTS v_tren_bulanan;
CREATE VIEW v_tren_bulanan AS
SELECT t.tahun, t.bulan, t.nama_bulan,
       COUNT(*)                  AS jumlah_gempa,
       ROUND(AVG(f.magnitudo),2) AS rata_magnitudo,
       ROUND(AVG(f.skor_risiko),1) AS rata_skor_risiko
FROM fact_gempa f JOIN dim_tanggal t ON t.tanggal_key = f.tanggal_key
GROUP BY t.tahun, t.bulan, t.nama_bulan
ORDER BY t.tahun, t.bulan;

DROP VIEW IF EXISTS v_hotspot_zona;
CREATE VIEW v_hotspot_zona AS
SELECT z.nama_zona,
       COUNT(*)                    AS jumlah_gempa,
       ROUND(AVG(f.magnitudo),2)   AS rata_magnitudo,
       MAX(f.magnitudo)            AS magnitudo_maks,
       ROUND(AVG(f.skor_risiko),1) AS rata_skor_risiko,
       SUM(f.tsunami_flag)         AS jumlah_potensi_tsunami
FROM fact_gempa f JOIN dim_zona z ON z.zona_key = f.zona_key
GROUP BY z.nama_zona
ORDER BY rata_skor_risiko DESC;

DROP VIEW IF EXISTS v_prioritas_mitigasi;
CREATE VIEW v_prioritas_mitigasi AS
SELECT f.event_id, t.tanggal, f.jam_wib, z.nama_zona, f.lokasi_teks,
       f.magnitudo, f.kedalaman_km, f.skor_risiko,
       r.nama_tingkat, r.rekomendasi_mitigasi
FROM fact_gempa f
JOIN dim_tanggal t        ON t.tanggal_key = f.tanggal_key
JOIN dim_zona z           ON z.zona_key    = f.zona_key
JOIN dim_tingkat_risiko r ON r.risiko_key  = f.risiko_key
WHERE r.nama_tingkat IN ('Tinggi','Sangat Tinggi')
ORDER BY f.skor_risiko DESC, t.tanggal DESC;

DROP VIEW IF EXISTS v_distribusi_magnitudo_kedalaman;
CREATE VIEW v_distribusi_magnitudo_kedalaman AS
SELECT k.nama_kategori AS kategori_magnitudo,
       d.nama_kelas    AS kelas_kedalaman,
       COUNT(*)        AS jumlah_gempa
FROM fact_gempa f
JOIN dim_kategori_magnitudo k ON k.kat_mag_key  = f.kat_mag_key
JOIN dim_kedalaman d          ON d.kedalaman_key = f.kedalaman_key
GROUP BY k.nama_kategori, d.nama_kelas
ORDER BY k.kat_mag_key, d.kedalaman_key;

DROP VIEW IF EXISTS v_validasi_antar_sumber;
CREATE VIEW v_validasi_antar_sumber AS
SELECT COUNT(*)                              AS jumlah_pasangan_kejadian,
       ROUND(AVG(ABS(selisih_detik)),1)      AS rata_selisih_detik,
       ROUND(AVG(selisih_km),1)              AS rata_selisih_km,
       ROUND(AVG(selisih_magnitudo),2)       AS bias_magnitudo_bmkg_vs_usgs,
       ROUND(AVG(ABS(selisih_magnitudo)),2)  AS rata_abs_selisih_magnitudo
FROM fact_korelasi_sumber;
