# Data Warehouse Seismisitas dan Mitigasi Risiko Bencana
**Berbasis API USGS/BMKG dengan Otomatisasi ETL Python dan GitHub Actions**

Mata kuliah: Penambangan dan Pengolahan Data | UTS Ganjil 2026-2027
Nama / NIM: ______________________

> Catatan: dokumen ini kerangka. Tulis ulang dengan kalimatmu sendiri (paraphrase)
> dan sesuaikan angka/hasil dengan data yang benar-benar kamu jalankan.

---

## 1. Penentuan Industri
- **Industri:** Kebencanaan (manajemen risiko bencana geologi), fokus gempa bumi di Indonesia.
- **Pengguna data:** BPBD, tim analis mitigasi, perencana tata ruang, akademisi.
- **Alasan:** Indonesia berada di jalur Cincin Api Pasifik; keputusan mitigasi butuh data
  historis terintegrasi dari beberapa lembaga, bukan satu sumber saja.

## 2. Spesifikasi Proses Bisnis
| Tahap | Aktivitas | Sumber / Keluaran |
|---|---|---|
| 1. Pemantauan | Lembaga geofisika mencatat gempa dari jaringan seismograf | API USGS (global) dan API BMKG (nasional) |
| 2. Integrasi | Data dua lembaga digabung dan distandarkan | Tabel fakta gempa terpadu |
| 3. Penilaian risiko | Tiap kejadian diberi skor risiko 0-100 | Tingkat risiko Rendah sampai Sangat Tinggi |
| 4. Validasi silang | Kejadian sama di USGS & BMKG dipasangkan, selisih diukur | Tabel korelasi sumber |
| 5. Keputusan mitigasi | Analis memantau hotspot zona dan daftar prioritas | View/CSV data mart + rekomendasi tindakan |

Pertanyaan bisnis yang dijawab DW:
1. Zona mana yang paling sering dan paling berisiko diguncang gempa?
2. Bagaimana tren jumlah dan kekuatan gempa per hari/bulan?
3. Kejadian mana yang perlu tindakan mitigasi prioritas?
4. Seberapa konsisten pencatatan magnitudo USGS vs BMKG?
5. Pada jam berapa gempa paling sering terjadi (WIB)?

## 3. Sumber Data (BUKAN OLTP)
| Sumber | Jenis | Format | Endpoint |
|---|---|---|---|
| USGS FDSN Event | API publik eksternal | GeoJSON | `earthquake.usgs.gov/fdsnws/event/1/query` |
| BMKG Data Gempabumi Terbuka | API publik eksternal | JSON | `data.bmkg.go.id/DataMKG/TEWS/` (autogempa, gempaterkini, gempadirasakan) |

Keduanya adalah data eksternal yang dipublikasikan lembaga, bukan basis data transaksi
operasional (OLTP) milik sendiri.

## 4. Rancangan Data Warehouse (Star Schema)
```
                      dim_tanggal
                          |
 dim_sumber ---- fact_gempa ---- dim_zona
                  /    |    \
 dim_kategori_magnitudo | dim_kedalaman
                        |
                dim_tingkat_risiko

 fact_korelasi_sumber  (pasangan USGS-BMKG dari fact_gempa)
 stg_gempa_raw         (staging JSON mentah)
 etl_log               (audit proses)
```
- **Grain fakta:** satu baris = satu kejadian gempa dari satu sumber.
- **Measure:** magnitudo, kedalaman_km, skor_risiko, tsunami_flag, jumlah_dirasakan.
- **Skor risiko:** `(mag-2)/6 x 100 x faktor_kedalaman + bonus_tsunami(10) + bonus_dirasakan(maks 10)`;
  faktor kedalaman 1.0 (<70 km), 0.65 (<300 km), 0.35 (lebih dalam).
  Ini model sederhana buatan sendiri untuk keperluan akademis, bukan standar resmi BMKG/USGS.

## 5. Proses ETL
1. **Extract:** USGS (parameter waktu, magnitudo minimum, kotak batas Indonesia); BMKG (3 feed JSON).
   Ada retry dan penanganan kegagalan per sumber.
2. **Staging:** JSON mentah disimpan di `stg_gempa_raw`.
3. **Transform:** pembersihan dan validasi (magnitudo kosong, koordinat/kedalaman tidak wajar ditolak),
   standarisasi waktu ke UTC dan WIB, klasifikasi zona kepulauan, kategori magnitudo/kedalaman,
   skor risiko, pembuatan id unik BMKG (hash).
4. **Load:** upsert ke dimensi dan fakta (idempoten: dijalankan berulang tidak menggandakan data).
5. **Korelasi:** pencocokan kejadian USGS-BMKG (selisih waktu <= 90 detik, jarak <= 150 km).
6. **Export:** view dimuat ke CSV di `data/export/`.

## 6. Otomatisasi (GitHub Actions)
`.github/workflows/etl.yml`: jadwal cron tiap 6 jam + tombol manual. Langkah: checkout,
setup Python, install dependency, unit test, jalankan ETL, upload artifact, commit
`warehouse.db` dan CSV kembali ke repo.

## 7. Pembeda Spesifik
1. Dua sumber lintas lembaga (internasional + nasional) dengan validasi silang.
2. Skor risiko dan rekomendasi mitigasi per tingkat (bukan sekadar menampung data).
3. Zona kepulauan Indonesia dan jam kejadian WIB.
4. Staging mentah + log ETL untuk audit, serta unit test sebagai gerbang sebelum ETL.

## 8. Hasil (isi setelah workflow berhasil jalan)
- Jumlah baris `fact_gempa`: ____
- Screenshot: tab Actions hijau, isi `warehouse.db`, hasil query hotspot, CSV export.
- Analisis singkat (2-3 paragraf): zona teratas, tren, bias magnitudo USGS vs BMKG.

## 9. Keterbatasan
- Zona memakai kotak batas kasar, bukan batas administratif.
- BMKG hanya menyediakan 15 data terakhir per feed, jadi riwayat BMKG menumpuk seiring ETL berjalan terjadwal.
- Skor risiko belum memperhitungkan kepadatan penduduk atau kondisi bangunan.
