# Prototipe Rekonstruksi Sesi & Keranjang E-Commerce Berbasis Redis

Prototipe *key-value store* menggunakan **Redis 7** untuk merekonstruksi status sesi, riwayat produk dilihat (`view`), isi dan nilai keranjang (`cart` & `remove_from_cart`), serta transaksi pembelian (`purchase`) dari dataset publik *REES46 eCommerce Events History in Cosmetics Shop*.

## Fitur Utama

- **Seleksi Subset Deterministik & Traceable** (`scripts/select_subset.py`): Memilih 1 hari penuh (`2019-10-01 UTC`, `142.414` baris) dari berkas tunggal `2019-Oct.csv` (`4.102.283` baris) dengan manifes SHA-256 dan pelacakan `source_file` + `source_row`.
- **Idempotensi & Out-of-Order Replay** (`src/redis_store.py`, `src/reconstructor.py`): Menggunakan `source_event_id = "<source_file>:<source_row>"` dalam Redis `Set` (`session:<id>:processed`) dan `Hash` (`session:<id>:event_log`) sehingga replay duplikat tidak menggandakan item dan event yang datang tidak berurutan tetap menghasilkan state akhir yang identik sesuai urutan `(event_epoch_ms, source_row)`.
- **Penanganan Anomali Data Nyata**:
  - Baris dengan `user_session` kosong (`6` baris pada `2019-10-01`) dicatat sebagai metrik audit tanpa membuat ID fiktif.
  - `remove_from_cart` tanpa `cart` sebelumnya (*orphan remove*, `18.549` event) ditahan agar kuantitas tidak negatif (`orphan_remove_count`).
  - Harga negatif (`1` event: `-23.81`) ditandai (`invalid_price_count`) dan dikecualikan dari penjumlahan nilai keranjang.
- **Kebijakan TTL Simulasi**: Setiap key sesi/keranjang diberi `TTL` terkonfigurasi (`SESSION_TTL_SECONDS`, default `3600` detik) sebagai parameter kebijakan *cache* aplikasi.
- **Analitik & Rekonsiliasi 100%**: Menyediakan metrik agregat di Redis, CLI interaktif (`src/cli.py`), uji skenario berbasis event sumber (`tests/test_scenarios.py`), rekonsiliasi 100% terhadap ground truth (`scripts/reconcile.py`), serta uji beban multi-konkurensi (`scripts/load_test.py`).

> **Catatan Ruang Lingkup Data**: Fitur yang tidak tersedia pada dataset sumber (kode promo, batas penggunaan kupon, kredensial/login, percobaan login, alamat IP) **dihapus** dan tidak diisi dengan data rekaan.

## Struktur Direktori

```text
.
├── docker-compose.yml            # Layanan Redis 7 (AOF + RDB)
├── requirements.txt              # Dependensi Python
├── README.md                     # Panduan penggunaan proyek
├── docs/
│   └── LAPORAN.md                # Laporan teknis lengkap & hasil eksperimen
├── src/
│   ├── config.py                 # Konfigurasi Redis & parameter TTL simulasi
│   ├── models.py                 # Model data EcommerceEvent, CartItem, SessionState
│   ├── loader.py                 # Pembaca CSV + pelacakan source_event_id
│   ├── reconstructor.py          # Mesin rekonstruksi deterministik (pure Python)
│   ├── redis_store.py            # Penyimpanan Redis, idempotensi, TTL, analitik
│   ├── analytics.py              # Perhitungan analitik ground-truth
│   └── cli.py                    # Antarmuka CLI untuk impor, query sesi/user, TTL
├── scripts/
│   ├── download_dataset.py       # Verifikasi berkas lokal & opsi unduh Kaggle
│   ├── inspect_dataset.py        # Audit skema, null, event type, rentang waktu
│   ├── select_subset.py          # Ekstraksi subset 2019-10-01 + manifes JSON
│   ├── run_pipeline.py           # Impor penuh + uji replay idempoten
│   ├── reconcile.py              # Rekonsiliasi 100% Redis vs ground truth CSV
│   └── load_test.py              # Benchmark konkurensi (1, 4, 8, 16) + grafik PNG
├── tests/
│   └── test_scenarios.py         # 8 skenario uji fungsional berbasis event sumber
├── data/
│   ├── 2019-10-01_subset.csv     # Subset hasil seleksi (142.414 baris)
│   └── 2019-10-01_manifest.json  # Metadata & SHA-256 subset
└── results/
    ├── dataset_inspection.json
    ├── pipeline_report.json
    ├── reconciliation_report.json
    ├── load_test_results.json
    ├── load_test_charts.png
    └── analytics_charts.png
```

## Cara Menjalankan

### 1. Menjalankan Redis 7 via Docker

Pilih **salah satu** cara berikut (jika kontainer bernama `redis-ecommerce` sudah ada sebelumnya, hapus dulu dengan `docker rm -f redis-ecommerce`):

```bash
docker compose up -d
```

Atau secara langsung tanpa Compose:

```bash
docker run -d --name redis-ecommerce -p 6379:6379 redis:7-alpine redis-server --appendonly yes
```

### 2. Memasang Dependensi Python

```bash
pip install -r requirements.txt
```

### 3. Verifikasi & Inspeksi Dataset, lalu Seleksi Subset

```bash
python scripts/download_dataset.py --hash
python scripts/inspect_dataset.py
python scripts/select_subset.py
```

### 4. Impor Subset ke Redis & Uji Idempotensi

```bash
python scripts/run_pipeline.py --ttl 3600
```

### 5. Kueri CLI (Sesi, User, Analitik, Invalidasi TTL)

```bash
python -m src.cli session 29ecbc09-1104-4055-ac4e-7b4b498521b0
python -m src.cli user 555722419
python -m src.cli analytics --top 10
python -m src.cli refresh-ttl 29ecbc09-1104-4055-ac4e-7b4b498521b0 --ttl 1800
python -m src.cli invalidate 29ecbc09-1104-4055-ac4e-7b4b498521b0
```

### 6. Menjalankan Uji Fungsional, Rekonsiliasi, dan Uji Beban

```bash
python -m unittest discover -s tests -v
python scripts/reconcile.py
python scripts/load_test.py
```
