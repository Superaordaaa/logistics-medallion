# Arsitektur: logistics-medallion

Dokumen arsitektur utama. Detail keputusan ada di [ADR](../adr/), rencana kerja di [PROJECT_PLAN](../PROJECT_PLAN.md).
Diagram pakai Mermaid (ter-render otomatis di GitHub). Update bagian "Status" tiap fase selesai.

---

## 1. Konteks bisnis (fiktif)

Perusahaan trucking antar kota di Jawa: ±30 truk, ±40 customer korporat, 8 rute utama.
Semua data dihasilkan generator, tidak ada data perusahaan nyata.

**Pertanyaan bisnis yang dijawab:**
1. Berapa revenue, biaya, dan **direct margin** per hari / segment customer / rute?
2. Rute & customer mana yang paling (tidak) menguntungkan?
3. Seberapa sering pengiriman telat dibanding waktu standar rute?
4. Seberapa efisien truk dipakai (jam jalan vs idle, jarak tempuh)? *(Fase 5)*
5. Di mana posisi truk sekarang, truk mana yang berhenti terlalu lama? *(Fase 5b)*

## 2. Kebutuhan

| Jenis | Kebutuhan |
|---|---|
| Fungsional | Mart margin harian; utilisasi truk; posisi truk near real-time |
| Freshness | Batch: gold siap H+1 sebelum 06:30 WIB. Streaming: Parquet ≤ ±20 menit, mart live ≤ ±80 menit saat DAG stream aktif ([SLA per tabel](../sla.md#sla-data-per-tabel)) |
| Kualitas | Tidak ada duplikat shipment di gold; status valid; FK valid; rekonsiliasi lintas engine 100% |
| Reliabilitas | Re-run / retry aman (idempotent); backfill tanpa efek samping |
| Biaya | **Rp0**; pemakaian BigQuery terukur & terproyeksi |
| Portabilitas | Satu codebase transformasi untuk Postgres & BigQuery |
| Operasional | Bisa dibangun ulang dari nol (`docker compose` / `terraform apply`) |

## 3. Prinsip arsitektur

1. **Medallion berlapis tegas:** bronze = mentah & append-only, silver = bersih & terdedupe, gold = siap konsumsi. (ADR-0001)
2. **Right tool for the job:** SQL/dbt untuk data relasional kecil-menengah, Spark hanya untuk volume besar & stream. (ADR-0005)
3. **Portable dulu, optimasi belakangan:** logika di SQL portable, optimasi engine lewat config. (ADR-0002)
4. **Cost-aware by design:** biaya diukur sebelum dipakai. (ADR-0003)
5. **Serverless, bayar per eksekusi:** tidak ada resource yang nyala 24 jam di cloud. (ADR-0004)
6. **Logika di kode, bukan di orchestrator:** Airflow / Workflows cuma memanggil Python & dbt.
7. **Semua bisa dites & diulang:** CI, idempotency check, infrastructure as code.

---

## 4. Evolusi arsitektur

### v0.1: Lokal (Fase 0–1)
```mermaid
flowchart LR
    G[Generator Python] -->|CSV| L[(landing/)]
    L -->|COPY| B[(Postgres<br/>bronze)]
    B -->|dbt| S[(silver)]
    S -->|dbt| Gd[(gold)]
    Gd --> SS[Superset]
    AF{{Airflow}} -. orkestrasi .-> G & B & S
    CI{{GitHub Actions}} -. test .-> B & S & Gd
```

### v0.2: FinOps (Fase 2)
```mermaid
flowchart LR
    G[Generator Python] -->|CSV| L[(landing)]
    L -->|COPY| B[(bronze<br/>append-only)]
    B -->|dbt| S[(silver<br/>bersih + dedupe)]
    S -->|dbt| Gd[(gold<br/>fakta, dimensi, mart)]
    Gd --> SS[Superset]
    BQ[(BigQuery<br/>riwayat query)] --> U[(ops<br/>pemakaian harian)]
    U --> SS
    U --> T[Telegram]
```

### v0.3: Postgres & BigQuery paralel (Fase 3)
Cabang BigQuery jalan kalau `DWH_TARGETS=local,bq`.
```mermaid
flowchart LR
    G[Generator Python] -->|CSV| L[(landing)]
    subgraph PG[Postgres]
        B[(bronze)] -->|dbt| S[(silver)] -->|dbt| Gd[(gold)]
    end
    subgraph BQ[BigQuery sandbox]
        B2[(bronze)] -->|dbt| S2[(silver)] -->|dbt| Gd2[(gold)]
        J[(riwayat query)] --> U[(ops<br/>pemakaian harian)]
    end
    L -->|COPY| B
    L -->|load job| B2
    Gd --> R{{rekonsiliasi<br/>baris per baris}}
    Gd2 --> R
    Gd --> SS[Superset]
    U --> SS
    U --> T[Telegram]
```

### v0.4: BigQuery sandbox (rencana akhir Fase 4)
```mermaid
flowchart LR
    G[Generator] --> L[(landing/)]
    L -->|load job| B[(BigQuery<br/>bronze)]
    B -->|dbt target bq| S[(silver)] --> Gd[(gold)]
    Gd --> LS[Looker Studio]
    IS[(INFORMATION_SCHEMA.JOBS<br/>+ metadata tabel)] --> OPS[(ops.bq_usage_daily)]
    OPS --> PGO[(Postgres<br/>ops)] --> SF[Superset FinOps]
    OPS --> TG[Telegram alert]
    PG[(Postgres<br/>gold)] <-->|rekonsiliasi| Gd
    AF{{Airflow lokal}} -.-> G & B & S & OPS
```

### v0.5: Spark + Kafka, kondisi sekarang (Fase 5, 22 Des 2026)
Sumber gambar `docs/img/arsitektur.png` di README. Postgres selalu jalan; cabang BigQuery kalau `DWH_TARGETS=local,bq`.
Jam = jadwal DAG Airflow (WIB). Producer dan job Spark streaming dinyalakan manual (dan di CI); DAG `truck_stream_hourly` memuat hasilnya tiap jam
(menit 45) dan melewati dbt kalau tidak ada file baru.
```mermaid
flowchart LR
    TG[Generator telemetri<br/>ping tiap 10 detik] -->|Parquet| TP[(data/telemetry)]
    TP --> SPB[Spark batch<br/>ringkasan harian · 05:00] -->|Parquet| B
    P[Producer event truk] --> K[[Kafka<br/>truck-events]]
    K --> SPS[Spark Structured Streaming<br/>window 5 menit + watermark] -->|Parquet · load tiap jam| B
    G[Generator shipment<br/>ikut perjalanan GPS · 06:00] -->|CSV| B[(bronze<br/>Postgres + BigQuery)]
    B -->|dbt + seed SLA| S[(silver)] --> Gd[(gold<br/>margin, utilisasi, live status)]
    Gd --> R{{rekonsiliasi<br/>Postgres = BigQuery}}
    Gd --> SS[Superset]
    J[(BigQuery<br/>riwayat job)] -->|07:00| U[(ops<br/>biaya harian)] --> T[Telegram]
    B -.->|freshness telat| T
```

### v0.6: Full GCP serverless (Fase 6)
Bagian batch jalan di GCP sejak 29 Des 2026 (`infra/`, project Free Trial): run manual batch 28 Des sukses
5 menit 26 detik, lalu scheduler dinyalakan. Sejak sore harinya telemetri ikut: Spark `telemetry_daily` yang sama
jalan di Dataproc Serverless, dan `fct_truck_utilization` batch 28 Des di BigQuery cloud identik dengan Postgres laptop.
Satu image job dipanggil dengan argumen berbeda per langkah; Workflows menjalankan semuanya berurutan, jadi dbt baru
mulai setelah telemetri termuat. Stream truk lewat Pub/Sub dijalankan manual lewat workflow `stream-demo`: Spark tidak
punya source untuk Pub/Sub standar, jadi pesan dijembatani ke file NDJSON di GCS lalu dibaca skrip streaming yang sama
dengan laptop. Garis putus-putus = Terraform yang membuat resource-nya. Looker Studio dilewati: dashboard tetap Superset.
```mermaid
flowchart LR
    SCH[Cloud Scheduler<br/>06:00 & 18:00 WIB] --> WF[Workflows<br/>hitung tanggal batch sekali]
    WF -->|1 generate, 2 load| CR[Cloud Run Job<br/>image yang sama]
    WF -->|3 telemetry-generate| CR
    WF -->|4 batch Spark| DP[Dataproc Serverless<br/>telemetry_daily --check]
    WF -->|5 telemetry-load, 6 dbt| CR
    CR <--> GCS[(GCS<br/>landing, telemetri)]
    DP <--> GCS
    CR -->|load job| B[(BigQuery bronze)] --> S[(silver)] --> Gd[(gold)]
    PR[stream-produce] --> PS[[Pub/Sub<br/>truck-events]] --> PL[stream-pull<br/>NDJSON, ack setelah upload] --> GCS
    GCS -->|stream_truck_events<br/>--source files| DP
    TF{{Terraform}} -. provision .-> GCS & CR & WF & SCH & DP
```

### v1.0: Production-grade (Fase 7)
Sama seperti v0.6, ditambah: model contracts di gold, freshness & SLA alert, lint blocking,
dbt docs (lineage) di GitHub Pages, runbook backfill/rollback.

---

## 5. Model data

### Layer & tanggung jawab
| Layer | Isi | Aturan |
|---|---|---|
| bronze | `raw_*`, semua kolom teks + `_batch_date`, `_loaded_at`, `_source_file` | Append-only, tanpa transformasi |
| silver | `stg_*` | 1 baris per business key (versi terakhir), tipe benar, nilai dinormalisasi |
| gold | `dim_*`, `fct_*`, `mart_*` | Star schema + mart agregat, dites & dikunci contract |

### Star schema gold
```mermaid
erDiagram
    dim_customer ||--o{ fct_shipment : customer_id
    dim_customer ||--|{ dim_customer_history : customer_id
    dim_customer_history ||--o{ mart_direct_margin_daily : "point-in-time (order_date)"
    dim_date     ||--o{ fct_shipment : order_date
    dim_truck    ||--o{ fct_shipment : truck_id
    dim_route    ||--o{ fct_shipment : route_id
    dim_truck    ||--o{ fct_truck_utilization : truck_id
    fct_shipment {
        string shipment_id PK
        date order_date
        string status
        numeric revenue
        numeric total_cost
        numeric direct_margin
        numeric transit_hours
    }
    dim_customer {
        string customer_id PK
        string segment
        string tier
    }
    dim_customer_history {
        string customer_version_id PK
        string customer_id FK
        string segment
        string tier
        string city
        date valid_from
        date valid_to
        boolean is_current
    }
    dim_date {
        date date_day PK
        int iso_day_of_week
        boolean is_weekend
        date month_start
    }
    dim_truck {
        string truck_id PK
        string truck_type
        numeric capacity_ton
    }
    dim_route {
        string route_id PK
        string route_name
        numeric distance_km
        numeric base_hours
    }
    fct_truck_utilization {
        string truck_id FK
        date activity_date
        numeric km_driven
        numeric hours_moving
        numeric hours_idle
    }
```

| Tabel | Grain | Load |
|---|---|---|
| `fct_shipment` | 1 shipment (status terakhir) | Incremental, upsert by `shipment_id` |
| `fct_truck_utilization` *(Fase 5)* | 1 truk per hari | Incremental by tanggal |
| `mart_direct_margin_daily` | tanggal × segment × tier × rute | Full rebuild |
| `dim_customer` | 1 customer (versi terbaru) | Full rebuild |
| `dim_customer_history` | 1 versi customer (SCD2) | Full rebuild dari riwayat bronze (ADR-0006) |
| `dim_date` | 1 hari (2026–2027) | Full rebuild |

### Lineage dbt
Dibuat dari `manifest.json` oleh `python scripts/lineage_mermaid.py` (setelah `dbt docs generate`), tanpa node test.
Versi interaktif dengan test & deskripsi kolom: [dbt docs](https://superaordaaa.github.io/logistics-medallion/).

<!-- lineage:start -->
```mermaid
flowchart LR
    raw_customers["bronze.raw_customers"]:::bronze
    raw_routes["bronze.raw_routes"]:::bronze
    raw_shipments["bronze.raw_shipments"]:::bronze
    raw_truck_daily["bronze.raw_truck_daily"]:::bronze
    raw_truck_window_5m["bronze.raw_truck_window_5m"]:::bronze
    raw_trucks["bronze.raw_trucks"]:::bronze
    city_coords["city_coords"]:::seed
    route_sla["route_sla"]:::seed
    stg_customer_daily["stg_customer_daily"]:::silver
    stg_customers["stg_customers"]:::silver
    stg_routes["stg_routes"]:::silver
    stg_shipments["stg_shipments"]:::silver
    stg_truck_daily["stg_truck_daily"]:::silver
    stg_truck_window_5m["stg_truck_window_5m"]:::silver
    stg_trucks["stg_trucks"]:::silver
    dim_customer["dim_customer"]:::dim
    dim_customer_history["dim_customer_history"]:::dim
    dim_date["dim_date"]:::dim
    dim_route["dim_route"]:::dim
    dim_truck["dim_truck"]:::dim
    fct_shipment["fct_shipment"]:::fct
    fct_truck_utilization["fct_truck_utilization"]:::fct
    mart_direct_margin_daily["mart_direct_margin_daily"]:::mart
    mart_truck_live_status["mart_truck_live_status"]:::mart
    city_coords --> mart_truck_live_status
    dim_customer_history --> mart_direct_margin_daily
    dim_route --> mart_direct_margin_daily
    dim_route --> mart_truck_live_status
    dim_truck --> fct_truck_utilization
    fct_shipment --> fct_truck_utilization
    fct_shipment --> mart_direct_margin_daily
    fct_shipment --> mart_truck_live_status
    raw_customers --> stg_customer_daily
    raw_customers --> stg_customers
    raw_routes --> stg_routes
    raw_shipments --> stg_shipments
    raw_truck_daily --> stg_truck_daily
    raw_truck_window_5m --> stg_truck_window_5m
    raw_trucks --> stg_trucks
    route_sla --> fct_shipment
    stg_customer_daily --> dim_customer_history
    stg_customers --> dim_customer
    stg_routes --> dim_route
    stg_routes --> fct_shipment
    stg_shipments --> fct_shipment
    stg_truck_daily --> fct_truck_utilization
    stg_truck_window_5m --> mart_truck_live_status
    stg_trucks --> dim_truck
    classDef bronze fill:#f3e3d3,stroke:#a0522d,color:#3b1f0e,stroke-width:1.5px
    classDef seed fill:#ece6f7,stroke:#6b4fa0,color:#2a1a4a,stroke-width:1.5px
    classDef silver fill:#e3e8ef,stroke:#5a6b85,color:#1f2a3a,stroke-width:1.5px
    classDef dim fill:#fbf1cc,stroke:#b8860b,color:#3d2c00,stroke-width:1.5px
    classDef fct fill:#fde2c4,stroke:#c76a00,color:#3d1f00,stroke-width:1.5px
    classDef mart fill:#d8f0dc,stroke:#2e7d32,color:#0f2e12,stroke-width:1.5px
    linkStyle default stroke:#7a8699,stroke-width:1.4px
```
<!-- lineage:end -->

---

## 6. Kualitas, operasi & biaya

| Aspek | Mekanisme | Status |
|---|---|---|
| Testing | pytest, dbt tests, CI | ✅ |
| Idempotency | Fingerprint gold sebelum/sesudah re-run di CI | ✅ |
| Freshness | `dbt source freshness` setelah tiap build, alert Telegram kalau warn/error (stream manual dikecualikan) | ✅ alert sejak 22 Des |
| SLA data per tabel | Gold siap sebelum 06:30 WIB, dinilai dari `run_results.json` dbt build (task `table_sla`), alert Telegram | ✅ 22 Des |
| Metrik orchestrator | Airflow StatsD → statsd-exporter → Prometheus → Grafana (profile `monitoring`, dashboard di-provision) | ✅ 22 Des, lokal |
| Rekonsiliasi lintas engine | Semua baris & kolom gold, Postgres vs BigQuery ([migration.md](../migration.md)) | ✅ |
| Contracts | dbt model contracts di semua model gold (nama + tipe kolom, satu deklarasi untuk 2 engine) | ✅ 22 Des |
| Lineage | dbt docs di GitHub Pages, dibangun CI dari target lokal (tanpa project ID GCP) | ✅ 22 Des |
| Biaya | Guard dry-run, `maximum_bytes_billed`, usage counter, budget alert | ✅ (budget alert aktif 29 Des) |
| Keamanan | Service account least-privilege; tanpa file key di cloud | Fase 3 ✅ / Fase 6 ✅ (SA per peran, tanpa file key) |

## 7. Status
| Versi | Status |
|---|---|
| v0.1 lokal | ✅ 14 Des 2026 |
| v0.2 FinOps | ✅ 16 Des 2026 |
| v0.3 BigQuery | ✅ 16 Des 2026, paralel harian sejak 17 Des |
| v0.4 Optimasi BigQuery | ✅ diukur 17 Des 2026; partition opsional (ADR-0007) |
| v0.5 Spark + Kafka | ✅ 22 Des 2026 (tag `v0.5-spark-streaming`); generator shipment mengikuti GPS + SLA rute 22 Des |
| v0.6 GCP serverless | 🟡 persiapan selesai 22 Des (image job, landing GCS, Terraform tervalidasi); eksekusi butuh Free Trial |
| Production-grade (Fase 7) | ✅ 23 Des 2026: contracts, lint blocking, runbook, dbt docs publik, freshness & SLA per tabel, Grafana. Sisa: silver incremental (ditunda, ADR-0001) |
| v1.0 | ⚪ setelah v0.6 dieksekusi |

## 8. Retrospective

Ditulis 23 Des 2026, setelah Fase 0–5 dan Fase 7, **sebelum** Fase 6 dieksekusi di GCP. Bagian Fase 6 ditambah setelah
itu. Semua angka di sini dari run di repo ini.

### Evolusi v0 → v1
```mermaid
flowchart TB
    V1["<b>v0.1 Lokal</b><br/>generator kotor → bronze<br/>dbt silver/gold di Postgres<br/>Airflow + Superset"]
    V2["<b>v0.2 FinOps</b><br/>guard dry-run, counter<br/>proyeksi + bot Telegram"]
    V3["<b>v0.3 BigQuery</b><br/>dbt dual-target<br/>rekonsiliasi 9 tabel"]
    V4["<b>v0.4 Optimasi</b><br/>partition diukur,<br/>mati di sandbox"]
    V5["<b>v0.5 Spark + Kafka</b><br/>telemetri 48 jt ping<br/>streaming exactly-once"]
    P7["<b>Fase 7 Production-grade</b><br/>contracts, lint blocking<br/>runbook, SLA, Grafana"]
    V6["<b>v0.6 GCP serverless</b><br/>Cloud Run Jobs, Workflows<br/>Terraform, GCS"]
    V10["<b>v1.0</b><br/>demo end-to-end<br/>lalu terraform destroy"]
    subgraph R1["Laptop + BigQuery sandbox (Rp0)"]
        direction LR
        V1 --> V2 --> V3 --> V4
    end
    subgraph R2["Skala & production-grade (masih Rp0)"]
        direction LR
        V5 --> P7
    end
    subgraph R3["Cloud (Free Trial)"]
        direction LR
        V6 --> V10
    end
    R1 --> R2 --> R3
    style R1 fill:#fafafa,stroke:#ccc
    style R2 fill:#fafafa,stroke:#ccc
    style R3 fill:#fafafa,stroke:#ccc
    classDef done fill:#d8f0dc,stroke:#2e7d32,color:#0f2e12
    classDef prep fill:#fbf1cc,stroke:#b8860b,color:#3d2c00
    classDef todo fill:#f4f4f4,stroke:#999,color:#555,stroke-dasharray:5 4
    class V1,V2,V3,V4,V5,P7 done
    class V6 prep
    class V10 todo
```
Hijau = selesai, kuning = persiapan selesai (butuh Free Trial), abu putus-putus = belum.

### Angka per 23 Des 2026
| | |
|---|---|
| Data | 1 Sep–22 Des 2026: 3.349 shipment di gold, 5.640 truk-hari utilisasi, telemetri 48,4 jt ping (463 MB) |
| dbt | 85 node (model + test), dua engine, 9 tabel gold identik di Postgres & BigQuery tiap hari |
| BigQuery Desember | 17,90 GiB query (1,75% kuota gratis), proyeksi 25,51 GiB, simulasi biaya $0,00, storage 10,19 MiB |
| Pola biaya | 1.492 dari 1.782 query kena **minimum 10 MB** per tabel: byte dibaca nyaris nol, yang ditagih minimumnya |
| CI | unit test, dbt build, freshness, incremental, idempotency, incremental = full rebuild, lint, Terraform validate |

### Keputusan yang terbukti tepat
- **Bronze append-only, semua teks (ADR-0001).** Rerun, catchup, dan backfill tidak pernah butuh perbaikan data manual.
  Fingerprint gold tetap sama setelah rerun batch lama sesudah batch baru (`a616b03d9dea`, 22 Des).
- **Satu codebase dbt untuk dua engine (ADR-0002).** Rekonsiliasi semua baris & kolom, 0 beda, tiap hari sejak 17 Des.
  Contracts menemukan beda tipe yang selama ini tersembunyi (`count(*)` `bigint` vs `INT64`, menit `double` vs `INT64`).
- **FinOps sebelum migrasi (ADR-0003).** Tanpa counter, minimum 10 MB tidak akan kelihatan. Angka itu yang memutuskan
  stream dimuat per jam (24 siklus/hari ±8% kuota) dan bukan per 15 menit (±30%).
- **Spark cuma untuk telemetri & stream (ADR-0005).** Benchmark 7,76 jt ping: Postgres 51,0 dtk, Spark 23,9 dtk,
  BigQuery 3,2 dtk. Spark menang dari Postgres di laptop, tapi warehouse kolumnar menang dari keduanya. Shipment
  (±29/hari) tetap SQL.
- **Ukur dulu, baru optimasi.** Partition (ADR-0007) dan silver incremental (ADR-0001) diukur dan **ditunda**: di sandbox
  partisi > 60 hari dihapus, dan filter tanpa partisi menghemat 0 byte.

### Yang meleset dan bakal diubah
- **Generator shipment awalnya tidak nyambung dengan GPS.** Truk diam bisa membawa muatan. Ketahuan baru di Fase 5,
  setelah telemetri ada; bronze shipment di-reset di dua target. Lain kali: generator semua sumber dirancang dari satu
  simulasi sejak awal, dan test konsistensi lintas sumber (`assert_shipments_match_telemetry`) ditulis duluan.
- **Kebutuhan ditulis sebelum diukur.** "Streaming ≤ 10 menit" tidak pernah benar: jalurnya ±20 menit ke Parquet dan
  ±80 menit ke mart. Dibetulkan 22 Des. Angka SLA sekarang diambil dari run nyata (06:30 = rata-rata 2,6 menit + retry).
- **Urutan antar DAG diserahkan ke jam jadwal.** 23 Des laptop tertutup sampai 09:00, tiga DAG menyusul barengan, dbt
  selesai 3 menit sebelum telemetri masuk, dan utilisasi sehari hilang **tanpa alert**. Freshness dan SLA lolos karena
  keduanya menilai "ada yang jalan", bukan "isinya lengkap". Sekarang ada sensor `wait_telemetry` dan test kelengkapan.
  Lain kali: dependensi antar pipeline dibuat eksplisit sejak hari pertama.
- **Alat otomatis dipercaya terlalu cepat.** `sqlfluff fix` sekaligus menggandakan macro Jinja; partial parse dbt diam-diam
  melewatkan 15 test gold; trigger manual Airflow memproses interval yang salah. Ketiganya ketahuan karena hasil dicek
  ulang (SQL hasil compile, jumlah node, logical date), bukan karena perintahnya error.
- **`on_schema_change='fail'` di model incremental yang punya contract** membuat tiap run gagal (`numeric(28,6)` vs
  `numeric`). Ketahuan karena build kedua dijalankan, bukan cuma build pertama.

### Pelajaran
1. Untuk data kecil di BigQuery, yang mahal adalah **jumlah query**, bukan byte. Kurangi frekuensi dan lewati query kosong.
2. Alert harus menilai **isi data**, bukan hanya status run. Run hijau ≠ data lengkap.
3. Lokal dulu bikin semuanya bisa dibangun ulang dari nol. Itu yang membuat reset bronze dan migrasi berani dikerjakan.
4. Tiap klaim di README punya angka dan cara mengulangnya. Kalau tidak bisa diulang, klaimnya dihapus.

### Belum dikerjakan
- Fase 6 di GCP: batch harian, Spark di Dataproc Serverless, dan demo Pub/Sub jalan (29 Des); sisa `destroy` + tag `v0.6-gcp`. Looker Studio dilewati.
- Silver incremental: menunggu partition, yang menunggu billing.
- Monitor dari luar Airflow: kalau scheduler mati, belum ada yang memberi tahu hari itu juga.
