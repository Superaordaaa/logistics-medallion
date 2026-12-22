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
Bagian batch sudah ditulis di `infra/` (lolos `terraform validate` di CI, **belum di-apply**: butuh project dengan
billing). Satu image job dipanggil tiga kali dengan argumen berbeda. Garis putus-putus = belum dikerjakan.
```mermaid
flowchart LR
    SCH[Cloud Scheduler<br/>06:00 WIB, dibuat pause] --> WF[Workflows<br/>hitung tanggal batch sekali]
    WF -->|generate| CR[Cloud Run Job<br/>image yang sama]
    WF -->|load| CR
    WF -->|dbt --selector daily_batch| CR
    CR <--> GCS[(GCS landing<br/>hapus 30 hari)]
    CR -->|load job| B[(BigQuery bronze)] --> S[(silver)] --> Gd[(gold)]
    DP[Dataproc Serverless<br/>Spark telemetri] -.-> B
    PS[[Pub/Sub]] -.-> B
    Gd -.-> LS[Looker Studio]
    TF{{Terraform}} -. provision .-> GCS & CR & WF & SCH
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
| Biaya | Guard dry-run, `maximum_bytes_billed`, usage counter, budget alert | ✅ (budget alert di Fase 6) |
| Keamanan | Service account least-privilege; tanpa file key di cloud | Fase 3 ✅ / Fase 6 ditulis (SA per peran, ADC) |

## 7. Status
| Versi | Status |
|---|---|
| v0.1 lokal | ✅ 14 Des 2026 |
| v0.2 FinOps | ✅ 16 Des 2026 |
| v0.3 BigQuery | ✅ 16 Des 2026, paralel harian sejak 17 Des |
| v0.4 Optimasi BigQuery | ✅ diukur 17 Des 2026; partition opsional (ADR-0007) |
| v0.5 Spark + Kafka | ✅ 22 Des 2026 (tag `v0.5-spark-streaming`); generator shipment mengikuti GPS + SLA rute 22 Des |
| v0.6 GCP serverless | 🟡 persiapan selesai 22 Des (image job, landing GCS, Terraform tervalidasi); eksekusi butuh Free Trial |
| v1.0 | ⚪ belum mulai |

## 8. Retrospective
*(diisi di akhir Fase 7: keputusan mana yang tepat, apa yang bakal diubah, apa yang dipelajari)*
