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
| Freshness | Batch: H+1 jam 06:00 WIB. Streaming: ≤ 10 menit |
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

### v0.3: Postgres & BigQuery paralel, kondisi sekarang (Fase 3)
Sumber gambar `docs/img/arsitektur.png` di README. Cabang BigQuery jalan kalau `DWH_TARGETS=local,bq`.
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

### v0.5: Spark + Kafka (Fase 5)
```mermaid
flowchart LR
    TG[Generator telemetri] -->|Parquet| TL[(landing/telemetry)]
    TL --> SPB[Spark batch<br/>telemetry_daily] --> B
    P[Producer event truk] --> K[[Kafka<br/>truck-events]]
    K --> SPS[Spark Structured Streaming<br/>watermark + window] -->|Parquet micro-batch| B
    G[Generator shipment] --> B[(bronze)]
    B -->|dbt| S[(silver)] --> Gd[(gold)]
```

### v0.6: Full GCP serverless (Fase 6)
```mermaid
flowchart LR
    SCH[Cloud Scheduler] --> WF[Workflows]
    WF --> CRG[Cloud Run Job<br/>generate + load]
    CRG --> GCS[(GCS landing)]
    GCS -->|load job| B[(BigQuery bronze)]
    WF --> CRD[Cloud Run Job<br/>dbt build] --> S[(silver)] --> Gd[(gold)]
    WF --> DP[Dataproc Serverless<br/>Spark telemetri] --> B
    PS[[Pub/Sub]] --> B
    Gd --> LS[Looker Studio]
    TF{{Terraform}} -. provision .-> GCS & B & CRG & CRD & WF & PS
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
| gold | `dim_*`, `fct_*`, `mart_*` | Star schema + mart agregat, dites & (nanti) dikunci contract |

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

---

## 6. Kualitas, operasi & biaya

| Aspek | Mekanisme | Status |
|---|---|---|
| Testing | pytest, dbt tests, CI | ✅ |
| Idempotency | Fingerprint gold sebelum/sesudah re-run di CI | ✅ |
| Freshness | `dbt source freshness` | ✅ (alert di Fase 7) |
| Rekonsiliasi lintas engine | Semua baris & kolom gold, Postgres vs BigQuery ([migration.md](../migration.md)) | ✅ |
| Contracts | dbt model contracts di gold | Fase 7 |
| Lineage | dbt docs di GitHub Pages | Fase 7 |
| Biaya | Guard dry-run, `maximum_bytes_billed`, usage counter, budget alert | ✅ (budget alert di Fase 6) |
| Keamanan | Service account least-privilege; tanpa file key di cloud | Fase 3 / 6 |

## 7. Status
| Versi | Status |
|---|---|
| v0.1 lokal | ✅ 14 Des 2026 |
| v0.2 FinOps | ✅ 16 Des 2026 |
| v0.3 BigQuery | ✅ 16 Des 2026, paralel harian sejak 17 Des |
| v0.4 Optimasi BigQuery | ✅ diukur 17 Des 2026; partition opsional (ADR-0007) |
| v0.5–v1.0 | ⚪ belum mulai |

## 8. Retrospective
*(diisi di akhir Fase 7: keputusan mana yang tepat, apa yang bakal diubah, apa yang dipelajari)*
