# Optimasi BigQuery (Fase 4)

Diukur 17 Des 2026 di BigQuery sandbox, `fct_shipment` 21.742 baris (4,8 MB), tanpa cache.

**Kesimpulan:** partition memangkas bytes yang dibaca 94%, tapi di sandbox dia juga menghapus 45% data dan tagihannya tidak turun.
Jadi partition dimatikan secara default ([ADR-0007](adr/0007-no-partition-in-sandbox.md)).

## Partition & cluster

Query: `SUM(direct_margin)` per hari untuk 7 hari terakhir.

| Varian | Baris tersisa | Bytes dibaca | Bytes ditagih |
|---|---|---|---|
| Tanpa partition | 21.742 | 521.808 | 10 MiB |
| Cluster saja | 21.742 | 521.808 | 10 MiB |
| Partition per bulan + cluster | 15.135 | 79.104 | 10 MiB |
| Partition per hari + cluster | **11.858** | **32.568** | 10 MiB |

- **Baris hilang** karena sandbox menghapus partisi yang tanggalnya lebih dari 60 hari. Tidak ada error saat tabel dibuat.
- **Tagihan sama** karena BigQuery menagih minimal 10 MB per tabel per query. Partition baru terasa di tabel ratusan MB ke atas.
- **Cluster tidak berpengaruh** karena tabelnya terlalu kecil untuk dibagi jadi banyak blok.

## Biaya satu `dbt build`

| | Query | Dibaca | Ditagih |
|---|---|---|---|
| Model | 12 | 22,9 MiB | 146 MiB |
| Test | 35 | 2,7 MiB | 390 MiB |
| Total | 47 | 25,6 MiB | 536 MiB |

Test membaca paling sedikit tapi ditagih paling banyak, karena minimum 10 MB tadi. Di skala ini yang menentukan tagihan adalah
**jumlah query**, bukan ukuran data. Test tetap dijalankan semua: sekitar 16 GiB per bulan, di bawah 2% dari jatah 1 TiB.

## Waktu `dbt build`

| Target | Waktu |
|---|---|
| Postgres lokal | 3–4 detik ([baseline](baseline.md)) |
| BigQuery sandbox | 35 detik ([migrasi](migration.md)) |

## Berikutnya
Partition dan cluster layak diukur ulang di telemetri GPS Fase 5 (puluhan juta baris).
