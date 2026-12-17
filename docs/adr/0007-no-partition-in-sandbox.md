# ADR-0007: Partition BigQuery mati secara default selama di sandbox

**Status:** Accepted · **Tanggal:** 2026-12-17

## Konteks
Rencana Fase 4: partition `fct_shipment` per `order_date`, cluster per `route_id` dan `customer_id`.
Sandbox menghapus partisi setelah 60 hari, dihitung dari **tanggal partisinya**, bukan dari kapan tabel dibuat.
Saat dicoba, 9.884 dari 21.742 shipment (order sebelum 18 Okt) hilang begitu tabel dibuat, tanpa error.
`partition_expiration_days` tidak bisa dimatikan atau dinaikkan di atas 60 hari tanpa billing.

## Keputusan
- Konfigurasi partition + cluster tetap ada di `fct_shipment`, tapi hanya aktif dengan `--vars '{bq_partition: true}'`.
- Test `assert_fct_covers_all_shipments` membandingkan jumlah baris `fct_shipment` dan `stg_shipments` di setiap build.
- Cluster tanpa partition tidak dipakai: di tabel 5 MB, bytes yang dibaca tidak berubah sama sekali.

## Konsekuensi
- ✅ Data historis utuh, dan kehilangan baris seperti ini langsung menggagalkan build.
- ✅ Begitu project punya billing (Fase 6), partition tinggal dinyalakan lewat var.
- ⚠️ Penghematan bytes dari partition belum dinikmati di sandbox. Di ukuran sekarang tagihannya memang tidak berubah
  ([angkanya](../bq-optimization.md)).
