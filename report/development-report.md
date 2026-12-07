# Laporan Pengembangan dan Evaluasi Eksperimental

## 1. Ikhtisar proyek

Proyek ini mendemonstrasikan distributed tracing pada pipeline notifikasi pesanan asinkron. Producer Flask mengirimkan pesan melalui RabbitMQ, lalu consumer Python yang terpisah memprosesnya. OpenTelemetry meneruskan W3C Trace Context melalui header AMQP, sedangkan Jaeger menyimpan dan menampilkan trace.

## 2. Arsitektur sistem

Client -> Flask Order Service -> RabbitMQ -> Notification Service. Order service membuat span HTTP SERVER dan messaging PRODUCER. Consumer mengekstrak context yang diteruskan dan membuat span CONSUMER. Kedua service mengekspor span ke Jaeger menggunakan OTLP.

## 3. Tumpukan teknologi

Python 3.14.7, Flask, Pika 1.5.1, image RabbitMQ 3.13 management, OpenTelemetry SDK dan OTLP exporter, Jaeger 1.62.0, Docker Compose, pytest, dan pytest-cov.

## 4. Lingkungan pengembangan

Verifikasi dilakukan pada Windows 11 build 26200. Detail perangkat keras tidak dikumpulkan. RabbitMQ Management API dan Jaeger Query API dapat diakses selama verifikasi. PDF tugas asli tidak ditemukan di repository maupun pada jalur proyek sekitar yang diperiksa. Karena itu, laporan ini mengacu pada persyaratan yang diberikan dalam task proyek.

## 5. Detail implementasi

Producer menserialisasi pesanan, membuka koneksi RabbitMQ, mendeklarasikan topology, memasukkan W3C Trace Context, lalu mengatur header AMQP `x-app-published-at-epoch-ns` tepat sebelum memanggil `basic_publish`. Timestamp ini menandai dimulainya pemanggilan publish di aplikasi; timestamp ini bukan konfirmasi broker atau waktu persistensi pesan. Consumer membaca header tersebut dan mencatat waktu mulai serta selesai consumer dalam nanodetik epoch UTC. Durasi pemrosesan consumer diukur dengan delta lokal `time.perf_counter_ns()`. Observasi penyelesaian mencakup run ID dan trace ID. Fallback metadata pada body tetap tersedia untuk pesan lama.

Queueing delay dihitung sebagai `consumer_start_epoch_ns - published_at_epoch_ns`. Latensi asinkron end-to-end dihitung sebagai `consumer_completion_epoch_ns - published_at_epoch_ns`. Selisih lintas proses ini mengasumsikan jam UTC producer dan consumer cukup tersinkronisasi. Durasi pemrosesan consumer memakai clock monotonik dalam satu proses dan tidak mengurangkan timestamp monotonik dari proses berbeda. Durasi consumer yang diukur mencakup dekode/validasi pesan dan `process_order`; durasi ini tidak mencakup logging penyelesaian, penulisan file observasi, maupun acknowledgement broker.

## 6. Verifikasi distributed tracing

Jaeger Query API tersedia dan mengembalikan 20 trace pada kueri sampel terakhir. Semua 20 trace memuat span SERVER `POST /orders`, span PRODUCER `publish_order_created`, dan span CONSUMER `process_notification` yang diharapkan, dengan nama service dan jenis span yang sesuai. Kedua hubungan parent benar (PRODUCER adalah child dari SERVER; CONSUMER adalah child dari PRODUCER), dan seluruh 20 trace ID cocok dengan record JSONL penyelesaian consumer. Hasil lengkap tersimpan di `results/evidence/trace-verification-final.json`.

Kueri sampel terakhir tidak menemukan span error maupun exception event. Trace retry/error tersimpan yang terpisah, `70d6a49627c0b1127e9b5d20428d8a96` di `results/jaeger-check-output.txt`, berisi dua percobaan `process_notification` yang gagal dengan status ERROR dan exception event. Kedua pengamatan ini berasal dari sampel trace yang berbeda. Instrumentasi error juga diuji oleh `tests/test_otel_in_memory.py::test_error_span_has_exception_event_and_error_status`.

## 7. Metodologi pengujian

Pengujian unit dengan mock dan pengujian in-memory dipisahkan dari bukti infrastruktur live. Pemeriksaan RabbitMQ live mencakup round-trip publish/consume dengan acknowledgement menggunakan queue eksklusif sementara, serta siklus retry/DLQ menggunakan queue terisolasi dengan nama unik.

### Eksekusi seluruh test terbaru

Perintah: atur `$env:RUN_LIVE_INTEGRATION='1'` di PowerShell, lalu jalankan `.venv\Scripts\python.exe -m pytest -v`.

```text
16 passed, 0 failed, 0 skipped, 2 warnings in 2.72s
```

Dua test RabbitMQ live lulus; 14 test lainnya merupakan test unit atau in-memory. Kedua warning adalah deprecation Pika `BlockingConnection` dari `tests/test_live_integration.py` dan `tests/test_live_retry_dlq.py`. Coverage tidak dibuat dalam eksekusi ini. Output lengkap tersimpan di `results/evidence/full-test-suite-final.txt`.

Hasil lama dalam laporan, yaitu 12 passed/1 skipped, dan hasil 15 passed yang pernah dicatat berasal dari versi suite atau eksekusi terdahulu. Keduanya merupakan hasil historis dan tidak digabungkan dengan eksekusi terbaru yang berisi 16 test.

## 8. Desain eksperimen

Tujuan penelitian adalah memverifikasi propagasi trace melalui komunikasi RabbitMQ asinkron serta mengukur latensi HTTP, queueing delay dari publikasi hingga consumer, durasi eksekusi consumer, latensi asinkron end-to-end, tingkat penyelesaian, dan throughput. Variabel independennya adalah jumlah pesan dan konkurensi client. Variabel dependennya adalah empat ukuran latensi serta hasil pengiriman/penyelesaian.

Persentil menggunakan metode nearest rank: `sorted[ceil(p*n)-1]`. Simpangan baku yang digunakan adalah simpangan baku sampel. P95 adalah nilai yang mencakup 95% observasi di bawah atau sama dengan nilai tersebut; P99 adalah ambang yang sama untuk 99% observasi. Queueing delay mengukur waktu dari awal pemanggilan publish di aplikasi sampai consumer mulai bekerja. Durasi pemrosesan consumer mengukur pekerjaan lokal setelah pesan diterima; keduanya adalah interval yang berbeda.

## 9. Konfigurasi beban kerja

Skenario A menggunakan 100 pesan dengan konkurensi 1; B menggunakan 500 pesan dengan konkurensi 5; C menggunakan 1.000 pesan dengan konkurensi 10. Lima request warm-up dikeluarkan dari CSV pengukuran. Run pengganti A@1 memiliki run ID `0b3f3baf5d3145e5b9a0495ce38ae862`: 100 baris terukur, 100 order unik, 100 respons HTTP sukses, dan 100 penyelesaian consumer yang cocok telah diverifikasi. Jendela waktu runner adalah 9.8323179 detik.

Skenario B dan C TIDAK DIEKSEKUSI. Run A@1 terdahulu `4a6f174ec8554dff8b1e4d65f6fbd42f` dan `f4fff1ecbc71482ba02230ac9f83b4f5` tetap dipisahkan sebagai run historis. Nilai queueing dan end-to-end dari run tersebut tidak layak ditafsirkan sebagai pengukuran berbasis waktu publikasi karena timestamp-nya dicatat sebelum koneksi dan deklarasi topology RabbitMQ.

## 10. Hasil pengujian fungsional

Test otomatis lulus untuk validasi HTTP, publishing dengan mock, injeksi/ekstraksi W3C, acknowledgement consumer, keputusan retry, nack terminal, parentage span, dan exception event. Round-trip RabbitMQ live serta test integrasi retry/DLQ terisolasi sama-sama lulus. Order live yang dikirim ke HTTP producer terkontrol mendapat respons 202 dan selesai diproses oleh consumer live.

## 11. Hasil verifikasi trace

Sampel Jaeger live terakhir lulus pemeriksaan nama span, nama service, jenis span, dan hubungan parent pada 20/20 trace. Trace error tersimpan yang terpisah memuat dua percobaan consumer gagal dengan status ERROR dan exception event, seperti dijelaskan pada Bagian 6.

## 12. Korelasi log terstruktur

Untuk order `trace-log-66b1e14f1a6d4011af9185fab292770d`, baris JSON stdout consumer yang sebenarnya memuat trace ID `c23028d256afb6f440af7af2d50ffd16` dan span ID `9aa88a613de4d70c`. Jaeger mengembalikan trace ID dan span ID CONSUMER yang sama. Trace tersebut memuat span SERVER `59301e9ed1bcb1c0`, span PRODUCER `1d8f215dcd5523e7` yang parent-nya adalah SERVER, dan span CONSUMER yang parent-nya adalah PRODUCER. Output stdout mentah dan hasil perbandingan tersimpan di `results/evidence/consumer-stdout-final.jsonl` dan `results/evidence/stdout-log-correlation-final.json`. Secara terpisah, trace ID pada JSONL penyelesaian cocok dengan Jaeger untuk 20/20 trace dalam sampel.

## 13. Penanganan error dan DLQ

Test mock untuk retry/nack lulus. Siklus live terisolasi menggunakan order ID `retry-dlq-02c8480f69e7453c9a146f3fffdaa251`: percobaan pertama memiliki retry header 0, queue retry teramati berisi pesan, percobaan kedua memiliki retry header 1, lalu pesan masuk ke DLQ terisolasi dengan retry header 1 dan riwayat broker `x-death`. Semua queue test terisolasi kosong setelah pesan di-acknowledge. Test ini tidak melakukan purge atau mengonsumsi pesan dari queue proyek bersama.

DLQ bersama memiliki satu pesan siap yang sudah ada sebelum dan sesudah eksperimen; pesan itu tidak disentuh. Snapshot Management API terakhir menunjukkan jumlah pesan siap/unacknowledged pada queue utama 0/0 dengan satu consumer, queue retry 0/0, dan DLQ 1/0. Snapshot sebelum eksperimen yang dipakai untuk menilai keamanan restart diambil sebelum consumer direstart, bukan sebagai snapshot atomik ketiga queue tepat sebelum request benchmark pertama.

### Metode statistik

Persentil menggunakan nearest rank, `sorted[ceil(p*n)-1]`. P95 dan P99 menjelaskan ambang latensi persentil ke-95 dan ke-99. Record penyelesaian consumer yang hilang tidak diberi nilai nol; record yang tidak lengkap dihitung terpisah.

## 14. Latensi HTTP

Pengganti A@1, n=100: P50=94.63765 ms; P90=113.3304 ms; P95=121.5601 ms; P99=136.7672 ms. Latensi HTTP diukur pada seluruh request POST dan mencakup pekerjaan koneksi RabbitMQ serta deklarasi topology di sisi producer.

## 15. Queueing delay

Pengganti A@1, n=100: P50=1.8537 ms; P90=2.6941 ms; P95=2.8921 ms; P99=3.6883 ms. Nilai ini adalah epoch waktu mulai consumer dikurangi epoch awal pemanggilan publish aplikasi yang telah dikoreksi. Pengukuran mencakup perpindahan/penjadwalan broker serta waktu tunggu hingga callback consumer dimulai; pengukuran mengasumsikan jam UTC tersinkronisasi.

## 16. Durasi pemrosesan consumer

Pengganti A@1, n=100: P50=0.1544 ms; P90=0.2287 ms; P95=0.2572 ms; P99=0.3505 ms. Pengukuran menggunakan `time.perf_counter_ns()` di dalam proses consumer. Durasi ini mencakup dekode/validasi pesan dan `process_order`; implementasi `process_order` saat ini adalah stub validasi, bukan pengiriman notifikasi sungguhan.

## 17. Latensi asinkron end-to-end

Pengganti A@1, n=100: P50=2.0057 ms; P90=2.8599 ms; P95=3.0662 ms; P99=3.9071 ms. Nilai ini adalah epoch waktu penyelesaian consumer dikurangi epoch awal pemanggilan publish aplikasi. Pengukuran tidak mencakup koneksi/deklarasi topology dan bukan latensi konfirmasi broker. Selisih epoch mengasumsikan jam tersinkronisasi.

## 18. Persentil

| Ukuran | n | P50 ms | P90 ms | P95 ms | P99 ms |
|---|---:|---:|---:|---:|---:|
| Latensi HTTP | 100 | 94.63765 | 113.3304 | 121.5601 | 136.7672 |
| Queueing delay | 100 | 1.8537 | 2.6941 | 2.8921 | 3.6883 |
| Durasi pemrosesan consumer | 100 | 0.1544 | 0.2287 | 0.2572 | 0.3505 |
| Latensi asinkron end-to-end | 100 | 2.0057 | 2.8599 | 3.0662 | 3.9071 |

Observasi mentah ada di `results/replacement-a1/0b3f3baf5d3145e5b9a0495ce38ae862-raw.csv`; metadata run ada di file `-metadata.json` yang sesuai. Ringkasan, CSV metrik, grafik latensi, dan analisis yang dihasilkan berada di `results/replacement-a1/analysis/`. Pemeriksaan verifikasi dan keterbatasan pengukuran tercatat dalam `results/evidence/latency-replacement-a1.json` dan `.txt`.

Sebagai konteks saja, dua run terdahulu berisi total 200 observasi. Nilai P95/P99 latensi HTTP-nya (100.8134/107.1932 ms) dan durasi pemrosesan consumer (0.0979/0.1281 ms) bersifat deskriptif. Pengukuran queueing dan end-to-end dari run lama tidak valid sebagai pengukuran berbasis waktu publikasi karena timestamp awal dicatat sebelum koneksi/deklarasi topology; nilainya tidak dimasukkan ke tabel di atas.

## 19. Throughput

Throughput pengganti A@1 adalah 10.170541780385523 pesan/detik: 100 pengiriman terukur dibagi jendela runner 9.8323179 detik, termasuk polling penyelesaian consumer. Tingkat sukses HTTP 100%; tingkat penyelesaian consumer 100%; tingkat kegagalan pesan eksplisit 0%; jumlah pesan tidak lengkap 0. Nilai ini berlaku khusus untuk run dan definisi waktu tersebut.

## 20. Perbandingan kinerja

Hanya satu run pengganti A@1 yang telah diukur dengan timestamp yang benar. Skenario B dan C TIDAK DIEKSEKUSI, sehingga belum ada perbandingan beban kerja dan tidak ada bukti untuk menyatakan sistem lebih cepat atau lebih efisien pada konfigurasi lain.

## 21. Keterbatasan dan ancaman terhadap validitas

Nilai queueing dan end-to-end lintas proses bergantung pada sinkronisasi jam UTC. Penanda publikasi mencatat awal pemanggilan `basic_publish`, bukan penerimaan atau persistensi oleh RabbitMQ. Hanya satu run A@1 yang telah dikumpulkan; perbandingan B/C belum dilakukan. Detail perangkat keras tidak dikumpulkan. Beban host, kondisi broker, jaringan, tracing, dan logging dapat menambah variasi. Operasi bisnis consumer masih berupa stub validasi. Snapshot queue terakhir menunjukkan satu pesan siap di DLQ bersama; pesan itu sudah ada sebelum pengujian dan tidak disentuh. PDF tugas asli tidak tersedia untuk diperiksa langsung.

## 22. Kesimpulan dan reproduksibilitas

Dengan RabbitMQ, Jaeger, consumer yang telah diperbarui dan menulis ke file observasi yang ditentukan, serta order service yang mendengarkan pada port 5001, run A@1 dapat direproduksi dengan:

```powershell
.venv\Scripts\python.exe -m benchmark.run_benchmark --url http://127.0.0.1:5001/orders --scenario A --count 100 --concurrency 1 --warmup 5 --timeout 30 --observations results/evidence/consumer-observations-final.jsonl --output-dir results/replacement-a1
.venv\Scripts\python.exe -m benchmark.analyze_results results/replacement-a1/0b3f3baf5d3145e5b9a0495ce38ae862-raw.csv --output-dir results/replacement-a1/analysis
```

Suite test terbaru dijalankan dengan `RUN_LIVE_INTEGRATION=1` dan `.venv\Scripts\python.exe -m pytest -v`. Bukti yang tersedia mengonfirmasi perilaku fungsional otomatis, round-trip RabbitMQ live dan retry/DLQ terisolasi, korelasi stdout/Jaeger yang sebenarnya, serta sampel trace Jaeger live. Hanya hasil kinerja A@1 yang telah dikoreksi yang dilaporkan; tidak ada klaim perbandingan kinerja. `README.md` tidak diubah dalam pembaruan laporan ini.
