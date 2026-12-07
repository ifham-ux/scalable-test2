# Distributed tracing end-to-end: pipeline RabbitMQ

API order berbasis Flask menerbitkan event order ke RabbitMQ. Consumer Python yang terpisah memprosesnya. OpenTelemetry meneruskan W3C Trace Context melalui header AMQP, dan kedua service mengekspor span melalui OTLP gRPC ke Jaeger.

## Arsitektur

```text
HTTP client -> order-service (SERVER -> PRODUCER) -> RabbitMQ -> notification-service (CONSUMER)
                                        |                                  |
                                        +------- OTLP gRPC -> Jaeger <------+
```

Semua service berjalan secara lokal kecuali RabbitMQ dan Jaeger yang berjalan di Docker. Karena itu, aplikasi menggunakan `localhost:5672` dan `localhost:4317`; jangan gunakan nama service Docker dari host. Publisher memasukkan `traceparent` (serta `tracestate` jika tersedia). Consumer mengekstraknya dan memulai span CONSUMER dengan parent jarak jauh.

## Persyaratan dan penyiapan

- Python 3.10 atau yang lebih baru
- Docker Engine/Desktop dengan Compose

Dari direktori ini:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
docker compose up -d
```

Tunggu sampai `docker compose ps` melaporkan kedua container sehat. Data RabbitMQ disimpan pada volume bernama `rabbitmq_data`. Kredensial contoh (`tracing` / `tracing-local`) hanya untuk tugas kuliah lokal; ubah kredensial sebelum stack dibuka ke jaringan.

## Struktur proyek

```text
docker-compose.yml
requirements.txt
tracing_common.py
order_service.py
notification_service.py
tests/
report/development-report.md
```

`tracing_common.py` mengatur resource/export tracing, logging JSON, konfigurasi koneksi, dan deklarasi durable queue. Topology queue dideklarasikan oleh salah satu service saat startup atau penggunaan.

## Menjalankan aplikasi

Buka dua terminal dengan virtual environment aktif:

```powershell
python notification_service.py
```

```powershell
python order_service.py
```

Variabel environment opsional: `RABBITMQ_HOST`, `RABBITMQ_PORT`, `RABBITMQ_USER`, `RABBITMQ_PASSWORD`, `OTEL_EXPORTER_OTLP_ENDPOINT` (default `http://localhost:4317`), `FLASK_HOST`, `FLASK_PORT`, dan `LOG_LEVEL`.

## Mengirim order

PowerShell:

```powershell
Invoke-RestMethod -Method Post -Uri http://127.0.0.1:5000/orders -ContentType 'application/json' -Body '{"order_id":"order-1001","customer":"Ada","item":"book"}'
```

Atau curl:

```sh
curl -i -X POST http://127.0.0.1:5000/orders -H 'Content-Type: application/json' -d '{"order_id":"order-1001","customer":"Ada","item":"book"}'
```

Publikasi yang berhasil mengembalikan HTTP 202 beserta order ID. Body JSON yang bukan object menghasilkan 400; kegagalan broker menghasilkan 503 dan dicatat pada span SERVER. Untuk mendemonstrasikan kegagalan consumer dan perilaku DLQ, kirim `{"order_id":"bad-1","simulate_failure":true}`. Pesan dicoba sekali secara langsung, di-retry sekali setelah lima detik, lalu masuk dead-letter queue jika percobaan kedua gagal.

## Dashboard dan queue

- Jaeger: <http://localhost:16686>. Pilih `order-service` atau `notification-service`; trace sukses seharusnya berisi `POST /orders`, `publish_order_created`, dan `process_notification` dengan trace ID yang sama. Parent span consumer adalah span producer.
- RabbitMQ Management: <http://localhost:15672>, user `tracing`, password `tracing-local`. Periksa `order_notifications`, `order_notifications.retry.5s`, dan `order_notifications.dlq`.
- Penerima OTLP gRPC: `localhost:4317`.

Kebijakan queue: kegagalan consumer dipublikasikan ulang ke retry queue durable dengan TTL lima detik dan `x-app-retry-count=1`, lalu pesan pada queue asal di-acknowledge. Setelah TTL habis, retry queue melakukan dead-letter kembali ke exchange utama. Jika percobaan berikutnya gagal, pesan di-nack dengan `requeue=False`; queue utama kemudian mengirimnya ke `order_notifications.dlq`. Sistem membatasi retry sebanyak satu kali, bukan mengulang tanpa batas. Header aplikasi membatasi jumlah retry; metadata RabbitMQ `x-death` juga mencatat riwayat broker.

## Test

```powershell
python -m pytest -q
```

Secara default, test unit memakai mock koneksi broker untuk memeriksa API, publisher, propagasi, keberhasilan/kegagalan consumer, logging, serta keputusan routing retry/DLQ. Test ini tidak memerlukan Docker. Test integrasi live RabbitMQ bersifat opt-in dan dapat dijalankan dengan `RUN_LIVE_INTEGRATION=1` di environment sebelum menjalankan pytest. Test retry/DLQ live menggunakan exchange dan queue terisolasi dengan nama unik; hasil test dengan mock bukan bukti bahwa infrastruktur live berhasil. Penempatan akhir di DLQ dibuktikan oleh test integrasi tersebut atau dapat diperiksa dengan mengirim contoh kegagalan dan memeriksa jumlah pesan DLQ pada Management UI.

## Benchmark dan alat verifikasi

Suite test lokal juga memeriksa hubungan span menggunakan in-memory exporter OpenTelemetry. Instal dependensi analisis dan coverage dengan `python -m pip install -r requirements.txt`.

Jalankan service seperti di atas, lalu gunakan `python scripts/run_all_tests.py --mode functional` untuk test fungsional atau `python scripts/run_all_tests.py --mode benchmark` untuk skenario A/B/C (100@1, 500@5, 1000@10). Proses notification harus memiliki `CONSUMER_OBSERVATIONS_FILE=results/consumer-observations.jsonl` agar hasil penyelesaian dapat diukur; path relatif dihitung dari working directory proses tersebut. Setiap benchmark menulis file CSV mentah dan metadata dengan run ID unik ke `results/`. Jalankan `python -m benchmark.analyze_results` untuk menganalisis semua file `results/*-raw.csv`, atau berikan path CSV untuk memilih run tertentu. Tanpa CSV mentah, analyzer menghasilkan ringkasan kosong yang eksplisit dan grafik kosong dengan keterangan bahwa tidak ada pengukuran. `python scripts/verify_rabbitmq.py` dan `python scripts/verify_jaeger.py` menyimpan snapshot bukti hanya-baca. Tool tidak mengosongkan queue.

Timestamp publikasi `x-app-published-at-epoch-ns` dicatat tepat sebelum pemanggilan `basic_publish`, setelah koneksi, deklarasi topology, serialisasi body, dan propagasi trace selesai. Timestamp ini menandai awal pemanggilan publish oleh aplikasi, bukan konfirmasi atau persistensi broker. Queueing delay dan latensi end-to-end menggunakan timestamp epoch UTC lintas proses sehingga mengasumsikan jam producer dan consumer tersinkronisasi. Durasi eksekusi consumer menggunakan `time.perf_counter_ns()` dalam proses consumer. Observasi penyelesaian yang hilang tetap dianggap hilang, bukan diberi latensi nol.

## Pemecahan masalah

- **Koneksi ke RabbitMQ ditolak:** jalankan `docker compose ps` dan `docker compose logs rabbitmq`; periksa port host 5672 dan kredensial.
- **Trace Jaeger tidak muncul:** pastikan Jaeger sehat serta port OTLP gRPC 4317 tersedia dan sudah dipetakan. Untuk aplikasi yang berjalan di host, gunakan `localhost`, bukan `jaeger`.
- **Pesan tetap berada di queue:** pastikan consumer berjalan dan periksa log JSON-nya; payload yang malformed juga mengikuti kebijakan retry/DLQ.
- **DLQ belum terlihat:** topology dideklarasikan saat API menerbitkan pesan atau consumer dimulai. Jalankan salah satu aplikasi lalu refresh halaman Queues.
- **Konflik port:** ubah sisi kiri pemetaan port Compose serta variabel environment aplikasi yang sesuai.

Hentikan container dengan `docker compose down`. Perintah ini mempertahankan data RabbitMQ; `docker compose down -v` menghapusnya.
