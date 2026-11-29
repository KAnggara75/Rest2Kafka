# Catatan Keputusan Arsitektur (ADR)

> Log keputusan arsitektural dan operasional yang bersifat append-only. Jangan pernah menimpa ADR sebelumnya.

## ADR-001: Klien Kafka Pure-Go (`segmentio/kafka-go`) Tanpa CGO

- **Status**: Accepted
- **Date**: 2026-11-29
- **Source**: Bukti codebase ([go.mod](../go.mod), [Dockerfile](../Dockerfile))
- **Context**: Layanan perlu terhubung ke beberapa cluster Kafka menggunakan SASL (`PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`) dan TLS (truststore JKS atau CA PEM) sambil menjaga ukuran image container tetap kecil dan portabel.
- **Decision**: Menggunakan `github.com/segmentio/kafka-go` dengan build statis Linux `CGO_ENABLED=0` di atas `debian:bookworm-slim`.
- **Consequences**:
  - Menghilangkan dependensi build `librdkafka` / CGO dan menyederhanakan multi-stage Docker build.
  - Bergantung pada abstraksi `Writer` dan `Client` milik `kafka-go` dibandingkan tuning level-C pada `librdkafka`.

## ADR-002: Deployment Single-Pod dengan JWT Blacklist di Memori & Writer Pool Per-Proses

- **Status**: Accepted
- **Date**: 2026-11-29
- **Source**: Wawancara developer & bukti codebase ([blacklist.go](../internal/handler/blacklist.go), [manager.go](../internal/kafka/manager.go))
- **Context**: Endpoint terproteksi menggunakan token JWT HS256 dengan endpoint logout (`POST /api/v1/logout`) untuk mencabut token sebelum masa berlaku 24 jam berakhir, dan `kafka.Manager` menyimpan cache satu `kafka.Writer` per cluster.
- **Decision**: Menjalankan `Rest2Kafka` sebagai satu pod/replika saja, dengan `TokenBlacklist` (pembersihan latar belakang setiap 1 menit) dan connection pool `kafka.Writer` disimpan di memori per proses.
- **Consequences**:
  - Tidak memerlukan state store eksternal (seperti Redis) untuk pencabutan token.
  - Jika di masa depan ingin di-scale lebih dari 1 pod, `TokenBlacklist` perlu dipindahkan ke store bersama agar token yang sudah logout ditolak di seluruh replika.

## ADR-003: Publikasi Kafka Sinkron Per-Request (`MaxAttempts: 3`)

- **Status**: Accepted
- **Date**: 2026-11-29
- **Source**: Wawancara developer & bukti codebase ([manager.go](../internal/kafka/manager.go))
- **Context**: Layanan aplikasi pemanggil mengirim request ke `POST /api/v1/publish/{clusterName}/{topic}` dan mengharapkan konfirmasi langsung apakah pengiriman berhasil atau gagal.
- **Decision**: Mempublikasikan setiap pesan secara sinkron melalui `writer.WriteMessages(ctx, msg)` menggunakan balancer `kafka.Hash` dan `MaxAttempts: 3`.
- **Consequences**:
  - Semantik request/response sederhana: HTTP `200 OK` berarti Kafka telah menerima pesan; `500` meneruskan kegagalan broker/koneksi langsung ke pemanggil.
  - Tidak ada batching asinkron, buffer lokal, atau dead-letter queue (DLQ) di dalam layanan ini.

## ADR-004: Default Autentikasi Khusus Pengembangan Lokal (Di-override via Environment)

- **Status**: Accepted
- **Date**: 2026-11-29
- **Source**: Wawancara developer & bukti codebase ([config.go](../internal/config/config.go))
- **Context**: `LoadConfig` memiliki nilai fallback `LOGIN_USERNAME=admin`, `LOGIN_PASSWORD=admin`, dan `JWT_SECRET=kafkadesk-secret-key-2026` saat environment variable tidak diset.
- **Decision**: Mempertahankan nilai fallback tersebut khusus untuk kemudahan pengembangan lokal; deployment produksi wajib menyetel `LOGIN_USERNAME`, `LOGIN_PASSWORD`, dan `JWT_SECRET` secara eksplisit melalui konfigurasi environment.
- **Consequences**:
  - Startup lokal berjalan tanpa hambatan meskipun blok auth di `.env` belum diisi.
  - Membutuhkan disiplin konfigurasi deployment agar pod produksi selalu memakai kredensial dan secret non-default.

## ADR-005: Logging JSON ke Stdout untuk Agregasi Log Eksternal (Loki)

- **Status**: Accepted
- **Date**: 2026-11-29
- **Source**: Wawancara developer & bukti codebase ([main.go](../cmd/rest2kafka/main.go), [publish_handler.go](../internal/handler/publish_handler.go))
- **Context**: Layanan berjalan di lingkungan container di mana log dikumpulkan secara eksternal.
- **Decision**: Mengeluarkan log JSON terstruktur (`zerolog` dengan timestamp `RFC3339` dan field `service="Rest2Kafka"`) ke `os.Stdout` serta menyediakan `GET /health` untuk liveness check, dengan mengandalkan kolektor log eksternal (misalnya Loki) tanpa menyematkan SDK metrik/tracing.
- **Consequences**:
  - Footprint runtime ringan tanpa overhead instrumentasi Prometheus/OTel.
  - Observabilitas bergantung pada pipeline log eksternal (Loki).
