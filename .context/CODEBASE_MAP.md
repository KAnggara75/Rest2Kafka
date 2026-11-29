# Peta Navigasi Codebase

> Klasifikasi bukti: seluruh poin di bawah berstatus **CONFIRMED** berdasarkan inspeksi langsung terhadap source code, manifest, dan konfigurasi CI/CD repositori.

## `cmd/rest2kafka`
- **Tanggung Jawab**: Entry point aplikasi; menginisialisasi logging terstruktur (`zerolog`), memuat konfigurasi environment, merangkai `kafka.Manager` -> `service.PublishService` -> `handler.Handler`, menjalankan server `net/http`, serta menangani graceful shutdown saat menerima sinyal `SIGINT`/`SIGTERM` (timeout 15 detik).
- **File Utama / Entry Point**:
  - [main.go](../cmd/rest2kafka/main.go) — Bootstrap aplikasi, setup HTTP server, penanganan sinyal OS, dan pembersihan `kafkaManager.Close()`.
- **Dependensi**: `internal/config`, `internal/handler`, `internal/kafka`, `internal/service`, `github.com/rs/zerolog`.
- **Konsumen**: Runtime container Docker (`CMD ["./rest2kafka"]` di [Dockerfile](../Dockerfile)) dan `go run` / hot-reload `.air.toml` lokal.
- **Integrasi Eksternal**: Tidak ada secara langsung (didelegasikan ke `internal/kafka` dan `net/http`).
- **Catatan Penting**: Membaca env var `ENV_PATH` (default `.env`) dan `LOG_LEVEL` (default `debug` jika tidak diset atau tidak dikenali).

## `internal/config`
- **Tanggung Jawab**: Memuat file `.env` melalui `godotenv` dan mem-parsing environment variable OS menjadi struct `Config` (`ServerConfig`, map `ClusterConfig`, `AuthConfig`).
- **File Utama / Entry Point**:
  - [config.go](../internal/config/config.go) — `LoadConfig`, `cleanQuotes`, `splitAndClean`.
  - [config_test.go](../internal/config/config_test.go) — Unit test untuk parsing konfigurasi.
- **Dependensi**: `github.com/joho/godotenv`.
- **Konsumen**: `cmd/rest2kafka/main.go`, `internal/kafka`, `internal/handler`.
- **Integrasi Eksternal**: File `.env` lokal / environment variable proses.
- **Catatan Penting**:
  - Konfigurasi multi-cluster menggunakan format env var berindeks mulai dari 0 (`KAFKA_CLUSTERS_<N>_*`), dan berhenti pada `KAFKA_CLUSTERS_<N>_NAME` pertama yang kosong.
  - Mendukung fallback typo `KAFKA_CLUSTERS_<N>_PROPERTIES_SSL_TRUSTSTORE_PASSWOR` selain `..._PASSWORD`.
  - Nilai default: `PORT=8080` (di-override menjadi `8888` di [Dockerfile](../Dockerfile)), `READ_TIMEOUT_SECONDS=15`, `WRITE_TIMEOUT_SECONDS=15`, `LOGIN_USERNAME=admin`, `LOGIN_PASSWORD=admin`, `JWT_SECRET=kafkadesk-secret-key-2026`.

## `internal/handler`
- **Tanggung Jawab**: Routing HTTP (pola method+path `http.ServeMux` Go 1.22+), serialisasi JSON request/response, middleware logging request, autentikasi/logout JWT, dan token blacklist di memori.
- **File Utama / Entry Point**:
  - [routes.go](../internal/handler/routes.go) — Registrasi rute (`RegisterRoutes`) untuk endpoint publik dan terproteksi JWT.
  - [publish_handler.go](../internal/handler/publish_handler.go) — Struct `Handler`, `HandlePublish`, `writeJSON`, `LoggingMiddleware`.
  - [publish_handler_test.go](../internal/handler/publish_handler_test.go) — Unit test untuk publish handler.
  - [auth_handler.go](../internal/handler/auth_handler.go) — `HandleLogin` (HS256 JWT, TTL 24 jam), `JWTMiddleware`, `HandleLogout`.
  - [blacklist.go](../internal/handler/blacklist.go) — `TokenBlacklist` dengan `sync.RWMutex` dan ticker pembersihan latar belakang setiap 1 menit.
  - [cluster_handler.go](../internal/handler/cluster_handler.go) — `HandleListClusters`, `HandleListTopics`.
  - [health_handler.go](../internal/handler/health_handler.go) — `HandleHealth` (`GET /health`).
- **Dependensi**: `internal/config`, `internal/model`, `internal/service`, `github.com/golang-jwt/jwt/v5`, `github.com/rs/zerolog`.
- **Konsumen**: HTTP server pada `cmd/rest2kafka/main.go`.
- **Integrasi Eksternal**: Klien HTTP yang mengonsumsi REST API.
- **Catatan Penting**: `NewTokenBlacklist()` menjalankan goroutine latar belakang (`startCleanup`) tanpa channel/context penghenti; aman untuk singleton seumur proses, namun perlu diperhatikan jika diinstansiasi berulang kali di test.

## `internal/service`
- **Tanggung Jawab**: Lapisan service tipis yang mendefinisikan interface `PublishService` dan meneruskan operasi ke `kafka.Manager`.
- **File Utama / Entry Point**:
  - [service.go](../internal/service/service.go) — Interface `PublishService` (`Publish`, `ListClusters`, `ListTopics`) dan implementasi `service`.
- **Dependensi**: `internal/kafka`, `internal/model`.
- **Konsumen**: `internal/handler` (melalui interface `PublishService`), `cmd/rest2kafka/main.go`.
- **Integrasi Eksternal**: Tidak ada secara langsung.
- **Catatan Penting**: Memisahkan handler HTTP dari `kafka.Manager` agar mudah dilakukan unit test menggunakan mock interface.

## `internal/kafka`
- **Tanggung Jawab**: Mengelola connection pool `kafka.Writer` per cluster, autentikasi SASL (`PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`), konfigurasi TLS/SSL (truststore JKS maupun sertifikat PEM lokal/HTTP(S)), publikasi pesan, dan pengambilan daftar metadata topic.
- **File Utama / Entry Point**:
  - [manager.go](../internal/kafka/manager.go) — `Manager`, `GetWriter`, `Publish`, `ListClusters`, `ListTopics`, `Close`, `parseJAASConfig`, `loadTruststore`, `loadCACert`.
- **Dependensi**: `internal/config`, `internal/model`, `github.com/segmentio/kafka-go`, `github.com/pavlo-v-chernykh/keystore-go/v4`, `github.com/rs/zerolog`.
- **Konsumen**: `internal/service`, `cmd/rest2kafka/main.go` (untuk `Close()` saat shutdown).
- **Integrasi Eksternal**: Cluster Apache Kafka / Aiven Kafka melalui TCP/TLS, serta URL sertifikat CA HTTP(S) jarak jauh (`http.Get`).
- **Catatan Penting**:
  - `kafka.Writer` dibuat secara lazy per cluster menggunakan double-checked locking (`sync.RWMutex`), `Balancer: &kafka.Hash{}`, `MaxAttempts: 3`, `ReadTimeout: 10s`, `WriteTimeout: 10s` (atau `RequestTimeoutMs`).
  - `ListTopics` menyaring topic internal yang diawali `_` (misalnya `__consumer_offsets`, `_schemas`).

## `internal/model`
- **Tanggung Jawab**: DTO request/response JSON bersama yang digunakan lintas HTTP handler, service, dan Kafka manager.
- **File Utama / Entry Point**:
  - [model.go](../internal/model/model.go) — `ClusterDetail`, `PublishRequest`, `PublishResponse`, `HealthResponse`, `ListClustersResponse`, `ListTopicsResponse`, `LoginRequest`, `LoginResponse`.
- **Dependensi**: Standard library saja.
- **Konsumen**: `internal/handler`, `internal/service`, `internal/kafka`.
- **Integrasi Eksternal**: Tidak ada.

## `.github/workflows` & File Build Root
- **Tanggung Jawab**: Pipeline CI/CD, containerisasi, hot-reload lokal, dan git hooks.
- **File Utama / Entry Point**:
  - [pipeline.yaml](../.github/workflows/pipeline.yaml) — GitHub Actions: `unit_test` (memperbarui badge coverage di `README.md` pada `main`), `security_scan` (`govulncheck`, `staticcheck`, `gosec`), `docker_build_push` (GHCR), `tag_release`.
  - [Dockerfile](../Dockerfile) — Multi-stage build (`golang:1.26.3-bookworm` -> `debian:bookworm-slim`, user non-root `appuser` UID 10001, `PORT=8888`, `TZ=Asia/Jakarta`).
  - [.pre-commit-config.yaml](../.pre-commit-config.yaml) — Pre-commit (`go-imports-repo`, `go-vet-repo-mod`, `go-mod-tidy`, `zerolog-use-stringer`) dan pre-push (`go test`, `go build`, `govulncheck`, `staticcheck`, `gosec`).
  - [.air.toml](../.air.toml) — Konfigurasi live-reload Air untuk pengembangan lokal.
