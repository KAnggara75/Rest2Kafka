# Konteks Proyek

## Tujuan Proyek
**Rest2Kafka** adalah gateway REST API berbasis Go yang ringan agar layanan aplikasi apa pun dapat mempublikasikan pesan dan melihat daftar topic di berbagai cluster Apache Kafka secara dinamis melalui HTTP/JSON, tanpa perlu menyematkan library klien Kafka atau mengelola kredensial SASL/TLS/JKS di masing-masing aplikasi pemanggil.

## Batasan Sistem
- **Dalam Ruang Lingkup (In Scope)**:
  - REST API HTTP/JSON untuk health check, autentikasi/logout JWT, daftar cluster, daftar topic, dan publikasi pesan secara sinkron.
  - Manajemen koneksi multi-cluster Kafka (`kafka.Manager`), autentikasi SASL (`PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`), serta pemuatan TLS truststore (`.jks`) / CA PEM.
  - Logging terstruktur JSON ke `stdout`.
- **Di Luar Ruang Lingkup (Out of Scope)**:
  - Konsumsi pesan Kafka / consumer group.
  - Pembuatan atau penghapusan topic, maupun manajemen Schema Registry.
  - Penyimpanan sesi/token terdistribusi, antrean asinkron, atau persistensi DLQ.

## Aktor Utama
- **Layanan Aplikasi (App Services)**: Microservice atau tooling eksternal yang memanggil `/api/v1/login`, `/api/v1/clusters`, `/api/v1/{clusterName}/topic`, `/api/v1/publish/{clusterName}/{topic}`, dan `/api/v1/logout`.
- **Cluster Kafka**: Broker Apache Kafka / Aiven Kafka tujuan yang dikonfigurasi melalui environment variable `KAFKA_CLUSTERS_<N>_*`.
- **Agregator Log (Loki)**: Stack observabilitas eksternal yang mengumpulkan log JSON dari `stdout` container.

## Konsep Domain & Glosarium
- **Cluster (`ClusterConfig` / `ClusterDetail`)**: Grup broker Kafka bernamakan (`KAFKA_CLUSTERS_<N>_NAME`) dengan konfigurasi `BootstrapServers`, SASL, dan TLS tersendiri.
- **Publish (`PublishRequest`)**: Penulisan sinkron berisi `key` (opsional, di-hash untuk penentuan partisi) dan `value` (string wajib) ke `{clusterName}/{topic}`.
- **Token Blacklist (`TokenBlacklist`)**: Map di memori berisi JWT yang telah dicabut hingga waktu `exp`-nya, dibersihkan setiap 1 menit.

## Sistem Eksternal
- **Broker Kafka**: Terhubung melalui TCP/TLS menggunakan `github.com/segmentio/kafka-go`.
- **URL Sertifikat CA Jarak Jauh**: Endpoint HTTP(S) opsional pada `KAFKA_CLUSTERS_<N>_PROPERTIES_SSL_CA_LOCATION` yang diunduh saat inisialisasi writer.
- **GitHub Container Registry (`ghcr.io`)**: Registry tujuan untuk build Docker image pada CI/CD ([pipeline.yaml](../.github/workflows/pipeline.yaml)).

## Lingkungan Runtime & Kendala
- **Bahasa / Runtime**: Go `1.26.3` ([go.mod](../go.mod)), dikompilasi dengan `CGO_ENABLED=0`.
- **Container Image**: `debian:bookworm-slim`, user non-root `appuser` (UID `10001`), default `PORT=8888` (`8080` di `config.go` jika `PORT` tidak diset), `TZ=Asia/Jakarta` ([Dockerfile](../Dockerfile)).
- **Topologi Deployment**: Hanya 1 pod / single-replica (`CONFIRMED` melalui wawancara developer).
- **Jaminan Pengiriman**: Penulisan sinkron per-request dengan `MaxAttempts: 3` (`CONFIRMED`).

## Konvensi Coding & Standar
- **Gaya Kode & Hooks** ([.pre-commit-config.yaml](../.pre-commit-config.yaml)):
  - `go-imports-repo` dengan `-local github.com/KAnggara75/Rest2Kafka`
  - `go-vet-repo-mod`, `go-mod-tidy`, `zerolog-use-stringer`
  - Quality gate pre-push: `go test ./...`, `go build`, `govulncheck ./...`, `staticcheck ./...`, `gosec ./...`
- **CI/CD** ([pipeline.yaml](../.github/workflows/pipeline.yaml)):
  - Menjalankan `unit_test` (cek ambang batas coverage dan pembaruan otomatis badge `README.md` di branch `main`), `security_scan` (`govulncheck`, `staticcheck`, `gosec`), `docker_build_push`, dan pembuatan tag rilis patch otomatis.
- **Commits**: Conventional Commits (`feat`, `fix`, `refactor`, `docs`, `test`, `chore`, `perf`, `ci`).

## Keterbatasan yang Diketahui
- **Kendala Single-Replica**: `TokenBlacklist` berada di memori; scaling horizontal akan memerlukan store eksternal bersama (misalnya Redis) agar pencabutan JWT konsisten.
- **Tanpa Persistensi Lokal**: Tidak ada buffer retry persisten; jika 3 kali percobaan tulis ke Kafka gagal, pemanggil HTTP menerima `500 Internal Server Error` dan harus melakukan retry sendiri.
- **Kredensial Fallback Dev**: `config.go` memakai default `admin`/`admin` dan `JWT_SECRET` hardcoded jika env var kosong; produksi wajib mengisinya secara eksplisit.
- **Unduhan CA Jarak Jauh**: `loadCACert` di [manager.go](../internal/kafka/manager.go) memakai `http.Get` tanpa timeout khusus saat `SSL_CA_LOCATION` berupa URL HTTP(S).
