# Arsitektur Sistem

> Klasifikasi bukti: **CONFIRMED** kecuali ditandai secara eksplisit sebagai **INFERRED**.

## 1. Pola Arsitektur
- **Layered Monolith (`CONFIRMED`)**: Pemisahan lapisan yang bersih antara `handler` (transport HTTP & autentikasi) -> `service` (interface `PublishService`) -> `kafka` (`Manager` connection pool & protokol) -> `model` (DTO) & `config` (env loader), yang dirangkai di [main.go](../cmd/rest2kafka/main.go).

## 2. Arsitektur Komponen

```mermaid
graph TD
    Client["HTTP Client"] -->|"HTTP/JSON"| Logging["LoggingMiddleware"]
    Logging -->|"Mux Routing"| Auth["Auth & JWTMiddleware"]
    Auth -->|"POST /api/v1/login"| Login["HandleLogin"]
    Auth -->|"GET /health"| Health["HandleHealth"]
    Auth -->|"Rute Terproteksi"| Handlers["Publish / Cluster / Topic Handlers"]
    Handlers -->|"Cek di Memori"| Blacklist["TokenBlacklist (pembersihan 1m)"]
    Handlers -->|"Interface PublishService"| Service["service.PublishService"]
    Service -->|"Delegasi"| Manager["kafka.Manager"]
    Manager -->|"Lazy Writer Pool (RWMutex)"| Writer["segmentio/kafka-go Writer & Client"]
    Writer -->|"TCP / SASL / TLS"| Kafka[("Kafka Clusters")]
    Manager -->|"JKS / PEM Lokal / PEM HTTPS"| Certs["Truststore & CA Loader"]
```

## 3. Alur Request & Data
1. **Ingress**: `http.Server` menerima request -> `handler.LoggingMiddleware` membungkus `http.ResponseWriter` untuk menangkap status code dan mengukur durasi (`publish_handler.go`).
2. **Routing**: `http.ServeMux` Go mencocokkan pola method + path (`routes.go`):
   - Publik: `GET /health`, `POST /api/v1/login`
   - Terproteksi JWT: `POST /api/v1/publish/{clusterName}/{topic}`, `GET /api/v1/clusters`, `GET /api/v1/{clusterName}/topic`, `POST /api/v1/logout`
3. **Autentikasi (`auth_handler.go`)**:
   - `HandleLogin` membandingkan kredensial dengan `AuthConfig` dan menerbitkan JWT HS256 dengan klaim `sub`, `iat`, `exp` (24 jam).
   - `JWTMiddleware` mengekstrak `Bearer <token>`, memastikan token tidak berada di `TokenBlacklist`, lalu memvalidasi signature HMAC dan masa berlaku.
   - `HandleLogout` mem-parsing klaim `exp` token tanpa verifikasi dan menyimpannya di `TokenBlacklist` hingga kedaluwarsa.
4. **Publikasi & Penemuan Topic (`publish_handler.go`, `cluster_handler.go`, `manager.go`)**:
   - `HandlePublish` men-decode `PublishRequest` (`key`, `value`), memvalidasi `value != ""`, dan memanggil `svc.Publish(ctx, clusterName, topic, key, value)`.
   - `kafka.Manager.GetWriter` membuat dan menyimpan cache `*kafka.Writer` secara lazy per cluster menggunakan konfigurasi SASL (`PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`) dan TLS (`.jks` via `keystore-go` atau PEM via file lokal / `http.Get`).
   - `writer.WriteMessages(ctx, msg)` mengirim pesan secara sinkron menggunakan balancer `kafka.Hash` dan maksimal 3 percobaan (`MaxAttempts: 3`).

## 4. Konkurensi & Manajemen Resource (`CONFIRMED`)
- **Kafka Writer Pool (`internal/kafka/manager.go`)**: Dilindungi oleh `sync.RWMutex` dengan pola double-checked locking (fast path `RLock` -> path pembuatan `Lock`). Writer digunakan ulang lintas request dan ditutup saat shutdown melalui `defer kafkaManager.Close()` di `main.go`.
- **JWT Blacklist (`internal/handler/blacklist.go`)**: `TokenBlacklist` menggunakan `sync.RWMutex` untuk pembacaan/penulisan konkuren dan menjalankan goroutine latar belakang (`go tb.startCleanup(1 * time.Minute)`) untuk menghapus token yang kedaluwarsa.
- **Graceful Shutdown (`cmd/rest2kafka/main.go`)**: Menangkap `os.Interrupt` / `syscall.SIGTERM`, menghentikan `http.Server` dengan timeout context 15 detik (fallback ke `server.Close()`), lalu menutup seluruh Kafka writer.

## 5. Penanganan Error & Toleransi Kesalahan (`CONFIRMED`)
- **Lapisan HTTP**: Mengembalikan JSON `model.PublishResponse{Status: "error", Message: ...}` dengan `400 Bad Request` untuk payload tidak valid/field wajib kosong, `401 Unauthorized` untuk kegagalan autentikasi, dan `500 Internal Server Error` untuk error service/Kafka.
- **Lapisan Kafka**: Membungkus error dengan `fmt.Errorf("...: %w", err)`. `kafka.Writer` melakukan retry hingga `MaxAttempts: 3` dengan `ReadTimeout: 10s` dan `WriteTimeout: 10s` (atau `RequestTimeoutMs` jika dikonfigurasi).
- **Lapisan Konfigurasi**: Fail-fast jika env var integer tidak valid (`PORT`, `READ_TIMEOUT_SECONDS`, `WRITE_TIMEOUT_SECONDS`); mencatat `Fatal` di `main.go`.

## 6. Observabilitas & Telemetri (`CONFIRMED`)
- **Logging**: `github.com/rs/zerolog` menulis JSON ke `os.Stdout` dengan timestamp `RFC3339` dan field statis `service="Rest2Kafka"`.
- **Log Akses HTTP**: `LoggingMiddleware` mencatat `method`, `path`, `status`, `duration`, dan `client` (`RemoteAddr`).
- **Log Kafka**: Mencatat inisialisasi writer, jumlah topic dari metadata, dan hasil publikasi (`cluster`, `topic`, `partition`, `offset`, `key`, `elapsed`).
- **Metrik / Tracing**: Tidak diimplementasikan (mengandalkan agregasi log eksternal seperti Loki).

## 7. Batasan Data & Domain (`CONFIRMED`)
- `internal/model/model.go` mendefinisikan seluruh DTO JSON HTTP (`PublishRequest`, `PublishResponse`, `ClusterDetail`, `ListClustersResponse`, `ListTopicsResponse`, `LoginRequest`, `LoginResponse`, `HealthResponse`).
- `internal/config/config.go` mengisolasi konfigurasi environment (`Config`, `ServerConfig`, `ClusterConfig`, `AuthConfig`) dari `model` dan internal `kafka`.
- `internal/service/service.go` mengekspos interface `PublishService` sehingga `internal/handler` tidak bergantung langsung pada `internal/kafka`.
