# AGENTS.md — Rest2Kafka

Instruksi workspace dan referensi cepat untuk AI coding agent yang bekerja di repositori `Rest2Kafka`.

## Ringkasan Proyek
`Rest2Kafka` adalah layanan REST API berbasis Go (`1.26.3`) yang menjembatani request HTTP/JSON dari berbagai aplikasi menuju beberapa cluster Apache Kafka menggunakan `segmentio/kafka-go` (`CGO_ENABLED=0`), logging terstruktur JSON dengan `zerolog`, dan autentikasi JWT HS256. Layanan ini dirancang berjalan sebagai single pod dengan log `stdout` yang dikirim ke Loki.

## Memori Proyek Dasar (`.context/`)
Baca dokumen berikut sebelum melakukan perubahan arsitektural:
- [.context/PROJECT_CONTEXT.md](.context/PROJECT_CONTEXT.md) — Tujuan proyek, batasan sistem, kendala runtime, dan konvensi.
- [.context/ARCHITECTURE.md](.context/ARCHITECTURE.md) — Diagram komponen, siklus request, konkurensi, penanganan error, dan logging.
- [.context/CODEBASE_MAP.md](.context/CODEBASE_MAP.md) — Peta navigasi per paket, dependensi, dan entry point.
- [.context/DECISIONS.md](.context/DECISIONS.md) — Catatan Keputusan Arsitektur / Architecture Decision Records (ADR, append-only).
- [.context/TODO.md](.context/TODO.md) — Daftar utang teknis (technical debt) dan backlog perbaikan.

## Perintah Utama
```bash
# Jalankan unit test
go test ./...

# Build binary
go build -o ./tmp/main ./cmd/rest2kafka/main.go

# Jalankan secara lokal (memuat .env atau ENV_PATH)
go run ./cmd/rest2kafka/main.go

# Analisis keamanan & statis (sesuai CI & pre-push)
govulncheck ./...
staticcheck ./...
gosec ./...
```

## Standar Coding & Pengiriman
- **Imports**: Kelompokkan import lokal di bawah `github.com/KAnggara75/Rest2Kafka` (`go-imports-repo -local github.com/KAnggara75/Rest2Kafka`).
- **Logging**: Gunakan `github.com/rs/zerolog/log` (JSON ke `stdout`); ikuti aturan hook `zerolog-use-stringer`.
- **Keamanan**: Jangan pernah commit `.env` atau kredensial/truststore asli. Pastikan anotasi `#nosec` minimal dan memiliki alasan yang jelas.
- **Commits**: Gunakan Conventional Commits (`feat`, `fix`, `refactor`, `docs`, `test`, `chore`, `perf`, `ci`).
- **ADRs**: Setiap perubahan arsitektural yang signifikan wajib ditambahkan (append) ke [.context/DECISIONS.md](.context/DECISIONS.md) tanpa menimpa entri yang sudah ada.
