# Security Policy

## Supported Versions

Hanya branch `main` dan rilis terbaru dari `Rest2Kafka` yang menerima pembaruan keamanan.

| Version | Supported          |
| ------- | ------------------ |
| Latest release (`main`) | :white_check_mark: |
| Previous releases       | :x:                |

## Reporting a Vulnerability

Mohon **jangan** membuka public GitHub issue untuk kerentanan keamanan.

Laporkan secara privat melalui [GitHub Security Advisories](https://github.com/KAnggara75/Rest2Kafka/security/advisories/new) dengan menyertakan:
- Deskripsi kerentanan dan potensi dampaknya
- Langkah reproduksi atau proof-of-concept (tanpa menyertakan kredensial asli, file `.env`, JWT secret, atau truststore produksi)
- Versi atau commit hash yang terdampak

### Ekspektasi Tindak Lanjut
- **Konfirmasi awal:** dalam 3 hari kerja
- **Evaluasi & rencana perbaikan:** dalam 7 hari kerja
- Setelah perbaikan dirilis, advisory akan diperbarui dan dipublikasikan sesuai kesepakatan.

## Security Practices
Repositori ini menjalankan pemeriksaan keamanan otomatis melalui:
- `govulncheck`, `staticcheck`, dan `gosec` pada CI & hook `pre-push`
- **CodeQL** untuk analisis statis kode Go dan GitHub Actions
- **Dependabot** untuk pembaruan dependensi `gomod`, `github-actions`, dan `docker`
