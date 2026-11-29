# Daftar TODO & Utang Teknis Proyek

## 1. Tugas Mendesak (Immediate Tasks)
_Tugas mendesak yang memengaruhi keandalan, keamanan, atau eksekusi langsung._
- [ ] Pastikan manifest/secret deployment produksi selalu menimpa `LOGIN_USERNAME`, `LOGIN_PASSWORD`, dan `JWT_SECRET` agar fallback dev di [config.go](../internal/config/config.go#L140-L152) tidak pernah terpakai di produksi.

## 2. Anotasi Kode yang Ada (TODO / FIXME)
_Anotasi yang ditemukan langsung di dalam source code._
- Tidak ditemukan (`grep` di `cmd/`, `internal/`, `.github/`, dan `Dockerfile` menghasilkan 0 temuan).

## 3. Utang Teknis & Perbaikan Struktural
_Inisiatif arsitektural dan refactoring jangka panjang._
- [ ] [manager.go](../internal/kafka/manager.go#L328-L335): Ganti `http.Get(location)` di `loadCACert` dengan `http.Client` yang memiliki batas timeout eksplisit (dan opsi validasi HTTPS-only).
- [ ] [blacklist.go](../internal/handler/blacklist.go#L15-L22): Tambahkan mekanisme `Close()` / `context.Context` untuk menghentikan goroutine `TokenBlacklist.startCleanup` agar tidak terjadi kebocoran goroutine jika beberapa instance `Handler` dibuat dalam test.
- [ ] [pipeline.yaml](../.github/workflows/pipeline.yaml#L39-L41): Selaraskan skrip ambang batas coverage CI (`cov < 10`) dengan komentarnya (`75% threshold`) atau naikkan batas minimum seiring bertambahnya cakupan unit test (`internal/kafka`, `internal/service`, dan `auth_handler.go` belum memiliki unit test khusus).
- [x] [README.md](../README.md): Dokumentasi endpoint API telah diperbarui menyertakan tabel rute, `POST /api/v1/login`, `POST /api/v1/logout`, kebutuhan header `Authorization: Bearer <token>`, serta struktur direktori terkini.
