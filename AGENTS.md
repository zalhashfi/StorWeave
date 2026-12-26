# AGENTS.md — StorWeave

> File ini adalah **sumber aturan tunggal** (canonical) untuk **semua** agentic AI (Codex, Claude Code, Gemini CLI, GitHub Copilot, Cursor, OMP, OpenCode, Aider, dll.). File `CLAUDE.md`, `GEMINI.md`, dan `.github/copilot-instructions.md` hanya merujuk ke file ini agar tidak terjadi duplikasi atau divergensi aturan.

## Konteks Proyek

- **Bahasa & Stack:** Rust workspace (edition `2024`, resolver `3`, `rust-version = "1.85"`), lisensi `MIT`.
- **Workspace crates:**
  - `crates/core` (`storweave-core`): tipe inti, dispatcher, circuit breaker, path/error mapping.
  - `crates/index` (`storweave-index`): indeks SQLite WAL (`rusqlite`).
  - `crates/fs-linux` (`storweave-fs-linux`): adapter FUSE Linux (`fuser`).
  - `crates/backend-gdrive` (`storweave-backend-gdrive`): backend Google Drive.
  - `crates/backend-telegram` (`storweave-backend-telegram`): backend Telegram MTProto.
  - `crates/cache` (`storweave-cache`): read-cache disk.
  - `crates/cli` (`storweave`): binary CLI & mount daemon.
- **Workspace lints:** `unsafe_code = "forbid"` dan `clippy::all = "warn"` — wajib dipatuhi di semua crate (`[lints] workspace = true`).
- **Lisensi & atribusi:** Gunakan pola/kode hanya dari proyek `MIT`/`Apache-2.0` (cantumkan atribusi di `NOTICE` jika mengadopsi). Jangan menyalin kode dari proyek tanpa lisensi atau berlisensi GPL.
- **File lokal & rahasia (jangan di-commit):** `.planning/`, `.omp/`, token OAuth, sesi Telegram, serta kredensial (`TG_API_ID`, `TG_API_HASH`, dll.) tidak boleh di-`git add -f` atau masuk commit publik.

## Aturan Pengembangan Rust di Server Linux Ubuntu (Hemat SSD)

Proyek Rust ini dikerjakan di **server Linux Ubuntu** menggunakan shell `bash`/POSIX. Terapkan prinsip **hemat ruang SSD/storage dan minim siklus tulis disk** pada setiap keputusan teknis, konfigurasi, dan perintah terminal:

1. **Verifikasi Ringan, Jangan Build Penuh Berulang**
   - Gunakan `cargo check` atau `cargo clippy` untuk memverifikasi kode selama iterasi. Hindari `cargo build` atau `cargo test --no-run` kecuali benar-benar perlu menjalankan biner hasil kompilasi.
   - Saat menguji perubahan kecil, jalankan tes secara spesifik (`cargo test nama_test`, `--lib`, `-p storweave-core`, atau `--bin storweave`) alih-alih mengompilasi seluruh suite tes sekaligus.
   - Jangan menjalankan `cargo build --release` sebelum diminta secara eksplisit agar tidak menggandakan artefak `debug` dan `release` di direktori target.

2. **Optimalkan Profil Kompilasi di `Cargo.toml`**
   Pertahankan konfigurasi profil berikut di root `Cargo.toml` (tanpa mengubah bagian lain yang sudah ditetapkan):

   ```toml
   [profile.dev]
   debug = 0
   incremental = false

   [profile.dev.package."*"]
   debug = 0

   [profile.release]
   strip = true
   ```

   - `debug = 0` mencegah pembuatan simbol debug DWARF berukuran besar di dalam binary/artefak ELF setiap kali build. Gunakan `"line-tables-only"` hanya jika debugging baris kode memang dibutuhkan.
   - `incremental = false` menekan pembengkakan folder `incremental/` serta mengurangi siklus tulis SSD saat edit berulang.
   - `strip = true` memangkas simbol debug dan tabel simbol dari binary release.

3. **Disiplin Dependensi, Feature Flags, dan Paket Ubuntu**
   - Prioritaskan pustaka standar (`std`) atau crate yang sudah ada di `Cargo.toml` sebelum menambahkan dependensi baru.
   - Jika harus menambah crate baru, jelaskan singkat alasannya dan pakai `--no-default-features` serta aktifkan fitur seperlunya saja (misalnya `cargo add <crate> --no-default-features --features <fitur>`).
   - Segera hapus dependensi dan kode yang tidak lagi dipakai saat refactoring.
   - Jika perlu memasang dependensi sistem lewat `apt`, gunakan `--no-install-recommends` dan bersihkan cache paket setelah selesai:
     `sudo apt-get install -y --no-install-recommends <paket> && sudo apt-get clean`
   - Jangan memasang toolchain/target lintas platform (`rustup target add ...`) atau library berat yang tidak diminta.
   - Jika proyek bersifat hybrid dengan frontend web, gunakan `pnpm` daripada `npm` agar `node_modules/` tidak terduplikasi.

4. **Hindari Duplikasi Proyek dan Manfaatkan Cache Bersama**
   - Jangan membuat proyek Rust sementara/eksperimen terpisah hanya untuk menguji potongan kode kecil; gunakan unit test di dalam proyek yang sudah ada lalu bersihkan setelah selesai.
   - Sebelum mengubah konfigurasi build atau direktori baru, cek dulu environment dan kapasitas disk menggunakan perintah Ubuntu/POSIX:
     `env | grep -E '^(CARGO_TARGET_DIR|RUSTC_WRAPPER)='; command -v sccache; df -h .`
   - Manfaatkan `CARGO_TARGET_DIR` (saat ini diatur global ke `$HOME/.cargo-target` via `~/.cargo/config.toml`) atau `sccache` jika aktif; jangan membuat direktori target baru di luar konfigurasi tersebut.

5. **Aturan Pembersihan yang Aman untuk SSD**
   - Jangan menjalankan `cargo clean` di tengah pengembangan aktif karena memicu *full rebuild* yang membuang waktu sekaligus menambah beban tulis (write amplification) pada SSD.
   - Untuk memantau ukuran artefak secara aman, gunakan `du -sh target "$CARGO_TARGET_DIR" 2>/dev/null`.
   - Hanya sarankan atau jalankan pembersihan (`cargo clean`, `cargo-sweep`, atau `sudo apt-get autoremove`) ketika proyek selesai, lama tidak disentuh, sisa disk menipis, atau diminta secara eksplisit.

## Prinsip Kerja & Verifikasi

- Lakukan perubahan minimal dan fokus pada tugas yang diminta; jangan mengubah bagian tidak terkait.
- Jangan memakai `unsafe` (`unsafe_code = "forbid"`).
- Sebelum menyatakan selesai, verifikasi sesuai cakupan perubahan:
  - `cargo fmt --all -- --check`
  - `cargo clippy --workspace --all-targets -- -D warnings` (atau per-paket `-p <crate>`)
  - Tes spesifik yang relevan (`cargo test -p <crate> <nama_test>`)
- Jika mengubah aturan proyek ini, perbarui **`AGENTS.md`** saja agar semua agentic AI tetap sinkron.
