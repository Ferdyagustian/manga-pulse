# MANGA-PULSE — Design & Integration Specification (v2)

> **Status:** Final Spec v2 — siap direview/disetujui sebelum masuk `writing-plans` & implementasi **Fase A** (repo `manga-pulse` mandiri; repo `Web-Portofolio` ditautkan nanti saat Fase B).  
> **Tanggal:** 2026-12-22  
> **Repositori Producer:** `Ferdyagustian/manga-pulse` (workspace lokal saat ini: `d:\manga pulse` — disarankan rename ke `d:\manga-pulse` sebelum `git init`).  
> **Repositori Consumer:** `Web-Portofolio` (`https://slowwalkferdy.site`).  
> **Biaya & Syarat Pembayaran:** **\$0 / bulan, tanpa kartu kredit** (seluruh layanan berjalan di GitHub Free untuk repo publik — tanpa Cloudflare R2).

---

## 1. Tujuan, *Why*, & Positioning Jujur

### Intent
Membangun *data product* publik mandiri (**MANGA-PULSE**) yang mengambil snapshot tren & metadata manga/manhwa/manhua dari AniList GraphQL setiap 6 jam, memvalidasinya lewat kontrak ketat (`Pydantic` + `JSON Schema`), menyimpannya sebagai histori *time-series* terkompaksi di **Parquet/DuckDB** tanpa membebani repositori Git, dan mengekspor JSON ringan untuk dikonsumsi **Next.js ISR** di `slowwalkferdy.site`.

### Positioning Portofolio (Jujur & Tidak Overclaim)
- **Target Peran:** `VOL.08` di `slowwalkferdy.site`.
- **Posisi Teknis yang Jujur:** **Scheduled Time-Series Snapshots, Data Contracts & Pipeline Observability (DuckDB/Parquet)** — **BUKAN** *Streaming-Ready* (tidak ada Kafka/Redpanda).
- **Diferensiasi dari Proyek yang Sudah Live di `slowwalkferdy.site`:**
  - `VOL.01` (`DIS ONE`): Airflow + Docker + Azure Blob + Pandera untuk ETL saham IDX.
  - `VOL.05` (`JOSE`): Serverless Medallion lakehouse untuk data lowongan kerja tech Indonesia.
  - `VOL.07` (`OMNIMANHWA`): Bot scraping 24/7 + 3-tier AI alias matching untuk notifikasi chapter manhwa.
  - `VOL.08` (`MANGA-PULSE`): **Data product lintas repositori** berbasis API publik terjadwal, *schema contract* bersama (`JSON Schema v1`), *row-level quarantine*, *circuit breaker*, *idempotent upsert*, DuckDB + Parquet terkompaksi tanpa bloat Git, *freshness observability*, dan *robust anomaly detection* (Median/MAD).
- **Catatan Slot Live:** Saat ini `VOL.08` di `slowwalkferdy.site` adalah slot teaser (`VOL.08 // NEXT ARC · 次巻予告 · YOUR PROJECT COULD BE NEXT.`) dan section `04 CONTACT` bertuliskan `LET'S BUILD VOLUME 08`. Saat `VOL.08` rilis, teaser & copy tersebut digeser ke `VOL.09`.

### Goals
1. Pipeline otomatis 24/7 gratis, tanpa kartu kredit, dan tanpa bloat `.git`.
2. Kontrak JSON v1 stabil, tervalidasi di *producer* (Python) dan *consumer* (TypeScript).
3. Kejujuran data penuh: label metrik asli AniList (`TRENDING`, `POPULAR`, `SCORE`), pemisahan `dataAsOf` vs `exportedAt`, badge `LIVE` / `STALE` / `FALLBACK`, dan `zScore: null` sampai baseline statistik sah (`n >= 28`).
4. Halaman homepage preview (`/`) tetap ringan (tanpa 10 cover eksternal, tanpa library chart berat, tanpa fetch langsung ke AniList dari browser).

### Non-Goals (Sengaja Dikeluarkan dari MVP)
- Tidak ada **Redpanda / Kafka / `docker-compose.yml` streaming** (diganti catatan *trade-off* batch cron vs real-time streaming di `README.md`).
- Tidak ada **Cloudflare R2** atau layanan ber-kartu kredit.
- Tidak ada **Pandera / Pandas** (diganti `Pydantic` + SQL checks di `DuckDB`).
- Tidak ada **`data/curated/all_time_sales.json`** (Oricon/print sales) di MVP.
- Tidak ada **backfill `MediaTrend`** di MVP (mulai jujur dari snapshot baru).
- Tidak ada **Light Novel (`format: NOVEL`)** di chart MVP (filter eksplisit `MANGA` & `ONE_SHOT`).
- Tidak ada *scraping* panel manga atau gambar berhak cipta.

### Anti-Goals (Gagal Secara Desain Walaupun Kode Jalan)
- Mengklaim "Streaming-Ready" untuk cron 6 jam.
- Meng-commit file Parquet biner ke branch Git setiap run.
- Menggunakan `raw.githubusercontent.com` sebagai endpoint produksi.
- Menimpa `pulse-latest.json` atau Parquet histori dengan data kosong/rusak saat AniList error.
- Menampilkan `zScore` palsu pada sampel kecil (`n < 28`) atau menandai semua 10 judul sebagai `NEW` pada snapshot pertama.
- Menganggap `isAdult: false` otomatis bebas konten `Ecchi` (didokumentasikan eksplisit).

---

## 2. Pendekatan Arsitektur yang Dipertimbangkan

| Pendekatan | Ringkasan | Trade-off | Keputusan |
|---|---|---|---|
| **A. Lean MVP (GitHub Pages + JSON saja)** | 1 query alias → Pydantic → `pulse-latest.json` di Pages tanpa Parquet. | Paling sederhana, tapi kehilangan showcase DuckDB/Parquet histori. | Tidak dipilih |
| **B. Cloudflare R2 + Custom Domain** | Parquet + JSON di R2 (10 GB, 10M reads gratis, zero egress). | Terbaik secara teknis untuk object storage, **tapi wajib kartu kredit/PayPal** di file. | Ditolak (syarat tanpa CC) |
| **C. Blueprint asli (branch `data` + Pandera + Redpanda)** | Commit Parquet biner per run ke Git + `raw.githubusercontent.com` + Docker Redpanda. | `.git` membengkak permanen, rate-limit `raw`, Redpanda tidak relevan untuk cron 6 jam, bug `z-score`. | Ditolak |
| **D. Zero-CC Best Practice: GitHub Pages (`deploy-pages@v4`) + GitHub Releases (Compacted Parquet)** | JSON dilayani via artifact GitHub Pages; Parquet terkompaksi 1 file/tahun disimpan di Release tag `data-latest` (+ backup rolling). | **\$0, tanpa kartu kredit, tanpa akun baru, nol bloat `.git`, nol small-files problem.** Trade-off: bukan object storage skala besar (cukup untuk ~1–3 MB/tahun); jalur migrasi ke Hugging Face Datasets / R2 dicatat di README. | **DIPILIH** |

---

## 3. Arsitektur Sistem (End-to-End)

```mermaid
flowchart LR
    A["AniList GraphQL API<br/>(1 Aliased POST, Free, No Key)"] --> B["GitHub Actions Cron<br/>(17 */6 * * * UTC)"]
    B --> C["Python Collector<br/>(httpx + Backoff/Jitter)"]
    C --> D["Pydantic Boundary Validator<br/>(Row Quarantine + Circuit Breaker)"]
    D --> E["DuckDB + ZSTD Parquet<br/>(Idempotent Upsert, 1 File/Tahun)"]
    E --> F["GitHub Releases<br/>(tag: data-latest + backup artifact)"]
    E --> G["Analytics Engine (DuckDB SQL)<br/>(rankDelta + Robust MAD Z-Score)"]
    G --> H["pulse-latest.json +<br/>pulse.v1.schema.json"]
    H --> I["GitHub Pages<br/>(actions/deploy-pages@v4)"]
    I --> J["Web-Portofolio (Next.js ISR)<br/>revalidate: 21600, timeout: 8000ms"]
    J --> K["Homepage / (Top-10 Banzuke)"]
    J --> L["Route /pulse (Full Radar + Health)"]
```

### Detail Operasional Kunci (Zero-CC & Anti-Trap)
1. **Serving JSON via `actions/deploy-pages@v4` (BUKAN branch `gh-pages` & BUKAN `raw.githubusercontent.com`):**
   - URL publik: `https://ferdyagustian.github.io/manga-pulse/pulse-latest.json`
   - Skema kontrak publik: `https://ferdyagustian.github.io/manga-pulse/pulse.v1.schema.json`
   - Keunggulan: tidak mengotori branch Git, **bebas dari soft limit 10 builds/jam**, invalidasi CDN Fastly otomatis ~30–60 detik setelah deploy, bandwidth soft limit ~100 GB/bulan.
2. **Storage Parquet via GitHub Releases (`data-latest`) + Backup Aman:**
   - 3 kategori × 25 item × 4 run/hari = **300 baris/hari (~109.500 baris/tahun, ~1–3 MB ZSTD Parquet/tahun)**.
   - Nama file per tahun: `manga_pulse_YYYY.parquet` (nol *small-files problem*, nol bloat `.git`).
   - **Prosedur update aman (hindari kehilangan data saat gagal upload di tengah `--clobber`):**
     1. Download **semua** asset `manga_pulse_*.parquet` dari tag `data-latest` (tiap tahun hanya ~1–3 MB; jika run pertama sama sekali, mulai tabel kosong). Ini mencegah reset `snapshotsStored` / `zScoreReady` / `baseline` saat pergantian tahun (mis. `2026-12-31` → `2027-01-01`).
     2. Simpan salinan file tahun aktif (`manga_pulse_YYYY.parquet`) sebelumnya sebagai backup workflow artifact (retensi 30 hari).
     3. Lakukan idempotent upsert di DuckDB hanya untuk partisi tahun berjalan (`manga_pulse_YYYY.parquet`) dengan `PRIMARY KEY` logis `(snapshot_slot, category, anilist_id)`. Analitik membaca gabungan semua tahun (`read_parquet('.../*.parquet', union_by_name=true)`).
     4. Jalankan SQL integrity check + pastikan jumlah baris **pada slot sebelumnya (`snapshot_slot != current_slot`) tidak menyusut** dibanding file sebelumnya *(keputusan teknis: memungkinkan re-run terdegradasi pada slot yang sama selama masih lolos circuit breaker)*.
     5. Upload file tahun berjalan ke `manga_pulse_YYYY_prev.parquet` sebagai backup rolling (copy dari input sebelumnya), lalu upload hasil baru sebagai `manga_pulse_YYYY.parquet` menggunakan `gh release upload data-latest ... --clobber` **setelah** validasi lulus.
   - File lama/tahunan (`manga_pulse_2026.parquet`, dst.) tetap tersimpan di Release yang sama.
3. **Pencegahan 60-Day Cron Auto-Disable:**
   - Deploy Pages dan upload Release **tidak** dihitung sebagai aktivitas commit Git oleh GitHub.
   - Tambahkan step kondisional di akhir workflow: jika commit terakhir di `main` berumur **>= 30 hari**, tulis tanggal UTC terbaru ke `.github/keepalive.txt` lalu commit + push menggunakan `GITHUB_TOKEN` (`permissions: contents: write` khusus job/step tersebut).
   - Commit lewat `GITHUB_TOKEN` **verified** mereset timer 60 hari GitHub dan tidak memicu loop workflow rekursif. Hasilnya maksimal hanya ~12 commit teks 1 baris/tahun.
4. **Concurrency & Jadwal Cron:**
   - Offset dari menit `:00`: `cron: '17 */6 * * *'` (menghindari lonjakan antrean GitHub Actions di awal jam).
   - `concurrency: { group: manga-pulse-ingest, cancel-in-progress: false }` agar cron & `workflow_dispatch` manual tidak bertabrakan saat menimpa Release Parquet.
   - Default `permissions: contents: read` di level workflow; elevate `contents: write` dan `pages: write` / `id-token: write` hanya pada job yang membutuhkan.
5. **Test Day-1 untuk Risiko Blokir Cloudflare AniList:**
   - GitHub Actions berjalan di IP datacenter publik (Azure) yang sesekali kena `403`/`429` dari Cloudflare di depan `graphql.anilist.co`.
   - Fase A **wajib** menguji 1 `workflow_dispatch` di runner GitHub Actions sejak hari pertama sebelum membangun UI di `Web-Portofolio`.

---

## 4. Sumber Data, Query GraphQL & Etika

### Endpoint & 1 Aliased Request
- Endpoint: `POST https://graphql.anilist.co` (publik, tanpa token).
- Kirim **1 HTTP request ber-alias** (bukan 3 request terpisah) untuk hemat kuota saat limit AniList turun ke **30 req/menit**:

```graphql
query ($perPage: Int) {
  trending: Page(page: 1, perPage: $perPage) {
    media(type: MANGA, format_in: [MANGA, ONE_SHOT], sort: [TRENDING_DESC], isAdult: false) {
      ...MediaFields
    }
  }
  popular: Page(page: 1, perPage: $perPage) {
    media(type: MANGA, format_in: [MANGA, ONE_SHOT], sort: [POPULARITY_DESC], isAdult: false) {
      ...MediaFields
    }
  }
  score: Page(page: 1, perPage: $perPage) {
    media(type: MANGA, format_in: [MANGA, ONE_SHOT], sort: [SCORE_DESC], isAdult: false) {
      ...MediaFields
    }
  }
}

fragment MediaFields on Media {
  id
  title {
    english
    romaji
  }
  countryOfOrigin
  format
  status
  genres
  trending
  popularity
  averageScore
  chapters
  siteUrl
}
```

### Kebijakan Retry, Timeout & Header
- Timeout HTTP: `15 detik`.
- Header `User-Agent`: identifikasi jujur (`manga-pulse/1.0 (+https://github.com/Ferdyagustian/manga-pulse)`).
- Baca `X-RateLimit-Remaining` dan `X-RateLimit-Reset` (dan `Retry-After` bila ada) dan log ke stdout.
- Retry maksimal 3× dengan *exponential backoff + jitter* **hanya** untuk `429`, `5xx`, dan timeout jaringan.
- Jika menerima **`403`** (tantangan Cloudflare/block), **fail fast tanpa spam retry** agar tidak memperpanjang blokir IP.

### Aturan Kejujuran & Etika Data
- Definisi jujur tiap kategori:
  - **`TRENDING`**: aktivitas pengguna AniList dalam **~1 jam terakhir** (bukan angka penjualan cetak Oricon).
  - **`POPULAR`**: total pengguna yang menyimpan judul di daftar AniList.
  - **`SCORE`**: rata-rata rating komunitas AniList (`0..100`, bisa `null`).
- Filter konten: `isAdult: false` menyaring konten dewasa eksplisit, **namun tidak otomatis mengecualikan genre `Ecchi`** menurut klasifikasi AniList (dicatat di README). *(Keputusan builder/user bila nanti ingin deny-list genre tambahan.)*
- Atribusi wajib: setiap judul menautkan ke `siteUrl` resmi AniList dan UI menampilkan kredit teks `"Data from AniList"`.

---

## 5. Validasi (`Pydantic`), Quarantine, Circuit Breaker & Idempotency

### Trust Boundary (Producer)
- Validasi setiap row di boundary JSON menggunakan **Pydantic v2**:
  - `anilist_id: int > 0`
  - `title`: `english.strip()` jika tidak kosong, fallback `romaji.strip()`; wajib non-empty.
  - `country_of_origin`: string 2–8 char (normalisasi uppercase; default `"UNKNOWN"` jika null).
  - `format`: `Literal["MANGA", "ONE_SHOT"]` (karantina jika di luar filter).
  - `status`: string enum AniList (`FINISHED`, `RELEASING`, `NOT_YET_RELEASED`, `CANCELLED`, `HIATUS`, atau fallback string).
  - `genres`: list string maksimal 3 genre pertama untuk export JSON (simpan penuh atau max 5 di Parquet — keputusan builder).
  - `trending >= 0`, `popularity >= 0`.
  - `average_score: int | None` dalam rentang `0..100`.
  - `chapters: int | None` dengan constraint `>= 0` jika tidak null.
  - `site_url`: parsing dengan `urllib.parse.urlparse` → wajib `scheme == "https"`, `netloc == "anilist.co"`, dan `path.startswith("/manga/")`.
- **Simpan nilai `rank` asli dari posisi list API** (1..25) sebelum sorting/re-rank.

### Semantik Partial Quarantine & Circuit Breaker
- Row yang gagal validasi Pydantic tidak menjatuhkan seluruh run: row tersebut dihitung ke `rowsQuarantined` (beserta alasan sanitasi di log CI), dan row valid tetap diproses serta di-rank ulang `1..N` per kategori.
- **Circuit Breaker (anti-overwrite data rusak):** workflow **wajib gagal (exit non-zero)** dan **TIDAK** menimpa Release Parquet maupun deploy GitHub Pages jika salah satu kondisi ini terpenuhi:
  1. Salah satu dari 3 kategori mengembalikan `< 10` row valid.
  2. Total `rowsQuarantined / totalRawRows > 0.50` (indikasi *schema drift* atau respons korup dari AniList).
  3. Respons GraphQL memuat `errors` tanpa data lengkap.
- Saat circuit breaker aktif, GitHub Pages tetap melayani snapshot valid terakhir sampai masalah diperbaiki, dan badge `STALE` di UI otomatis muncul bila usia `dataAsOf` melewati batas.

### Idempotency & Slot Waktu
- `snapshot_slot`: floor timestamp UTC ke kelipatan 6 jam (`00:00Z`, `06:00Z`, `12:00Z`, `18:00Z`), format ISO-8601 UTC.
- Kunci unik logis di Parquet: `(snapshot_slot, category, anilist_id)`.
- Re-run manual (`workflow_dispatch`) pada slot 6 jam yang sama akan **mengganti (upsert)** baris untuk slot tersebut — tidak menggandakan histori dan tidak merusak perhitungan `rankDelta` / `zScore`.
- SQL sanity check DuckDB sebelum upload: pastikan nol duplikat pada `(snapshot_slot, category, anilist_id)`, nol `site_url` non-AniList, dan `COUNT(*)` untuk seluruh **slot sebelumnya** (`snapshot_slot != current_slot`) `>=` file tahun berjalan sebelumnya (slot saat ini diatur oleh circuit breaker).

---

## 6. Spesifikasi Analitik (`rankDelta`, `momentumScore`, `Robust Z-Score`)

### 1. `rankDelta` & `prevRank`
- Bandingkan `snapshot_slot` terbaru (`t`) dengan **snapshot tersimpan tepat sebelumnya** (`t_prev`).
- Jika `t_prev` tidak ada (**run pertama**): `rankDelta = { kind: "baseline" }`, `prevRank = null`, `comparisonWindow = null`. (Jangan tampilkan 10 badge `NEW` palsu.)
- Jika `t_prev` ada:
  - `comparisonWindow`: string durasi jujur dalam jam antara `t_prev` dan `t` (mis. `"6h"`, atau `"12h"` jika 1 cron sempat terlewat).
  - Judul ditemukan di Top 25 kategori yang sama pada `t_prev`:
    - `prevRank > rank` → `{ kind: "up", amount: prevRank - rank }`
    - `prevRank < rank` → `{ kind: "down", amount: rank - prevRank }`
    - `prevRank === rank` → `{ kind: "same" }`
  - Judul **tidak** ada di Top 25 pada `t_prev` → `{ kind: "new" }`, `prevRank = null` *(UI memberi tooltip/keterangan bahwa `NEW` berarti baru masuk Top 25 dibanding snapshot sebelumnya).*

### 2. `momentumScore` (`0..100`)
- Untuk bar visual sederhana di tiap kategori: normalisasi (`value / max_in_category_top25 * 100`) pada metrik utama kategori (`trending` untuk `TRENDING`, `popularity` untuk `POPULAR`, `averageScore` untuk `SCORE`).
- Jika pembagi `0` atau semua nilai sama (mis. semua `null`), set `0` (hindari `NaN` / `Infinity`).

### 4. `trendingSeries` (Time-Series 28 Snapshot)
- Ambil maksimal **28 `snapshot_slot` unik terakhir** (urut menaik) dari gabungan file Parquet.
- Untuk setiap judul yang berada di **Top 10 `trending` pada snapshot `t`**, buat satu entry `{ anilistId, title, points }` berisi nilai `{ slot, rank, trending }` pada tiap slot tersebut.
- Bila judul tidak masuk Top 25 pada salah satu slot, isi `rank: null, trending: null` (**tanpa interpolasi**).

### 3. `Robust Z-Score` (Median / MAD) untuk `trending`
- Menggantikan z-score mean/std standar yang rusak pada sampel kecil (`n = 4` maks hanya `1.50` untuk sample std `ddof=1`) dan data *count* miring.
- Syarat aktivasi (semua harus terpenuhi, selain itu `zScore = null`):
  1. Jumlah snapshot historis unik **untuk keseluruhan kategori `trending`** (`snapshotsStored`) `>= 28` (~7 hari × 4 run/hari).
  2. Jumlah titik historis **khusus `anilist_id` tersebut** pada jendela **28 snapshot terakhir sebelum `t`** `>= 14` (baseline dihitung dari histori sebelumnya *tanpa* menyertakan titik `t` sendiri agar lonjakan tidak memengaruhi baseline-nya sendiri).
  3. Nilai `trending` saat ini `>= 10` (mencegah noise `1 → 5` terlihat viral).
- Rumus:
  $$\text{MAD} = \text{median}(|x_i - \text{median}(x)|)$$
  $$\text{zScore} = \frac{0.6745 \times (x_t - \text{median}(x))}{\text{MAD}}$$
- Guard **`MAD == 0`:** return `null` (jangan bagi dengan nol, jangan pakai konstanta epsilon tersembunyi yang meledakkan skor).
- `zScore` pada kategori **`popular`** dan **`score`** selalu diisi **`null`** *(keputusan teknis: jangan cross-join `trending` z-score ke tab lain agar semantik tiap kategori tetap murni)*.
- `topSpike`: item dengan `zScore` tertinggi **dari kandidat Top 25 kategori `trending`** yang memenuhi `zScore !== null && zScore >= 3.5` (standar *outlier* untuk Robust Z-Score); sertakan field `inTop10: boolean` (keputusan default spec: **kandidat Top 25**, tandai `rank` & `inTop10`). Jika belum ada yang memenuhi syarat, `topSpike = null`.

---

## 7. Kontrak Data Bersama (`pulse.v1.schema.json` & TypeScript)

Satu sumber kebenaran: repo `manga-pulse` menghasilkan **`pulse.v1.schema.json`** (via Pydantic `model_json_schema()`) dan mempublikasikannya bersama `pulse-latest.json` di GitHub Pages. Kedua repo memvalidasi fixture terhadap skema ini.

```ts
// Referensi kontrak untuk Web-Portofolio: src/lib/mangaPulse.ts

export type PulseRankDelta =
  | { kind: "up"; amount: number }
  | { kind: "down"; amount: number }
  | { kind: "new" }
  | { kind: "same" }
  | { kind: "baseline" }; // Snapshot pertama (belum ada pembanding)

export interface PulseItem {
  rank: number;                    // 1..25
  prevRank: number | null;         // 1..25 dari snapshot sebelumnya, atau null
  anilistId: number;               // ID resmi AniList
  title: string;                   // English preferred, fallback Romaji
  countryOfOrigin: string;         // "JP" | "KR" | "CN" | ...
  format: "MANGA" | "ONE_SHOT";
  status: string;                  // "RELEASING" | "FINISHED" | "HIATUS" | ...
  genres: string[];                // Maks 3 genre utama
  trending: number;                // Aktivitas AniList ~1 jam terakhir
  popularity: number;              // Total pembaca/pengikut di AniList
  averageScore: number | null;     // 0..100
  chapters: number | null;
  momentumScore: number;           // 0..100 untuk bar visual
  zScore: number | null;           // Robust Z-Score (MAD) khusus trending; selalu null untuk popular/score
  rankDelta: PulseRankDelta;
  siteUrl: string;                 // Wajib https://anilist.co/manga/...
}

export interface PulseTrendPoint {
  slot: string;                    // ISO-8601 UTC snapshot_slot
  rank: number | null;             // null jika tidak masuk Top 25 pada slot tersebut (tanpa interpolasi)
  trending: number | null;         // null jika tidak masuk Top 25 pada slot tersebut
}

export interface PulseTrendSeries {
  anilistId: number;
  title: string;
  points: PulseTrendPoint[];       // Urut menaik, maksimal 28 snapshot terakhir (~7 hari)
}

export interface PulseSpikeItem extends PulseItem {
  inTop10: boolean;                // True jika item berasal dari rank 1..10
}

export interface PulseHealth {
  pipelineStatus: "healthy" | "degraded" | "fallback";
  lastRunDurationMs: number;
  snapshotsStored: number;         // Total snapshot unik lintas seluruh file tahunan
  comparisonWindow: string | null; // Contoh: "6h", "12h", atau null saat run pertama
  rowsValidated: number;
  rowsQuarantined: number;
  sourceApi: "anilist-graphql";
  validationEngine: "pydantic-v2";
  storageEngine: "duckdb-parquet-release";
  zScoreReady: boolean;            // True bila snapshotsStored >= 28
  zScoreMinSnapshots: 28;
}

export interface MangaPulseSnapshot {
  schemaVersion: 1;
  dataAsOf: string;                // ISO-8601 UTC snapshot_slot asli (acuan freshness!)
  exportedAt: string;              // ISO-8601 UTC waktu build JSON
  sourceLabel: "ANILIST PUBLIC GRAPHQL";
  top25: {
    trending: PulseItem[];         // Panjang 10..25 (homepage slice 0..10, /pulse filter semua 25)
    popular: PulseItem[];          // Panjang 10..25
    score: PulseItem[];            // Panjang 10..25
  };
  trendingSeries: PulseTrendSeries[]; // Seri historis maks 28 snapshot untuk Top-10 trending saat ini
  topSpike: PulseSpikeItem | null; // Item Top-25 trending dengan Robust zScore >= 3.5 tertinggi
  health: PulseHealth;
}
```

### Aturan `pipelineStatus` & `freshness`
- Di *producer*:
  - `"healthy"`: `rowsQuarantined === 0` dan semua kategori berisi `>= 10` baris valid.
  - `"degraded"`: `rowsQuarantined > 0` (tapi masih di bawah ambang circuit breaker `50%` dan tiap kategori masih `>= 10` baris).
- Di *consumer* (`Web-Portofolio` — dihitung dari **`dataAsOf`**, bukan `exportedAt`):
  - **`LIVE`**: usia `dataAsOf <= 18 jam` (memberi ruang 1–2 keterlambatan cron + lag ISR 6 jam tanpa false alarm).
  - **`STALE`**: usia `dataAsOf > 18 jam`.
  - **`FALLBACK`**: env var belum diisi / timeout / HTTP non-200 / gagal runtime schema validation. *(Keputusan teknis: tampilkan pesan unavailable eksplisit + badge `FALLBACK` tanpa bundle sample ranking statis palsu, lengkap dengan tautan ke repo/status pipeline.)*

---

## 8. Struktur Repositori `manga-pulse` (Lean & Minimal)

```text
manga-pulse/
├── .github/
│   ├── keepalive.txt               # 1 baris tanggal UTC; disentuh hanya bila commit terakhir >= 30 hari
│   └── workflows/
│       ├── ci.yml                  # PR/push: ruff + pytest
│       └── ingest.yml              # Cron '17 */6 * * *' + workflow_dispatch -> DuckDB/Release -> Pages
├── src/
│   └── manga_pulse/
│       ├── __init__.py
│       ├── anilist_client.py       # 1 aliased GraphQL POST, header rate-limit, retry 429/5xx, fail-fast 403
│       ├── schema.py               # Model Pydantic v2 (row boundary + output contract + export JSON Schema)
│       ├── storage.py              # DuckDB + Parquet ZSTD compaction & idempotent upsert
│       ├── analytics.py            # rankDelta, comparisonWindow, momentumScore, Robust Z-Score (MAD)
│       └── cli.py                  # Orchestrator pipeline (ingest -> validate -> upsert -> export)
├── tests/
│   ├── test_schema.py              # Validasi boundary, quarantine, penolakan NOVEL & URL non-AniList
│   ├── test_analytics.py           # Run pertama (baseline), rankDelta, MAD=0, n<28, filter trending<10
│   ├── test_storage.py             # Idempotency upsert slot sama, sanity check baris tidak menyusut
│   └── test_circuit_breaker.py     # Empty response / >50% quarantine membatalkan export & upload
├── pyproject.toml                  # Dependencies minimal: httpx, pydantic, duckdb, pytest, ruff
├── uv.lock                         # Reproducible lockfile (atau requirements lock)
└── README.md                       # Arsitektur, jujur batch vs streaming, SLA, limitasi Ecchi, trade-offs
```

*Dipangkas dari blueprint v1:* `pandera`, `pandas`, `docker-compose.yml` (Redpanda), `data/history/` di Git, `data/curated/all_time_sales.json`, `export_json.py` terpisah (cukup fungsi di `cli.py` / `schema.py`).

---

## 9. Integrasi ke `Web-Portofolio` (`slowwalkferdy.site`)

> **Catatan Fase B/C:** Repo lokal `Web-Portofolio` sengaja **belum** diakses pada tahap ini; Fase A berdiri sendiri. Inspeksi `package.json` (versi Next.js), `src/lib/dispatch.ts`, `src/app/page.tsx` (pastikan tidak ada `export const dynamic = "force-dynamic"` / `output: "export"`), `AGENTS.md`, dan penempatan pasti komponen di `/` dilakukan saat Fase B dimulai.

1. **Env Variable:**
   ```env
   MANGA_PULSE_JSON_URL=https://ferdyagustian.github.io/manga-pulse/pulse-latest.json
   ```
2. **Server Fetcher (`src/lib/mangaPulse.ts`):**
   - `fetch(url, { next: { revalidate: 21600 }, signal: AbortSignal.timeout(8000) })` *(di Next.js 15/16, `next: { revalidate }` wajib eksplisit karena default adalah `no-store`).*
   - Validasi runtime: cek `schemaVersion === 1`, array `top25` & `trendingSeries` valid, dan tiap `siteUrl` lolos `new URL(url)` (`protocol === "https:"`, `hostname === "anilist.co"`, `pathname.startsWith("/manga/")`).
   - Hitung badge `LIVE / STALE / FALLBACK` berdasarkan **`dataAsOf`**.
   - Panggil dari Server Component `src/app/page.tsx` & `src/app/pulse/page.tsx` secara paralel dengan `Promise.all`.
3. **Preview Homepage (`src/components/MangaPulsePreview.tsx`):**
   - `"use client"` hanya untuk switch tab `[ TRENDING ] [ POPULAR ] [ SCORE ]` — nol fetch di browser, nol library tambahan.
   - Menggunakan `top25[category].slice(0, 10)`.
   - Layout *Editorial Top-10 Banzuke* (Desktop 2 kolom `01–05` | `06–10`, Mobile `390×844` 1 kolom `0px` overflow, target sentuh `>= 44×44px`, tanpa gambar eksternal).
   - Footer strip: kredit `"Data from AniList"`, ringkasan status pipeline + tautan **`[ OPEN FULL RADAR /pulse ↗ ]`**.
4. **Route Penuh `/pulse` (`src/app/pulse/page.tsx`):**
   - Filter `ALL / MANGA (JP) / MANHWA (KR) / MANHUA (CN)` di seluruh `top25` (tetap tampilkan *empty state* jujur bila suatu negara memiliki 0 entri di Top 25).
   - Grafik SVG murni monokrom berbasis **`trendingSeries`** (time-series asli hingga 28 snapshot terakhir, tanpa interpolasi untuk slot `null`) — nol library chart.
   - Panel **PIPELINE HEALTH & ARCHITECTURE** (`dataAsOf`, `exportedAt`, `snapshotsStored`, `rowsValidated`, `rowsQuarantined`, `lastRunDurationMs`, status `zScoreReady`, link repo & Release Parquet).
5. **Update Metadata Portofolio (`VOL.08`):**
   - Daftarkan `VOL.08` di `src/lib/works.ts` (`liveUrl: "/pulse"`).
   - Update `SKILL_DOMAINS` (`src/lib/profile.ts`) untuk `Python`, `SQL`, `DuckDB`, `Parquet`, `GitHub Actions`, `Data Contracts`.
   - Geser copy `VOL.08 // NEXT ARC` dan `LET'S BUILD VOLUME 08` → **`VOLUME 09`**.
   - Tambahkan `/pulse` ke `src/app/sitemap.ts`.

---

## 10. Checklist Verifikasi & Urutan Eksekusi

### Urutan Eksekusi
1. **Fase A — Repo `manga-pulse` + Uji Live GitHub Actions (Day-1 Gate):**
   - Rename folder kerja `d:\manga pulse` → `d:\manga-pulse` (opsional, disarankan).
   - Inisialisasi proyek Python (`uv` + `pyproject.toml`), implementasi modul + unit test (`test_schema`, `test_analytics`, `test_storage`, `test_circuit_breaker`).
   - Push ke GitHub publik `Ferdyagustian/manga-pulse`, aktifkan GitHub Pages (Source: **GitHub Actions**), jalankan `workflow_dispatch` manual untuk memastikan **AniList tidak memblokir IP Actions (`403`)**, Release `data-latest` terbentuk, dan URL Pages mengembalikan `pulse-latest.json` + `pulse.v1.schema.json`.
   - Biarkan cron berjalan mengumpulkan histori nyata.
2. **Fase B — Preview `/` di `Web-Portofolio`:**
   - Inspeksi repo `Web-Portofolio` → tambah `src/lib/mangaPulse.ts` + unit test → `MangaPulsePreview.tsx` → deploy ke Vercel dengan `MANGA_PULSE_JSON_URL`.
3. **Fase C — `/pulse`, `VOL.08`, & README:**
   - Bangun `/pulse`, daftarkan `VOL.08`, geser copy teaser ke `VOL.09`, tambah `/pulse` ke sitemap, perbarui README kedua repo (lengkap dengan catatan *trade-off* batch vs streaming).

### Apa yang Diserahkan ke Builder (Detail Implementasi Minor)
- Struktur kolom persis tabel Parquet (selama memuat semua field `MediaFields`, `snapshot_slot`, `category`, `rank`, `ingested_at`).
- Pemilihan library CLI (`argparse` stdlib sudah cukup — jangan tambah `click`/`typer`).
- Tampilan detail SVG chart di `/pulse` mengikuti gaya `PressWallInterlude` di `Web-Portofolio`.
- Opsi penyimpanan `genres` penuh di Parquet vs dipotong 3 hanya saat export JSON.
