# MANGA-PULSE

**Scheduled Time-Series Snapshots, Data Contracts & Pipeline Observability (DuckDB/Parquet)**

MANGA-PULSE is a standalone, **$0/month, zero-credit-card** public data product that snapshots AniList manga/manhwa/manhua rankings every 6 hours, enforces strict Pydantic v2 boundary contracts with row-level quarantine and a circuit breaker, compacts history into yearly ZSTD-compressed Parquet files stored outside Git history, computes rank deltas and Robust Z-Score (Median/MAD) anomalies via DuckDB, and publishes a versioned JSON snapshot + JSON Schema to GitHub Pages for consumption by `slowwalkferdy.site` (`VOL.08`).

> **Honest positioning:** This is a **scheduled batch time-series pipeline**, **not** a *Streaming-Ready* system. There is no Kafka or Redpanda broker because AniList rankings are polled on a 6-hour cron schedule.

---

## Published Endpoints

| Artifact | Public URL |
|---|---|
| Latest Snapshot (`pulse-latest.json`) | `https://ferdyagustian.github.io/manga-pulse/pulse-latest.json` |
| Shared Contract (`pulse.v1.schema.json`) | `https://ferdyagustian.github.io/manga-pulse/pulse.v1.schema.json` |
| Compacted Parquet History | GitHub Releases tag `data-latest` (`manga_pulse_YYYY.parquet`) |

---

## Architecture

```mermaid
flowchart LR
    A["AniList GraphQL API (1 Aliased POST, Free, No Key)"] --> B["GitHub Actions Cron (17 */6 * * * UTC)"]
    B --> C["Python Collector (httpx + Backoff/Jitter)"]
    C --> D["Pydantic Boundary Validator (Quarantine + Circuit Breaker)"]
    D --> E["DuckDB + ZSTD Parquet (Idempotent Upsert, 1 File/Year)"]
    E --> F["GitHub Releases (tag: data-latest + Backup Artifact)"]
    E --> G["Analytics Engine (rankDelta + Robust MAD Z-Score)"]
    G --> H["pulse-latest.json + pulse.v1.schema.json"]
    H --> I["GitHub Pages (actions/deploy-pages@v4)"]
    I --> J["Web-Portofolio Next.js ISR (revalidate: 21600, timeout: 8000ms)"]
    J --> K["Homepage / (Top-10 Banzuke)"]
    J --> L["Route /pulse (Full Radar + Pipeline Health)"]
```

### Zero-Credit-Card Storage & Publishing Design
- **JSON serving via `actions/deploy-pages@v4` (not `gh-pages` branch, not `raw.githubusercontent.com`):** avoids Git branch bloat, avoids the 10 builds/hour classic Pages soft limit, and gets Fastly CDN invalidation ~30–60s after deploy (~100 GB/month soft bandwidth limit).
- **Historical storage via GitHub Releases (`data-latest`):** 3 categories x 25 items x 4 runs/day = ~300 rows/day (~109,500 rows/year, ~1–3 MB ZSTD Parquet/year). One file per year (`manga_pulse_YYYY.parquet`) eliminates small-files overhead and keeps `.git` tiny.
- **Cross-year reads, active-year writes:** analytics always reads all `manga_pulse_YYYY.parquet` partitions (`union_by_name=true`) so `snapshotsStored`, `rankDelta`, and `zScore` history never reset on January 1. Rolling `*_prev.parquet` backup files are skipped during ingestion.
- **Safe overwrite sequence:**
  1. Download all existing `manga_pulse_YYYY.parquet` assets from `data-latest` (fails loudly if the release exists and a download errors).
  2. Copy pre-run active-year Parquet into a 30-day workflow artifact backup.
  3. Run `manga-pulse ingest` (validates, checks circuit breaker, runs DuckDB idempotent upsert + prior-slot non-shrink check, writes JSON atomically).
  4. Upload `manga_pulse_YYYY_prev.parquet` as a rolling backup, then `--clobber` upload the new `manga_pulse_YYYY.parquet`.
  5. Deploy `dist/` to GitHub Pages only after `ingest` succeeds.
- **Cron keepalive:** `.github/keepalive.txt` is updated and pushed using `GITHUB_TOKEN` **only** when the latest commit on `main` is `>= 30 days` old, preventing GitHub's 60-day scheduled workflow auto-disable (~12 tiny commits/year max).
- **Future migration path:** if dataset volume ever outgrows GitHub Releases comfortably, Parquet storage can move cleanly to Hugging Face Datasets (free) or Cloudflare R2 (zero egress, card on file) without changing the JSON contract.

---

## Batch vs Streaming Trade-Off

Why MANGA-PULSE intentionally uses a 6-hour scheduled cron instead of Kafka/Redpanda:

| Dimension | Scheduled Batch (Chosen) | Streaming (Kafka / Redpanda) |
|---|---|---|
| Source behavior | AniList public GraphQL, polled rate-limited (~30 req/min during tight windows) | Event-driven firehose / webhooks (AniList does not offer one) |
| Data freshness need | Hourly-to-6-hour trend radar on a portfolio site (`ISR 21600s`) | Sub-second alerts, transactions, or CDC |
| Operational cost | **$0/month**, zero containers, zero idle brokers | Always-on brokers, monitoring, consumer lag ops |
| Failure semantics | Atomic upsert + circuit breaker + `LIVE`/`STALE`/`FALLBACK` badge | Offset commits, DLQs, exactly-once tuning |
| When to switch | Move to event streaming only if an upstream webhook/firehose exists and SLA drops below minutes | Appropriate for high-frequency clickstreams, live chat, or chapter-release bots |

---

## Data Honesty, Contract & Ethics

- **Category definitions (verbatim from AniList semantics):**
  - `TRENDING`: AniList user activity over **~1 hour** — *not* Oricon print sales.
  - `POPULAR`: total users who saved the title to their AniList list.
  - `SCORE`: community average rating (`0..100`, nullable).
- **Format filter:** `type: MANGA`, `format_in: [MANGA, ONE_SHOT]` (excludes Light Novels).
- **Content filter caveat:** `isAdult: false` filters explicit adult entries, **but does not automatically exclude the `Ecchi` genre** under AniList's classification.
- **Attribution:** every exported item links to a validated `https://anilist.co/manga/...` URL; consumer UIs must display `"Data from AniList"`.
- **Freshness separation:** `dataAsOf` is the UTC 6-hour floored `snapshot_slot` (used by consumers for `LIVE` <= 18h / `STALE` > 18h / `FALLBACK`), separate from `exportedAt` (the JSON build timestamp).
- **Honest anomaly detection:** `zScore` is always `null` for `popular` and `score`. For `trending`, Robust Z-Score (`0.6745 * (x - median) / MAD`) is emitted only when `snapshotsStored >= 28`, the item has `>= 14` prior points in the previous 28 slots (excluding the current slot), `trending >= 10`, and `MAD != 0`. `topSpike` selects the highest `zScore >= 3.5` from Top-25 `trending` and tags `inTop10`.
- **Quarantine & circuit breaker:** malformed rows are quarantined and sanitized in CI logs (`pipelineStatus: "degraded"`). The pipeline exits with code `2` **without** touching Parquet or Pages JSON if:
  1. any category has `< 10` valid rows,
  2. `rowsQuarantined / totalRawRows > 0.50`, or
  3. the GraphQL response returns errors without complete data.
- **Cloudflare/rate-limit safety:** one aliased POST request per run with honest `User-Agent`, rate-limit header logging (`X-RateLimit-Remaining`, `X-RateLimit-Reset`, `Retry-After`), exponential backoff + jitter (max 3 retries) on `429`/`5xx`/network errors, and **fail-fast on HTTP `403`** (zero retries).

---

## Day-1 GitHub Pages & First-Run Setup

1. Create/push the public repository `Ferdyagustian/manga-pulse` on branch `main`.
2. In GitHub: **`Settings -> Pages -> Build and deployment -> Source: GitHub Actions`**.
3. Run **Actions -> `Ingest and Publish` -> `Run workflow` (`workflow_dispatch`)**.
4. Verify:
   - AniList did **not** return HTTP `403` from GitHub Actions runner IPs.
   - Release `data-latest` contains `manga_pulse_YYYY.parquet`.
   - `pulse-latest.json` and `pulse.v1.schema.json` return HTTP `200` at the Pages URLs above.
5. After day-1 verification passes, the cron (`17 */6 * * *` UTC) builds historical snapshots automatically (reaching `zScoreReady: true` after 28 unique slots, ~7 days).

---

## Local Setup, CLI & Testing

Requires Python **3.12+**.

### Windows PowerShell
```powershell
python -m venv .venv
.\.venv\Scripts\python -m pip install -e ".[dev]"
.\.venv\Scripts\ruff check src tests
.\.venv\Scripts\pytest -v
```

### Linux / macOS
```bash
python3.12 -m venv .venv
.venv/bin/python -m pip install -e ".[dev]"
.venv/bin/ruff check src tests
.venv/bin/pytest -v
```

All tests run offline (using `httpx.MockTransport` and local temp directories) with zero live network calls.

### CLI Commands
```bash
# Export JSON Schema only (no network access)
manga-pulse export-schema --output dist/pulse.v1.schema.json

# Run one full ingest cycle against local directories
manga-pulse ingest --history-dir data/history --output-dir dist --per-page 25
```

Exit codes: `0` on success, `2` on circuit breaker trip, AniList API/block/payload error, or DuckDB/Parquet integrity error.

---

## Repository Layout

```text
manga-pulse/
├── .github/
│   ├── keepalive.txt               # Single UTC date; updated only if HEAD >= 30 days old
│   └── workflows/
│       ├── ci.yml                  # Push/PR: ruff check + pytest (Python 3.12)
│       └── ingest.yml              # Cron '17 */6 * * *' + workflow_dispatch -> Release + Pages
├── src/manga_pulse/
│   ├── __init__.py
│   ├── schema.py                   # Pydantic v2 boundary + v1 output contract + JSON Schema export
│   ├── anilist_client.py           # 1 aliased GraphQL POST, backoff/jitter, fail-fast 403
│   ├── storage.py                  # DuckDB + yearly ZSTD Parquet idempotent upsert & integrity checks
│   ├── analytics.py                # rankDelta, momentumScore, trendingSeries, Robust Z-Score (MAD)
│   └── cli.py                      # Pipeline orchestrator, circuit breaker, atomic exports
├── tests/
│   ├── test_schema.py
│   ├── test_anilist_client.py
│   ├── test_storage.py
│   ├── test_analytics.py
│   └── test_circuit_breaker.py
├── pyproject.toml
└── README.md
```
