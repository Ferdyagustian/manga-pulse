# MANGA-PULSE Phase A Implementation Plan

> **For agentic workers:** Executed via `/swarm` with strictly disjoint file ownership per worker. Use TDD: write failing tests first, verify failure, implement minimal code, verify pass.

**Goal:** Build and test the standalone `manga-pulse` Phase A Python pipeline (AniList 1-request aliased GraphQL collector, Pydantic v2 boundary validator + quarantine/circuit breaker, DuckDB + ZSTD Parquet cross-year storage, Robust Z-Score/MAD analytics, `pulse-latest.json` + `pulse.v1.schema.json` exporter, GitHub Actions CI + cron/Release/Pages workflows, and honest README).

**Architecture:** One decoupled Python package (`src/manga_pulse/`) managed with `pyproject.toml` and stdlib `venv`/`pip` (zero `uv` host requirement, zero credit-card cloud services). `pulse-latest.json` + `pulse.v1.schema.json` publish via `actions/deploy-pages@v4`; compacted `manga_pulse_YYYY.parquet` persists in GitHub Releases (`data-latest`) with `_prev` rolling backup and 30-day artifact backup; `.github/keepalive.txt` updates conditionally only when last commit >= 30 days.

**Tech Stack:** Python 3.12, `httpx`, `pydantic>=2,<3`, `duckdb>=1.1`, `pytest`, `ruff`, stdlib `argparse` / `statistics` / `urllib.parse`, GitHub Actions (`deploy-pages@v4`, `gh release upload`).

**Spec:** [2026-12-22-manga-pulse-design.md](../specs/2026-12-22-manga-pulse-design.md)

## Global Constraints
- Cost: **\$0/month, zero credit card, no Cloudflare R2, no Redpanda/Kafka, no Pandera/Pandas, no `all_time_sales.json`, no `MediaTrend` backfill.**
- Honest positioning: **Scheduled Time-Series Snapshots, Data Contracts & Pipeline Observability (DuckDB/Parquet)** — never claim *Streaming-Ready*.
- AniList query: **1 aliased GraphQL POST**, `type: MANGA`, `format_in: [MANGA, ONE_SHOT]`, `isAdult: false` (document that `Ecchi` is NOT filtered by AniList).
- Rate-limit/Cloudflare safety: read `X-RateLimit-Remaining`, `X-RateLimit-Reset`, `Retry-After`; retry max 3x exponential backoff + jitter on `429`/`5xx`/timeout only; **fail fast on `403`**.
- `siteUrl` validation: `urlparse` requiring `scheme == "https"`, `netloc == "anilist.co"`, `path.startswith("/manga/")`.
- Separate `dataAsOf` (6-hour UTC floored `snapshot_slot`) from `exportedAt` (build timestamp).
- Cross-year reads: write only active `manga_pulse_YYYY.parquet`; read **all** `manga_pulse_*.parquet` with `union_by_name=true`.
- Non-shrink check: compare `COUNT(*)` for **prior slots only** (`snapshot_slot != current_slot`).
- Circuit breaker: abort non-zero WITHOUT overwriting Parquet or Pages JSON if any category `< 10` valid rows, `quarantined / total_raw > 0.50`, or GraphQL errors without complete data.
- `rankDelta`: run #1 emits `{ kind: "baseline" }`, `prevRank: null`, `comparisonWindow: null`.
- `zScore`: ALWAYS `null` for `popular` and `score`. For `trending`, Robust Z-Score (`0.6745 * (x - median) / MAD`) only when `snapshotsStored >= 28`, item history in prior 28 slots `>= 14` (excluding `current_slot`), `trending >= 10`, and `MAD != 0`.
- `topSpike`: highest `zScore >= 3.5` from Top-25 `trending`, with `inTop10: bool`.
- `trendingSeries`: max 28 unique slots ascending, for current Top-10 `trending`, `rank: null, trending: null` when absent (no interpolation).
- Output JSON keys: camelCase matching spec §7 exactly; JSON Schema emitted from Pydantic `model_json_schema(by_alias=True)`.
- Cron: `'17 */6 * * *'`, `concurrency: { group: manga-pulse-ingest, cancel-in-progress: false }`, default `permissions: contents: read`.
- Zero live network calls in `pytest`.

## Review Focus
- Same-slot degraded manual re-run (quarantines 1 row but stays `< 50%` and `>= 10` valid) must succeed without tripping prior-slot non-shrink check.
- Year rollover (`2026-12-31T18:00:00Z` -> `2027-01-01T00:00:00Z`) must preserve `snapshotsStored`, `rankDelta`, and `zScore` history from `manga_pulse_2026.parquet` while writing only to `manga_pulse_2027.parquet`.
- Duplicate `anilist_id` within the same category in one API response must quarantine the duplicate cleanly so logical PK `(snapshot_slot, category, anilist_id)` never fails inside DuckDB.
- Cloudflare `403` from AniList must abort on attempt 1 (zero retries) and never sleep/backoff.
- `title.english` empty string `""` or whitespace `"   "` must fall back to `title.romaji`, and URLs like `https://anilist.co.evil.com/manga/1` or `javascript:alert(1)` must be quarantined.

---

## Locked Module Interfaces & File Ownership

### Worker `contracts`
Owns: `.gitignore`, `pyproject.toml`, `src/manga_pulse/__init__.py`, `src/manga_pulse/schema.py`, `tests/test_schema.py` (+ runs `git init -b main` and creates `.venv` with `pip install -e ".[dev]"`).

Exports from `manga_pulse.schema`:
- Constants: `SCHEMA_VERSION = 1`, `SOURCE_LABEL = "ANILIST PUBLIC GRAPHQL"`, `CATEGORIES = ("trending", "popular", "score")`, `ALLOWED_FORMATS = ("MANGA", "ONE_SHOT")`, `MIN_VALID_PER_CATEGORY = 10`, `MAX_QUARANTINE_RATIO = 0.50`, `ZSCORE_MIN_SNAPSHOTS = 28`, `ZSCORE_MIN_ITEM_HISTORY = 14`, `ZSCORE_MIN_TRENDING = 10`, `TOP_SPIKE_THRESHOLD = 3.5`, `TREND_SERIES_LIMIT = 28`, `TOP_N_EXPORT = 25`, `PREVIEW_N = 10`.
- Types: `Category = Literal["trending", "popular", "score"]`, `MediaFormat = Literal["MANGA", "ONE_SHOT"]`.
- Functions:
  - `validate_anilist_manga_url(value: str) -> str`
  - `validate_category_payload(category: Category, raw_items: list[dict[str, Any]], snapshot_slot: str, ingested_at: str) -> ValidationResult`
  - `export_json_schema() -> dict[str, Any]`
- Models:
  - `RawMediaRow`, `SnapshotRow(RawMediaRow)` (`snapshot_slot`, `category`, `rank`, `ingested_at`), `QuarantineRecord` (`category`, `raw_rank`, `anilist_id`, `reason`), `ValidationResult` (`rows`, `quarantined`, `total_raw`).
  - Output models (`alias_generator=to_camel`, `populate_by_name=True`, serialize with `by_alias=True`): `RankDeltaUp`, `RankDeltaDown`, `RankDeltaNew`, `RankDeltaSame`, `RankDeltaBaseline`, `PulseRankDelta`, `PulseItem`, `PulseTrendPoint`, `PulseTrendSeries`, `PulseSpikeItem`, `PulseHealth`, `PulseTop25`, `MangaPulseSnapshot`.

### Worker `client`
Owns: `src/manga_pulse/anilist_client.py`, `tests/test_anilist_client.py`.
Exports:
- `ANILIST_ENDPOINT`, `USER_AGENT`, `ALIASED_QUERY`
- `AniListError`, `AniListBlockedError`, `AniListPayloadError`
- `fetch_snapshot_payload(per_page: int = 25, *, timeout_s: float = 15.0, max_retries: int = 3, client: httpx.Client | None = None, sleep_fn: Callable[[float], None] = time.sleep, rng_fn: Callable[[], float] = random.random) -> dict[Category, list[dict[str, Any]]]`

### Worker `storage`
Owns: `src/manga_pulse/storage.py`, `tests/test_storage.py`.
Exports:
- `StorageIntegrityError`
- `partition_filename(year: int) -> str`
- `upsert_year_parquet(rows: list[SnapshotRow], current_slot: str, target_path: Path, existing_path: Path | None = None) -> int`
- `load_all_snapshots(parquet_paths: Sequence[Path]) -> list[SnapshotRow]`

### Worker `analytics`
Owns: `src/manga_pulse/analytics.py`, `tests/test_analytics.py`.
Exports:
- `floor_snapshot_slot(now: datetime | None = None) -> str`
- `compute_momentum_scores(rows: list[SnapshotRow], category: Category) -> dict[int, float]`
- `compute_robust_zscore(current_value: int, prior_values: list[int]) -> float | None`
- `build_snapshot(all_rows: list[SnapshotRow], current_slot: str, exported_at: str, *, last_run_duration_ms: int, rows_validated: int, rows_quarantined: int) -> MangaPulseSnapshot`

### Worker `pipeline-ci`
Owns: `src/manga_pulse/cli.py`, `tests/test_circuit_breaker.py`, `.github/keepalive.txt`, `.github/workflows/ci.yml`, `.github/workflows/ingest.yml`, `README.md`.
Exports:
- `CircuitBreakerError`
- `run_ingest(*, history_dir: Path, output_dir: Path, per_page: int = 25, now: datetime | None = None, fetch_fn: Callable[..., dict[Category, list[dict[str, Any]]]] = fetch_snapshot_payload) -> MangaPulseSnapshot`
- `main(argv: list[str] | None = None) -> int` (subcommands: `ingest`, `export-schema`)
