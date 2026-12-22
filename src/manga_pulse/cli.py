"""CLI orchestrator for MANGA-PULSE ingestion, validation, storage, and export."""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import tempfile
import time
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from manga_pulse.analytics import build_snapshot, floor_snapshot_slot
from manga_pulse.anilist_client import (
    AniListError,
    AniListPayloadError,
    fetch_snapshot_payload,
)
from manga_pulse.schema import (
    CATEGORIES,
    MAX_QUARANTINE_RATIO,
    MIN_VALID_PER_CATEGORY,
    Category,
    MangaPulseSnapshot,
    QuarantineRecord,
    SnapshotRow,
    export_json_schema,
    validate_category_payload,
)
from manga_pulse.storage import (
    StorageIntegrityError,
    load_all_snapshots,
    partition_filename,
    upsert_year_parquet,
)

__all__ = ["CircuitBreakerError", "run_ingest", "main"]

logger = logging.getLogger(__name__)

_YEARLY_PARQUET_RE = re.compile(r"^manga_pulse_\d{4}\.parquet$")


class CircuitBreakerError(RuntimeError):
    """Raised when an ingest run must abort without overwriting published outputs."""


def _normalize_utc(now: datetime | None) -> datetime:
    if now is None:
        return datetime.now(UTC)
    if now.tzinfo is None:
        return now.replace(tzinfo=UTC)
    return now.astimezone(UTC)


def _format_utc_z(dt: datetime) -> str:
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _sanitize_log_text(value: str, limit: int = 160) -> str:
    return value.replace("\r", " ").replace("\n", " ").strip()[:limit]


def _atomic_write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=path.parent,
            prefix=f".{path.name}.",
            suffix=".tmp",
            delete=False,
            newline="\n",
        ) as handle:
            tmp_path = Path(handle.name)
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, path)
    except BaseException:
        if tmp_path is not None:
            try:
                tmp_path.unlink(missing_ok=True)
            except OSError:
                pass
        raise


def _log_quarantine_summary(
    records: Sequence[QuarantineRecord],
    total_raw: int,
) -> None:
    if not records:
        logger.info("Validation passed cleanly: 0/%d rows quarantined.", total_raw)
        return
    ratio = (len(records) / total_raw) if total_raw else 0.0
    summary = "; ".join(
        (
            f"category={rec.category} raw_rank={rec.raw_rank} "
            f"anilist_id={rec.anilist_id} reason={_sanitize_log_text(rec.reason)}"
        )
        for rec in records[:25]
    )
    suffix = f" (+{len(records) - 25} more)" if len(records) > 25 else ""
    logger.warning(
        "Quarantined %d/%d rows (%.1f%%): %s%s",
        len(records),
        total_raw,
        ratio * 100.0,
        summary,
        suffix,
    )


def _list_yearly_parquet_files(history_dir: Path) -> list[Path]:
    return sorted(
        path
        for path in history_dir.glob("manga_pulse_*.parquet")
        if path.is_file() and _YEARLY_PARQUET_RE.fullmatch(path.name)
    )


def run_ingest(
    *,
    history_dir: Path,
    output_dir: Path,
    per_page: int = 25,
    now: datetime | None = None,
    fetch_fn: Callable[..., dict[Category, list[dict[str, Any]]]] = fetch_snapshot_payload,
) -> MangaPulseSnapshot:
    """Run one complete fetch -> validate -> circuit-breaker -> upsert -> export cycle."""
    started = time.monotonic()
    now_utc = _normalize_utc(now)
    current_slot = floor_snapshot_slot(now_utc)
    exported_at = _format_utc_z(now_utc)
    ingested_at = exported_at

    try:
        payload = fetch_fn(per_page=per_page)
    except AniListPayloadError as exc:
        raise CircuitBreakerError(
            f"Circuit breaker tripped on GraphQL payload error: {exc}"
        ) from exc

    if not isinstance(payload, dict):
        raise CircuitBreakerError(
            "Circuit breaker tripped: AniList payload must be a dict keyed by category."
        )

    missing_categories = [cat for cat in CATEGORIES if cat not in payload]
    if missing_categories:
        raise CircuitBreakerError(
            f"Circuit breaker tripped: missing categories in payload: {missing_categories}."
        )

    validated_rows: list[SnapshotRow] = []
    quarantine_records: list[QuarantineRecord] = []
    category_valid_counts: dict[Category, int] = {}
    total_raw = 0

    for category in CATEGORIES:
        raw_items = payload[category]
        if not isinstance(raw_items, list):
            raise CircuitBreakerError(
                f"Circuit breaker tripped: category '{category}' payload is not a list."
            )
        result = validate_category_payload(category, raw_items, current_slot, ingested_at)
        validated_rows.extend(result.rows)
        quarantine_records.extend(result.quarantined)
        category_valid_counts[category] = len(result.rows)
        total_raw += result.total_raw

    total_quarantined = len(quarantine_records)
    _log_quarantine_summary(quarantine_records, total_raw)

    breaches: list[str] = []
    if total_raw == 0:
        breaches.append("total_raw == 0")
    for category in CATEGORIES:
        count = category_valid_counts[category]
        if count < MIN_VALID_PER_CATEGORY:
            breaches.append(
                f"category '{category}' has {count} valid rows (< {MIN_VALID_PER_CATEGORY})"
            )
    if total_raw > 0:
        quarantine_ratio = total_quarantined / total_raw
        if quarantine_ratio > MAX_QUARANTINE_RATIO:
            breaches.append(
                f"quarantine ratio {quarantine_ratio:.3f} exceeds {MAX_QUARANTINE_RATIO:.2f} "
                f"({total_quarantined}/{total_raw})"
            )

    if breaches:
        raise CircuitBreakerError(
            "Circuit breaker tripped; aborting before any Parquet or JSON write: "
            + "; ".join(breaches)
        )

    active_year = int(current_slot[:4])
    history_dir.mkdir(parents=True, exist_ok=True)
    target_path = history_dir / partition_filename(active_year)
    existing_path = target_path if target_path.exists() else None

    upsert_year_parquet(validated_rows, current_slot, target_path, existing_path=existing_path)

    parquet_paths = _list_yearly_parquet_files(history_dir)
    all_rows = load_all_snapshots(parquet_paths)

    duration_ms = max(0, int(round((time.monotonic() - started) * 1000)))
    snapshot = build_snapshot(
        all_rows,
        current_slot,
        exported_at,
        last_run_duration_ms=duration_ms,
        rows_validated=len(validated_rows),
        rows_quarantined=total_quarantined,
    )

    _atomic_write_text(
        output_dir / "pulse-latest.json",
        snapshot.model_dump_json(by_alias=True, indent=2) + "\n",
    )
    _atomic_write_text(
        output_dir / "pulse.v1.schema.json",
        json.dumps(export_json_schema(), indent=2) + "\n",
    )
    return snapshot


def _positive_per_page(raw: str) -> int:
    try:
        value = int(raw)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"Invalid integer for --per-page: {raw!r}") from exc
    if value < 1 or value > 50:
        raise argparse.ArgumentTypeError("--per-page must be between 1 and 50.")
    return value


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="manga-pulse",
        description="MANGA-PULSE scheduled snapshot collector, validator, and exporter.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    ingest_parser = subparsers.add_parser(
        "ingest",
        help="Fetch AniList data, validate, upsert yearly Parquet, and export JSON artifacts.",
    )
    ingest_parser.add_argument(
        "--history-dir",
        type=Path,
        required=True,
        help="Directory holding compacted manga_pulse_YYYY.parquet partitions.",
    )
    ingest_parser.add_argument(
        "--output-dir",
        type=Path,
        required=True,
        help="Directory where pulse-latest.json and pulse.v1.schema.json are written.",
    )
    ingest_parser.add_argument(
        "--per-page",
        type=_positive_per_page,
        default=25,
        help="Items requested per AniList category (1..50, default: 25).",
    )

    export_parser = subparsers.add_parser(
        "export-schema",
        help="Write pulse.v1.schema.json without fetching from AniList.",
    )
    export_parser.add_argument(
        "--output",
        type=Path,
        required=True,
        help="Destination file path for the exported JSON Schema.",
    )

    return parser


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    parser = _build_parser()
    args = parser.parse_args(argv)

    if args.command == "export-schema":
        schema_json = json.dumps(export_json_schema(), indent=2) + "\n"
        _atomic_write_text(args.output, schema_json)
        logger.info("Exported JSON Schema to %s", args.output)
        return 0

    if args.command == "ingest":
        try:
            snapshot = run_ingest(
                history_dir=args.history_dir,
                output_dir=args.output_dir,
                per_page=args.per_page,
                fetch_fn=fetch_snapshot_payload,
            )
        except (CircuitBreakerError, AniListError, StorageIntegrityError) as exc:
            logger.error("%s", exc)
            return 2

        logger.info(
            "Ingest completed: dataAsOf=%s status=%s snapshotsStored=%d "
            "validated=%d quarantined=%d durationMs=%d",
            snapshot.data_as_of,
            snapshot.health.pipeline_status,
            snapshot.health.snapshots_stored,
            snapshot.health.rows_validated,
            snapshot.health.rows_quarantined,
            snapshot.health.last_run_duration_ms,
        )
        return 0

    parser.error(f"Unknown command: {args.command}")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
