"""DuckDB + ZSTD Parquet storage layer for compacted annual snapshots."""

from __future__ import annotations

import os
import tempfile
from collections.abc import Sequence
from pathlib import Path

import duckdb

from manga_pulse.schema import SnapshotRow

_ANILIST_MANGA_URL_PREFIX = "https://anilist.co/manga/"

_COLUMNS: tuple[str, ...] = (
    "snapshot_slot",
    "category",
    "rank",
    "anilist_id",
    "title",
    "country_of_origin",
    "format",
    "status",
    "genres",
    "trending",
    "popularity",
    "average_score",
    "chapters",
    "site_url",
    "ingested_at",
)

_COLUMNS_SQL = ", ".join(_COLUMNS)
_PLACEHOLDERS_SQL = ", ".join("?" for _ in _COLUMNS)

_CREATE_TABLE_SQL = """
CREATE TABLE snapshots (
    snapshot_slot VARCHAR NOT NULL,
    category VARCHAR NOT NULL,
    rank INTEGER NOT NULL,
    anilist_id BIGINT NOT NULL,
    title VARCHAR NOT NULL,
    country_of_origin VARCHAR NOT NULL,
    format VARCHAR NOT NULL,
    status VARCHAR NOT NULL,
    genres VARCHAR[] NOT NULL,
    trending BIGINT NOT NULL,
    popularity BIGINT NOT NULL,
    average_score INTEGER,
    chapters INTEGER,
    site_url VARCHAR NOT NULL,
    ingested_at VARCHAR NOT NULL
)
"""


class StorageIntegrityError(RuntimeError):
    """Raised when pre-write DuckDB integrity checks fail."""


def partition_filename(year: int) -> str:
    """Return the annual Parquet partition filename for the given year."""
    return f"manga_pulse_{year}.parquet"


def _sql_quote_path(path: Path) -> str:
    escaped = path.resolve().as_posix().replace("'", "''")
    return f"'{escaped}'"


def _row_to_tuple(row: SnapshotRow) -> tuple[object, ...]:
    return (
        row.snapshot_slot,
        row.category,
        row.rank,
        row.anilist_id,
        row.title,
        row.country_of_origin,
        row.format,
        row.status,
        list(row.genres),
        row.trending,
        row.popularity,
        row.average_score,
        row.chapters,
        row.site_url,
        row.ingested_at,
    )


def _validate_integrity(
    conn: duckdb.DuckDBPyConnection,
    current_slot: str,
    prev_prior_count: int,
) -> None:
    dup_groups = conn.execute(
        """
        SELECT COUNT(*) FROM (
            SELECT snapshot_slot, category, anilist_id
            FROM snapshots
            GROUP BY snapshot_slot, category, anilist_id
            HAVING COUNT(*) > 1
        )
        """
    ).fetchone()
    if dup_groups is None or dup_groups[0] > 0:
        count = 0 if dup_groups is None else dup_groups[0]
        raise StorageIntegrityError(
            f"Duplicate logical primary keys detected: {count} duplicate group(s) "
            "on (snapshot_slot, category, anilist_id)."
        )

    invalid_urls = conn.execute(
        """
        SELECT COUNT(*)
        FROM snapshots
        WHERE site_url IS NULL OR NOT starts_with(site_url, ?)
        """,
        [_ANILIST_MANGA_URL_PREFIX],
    ).fetchone()
    if invalid_urls is None or invalid_urls[0] > 0:
        count = 0 if invalid_urls is None else invalid_urls[0]
        raise StorageIntegrityError(
            f"Invalid site_url detected: {count} row(s) do not start with "
            f"{_ANILIST_MANGA_URL_PREFIX}."
        )

    new_prior_row = conn.execute(
        "SELECT COUNT(*) FROM snapshots WHERE snapshot_slot != ?",
        [current_slot],
    ).fetchone()
    new_prior_count = 0 if new_prior_row is None else int(new_prior_row[0])
    if new_prior_count < prev_prior_count:
        raise StorageIntegrityError(
            f"Prior-slot row count shrunk: {new_prior_count} < {prev_prior_count}."
        )


def upsert_year_parquet(
    rows: list[SnapshotRow],
    current_slot: str,
    target_path: Path,
    existing_path: Path | None = None,
) -> int:
    """Idempotently upsert ``current_slot`` rows into an annual ZSTD Parquet file.

    SQL integrity checks run before anything is written so ``target_path`` stays
    untouched if duplicates, invalid AniList URLs, or prior-slot shrinkage occur.
    """
    target = Path(target_path)
    existing = Path(existing_path) if existing_path is not None else None

    tmp_path: Path | None = None
    conn = duckdb.connect(":memory:")
    try:
        conn.execute(_CREATE_TABLE_SQL)

        prev_prior_count = 0
        if existing is not None and existing.exists():
            conn.execute(
                f"INSERT INTO snapshots BY NAME "
                f"SELECT * FROM read_parquet({_sql_quote_path(existing)}, union_by_name=true)"
            )
            prior_row = conn.execute(
                "SELECT COUNT(*) FROM snapshots WHERE snapshot_slot != ?",
                [current_slot],
            ).fetchone()
            prev_prior_count = 0 if prior_row is None else int(prior_row[0])
            conn.execute(
                "DELETE FROM snapshots WHERE snapshot_slot = ?",
                [current_slot],
            )

        if rows:
            conn.executemany(
                f"INSERT INTO snapshots ({_COLUMNS_SQL}) VALUES ({_PLACEHOLDERS_SQL})",
                [_row_to_tuple(row) for row in rows],
            )

        _validate_integrity(conn, current_slot, prev_prior_count)

        total_row = conn.execute("SELECT COUNT(*) FROM snapshots").fetchone()
        total_count = 0 if total_row is None else int(total_row[0])

        target.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(
            dir=target.parent,
            prefix=f".{target.stem}.",
            suffix=".tmp.parquet",
            delete=False,
        ) as tmp_file:
            tmp_path = Path(tmp_file.name)

        conn.execute(
            f"COPY snapshots TO {_sql_quote_path(tmp_path)} "
            "(FORMAT PARQUET, COMPRESSION ZSTD)"
        )
    except BaseException:
        conn.close()
        if tmp_path is not None:
            tmp_path.unlink(missing_ok=True)
        raise
    else:
        # Close before os.replace so Windows releases locks when target == existing.
        conn.close()

    try:
        os.replace(tmp_path, target)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise

    return total_count


def load_all_snapshots(parquet_paths: Sequence[Path]) -> list[SnapshotRow]:
    """Load and merge snapshot rows across annual Parquet files.

    Missing files are ignored; if no readable files are provided, returns ``[]``.
    """
    existing_paths: list[Path] = []
    seen_resolved: set[Path] = set()
    for raw_path in parquet_paths:
        path = Path(raw_path)
        if not path.exists():
            continue
        resolved = path.resolve()
        if resolved in seen_resolved:
            continue
        seen_resolved.add(resolved)
        existing_paths.append(path)

    if not existing_paths:
        return []

    path_list_sql = ", ".join(_sql_quote_path(p) for p in existing_paths)
    query = (
        f"SELECT {_COLUMNS_SQL} "
        f"FROM read_parquet([{path_list_sql}], union_by_name=true) "
        "ORDER BY snapshot_slot ASC, category ASC, rank ASC"
    )

    conn = duckdb.connect(":memory:")
    try:
        records = conn.execute(query).fetchall()
    finally:
        conn.close()

    snapshots: list[SnapshotRow] = []
    for record in records:
        payload = dict(zip(_COLUMNS, record, strict=True))
        genres = payload["genres"]
        payload["genres"] = list(genres) if genres is not None else []
        snapshots.append(SnapshotRow(**payload))
    return snapshots
