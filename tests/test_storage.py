"""Unit tests for DuckDB + ZSTD Parquet storage layer."""

from __future__ import annotations

from pathlib import Path

import duckdb
import pytest

from manga_pulse import storage
from manga_pulse.schema import Category, SnapshotRow
from manga_pulse.storage import (
    StorageIntegrityError,
    load_all_snapshots,
    partition_filename,
    upsert_year_parquet,
)

SLOT_1 = "2026-12-31T12:00:00Z"
SLOT_2 = "2026-12-31T18:00:00Z"
SLOT_2027 = "2027-01-01T00:00:00Z"


def _make_row(
    *,
    snapshot_slot: str = SLOT_1,
    category: Category = "trending",
    rank: int = 1,
    anilist_id: int = 1001,
    title: str = "Kagurabachi",
    country_of_origin: str = "JP",
    format_name: str = "MANGA",
    status: str = "RELEASING",
    genres: list[str] | None = None,
    trending: int = 250,
    popularity: int = 45000,
    average_score: int | None = 84,
    chapters: int | None = 60,
    site_url: str | None = None,
    ingested_at: str = "2026-12-31T12:17:00Z",
) -> SnapshotRow:
    return SnapshotRow(
        snapshot_slot=snapshot_slot,
        category=category,
        rank=rank,
        anilist_id=anilist_id,
        title=title,
        country_of_origin=country_of_origin,
        format=format_name,  # type: ignore[arg-type]
        status=status,
        genres=["Action", "Fantasy"] if genres is None else genres,
        trending=trending,
        popularity=popularity,
        average_score=average_score,
        chapters=chapters,
        site_url=f"https://anilist.co/manga/{anilist_id}" if site_url is None else site_url,
        ingested_at=ingested_at,
    )


def _make_slot_rows(
    slot: str,
    *,
    count_per_category: int = 2,
    base_id: int = 1000,
) -> list[SnapshotRow]:
    rows: list[SnapshotRow] = []
    categories: tuple[Category, ...] = ("trending", "popular", "score")
    for category in categories:
        for rank in range(1, count_per_category + 1):
            anilist_id = base_id + rank
            rows.append(
                _make_row(
                    snapshot_slot=slot,
                    category=category,
                    rank=rank,
                    anilist_id=anilist_id,
                    title=f"Title {anilist_id}",
                    average_score=None if rank == count_per_category else 80 + rank,
                    chapters=None if rank == count_per_category else 10 + rank,
                    genres=[] if rank == count_per_category else ["Action", "Drama"],
                )
            )
    return rows


def test_partition_filename() -> None:
    assert partition_filename(2026) == "manga_pulse_2026.parquet"
    assert partition_filename(2027) == "manga_pulse_2027.parquet"


def test_fresh_create_and_round_trip_zstd_parquet(tmp_path: Path) -> None:
    target = tmp_path / partition_filename(2026)
    rows = _make_slot_rows(SLOT_1, count_per_category=3)

    written = upsert_year_parquet(rows, SLOT_1, target)
    assert written == len(rows)
    assert target.exists()

    # Verify explicit ZSTD compression and VARCHAR[] schema for genres.
    conn = duckdb.connect(":memory:")
    try:
        quoted = target.resolve().as_posix().replace("'", "''")
        compressions = {
            row[0]
            for row in conn.execute(
                f"SELECT DISTINCT compression FROM parquet_metadata('{quoted}')"
            ).fetchall()
        }
        assert compressions == {"ZSTD"}

        col_types = {
            row[0]: row[1]
            for row in conn.execute(f"DESCRIBE SELECT * FROM read_parquet('{quoted}')").fetchall()
        }
        assert col_types["genres"] == "VARCHAR[]"
    finally:
        conn.close()

    loaded = load_all_snapshots([target])
    expected = sorted(rows, key=lambda r: (r.snapshot_slot, r.category, r.rank))
    assert loaded == expected
    assert not list(tmp_path.glob("*.tmp.parquet"))


def test_idempotent_upsert_on_same_slot(tmp_path: Path) -> None:
    target = tmp_path / partition_filename(2026)
    first_batch = _make_slot_rows(SLOT_1, count_per_category=3)
    assert upsert_year_parquet(first_batch, SLOT_1, target) == 9

    updated_batch = [
        row.model_copy(
            update={"trending": row.trending + 50, "ingested_at": "2026-12-31T12:45:00Z"}
        )
        for row in first_batch
    ]
    assert upsert_year_parquet(updated_batch, SLOT_1, target, existing_path=target) == 9

    loaded = load_all_snapshots([target])
    assert len(loaded) == 9
    assert all(row.ingested_at == "2026-12-31T12:45:00Z" for row in loaded)
    assert all(row.trending == 300 for row in loaded)


def test_same_slot_degraded_rerun_succeeds(tmp_path: Path) -> None:
    target = tmp_path / partition_filename(2026)
    slot_1_rows = _make_slot_rows(SLOT_1, count_per_category=2)
    slot_2_full = _make_slot_rows(SLOT_2, count_per_category=2)

    assert upsert_year_parquet(slot_1_rows, SLOT_1, target) == 6
    assert upsert_year_parquet(slot_2_full, SLOT_2, target, existing_path=target) == 12

    # Drop 1 row on current_slot (SLOT_2); prior slot (SLOT_1) remains intact.
    slot_2_degraded = slot_2_full[:-1]
    assert upsert_year_parquet(slot_2_degraded, SLOT_2, target, existing_path=target) == 11

    loaded = load_all_snapshots([target])
    assert len([r for r in loaded if r.snapshot_slot == SLOT_1]) == 6
    assert len([r for r in loaded if r.snapshot_slot == SLOT_2]) == 5


def test_prior_slot_shrink_rejected_and_original_untouched(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    target = tmp_path / partition_filename(2026)
    slot_1_rows = _make_slot_rows(SLOT_1, count_per_category=2)
    assert upsert_year_parquet(slot_1_rows, SLOT_1, target) == 6
    original_bytes = target.read_bytes()

    real_connect = storage.duckdb.connect

    class _ShrinkingConnProxy:
        def __init__(self, inner: duckdb.DuckDBPyConnection) -> None:
            self._inner = inner

        def execute(self, query: str, parameters: object | None = None):
            result = (
                self._inner.execute(query)
                if parameters is None
                else self._inner.execute(query, parameters)
            )
            if query.startswith("DELETE FROM snapshots WHERE snapshot_slot = ?"):
                # Simulate an unexpected prior-slot deletion after prev_prior_count is recorded.
                self._inner.execute(
                    "DELETE FROM snapshots WHERE snapshot_slot = ? AND category = 'score' "
                    "AND rank = 1",
                    [SLOT_1],
                )
            return result

        def executemany(self, query: str, parameters: object):
            return self._inner.executemany(query, parameters)

        def close(self) -> None:
            self._inner.close()

    monkeypatch.setattr(storage.duckdb, "connect", lambda db: _ShrinkingConnProxy(real_connect(db)))

    slot_2_rows = _make_slot_rows(SLOT_2, count_per_category=2)
    with pytest.raises(StorageIntegrityError, match="Prior-slot row count shrunk"):
        upsert_year_parquet(slot_2_rows, SLOT_2, target, existing_path=target)

    assert target.read_bytes() == original_bytes
    assert not list(tmp_path.glob("*.tmp.parquet"))


def test_duplicate_pk_rejected_without_modifying_target(tmp_path: Path) -> None:
    target = tmp_path / partition_filename(2026)
    initial = _make_slot_rows(SLOT_1, count_per_category=2)
    assert upsert_year_parquet(initial, SLOT_1, target) == 6
    original_bytes = target.read_bytes()

    dup_batch = [
        _make_row(snapshot_slot=SLOT_2, category="trending", rank=1, anilist_id=2001),
        _make_row(snapshot_slot=SLOT_2, category="trending", rank=2, anilist_id=2001),
    ]
    with pytest.raises(StorageIntegrityError, match="Duplicate logical primary keys"):
        upsert_year_parquet(dup_batch, SLOT_2, target, existing_path=target)

    assert target.read_bytes() == original_bytes
    assert not list(tmp_path.glob("*.tmp.parquet"))


@pytest.mark.parametrize(
    "bad_url",
    [
        "https://anilist.co.evil.com/manga/1001",
        "http://anilist.co/manga/1001",
        "https://anilist.co/anime/1001",
        "javascript:alert(1)",
    ],
)
def test_invalid_site_url_rejected_without_modifying_target(
    tmp_path: Path,
    bad_url: str,
) -> None:
    target = tmp_path / partition_filename(2026)
    initial = _make_slot_rows(SLOT_1, count_per_category=2)
    assert upsert_year_parquet(initial, SLOT_1, target) == 6
    original_bytes = target.read_bytes()

    # Bypass Pydantic boundary validation to verify DuckDB storage guard independently.
    corrupt_row = SnapshotRow.model_construct(
        snapshot_slot=SLOT_2,
        category="trending",
        rank=1,
        anilist_id=3001,
        title="Bad URL Entry",
        country_of_origin="JP",
        format="MANGA",
        status="RELEASING",
        genres=["Action"],
        trending=100,
        popularity=1000,
        average_score=75,
        chapters=10,
        site_url=bad_url,
        ingested_at="2026-12-31T18:17:00Z",
    )

    with pytest.raises(StorageIntegrityError, match="Invalid site_url"):
        upsert_year_parquet([corrupt_row], SLOT_2, target, existing_path=target)

    assert target.read_bytes() == original_bytes
    assert not list(tmp_path.glob("*.tmp.parquet"))


def test_load_all_snapshots_empty_and_missing_files(tmp_path: Path) -> None:
    assert load_all_snapshots([]) == []
    assert load_all_snapshots([tmp_path / "missing_2025.parquet"]) == []


def test_cross_year_load_all_snapshots_preserves_all_rows(tmp_path: Path) -> None:
    path_2026 = tmp_path / partition_filename(2026)
    path_2027 = tmp_path / partition_filename(2027)
    rows_2026 = _make_slot_rows(SLOT_2, count_per_category=2, base_id=1000)
    rows_2027 = _make_slot_rows(SLOT_2027, count_per_category=2, base_id=2000)

    assert upsert_year_parquet(rows_2026, SLOT_2, path_2026) == 6
    assert upsert_year_parquet(rows_2027, SLOT_2027, path_2027) == 6

    loaded = load_all_snapshots([path_2027, path_2026, tmp_path / "missing_2028.parquet"])
    expected = sorted(rows_2026 + rows_2027, key=lambda r: (r.snapshot_slot, r.category, r.rank))
    assert loaded == expected
    assert {r.snapshot_slot for r in loaded} == {SLOT_2, SLOT_2027}
