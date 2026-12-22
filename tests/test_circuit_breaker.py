"""Tests for circuit breaker safety, CLI exit codes, and end-to-end ingest."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from manga_pulse.anilist_client import AniListBlockedError, AniListPayloadError
from manga_pulse.cli import CircuitBreakerError, main, run_ingest
from manga_pulse.schema import (
    CATEGORIES,
    Category,
    MangaPulseSnapshot,
    export_json_schema,
)
from manga_pulse.storage import StorageIntegrityError, partition_filename


def _make_raw_item(
    anilist_id: int,
    *,
    trending: int = 500,
    popularity: int = 10000,
    average_score: int | None = 85,
    country: str = "JP",
    fmt: str = "MANGA",
) -> dict[str, Any]:
    return {
        "id": anilist_id,
        "title": {
            "english": f"Series {anilist_id}",
            "romaji": f"Romaji {anilist_id}",
        },
        "countryOfOrigin": country,
        "format": fmt,
        "status": "RELEASING",
        "genres": ["Action", "Adventure", "Fantasy", "Drama"],
        "trending": trending,
        "popularity": popularity,
        "averageScore": average_score,
        "chapters": 42,
        "siteUrl": f"https://anilist.co/manga/{anilist_id}/series-{anilist_id}",
    }


def _make_invalid_item(anilist_id: int) -> dict[str, Any]:
    bad = _make_raw_item(anilist_id)
    bad["format"] = "NOVEL"
    return bad


def _make_payload(
    count: int = 25,
    *,
    id_offset: int = 1,
    reverse_trending: bool = False,
) -> dict[Category, list[dict[str, Any]]]:
    ids = list(range(id_offset, id_offset + count))
    trending_ids = list(reversed(ids)) if reverse_trending else ids
    return {
        "trending": [
            _make_raw_item(item_id, trending=1000 - idx * 10, popularity=50000 - idx * 100)
            for idx, item_id in enumerate(trending_ids)
        ],
        "popular": [
            _make_raw_item(item_id, trending=200 + idx, popularity=100000 - idx * 500)
            for idx, item_id in enumerate(ids)
        ],
        "score": [
            _make_raw_item(item_id, trending=100 + idx, average_score=max(50, 95 - idx))
            for idx, item_id in enumerate(ids)
        ],
    }


def _resolve_ref(ref: str, root_schema: dict[str, Any]) -> dict[str, Any]:
    assert ref.startswith("#/"), f"Unsupported JSON Schema ref: {ref}"
    node: Any = root_schema
    for part in ref[2:].split("/"):
        node = node[part]
    assert isinstance(node, dict)
    return node


def _matches_schema(value: Any, schema: dict[str, Any], root_schema: dict[str, Any]) -> bool:
    if "$ref" in schema:
        target = _resolve_ref(schema["$ref"], root_schema)
        if not _matches_schema(value, target, root_schema):
            return False

    if "anyOf" in schema:
        if not any(_matches_schema(value, sub, root_schema) for sub in schema["anyOf"]):
            return False

    if "oneOf" in schema:
        matches = sum(1 for sub in schema["oneOf"] if _matches_schema(value, sub, root_schema))
        if matches != 1:
            return False

    if "const" in schema and value != schema["const"]:
        return False

    if "enum" in schema and value not in schema["enum"]:
        return False

    expected_type = schema.get("type")
    if expected_type == "null":
        return value is None
    if expected_type == "boolean":
        return isinstance(value, bool)
    if expected_type == "integer":
        if not isinstance(value, int) or isinstance(value, bool):
            return False
        if "minimum" in schema and value < schema["minimum"]:
            return False
        if "maximum" in schema and value > schema["maximum"]:
            return False
    if expected_type == "number":
        if not isinstance(value, (int, float)) or isinstance(value, bool):
            return False
        if "minimum" in schema and value < schema["minimum"]:
            return False
        if "maximum" in schema and value > schema["maximum"]:
            return False
    if expected_type == "string":
        if not isinstance(value, str):
            return False
        if "minLength" in schema and len(value) < schema["minLength"]:
            return False
    if expected_type == "array":
        if not isinstance(value, list):
            return False
        if "minItems" in schema and len(value) < schema["minItems"]:
            return False
        if "maxItems" in schema and len(value) > schema["maxItems"]:
            return False
        item_schema = schema.get("items")
        if isinstance(item_schema, dict):
            return all(_matches_schema(item, item_schema, root_schema) for item in value)
    if expected_type == "object":
        if not isinstance(value, dict):
            return False
        for req in schema.get("required", []):
            if req not in value:
                return False
        props = schema.get("properties", {})
        for key, prop_schema in props.items():
            if key in value and not _matches_schema(value[key], prop_schema, root_schema):
                return False
        if schema.get("additionalProperties") is False:
            extra = set(value) - set(props)
            if extra:
                return False

    return True


def _seed_valid_outputs(history_dir: Path, output_dir: Path) -> dict[Path, bytes]:
    initial_time = datetime(2026, 12, 22, 6, 30, tzinfo=UTC)
    run_ingest(
        history_dir=history_dir,
        output_dir=output_dir,
        now=initial_time,
        fetch_fn=lambda *, per_page: _make_payload(count=25),
    )
    parquet_path = history_dir / partition_filename(2026)
    json_path = output_dir / "pulse-latest.json"
    schema_path = output_dir / "pulse.v1.schema.json"
    return {
        parquet_path: parquet_path.read_bytes(),
        json_path: json_path.read_bytes(),
        schema_path: schema_path.read_bytes(),
    }


def _assert_files_unchanged(expected: dict[Path, bytes]) -> None:
    for path, content in expected.items():
        assert path.read_bytes() == content, f"{path.name} was modified despite abort!"


def test_empty_category_trips_breaker_and_preserves_existing_files(tmp_path: Path) -> None:
    history_dir = tmp_path / "history"
    output_dir = tmp_path / "dist"
    before = _seed_valid_outputs(history_dir, output_dir)

    bad_payload = _make_payload(count=25)
    bad_payload["popular"] = []

    with pytest.raises(CircuitBreakerError, match="popular"):
        run_ingest(
            history_dir=history_dir,
            output_dir=output_dir,
            now=datetime(2026, 12, 22, 12, 30, tzinfo=UTC),
            fetch_fn=lambda *, per_page: bad_payload,
        )

    _assert_files_unchanged(before)


def test_all_empty_payload_trips_breaker_and_preserves_existing_files(tmp_path: Path) -> None:
    history_dir = tmp_path / "history"
    output_dir = tmp_path / "dist"
    before = _seed_valid_outputs(history_dir, output_dir)

    empty_payload: dict[Category, list[dict[str, Any]]] = {cat: [] for cat in CATEGORIES}

    with pytest.raises(CircuitBreakerError, match="total_raw == 0"):
        run_ingest(
            history_dir=history_dir,
            output_dir=output_dir,
            now=datetime(2026, 12, 22, 12, 30, tzinfo=UTC),
            fetch_fn=lambda *, per_page: empty_payload,
        )

    _assert_files_unchanged(before)


def test_under_min_valid_per_category_trips_breaker(tmp_path: Path) -> None:
    history_dir = tmp_path / "history"
    output_dir = tmp_path / "dist"
    before = _seed_valid_outputs(history_dir, output_dir)

    payload = _make_payload(count=25)
    payload["trending"] = [_make_raw_item(i) for i in range(1, 10)]  # 9 valid, 0 quarantined

    with pytest.raises(CircuitBreakerError, match="trending"):
        run_ingest(
            history_dir=history_dir,
            output_dir=output_dir,
            now=datetime(2026, 12, 22, 12, 30, tzinfo=UTC),
            fetch_fn=lambda *, per_page: payload,
        )

    _assert_files_unchanged(before)


def test_over_50_percent_quarantine_trips_breaker(tmp_path: Path) -> None:
    history_dir = tmp_path / "history"
    output_dir = tmp_path / "dist"
    before = _seed_valid_outputs(history_dir, output_dir)

    # 10 valid + 11 invalid per category = 33/63 (52.4% > 50%) while still meeting >= 10 valid.
    payload: dict[Category, list[dict[str, Any]]] = {
        cat: (
            [_make_raw_item(i) for i in range(1, 11)]
            + [_make_invalid_item(100 + i) for i in range(11)]
        )
        for cat in CATEGORIES
    }

    with pytest.raises(CircuitBreakerError, match="quarantine ratio"):
        run_ingest(
            history_dir=history_dir,
            output_dir=output_dir,
            now=datetime(2026, 12, 22, 12, 30, tzinfo=UTC),
            fetch_fn=lambda *, per_page: payload,
        )

    _assert_files_unchanged(before)


def test_graphql_payload_error_trips_breaker_and_preserves_existing_files(tmp_path: Path) -> None:
    history_dir = tmp_path / "history"
    output_dir = tmp_path / "dist"
    before = _seed_valid_outputs(history_dir, output_dir)

    def failing_fetch(*, per_page: int) -> dict[Category, list[dict[str, Any]]]:
        raise AniListPayloadError("GraphQL errors returned without complete data")

    with pytest.raises(CircuitBreakerError, match="GraphQL payload error"):
        run_ingest(
            history_dir=history_dir,
            output_dir=output_dir,
            now=datetime(2026, 12, 22, 12, 30, tzinfo=UTC),
            fetch_fn=failing_fetch,
        )

    _assert_files_unchanged(before)


def test_missing_category_in_payload_trips_breaker(tmp_path: Path) -> None:
    history_dir = tmp_path / "history"
    output_dir = tmp_path / "dist"
    before = _seed_valid_outputs(history_dir, output_dir)

    incomplete = _make_payload(count=25)
    del incomplete["score"]

    with pytest.raises(CircuitBreakerError, match="missing categories"):
        run_ingest(
            history_dir=history_dir,
            output_dir=output_dir,
            now=datetime(2026, 12, 22, 12, 30, tzinfo=UTC),
            fetch_fn=lambda *, per_page: incomplete,
        )

    _assert_files_unchanged(before)


def test_exact_50_percent_quarantine_succeeds_as_degraded(tmp_path: Path) -> None:
    history_dir = tmp_path / "history"
    output_dir = tmp_path / "dist"

    # Exactly 10 valid + 10 invalid per category -> 30/60 == 0.50 (allowed, not > 0.50).
    payload: dict[Category, list[dict[str, Any]]] = {
        cat: (
            [_make_raw_item(i) for i in range(1, 11)]
            + [_make_invalid_item(100 + i) for i in range(10)]
        )
        for cat in CATEGORIES
    }

    snapshot = run_ingest(
        history_dir=history_dir,
        output_dir=output_dir,
        now=datetime(2026, 12, 22, 12, 17, tzinfo=UTC),
        fetch_fn=lambda *, per_page: payload,
    )

    assert snapshot.health.pipeline_status == "degraded"
    assert snapshot.health.rows_validated == 30
    assert snapshot.health.rows_quarantined == 30


def test_happy_path_emits_valid_camelcase_json_and_ignores_prev_parquet(tmp_path: Path) -> None:
    history_dir = tmp_path / "history"
    output_dir = tmp_path / "dist"
    history_dir.mkdir(parents=True)
    # Stray _prev backup must never be read as a yearly partition.
    (history_dir / "manga_pulse_2025_prev.parquet").write_bytes(b"not-a-parquet-file")

    snapshot = run_ingest(
        history_dir=history_dir,
        output_dir=output_dir,
        now=datetime(2026, 12, 22, 12, 17, 45, tzinfo=UTC),
        fetch_fn=lambda *, per_page: _make_payload(count=25),
    )

    json_path = output_dir / "pulse-latest.json"
    schema_path = output_dir / "pulse.v1.schema.json"
    parquet_path = history_dir / "manga_pulse_2026.parquet"
    assert json_path.exists()
    assert schema_path.exists()
    assert parquet_path.exists()

    raw_json = json_path.read_text(encoding="utf-8")
    parsed_json = json.loads(raw_json)
    emitted_schema = json.loads(schema_path.read_text(encoding="utf-8"))
    expected_schema = export_json_schema()

    assert emitted_schema == expected_schema
    assert _matches_schema(parsed_json, expected_schema, expected_schema)

    assert parsed_json["schemaVersion"] == 1
    assert parsed_json["dataAsOf"] == "2026-12-22T12:00:00Z"
    assert parsed_json["exportedAt"] == "2026-12-22T12:17:45Z"
    assert parsed_json["sourceLabel"] == "ANILIST PUBLIC GRAPHQL"
    assert parsed_json["topSpike"] is None
    assert parsed_json["health"]["pipelineStatus"] == "healthy"
    assert parsed_json["health"]["snapshotsStored"] == 1
    assert parsed_json["health"]["comparisonWindow"] is None
    assert parsed_json["health"]["zScoreReady"] is False
    assert parsed_json["health"]["zScoreMinSnapshots"] == 28
    assert parsed_json["top25"]["trending"][0]["rankDelta"] == {"kind": "baseline"}
    assert parsed_json["top25"]["trending"][0]["prevRank"] is None
    assert len(parsed_json["top25"]["trending"][0]["genres"]) == 3
    assert len(parsed_json["trendingSeries"]) == 10

    roundtripped = MangaPulseSnapshot.model_validate_json(raw_json)
    assert roundtripped.data_as_of == snapshot.data_as_of


def test_year_rollover_preserves_2026_history_in_2027_snapshot(tmp_path: Path) -> None:
    history_dir = tmp_path / "history"
    output_dir = tmp_path / "dist"

    run_ingest(
        history_dir=history_dir,
        output_dir=output_dir,
        now=datetime(2026, 12, 31, 18, 17, tzinfo=UTC),
        fetch_fn=lambda *, per_page: _make_payload(count=25, reverse_trending=False),
    )
    parquet_2026 = history_dir / "manga_pulse_2026.parquet"
    assert parquet_2026.exists()
    parquet_2026_bytes = parquet_2026.read_bytes()

    snapshot_2027 = run_ingest(
        history_dir=history_dir,
        output_dir=output_dir,
        now=datetime(2027, 1, 1, 0, 17, tzinfo=UTC),
        fetch_fn=lambda *, per_page: _make_payload(count=25, reverse_trending=True),
    )
    parquet_2027 = history_dir / "manga_pulse_2027.parquet"
    assert parquet_2027.exists()
    assert parquet_2026.read_bytes() == parquet_2026_bytes

    assert snapshot_2027.data_as_of == "2027-01-01T00:00:00Z"
    assert snapshot_2027.health.snapshots_stored == 2
    assert snapshot_2027.health.comparison_window == "6h"
    assert len(snapshot_2027.trending_series[0].points) == 2

    # In 2026 item 25 was rank 25; in reversed 2027 trending it is rank 1 -> up by 24.
    top_trending = snapshot_2027.top25.trending[0]
    assert top_trending.anilist_id == 25
    assert top_trending.prev_rank == 25
    assert top_trending.rank_delta.kind == "up"
    assert top_trending.rank_delta.amount == 24


def test_cli_main_export_schema_and_ingest_exit_codes(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    schema_out = tmp_path / "schemas" / "pulse.v1.schema.json"
    assert main(["export-schema", "--output", str(schema_out)]) == 0
    assert json.loads(schema_out.read_text(encoding="utf-8")) == export_json_schema()

    history_dir = tmp_path / "history"
    output_dir = tmp_path / "dist"

    monkeypatch.setattr(
        "manga_pulse.cli.fetch_snapshot_payload",
        lambda *, per_page: _make_payload(count=25),
    )
    assert main(["ingest", "--history-dir", str(history_dir), "--output-dir", str(output_dir)]) == 0
    json_path = output_dir / "pulse-latest.json"
    saved_bytes = json_path.read_bytes()

    def raise_blocked(*, per_page: int) -> dict[Category, list[dict[str, Any]]]:
        raise AniListBlockedError("HTTP 403 blocked")

    monkeypatch.setattr("manga_pulse.cli.fetch_snapshot_payload", raise_blocked)
    assert main(["ingest", "--history-dir", str(history_dir), "--output-dir", str(output_dir)]) == 2
    assert json_path.read_bytes() == saved_bytes

    monkeypatch.setattr(
        "manga_pulse.cli.fetch_snapshot_payload",
        lambda *, per_page: {cat: [] for cat in CATEGORIES},
    )
    assert main(["ingest", "--history-dir", str(history_dir), "--output-dir", str(output_dir)]) == 2
    assert json_path.read_bytes() == saved_bytes

    def raise_storage(*args: Any, **kwargs: Any) -> int:
        raise StorageIntegrityError("row count shrank")

    monkeypatch.setattr(
        "manga_pulse.cli.fetch_snapshot_payload",
        lambda *, per_page: _make_payload(count=25),
    )
    monkeypatch.setattr("manga_pulse.cli.upsert_year_parquet", raise_storage)
    assert main(["ingest", "--history-dir", str(history_dir), "--output-dir", str(output_dir)]) == 2
    assert json_path.read_bytes() == saved_bytes
