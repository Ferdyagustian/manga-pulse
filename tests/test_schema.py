"""Tests for manga_pulse.schema boundary validation, quarantine, and JSON Schema v1."""

from __future__ import annotations

from typing import Any

import pytest
from pydantic import ValidationError

from manga_pulse.schema import (
    ALLOWED_FORMATS,
    CATEGORIES,
    MAX_QUARANTINE_RATIO,
    MIN_VALID_PER_CATEGORY,
    PREVIEW_N,
    SCHEMA_VERSION,
    SOURCE_LABEL,
    TOP_N_EXPORT,
    TOP_SPIKE_THRESHOLD,
    TREND_SERIES_LIMIT,
    ZSCORE_MIN_ITEM_HISTORY,
    ZSCORE_MIN_SNAPSHOTS,
    ZSCORE_MIN_TRENDING,
    MangaPulseSnapshot,
    PulseHealth,
    PulseItem,
    PulseSpikeItem,
    PulseTop25,
    PulseTrendPoint,
    PulseTrendSeries,
    RankDeltaBaseline,
    RankDeltaDown,
    RankDeltaNew,
    RankDeltaSame,
    RankDeltaUp,
    SnapshotRow,
    export_json_schema,
    validate_anilist_manga_url,
    validate_category_payload,
)

SLOT = "2026-12-22T12:00:00Z"
INGESTED = "2026-12-22T12:17:05Z"


def _raw_media(**overrides: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "id": 30013,
        "title": {"english": "One Piece", "romaji": "ONE PIECE"},
        "countryOfOrigin": "jp",
        "format": "MANGA",
        "status": "RELEASING",
        "genres": ["Action", "Adventure", "Fantasy", "Comedy"],
        "trending": 120,
        "popularity": 250000,
        "averageScore": 91,
        "chapters": 1130,
        "siteUrl": "https://anilist.co/manga/30013/ONE-PIECE",
    }
    base.update(overrides)
    return base


def _pulse_item(rank: int = 1, anilist_id: int | None = None, **overrides: Any) -> PulseItem:
    aid = anilist_id if anilist_id is not None else 30000 + rank
    base: dict[str, Any] = {
        "rank": rank,
        "prev_rank": None,
        "anilist_id": aid,
        "title": f"Series {rank}",
        "country_of_origin": "JP",
        "format": "MANGA",
        "status": "RELEASING",
        "genres": ["Action", "Adventure", "Fantasy"],
        "trending": 100 - rank,
        "popularity": 50000 - rank * 100,
        "average_score": 85,
        "chapters": 100,
        "momentum_score": 50.0,
        "z_score": None,
        "rank_delta": RankDeltaBaseline(),
        "site_url": f"https://anilist.co/manga/{aid}",
    }
    base.update(overrides)
    return PulseItem(**base)


def test_constants_match_contract() -> None:
    assert SCHEMA_VERSION == 1
    assert SOURCE_LABEL == "ANILIST PUBLIC GRAPHQL"
    assert CATEGORIES == ("trending", "popular", "score")
    assert ALLOWED_FORMATS == ("MANGA", "ONE_SHOT")
    assert MIN_VALID_PER_CATEGORY == 10
    assert MAX_QUARANTINE_RATIO == 0.50
    assert ZSCORE_MIN_SNAPSHOTS == 28
    assert ZSCORE_MIN_ITEM_HISTORY == 14
    assert ZSCORE_MIN_TRENDING == 10
    assert TOP_SPIKE_THRESHOLD == 3.5
    assert TREND_SERIES_LIMIT == 28
    assert TOP_N_EXPORT == 25
    assert PREVIEW_N == 10


@pytest.mark.parametrize(
    "url",
    [
        "https://anilist.co/manga/30013",
        "https://anilist.co/manga/30013/ONE-PIECE",
        "https://anilist.co/manga/30013/ONE-PIECE/",
    ],
)
def test_validate_anilist_manga_url_accepts_valid_urls(url: str) -> None:
    assert validate_anilist_manga_url(url) == url


@pytest.mark.parametrize(
    "bad_url",
    [
        "https://anilist.co.evil.com/manga/1",
        "javascript:alert(1)",
        "http://anilist.co/manga/1",
        "https://anilist.co/anime/1",
        "https://user:pass@anilist.co/manga/1",
        "https://anilist.co:443/manga/1",
        "https://evil.com/https://anilist.co/manga/1",
        "",
        "   ",
    ],
)
def test_validate_anilist_manga_url_rejects_invalid_urls(bad_url: str) -> None:
    with pytest.raises(ValueError):
        validate_anilist_manga_url(bad_url)


def test_validate_category_payload_parses_valid_row_and_normalizes() -> None:
    result = validate_category_payload("trending", [_raw_media()], SLOT, INGESTED)
    assert result.total_raw == 1
    assert result.quarantined == []
    assert len(result.rows) == 1
    row = result.rows[0]
    assert isinstance(row, SnapshotRow)
    assert row.snapshot_slot == SLOT
    assert row.category == "trending"
    assert row.rank == 1
    assert row.ingested_at == INGESTED
    assert row.anilist_id == 30013
    assert row.title == "One Piece"
    assert row.country_of_origin == "JP"
    assert row.format == "MANGA"
    assert row.genres == ["Action", "Adventure", "Fantasy", "Comedy"]
    assert row.average_score == 91
    assert row.chapters == 1130


@pytest.mark.parametrize("english", [None, "", "   ", "\t\n"])
def test_title_english_blank_or_whitespace_falls_back_to_romaji(english: str | None) -> None:
    raw = _raw_media(title={"english": english, "romaji": "  Berserk  "})
    result = validate_category_payload("popular", [raw], SLOT, INGESTED)
    assert len(result.rows) == 1
    assert result.rows[0].title == "Berserk"
    assert result.quarantined == []


def test_title_both_missing_quarantines_row() -> None:
    raw = _raw_media(title={"english": "   ", "romaji": ""})
    result = validate_category_payload("popular", [raw], SLOT, INGESTED)
    assert result.rows == []
    assert len(result.quarantined) == 1
    assert result.quarantined[0].anilist_id == 30013
    assert result.quarantined[0].raw_rank == 1


def test_novel_format_rejected_and_one_shot_accepted() -> None:
    raw_items = [
        _raw_media(id=1, format="NOVEL"),
        _raw_media(id=2, format="ONE_SHOT", siteUrl="https://anilist.co/manga/2"),
    ]
    result = validate_category_payload("score", raw_items, SLOT, INGESTED)
    assert len(result.rows) == 1
    assert result.rows[0].anilist_id == 2
    assert result.rows[0].rank == 1
    assert result.rows[0].format == "ONE_SHOT"
    assert len(result.quarantined) == 1
    assert result.quarantined[0].category == "score"
    assert result.quarantined[0].raw_rank == 1
    assert result.quarantined[0].anilist_id == 1


def test_evil_and_javascript_urls_quarantined_and_reranked() -> None:
    raw_items = [
        _raw_media(id=10, siteUrl="https://anilist.co.evil.com/manga/1"),
        _raw_media(id=11, siteUrl="javascript:alert(1)"),
        _raw_media(id=12, siteUrl="https://anilist.co/manga/12"),
    ]
    result = validate_category_payload("trending", raw_items, SLOT, INGESTED)
    assert result.total_raw == 3
    assert [r.anilist_id for r in result.rows] == [12]
    assert [r.rank for r in result.rows] == [1]
    assert [q.raw_rank for q in result.quarantined] == [1, 2]
    assert [q.anilist_id for q in result.quarantined] == [10, 11]


def test_duplicate_anilist_id_quarantined_and_reranked() -> None:
    raw_items = [
        _raw_media(id=100, siteUrl="https://anilist.co/manga/100"),
        _raw_media(id=100, siteUrl="https://anilist.co/manga/100"),
        _raw_media(id=101, siteUrl="https://anilist.co/manga/101"),
    ]
    result = validate_category_payload("trending", raw_items, SLOT, INGESTED)
    assert result.total_raw == 3
    assert [r.anilist_id for r in result.rows] == [100, 101]
    assert [r.rank for r in result.rows] == [1, 2]
    assert len(result.quarantined) == 1
    assert result.quarantined[0].raw_rank == 2
    assert result.quarantined[0].anilist_id == 100
    assert result.quarantined[0].reason == "duplicate_anilist_id"


def test_average_score_bounds_and_none() -> None:
    raw_items = [
        _raw_media(id=1, averageScore=None, siteUrl="https://anilist.co/manga/1"),
        _raw_media(id=2, averageScore=0, siteUrl="https://anilist.co/manga/2"),
        _raw_media(id=3, averageScore=100, siteUrl="https://anilist.co/manga/3"),
        _raw_media(id=4, averageScore=-1, siteUrl="https://anilist.co/manga/4"),
        _raw_media(id=5, averageScore=101, siteUrl="https://anilist.co/manga/5"),
    ]
    result = validate_category_payload("score", raw_items, SLOT, INGESTED)
    assert [r.anilist_id for r in result.rows] == [1, 2, 3]
    assert [r.average_score for r in result.rows] == [None, 0, 100]
    assert [q.anilist_id for q in result.quarantined] == [4, 5]


def test_chapters_bounds_and_none() -> None:
    raw_items = [
        _raw_media(id=1, chapters=None, siteUrl="https://anilist.co/manga/1"),
        _raw_media(id=2, chapters=0, siteUrl="https://anilist.co/manga/2"),
        _raw_media(id=3, chapters=-5, siteUrl="https://anilist.co/manga/3"),
    ]
    result = validate_category_payload("popular", raw_items, SLOT, INGESTED)
    assert [r.anilist_id for r in result.rows] == [1, 2]
    assert [r.chapters for r in result.rows] == [None, 0]
    assert [q.anilist_id for q in result.quarantined] == [3]


def test_country_of_origin_defaults_to_unknown_when_null_and_rejects_bad_length() -> None:
    raw_items = [
        _raw_media(id=1, countryOfOrigin=None, siteUrl="https://anilist.co/manga/1"),
        _raw_media(id=2, countryOfOrigin="X", siteUrl="https://anilist.co/manga/2"),
        _raw_media(id=3, countryOfOrigin="VERYLONGCC", siteUrl="https://anilist.co/manga/3"),
    ]
    result = validate_category_payload("trending", raw_items, SLOT, INGESTED)
    assert len(result.rows) == 1
    assert result.rows[0].country_of_origin == "UNKNOWN"
    assert [q.anilist_id for q in result.quarantined] == [2, 3]


def test_non_dict_and_bool_id_quarantined_cleanly() -> None:
    raw_items: list[Any] = [
        "corrupt-entry",
        _raw_media(id=True, siteUrl="https://anilist.co/manga/1"),
        _raw_media(id=7, siteUrl="https://anilist.co/manga/7"),
    ]
    result = validate_category_payload("trending", raw_items, SLOT, INGESTED)
    assert [r.anilist_id for r in result.rows] == [7]
    assert len(result.quarantined) == 2
    assert result.quarantined[0].anilist_id is None
    assert result.quarantined[1].anilist_id is None


def test_snapshot_camelcase_serialization_matches_spec() -> None:
    items = [_pulse_item(rank=i) for i in range(1, 11)]
    items[0] = _pulse_item(rank=1, rank_delta=RankDeltaUp(amount=3), prev_rank=4, z_score=4.2)
    items[1] = _pulse_item(rank=2, rank_delta=RankDeltaDown(amount=1), prev_rank=1)
    items[2] = _pulse_item(rank=3, rank_delta=RankDeltaNew())
    items[3] = _pulse_item(rank=4, rank_delta=RankDeltaSame(), prev_rank=4)

    spike = PulseSpikeItem(**items[0].model_dump(), in_top10=True)
    snapshot = MangaPulseSnapshot(
        data_as_of=SLOT,
        exported_at=INGESTED,
        top25=PulseTop25(trending=items, popular=items, score=items),
        trending_series=[
            PulseTrendSeries(
                anilist_id=30001,
                title="Series 1",
                points=[PulseTrendPoint(slot=SLOT, rank=1, trending=99)],
            )
        ],
        top_spike=spike,
        health=PulseHealth(
            pipeline_status="healthy",
            last_run_duration_ms=412,
            snapshots_stored=28,
            comparison_window="6h",
            rows_validated=30,
            rows_quarantined=0,
            z_score_ready=True,
        ),
    )

    payload = snapshot.model_dump(by_alias=True)
    assert set(payload.keys()) == {
        "schemaVersion",
        "dataAsOf",
        "exportedAt",
        "sourceLabel",
        "top25",
        "trendingSeries",
        "topSpike",
        "health",
    }
    assert payload["schemaVersion"] == 1
    assert payload["dataAsOf"] == SLOT
    assert payload["exportedAt"] == INGESTED
    assert payload["sourceLabel"] == "ANILIST PUBLIC GRAPHQL"
    assert set(payload["top25"].keys()) == {"trending", "popular", "score"}
    first = payload["top25"]["trending"][0]
    assert first["prevRank"] == 4
    assert first["anilistId"] == 30001
    assert first["countryOfOrigin"] == "JP"
    assert first["averageScore"] == 85
    assert first["momentumScore"] == 50.0
    assert first["zScore"] == 4.2
    assert first["rankDelta"] == {"kind": "up", "amount": 3}
    assert first["siteUrl"] == "https://anilist.co/manga/30001"
    assert payload["top25"]["trending"][1]["rankDelta"] == {"kind": "down", "amount": 1}
    assert payload["top25"]["trending"][2]["rankDelta"] == {"kind": "new"}
    assert payload["top25"]["trending"][3]["rankDelta"] == {"kind": "same"}
    assert payload["top25"]["trending"][4]["rankDelta"] == {"kind": "baseline"}
    assert payload["trendingSeries"][0]["anilistId"] == 30001
    assert payload["trendingSeries"][0]["points"][0] == {
        "slot": SLOT,
        "rank": 1,
        "trending": 99,
    }
    assert payload["topSpike"]["inTop10"] is True
    assert payload["health"] == {
        "pipelineStatus": "healthy",
        "lastRunDurationMs": 412,
        "snapshotsStored": 28,
        "comparisonWindow": "6h",
        "rowsValidated": 30,
        "rowsQuarantined": 0,
        "sourceApi": "anilist-graphql",
        "validationEngine": "pydantic-v2",
        "storageEngine": "duckdb-parquet-release",
        "zScoreReady": True,
        "zScoreMinSnapshots": 28,
    }


def test_pulse_item_rejects_bad_site_url_and_too_many_genres() -> None:
    with pytest.raises(ValidationError):
        _pulse_item(site_url="https://anilist.co.evil.com/manga/1")
    with pytest.raises(ValidationError):
        _pulse_item(genres=["A", "B", "C", "D"])


def test_export_json_schema_shape() -> None:
    schema = export_json_schema()
    assert schema["$schema"] == "https://json-schema.org/draft/2020-12/schema"
    assert schema["title"] == "MangaPulseSnapshot"
    props = schema["properties"]
    for key in (
        "schemaVersion",
        "dataAsOf",
        "exportedAt",
        "sourceLabel",
        "top25",
        "trendingSeries",
        "topSpike",
        "health",
    ):
        assert key in props
    assert "$defs" in schema
    health_props = schema["$defs"]["PulseHealth"]["properties"]
    assert "zScoreReady" in health_props
    assert "zScoreMinSnapshots" in health_props
    assert "pipelineStatus" in health_props
    spike_props = schema["$defs"]["PulseSpikeItem"]["properties"]
    assert "inTop10" in spike_props
