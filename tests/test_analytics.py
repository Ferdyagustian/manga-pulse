"""Unit tests for MANGA-PULSE analytics engine."""

from __future__ import annotations

import statistics
from datetime import UTC, datetime, timedelta, timezone

import pytest

from manga_pulse.analytics import (
    build_snapshot,
    compute_momentum_scores,
    compute_robust_zscore,
    floor_snapshot_slot,
)
from manga_pulse.schema import (
    CATEGORIES,
    Category,
    RankDeltaBaseline,
    RankDeltaDown,
    RankDeltaNew,
    RankDeltaSame,
    RankDeltaUp,
    SnapshotRow,
)

EXPORTED_AT = "2026-12-22T12:18:00Z"


def _make_row(
    *,
    snapshot_slot: str,
    category: Category = "trending",
    rank: int = 1,
    anilist_id: int = 1001,
    title: str | None = None,
    trending: int = 100,
    popularity: int = 5000,
    average_score: int | None = 85,
    genres: list[str] | None = None,
    ingested_at: str = EXPORTED_AT,
) -> SnapshotRow:
    return SnapshotRow(
        snapshot_slot=snapshot_slot,
        category=category,
        rank=rank,
        ingested_at=ingested_at,
        anilist_id=anilist_id,
        title=title or f"Series {anilist_id}",
        country_of_origin="JP",
        format="MANGA",
        status="RELEASING",
        genres=genres if genres is not None else ["Action", "Drama", "Fantasy", "Adventure"],
        trending=trending,
        popularity=popularity,
        average_score=average_score,
        chapters=42,
        site_url=f"https://anilist.co/manga/{anilist_id}",
    )


def _make_category_rows(
    slot: str,
    count: int = 15,
    *,
    ids: list[int] | None = None,
    trending_fn=None,
    popularity_fn=None,
    score_fn=None,
) -> list[SnapshotRow]:
    rows: list[SnapshotRow] = []
    item_ids = ids if ids is not None else [100 + i for i in range(count)]
    for category in CATEGORIES:
        for idx, item_id in enumerate(item_ids, start=1):
            trending_val = trending_fn(category, idx, item_id) if trending_fn else 100 - idx
            pop_val = popularity_fn(category, idx, item_id) if popularity_fn else 10000 - idx * 100
            score_val = score_fn(category, idx, item_id) if score_fn else 90 - (idx % 10)
            rows.append(
                _make_row(
                    snapshot_slot=slot,
                    category=category,
                    rank=idx,
                    anilist_id=item_id,
                    trending=trending_val,
                    popularity=pop_val,
                    average_score=score_val,
                )
            )
    return rows


def _generate_slots(start_iso: str, count: int, step_hours: int = 6) -> list[str]:
    start = datetime.fromisoformat(start_iso.replace("Z", "+00:00"))
    return [
        (start + timedelta(hours=step_hours * i)).strftime("%Y-%m-%dT%H:00:00Z")
        for i in range(count)
    ]


class TestFloorSnapshotSlot:
    @pytest.mark.parametrize(
        ("dt", "expected"),
        [
            (datetime(2026, 12, 22, 0, 0, 0, tzinfo=UTC), "2026-12-22T00:00:00Z"),
            (datetime(2026, 12, 22, 5, 59, 59, tzinfo=UTC), "2026-12-22T00:00:00Z"),
            (datetime(2026, 12, 22, 6, 0, 0, tzinfo=UTC), "2026-12-22T06:00:00Z"),
            (datetime(2026, 12, 22, 11, 45, 12, tzinfo=UTC), "2026-12-22T06:00:00Z"),
            (datetime(2026, 12, 22, 12, 17, 0, tzinfo=UTC), "2026-12-22T12:00:00Z"),
            (datetime(2026, 12, 22, 17, 59, 59, tzinfo=UTC), "2026-12-22T12:00:00Z"),
            (datetime(2026, 12, 22, 18, 0, 1, tzinfo=UTC), "2026-12-22T18:00:00Z"),
            (datetime(2026, 12, 22, 23, 59, 59, tzinfo=UTC), "2026-12-22T18:00:00Z"),
        ],
    )
    def test_utc_boundaries(self, dt: datetime, expected: str) -> None:
        assert floor_snapshot_slot(dt) == expected

    def test_offset_timezone_normalized_to_utc(self) -> None:
        wib = timezone(timedelta(hours=7))
        # 2026-12-23 01:30+07:00 == 2026-12-22 18:30Z -> floors to 2026-12-22T18:00:00Z
        dt = datetime(2026, 12, 23, 1, 30, 0, tzinfo=wib)
        assert floor_snapshot_slot(dt) == "2026-12-22T18:00:00Z"

    def test_naive_datetime_assumed_utc(self) -> None:
        dt = datetime(2026, 12, 22, 14, 22, 5)
        assert floor_snapshot_slot(dt) == "2026-12-22T12:00:00Z"

    def test_none_returns_valid_utc_slot(self) -> None:
        slot = floor_snapshot_slot(None)
        assert slot.endswith(":00:00Z")
        hour = int(slot[11:13])
        assert hour in {0, 6, 12, 18}


class TestComputeMomentumScores:
    def test_empty_returns_empty(self) -> None:
        assert compute_momentum_scores([], "trending") == {}

    def test_zero_max_guard(self) -> None:
        rows = [
            _make_row(snapshot_slot="2026-12-22T00:00:00Z", anilist_id=1, trending=0),
            _make_row(snapshot_slot="2026-12-22T00:00:00Z", anilist_id=2, trending=0),
        ]
        assert compute_momentum_scores(rows, "trending") == {1: 0.0, 2: 0.0}

    def test_all_average_score_none_guard(self) -> None:
        rows = [
            _make_row(
                snapshot_slot="2026-12-22T00:00:00Z",
                category="score",
                anilist_id=1,
                average_score=None,
            ),
            _make_row(
                snapshot_slot="2026-12-22T00:00:00Z",
                category="score",
                anilist_id=2,
                average_score=None,
            ),
        ]
        assert compute_momentum_scores(rows, "score") == {1: 0.0, 2: 0.0}

    def test_mixed_average_score_and_rounding(self) -> None:
        rows = [
            _make_row(
                snapshot_slot="2026-12-22T00:00:00Z",
                category="score",
                anilist_id=1,
                average_score=90,
            ),
            _make_row(
                snapshot_slot="2026-12-22T00:00:00Z",
                category="score",
                anilist_id=2,
                average_score=60,
            ),
            _make_row(
                snapshot_slot="2026-12-22T00:00:00Z",
                category="score",
                anilist_id=3,
                average_score=None,
            ),
        ]
        assert compute_momentum_scores(rows, "score") == {1: 100.0, 2: 66.67, 3: 0.0}

    def test_popularity_metric_used(self) -> None:
        rows = [
            _make_row(
                snapshot_slot="2026-12-22T00:00:00Z",
                category="popular",
                anilist_id=1,
                trending=1,
                popularity=2000,
            ),
            _make_row(
                snapshot_slot="2026-12-22T00:00:00Z",
                category="popular",
                anilist_id=2,
                trending=999,
                popularity=500,
            ),
        ]
        assert compute_momentum_scores(rows, "popular") == {1: 100.0, 2: 25.0}


class TestComputeRobustZScore:
    def test_returns_none_when_history_too_short(self) -> None:
        assert compute_robust_zscore(100, [10, 12, 14] * 4 + [11]) is None  # 13 items

    def test_returns_none_when_trending_below_threshold(self) -> None:
        prior = [10, 11, 12, 13, 14, 15, 16] * 2
        assert compute_robust_zscore(9, prior) is None

    def test_returns_none_when_mad_is_zero(self) -> None:
        prior = [20] * 14
        assert compute_robust_zscore(100, prior) is None

    def test_exact_robust_zscore_math(self) -> None:
        prior = [10, 12, 14, 16, 18, 20, 22, 24, 26, 28, 30, 32, 34, 36]
        expected_med = statistics.median(prior)
        expected_mad = statistics.median([abs(v - expected_med) for v in prior])
        expected = 0.6745 * (80 - expected_med) / expected_mad

        assert compute_robust_zscore(80, prior) == pytest.approx(expected, rel=1e-12)


class TestBuildSnapshot:
    def test_run_one_baseline(self) -> None:
        slot = "2026-12-22T12:00:00Z"
        rows = _make_category_rows(slot, count=12)

        snapshot = build_snapshot(
            rows,
            slot,
            EXPORTED_AT,
            last_run_duration_ms=420,
            rows_validated=36,
            rows_quarantined=0,
        )

        assert snapshot.data_as_of == slot
        assert snapshot.exported_at == EXPORTED_AT
        assert snapshot.health.pipeline_status == "healthy"
        assert snapshot.health.snapshots_stored == 1
        assert snapshot.health.comparison_window is None
        assert snapshot.health.z_score_ready is False
        assert snapshot.top_spike is None

        for category in CATEGORIES:
            items = getattr(snapshot.top25, category)
            assert len(items) == 12
            for item in items:
                assert item.prev_rank is None
                assert isinstance(item.rank_delta, RankDeltaBaseline)
                assert item.z_score is None
                assert len(item.genres) == 3

        assert len(snapshot.trending_series) == 10
        for series in snapshot.trending_series:
            assert len(series.points) == 1
            assert series.points[0].slot == slot

    def test_rank_deltas_and_12h_gap_window(self) -> None:
        prev_slot = "2026-12-22T00:00:00Z"
        curr_slot = "2026-12-22T12:00:00Z"
        # prev order: 1->10, 2->20, 3->30, 4->40, plus 5..10 padding (10+ required by PulseTop25)
        prev_ids = [10, 20, 30, 40, 60, 61, 62, 63, 64, 65]
        # curr order: 1->30 (up 2), 2->20 (same), 3->50 (new), 4->10 (down 3)
        curr_ids = [30, 20, 50, 10, 60, 61, 62, 63, 64, 65]
        prev_rows = _make_category_rows(prev_slot, ids=prev_ids)
        curr_rows = _make_category_rows(curr_slot, ids=curr_ids)

        snapshot = build_snapshot(
            prev_rows + curr_rows,
            curr_slot,
            EXPORTED_AT,
            last_run_duration_ms=500,
            rows_validated=30,
            rows_quarantined=1,
        )

        assert snapshot.health.pipeline_status == "degraded"
        assert snapshot.health.comparison_window == "12h"
        assert snapshot.health.snapshots_stored == 2

        by_id = {item.anilist_id: item for item in snapshot.top25.trending}
        assert by_id[30].prev_rank == 3
        assert by_id[30].rank_delta == RankDeltaUp(amount=2)
        assert by_id[20].prev_rank == 2
        assert by_id[20].rank_delta == RankDeltaSame()
        assert by_id[50].prev_rank is None
        assert by_id[50].rank_delta == RankDeltaNew()
        assert by_id[10].prev_rank == 1
        assert by_id[10].rank_delta == RankDeltaDown(amount=3)

    def test_zscore_disabled_under_28_snapshots(self) -> None:
        slots = _generate_slots("2026-12-01T00:00:00Z", 27)
        rows: list[SnapshotRow] = []
        for idx, slot in enumerate(slots):
            rows.extend(
                _make_category_rows(
                    slot,
                    count=10,
                    trending_fn=lambda _c, r, _i, s=idx: 200 if s == 26 else 20 + (s % 5) + r,
                )
            )

        snapshot = build_snapshot(
            rows,
            slots[-1],
            EXPORTED_AT,
            last_run_duration_ms=600,
            rows_validated=30,
            rows_quarantined=0,
        )
        assert snapshot.health.snapshots_stored == 27
        assert snapshot.health.z_score_ready is False
        assert snapshot.top_spike is None
        assert all(item.z_score is None for item in snapshot.top25.trending)

    def test_zscore_excludes_current_slot_and_is_none_for_popular_and_score(self) -> None:
        # 30 slots total -> 29 prior slots strictly before current_slot
        # 1 oldest slot (index 0) with extreme value must be excluded from 28-slot prior window
        slots = _generate_slots("2026-12-01T00:00:00Z", 30)
        rows: list[SnapshotRow] = []
        for s_idx, slot in enumerate(slots):
            def trending_val(cat: Category, rank: int, item_id: int, idx: int = s_idx) -> int:
                if item_id == 100:  # rank 1: full 28 prior slots + current spike
                    if idx == 0:
                        return 99999  # outside last 28 prior slots
                    if idx == 29:
                        return 150  # current_slot (must NOT enter baseline!)
                    return 20 + ((idx - 1) % 7) * 2
                if item_id == 101:  # rank 2: current trending < 10
                    return 9 if idx == 29 else 20 + (idx % 5)
                if item_id == 102:  # rank 3: MAD == 0
                    return 120 if idx == 29 else 25
                return 30 + (idx % 4)

            if s_idx < 16:
                # item_id 103 (rank 4) only appears in slots 16..29 -> 13 prior slots (< 14)
                ids = [100 + i for i in range(15) if 100 + i != 103]
            else:
                ids = [100 + i for i in range(15)]

            rows.extend(_make_category_rows(slot, ids=ids, trending_fn=trending_val))

        snapshot = build_snapshot(
            rows,
            slots[-1],
            EXPORTED_AT,
            last_run_duration_ms=700,
            rows_validated=45,
            rows_quarantined=0,
        )

        assert snapshot.health.snapshots_stored == 30
        assert snapshot.health.z_score_ready is True

        # Popular & score must ALWAYS have z_score=None
        assert all(item.z_score is None for item in snapshot.top25.popular)
        assert all(item.z_score is None for item in snapshot.top25.score)

        by_id = {item.anilist_id: item for item in snapshot.top25.trending}
        prior_100 = [20 + ((idx - 1) % 7) * 2 for idx in range(1, 29)]
        expected_med = statistics.median(prior_100)
        expected_mad = statistics.median([abs(v - expected_med) for v in prior_100])
        expected_z = 0.6745 * (150 - expected_med) / expected_mad

        assert by_id[100].z_score == pytest.approx(expected_z, rel=1e-12)
        assert by_id[101].z_score is None  # trending < 10
        assert by_id[102].z_score is None  # MAD == 0
        assert by_id[103].z_score is None  # item history == 13 < 14

    def test_top_spike_from_rank_15_has_in_top10_false(self) -> None:
        slots = _generate_slots("2026-12-01T00:00:00Z", 28)
        rows: list[SnapshotRow] = []
        ids = [200 + i for i in range(16)]
        for s_idx, slot in enumerate(slots):
            def trending_val(cat: Category, rank: int, item_id: int, idx: int = s_idx) -> int:
                if item_id == 214:  # rank 15
                    return 200 if idx == 27 else 20 + (idx % 5)
                return 25 + (idx % 5)

            rows.extend(_make_category_rows(slot, ids=ids, trending_fn=trending_val))

        snapshot = build_snapshot(
            rows,
            slots[-1],
            EXPORTED_AT,
            last_run_duration_ms=550,
            rows_validated=48,
            rows_quarantined=0,
        )

        assert snapshot.top_spike is not None
        assert snapshot.top_spike.anilist_id == 214
        assert snapshot.top_spike.rank == 15
        assert snapshot.top_spike.in_top10 is False
        assert snapshot.top_spike.z_score is not None
        assert snapshot.top_spike.z_score >= 3.5

        dumped = snapshot.model_dump(by_alias=True)
        assert dumped["topSpike"]["inTop10"] is False

    def test_trending_series_gap_has_none_without_interpolation_and_caps_28(self) -> None:
        slots = _generate_slots("2026-12-01T00:00:00Z", 30)
        rows: list[SnapshotRow] = []
        gap_slot = slots[10]
        for s_idx, slot in enumerate(slots):
            ids = [300 + i for i in range(12)]
            if slot == gap_slot:
                ids.remove(300)  # item 300 missing from Top 25 on slot 10
            rows.extend(
                _make_category_rows(
                    slot,
                    ids=ids,
                    trending_fn=lambda _c, r, _i, idx=s_idx: 50 + idx - r,
                )
            )

        snapshot = build_snapshot(
            rows,
            slots[-1],
            EXPORTED_AT,
            last_run_duration_ms=610,
            rows_validated=36,
            rows_quarantined=0,
        )

        assert len(snapshot.trending_series) == 10
        series_300 = next(s for s in snapshot.trending_series if s.anilist_id == 300)
        assert len(series_300.points) == 28
        assert [p.slot for p in series_300.points] == slots[-28:]

        gap_point = next(p for p in series_300.points if p.slot == gap_slot)
        assert gap_point.rank is None
        assert gap_point.trending is None

        present_point = next(p for p in series_300.points if p.slot == slots[-1])
        assert present_point.rank == 1
        assert present_point.trending == 50 + 29 - 1

    def test_year_rollover_comparison_window(self) -> None:
        prev_slot = "2026-12-31T18:00:00Z"
        curr_slot = "2027-01-01T00:00:00Z"
        prev_rows = _make_category_rows(prev_slot, ids=[1, 2, 3, 4, 11, 12, 13, 14, 15, 16])
        curr_rows = _make_category_rows(curr_slot, ids=[2, 1, 3, 5, 11, 12, 13, 14, 15, 16])

        snapshot = build_snapshot(
            prev_rows + curr_rows,
            curr_slot,
            "2027-01-01T00:17:00Z",
            last_run_duration_ms=333,
            rows_validated=30,
            rows_quarantined=0,
        )

        assert snapshot.data_as_of == "2027-01-01T00:00:00Z"
        assert snapshot.health.comparison_window == "6h"
        assert snapshot.health.snapshots_stored == 2
        by_id = {item.anilist_id: item for item in snapshot.top25.trending}
        assert by_id[2].prev_rank == 2
        assert by_id[2].rank_delta == RankDeltaUp(amount=1)
        assert by_id[1].prev_rank == 1
        assert by_id[1].rank_delta == RankDeltaDown(amount=1)
        assert by_id[5].prev_rank is None
        assert by_id[5].rank_delta == RankDeltaNew()
