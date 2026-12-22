"""Pure analytics engine for MANGA-PULSE time-series snapshots."""

from __future__ import annotations

import statistics
from datetime import UTC, datetime

from manga_pulse.schema import (
    CATEGORIES,
    PREVIEW_N,
    SCHEMA_VERSION,
    SOURCE_LABEL,
    TOP_N_EXPORT,
    TOP_SPIKE_THRESHOLD,
    TREND_SERIES_LIMIT,
    ZSCORE_MIN_ITEM_HISTORY,
    ZSCORE_MIN_SNAPSHOTS,
    ZSCORE_MIN_TRENDING,
    Category,
    MangaPulseSnapshot,
    PulseHealth,
    PulseItem,
    PulseRankDelta,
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
)

_SLOT_FORMAT = "%Y-%m-%dT%H:00:00Z"


def floor_snapshot_slot(now: datetime | None = None) -> str:
    """Floor a datetime to the nearest 6-hour UTC slot (00/06/12/18:00:00Z).

    Aware datetimes are converted to UTC. Naive datetimes are assumed to be UTC.
    """
    if now is None:
        dt = datetime.now(UTC)
    elif now.tzinfo is None:
        dt = now.replace(tzinfo=UTC)
    else:
        dt = now.astimezone(UTC)

    floored_hour = (dt.hour // 6) * 6
    return dt.replace(hour=floored_hour, minute=0, second=0, microsecond=0).strftime(_SLOT_FORMAT)


def _parse_utc_slot(slot: str) -> datetime:
    """Parse an ISO-8601 slot string into a timezone-aware UTC datetime."""
    normalized = slot[:-1] + "+00:00" if slot.endswith("Z") else slot
    parsed = datetime.fromisoformat(normalized)
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _category_metric(row: SnapshotRow, category: Category) -> int | None:
    if category == "trending":
        return row.trending
    if category == "popular":
        return row.popularity
    return row.average_score


def compute_momentum_scores(rows: list[SnapshotRow], category: Category) -> dict[int, float]:
    """Normalize each row's primary category metric to 0..100 rounded to 2 decimals.

    Returns 0.0 for all entries when all metric values are None or the max is <= 0.
    """
    if not rows:
        return {}

    values = {row.anilist_id: _category_metric(row, category) for row in rows}
    non_null = [value for value in values.values() if value is not None]
    if not non_null:
        return {anilist_id: 0.0 for anilist_id in values}

    max_value = max(non_null)
    if max_value <= 0:
        return {anilist_id: 0.0 for anilist_id in values}

    return {
        anilist_id: round((value / max_value) * 100.0, 2) if value is not None else 0.0
        for anilist_id, value in values.items()
    }


def compute_robust_zscore(current_value: int, prior_values: list[int]) -> float | None:
    """Compute Modified (Robust) Z-Score using median and MAD.

    Returns None if current_value < ZSCORE_MIN_TRENDING, fewer than
    ZSCORE_MIN_ITEM_HISTORY prior observations exist, or MAD == 0.
    """
    if current_value < ZSCORE_MIN_TRENDING:
        return None
    if len(prior_values) < ZSCORE_MIN_ITEM_HISTORY:
        return None

    median_value = statistics.median(prior_values)
    abs_deviations = [abs(value - median_value) for value in prior_values]
    mad = statistics.median(abs_deviations)
    if mad == 0:
        return None

    return float(0.6745 * (current_value - median_value) / mad)


def _compute_rank_delta(
    rank: int,
    prev_ranks: dict[int, int] | None,
    anilist_id: int,
) -> tuple[int | None, PulseRankDelta]:
    if prev_ranks is None:
        return None, RankDeltaBaseline()
    if anilist_id not in prev_ranks:
        return None, RankDeltaNew()

    prev_rank = prev_ranks[anilist_id]
    if prev_rank > rank:
        return prev_rank, RankDeltaUp(amount=prev_rank - rank)
    if prev_rank < rank:
        return prev_rank, RankDeltaDown(amount=rank - prev_rank)
    return prev_rank, RankDeltaSame()


def build_snapshot(
    all_rows: list[SnapshotRow],
    current_slot: str,
    exported_at: str,
    *,
    last_run_duration_ms: int,
    rows_validated: int,
    rows_quarantined: int,
) -> MangaPulseSnapshot:
    """Build the exported MangaPulseSnapshot contract from stored historical rows."""
    current_dt = _parse_utc_slot(current_slot)
    all_slots_sorted = sorted({row.snapshot_slot for row in all_rows}, key=_parse_utc_slot)
    snapshots_stored = len(all_slots_sorted)

    prior_slots = [slot for slot in all_slots_sorted if _parse_utc_slot(slot) < current_dt]
    prev_slot = prior_slots[-1] if prior_slots else None
    zscore_window_slots = prior_slots[-ZSCORE_MIN_SNAPSHOTS:]
    slots_up_to_current = [
        slot for slot in all_slots_sorted if _parse_utc_slot(slot) <= current_dt
    ]
    series_slots = slots_up_to_current[-TREND_SERIES_LIMIT:]

    if prev_slot is None:
        comparison_window: str | None = None
    else:
        gap_hours = round((current_dt - _parse_utc_slot(prev_slot)).total_seconds() / 3600)
        comparison_window = f"{gap_hours}h"

    rows_by_slot_cat: dict[tuple[str, Category], list[SnapshotRow]] = {}
    for row in all_rows:
        rows_by_slot_cat.setdefault((row.snapshot_slot, row.category), []).append(row)

    for key in rows_by_slot_cat:
        rows_by_slot_cat[key].sort(key=lambda r: r.rank)

    trending_by_slot: dict[str, dict[int, SnapshotRow]] = {
        slot: {
            row.anilist_id: row
            for row in rows_by_slot_cat.get((slot, "trending"), [])[:TOP_N_EXPORT]
        }
        for slot in slots_up_to_current
    }

    z_score_ready = snapshots_stored >= ZSCORE_MIN_SNAPSHOTS
    top25_items: dict[Category, list[PulseItem]] = {}

    for category in CATEGORIES:
        current_rows = rows_by_slot_cat.get((current_slot, category), [])[:TOP_N_EXPORT]
        momentum_scores = compute_momentum_scores(current_rows, category)

        if prev_slot is None:
            prev_ranks: dict[int, int] | None = None
        else:
            prev_rows = rows_by_slot_cat.get((prev_slot, category), [])[:TOP_N_EXPORT]
            prev_ranks = {row.anilist_id: row.rank for row in prev_rows}

        items: list[PulseItem] = []
        for row in current_rows:
            prev_rank, rank_delta = _compute_rank_delta(row.rank, prev_ranks, row.anilist_id)

            z_score: float | None = None
            if category == "trending" and z_score_ready:
                prior_values = [
                    hit.trending
                    for slot in zscore_window_slots
                    if (hit := trending_by_slot.get(slot, {}).get(row.anilist_id)) is not None
                ]
                z_score = compute_robust_zscore(row.trending, prior_values)

            items.append(
                PulseItem(
                    rank=row.rank,
                    prev_rank=prev_rank,
                    anilist_id=row.anilist_id,
                    title=row.title,
                    country_of_origin=row.country_of_origin,
                    format=row.format,
                    status=row.status,
                    genres=list(row.genres[:3]),
                    trending=row.trending,
                    popularity=row.popularity,
                    average_score=row.average_score,
                    chapters=row.chapters,
                    momentum_score=momentum_scores.get(row.anilist_id, 0.0),
                    z_score=z_score,
                    rank_delta=rank_delta,
                    site_url=row.site_url,
                )
            )
        top25_items[category] = items

    trending_items = top25_items["trending"]
    spike_candidates = [
        item
        for item in trending_items
        if item.z_score is not None and item.z_score >= TOP_SPIKE_THRESHOLD
    ]
    top_spike: PulseSpikeItem | None = None
    if spike_candidates:
        best = max(spike_candidates, key=lambda item: (item.z_score or 0.0, -item.rank))
        top_spike = PulseSpikeItem(**best.model_dump(), in_top10=(best.rank <= PREVIEW_N))

    trending_series: list[PulseTrendSeries] = []
    for item in trending_items[:PREVIEW_N]:
        points: list[PulseTrendPoint] = []
        for slot in series_slots:
            hit = trending_by_slot.get(slot, {}).get(item.anilist_id)
            points.append(
                PulseTrendPoint(
                    slot=slot,
                    rank=hit.rank if hit is not None else None,
                    trending=hit.trending if hit is not None else None,
                )
            )
        trending_series.append(
            PulseTrendSeries(
                anilist_id=item.anilist_id,
                title=item.title,
                points=points,
            )
        )

    pipeline_status = "healthy" if rows_quarantined == 0 else "degraded"
    health = PulseHealth(
        pipeline_status=pipeline_status,
        last_run_duration_ms=last_run_duration_ms,
        snapshots_stored=snapshots_stored,
        comparison_window=comparison_window,
        rows_validated=rows_validated,
        rows_quarantined=rows_quarantined,
        source_api="anilist-graphql",
        validation_engine="pydantic-v2",
        storage_engine="duckdb-parquet-release",
        z_score_ready=z_score_ready,
        z_score_min_snapshots=ZSCORE_MIN_SNAPSHOTS,
    )

    return MangaPulseSnapshot(
        schema_version=SCHEMA_VERSION,
        data_as_of=current_slot,
        exported_at=exported_at,
        source_label=SOURCE_LABEL,
        top25=PulseTop25(
            trending=top25_items["trending"],
            popular=top25_items["popular"],
            score=top25_items["score"],
        ),
        trending_series=trending_series,
        top_spike=top_spike,
        health=health,
    )
