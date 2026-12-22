"""Pydantic v2 data contracts, row quarantine validator, and JSON Schema v1 exporter."""

from __future__ import annotations

from typing import Annotated, Any, Literal
from urllib.parse import urlparse

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator
from pydantic.alias_generators import to_camel

SCHEMA_VERSION = 1
SOURCE_LABEL = "ANILIST PUBLIC GRAPHQL"
CATEGORIES: tuple[Category, ...] = ("trending", "popular", "score")
ALLOWED_FORMATS: tuple[MediaFormat, ...] = ("MANGA", "ONE_SHOT")
MIN_VALID_PER_CATEGORY = 10
MAX_QUARANTINE_RATIO = 0.50
ZSCORE_MIN_SNAPSHOTS = 28
ZSCORE_MIN_ITEM_HISTORY = 14
ZSCORE_MIN_TRENDING = 10
TOP_SPIKE_THRESHOLD = 3.5
TREND_SERIES_LIMIT = 28
TOP_N_EXPORT = 25
PREVIEW_N = 10

Category = Literal["trending", "popular", "score"]
MediaFormat = Literal["MANGA", "ONE_SHOT"]

_JSON_SCHEMA_DRAFT = "https://json-schema.org/draft/2020-12/schema"
_JSON_SCHEMA_ID = "https://ferdyagustian.github.io/manga-pulse/pulse.v1.schema.json"


def validate_anilist_manga_url(value: str) -> str:
    """Validate that a siteUrl is an HTTPS AniList manga URL."""
    if not isinstance(value, str):
        raise ValueError("site_url must be a string")
    cleaned = value.strip()
    if not cleaned or any(ch.isspace() for ch in cleaned):
        raise ValueError("site_url must be a non-empty URL without whitespace")
    parsed = urlparse(cleaned)
    if parsed.scheme != "https" or parsed.netloc != "anilist.co":
        raise ValueError("site_url must use https://anilist.co")
    if not parsed.path.startswith("/manga/"):
        raise ValueError("site_url path must start with /manga/")
    return cleaned


def _reject_bool(value: Any) -> Any:
    if isinstance(value, bool):
        raise ValueError("boolean value is not allowed for integer field")
    return value


def _normalize_country_of_origin(value: Any) -> Any:
    if value is None:
        return "UNKNOWN"
    if isinstance(value, str):
        stripped = value.strip().upper()
        return stripped if stripped else "UNKNOWN"
    return value


def _normalize_status(value: Any) -> Any:
    if value is None:
        return "UNKNOWN"
    if isinstance(value, str):
        stripped = value.strip().upper()
        return stripped if stripped else "UNKNOWN"
    return value


def _normalize_genres(value: Any) -> list[str]:
    if value is None:
        return []
    if not isinstance(value, list):
        raise ValueError("genres must be a list of strings")
    cleaned: list[str] = []
    for item in value:
        if not isinstance(item, str):
            raise ValueError("genre entry must be a string")
        stripped = item.strip()
        if stripped:
            cleaned.append(stripped)
    return cleaned


def _resolve_title(raw_title: Any) -> str:
    if not isinstance(raw_title, dict):
        raise ValueError("title_not_object")
    english = raw_title.get("english")
    if isinstance(english, str) and english.strip():
        return english.strip()
    romaji = raw_title.get("romaji")
    if isinstance(romaji, str) and romaji.strip():
        return romaji.strip()
    raise ValueError("title_missing")


def _safe_anilist_id(value: Any) -> int | None:
    if isinstance(value, int) and not isinstance(value, bool) and value > 0:
        return value
    return None


def _sanitize_validation_error(exc: ValidationError) -> str:
    parts: list[str] = []
    for err in exc.errors(include_input=False):
        loc = ".".join(str(p) for p in err["loc"]) or "row"
        parts.append(f"{loc}:{err['type']}")
    return ";".join(parts) if parts else "validation_error"


class RawMediaRow(BaseModel):
    """Validated media record stored at the producer trust boundary."""

    anilist_id: int = Field(gt=0)
    title: str = Field(min_length=1)
    country_of_origin: str = Field(default="UNKNOWN", min_length=2, max_length=8)
    format: MediaFormat
    status: str = Field(default="UNKNOWN", min_length=1)
    genres: list[str] = Field(default_factory=list)
    trending: int = Field(ge=0)
    popularity: int = Field(ge=0)
    average_score: int | None = Field(default=None, ge=0, le=100)
    chapters: int | None = Field(default=None, ge=0)
    site_url: str

    @field_validator(
        "anilist_id",
        "trending",
        "popularity",
        "average_score",
        "chapters",
        mode="before",
    )
    @classmethod
    def _no_bool_ints(cls, value: Any) -> Any:
        return _reject_bool(value)

    @field_validator("country_of_origin", mode="before")
    @classmethod
    def _clean_country(cls, value: Any) -> Any:
        return _normalize_country_of_origin(value)

    @field_validator("status", mode="before")
    @classmethod
    def _clean_status(cls, value: Any) -> Any:
        return _normalize_status(value)

    @field_validator("genres", mode="before")
    @classmethod
    def _clean_genres(cls, value: Any) -> list[str]:
        return _normalize_genres(value)

    @field_validator("site_url")
    @classmethod
    def _clean_site_url(cls, value: str) -> str:
        return validate_anilist_manga_url(value)


class SnapshotRow(RawMediaRow):
    """Persisted Parquet row keyed logically by (snapshot_slot, category, anilist_id)."""

    snapshot_slot: str = Field(min_length=1)
    category: Category
    rank: int = Field(ge=1)
    ingested_at: str = Field(min_length=1)


class QuarantineRecord(BaseModel):
    """Sanitized record describing a single rejected API row."""

    category: Category
    raw_rank: int = Field(ge=1)
    anilist_id: int | None = None
    reason: str = Field(min_length=1)


class ValidationResult(BaseModel):
    """Result of validating and re-ranking one category payload."""

    rows: list[SnapshotRow]
    quarantined: list[QuarantineRecord]
    total_raw: int = Field(ge=0)


def validate_category_payload(
    category: Category,
    raw_items: list[dict[str, Any]],
    snapshot_slot: str,
    ingested_at: str,
) -> ValidationResult:
    """Validate raw AniList media entries, quarantine bad/duplicate rows, and re-rank 1..N."""
    valid_raw: list[RawMediaRow] = []
    quarantined: list[QuarantineRecord] = []
    seen_ids: set[int] = set()

    for raw_rank, item in enumerate(raw_items, start=1):
        if not isinstance(item, dict):
            quarantined.append(
                QuarantineRecord(
                    category=category,
                    raw_rank=raw_rank,
                    anilist_id=None,
                    reason="item_not_object",
                )
            )
            continue

        safe_id = _safe_anilist_id(item.get("id"))
        try:
            title = _resolve_title(item.get("title"))
            media = RawMediaRow(
                anilist_id=item.get("id"),
                title=title,
                country_of_origin=item.get("countryOfOrigin"),
                format=item.get("format"),
                status=item.get("status"),
                genres=item.get("genres"),
                trending=item.get("trending"),
                popularity=item.get("popularity"),
                average_score=item.get("averageScore"),
                chapters=item.get("chapters"),
                site_url=item.get("siteUrl"),
            )
        except ValidationError as exc:
            quarantined.append(
                QuarantineRecord(
                    category=category,
                    raw_rank=raw_rank,
                    anilist_id=safe_id,
                    reason=_sanitize_validation_error(exc),
                )
            )
            continue
        except ValueError as exc:
            quarantined.append(
                QuarantineRecord(
                    category=category,
                    raw_rank=raw_rank,
                    anilist_id=safe_id,
                    reason=str(exc) or "invalid_row",
                )
            )
            continue

        if media.anilist_id in seen_ids:
            quarantined.append(
                QuarantineRecord(
                    category=category,
                    raw_rank=raw_rank,
                    anilist_id=media.anilist_id,
                    reason="duplicate_anilist_id",
                )
            )
            continue

        seen_ids.add(media.anilist_id)
        valid_raw.append(media)

    rows = [
        SnapshotRow(
            **media.model_dump(),
            snapshot_slot=snapshot_slot,
            category=category,
            rank=rank,
            ingested_at=ingested_at,
        )
        for rank, media in enumerate(valid_raw, start=1)
    ]
    return ValidationResult(rows=rows, quarantined=quarantined, total_raw=len(raw_items))


class _CamelModel(BaseModel):
    model_config = ConfigDict(
        alias_generator=to_camel,
        populate_by_name=True,
    )


class RankDeltaUp(_CamelModel):
    kind: Literal["up"] = "up"
    amount: int = Field(ge=1)


class RankDeltaDown(_CamelModel):
    kind: Literal["down"] = "down"
    amount: int = Field(ge=1)


class RankDeltaNew(_CamelModel):
    kind: Literal["new"] = "new"


class RankDeltaSame(_CamelModel):
    kind: Literal["same"] = "same"


class RankDeltaBaseline(_CamelModel):
    kind: Literal["baseline"] = "baseline"


PulseRankDelta = Annotated[
    RankDeltaUp | RankDeltaDown | RankDeltaNew | RankDeltaSame | RankDeltaBaseline,
    Field(discriminator="kind"),
]


class PulseItem(_CamelModel):
    """Single exported ranking entry inside top25.{trending,popular,score}."""

    rank: int = Field(ge=1, le=TOP_N_EXPORT)
    prev_rank: int | None = Field(default=None, ge=1, le=TOP_N_EXPORT)
    anilist_id: int = Field(gt=0)
    title: str = Field(min_length=1)
    country_of_origin: str = Field(min_length=2, max_length=8)
    format: MediaFormat
    status: str = Field(min_length=1)
    genres: list[str] = Field(default_factory=list, max_length=3)
    trending: int = Field(ge=0)
    popularity: int = Field(ge=0)
    average_score: int | None = Field(default=None, ge=0, le=100)
    chapters: int | None = Field(default=None, ge=0)
    momentum_score: float = Field(ge=0, le=100)
    z_score: float | None = None
    rank_delta: PulseRankDelta
    site_url: str

    @field_validator("site_url")
    @classmethod
    def _clean_site_url(cls, value: str) -> str:
        return validate_anilist_manga_url(value)


class PulseTrendPoint(_CamelModel):
    """Single time-series point; rank and trending are null when absent from Top 25."""

    slot: str = Field(min_length=1)
    rank: int | None = Field(default=None, ge=1, le=TOP_N_EXPORT)
    trending: int | None = Field(default=None, ge=0)


class PulseTrendSeries(_CamelModel):
    """Up to 28 chronological snapshots for one current Top-10 trending title."""

    anilist_id: int = Field(gt=0)
    title: str = Field(min_length=1)
    points: list[PulseTrendPoint] = Field(default_factory=list, max_length=TREND_SERIES_LIMIT)


class PulseSpikeItem(PulseItem):
    """Highest Robust Z-Score outlier from current Top-25 trending."""

    in_top10: bool


class PulseHealth(_CamelModel):
    """Pipeline observability metadata exposed alongside snapshot data."""

    pipeline_status: Literal["healthy", "degraded", "fallback"]
    last_run_duration_ms: int = Field(ge=0)
    snapshots_stored: int = Field(ge=0)
    comparison_window: str | None = None
    rows_validated: int = Field(ge=0)
    rows_quarantined: int = Field(ge=0)
    source_api: Literal["anilist-graphql"] = "anilist-graphql"
    validation_engine: Literal["pydantic-v2"] = "pydantic-v2"
    storage_engine: Literal["duckdb-parquet-release"] = "duckdb-parquet-release"
    z_score_ready: bool
    z_score_min_snapshots: Literal[28] = ZSCORE_MIN_SNAPSHOTS


class PulseTop25(_CamelModel):
    """Top 10..25 items for each AniList ranking category."""

    trending: list[PulseItem] = Field(min_length=MIN_VALID_PER_CATEGORY, max_length=TOP_N_EXPORT)
    popular: list[PulseItem] = Field(min_length=MIN_VALID_PER_CATEGORY, max_length=TOP_N_EXPORT)
    score: list[PulseItem] = Field(min_length=MIN_VALID_PER_CATEGORY, max_length=TOP_N_EXPORT)


class MangaPulseSnapshot(_CamelModel):
    """Top-level pulse-latest.json v1 contract shared with Web-Portofolio."""

    schema_version: Literal[1] = SCHEMA_VERSION
    data_as_of: str = Field(min_length=1)
    exported_at: str = Field(min_length=1)
    source_label: Literal["ANILIST PUBLIC GRAPHQL"] = SOURCE_LABEL
    top25: PulseTop25
    trending_series: list[PulseTrendSeries]
    top_spike: PulseSpikeItem | None = None
    health: PulseHealth


def export_json_schema() -> dict[str, Any]:
    """Generate JSON Schema v1 using camelCase wire aliases."""
    schema = MangaPulseSnapshot.model_json_schema(by_alias=True)
    schema.setdefault("$schema", _JSON_SCHEMA_DRAFT)
    schema.setdefault("$id", _JSON_SCHEMA_ID)
    return schema
