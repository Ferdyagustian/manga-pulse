"""AniList public GraphQL client with rate-limit logging, bounded retries, and fail-fast 403."""

from __future__ import annotations

import logging
import math
import random
import time
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

import httpx

if TYPE_CHECKING:
    from manga_pulse.schema import Category

logger = logging.getLogger(__name__)

ANILIST_ENDPOINT = "https://graphql.anilist.co"
USER_AGENT = "manga-pulse/1.0 (+https://github.com/Ferdyagustian/manga-pulse)"

_CATEGORIES: tuple[Category, ...] = ("trending", "popular", "score")
_RATE_LIMIT_HEADERS: tuple[str, ...] = (
    "X-RateLimit-Remaining",
    "X-RateLimit-Reset",
    "Retry-After",
)
_BASE_BACKOFF_S = 1.0
_MAX_BACKOFF_S = 30.0
_MAX_RETRY_AFTER_S = 60.0

ALIASED_QUERY = """
query ($perPage: Int) {
  trending: Page(page: 1, perPage: $perPage) {
    media(type: MANGA, format_in: [MANGA, ONE_SHOT], sort: [TRENDING_DESC], isAdult: false) {
      ...MediaFields
    }
  }
  popular: Page(page: 1, perPage: $perPage) {
    media(type: MANGA, format_in: [MANGA, ONE_SHOT], sort: [POPULARITY_DESC], isAdult: false) {
      ...MediaFields
    }
  }
  score: Page(page: 1, perPage: $perPage) {
    media(type: MANGA, format_in: [MANGA, ONE_SHOT], sort: [SCORE_DESC], isAdult: false) {
      ...MediaFields
    }
  }
}

fragment MediaFields on Media {
  id
  title {
    english
    romaji
  }
  countryOfOrigin
  format
  status
  genres
  trending
  popularity
  averageScore
  chapters
  siteUrl
}
""".strip()


class AniListError(RuntimeError):
    """Base error for AniList GraphQL client failures."""


class AniListBlockedError(AniListError):
    """Raised immediately on HTTP 403 without retrying."""


class AniListPayloadError(AniListError):
    """Raised when the GraphQL response contains errors or an incomplete shape."""


def _log_rate_limit_headers(response: httpx.Response) -> None:
    present = [
        f"{name}={value}"
        for name in _RATE_LIMIT_HEADERS
        if (value := response.headers.get(name)) is not None
    ]
    if present:
        logger.info("AniList response status=%d %s", response.status_code, " ".join(present))


def _parse_retry_after(value: str | None) -> float | None:
    if value is None:
        return None
    try:
        seconds = float(value.strip())
    except ValueError:
        return None
    if not math.isfinite(seconds) or seconds < 0.0:
        return None
    return min(seconds, _MAX_RETRY_AFTER_S)


def _compute_backoff(
    attempt: int,
    retry_after_header: str | None,
    rng_fn: Callable[[], float],
) -> float:
    retry_after = _parse_retry_after(retry_after_header)
    if retry_after is not None:
        return retry_after
    cap = min(_BASE_BACKOFF_S * (2**attempt), _MAX_BACKOFF_S)
    jitter = max(0.0, min(1.0, rng_fn()))
    return cap * (0.5 + 0.5 * jitter)


def _format_graphql_errors(errors: Any) -> str:
    if isinstance(errors, list):
        messages = [
            str(err["message"])
            for err in errors
            if isinstance(err, dict) and err.get("message") is not None
        ]
        if messages:
            return "; ".join(messages[:3])
        return f"{len(errors)} GraphQL error(s)"
    return str(errors)


def _parse_payload(response: httpx.Response) -> dict[Category, list[dict[str, Any]]]:
    try:
        payload = response.json()
    except ValueError as exc:
        raise AniListPayloadError("AniList response body is not valid JSON.") from exc

    if not isinstance(payload, dict):
        raise AniListPayloadError("AniList response JSON root must be an object.")

    errors = payload.get("errors")
    if errors:
        detail = _format_graphql_errors(errors)
        raise AniListPayloadError(f"AniList GraphQL returned errors: {detail}")

    data = payload.get("data")
    if not isinstance(data, dict):
        raise AniListPayloadError("AniList response missing 'data' object.")

    result: dict[Category, list[dict[str, Any]]] = {}
    for category in _CATEGORIES:
        page = data.get(category)
        if not isinstance(page, dict):
            raise AniListPayloadError(f"AniList response missing 'data.{category}' object.")
        media = page.get("media")
        if not isinstance(media, list):
            raise AniListPayloadError(f"AniList response missing 'data.{category}.media' list.")
        result[category] = media
    return result


def fetch_snapshot_payload(
    per_page: int = 25,
    *,
    timeout_s: float = 15.0,
    max_retries: int = 3,
    client: httpx.Client | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
    rng_fn: Callable[[], float] = random.random,
) -> dict[Category, list[dict[str, Any]]]:
    """Fetch trending, popular, and score manga lists in one aliased GraphQL POST."""
    if per_page < 1:
        raise ValueError("per_page must be >= 1")
    if timeout_s <= 0:
        raise ValueError("timeout_s must be > 0")
    if max_retries < 0:
        raise ValueError("max_retries must be >= 0")

    headers = {
        "User-Agent": USER_AGENT,
        "Content-Type": "application/json",
        "Accept": "application/json",
    }
    body = {
        "query": ALIASED_QUERY,
        "variables": {"perPage": per_page},
    }

    def _run(active_client: httpx.Client) -> dict[Category, list[dict[str, Any]]]:
        for attempt in range(max_retries + 1):
            try:
                response = active_client.post(
                    ANILIST_ENDPOINT,
                    json=body,
                    headers=headers,
                    timeout=timeout_s,
                )
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                if attempt >= max_retries:
                    raise AniListError(
                        f"AniList request failed after {attempt + 1} attempt(s): {exc}"
                    ) from exc
                delay = _compute_backoff(attempt, None, rng_fn)
                logger.warning(
                    "AniList transport failure on attempt %d/%d (%s); retrying in %.2fs",
                    attempt + 1,
                    max_retries + 1,
                    type(exc).__name__,
                    delay,
                )
                sleep_fn(delay)
                continue

            _log_rate_limit_headers(response)
            status = response.status_code

            if status == 403:
                raise AniListBlockedError(
                    "AniList returned HTTP 403 (blocked or Cloudflare challenge); "
                    "aborting without retry."
                )

            if status == 429 or 500 <= status <= 599:
                if attempt >= max_retries:
                    raise AniListError(
                        f"AniList returned HTTP {status} after {attempt + 1} attempt(s)."
                    )
                delay = _compute_backoff(attempt, response.headers.get("Retry-After"), rng_fn)
                logger.warning(
                    "AniList returned HTTP %d on attempt %d/%d; retrying in %.2fs",
                    status,
                    attempt + 1,
                    max_retries + 1,
                    delay,
                )
                sleep_fn(delay)
                continue

            if 400 <= status <= 499:
                raise AniListError(f"AniList returned non-retryable HTTP {status}.")

            if not (200 <= status <= 299):
                raise AniListError(f"AniList returned unexpected HTTP {status}.")

            return _parse_payload(response)

        raise AniListError("AniList request loop terminated unexpectedly.")

    if client is not None:
        return _run(client)
    with httpx.Client(timeout=timeout_s) as owned_client:
        return _run(owned_client)
