"""Tests for manga_pulse.anilist_client using httpx.MockTransport (no live network)."""

from __future__ import annotations

import json
import logging
from typing import Any

import httpx
import pytest

from manga_pulse.anilist_client import (
    ALIASED_QUERY,
    ANILIST_ENDPOINT,
    USER_AGENT,
    AniListBlockedError,
    AniListError,
    AniListPayloadError,
    fetch_snapshot_payload,
)


def _sample_item(media_id: int) -> dict[str, Any]:
    return {
        "id": media_id,
        "title": {"english": f"Series {media_id}", "romaji": f"Romaji {media_id}"},
        "countryOfOrigin": "JP",
        "format": "MANGA",
        "status": "RELEASING",
        "genres": ["Action"],
        "trending": 100,
        "popularity": 5000,
        "averageScore": 84,
        "chapters": 12,
        "siteUrl": f"https://anilist.co/manga/{media_id}/series-{media_id}",
    }


def _valid_payload() -> dict[str, Any]:
    return {
        "data": {
            "trending": {"media": [_sample_item(1)]},
            "popular": {"media": [_sample_item(2)]},
            "score": {"media": [_sample_item(3)]},
        }
    }


def _make_client(handler: Any) -> httpx.Client:
    return httpx.Client(transport=httpx.MockTransport(handler))


def test_single_aliased_post_contract_and_headers() -> None:
    seen_requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_requests.append(request)
        return httpx.Response(200, json=_valid_payload())

    with _make_client(handler) as client:
        result = fetch_snapshot_payload(
            per_page=15,
            client=client,
            sleep_fn=lambda _: (_ for _ in ()).throw(AssertionError("unexpected sleep")),
        )
        assert not client.is_closed

    assert len(seen_requests) == 1
    req = seen_requests[0]
    assert req.method == "POST"
    assert str(req.url) == ANILIST_ENDPOINT
    assert req.headers["User-Agent"] == USER_AGENT
    assert req.headers["Content-Type"] == "application/json"

    sent_body = json.loads(req.content.decode("utf-8"))
    assert sent_body["query"] == ALIASED_QUERY
    assert sent_body["variables"] == {"perPage": 15}

    for alias in ("trending:", "popular:", "score:", "fragment MediaFields on Media"):
        assert alias in ALIASED_QUERY
    assert ALIASED_QUERY.count("type: MANGA") == 3
    assert ALIASED_QUERY.count("format_in: [MANGA, ONE_SHOT]") == 3
    assert ALIASED_QUERY.count("isAdult: false") == 3

    assert set(result.keys()) == {"trending", "popular", "score"}
    assert result["trending"][0]["id"] == 1
    assert result["popular"][0]["id"] == 2
    assert result["score"][0]["id"] == 3


def test_logs_rate_limit_headers_when_present(caplog: pytest.LogCaptureFixture) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            headers={
                "X-RateLimit-Remaining": "27",
                "X-RateLimit-Reset": "1735000000",
                "Retry-After": "12",
            },
            json=_valid_payload(),
        )

    with caplog.at_level(logging.INFO, logger="manga_pulse.anilist_client"):
        with _make_client(handler) as client:
            fetch_snapshot_payload(client=client)

    assert "X-RateLimit-Remaining=27" in caplog.text
    assert "X-RateLimit-Reset=1735000000" in caplog.text
    assert "Retry-After=12" in caplog.text


def test_omits_rate_limit_log_when_headers_absent(caplog: pytest.LogCaptureFixture) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=_valid_payload())

    with caplog.at_level(logging.INFO, logger="manga_pulse.anilist_client"):
        with _make_client(handler) as client:
            fetch_snapshot_payload(client=client)

    assert "X-RateLimit-Remaining" not in caplog.text
    assert "X-RateLimit-Reset" not in caplog.text
    assert "Retry-After" not in caplog.text


def test_http_403_fails_fast_without_retry_or_sleep() -> None:
    attempts = 0
    sleeps: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        return httpx.Response(403, text="Cloudflare challenge")

    with _make_client(handler) as client:
        with pytest.raises(AniListBlockedError) as exc_info:
            fetch_snapshot_payload(client=client, sleep_fn=sleeps.append)

    assert isinstance(exc_info.value, AniListError)
    assert attempts == 1
    assert sleeps == []


@pytest.mark.parametrize("status_code", [400, 401, 404, 422])
def test_other_4xx_fails_fast_without_retry_or_sleep(status_code: int) -> None:
    attempts = 0
    sleeps: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        return httpx.Response(status_code, text="bad request")

    with _make_client(handler) as client:
        with pytest.raises(AniListError) as exc_info:
            fetch_snapshot_payload(client=client, sleep_fn=sleeps.append)

    assert not isinstance(exc_info.value, AniListBlockedError)
    assert attempts == 1
    assert sleeps == []


def test_http_429_respects_numeric_retry_after_and_caps() -> None:
    attempts = 0
    sleeps: list[float] = []
    responses = [
        httpx.Response(429, headers={"Retry-After": "7"}),
        httpx.Response(429, headers={"Retry-After": "999"}),
        httpx.Response(200, json=_valid_payload()),
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        resp = responses[attempts]
        attempts += 1
        return resp

    with _make_client(handler) as client:
        result = fetch_snapshot_payload(client=client, sleep_fn=sleeps.append)

    assert attempts == 3
    assert sleeps == [7.0, 60.0]
    assert len(result["trending"]) == 1


@pytest.mark.parametrize("bad_retry_after", ["not-a-number", "-5", "NaN", "inf"])
def test_invalid_retry_after_falls_back_to_backoff(bad_retry_after: str) -> None:
    attempts = 0
    sleeps: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(429, headers={"Retry-After": bad_retry_after})
        return httpx.Response(200, json=_valid_payload())

    with _make_client(handler) as client:
        fetch_snapshot_payload(client=client, sleep_fn=sleeps.append, rng_fn=lambda: 1.0)

    assert attempts == 2
    assert sleeps == [1.0]


def test_http_5xx_retries_with_exponential_backoff_and_jitter() -> None:
    attempts = 0
    sleeps: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts <= 3:
            return httpx.Response(502 + (attempts - 1))
        return httpx.Response(200, json=_valid_payload())

    with _make_client(handler) as client:
        result = fetch_snapshot_payload(
            client=client,
            max_retries=3,
            sleep_fn=sleeps.append,
            rng_fn=lambda: 0.5,
        )

    assert attempts == 4
    assert sleeps == [0.75, 1.5, 3.0]
    assert len(result["popular"]) == 1


def test_http_429_exhausts_max_retries_without_trailing_sleep() -> None:
    attempts = 0
    sleeps: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        return httpx.Response(429)

    with _make_client(handler) as client:
        with pytest.raises(AniListError, match="429"):
            fetch_snapshot_payload(
                client=client,
                max_retries=3,
                sleep_fn=sleeps.append,
                rng_fn=lambda: 0.0,
            )

    assert attempts == 4
    assert sleeps == [0.5, 1.0, 2.0]


@pytest.mark.parametrize(
    "exc_factory",
    [
        lambda req: httpx.ReadTimeout("timed out", request=req),
        lambda req: httpx.ConnectError("connection reset", request=req),
    ],
)
def test_timeout_and_transport_errors_retry_then_raise(exc_factory: Any) -> None:
    attempts = 0
    sleeps: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        raise exc_factory(request)

    with _make_client(handler) as client:
        with pytest.raises(AniListError, match="3 attempt"):
            fetch_snapshot_payload(
                client=client,
                max_retries=2,
                sleep_fn=sleeps.append,
                rng_fn=lambda: 1.0,
            )

    assert attempts == 3
    assert sleeps == [1.0, 2.0]


def test_timeout_recovers_on_retry() -> None:
    attempts = 0
    sleeps: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise httpx.ReadTimeout("slow", request=request)
        return httpx.Response(200, json=_valid_payload())

    with _make_client(handler) as client:
        result = fetch_snapshot_payload(
            client=client,
            max_retries=2,
            sleep_fn=sleeps.append,
            rng_fn=lambda: 0.0,
        )

    assert attempts == 2
    assert sleeps == [0.5]
    assert len(result["score"]) == 1


@pytest.mark.parametrize(
    "response_kwargs",
    [
        {"text": "not json"},
        {"json": ["not", "an", "object"]},
        {"json": {"errors": [{"message": "Rate limit exceeded"}]}},
        {
            "json": {
                "errors": [{"message": "Partial failure"}],
                **_valid_payload(),
            }
        },
        {"json": {}},
        {"json": {"data": None}},
        {"json": {"data": {"trending": {"media": []}, "popular": {"media": []}}}},
        {
            "json": {
                "data": {
                    "trending": None,
                    "popular": {"media": []},
                    "score": {"media": []},
                }
            }
        },
        {
            "json": {
                "data": {
                    "trending": {"media": "not-a-list"},
                    "popular": {"media": []},
                    "score": {"media": []},
                }
            }
        },
    ],
)
def test_payload_errors_raise_anilist_payload_error(response_kwargs: dict[str, Any]) -> None:
    attempts = 0
    sleeps: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        return httpx.Response(200, **response_kwargs)

    with _make_client(handler) as client:
        with pytest.raises(AniListPayloadError):
            fetch_snapshot_payload(client=client, sleep_fn=sleeps.append)

    assert attempts == 1
    assert sleeps == []


def test_empty_errors_list_and_raw_items_pass_through() -> None:
    payload = _valid_payload()
    payload["errors"] = []
    payload["data"]["trending"]["media"].append("bad-row-for-schema-quarantine")

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=payload)

    with _make_client(handler) as client:
        result = fetch_snapshot_payload(client=client)

    assert result["trending"][-1] == "bad-row-for-schema-quarantine"


def test_owned_client_is_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    created: list[httpx.Client] = []
    real_client = httpx.Client

    def fake_client(**kwargs: Any) -> httpx.Client:
        instance = real_client(
            transport=httpx.MockTransport(lambda _: httpx.Response(200, json=_valid_payload())),
            **kwargs,
        )
        created.append(instance)
        return instance

    monkeypatch.setattr(httpx, "Client", fake_client)
    result = fetch_snapshot_payload()

    assert len(created) == 1
    assert created[0].is_closed
    assert len(result["trending"]) == 1


@pytest.mark.parametrize(
    "kwargs",
    [
        {"per_page": 0},
        {"timeout_s": 0},
        {"max_retries": -1},
    ],
)
def test_invalid_arguments_raise_value_error(kwargs: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        fetch_snapshot_payload(**kwargs)
