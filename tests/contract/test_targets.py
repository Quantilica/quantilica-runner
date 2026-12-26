"""Alvos: a recusa de URL fora de loopback e o registro normalizado das trocas."""

from __future__ import annotations

import httpx2
import pytest

from .api import Api, RemoteTargetRefused, check_loopback
from .normalize import normalize


@pytest.mark.parametrize(
    "url",
    ["http://127.0.0.1:8000", "http://localhost:9", "http://[::1]:8000/x"],
)
def test_loopback_urls_are_accepted(url: str) -> None:
    check_loopback(url, {})


@pytest.mark.parametrize(
    "url", ["https://exemplo.invalid", "http://10.0.0.5:8000", "http://127.0.0.2"]
)
def test_other_urls_are_refused_with_a_message(url: str) -> None:
    with pytest.raises(RemoteTargetRefused, match="não é loopback"):
        check_loopback(url, {})


def test_remote_urls_need_the_explicit_permission() -> None:
    check_loopback("https://exemplo.invalid", {"QUANTILICA_CONTRACT_ALLOW_REMOTE": "1"})
    with pytest.raises(RemoteTargetRefused):
        check_loopback(
            "https://exemplo.invalid", {"QUANTILICA_CONTRACT_ALLOW_REMOTE": "0"}
        )


def _record(body: bytes, *, etag: str = '"abc"', status: int = 200) -> list[dict]:
    def handler(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(
            status,
            headers={"ETag": etag, "Content-Type": "application/json"},
            content=body,
        )

    api = Api(httpx2.Client(transport=httpx2.MockTransport(handler)), "k")
    api.get("/x?s=minha-fonte")
    return normalize(api.log, ["minha-fonte"])


def test_volatile_fields_are_masked_and_the_rest_is_kept() -> None:
    first = _record(
        b'{"generated_at": "2026-01-01T10:00:00.123456Z", "version_id": 7,'
        b' "signature": "aaa", "path": "minha-fonte/x.csv", "n": 1}'
    )
    second = _record(
        b'{"generated_at": "2026-12-31T23:59:59.654321Z", "version_id": 99,'
        b' "signature": "bbb", "path": "minha-fonte/x.csv", "n": 1}',
        etag='"zzz"',
    )
    assert first == second
    assert first[0]["request"] == "GET /api/v2/admin/ingest/x?s=<fonte0>"
    assert first[0]["headers"]["ETag"] == '"<assinatura>"'


@pytest.mark.parametrize(
    ("one", "other"),
    [
        (
            b'{"generated_at": "2026-01-01T10:00:00Z"}',
            b'{"generated_at": "2026-01-01T10:00:00.5Z"}',
        ),
        (
            b'{"observed_at": "2026-01-01T10:00:00Z"}',
            b'{"observed_at": "2026-01-01T10:00:01Z"}',
        ),
        (b'{"n": 1}', b'{"n": 2}'),
        (b'{"warnings": []}', b'{"warnings": ["x"]}'),
    ],
)
def test_the_rest_is_compared_exactly(one: bytes, other: bytes) -> None:
    assert _record(one) != _record(other)


def test_status_and_etag_shape_are_compared() -> None:
    assert _record(b"{}") != _record(b"{}", status=201)
    assert _record(b"{}", etag='"a"') != _record(b"{}", etag='W/"a"')
