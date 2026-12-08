"""Transport security and failure classification against a real local HTTP server."""

from __future__ import annotations

import asyncio
import gzip
import json

import pytest
from aiohttp import web
from conftest import running_app

from ingestflux.errors import ConfigError, MalformedResponse, SourceError, TransientSourceError
from ingestflux.telemetry import Histogram, Telemetry
from ingestflux.transport import Http, check_base_url, parse_retry_after, redact


@pytest.mark.parametrize(
    ("url", "allow", "ok"),
    [
        ("https://api.example.com", False, True),
        ("http://api.example.com", True, False),  # plain http never allowed off-loopback
        ("http://127.0.0.1:8000", False, False),  # loopback needs the explicit local-test switch
        ("http://127.0.0.1:8000", True, True),
        ("http://localhost:8000", True, True),
        ("http://[::1]:8000", True, True),
        ("http://10.0.0.5", True, False),
        ("https://user:pw@api.example.com", False, False),
        ("https://api.example.com/?token=x", False, False),
        ("ftp://api.example.com", False, False),
        ("api.example.com", False, False),
    ],
)
def test_base_url_policy(url, allow, ok):
    if ok:
        check_base_url(url, allow)
    else:
        with pytest.raises(ConfigError):
            check_base_url(url, allow)


def test_redact_strips_secrets():
    assert redact("https://u:p@h.example:8443/a/b?token=s#f") == "https://h.example:8443/a/b"


async def _slow(request: web.Request) -> web.Response:
    await asyncio.sleep(2)
    return web.json_response({})


def _app() -> web.Application:
    def h(make):  # type: ignore[no-untyped-def]
        async def handler(r: web.Request) -> web.StreamResponse:
            return make(r)  # type: ignore[no-any-return]

        return handler

    async def redirect(r: web.Request) -> web.Response:
        raise web.HTTPFound("/ok")

    app = web.Application()
    app.router.add_get("/ok", h(lambda r: web.json_response({"a": 1})))
    app.router.add_get("/redirect", redirect)
    app.router.add_get("/big", h(lambda r: web.json_response({"x": "y" * 5000})))
    app.router.add_get("/html", h(lambda r: web.Response(text="<html>", content_type="text/html")))
    app.router.add_get(
        "/deep", h(lambda r: web.Response(text="[" * 100_000, content_type="application/json"))
    )
    app.router.add_get(
        "/s/{code}", h(lambda r: web.json_response({}, status=int(r.match_info["code"])))
    )
    app.router.add_get("/slow", _slow)

    async def gzip_bomb(r: web.Request) -> web.Response:
        # ~200 bytes on the wire, 5 KB after decompression: Content-Length cannot catch it.
        body = gzip.compress(b'{"x":"' + b"a" * 5000 + b'"}')
        return web.Response(
            body=body, content_type="application/json", headers={"Content-Encoding": "gzip"}
        )

    async def chunked(r: web.Request) -> web.StreamResponse:
        resp = web.StreamResponse(headers={"Content-Type": "application/json"})
        resp.enable_chunked_encoding()
        await resp.prepare(r)
        for _ in range(10):
            await resp.write(b" " * 500)
        await resp.write(b"{}")
        await resp.write_eof()
        return resp

    async def brotli(r: web.Request) -> web.Response:
        return web.Response(
            body=bytes([11, 2, 128]) + b"{}" + bytes([3]),
            content_type="application/json",
            headers={"Content-Encoding": "br"},
        )

    async def gzipped_ok(r: web.Request) -> web.Response:
        return web.Response(
            body=gzip.compress(b'{"a": 1}'),
            content_type="application/json",
            headers={"Content-Encoding": "gzip"},
        )

    app.router.add_get("/gzip-bomb", gzip_bomb)
    app.router.add_get("/brotli", brotli)
    app.router.add_get("/gzipped-ok", gzipped_ok)
    app.router.add_get("/chunked", chunked)
    return app


def _get(base: str, path: str, **kw: object) -> object:
    async def go() -> object:
        opts = {
            "connect_timeout_s": 2.0,
            "read_timeout_s": 0.3,
            "max_response_bytes": 1000,
            "max_connections": 2,
            "allow_insecure_loopback": True,
            **kw,
        }
        async with Http(base, Telemetry(), **opts) as http:  # type: ignore[arg-type]
            return await http.get_json(base + path, "test")

    return asyncio.run(go())


@pytest.fixture(scope="module")
def base():
    with running_app(_app()) as url:
        yield url


def test_ok(base):
    assert _get(base, "/ok") == {"a": 1}


@pytest.mark.parametrize(
    ("path", "error", "msg"),
    [
        ("/redirect", SourceError, "redirects are not followed"),
        ("/big", MalformedResponse, "larger than"),
        ("/gzip-bomb", MalformedResponse, "larger than"),
        ("/chunked", MalformedResponse, "larger than"),
        ("/brotli", MalformedResponse, "unsupported Content-Encoding"),
        ("/html", MalformedResponse, "content type"),
        ("/deep", MalformedResponse, "invalid JSON"),
        ("/s/503", TransientSourceError, "503"),
        ("/s/429", TransientSourceError, "429"),
        ("/s/404", SourceError, "404"),
        ("/slow", TransientSourceError, "timeout"),
    ],
)
def test_failures_are_classified(base, path, error, msg):
    limit = 200_000 if path == "/deep" else 1000  # nesting bomb must pass the size cap
    with pytest.raises(error, match=msg) as exc:
        _get(base, path, max_response_bytes=limit)
    if error is SourceError:
        assert not isinstance(exc.value, TransientSourceError)


def test_cross_origin_links_are_refused(base):
    other = base.rsplit(":", 1)[0] + ":1"  # same host, different port = different origin

    async def go() -> None:
        async with Http(
            base,
            Telemetry(),
            connect_timeout_s=1,
            read_timeout_s=1,
            max_response_bytes=10,
            max_connections=1,
            allow_insecure_loopback=True,
        ) as http:
            await http.get_json(other + "/ok", "test")

    with pytest.raises(MalformedResponse, match="outside the source origin"):
        asyncio.run(go())


def test_connection_refused_is_transient(base):
    dead = base.rsplit(":", 1)[0] + ":1"
    # Windows retries SYNs to a closed port, so the connect timeout may fire first.
    with pytest.raises(TransientSourceError, match=r"connection error|timeout"):
        _get(dead, "/ok")


def test_histogram_percentiles_within_bucket_error():
    h = Histogram()
    for i in range(1, 1001):
        h.add(i / 1000)  # 1 ms .. 1 s uniform
    p50 = h.percentile(50)
    assert p50 is not None and 0.5 <= p50 <= 0.55
    assert h.percentile(100) == 1.0
    json.dumps(h.summary())


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (None, None),
        ("0", 0.0),
        ("17", 17.0),
        (" 5 ", 5.0),
        ("Thu, 01 Jan 2026 00:00:10 GMT", 10.0),
        ("Thu, 01 Jan 2026 00:00:00 GMT", 0.0),
        ("Wed, 31 Dec 2025 23:59:00 GMT", 0.0),  # in the past -> no wait
        ("soon", None),
        ("-3", None),
    ],
)
def test_parse_retry_after(value, expected):
    now = 1767225600.0  # 2026-01-01T00:00:00Z
    assert parse_retry_after(value, now=now) == expected


def test_gzip_body_is_decoded_even_if_not_requested(base):
    """A server may compress although we sent Accept-Encoding: identity; we still decode it,
    with the same output cap."""
    assert _get(base, "/gzipped-ok") == {"a": 1}
