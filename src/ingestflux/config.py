"""Configuration: TOML file < environment (INGESTFLUX_<SECTION>_<KEY>) < CLI ``--set``.

Unknown keys are errors (typos must not silently fall back to defaults). Secrets never live here:
adapters that need credentials take the *name* of an environment variable.
"""

from __future__ import annotations

import os
import tomllib
import typing
from collections.abc import Mapping
from dataclasses import dataclass, field, fields, replace
from pathlib import Path
from typing import Any

from .errors import ConfigError

WIRES = ("auto", "json", "json-gzip", "grpc")


@dataclass(frozen=True)
class SourceConfig:
    adapter: str = "synthetic"
    base_url: str = "http://127.0.0.1:8765"
    # Plain-HTTP is refused unless the host is loopback AND this local-test switch is on.
    allow_insecure_loopback: bool = False
    page_size: int = 500
    max_pages: int = 1_000_000
    # Pages fetched concurrently. Used only if the adapter's contract declares random page
    # access *and* snapshot tokens; otherwise pagination stays sequential (ADR 0011).
    parallel_pages: int = 1
    max_restarts: int = 1  # traversal restarts after the snapshot expires mid-run (bounded)
    # Wire format (ADR 0012): json | json-gzip | grpc | auto (= the format saved by
    # `ingestflux tune` for this source if fresh, otherwise json). grpc needs grpc_target and the
    # optional extra; only sources that offer gRPC support it.
    wire: str = "auto"
    grpc_target: str = ""  # host:port of the source's gRPC endpoint

    def __post_init__(self) -> None:
        _check(1 <= self.page_size <= 10_000, "source.page_size must be in [1, 10000]")
        _check(self.max_pages >= 1, "source.max_pages must be >= 1")
        _check(1 <= self.parallel_pages <= 64, "source.parallel_pages must be in [1, 64]")
        _check(0 <= self.max_restarts <= 5, "source.max_restarts must be in [0, 5]")
        _check(self.wire in WIRES, f"source.wire must be one of {', '.join(WIRES)}")


@dataclass(frozen=True)
class HttpConfig:
    connect_timeout_s: float = 10.0
    read_timeout_s: float = 30.0
    max_response_bytes: int = 16 * 1024 * 1024
    max_attempts: int = 4
    backoff_base_s: float = 0.25
    backoff_max_s: float = 10.0
    max_retry_after_s: float = 60.0
    retry_budget_ratio: float = 0.1
    retry_budget_min: int = 10
    max_requests_per_s: float = 0.0  # client-side pacing for provider rate limits; 0 = off

    def __post_init__(self) -> None:
        _check(self.connect_timeout_s > 0 and self.read_timeout_s > 0, "timeouts must be > 0")
        _check(self.max_response_bytes > 0, "http.max_response_bytes must be > 0")
        _check(1 <= self.max_attempts <= 20, "http.max_attempts must be in [1, 20]")
        _check(0 <= self.backoff_base_s <= self.backoff_max_s, "need 0 <= backoff_base_s <= max")
        _check(self.max_retry_after_s >= 0, "http.max_retry_after_s must be >= 0")
        _check(self.retry_budget_ratio >= 0 and self.retry_budget_min >= 0, "budget must be >= 0")
        _check(self.max_requests_per_s >= 0, "http.max_requests_per_s must be >= 0")


@dataclass(frozen=True)
class RunConfig:
    # Max records being fetched at once (each = detail + linked requests). Pagination adds one.
    # The fixed limit when adaptive = false; the *initial* limit when AIMD runs.
    concurrency: int = 4
    # Max records fetched but not yet written, bounding memory and enforcing in-order output.
    # 0 = 4 * (the highest limit that can be in force).
    window: int = 0
    deadline_s: float = 3600.0  # whole-run deadline; bounds retries and slow sources
    # true = AIMD (ADR 0007); false = fixed `concurrency`; unset / "auto" = use the fixed setting
    # saved by `ingestflux tune` for this source if it is fresh, otherwise AIMD (ADR 0009).
    adaptive: bool | None = None
    tuning_max_age_s: float = 7 * 86400.0  # older tuned settings are ignored in auto mode
    min_concurrency: int = 1
    max_concurrency: int = 64  # hard ceiling; put provider limits here
    decrease_factor: float = 0.7
    latency_tolerance: float = 2.0  # 0 disables the latency congestion signal

    def __post_init__(self) -> None:
        _check(1 <= self.concurrency <= 1024, "run.concurrency must be in [1, 1024]")
        _check(self.deadline_s > 0, "run.deadline_s must be > 0")
        _check(self.tuning_max_age_s > 0, "run.tuning_max_age_s must be > 0")
        if self.adaptive is not False:
            _check(
                1 <= self.min_concurrency <= self.concurrency <= self.max_concurrency <= 1024,
                "need 1 <= run.min_concurrency <= run.concurrency <= run.max_concurrency <= 1024",
            )
            _check(0 < self.decrease_factor < 1, "run.decrease_factor must be in (0, 1)")
            _check(
                self.latency_tolerance == 0 or self.latency_tolerance > 1,
                "run.latency_tolerance must be 0 (off) or > 1",
            )
        _check(
            self.window == 0 or self.window >= self.ceiling,
            "run.window must be 0 (auto) or >= the concurrency ceiling",
        )

    @property
    def ceiling(self) -> int:
        """Highest concurrency limit that can be in force during the run."""
        return self.concurrency if self.adaptive is False else self.max_concurrency

    @property
    def effective_window(self) -> int:
        return self.window or 4 * self.ceiling


@dataclass(frozen=True)
class CacheConfig:
    """In-run sharing of linked resources (ADR 0008). Both mechanisms can be switched off for
    ablation; the persistent incremental cache is a different mechanism (Phase 4)."""

    single_flight: bool = True  # concurrent lookups of one resource share one request
    shared_max_entries: int = 10_000  # completed-response LRU size; 0 disables it
    shared_ttl_s: float = 300.0  # freshness bound for a cached linked resource

    def __post_init__(self) -> None:
        _check(self.shared_max_entries >= 0, "cache.shared_max_entries must be >= 0")
        _check(self.shared_ttl_s > 0, "cache.shared_ttl_s must be > 0")


@dataclass(frozen=True)
class OutputConfig:
    directory: str = "ingestflux-out"
    keep_generations: int = 3
    formula_escape: bool = True

    def __post_init__(self) -> None:
        _check(self.keep_generations >= 1, "output.keep_generations must be >= 1")


@dataclass(frozen=True)
class IncrementalConfig:
    """Persistent reuse of unchanged records across runs (ADR 0010). The cache lives inside each
    published generation; switching this off makes every run cold."""

    enabled: bool = True


@dataclass(frozen=True)
class Config:
    source: SourceConfig = field(default_factory=SourceConfig)
    http: HttpConfig = field(default_factory=HttpConfig)
    output: OutputConfig = field(default_factory=OutputConfig)
    run: RunConfig = field(default_factory=RunConfig)
    cache: CacheConfig = field(default_factory=CacheConfig)
    incremental: IncrementalConfig = field(default_factory=IncrementalConfig)


def _check(ok: bool, msg: str) -> None:
    if not ok:
        raise ConfigError(msg)


def _coerce(raw: object, typ: Any, key: str, from_text: bool) -> object:
    args = typing.get_args(typ)
    if type(None) in args:  # optional setting: "auto" (or unset) means None
        if isinstance(raw, str) and raw.strip().lower() in ("auto", ""):
            return None
        inner = next(a for a in args if a is not type(None))
        return _coerce(raw, inner, key, from_text)
    if from_text and typ is not str:
        assert isinstance(raw, str)
        try:
            if typ is bool:
                if raw.lower() not in ("true", "false", "1", "0"):
                    raise ValueError(raw)
                return raw.lower() in ("true", "1")
            return typ(raw)
        except ValueError:
            raise ConfigError(f"{key}: cannot parse {raw!r} as {typ.__name__}") from None
    if typ is float and isinstance(raw, int) and not isinstance(raw, bool):
        return float(raw)
    if type(raw) is not typ:
        raise ConfigError(f"{key}: expected {typ.__name__}, got {type(raw).__name__}")
    return raw


def load_config(
    path: Path | None = None,
    overrides: Mapping[str, str] | None = None,
    env: Mapping[str, str] = os.environ,
) -> Config:
    # value -> (raw, from_text): env/CLI values are text and get parsed; TOML values are typed.
    layers: dict[str, dict[str, tuple[object, bool]]] = {}
    if path is not None:
        try:
            data = tomllib.loads(path.read_text(encoding="utf-8"))
        except (OSError, tomllib.TOMLDecodeError) as e:
            raise ConfigError(f"cannot read config {path}: {e}") from None
        for section, values in data.items():
            if not isinstance(values, dict):
                raise ConfigError(f"[{section}] must be a table")
            layers.setdefault(section, {}).update({k: (v, False) for k, v in values.items()})
    for name, value in env.items():
        if (
            name.startswith("INGESTFLUX_")
            and name.count("_") >= 2
            and not name.startswith("INGESTFLUX_TEST_")
        ):
            section, _, key = name[len("INGESTFLUX_") :].lower().partition("_")
            layers.setdefault(section, {})[key] = (value, True)
    for dotted, value in (overrides or {}).items():
        section, _, key = dotted.partition(".")
        layers.setdefault(section, {})[key] = (value, True)

    hints = typing.get_type_hints(Config)
    cfg = Config()
    known = {f.name for f in fields(Config)}
    for section, values in layers.items():
        if section not in known:
            raise ConfigError(f"unknown config section [{section}]")
        cls = hints[section]
        types = typing.get_type_hints(cls)
        unknown = set(values) - set(types)
        if unknown:
            raise ConfigError(f"unknown key(s) in [{section}]: {', '.join(sorted(unknown))}")
        parsed: dict[str, Any] = {
            k: _coerce(v, types[k], f"{section}.{k}", text) for k, (v, text) in values.items()
        }
        cfg = replace(cfg, **{section: replace(getattr(cfg, section), **parsed)})
    return cfg
