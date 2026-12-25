"""Configuration management for tif1."""

import json
import logging
import os
import sys
from pathlib import Path
from typing import Any, Optional

logger = logging.getLogger(__name__)


def _default_cache_dir() -> Path:
    """Return tif1's FastF1-compatible OS-dependent cache directory.

    The platform-specific layout mirrors FastF1 while using ``tif1`` as the
    application directory name:

    - Windows: ``%LOCALAPPDATA%/Temp/tif1``
    - macOS: ``~/Library/Caches/tif1``
    - Linux and other POSIX platforms (FreeBSD, etc.): ``~/.cache/tif1``
      if ``~/.cache`` exists, otherwise ``~/.tif1``
    """
    if sys.platform == "win32":
        local = os.environ.get("LOCALAPPDATA")
        if local:
            return Path(local) / "Temp" / "tif1"
        return _platform_home() / "AppData" / "Local" / "Temp" / "tif1"
    if sys.platform == "darwin":
        return _platform_home() / "Library" / "Caches" / "tif1"
    dot_cache = _platform_home() / ".cache"
    if dot_cache.exists():
        return dot_cache / "tif1"
    return _platform_home() / ".tif1"


def _platform_home() -> Path:
    """``Path.home()`` that never raises: a stripped Windows environment (no
    USERPROFILE/HOMEPATH) falls back to the temporary directory instead of
    failing ``Config()`` and with it ``import tif1``."""
    try:
        return Path.home()
    except RuntimeError:
        import tempfile

        return Path(tempfile.gettempdir())


def _to_bool(value: str) -> bool:
    normalized = value.strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False
    raise ValueError(f"Invalid boolean value: {value}")


def _to_switch(value: str) -> bool | None:
    """A boolean, or None for ``auto`` (the files are asked for where they are announced)."""
    return None if value.strip().lower() == "auto" else _to_bool(value)


def _to_list(value: str) -> list[str]:
    return [item.strip() for item in value.split(",") if item.strip()]


def _home_dir() -> Path:
    """The home directory that holds ``.tif1rc``: ``$HOME`` when set, else the platform home.

    ``Path.home()`` ignores ``HOME`` on Windows (it reads ``USERPROFILE``), so
    the loader and :meth:`Config.save` share this rule; a tool that points
    ``HOME`` at a throwaway directory then reads and writes the same file.
    """
    home = os.environ.get("HOME")
    return Path(home) if home else _platform_home()


class Config:
    """Configuration manager with file support."""

    _instance: Optional["Config"] = None

    def __new__(cls):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __init__(self):
        if hasattr(self, "_initialized"):
            return
        self._initialized = True

        # Default configuration
        self._config = {
            "cache_dir": str(_default_cache_dir()),
            "timeout": 30,
            "max_retries": 3,
            "retry_backoff_factor": 2.0,
            "retry_jitter": True,
            "retry_jitter_max": 0.0,
            "max_retry_delay": 60.0,
            "circuit_breaker_threshold": 5,
            "circuit_breaker_timeout": 60,
            "max_workers": 20,
            # Real-CDN 96-file telemetry batches: 22 beat 20 (median -26%, 5/5
            # interleaved pairs); 64 was slower than 20. See RESULTS.md H7.
            "max_concurrent_requests": 22,
            "enable_cache": True,
            "offline_mode": False,
            "ci_mode": False,
            "lib": "pandas",
            "polars_lap_categorical": False,
            # Cache configuration constants
            "cache_commit_interval": 100,
            "sqlite_timeout": 30.0,
            "memory_cache_max_items": 1024,
            "memory_telemetry_cache_max_items": 2048,
            # Everywhere-missing (all-CDN 4xx) payloads are remembered for this
            # many days instead of re-probing every CDN on every load.
            "missing_payloads_ttl_days": 7.0,
            # The live f1schedule calendar of the current/future season is
            # re-fetched from GitHub once this many hours have passed since the
            # cached copy was downloaded (0 re-fetches on every lookup).
            "schedule_ttl_hours": 6.0,
            # Ergast data (tif1.ergast and the Session results merge): the
            # TracingInsights-Archive/Stats repository is read first, Jolpica
            # (api.jolpi.ca) only for what Stats cannot answer. Current-season
            # payloads and Jolpica answers expire after ergast_ttl_hours; past
            # seasons are cached permanently. Jolpica requests are paced to 4
            # per second (Jolpica's limit) and 200 per hour (fastf1's cap,
            # below Jolpica's 500).
            "ergast_results": True,
            "ergast_fallback": True,
            "jolpica_base_url": "https://api.jolpi.ca/ergast/f1",
            "ergast_ttl_hours": 6.0,
            "ergast_timeout": 5.0,
            "ergast_rate_limit_burst": 4,
            "ergast_rate_limit_hourly": 200,
            "stats_repo": "TracingInsights-Archive/Stats",
            "stats_branch": "main",
            # HTTP session configuration constants
            "keepalive_timeout": 120,
            "keepalive_max_requests": 10000,
            "connection_stats_log_interval": 60.0,
            # Pool exhaustion backoff configuration
            "pool_exhaustion_backoff_base": 0.01,
            "pool_exhaustion_backoff_max": 0.5,
            "pool_exhaustion_backoff_jitter": 0.01,
            "http_multiplexed": True,
            # Argos A7: HTTP/2-only by default. With the switch finally reaching
            # the adapter, interleaved live A/Bs put h2 at parity-to-faster
            # (5/6 full-session pairs, 3/3 small batches) and every collapse
            # regime observed (143 s, 614 s, hours) ran over h3. Set
            # TIF1_HTTP_DISABLE_HTTP3=false to negotiate QUIC again.
            "http_disable_http3": True,
            # Olympia H11: niquests' certificate revocation (OCSP) check costs
            # 120-240 ms before the first request of every process (qh3 import
            # plus a round trip to the CA's responder). It stays on by default;
            # TIF1_HTTP_REVOCATION_CHECK=false skips it (the chain is verified
            # either way).
            "http_revocation_check": True,
            # Elis E3: keep the GOOD OCSP answers (valid until their nextUpdate,
            # at most 7 days) in the SQLite cache and restore them into the next
            # process, which then skips the responder round trip for the same
            # certificate. TIF1_HTTP_REVOCATION_CACHE=false checks afresh in
            # every process.
            "http_revocation_cache": True,
            # Argos A8: warm the shared CDN connection (DNS + TLS) in a daemon
            # thread while get_session() returns, so the first payload request
            # of a cold load rides an already-open connection.
            "cdn_preconnect": True,
            # Elis E2/E9: with cdn_preconnect, fetch a cold load's first files
            # (drivers.json, the session laptimes) over the standard library
            # while pandas/polars imports, and import niquests later, in a
            # daemon thread. Those files are verified (chain and host name)
            # but skip niquests' OCSP check; TIF1_CDN_FIRST_WAVE=false sends
            # them through niquests as before.
            "cdn_first_wave": True,
            # Corinth C1: when get_session() asks for round r of a season right
            # after round r-1 (same session), fetch the files round r-1 fetched
            # for round r+1 in the background, over the first wave's stdlib
            # connections. TIF1_SESSION_LOOKAHEAD=false turns it off.
            "session_lookahead": True,
            # Delphi D1: freeze the heap in an atexit hook so CPython's final
            # garbage collections skip the ~300k objects pandas/numpy/pyarrow
            # (or polars) built at import: 40-80 ms off every script's exit.
            "exit_gc_freeze": True,
            # Thebes TH3: a request on the primary CDN that has not answered
            # within a multiple of that CDN's measured latency (clamped to
            # cdn_hedge_max_delay seconds) is re-issued on the next mirror and
            # the first answer wins; mirrors measured much slower than a
            # fallback are re-ranked behind it for the process.
            "cdn_hedge": True,
            "cdn_hedge_max_delay": 4.0,
            "cdns": [
                "https://cdn.jsdelivr.net/gh/TracingInsights",
                "https://huggingface.co/buckets/tracinginsights",
                "https://cdn.staticdelivr.com/gh/TracingInsights",
            ],
            "cdn_use_minification": False,
            "validate_data": False,
            "validate_lap_times": False,
            "validate_telemetry": False,
            "ultra_cold_start": True,
            "ultra_cold_background_cache_fill": False,
            "ultra_cold_skip_retries": True,
            "prefetch_driver_laps_on_get_driver": True,
            "prefetch_all_telemetry_on_first_lap_request": False,
            "prefetch_all_telemetry_after_laps_load": False,
            "telemetry_prefetch_max_concurrent_requests": 32,
            # load(telemetry=True) means telemetry="lazy" (the default): a
            # driver's laps are fetched in one wave when it is first read (on
            # a cold session a first one-lap read fetches that lap alone).
            # False makes load() fetch every lap's telemetry, as
            # fastf1's load() does (telemetry="eager" asks for that per call).
            "load_telemetry_lazy": True,
            # Cold lazy loads: after a driver's wave, the next N pending drivers
            # (laps-row order) are fetched in the background slots of the same
            # stream; -1 fetches every pending driver, 0 turns the stream off
            # and also the one-lap fetches ahead of a loop over the drivers
            # (Session._queue_lone_lookahead; other values do not change them).
            "lazy_telemetry_lookahead": 1,
            # Background requests of that stream in flight at most (they only
            # start while no foreground lap is queued).
            "lazy_telemetry_background_requests": 22,
            # Gortyn G3 / Naxos N7: a cold wave of two or more laps of one
            # driver asks for the driver's columnar files
            # ({driver}/tel.v3.{first}.bin, ten laps each, ~68% fewer bytes
            # than the gzipped lap JSON) before the per-lap JSON. None
            # (automatic, Paros P7): only for a session whose files the
            # season's formats.v1.json announces (tif1.published_formats), so
            # a session without files costs no request. True: always ask (a
            # 404 is remembered in the missing-payload tier: one failed
            # request per session). False: per-lap JSON only.
            "telemetry_columnar": None,
            # Corinth C10: a cold session asks for its bundle
            # ({year}/{gp}/{session}/session.v1.bin: drivers.json, the
            # laptimes, session_info.json, weather, race control and the
            # Ergast classification in one zstd file) instead of one request
            # per file. None, True and False as for telemetry_columnar.
            "session_bundle": None,
            # Process-pool JSON parsing hurts telemetry-heavy cold starts due to IPC overhead.
            # Keep disabled by default; advanced users can still enable via config/env.
            "json_parse_workers": 0,
            "http_resolvers": ["standard", "doh+cloudflare://", "doh+google://"],
        }

        # Keys a .tif1rc file or an environment variable set (not defaults, not
        # Config.set): consumers that pick a value on their own respect these.
        self._user_keys: set[str] = set()

        # Load from config file
        self._load_config()

        # Override with environment variables
        self._load_env()

    def _load_config(self):
        """Load configuration from .tif1rc file."""
        explicit_config = os.getenv("TIF1_CONFIG_FILE")
        try:
            trust_cwd_config = _to_bool(os.getenv("TIF1_TRUST_CWD_CONFIG", "false"))
        except ValueError:
            logger.warning("Invalid TIF1_TRUST_CWD_CONFIG value, defaulting to false")
            trust_cwd_config = False

        config_paths: list[Path] = []
        if explicit_config:
            config_paths.append(Path(explicit_config).expanduser())
        if trust_cwd_config:
            config_paths.append(Path.cwd() / ".tif1rc")
        config_paths.append(_home_dir() / ".tif1rc")

        for path in config_paths:
            if path.exists():
                try:
                    # utf-8-sig: PowerShell 5 and old Notepad write a byte-order mark.
                    with open(path, encoding="utf-8-sig") as f:
                        user_config = json.load(f)
                    if not isinstance(user_config, dict):
                        logger.warning(f"Config file {path} must contain a JSON object")
                        continue
                    self._config.update(user_config)
                    self._user_keys.update(str(key) for key in user_config)
                    logger.info(f"Loaded config from {path}")
                    break
                except Exception as e:
                    logger.warning(f"Failed to load config from {path}: {e}")

    def _load_env(self):
        """Load configuration from environment variables."""
        env_mapping = {
            "TIF1_CACHE_DIR": "cache_dir",
            "TIF1_TIMEOUT": ("timeout", int),
            "TIF1_MAX_RETRIES": ("max_retries", int),
            "TIF1_RETRY_BACKOFF_FACTOR": ("retry_backoff_factor", float),
            "TIF1_RETRY_JITTER": ("retry_jitter", _to_bool),
            "TIF1_RETRY_JITTER_MAX": ("retry_jitter_max", float),
            "TIF1_MAX_RETRY_DELAY": ("max_retry_delay", float),
            "TIF1_CIRCUIT_BREAKER_THRESHOLD": ("circuit_breaker_threshold", int),
            "TIF1_CIRCUIT_BREAKER_TIMEOUT": ("circuit_breaker_timeout", int),
            "TIF1_POOL_CONNECTIONS": ("pool_connections", int),
            "TIF1_POOL_MAXSIZE": ("pool_maxsize", int),
            "TIF1_MAX_WORKERS": ("max_workers", int),
            "TIF1_MAX_CONCURRENT_REQUESTS": ("max_concurrent_requests", int),
            "TIF1_ENABLE_CACHE": ("enable_cache", _to_bool),
            "TIF1_OFFLINE_MODE": ("offline_mode", _to_bool),
            "TIF1_CI_MODE": ("ci_mode", _to_bool),
            "TIF1_LIB": "lib",
            "TIF1_POLARS_LAP_CATEGORICAL": ("polars_lap_categorical", _to_bool),
            "TIF1_CACHE_COMMIT_INTERVAL": ("cache_commit_interval", int),
            "TIF1_SQLITE_TIMEOUT": ("sqlite_timeout", float),
            "TIF1_MISSING_PAYLOADS_TTL_DAYS": ("missing_payloads_ttl_days", float),
            "TIF1_SCHEDULE_TTL_HOURS": ("schedule_ttl_hours", float),
            "TIF1_ERGAST_RESULTS": ("ergast_results", _to_bool),
            "TIF1_ERGAST_FALLBACK": ("ergast_fallback", _to_bool),
            "TIF1_JOLPICA_BASE_URL": "jolpica_base_url",
            "TIF1_ERGAST_TTL_HOURS": ("ergast_ttl_hours", float),
            "TIF1_ERGAST_TIMEOUT": ("ergast_timeout", float),
            "TIF1_ERGAST_RATE_LIMIT_BURST": ("ergast_rate_limit_burst", int),
            "TIF1_ERGAST_RATE_LIMIT_HOURLY": ("ergast_rate_limit_hourly", int),
            "TIF1_STATS_REPO": "stats_repo",
            "TIF1_STATS_BRANCH": "stats_branch",
            "TIF1_MEMORY_CACHE_MAX_ITEMS": ("memory_cache_max_items", int),
            "TIF1_MEMORY_TELEMETRY_CACHE_MAX_ITEMS": ("memory_telemetry_cache_max_items", int),
            "TIF1_KEEPALIVE_TIMEOUT": ("keepalive_timeout", int),
            "TIF1_KEEPALIVE_MAX_REQUESTS": ("keepalive_max_requests", int),
            "TIF1_CONNECTION_STATS_LOG_INTERVAL": ("connection_stats_log_interval", float),
            "TIF1_POOL_EXHAUSTION_BACKOFF_BASE": ("pool_exhaustion_backoff_base", float),
            "TIF1_POOL_EXHAUSTION_BACKOFF_MAX": ("pool_exhaustion_backoff_max", float),
            "TIF1_POOL_EXHAUSTION_BACKOFF_JITTER": ("pool_exhaustion_backoff_jitter", float),
            "TIF1_HTTP_MULTIPLEXED": ("http_multiplexed", _to_bool),
            "TIF1_HTTP_DISABLE_HTTP3": ("http_disable_http3", _to_bool),
            "TIF1_HTTP_REVOCATION_CHECK": ("http_revocation_check", _to_bool),
            "TIF1_HTTP_REVOCATION_CACHE": ("http_revocation_cache", _to_bool),
            "TIF1_CDN_PRECONNECT": ("cdn_preconnect", _to_bool),
            "TIF1_CDN_FIRST_WAVE": ("cdn_first_wave", _to_bool),
            "TIF1_SESSION_LOOKAHEAD": ("session_lookahead", _to_bool),
            "TIF1_TELEMETRY_COLUMNAR": ("telemetry_columnar", _to_switch),
            "TIF1_SESSION_BUNDLE": ("session_bundle", _to_switch),
            "TIF1_EXIT_GC_FREEZE": ("exit_gc_freeze", _to_bool),
            "TIF1_CDN_HEDGE": ("cdn_hedge", _to_bool),
            "TIF1_CDN_HEDGE_MAX_DELAY": ("cdn_hedge_max_delay", float),
            "TIF1_CDNS": ("cdns", _to_list),
            "TIF1_VALIDATE_DATA": ("validate_data", _to_bool),
            "TIF1_VALIDATE_LAP_TIMES": ("validate_lap_times", _to_bool),
            "TIF1_VALIDATE_TELEMETRY": ("validate_telemetry", _to_bool),
            "TIF1_ULTRA_COLD_START": ("ultra_cold_start", _to_bool),
            "TIF1_ULTRA_COLD_BACKGROUND_CACHE_FILL": (
                "ultra_cold_background_cache_fill",
                _to_bool,
            ),
            "TIF1_ULTRA_COLD_SKIP_RETRIES": ("ultra_cold_skip_retries", _to_bool),
            "TIF1_PREFETCH_DRIVER_LAPS_ON_GET_DRIVER": (
                "prefetch_driver_laps_on_get_driver",
                _to_bool,
            ),
            "TIF1_PREFETCH_ALL_TELEMETRY_ON_FIRST_LAP_REQUEST": (
                "prefetch_all_telemetry_on_first_lap_request",
                _to_bool,
            ),
            "TIF1_PREFETCH_ALL_TELEMETRY_AFTER_LAPS_LOAD": (
                "prefetch_all_telemetry_after_laps_load",
                _to_bool,
            ),
            "TIF1_TELEMETRY_PREFETCH_MAX_CONCURRENT_REQUESTS": (
                "telemetry_prefetch_max_concurrent_requests",
                int,
            ),
            "TIF1_LOAD_TELEMETRY_LAZY": ("load_telemetry_lazy", _to_bool),
            "TIF1_LAZY_TELEMETRY_LOOKAHEAD": ("lazy_telemetry_lookahead", int),
            "TIF1_LAZY_TELEMETRY_BACKGROUND_REQUESTS": (
                "lazy_telemetry_background_requests",
                int,
            ),
            "TIF1_JSON_PARSE_WORKERS": ("json_parse_workers", int),
            "TIF1_HTTP_RESOLVERS": ("http_resolvers", _to_list),
        }

        for env_var, config_key in env_mapping.items():
            value = os.getenv(env_var)
            if value is not None:
                if isinstance(config_key, tuple):
                    key, converter = config_key
                    try:
                        self._config[key] = converter(value)
                        self._user_keys.add(key)
                    except Exception as e:
                        logger.warning(f"Failed to convert {env_var}={value}: {e}")
                else:
                    self._config[config_key] = value
                    self._user_keys.add(config_key)

    def get(self, key: str, default: Any = None) -> Any:
        """Get configuration value with validation."""
        value = self._config.get(key, default)

        # Validate numeric values (must be positive)
        if key in (
            "timeout",
            "max_workers",
            "pool_connections",
            "pool_maxsize",
            "max_concurrent_requests",
            "max_retry_delay",
            "circuit_breaker_threshold",
            "circuit_breaker_timeout",
            "cache_commit_interval",
            "memory_cache_max_items",
            "memory_telemetry_cache_max_items",
            "keepalive_timeout",
            "keepalive_max_requests",
            "telemetry_prefetch_max_concurrent_requests",
            "ergast_rate_limit_burst",
            "ergast_rate_limit_hourly",
        ):
            if value is not None and (not isinstance(value, int | float) or value <= 0):
                logger.warning(f"Invalid {key}={value}, using default={default}")
                return default

        # Validate max_retries (can be 0 or positive)
        if key == "max_retries":
            if value is not None and (not isinstance(value, int | float) or value < 0):
                logger.warning(f"Invalid {key}={value}, using default={default}")
                return default

        if key == "json_parse_workers":
            if value is not None and (not isinstance(value, int) or value < 0):
                logger.warning(f"Invalid {key}={value}, using default={default}")
                return default

        # Validate float values (can be positive floats)
        if key in (
            "sqlite_timeout",
            "cdn_hedge_max_delay",
            "connection_stats_log_interval",
            "pool_exhaustion_backoff_base",
            "pool_exhaustion_backoff_max",
            "pool_exhaustion_backoff_jitter",
            "ergast_timeout",
        ):
            if value is not None and (not isinstance(value, int | float) or value <= 0):
                logger.warning(f"Invalid {key}={value}, using default={default}")
                return default

        # 0.0 is a legitimate retry_jitter_max (jitter disabled) and a
        # legitimate schedule_ttl_hours (always re-fetch); only reject negative
        # or non-numeric values.
        if key in ("retry_jitter_max", "schedule_ttl_hours", "ergast_ttl_hours"):
            if value is not None and (not isinstance(value, int | float) or value < 0):
                logger.warning(f"Invalid {key}={value}, using default={default}")
                return default

        # Validate backoff factor
        if key == "retry_backoff_factor":
            if value is not None and (not isinstance(value, int | float) or value < 1.0):
                logger.warning(f"Invalid {key}={value}, using default={default}")
                return default

        if key == "lib":
            if value not in {"pandas", "polars"}:
                logger.warning(f"Invalid lib={value}, using default={default}")
                return default

        if key == "cache_dir":
            # None (e.g. "cache_dir": null in .tif1rc) or non-path values must
            # never reach Path(str(...)) — str(None) would create a literal
            # "./None" cache directory. Fall back to the platform default.
            if isinstance(value, str | Path):
                return str(Path(value).expanduser())
            if value is not None:
                logger.warning(f"Invalid cache_dir={value}, using default")
            return default if default is not None else str(_default_cache_dir())

        if key == "cdns":
            if not isinstance(value, list):
                logger.warning(f"Invalid cdns={value}, using default={default}")
                return default
            valid_cdns = [
                cdn for cdn in value if isinstance(cdn, str) and cdn.startswith("https://")
            ]
            if not valid_cdns and default is not None:
                logger.warning(f"No valid HTTPS cdns found in {value}, using default={default}")
                return default
            return valid_cdns

        return value

    def is_user_set(self, key: str) -> bool:
        """Whether a ``.tif1rc`` file or an environment variable set ``key``.

        Args:
            key: Configuration key.

        Returns:
            True when the value came from the user's file or environment
            rather than the built-in default.
        """
        return key in self._user_keys

    def set(self, key: str, value: Any):
        """Set configuration value."""
        self._config[key] = value

    def save(self, path: Path | None = None):
        """Save configuration to file."""
        if path is None:
            path = _home_dir() / ".tif1rc"

        try:
            with open(path, "w", encoding="utf-8") as f:
                json.dump(self._config, f, indent=2)
            logger.info(f"Saved config to {path}")
        except Exception as e:
            logger.error(f"Failed to save config to {path}: {e}")


def get_config() -> Config:
    """Get global configuration instance."""
    return Config()
