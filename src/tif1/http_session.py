"""Shared HTTP session management for tif1."""

import atexit
import logging
import os
import threading
import time
from typing import Any

logger = logging.getLogger(__name__)

# Deferred imports
_niquests = None

# Shared session state
_shared_session: Any | None = None
_session_lock = threading.Lock()

#: Resolver specifiers in niquests' ``<scheme>+<provider>://`` form: standard
#: DNS first, then DNS-over-HTTPS fallbacks. (``doh://cloudflare`` is parsed as
#: a DoH server literally named "cloudflare" and never resolves anything.)
DEFAULT_RESOLVERS: tuple[str, ...] = ("standard", "doh+cloudflare://", "doh+google://")

# Pre-0.8 config files spelled the DoH fallbacks as ``doh://<provider>``.
_LEGACY_RESOLVER_SPELLINGS = {
    "doh://cloudflare": "doh+cloudflare://",
    "doh://google": "doh+google://",
    "doh://quad9": "doh+quad9://",
    "doh://adguard": "doh+adguard://",
    "doh://nextdns": "doh+nextdns://",
}


def _normalize_resolver(resolver: str) -> str:
    """Map the legacy ``doh://<provider>`` spelling to niquests' ``doh+<provider>://``."""
    return _LEGACY_RESOLVER_SPELLINGS.get(resolver.lower(), resolver)


_user_agent_value: str | None = None


def user_agent() -> str:
    """``tif1/{version} (+homepage)``: the User-Agent of every tif1 request.

    The Jolpica API refuses requests without a descriptive User-Agent; the
    CDNs ignore it. The version lookup (the dist-info header, without
    importlib.metadata: :mod:`tif1.core_utils.dist_version`) runs once.
    """
    global _user_agent_value
    if _user_agent_value is None:
        try:
            from .core_utils.dist_version import tif1_version

            version = tif1_version()
        except Exception:
            version = "0.0.0"
        _user_agent_value = f"tif1/{version} (+https://github.com/TracingInsights/tif1)"
    return _user_agent_value


def _response_reused_connection(response: Any) -> bool:
    """Whether a niquests response rode an already-open pooled connection.

    niquests records the handshake timings on ``response.conn_info``; a reused
    connection performs no new TCP/TLS handshake, so ``established_latency``
    and ``tls_handshake_latency`` are zero (or absent). Unknown shapes (mocks,
    other clients) count as not reused.
    """
    info = getattr(response, "conn_info", None)
    if info is None:
        return False
    established = getattr(info, "established_latency", None)
    handshake = getattr(info, "tls_handshake_latency", None)
    return not established and not handshake


# Connection reuse metrics
_connection_metrics = {
    "total_requests": 0,
    "connections_created": 0,
    "connections_reused": 0,
    "last_log_time": 0.0,
}
_metrics_lock = threading.Lock()


def _import_niquests():
    """Lazy import niquests."""
    global _niquests
    if _niquests is None:
        import niquests

        _niquests = niquests
    return _niquests


def _serialize_tls_setup(adapter: Any) -> None:
    """Let one thread at a time apply the TLS settings of ``adapter``'s pools.

    niquests configures a host's pool in the thread of its first request,
    without a lock. When a wave's worker threads all send their first request
    to one host, a late thread configures the pool again while the others
    connect: niquests 3.21.6 then prints a ``SecurityWarning`` about TLS
    settings that never changed. Under the lock the first thread configures
    the pool and the others find it done.
    """
    lock = threading.Lock()
    cert_verify = adapter.cert_verify

    def _locked_cert_verify(*args: Any, **kwargs: Any) -> Any:
        with lock:
            return cert_verify(*args, **kwargs)

    adapter.cert_verify = _locked_cert_verify


def _create_session() -> Any:
    """Create HTTP session with optimized settings and DoH fallback.

    Returns:
        niquests.Session configured with connection pooling and DoH resolver

    Raises:
        NetworkError: If session creation fails with all resolvers
    """
    from .config import get_config
    from .exceptions import NetworkError

    niquests = _import_niquests()
    config = get_config()
    multiplexed = bool(config.get("http_multiplexed", False))
    disable_http3 = bool(config.get("http_disable_http3", False))
    # Olympia H11: niquests checks certificate revocation (OCSP) on the first
    # connection to every certificate: it imports qh3 and posts to the CA's
    # responder before the first request may go out, 120-240 ms on every
    # cold process. The check stays on by default; ``http_revocation_check``
    # False skips it (the chain is still verified; the check is soft-fail).
    revocation_check = bool(config.get("http_revocation_check", True))
    revocation: dict[str, Any] = {} if revocation_check else {"revocation_configuration": None}

    # Dynamic pool sizing based on concurrency.
    target_concurrency = max(
        config.get("max_workers", 20),
        config.get("max_concurrent_requests", 20),
        config.get("telemetry_prefetch_max_concurrent_requests", 128),
    )

    # Dynamic pool sizing based on concurrency
    # If explicit pool_connections is set, use it; otherwise calculate from max_workers
    if config.get("pool_connections") is not None:
        pool_connections = max(10, config.get("pool_connections"))
    else:
        # Calculate based on effective target concurrency with minimum of 256.
        pool_connections = max(256, target_concurrency)

    # If explicit pool_maxsize is set, use it; otherwise set to 4x connections for bursts
    # Ensure minimum of 512 for optimal concurrent requests
    if config.get("pool_maxsize") is not None:
        pool_maxsize = max(512, pool_connections, config.get("pool_maxsize"))
    else:
        # Set to 4x connections for burst handling, minimum 512
        pool_maxsize = max(512, pool_connections * 4)

    configured_resolvers = config.get("http_resolvers", list(DEFAULT_RESOLVERS))
    resolvers: list[str | None] = []

    if isinstance(configured_resolvers, list):
        for resolver in configured_resolvers:
            if not isinstance(resolver, str):
                continue
            normalized = resolver.strip().lower()
            if normalized in {"standard", "default", "none", ""}:
                resolvers.append(None)
            else:
                resolvers.append(_normalize_resolver(resolver.strip()))

    if not resolvers:
        resolvers = [None, *DEFAULT_RESOLVERS[1:]]

    for resolver in resolvers:
        session = None
        try:
            if resolver:
                session = niquests.Session(
                    multiplexed=multiplexed,
                    resolver=resolver,
                    disable_http3=disable_http3,
                    **revocation,
                )
                logger.debug(f"HTTP session initialized with {resolver}")
            else:
                session = niquests.Session(
                    multiplexed=multiplexed,
                    disable_http3=disable_http3,
                    **revocation,
                )
                logger.debug("HTTP session initialized with standard DNS")
            # Skip env/netrc resolution on every request; this is costly at telemetry scale.
            session.trust_env = False
            # ... but resolve the proxies once: the environment variables on
            # every platform and the registry setting on Windows, which
            # trust_env=False would otherwise ignore.
            from urllib.request import getproxies

            proxies = getproxies()
            if proxies:
                session.proxies = proxies

            # The adapter owns name resolution in niquests, so the resolver
            # must be handed to the replacement adapter or it is silently lost.
            # Argos A7: the replacement adapter owns protocol negotiation
            # too, so the HTTP/3 switch must be handed to it as well or the
            # ``http_disable_http3`` knob is silently lost (E7 could not
            # measure an h2-only variant for exactly this reason).
            adapter = niquests.adapters.HTTPAdapter(
                pool_connections=pool_connections,
                pool_maxsize=pool_maxsize,
                pool_block=False,
                resolver=resolver,
                disable_http3=disable_http3,
                **revocation,
            )
            _serialize_tls_setup(adapter)
            session.mount("https://", adapter)
            # Enable connection keep-alive with timeout and max requests
            keepalive_timeout = config.get("keepalive_timeout", 120)
            keepalive_max_requests = config.get("keepalive_max_requests", 1000)
            session.headers.update(
                {
                    "User-Agent": user_agent(),
                    "Connection": "keep-alive",
                    "Keep-Alive": f"timeout={keepalive_timeout}, max={keepalive_max_requests}",
                }
            )
            if revocation_check:
                _prepare_revocation_check(session, config)
            return session
        except Exception as e:
            # Release connection resources on failure
            if session is not None:
                try:
                    session.close()
                except Exception:
                    pass
            logger.warning(f"Failed to initialize with {resolver or 'standard DNS'}: {e}")

    raise NetworkError(url="session_init", status_code=None)


#: Whether the shared session's OCSP verdicts go to the SQLite cache (Elis E3).
_ocsp_persist = False


def _prepare_revocation_check(session: Any, config: Any) -> None:
    """Make the session's first OCSP check cheap (Elis E3, :mod:`tif1.ocsp_cache`).

    Loads qh3's hazmat layer without the QUIC stack, then restores the GOOD
    verdicts earlier processes persisted, so a certificate checked before
    skips the responder round trip. Best effort: the check itself is
    niquests' and runs unchanged when anything here fails.
    """
    global _ocsp_persist
    from . import ocsp_cache

    ocsp_cache.preload_hazmat()
    if (
        not bool(config.get("http_revocation_cache", True))
        or not bool(config.get("enable_cache", True))
        or bool(config.get("offline_mode", False))
        or getattr(session, "_ocsp_cache", None) is not None
    ):
        return
    try:
        from .cache import get_cache

        restored = ocsp_cache.seed(session, get_cache())
        _ocsp_persist = True
        if restored:
            logger.debug("Restored %d OCSP verdict(s) from the cache", restored)
    except Exception as e:  # a cache problem never blocks the session
        logger.debug("OCSP verdict restore skipped: %s", e)


def persist_ocsp_verdicts(session: Any | None = None) -> None:
    """Write the GOOD OCSP verdicts the shared session collected to the cache.

    Called after each connection warm-up and when the session closes; a no-op
    when nothing is new, when the cache is not open, or when
    ``http_revocation_cache`` is off.
    """
    if not _ocsp_persist:
        return
    session = session if session is not None else _shared_session
    if session is None:
        return
    from . import cache as cache_module

    cache = cache_module._cache
    if cache is None:
        return
    try:
        from . import ocsp_cache

        ocsp_cache.persist(session, cache)
    except Exception as e:  # best effort, never surfaces
        logger.debug("OCSP verdict persist skipped: %s", e)


def get_session() -> Any:
    """Get or create shared HTTP session (thread-safe).

    Returns:
        Shared niquests.Session instance
    """
    global _shared_session
    if _shared_session is not None:
        return _shared_session

    with _session_lock:
        if _shared_session is not None:
            return _shared_session
        _shared_session = _create_session()
        _track_connection_created()
        return _shared_session


#: Connection warm-ups in flight (:func:`warm_connections`, Olympia H11). The
#: first requests of a cold load wait for them instead of opening their own
#: connections next to half-open warm ones (a pooled connection serves one
#: thread at a time).
_warmups: list[threading.Event] = []

#: Seconds after its start a warm-up is still waited for. A healthy connect
#: takes well under that; one that has not connected by then is likely stuck,
#: and a request is better off opening its own connection.
WARMUP_WAIT_LIMIT = 1.0
_warmup_deadline = 0.0


def warm_connections(urls: list[str], timeout: float) -> None:
    """Open one pooled connection per URL in daemon threads (a HEAD each).

    The shared session is built on the calling thread first, so the threads
    spend their time in DNS, TCP and TLS rather than in the HTTP-stack
    import (under the GIL that import would only slow the caller down).
    Failures are logged at debug level and never surface: the real fetch
    path reports its own errors.
    """
    global _warmup_deadline
    session = get_session()
    _warmup_deadline = time.monotonic() + WARMUP_WAIT_LIMIT
    for url in urls:
        done = threading.Event()
        _warmups.append(done)

        def _head(url: str = url, done: threading.Event = done) -> None:
            try:
                # Multiplexed: returns once the request is sent on an open
                # connection, which goes back to the pool for the next caller.
                session.head(url, timeout=timeout)
            except Exception as e:  # best effort, never surfaces
                logger.debug("CDN pre-connect skipped: %s", e)
            finally:
                done.set()
            # The connection's OCSP check (if any) has completed by now.
            persist_ocsp_verdicts(session)

        threading.Thread(target=_head, name="tif1-cdn-preconnect", daemon=True).start()


def warm_connections_pending() -> bool:
    """Whether a connection warm-up is still connecting (no wait)."""
    return any(not done.is_set() for done in tuple(_warmups))


def wait_for_warm_connections() -> None:
    """Wait for in-flight warm-ups to connect (up to :data:`WARMUP_WAIT_LIMIT` after they began)."""
    if not _warmups:
        return
    for done in tuple(_warmups):
        if not done.wait(max(0.0, _warmup_deadline - time.monotonic())):
            break
    _warmups.clear()


def _track_connection_created() -> None:
    """Track that a new connection pool was created."""
    with _metrics_lock:
        _connection_metrics["connections_created"] += 1


def _track_request(reused: bool = False) -> None:
    """Track a request and whether it reused a connection.

    Args:
        reused: Whether the request reused an existing connection
    """
    with _metrics_lock:
        _connection_metrics["total_requests"] += 1
        if reused:
            _connection_metrics["connections_reused"] += 1

        # Log statistics periodically
        from .config import get_config

        config = get_config()
        log_interval = config.get("connection_stats_log_interval", 60.0)
        current_time = time.monotonic()
        if current_time - _connection_metrics["last_log_time"] >= log_interval:
            _log_connection_stats()
            _connection_metrics["last_log_time"] = current_time


def _log_connection_stats() -> None:
    """Log connection pool statistics (must be called with _metrics_lock held)."""
    total = _connection_metrics["total_requests"]
    reused = _connection_metrics["connections_reused"]
    created = _connection_metrics["connections_created"]

    if total > 0:
        reuse_rate = (reused / total) * 100
        logger.info(
            f"Connection pool stats: {total} requests, "
            f"{reused} reused ({reuse_rate:.1f}%), "
            f"{created} pools created"
        )
    else:
        logger.debug("Connection pool stats: No requests yet")


def get_connection_stats() -> dict[str, Any]:
    """Get current connection pool statistics.

    Returns:
        Dictionary with connection metrics:
        - total_requests: Total number of requests made
        - connections_reused: Number of requests that reused connections
        - connections_created: Number of connection pools created
        - reuse_rate: Percentage of requests that reused connections (0-100)
    """
    with _metrics_lock:
        total = _connection_metrics["total_requests"]
        reused = _connection_metrics["connections_reused"]
        created = _connection_metrics["connections_created"]
        reuse_rate = (reused / total * 100) if total > 0 else 0.0

        return {
            "total_requests": total,
            "connections_reused": reused,
            "connections_created": created,
            "reuse_rate": reuse_rate,
        }


def reset_connection_stats() -> None:
    """Reset connection statistics (useful for testing)."""
    with _metrics_lock:
        _connection_metrics["total_requests"] = 0
        _connection_metrics["connections_reused"] = 0
        _connection_metrics["connections_created"] = 0
        _connection_metrics["last_log_time"] = 0.0


def close_session() -> None:
    """Close shared HTTP session and cleanup resources."""
    global _shared_session
    if _shared_session is None:
        # Nothing to close. A daemon warm-up may hold the lock while it
        # imports niquests and builds the session (Elis E9): an exiting
        # script must not wait for that.
        return
    persist_ocsp_verdicts()
    with _session_lock:
        if _shared_session is not None:
            try:
                _shared_session.close()
            except Exception as e:
                logger.warning(f"Error closing HTTP session: {e}")
            finally:
                _shared_session = None
            logger.debug("Shared HTTP session closed")


#: The parent's sessions in a forked child: kept, because closing one would
#: write to connections the parent still uses.
_inherited_sessions: list[Any] = []


def _after_fork_in_child() -> None:
    """A forked child opens its own session (the parent's connections are not its own)."""
    global _metrics_lock, _session_lock, _shared_session
    _session_lock = threading.Lock()
    _metrics_lock = threading.Lock()
    if _shared_session is not None:
        _inherited_sessions.append(_shared_session)
        _shared_session = None
    _warmups.clear()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_after_fork_in_child)

# Register cleanup on module unload
atexit.register(close_session)
