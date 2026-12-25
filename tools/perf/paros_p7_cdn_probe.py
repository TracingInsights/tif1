"""Paros P7: how jsDelivr answers for a file that does not exist (status, headers, time).

It asks the live CDN, over ``http.client`` as tif1's first wave does, for

- a file that exists (``2025@main/Bahrain Grand Prix/Race/drivers.json``),
- a file that does not exist in an existing folder, under a random name (a cold 404),
- the same missing name again (is the 404 cached at the edge, and for how long),
- a missing file at the root of the year's repository,
- a missing file and the existing file side by side on new connections (the first wave's shape).

For each answer it prints the status, the body size, the milliseconds to the full body (and the
connection set-up apart) and the caching headers (``cache-control``, ``age``, ``x-cache``,
``x-served-by``, ``cf-cache-status``).

Run it on the sandbox (the laptop runs nothing)::

    python3 tools/perf/box_run.py --id P7 --check -- \
        '$PY tools/perf/paros_p7_cdn_probe.py --out $C/out/cdn_probe.json'

``--recheck $C/out/cdn_probe.json`` asks once more for the missing names of that run (how long the
edge keeps a 404: read ``age`` and ``x-cache``).

Pitfalls: about 20 requests to the public CDN, at most 4 at a time; do not loop it. The missing
names are random on purpose: a request for the real name of a file that is published later would
leave a cached 404 at that edge. The times are those of the sandbox's network, not of a home link.
"""

from __future__ import annotations

import argparse
import http.client
import json
import ssl
import threading
import time
import uuid
from pathlib import Path
from urllib.parse import quote

HOST = "cdn.jsdelivr.net"
ROOT = "/gh/TracingInsights/2025@main/"
SESSION = ROOT + quote("Bahrain Grand Prix/Race/")
HEADERS = {"User-Agent": "tif1-probe", "Accept": "*/*", "Accept-Encoding": "gzip, deflate"}
KEEP = ("cache-control", "age", "x-cache", "x-served-by", "cf-cache-status", "content-encoding")


def _context() -> ssl.SSLContext:
    try:
        import wassima

        context = ssl.create_default_context(cadata=wassima.generate_ca_bundle())
    except ImportError:
        context = ssl.create_default_context()
    context.set_alpn_protocols(["http/1.1"])
    return context


def _get(connection: http.client.HTTPSConnection, target: str) -> dict:
    t0 = time.perf_counter()
    connection.request("GET", target, headers=HEADERS)
    response = connection.getresponse()
    body = response.read()
    ms = (time.perf_counter() - t0) * 1000
    headers = {k.lower(): v for k, v in response.getheaders()}
    return {
        "target": target,
        "status": response.status,
        "bytes": len(body),
        "ms": round(ms, 1),
        "headers": {k: headers[k] for k in KEEP if k in headers},
    }


def _fresh(context: ssl.SSLContext, target: str) -> dict:
    """One request on a new connection: the set-up and the request apart."""
    t0 = time.perf_counter()
    connection = http.client.HTTPSConnection(HOST, 443, timeout=20, context=context)
    connection.connect()
    connect_ms = (time.perf_counter() - t0) * 1000
    try:
        record = _get(connection, target)
    finally:
        connection.close()
    record["connect_ms"] = round(connect_ms, 1)
    record["total_ms"] = round(connect_ms + record["ms"], 1)
    return record


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", default=None)
    parser.add_argument(
        "--recheck", default=None, help="ask again for the missing names of an earlier --out"
    )
    args = parser.parse_args()
    context = _context()
    if args.recheck:
        earlier = json.loads(Path(args.recheck).read_text(encoding="utf-8"))
        targets = dict.fromkeys(r["target"] for r in earlier["kept_alive"] if r["status"] == 404)
        print(f"earlier run: {earlier['when']}, now: {time.strftime('%Y-%m-%d %H:%M:%S %z')}")
        for target in targets:
            record = _fresh(context, target)
            print(f"{target[-40:]:40s} {record['status']} {record['ms']} ms {record['headers']}")
        return
    token = uuid.uuid4().hex[:12]
    existing = SESSION + "drivers.json"
    missing = SESSION + f"probe-{token}.bin"
    missing_root = ROOT + f"probe-{token}.json"
    out: dict[str, object] = {"host": HOST, "when": time.strftime("%Y-%m-%d %H:%M:%S %z")}

    connection = http.client.HTTPSConnection(HOST, 443, timeout=20, context=context)
    connection.connect()
    kept: list[dict] = []
    for label, target in (
        ("existing 1", existing),
        ("existing 2", existing),
        ("missing cold", missing),
        ("missing again", missing),
        ("missing again", missing),
        ("root missing cold", missing_root),
        ("root missing again", missing_root),
        ("existing 3", existing),
    ):
        record = _get(connection, target)
        record["label"] = label
        kept.append(record)
        print(f"{label:20s} {record['status']} {record['bytes']:7d} B {record['ms']:7.1f} ms"
              f"  {record['headers']}", flush=True)  # fmt: skip
    connection.close()
    out["kept_alive"] = kept

    # The first wave's shape: every request on its own new connection, side by side.
    pairs: list[dict] = []
    for round_ in range(3):
        cold = SESSION + f"probe-{token}-{round_}.bin"
        results: dict[str, dict] = {}

        def run(name: str, target: str, into: dict[str, dict] = results) -> None:
            try:
                into[name] = _fresh(context, target)
            except Exception as error:  # a thread keeps its failure to itself
                into[name] = {"error": f"{type(error).__name__}: {error}"}

        threads = [
            threading.Thread(target=run, args=("existing", existing)),
            threading.Thread(target=run, args=("laptimes", SESSION + "session_laptimes.json")),
            threading.Thread(target=run, args=("missing_cold", cold)),
            threading.Thread(target=run, args=("missing_cached", missing)),
        ]
        t0 = time.perf_counter()
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        results["wall_ms"] = round((time.perf_counter() - t0) * 1000, 1)  # type: ignore[assignment]
        pairs.append(results)
        print(
            f"side by side {round_}: "
            + "  ".join(
                f"{name} {r['error']}"
                if "error" in r
                else f"{name} {r['status']} {r['bytes']} B connect {r['connect_ms']} + {r['ms']} ms"
                for name, r in results.items()
                if isinstance(r, dict)
            ),
            flush=True,
        )
    out["side_by_side"] = pairs

    time.sleep(5)
    late = _fresh(context, missing)
    print(f"missing after 5 s    {late['status']} {late['ms']} ms  {late['headers']}", flush=True)
    out["missing_after_5s"] = late
    if args.out:
        Path(args.out).parent.mkdir(parents=True, exist_ok=True)
        Path(args.out).write_text(json.dumps(out, indent=1) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
