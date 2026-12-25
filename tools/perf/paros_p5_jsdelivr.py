"""Paros P5: a few real transfers of public TracingInsights files from jsDelivr (HTTP/1.1, stdlib only).

    $PY tools/perf/paros_p5_jsdelivr.py [--out P5_jsdelivr.json]

It measures what the local CDN model assumes: the time to connect (TCP, then TLS), the time to the first
byte on a new and on a kept-alive connection, the time for the body by size, the cache state the edge
reports, whether `Range` requests work, and 8 lap files in a row on one connection against 8 connections
at once (new, and opened before the clock starts).

About 80 requests and 6 MB, at most 8 at a time, only `cdn.jsdelivr.net`. Pitfalls: the numbers are those
of the machine that runs it (a data centre is a few milliseconds from the edge, a home is not), a file
that the edge does not hold is fetched from GitHub first (`x-cache: MISS`), and the transfer sizes of JSON
files are the gzipped ones unless `identity` is asked for.
"""

import argparse
import http.client
import json
import socket
import ssl
import statistics
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import quote

HOST = "cdn.jsdelivr.net"
RACE = "/gh/TracingInsights/2025@main/Bahrain Grand Prix/Race"
OLD = "/gh/TracingInsights/2019@main/Hungarian Grand Prix/Practice 2"
AGENT = "python-http.client"


def connect() -> tuple[http.client.HTTPSConnection, float, float]:
    """A connection with ALPN http/1.1, and the seconds for TCP and for TLS."""
    context = ssl.create_default_context()
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    context.set_alpn_protocols(["http/1.1"])
    t0 = time.perf_counter()
    raw = socket.create_connection((HOST, 443), timeout=20)
    t1 = time.perf_counter()
    tls = context.wrap_socket(raw, server_hostname=HOST)
    t2 = time.perf_counter()
    conn = http.client.HTTPSConnection(HOST, timeout=20)
    conn.sock = tls
    return conn, t1 - t0, t2 - t1


def fetch(
    conn: http.client.HTTPSConnection, path: str, encoding: str = "gzip", byte_range: str = ""
) -> dict:
    headers = {"Accept-Encoding": encoding, "User-Agent": AGENT}
    if byte_range:
        headers["Range"] = byte_range
    t0 = time.perf_counter()
    conn.request("GET", quote(path, safe="/@"), headers=headers)
    answer = conn.getresponse()
    t1 = time.perf_counter()
    body = answer.read()
    t2 = time.perf_counter()
    wanted = (
        "content-encoding",
        "x-cache",
        "cf-cache-status",
        "age",
        "x-served-by",
        "content-range",
        "server",
    )
    return {
        "status": answer.status,
        "bytes": len(body),
        "ttfb_ms": round(1000 * (t1 - t0), 1),
        "body_ms": round(1000 * (t2 - t1), 1),
        "headers": {k: answer.headers[k] for k in wanted if answer.headers[k]},
    }


def single(path: str, encoding: str, repeats: int) -> list[dict]:
    """New connection, the file, the same file again on that connection."""
    out = []
    for _ in range(repeats):
        conn, tcp, tls = connect()
        first = fetch(conn, path, encoding)
        again = fetch(conn, path, encoding)
        conn.close()
        out.append(
            {
                "tcp_ms": round(1000 * tcp, 1),
                "tls_ms": round(1000 * tls, 1),
                "first": first,
                "again": again,
            }
        )
    return out


def show(title: str, rows: list[dict]) -> None:
    first = rows[0]["first"]
    print(
        f"{title}: status {first['status']}, {first['bytes'] / 1e3:.1f} KB, {first['headers']}\n"
        f"  tcp {[r['tcp_ms'] for r in rows]} tls {[r['tls_ms'] for r in rows]} ms; new connection: first byte "
        f"{[r['first']['ttfb_ms'] for r in rows]}, body {[r['first']['body_ms'] for r in rows]}; kept alive: "
        f"first byte {[r['again']['ttfb_ms'] for r in rows]}, body {[r['again']['body_ms'] for r in rows]}",
        flush=True,
    )


def waves(paths: list[str], repeats: int) -> dict:
    """The same files: in a row on one connection, on new connections at once, on open connections at once."""
    result: dict[str, list[float]] = {"row": [], "new": [], "open": []}

    def on_new(path: str) -> int:
        conn, _, _ = connect()
        size = fetch(conn, path)["bytes"]
        conn.close()
        return size

    for _ in range(repeats):
        conn, _, _ = connect()
        fetch(conn, f"{RACE}/drivers.json")
        t0 = time.perf_counter()
        size = sum(fetch(conn, path)["bytes"] for path in paths)
        result["row"].append(round(1000 * (time.perf_counter() - t0), 1))
        conn.close()
        with ThreadPoolExecutor(len(paths)) as pool:
            t0 = time.perf_counter()
            list(pool.map(on_new, paths))
            result["new"].append(round(1000 * (time.perf_counter() - t0), 1))
            opened = [connect()[0] for _ in paths]
            t0 = time.perf_counter()
            list(pool.map(lambda pair: fetch(*pair)["bytes"], zip(opened, paths, strict=True)))
            result["open"].append(round(1000 * (time.perf_counter() - t0), 1))
        for one in opened:
            one.close()
    result["bytes"] = [size]
    return result


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--out")
    parser.add_argument("--repeats", type=int, default=2)
    args = parser.parse_args()
    out: dict = {"host": HOST, "when": time.strftime("%Y-%m-%d %H:%M:%S %z")}
    probes = {
        "lap gzip": (f"{RACE}/VER/30_tel.json", "gzip"),
        "lap identity": (f"{RACE}/VER/30_tel.json", "identity"),
        "session_laptimes gzip": (f"{RACE}/session_laptimes.json", "gzip"),
        "session_laptimes identity": (f"{RACE}/session_laptimes.json", "identity"),
        "old lap gzip (cold edge?)": (f"{OLD}/HAM/5_tel.json", "gzip"),
        "old lap 2 gzip (cold edge?)": (f"{OLD}/VET/7_tel.json", "gzip"),
    }
    for title, (path, encoding) in probes.items():
        rows = single(path, encoding, args.repeats)
        out[title] = rows
        show(title, rows)
    conn, _, _ = connect()
    ranged = [
        fetch(conn, f"{RACE}/VER/30_tel.json", "identity", "bytes=0-49999"),
        fetch(conn, f"{RACE}/VER/30_tel.json", "identity", "bytes=50000-149999"),
        fetch(conn, f"{RACE}/VER/30_tel.json", "gzip", "bytes=0-19999"),
    ]
    conn.close()
    out["range"] = ranged
    for one in ranged:
        print(
            f"range: status {one['status']}, {one['bytes']} bytes, first byte {one['ttfb_ms']} ms, {one['headers']}"
        )
    paths = [f"{RACE}/LEC/{lap}_tel.json" for lap in range(20, 28)]
    out["eight laps"] = waves(paths, args.repeats)
    row, new, opened = (statistics.median(out["eight laps"][k]) for k in ("row", "new", "open"))
    print(
        f"eight lap files ({out['eight laps']['bytes'][0] / 1e3:.0f} KB gzipped): in a row on one connection "
        f"{out['eight laps']['row']} ms (median {row}), on 8 new connections {out['eight laps']['new']} "
        f"(median {new}), on 8 open connections {out['eight laps']['open']} (median {opened})"
    )
    if args.out:
        Path(args.out).write_text(json.dumps(out, indent=1) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
