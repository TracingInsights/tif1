"""Paros P5: encode the 2025 Bahrain race and qualifying with other laps-per-file choices.

    $PY tools/perf/paros_p5_encode.py --cache $R/cache/warm --out $C/out/p5 [--procs 2]

For each session it reads every lap payload of the primed cache and writes into `--out`:

- `files_<session>.pkl`: `{variant: {"<driver>/<first lap>": file bytes}}` for the variants `5`, `10`, `20`
  (laps per file) and `driver` (all laps of a driver in one file), all with the tree's encoder;
- `session_<session>.pkl`: `{"session": bytes}`, every lap of the session in one zstd frame (the lap key is
  `1000 * driver index + lap`), the upper bound of what one file per session can save;
- `json_<session>.pkl`: the gzipped lap JSON of `--json-drivers` (the baseline of the timing script) and the
  gzipped size of every lap.

It prints one size table per session. A file that exists is not written again, so a run that was stopped
goes on. Pitfalls: the encoder is slow (about a minute per session and variant set on two processes), the
session frame needs about 1 GB of memory, and the cache must hold every lap of the two sessions.
"""

import argparse
import gzip
import pickle
import sqlite3
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from urllib.parse import unquote

YEAR, GP = 2025, "Bahrain Grand Prix"
SESSIONS = ("Race", "Qualifying")
CHUNKS = {"5": 5, "10": 10, "20": 20, "driver": 10**6}


def _driver_laps(cache: str, session: str, driver: str) -> dict[int, bytes]:
    """Lap number -> the lap's JSON document as the CDN serves it."""
    from tif1.cache import _decode_sqlite_value

    conn = sqlite3.connect(f"file:{Path(cache) / 'cache.sqlite'}?mode=ro", uri=True)
    laps: dict[int, bytes] = {}
    for gp, lap, data in conn.execute(
        "SELECT gp, lap, data FROM telemetry_cache WHERE year = ? AND session = ? AND driver = ?",
        (YEAR, session, driver),
    ):
        if unquote(gp) != GP:
            continue
        raw = _decode_sqlite_value(data)
        raw = raw if isinstance(raw, bytes) else raw.encode()
        laps[int(lap)] = b'{"tel":' + raw + b"}"
    conn.close()
    return laps


def _drivers(cache: str, session: str) -> list[str]:
    conn = sqlite3.connect(f"file:{Path(cache) / 'cache.sqlite'}?mode=ro", uri=True)
    rows = conn.execute(
        "SELECT DISTINCT gp, driver FROM telemetry_cache WHERE year = ? AND session = ?",
        (YEAR, session),
    ).fetchall()
    conn.close()
    return sorted(driver for gp, driver in rows if unquote(gp) == GP)


def _decoded(payloads: dict[int, bytes]) -> dict[int, dict]:
    from tif1.core_utils.json_utils import decode_telemetry_payload

    return {lap: decode_telemetry_payload(body)["tel"] for lap, body in payloads.items()}


def encode_driver(job: tuple[str, str, str, bool]) -> dict:
    """Worker: every chunk variant of one driver, and the gzipped JSON sizes."""
    from tif1.core_utils.columnar_telemetry import encode_driver_file

    cache, session, driver, keep_json = job
    payloads = _driver_laps(cache, session, driver)
    laps = _decoded(payloads)
    files: dict[str, dict[str, bytes]] = {}
    for variant, size in CHUNKS.items():
        groups: dict[int, dict[int, dict]] = {}
        for lap, tel in laps.items():
            groups.setdefault((lap - 1) // size * size + 1, {})[lap] = tel
        files[variant] = {
            f"{driver}/{first}": encode_driver_file(group, level=19)
            for first, group in sorted(groups.items())
        }
    zipped = {lap: gzip.compress(body, 6) for lap, body in payloads.items()}
    return {
        "driver": driver,
        "files": files,
        "laps": sorted(laps),
        "json_gz_bytes": sum(map(len, zipped.values())),
        "json_gz": {f"{driver}/{lap}": body for lap, body in zipped.items()} if keep_json else {},
    }


def encode_session_frame(cache: str, session: str, drivers: list[str]) -> bytes:
    """Every lap of the session in one file (lap key `1000 * driver index + lap`)."""
    from tif1.core_utils.columnar_telemetry import encode_driver_file

    laps: dict[int, dict] = {}
    for index, driver in enumerate(drivers):
        for lap, tel in _decoded(_driver_laps(cache, session, driver)).items():
            laps[1000 * index + lap] = tel
    return encode_driver_file(laps, level=19)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--cache", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--procs", type=int, default=2)
    parser.add_argument("--json-drivers", default="VER")
    parser.add_argument("--no-session", action="store_true", help="skip the one-frame session file")
    args = parser.parse_args()
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    keep = set(args.json_drivers.split(","))
    for session in SESSIONS:
        drivers = _drivers(args.cache, session)
        target = out / f"files_{session}.pkl"
        if not target.exists():
            t0 = time.perf_counter()
            jobs = [(args.cache, session, driver, driver in keep) for driver in drivers]
            with ProcessPoolExecutor(args.procs) as pool:
                done = list(pool.map(encode_driver, jobs))
            files: dict[str, dict[str, bytes]] = {variant: {} for variant in CHUNKS}
            for one in done:
                for variant, encoded in one["files"].items():
                    files[variant].update(encoded)
            target.write_bytes(pickle.dumps(files))
            (out / f"json_{session}.pkl").write_bytes(
                pickle.dumps(
                    {
                        "json_gz": {k: v for one in done for k, v in one["json_gz"].items()},
                        "json_gz_bytes": sum(one["json_gz_bytes"] for one in done),
                        "laps": {one["driver"]: one["laps"] for one in done},
                    }
                )
            )
            print(f"{session}: encoded in {time.perf_counter() - t0:.0f} s", flush=True)
        frame = out / f"session_{session}.pkl"
        if not args.no_session and not frame.exists():
            t0 = time.perf_counter()
            frame.write_bytes(
                pickle.dumps({"session": encode_session_frame(args.cache, session, drivers)})
            )
            print(f"{session}: one frame in {time.perf_counter() - t0:.0f} s", flush=True)
        files = pickle.loads(target.read_bytes())
        if frame.exists():
            files["session"] = pickle.loads(frame.read_bytes())
        meta = pickle.loads((out / f"json_{session}.pkl").read_bytes())
        laps = sum(map(len, meta["laps"].values()))
        base = sum(map(len, files["10"].values()))
        print(f"\n{session}: {laps} laps, gzipped lap JSON {meta['json_gz_bytes'] / 1e6:.2f} MB")
        print("variant   files  total MB  vs 10   mean KB   max KB   KB per lap")
        for variant, encoded in files.items():
            sizes = [len(body) for body in encoded.values()]
            total = sum(sizes)
            print(
                f"{variant:8s} {len(sizes):6d} {total / 1e6:9.3f} {100 * (total / base - 1):+6.1f}%"
                f" {total / len(sizes) / 1e3:9.1f} {max(sizes) / 1e3:8.1f} {total / laps / 1e3:10.2f}"
            )


if __name__ == "__main__":
    main()
