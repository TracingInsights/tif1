"""Check that jsDelivr and the Hugging Face bucket serve a season's new files as committed.

    git clone --depth 1 --filter=blob:none --no-checkout https://github.com/TracingInsights/2025.git
    python tools/data/check_published_season.py --year 2025 --repo-dir 2025 [--per-session 2]

The checkout needs no files (24 MB): git's list holds the hash of every file. For every session the
script picks the bundle and ``--per-session`` telemetry files at random, downloads them and the index
from each CDN (``--cdn`` for one of them), and compares every body with its hash. It prints one line
per CDN and each file that is missing or differs, and exits 1 when there is one.

jsDelivr refuses some files for about a minute (403 "Package size exceeded the configured limit of
50 MB", old and new files alike). Refused files are asked for again after ``--pause`` seconds, up to
three times; the line tells how many needed it.

Only the standard library is needed. Pitfalls: run it after the Hugging Face sync has finished.
jsDelivr can answer a request for ``@main`` from an older commit for up to 12 hours; a file that is
asked for before it is there can stay a 404 at that edge, so do not run it before the commit is on
``main``. ``--per-session 0`` checks the bundles only.
"""

from __future__ import annotations

import argparse
import collections
import hashlib
import random
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import quote

CDNS = {
    "jsdelivr": "https://cdn.jsdelivr.net/gh/TracingInsights/{year}@main/{path}",
    "huggingface": "https://huggingface.co/buckets/tracinginsights/{year}/resolve/{path}",
}
INDEX, BUNDLE = "formats.v1.json", "session.v1.bin"
REFUSED = "HTTP Error 403"


def get(url: str) -> bytes:
    request = urllib.request.Request(url, headers={"User-Agent": "tif1-data-check"})
    for attempt in range(3):
        try:
            with urllib.request.urlopen(request, timeout=30) as answer:
                return answer.read()
        except urllib.error.HTTPError as error:
            if error.code < 500 or attempt == 2:
                raise
        except OSError:
            if attempt == 2:
                raise
        time.sleep(1 + attempt)
    raise AssertionError("unreachable")


def committed(repo_dir: Path) -> dict[str, str]:
    """Path -> git blob hash of the season's new files in the checkout's ``HEAD``."""
    command = ["git", "-C", str(repo_dir), "ls-tree", "-r", "-z", "HEAD"]
    listed = subprocess.run(command, check=True, capture_output=True).stdout.decode("utf-8")
    found = {}
    for entry in filter(None, listed.split("\0")):
        meta, path = entry.split("\t", 1)
        name = path.rsplit("/", 1)[-1]
        if path == INDEX or name == BUNDLE or re.fullmatch(r"tel\.v3\.\d+\.bin", name):
            found[path] = meta.split()[2]
    return found


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("--year", type=int, required=True)
    parser.add_argument("--repo-dir", type=Path, required=True)
    parser.add_argument("--per-session", type=int, default=2)
    parser.add_argument("--cdn", choices=sorted(CDNS), action="append")
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument("--pause", type=float, default=45.0)
    args = parser.parse_args()
    files = committed(args.repo_dir)
    telemetry = collections.defaultdict(list)
    for path in files:
        if path.endswith(".bin") and not path.endswith(BUNDLE):
            telemetry["/".join(path.split("/")[:2])].append(path)
    bundles = [path for path in files if path.endswith(BUNDLE)]
    count = sum(map(len, telemetry.values()))
    print(f"committed: {len(files)} files, {len(bundles)} bundles, {count} telemetry files")
    if INDEX not in files or not bundles:
        print("the season is not published")
        return 1
    rng = random.Random(args.seed)
    chosen = [INDEX, *bundles]
    for paths in telemetry.values():
        chosen += rng.sample(sorted(paths), min(args.per_session, len(paths)))

    def check(job: tuple[str, str]) -> tuple[str, int]:
        cdn, path = job
        try:
            body = get(CDNS[cdn].format(year=args.year, path=quote(path)))
        except OSError as error:
            return f"{path}: {error}", 0
        digest = hashlib.sha1(b"blob %d\0" % len(body) + body, usedforsecurity=False).hexdigest()
        return ("" if digest == files[path] else f"{path}: differs ({len(body)} B)"), len(body)

    failed = 0
    for cdn in args.cdn or CDNS:
        start = time.perf_counter()
        with ThreadPoolExecutor(8) as pool:
            results: dict[str, tuple[str, int]] = {}
            asked, first = chosen, None
            for attempt in range(4):
                if attempt:
                    time.sleep(args.pause)
                answers = pool.map(check, [(cdn, path) for path in asked])
                results.update(zip(asked, answers, strict=True))
                asked = [path for path in asked if REFUSED in results[path][0]]
                first = len(asked) if first is None else first
                if not asked:
                    break
        problems = [text for text, _size in results.values() if text]
        failed += len(problems)
        size = sum(size for _text, size in results.values()) / 1e6
        print(
            f"{cdn}: {len(chosen) - len(problems)} of {len(chosen)} files as committed, "
            f"{size:.1f} MB, {time.perf_counter() - start:.0f} s, "
            f"{first} refused at first"
        )
        for text in problems[:20]:
            print("  " + text)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
