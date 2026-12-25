"""Paros P10: which sessions publish `session_laptimes.json` on jsDelivr.

What it does: builds the jsDelivr URL of `session_laptimes.json` (tif1's own `CDNSource.format_url`)
for every testing day of the seasons given and for the race and qualifying of round 1 of each
season, sends one HEAD request per URL (at most 8 at a time), and prints the status and the time.
A session without the file costs a cold `load()` one 404 on every mirror before tif1 falls back to
the per-driver `laptimes.json` files.

How to run (sandbox; needs the network, sends about 60 HEAD requests):

    PYTHONPATH=src python tools/perf/paros_p10_session_files.py --years 2019-2026

Pitfalls: jsDelivr caches 404 answers for a while, so a file published minutes ago can still
answer 404. Only jsDelivr is asked (the round's rule); a 404 there is not proof that the other
mirrors lack the file.
"""

import argparse
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor


def head(url: str) -> tuple[int, float]:
    t = time.perf_counter()
    req = urllib.request.Request(url, method="HEAD", headers={"User-Agent": "tif1-survey"})
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            code = resp.status
    except urllib.error.HTTPError as exc:
        code = exc.code
    except OSError:
        code = -1
    return code, round((time.perf_counter() - t) * 1000)


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--years", default="2019-2026")
    p.add_argument("--path", default="session_laptimes.json")
    a = p.parse_args()
    first, last = (int(x) for x in a.years.split("-"))

    from tif1 import events
    from tif1.cdn import get_cdn_manager

    source = get_cdn_manager().get_sources()[0]
    rows = []
    for year in range(first, last + 1):
        for number in (1, 2, 3):
            try:
                name = events._testing_event_name(year, number, None)
            except ValueError:
                break
            rows.extend((year, name, session) for session in events.get_sessions(year, name))
        try:
            name = events._resolve_event_round(year, 1)
            rows += [(year, name, "Qualifying"), (year, name, "Race")]
        except Exception as exc:  # a season without a schedule
            print(year, "no round 1:", exc)
    from tif1.core_utils.helpers import _encode_url_component

    urls = [
        source.format_url(y, _encode_url_component(g), _encode_url_component(s), a.path)
        for y, g, s in rows
    ]
    with ThreadPoolExecutor(8) as pool:
        for (y, g, s), (code, ms) in zip(rows, pool.map(head, urls)):
            print(f"{code:4} {ms:5}ms {y} {g} / {s}")


if __name__ == "__main__":
    main()
