"""What the real lap payloads hold: size and kinds of number tokens.

    $R/venv5/bin/python tools/perf/blood/json/mix.py $R/cache/warm

Counts every payload's bytes, and the tokens of every tenth payload.
"""

import collections
import re
import sys

from laps import race_payloads

laps = race_payloads(sys.argv[1])
total = sum(len(body) for _, body in laps)
print(f"{len(laps)} laps, {total / 1e6:.1f} MB, first bytes {laps[0][1][:160]!r}")
kinds: collections.Counter[str] = collections.Counter()
for _, body in laps[::10]:
    for text in re.findall(rb'"[^"]*"', body):
        kinds["string " + ("None" if text == b'"None"' else "other")] += 1
    kinds["null"] += body.count(b"null")
    for token in re.findall(rb"(?<=[\[,: ])-?[0-9][0-9.eE+-]*", body):
        if re.search(rb"[.eE]", token) is None:
            kinds["int"] += 1
            continue
        digits = len(
            re.sub(rb"[eE].*", b"", token).replace(b".", b"").replace(b"-", b"").lstrip(b"0")
        )
        size = (
            "<=8" if digits <= 8 else "9-15" if digits <= 15 else "16-17" if digits <= 17 else ">17"
        )
        kinds[f"float {size} digits" + (" exp" if b"e" in token.lower() else "")] += 1
        kinds["float bytes"] += len(token)
for name, count in kinds.most_common():
    print(f"{name:24}{count:12,}")
