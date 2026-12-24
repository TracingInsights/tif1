# Which JSON library after orjson 3.13.0

## Decision

24 December 2026: tif1 moves from orjson to **meteorjson**. The owner approved it the same day.

- Reason: orjson has no fixed version. The fork has the same interface and output, so it is the smallest change.
- Browser (Pyodide): keeps orjson, because Pyodide has no build of the fork.
- `src/tif1/core_utils/json_codec.py` is the only module that names the library.
- Before 31 May 2027, when the support of the fork ends: choose the successor (see "Next library").

Status: ready, not committed.

## Research

24 December 2026. Sources: project pages, advisories and source code. The published speeds come from different machines.

## Why

orjson 3.13.0 is the newest version and has five published faults without a fix. The maintainer did not react to the reports
(first mail 6 August 2026). An older version does not help: the critical fault goes back to 3.10.6.

| Advisory | Severity | Fault |
| --- | --- | --- |
| CVE-2026-120506 | critical | `dumps`: closing brackets of nested lists can pass the end of the buffer |
| CVE-2026-111186 | high | `dumps`: a list of strings followed by numbers can pass the end of the buffer |
| CVE-2026-111182 | high | `loads`: a crafted key can take the place of another key, also in a later document |
| CVE-2026-111189 | medium | `loads` of a released `memoryview` |
| CERT VU#691395 | - | `dumps` of numpy float arrays reserves too little space |

## Can tif1's data trigger them?

By reading the source (`bd00937`) and 60 cached laps: not with ordinary data.

- numpy arrays (`json_utils._DUMPS_OPTIONS`): orjson reserves 24 bytes for each float64. A number needs up to 25 with its
  comma. The longest average of a channel in the 60 laps is 19.9 (`acc_z`).
- Python lists: 144 bytes for each item. The deepest nesting in the sampled files is 9.
- `json_utils.json_loads` copies a `memoryview` before it parses it.

Checked with `tests/unit/test_json_codec.py` in orjson 3.13.0: the three `dumps` faults and
the key fault occur. The released `memoryview` gave an ordinary error there. None occurs in meteorjson 3.13.0.

A crafted file could trigger them. tif1 parses files from public CDNs and APIs and writes them to its cache. `pyproject.toml`
asked for `orjson>=3.13.0`, so every installation had the faulty version.

## Libraries

| Library | Same calls as orjson | numpy in `dumps` | Published speed | Maintenance | For tif1 |
| --- | --- | --- | --- | --- | --- |
| meteorjson 3.13.0 (9 Dec 2026) | yes, a fork | yes | none found | Trail of Bits, fixes until 31 May 2027 | **in use** |
| msgspec 0.23.0 (28 Nov 2026) | no | through a hook | 1.2-2x the time of orjson `dumps`, 1.2x `loads` | active, no advisory found | long-term candidate |
| ssrjson 0.0.27 (12 Dec 2026) | nearly (`dumps_to_bytes`) | yes, opt-in | author: float64 arrays 1.4x faster | one person, beta | watch |
| nbjson 2026.12.20 | yes, a rewrite in C++ | yes | own runs only | two weeks old, Python 3.12 and later | too new, no 3.11 |
| armorjson 0.0.1 (17 Dec 2026) | yes, a rewrite in safe Rust | yes | about 73% of orjson | two weeks old, not an official Google product | watch |
| oxjson 0.4.3 (2 Nov 2026) | yes | not checked | author: 5-39% faster | one person, "experimental for untrusted production inputs", no Python 3.15 wheel | no |
| braced 0.0.1 (22 Dec 2026) | yes | not checked | author: 1.1-1.7x faster | "not yet recommended for production" | no |
| orjson-compat 1.0.1 (21 Dec 2026) | yes, pure Python | yes | uses the standard `json` | three days old | only as a slow fallback |
| jiter 0.21.0 (17 Dec 2026) | no | through `fallback` | no orjson numbers found | Pydantic team | possible; writes NaN by default |
| standard `json` | no | through `default` | 6-9x the time of orjson `dumps`, 3.4x `loads` | Python itself | safest, slow |
| ujson 6.1.0 | no | no | about 4x slower (old test) | maintenance only, one open advisory | no |
| python-rapidjson 1.26 | no | not checked | not found | active | no reason to choose it |
| pysimdjson 8.0.0 | no | cannot write JSON | - | active | no |
| yyjson 4.0.6 | no | not mentioned | - | last release February 2025, no wheels after 3.13 | no |
| anthropics/orjson, other forks | yes | yes | - | 17 commits behind orjson, or no release | no |

The numbers for msgspec and the standard `json` are from one test with Python 3.13 and orjson 3.13.0:
https://github.com/dwavesystems/dwave-inspector/issues/199

## What was checked

- Answers: 13 session files and 105 laps (2025 Bahrain, perf fixture). `loads` gives equal objects and `dumps` equal bytes,
  for lists and for numpy arrays: `tools/perf/json_codec_ab.py orjson meteorjson --check`.
- Speed: the same (`tools/perf/json_codec_ab.py orjson meteorjson --rounds 60`, instabox, 4 cores, Python 3.13.5).

  | Case | orjson | meteorjson | Median ratio |
  | --- | --- | --- | --- |
  | `loads`, 13 session files | 0.86 ms | 0.85 ms | 0.99 |
  | `loads`, 105 laps of telemetry | 44.8 ms | 43.6 ms | 0.99 |
  | `dumps`, 13 session files | 0.54 ms | 0.57 ms | 1.07 |
  | `dumps`, 105 laps as lists | 29.5 ms | 30.0 ms | 1.02 |
  | `dumps`, 105 laps as numpy arrays | 26.5 ms | 26.8 ms | 1.01 |
  | `import` | 0.34 ms | 0.44 ms | 1.18 |

- Tests, on instabox with Python 3.13 and no orjson installed: unit 5,902 passed and 26 skipped, property and integration
  133 passed, speed gate 6 passed, lint and types clean. Python 3.15 and Pyodide run only in CI.
- meteorjson 3.13.0 has three later fixes that are not released yet (dataclasses, `tzinfo` errors, `datetime64` arrays). I
  saw no place where tif1 gives such values to `dumps`.

## What stays open

- `uv.lock` still lists orjson for the browser, so the alerts of that file stay open. Pyodide does not install from the lock.
- niquests uses orjson for `response.json()` when it is installed. tif1 parses the raw bytes itself and does not depend on it.
- Do not use the extra `meteorjson[orjson]` in tif1: it redirects `import orjson` for the user's whole process.

## Next library

Before 31 May 2027: run `TIF1_TEST_JSON_CODEC=<module> pytest tests/unit/test_json_codec.py` and `json_codec_ab.py` with
armorjson and ssrjson, and measure msgspec with a hook for numpy arrays. Then change `json_codec.py` and `pyproject.toml`.

## Sources

- https://blog.trailofbits.com/2026/12/10/unpatched-critical-vulnerabilities-in-orjson/
- https://kb.cert.org/vuls/id/691395
- https://github.com/trailofbits/meteorjson
- https://github.com/advisories/GHSA-x24x-6cph-g679
- https://msgspec.dev/benchmarks.html
- https://pypi.org/project/ssrjson/
- https://github.com/social-home-io/nbjson
- https://github.com/google/armorjson
- https://github.com/DarkAngelBeats/oxjson
- https://github.com/AAraKKe/braced
- https://github.com/ysskrishna/orjson-compat
- https://github.com/pydantic/jiter
- https://pypi.org/project/ujson/
