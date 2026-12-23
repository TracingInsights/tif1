# Performance tools

Run them from the repo root. Reports and numbers of a round are in `.agents/perf-<round>/`.

## Shared

- `heavy.py -- <command>`: runs one heavy job at a time on the machine and pauses it before the
  CPU reaches 90 C. Repeat a timing that reports `PAUSED n` with n > 0. Linux with a `coretemp`
  sensor only.
- `perf_gate.py`, `perf_gate_fixture.py`: the CI speed check (see `AGENTS.md`).
- `delphi_parity.py`: digests of the session surfaces of one tree; `--compare` two of them.

## Mycenae round (2026-12-23)

- `mycenae_prime.py`: fills a benchmark cache (needs the network, about 70 s).
- `mycenae_survey.py`: first and second call of each step of a user flow.
- `mycenae_ab.py`: interleaved control/candidate runs of those flows.
- `mycenae_startup_cpu.py`: CPU and wall time of a pandas start, with an A/A arm.
- `mycenae_combined.sh`: all checks of a combined tree (tests, parity, figures, benchmarks).
- `mycenae_all_tel_rows_ab.py`: the polars read of all telemetry on rows of each writer.
- `mycenae_m<k>_*.py`, `m11/`: probe, parity and A/B of one change. The docstring of each file
  has its usage; the report is `.agents/perf-mycenae/M<k>.md`.

## Pitfalls

- Compile both trees and the environment first (`python -m compileall -q`). With
  `PYTHONDONTWRITEBYTECODE` a file without a `.pyc` is compiled in every timed process:
  `models_polars.py` costs about 38 ms and pyarrow's pandas module 13 ms. This looked like a
  regression twice in the Mycenae round.
- Do not edit a tree while a timing on it is running.
- Give each arm its own copy of the cache when the arms write different rows.
- `/tmp` can be RAM-backed. Never benchmark on the real cache (`~/.cache/tif1`).
