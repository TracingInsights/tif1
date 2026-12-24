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

## Nemea round (2026-12-24)

- `json_codec_ab.py`: compares two JSON libraries that have the interface of orjson on the perf fixture:
  equal answers first, then speed. Both must be installed; `--check` skips the timing.
- `box_run.py`: runs a timing or a check on the instabox sandbox instead of the laptop, one timing at a
  time or two checks side by side. The docstring has the usage and the pitfalls.
- `nemea_floor.py`: the hard minimum of each script (start Python, import the library, read and decompress
  the same rows) beside tif1's time. `nemea_survey.py`: the timed flows of the round
  (`mycenae_ab.py --survey tools/perf/nemea_survey.py`).
- `nemea_decompress_probe.py`: one driver row into huge pages, a plain mapping, a reused buffer, a
  `bytearray` and pyarrow's pool, with the kernel's compaction counters.
- `nemea_nm<k>_*.py`, `nemea_nf<k>_*.py`, `nf4/`: probe, parity and A/B of one change. The docstring of each
  file has its usage; the report is `.agents/perf-nemea/NM<k>.md` or `NF<k>.md`. `nemea_native_row.py` needs
  the extension built with `.agents/perf-nemea/NF7_native.patch`.
- `nemea_cb1_seams.py`, `nemea_cb2_seams.py`: how changes work together, two trees in fresh processes. The
  first covers pandas: edits, load orders, threads, forks, copies, damaged caches (`SCENARIO ... --verbose`).
  The second runs polars and cold sessions against a local HTTPS server: lookahead, faults, slow links,
  proxies, pickling, forked workers, exit, imports. Run them after every merge of changes: they found seven of
  the eight faults in `.agents/perf-nemea/RESULTS.md`, which no test of a single change saw.
- `nemea_sequences.py`: seeded random sequences of 3 to 8 public calls, one tree against another, in separate
  processes. It compares every answer, checks the wanted differences and shrinks any other one to a short
  script. Report: `.agents/perf-nemea/CB3.md`.
- `nemea_fl1_split.py`: the warm pandas `car_data` loop split into its parts (self time, system time, page
  faults), its floors, and an interleaved A/B with peak memory. `nemea_fl1_parity.py`: `car_data` after
  `session.laps` was edited (compare with `nemea_nm3_parity.py --compare`). `nemea_fl1_gather.py`: four ways
  to close the gaps of a decoded row. Report: `.agents/perf-nemea/FL1.md`.
- `nemea_fl2_split.py`: the warm polars `car_data` loop split into its parts, with its floors on one and four
  threads. `nemea_fl2_flows.py`: its flows for `mycenae_ab.py --survey` (whole, partial and reversed loops).
  `nemea_fl2_compare.py`: the values of two trees over loops, edits and threads. Report: `.agents/perf-nemea/FL2.md`.
- `nemea_nm1_flags.py`: shows that a row buffer can carry the huge-page flag of a freed numpy array.
  `nemea_resample_noise.py`: how many different last digits one polars resample gives in one process.
- `nemea_chart_floor.py`: one chart from start to PNG against the same picture drawn by hand.
  `nemea_chart_parity.py`: every chart of two trees, artists and pixels.
- `nemea_thread_memory.py`: memory of repeated sessions read by eight threads, for a fixed number of rounds.

## Pitfalls

- Compile both trees and the environment first (`python -m compileall -q`). With
  `PYTHONDONTWRITEBYTECODE` a file without a `.pyc` is compiled in every timed process:
  `models_polars.py` costs about 38 ms and pyarrow's pandas module 13 ms. This looked like a
  regression twice in the Mycenae round.
- Do not edit a tree while a timing on it is running.
- Give each arm its own copy of the cache when the arms write different rows.
- `/tmp` can be RAM-backed. Never benchmark on the real cache (`~/.cache/tif1`).
