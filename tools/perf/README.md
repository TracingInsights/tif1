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

## Paros round (2026-12-25), P10: survey of calls nobody timed

- `paros_p10_api_scan.py`: lists the public functions and methods that the round notes and the perf tools never
  mention but the docs do. It reads the sources with `ast` and does not import tif1.
- `paros_p10_survey.py`: fresh-process flows for those calls (Jupyter helpers, assets, plotting lookups, event
  methods, the fastf1 `Cache` class, circuit markers, async twins, Ergast paging, ten sessions in one process,
  threads on different sessions, the CLI), cold flows on the real CDN (practice, sprint weekend, testing, a wet
  race; each is read again from the cache it wrote and the answers are compared), and `--examples DIR` for the
  scripts in `examples/`. `P10_TRACE=1` adds tif1's debug log with times. The docstring has the usage and the
  pitfalls; the report is `.agents/perf-paros/P10.md`, the raw output `.agents/perf-paros/P10_runs/`.
- `paros_p10_loop_memory.py`: loads the same sessions with telemetry again and again and prints RSS beside the
  live `Session` objects and polars/pandas frames after each one: a reference leak or memory the allocator keeps.
- `paros_p10_session_files.py`: HEAD requests on jsDelivr for `session_laptimes.json` of every testing day and
  of round 1, to see which sessions make a cold `load()` fall back to per-driver files.

## Paros round (2026-12-25): the first download

Each docstring has the usage and the pitfalls. Reports: `.agents/perf-paros/` (local only).

- `box_run.py`: copies the tree to the test machine and runs one command there under a lock.
- `paros_split.py`: where the time of a cold race goes when it is read from the `tel.v3` files.
- `paros_p4_cold_local.py`: cold A/B of two trees against a local, throttled CDN over TLS. `--verify` compares the
  values. `paros_p11_cold.py`: the same when each tree reads files of its own. `paros_laps_per_file.sh`: 10 against
  20 laps per file. `paros_final_cold.sh`: the whole round against `main`, both libraries, two links.
  `paros_p4_link_probe.py`, `paros_p5_jsdelivr.py`: transfers from the real CDN.
- `paros_real_cdn.py`: cold runs on the real CDNs once a season is published: the JSON files, the new files,
  and the new files from Hugging Face alone, with a comparison of the values.
- `blood/`: the native code of `tif1-native` ported to the Blood language and compared with Rust (26 December 2026).
  Rust stays. Result: `design/blood-lang/README.md`; each folder has its own README. Sandbox only.
- `native_ab.py`: two builds of `tif1-native` in one process: equal answers on real and broken input, and their times.
  Run it before a release of `native/`.
- `pypi_check.py`: after a release, three real sessions with the tif1 and `tif1-native` installed from PyPI: the same
  counts on pandas and polars.
- `second_backend_ab.py`: two installed releases take turns: polars right after pandas in one process, after a
  pause, and in a new process. It uses the real CDNs, so judge by several rounds: a single run was once 3 s off.
- `paros_p1_cold_parity.py`, `paros_p2_parity.py`: a cold run and the next process, two trees.
  `paros_p1_frames.py`, `paros_p2_probe.py`: the frame builds alone. `paros_dtype_cold_warm.py`: dtypes of a first
  read against the cache. `paros_frame_columns.py`: which columns of two dumped frames differ.
- `paros_p3_cold.py`, `paros_p3_body_cache.py`: what a cold wave writes to the cache and what the next process pays.
- `paros_p5_bytes.py`, `paros_p5_encode.py`, `paros_p5_chunks.py`, `paros_p5_v3proto.py`, `paros_p11_bytes.py`:
  which buffers hold the bytes of a file, and what each encoder part saves.
- `paros_p6_survey.py`: the formats on a sample of every season. `paros_p6_anchor_ab.py`,
  `paros_p6_distance_probe.py`: the car-row filter and the distance prediction.
- `paros_p7_cdn_probe.py`, `paros_p7_cold_local.py`: how the CDN answers for a missing file, and cold runs with and
  without the season index.
- `paros_p8_encode_bench.py`, `paros_p8_zstd_levels.py`: encode time, and the zstd settings.
- `paros_p9_cold_scripts.py` (children in `paros_p9_child.py`): short cold scripts with the new files.
- `paros_p12_spline.py`, `paros_p12_search.py`, `paros_p12_encode.py`: why the position spline missed (start of the
  lap, samples outside the lap) and the encoder fix. Written for `tel.v2`. `paros_p13_decode.py`: decode time of
  files written with and without an encoder part.

## Pitfalls

- Compile both trees and the environment first (`python -m compileall -q`). With
  `PYTHONDONTWRITEBYTECODE` a file without a `.pyc` is compiled in every timed process:
  `models_polars.py` costs about 38 ms and pyarrow's pandas module 13 ms. This looked like a
  regression twice in the Mycenae round.
- Do not edit a tree while a timing on it is running.
- Give each arm its own copy of the cache when the arms write different rows.
- `/tmp` can be RAM-backed. Never benchmark on the real cache (`~/.cache/tif1`).
