# Mycenae performance round

Started 2026-12-23 18:30 IST. Control: 9cf7edb, the tip of PR #127 (Corinth).

- `BRIEF.md`: rules, paths and commands for the workers.
- `HYPOTHESES.md`: M1-M20. `DO_NOT_RETRY.md`: ideas earlier rounds settled.
- `baseline_survey.txt`, `base_*.json`: control timings. The laptop load was
  12-19, so use them to find costs, not as final numbers.
- `RESULTS.md`: verdicts and the numbers of the combined tree. Read it first.
- `INTEGRATION.md`: how each change was merged, every review finding and decision.
- `M<k>.md`: one report per hypothesis, on its own tree. Where a report and
  `RESULTS.md` differ, `RESULTS.md` is right. `reviews/`: the reviews.
- `final/`: raw numbers of the combined benchmarks.

Tools: `tools/perf/README.md`. The main ones:

- `heavy.py -- <command>`: runs one heavy job at a time on the machine and
  pauses it before the CPU reaches 90 C. Repeat a timing that reports
  `PAUSED n` with n > 0. Linux with a `coretemp` sensor only.
- `mycenae_prime.py`: fills a benchmark cache (needs the network, ~70 s).
- `mycenae_survey.py`: first and second call of each step of a user flow. The
  `charts` flow takes 22 s, all others a few seconds.
- `mycenae_ab.py`: interleaved control/candidate A/B over those flows.

Pitfalls: `/tmp` is RAM-backed here, so caches live in
`~/.cache/tif1-perf/mycenae`. Never benchmark on `~/.cache/tif1`.

## Decisions

| date | decision | reason | status |
|---|---|---|---|
| 2026-12-23 | Base the round on the tip of PR #127 | merging it into the unchanged `main` gives the same code | in use |
| 2026-12-23 | 20 parallel workers, one per hypothesis (owner) | owner's instruction | done 20:46 |
| 2026-12-23 | 20 hypotheses instead of 10 | one per worker | running |
| 2026-12-23 | `heavy.py` starts jobs below 85 C, pauses at 88, resumes below 84 (was 80/87/78) | other sessions held the CPU at 82-83 C, so no job started for 6 minutes; the owner's limit is 90 C | in use since 18:43 |
| 2026-12-23 | Hold PR #127 for three fixes | a review found an exit hang, duplicate Stats downloads and extra retries | done, ea5b332 |
| 2026-12-23 | More workers for reviews (owner) | the queue of timings is serial, so they review finished changes instead of adding timings | done 19:18 |
| 2026-12-23 | M16 left out | it saves page-cache pages and no time, and clashes with M11 | its patch is not in this tree |
| 2026-12-23 | Violins of the lap-time distribution: full width, team color at 35% opacity (owner) | they were 1/20 as wide as intended; the dots must stay fully visible | done |
