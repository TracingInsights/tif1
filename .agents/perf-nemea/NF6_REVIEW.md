# Review of NF6 (24 December 2026, 11:19 IST)

**Ready.** Final tree: only the PNG setting in `finalize_figure` (`src` diff hash 541c74df). No wrong pixel found.

## Must fix

Nothing.

## Optional

1. Changelog text. "Charts saved as PNG are written about 30% faster" can be read as the whole `savefig` or the whole
   chart call. The 30% is Pillow's encoder alone; the chart call gains 5-9% and the wall of the script shows no clear
   gain. Better: "The PNG encoding of a saved chart takes about 30% less time (...)".
2. Verdict. "29 of 30 and 25 of 30 pairs" and "8-10 ms" include `plot_driver_laptimes`, which was measured with the two
   changes that were dropped later. The report says so in the A/B section. The two charts that match the final tree give
   20 of 20 (8-9 ms) and 18 of 20 (14 ms), so the verdict stands without the third.

## Checked and fine

- Final tree on the sandbox against the control, 2025 Bahrain: `plot_speed_traces`, `plot_annotated_speed_trace`
  (qualifying, no corners in the cache) and `plot_driver_laptimes` (race; default drivers, and `ver`, `44`, `Norris`) saved
  as PNG at the default dpi: the decoded pixels and sizes are identical. File sizes: 139,961 -> 144,690, 105,608 ->
  115,990, 98,546 -> 96,478 and 100,517 -> 98,717 bytes, inside the range that the changelog text gives.
- The PNG option reaches Pillow only for a `.png` path on an Agg canvas or on a canvas without its own PNG writer
  (pdf, svg, ps). A canvas with its own writer (cairo) gets no option. Nothing else is passed as `pil_kwargs`, so no user
  value is replaced.
- `zlib.Z_RLE` exists in every supported Python. No new dependency and no process-wide setting.
- The differences, percentages and pair counts in the text agree with the tables of the report. I did not have the raw
  timing files.
- The tests can fail: they check the option, the equal pixels and metadata, and that svg, pdf, jpg and a canvas with its
  own writer get no option. I read them and did not run them.
- Not checked: Windows, macOS, Pyodide, interactive backends.
