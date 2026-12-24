# Pillow alert GHSA-rr9w-vmjp-9cg9 (CVE-2026-137940): can tif1 reach it?

Date: 24 December 2026, 13:35 IST. Tree: `nemea/integ` at 8c4d40f. Method: reading and searching sources only. Nothing was run, installed or changed.

`SP` = `~/.cache/tif1-perf/mycenae/venv-new/lib/python3.13/site-packages` (`nemea/venv` is a link to it).

## Conclusion

**No.** tif1 does not reach the fault, and neither does any package it depends on. It needs a user who imports `PIL.ImageMath` in their own code and divides (or takes the modulo of) a mode "I" image by -1. tif1 has no part in that.

**Action: dismiss the alert as "Vulnerable code is not actually used" (`not_used`).** No pin and no code change:

- There is no version to pin to. 13.0.0 is the newest release on PyPI and is affected. The advisory lists no patched version and covers every release up to 13.0.0.
- The fix is merged in Pillow's main branch (https://github.com/python-pillow/Pillow/pull/10641), not released. When the next Pillow is out, update `uv.lock` in the usual way.

Suggested dismissal comment:

> ImageMath is not used. Pillow comes in through matplotlib only. No module of tif1, of its locked dependencies or of Pillow itself imports PIL.ImageMath. Will update when a fixed Pillow is released.

## The fault

- Pillow 13.0.0 `src/_imagingmath.c:86` (`DIV_I`) and `:89` (`MOD_I`) check only for a zero divisor. Lines 125-126 build `div_I` and `mod_I` from them.
- The only Python way in is `SP/PIL/ImageMath.py:92-96` (`getattr(_imagingmath, ...)`, `binop`), through `lambda_eval` (line 239) or `unsafe_eval` (line 267).
- Opening or saving a TIFF does not trigger it. The TIFF is only a source of the pixel value.

## 1. Does tif1 import PIL or ImageMath?

No, for both. A search of `src/tif1` and `native` for `PIL`, `pillow` and `ImageMath`, with string and lazy imports (`import_module`, `__import__`), finds:

- No import of PIL. The only match on the name is the helper `_pillow_writes_png` (`src/tif1/charts/_common.py:433`, `:443`). It checks whether a chart is saved as PNG and then passes a compression setting to matplotlib.
- The word `PIL` is nowhere in the source, not even in a comment, so no table or caller there can pass it to a lazy import.
- The literal `import_module` targets are pandas, timple, IPython, tif1_native, zstandard, lz4, pyarrow and one tif1 module. The calls with a variable name are `tif1/__init__.py:298`, `plotting.py:49`, `charts/__init__.py:114` and `:118`, `ergast/__init__.py:85`, `core_utils/__init__.py:81` and `core_utils/lazy_import.py:78` and `:80`.
- `native/Cargo.toml` and `native/Cargo.lock` have no image crate.

Outside the package, `PIL.Image` (never ImageMath) is imported by one test and three tools: `tests/unit/test_nemea_nf6.py:12`, `tools/perf/q14_chart_parity.py:53`, `tools/perf/nemea_chart_floor.py:162` and `tools/perf/nemea_chart_parity.py:41`.

## 2. Do the dependencies call ImageMath?

No. In all of `SP`, only two files contain `ImageMath` or `imagingmath`, compiled libraries included: `PIL/ImageMath.py` and its own library `PIL/_imagingmath.cpython-313-x86_64-linux-gnu.so`.

| Package | What it uses from PIL | ImageMath |
| --- | --- | --- |
| matplotlib 3.11.2 (the only locked package that requires pillow) | `Image`, `PngImagePlugin`, `features`, `ImageTk` | no |
| seaborn 0.13.2 | `Image` (`palettes.py:99`, `_core/plot.py:24`) | no |
| timple 0.1.8 | nothing | no |
| pygments, fontTools (optional code, pillow not required) | `Image`, `ImageDraw`, `ImageFont` (`formatters/img.py:21`, `pens/freetypePen.py:396`) | no |
| `tif1/fastf1_compat.py` | nothing. fastf1 itself is not in `uv.lock` | no |

Pillow itself: no other Pillow module imports ImageMath. The modules it loads by name are the image plugins (`PIL/__init__.py:27`, `Image.py:424`, `:490`) and the feature list (`features.py`); ImageMath is in neither.

Saves and colour maps do not reach it:

- PNG: `matplotlib/image.py:1697` `Image.frombuffer`, `:1729` `image.save`.
- PDF: `backends/backend_pdf.py:1672`, `:1688`, `:1629` (`fromarray`, `convert("P")`, `save`).
- SVG: `backends/backend_svg.py:975`, `:986` (`fromarray`, `save`).
- Colour map previews: `matplotlib/colors.py:1043`, `:1679`, `:2150` (`fromarray`, `save`). The colour mapping itself is numpy.

Coverage: every package in `uv.lock` is installed here except `colorama` and `tzdata`. Neither declares pillow in the lock. The lock also holds an older contourpy, numpy and scipy for older Python versions, and filelock 4.3.0 where 4.2.4 is installed. I read only the installed versions; the lock lists no pillow dependency for the others.

## 3. Does tif1 open image files from a user or the network?

No.

- The only image reads are `src/tif1/assets.py:138` and `:146`, `mpimg.imread` on the car and tyre pictures in the package: 98 files, all PNG by content. The charts use them at `src/tif1/charts/performance.py:656`, `:913` and `:963`.
- The path always ends in `.png` (`assets.py:94`, `:110`). For that suffix matplotlib uses the PNG reader only (`matplotlib/image.py:1585-1586`), so a TIFF is refused even under a wrong name.
- `HeadshotUrl` is a text column (`core.py:3100`, `models.py:3645`). tif1 never downloads the picture.
- `plotting.py:364-366` downloads a font from a URL that the user gives. It goes to matplotlib's font manager, not to Pillow.
- seaborn's `dogplot` downloads a PNG (`seaborn/miscplot.py:33-41`). tif1 does not call it.
- A user can save a chart as `.tif`. That writes a file and does not use ImageMath.

## 4. Why is pillow in uv.lock?

It is a transitive dependency, not a direct one. `pyproject.toml` does not name it.

- `uv.lock:1480` is pillow 13.0.0. Its only parent is matplotlib (`uv.lock:971`; its metadata says `pillow>=9`).
- matplotlib is a normal runtime dependency of tif1 (`pyproject.toml:56-57`). seaborn (`:58`) and timple also require matplotlib.
- No extra or group brings it. The `dev` extra and the `dev` group (pip-audit) do not depend on it. So every install of tif1 has Pillow.

## 5. `.agents/perf-elis/E4_venv_requirements.txt`

It is a record: the 57 exact package versions of the private environment for the E4 measurements of 3 November 2026. It is on `origin/main`, with `pillow==13.0.0` on line 27.

No script, workflow or tool reads it. Three lines of two notes name it:

- `.agents/perf-elis/E4.md:5` and `:265`
- `.agents/perf-gortyn/G1_COMMITS.md:13`

**Smallest fix that keeps the record: rename it** to a name without `requirements` and without `.txt`, for example `E4_venv_versions.lst`, and correct those three lines. The content stays the same.

Deleting it also stops the alerts, but the versions are then only in git history and `E4.md` points to a missing file.

GitHub documents `requirements.txt` as the pip manifest name (https://docs.github.com/en/code-security/supply-chain-security/understanding-your-software-supply-chain/dependency-graph-supported-package-ecosystems). It does not document how it matches longer names such as this one, so the new name avoids both parts. The alerts of this file should close after the rename is on `main`. This also stops later alerts for its other 56 old versions.

Until then, the Pillow alert on this file can be dismissed with the same reason.

## Not verified

- The alerts on GitHub were not opened. The list of affected files comes from the task.
- No chart was drawn to watch the imports; the task excludes tests. The proof is that nothing in the installed files names ImageMath except ImageMath itself.
- `pip-audit` is in the `dev` group, but no file in `.github` and not `prek.toml` names it or another scanner (osv, trivy, safety, grype, snyk, dependency-review). A manual `pip-audit` will report it.
