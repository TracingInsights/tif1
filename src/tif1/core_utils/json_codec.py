"""The JSON library tif1 uses: the one place that names it.

``meteorjson`` is Trail of Bits' fork of orjson 3.13.0 with the fixes for the
memory faults of that version (CVE-2026-120506, CVE-2026-111186,
CVE-2026-111182, CVE-2026-111189). It has the same functions, options and
output. Pyodide ships orjson and has no build of the fork, so the browser keeps
orjson. ``design/json-library/README.md`` has the comparison and the plan for
the time after the fork's support ends (31 May 2027).

Import it as ``from .json_codec import codec``; never import either library
directly.
"""

from __future__ import annotations

import sys

if sys.platform == "emscripten":
    import orjson as codec
else:
    import meteorjson as codec

__all__ = ["codec"]
