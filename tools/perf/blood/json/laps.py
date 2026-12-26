"""The lap JSON payloads of the 2025 Bahrain race from a primed tif1 cache, in memory."""

import os
import sqlite3
from pathlib import Path
from urllib.parse import unquote


def race_payloads(cache: str, session: str = "Race") -> list[tuple[str, bytes]]:
    """`(driver/lap, JSON document)`, as `decode_telemetry_payload` gets it: `{"tel": {...}}`."""
    from tif1.cache import _decode_sqlite_value

    conn = sqlite3.connect(f"file:{Path(cache) / 'cache.sqlite'}?mode=ro", uri=True)
    rows = conn.execute(
        "SELECT gp, driver, lap, data FROM telemetry_cache WHERE year = 2025 AND session = ?"
        " ORDER BY driver, lap",
        (session,),
    )
    out = []
    for gp, driver, lap, data in rows:
        if unquote(gp) != "Bahrain Grand Prix":
            continue
        raw = _decode_sqlite_value(data)
        raw = raw if isinstance(raw, bytes) else raw.encode()
        out.append((f"{driver}/{lap}", b'{"tel":' + raw + b"}"))
    conn.close()
    limit = int(os.environ.get("LAPS", "0"))
    return out[:limit] if limit else out
