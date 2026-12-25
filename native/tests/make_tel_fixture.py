"""Write ``tel_v3.body.xz`` and ``tel_v3.json``, the columnar telemetry check of ``smoke.py``.

    PYTHONPATH=src python native/tests/make_tel_fixture.py

The body is a ``tel.v3`` file without its zstd frame (the smoke test has only numpy): laps 2, 3 and
4 of one driver of the 2025 Bahrain race, encoded with their neighbours, so every prediction and the
pad rows are used. The checksums come from the lap JSON of ``tests/fixtures/perf/payloads.bin.xz``,
not from a decoder. Run it again when the format version changes, and commit both files.
"""

from __future__ import annotations

import json
import lzma
import struct
from pathlib import Path

from smoke import FIXTURE, checksums

from tif1.core_utils import columnar_telemetry as ct
from tif1.core_utils.json_utils import decode_telemetry_payload

PAYLOADS = Path(__file__).resolve().parents[2] / "tests" / "fixtures" / "perf" / "payloads.bin.xz"
SESSION, DRIVER, LAPS = "Race", "VER", (2, 3, 4)


def main() -> None:
    data = lzma.decompress(PAYLOADS.read_bytes())
    (size,) = struct.unpack_from("<Q", data)
    start = 8 + size
    laps = {}
    for _year, _gp, session, driver, lap, offset, length in json.loads(data[8:start])["telemetry"]:
        if session == SESSION and driver == DRIVER and LAPS[0] - 1 <= lap <= LAPS[-1] + 1:
            payload = decode_telemetry_payload(data[start + offset : start + offset + length])
            laps[lap] = payload.get("tel", payload)
    chosen = {lap: laps[lap] for lap in LAPS}
    body = bytes(ct._decompress(ct.encode_driver_file(chosen, neighbours=laps)))
    FIXTURE.with_suffix(".body.xz").write_bytes(lzma.compress(body, preset=9))
    text = json.dumps(checksums(chosen), indent=1) + "\n"
    FIXTURE.with_suffix(".json").write_text(text, encoding="utf-8")
    (header_len,) = struct.unpack_from("<I", body)
    header = json.loads(body[4 : 4 + header_len])
    print({key: header[key] for key in ("version", "neighbours")}, "pads" in header)
    for column in header["columns"]:
        print(json.dumps(column)[:150])


if __name__ == "__main__":
    main()
