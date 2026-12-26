"""tif1's own reader on a lap JSON with deeply nested objects, each depth in a process of its own.

    PYTHONPATH=<folder of the extension>:src python tools/perf/blood/native_through_tif1.py

`native_bugs.py` calls the extension alone; here `decode_telemetry_payload` answers, with its fallback to
the JSON library when the extension refuses.
"""

import subprocess
import sys

CHILD = """
import sys
from tif1.core_utils import json_utils
depth = int(sys.argv[1])
data = b'{"tel":' + b'{"a":' * depth + b'1' + b'}' * depth + b'}'
try:
    value = json_utils.decode_telemetry_payload(data)
    count = 0
    while isinstance(value, dict):
        value = next(iter(value.values()))
        count += 1
    print("decoded, objects:", count, "value:", value)
except ValueError as exc:
    print("refused:", type(exc).__name__, str(exc)[:80])
"""
for depth in (10, 100, 1_000, 100_000, 1_000_000):
    done = subprocess.run(
        [sys.executable, "-c", CHILD, str(depth)], capture_output=True, text=True, check=False
    )
    print("depth", depth, "exit", done.returncode, done.stdout.strip() or done.stderr[-200:])
