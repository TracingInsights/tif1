"""Two faults of the shipped tif1-native that the Blood trial found, each in a process of its own.

    python tools/perf/blood/native_bugs.py

* a lap JSON with objects nested 100,000 deep ends the process (no depth limit in `parse_object`);
* an LZ4 frame without a content size can leave changed bytes behind the content, inside `dst`.
"""

import subprocess
import sys

NESTED = """
import sys, tif1_native
depth = int(sys.argv[1])
data = b'{"tel":' + b'{"a":' * depth + b'1' + b'}' * depth + b'}'
try:
    tif1_native.decode_telemetry(data)
    print("decoded")
except Exception as exc:
    print("refused:", type(exc).__name__)
"""
LZ4 = """
import tif1_native
frame = bytes.fromhex("04224d184040c019000000fe00a8eee28c22753c3373b5f1dd8cbbb4070053c4596a7f8001000000"
                      "0000000000")
dst = bytearray(b"\\xee" * 4096)
size = tif1_native.lz4_frame_decompress_into(frame, dst)
print("length", size, "bytes changed after it:", sum(b != 0xEE for b in dst[size:]))
"""
for depth in (100, 10_000, 100_000):
    done = subprocess.run(
        [sys.executable, "-c", NESTED, str(depth)], capture_output=True, text=True, check=False
    )
    print("depth", depth, "exit", done.returncode, done.stdout.strip() or done.stderr[-200:])
done = subprocess.run([sys.executable, "-c", LZ4], capture_output=True, text=True, check=False)
print("lz4 exit", done.returncode, done.stdout.strip() or done.stderr[-300:])
