"""One polars frame, written by a thread and read by the main thread: does it hang?

python polars_lock.py same|clone   (clone: the thread writes frame.clone())
"""

import faulthandler
import sys
import threading

import polars as pl

faulthandler.dump_traceback_later(15, exit=True)
frame = pl.DataFrame({"a": range(200_000), "b": [str(i % 7) for i in range(200_000)]})
print("pl.concat of one frame returns that frame:", pl.concat([frame], rechunk=True) is frame)
target = frame if sys.argv[1] == "same" else frame.clone()


def write() -> None:
    for _ in range(300):
        target.write_ipc_stream(None, compression="lz4")


thread = threading.Thread(target=write, daemon=True)
thread.start()
reads = 0
while thread.is_alive():
    reads += frame.height > 0
print(sys.argv[1], "finished,", reads, "reads")
