"""Run one heavy command (benchmark, test shard, build) at a time on this laptop.

    python tools/perf/heavy.py [--timeout S] [--exclusive-name NAME] -- <command ...>

All callers share one lock file, so A/B measurements never overlap with another
worker's tests. Before it starts, the wrapper waits until the CPU package is
below 85 C. While the command runs it is paused (SIGSTOP on its process group)
at 88 C and resumed below 84 C (the machine's limit is 90 C). A paused benchmark is not a valid measurement:
the wrapper prints ``PAUSED n`` at the end, rerun it when n > 0. It also prints
the wait, the run time, the load average and the peak temperature.
"""

import argparse
import fcntl
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

START_C, PAUSE_C, RESUME_C = 85.0, 88.0, 84.0


def package_temp() -> float:
    """Return the CPU package temperature in Celsius (0.0 when it cannot be read)."""
    for hw in Path("/sys/class/hwmon").glob("hwmon*"):
        try:
            if (hw / "name").read_text(encoding="utf-8").strip() != "coretemp":
                continue
            for label in hw.glob("temp*_label"):
                if label.read_text(encoding="utf-8").startswith("Package"):
                    value = label.with_name(label.name.replace("_label", "_input"))
                    return int(value.read_text(encoding="utf-8")) / 1000
        except OSError:
            continue
    return 0.0


def main() -> int:
    """Take the lock, run the command under the temperature guard, report."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--timeout", type=float, default=600.0)
    parser.add_argument("--exclusive-name", default="")
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if not command:
        parser.error("no command")
    if package_temp() == 0.0:
        print("[heavy] cannot read the CPU temperature: refusing to run", file=sys.stderr)
        return 3
    # A fixed path: workers run with private HOME directories and must still share it.
    lock_path = os.environ.get("TIF1_HEAVY_LOCK", f"/tmp/tif1-heavy-{os.getuid()}.lock")
    asked = time.monotonic()
    with open(lock_path, "a", encoding="utf-8") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        while package_temp() >= START_C:
            time.sleep(0.5)
        started = time.monotonic()
        load = os.getloadavg()[0]
        proc = subprocess.Popen(command, start_new_session=True)
        paused, pauses, peak, status = False, 0, 0.0, None
        try:
            while status is None:
                try:
                    status = proc.wait(timeout=0.5)
                    break
                except subprocess.TimeoutExpired:
                    pass
                temp = package_temp()
                peak = max(peak, temp)
                if not paused and temp >= PAUSE_C:
                    os.killpg(proc.pid, signal.SIGSTOP)
                    paused, pauses = True, pauses + 1
                elif paused and temp < RESUME_C:
                    os.killpg(proc.pid, signal.SIGCONT)
                    paused = False
                if time.monotonic() - started > args.timeout:
                    print(f"[heavy] timeout after {args.timeout:.0f}s", file=sys.stderr)
                    status = 124
        finally:
            if proc.poll() is None:
                os.killpg(proc.pid, signal.SIGCONT)
                os.killpg(proc.pid, signal.SIGTERM)
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    os.killpg(proc.pid, signal.SIGKILL)
                    proc.wait()
    print(
        f"[heavy] {args.exclusive_name} waited {started - asked:.0f}s ran "
        f"{time.monotonic() - started:.0f}s load {load:.1f} peak {peak:.0f}C PAUSED {pauses} exit {status}",
        file=sys.stderr,
    )
    return int(status or 0)


if __name__ == "__main__":
    sys.exit(main())
