"""Run a benchmark or test command on the instabox sandbox instead of the busy laptop.

    python tools/perf/box_run.py --id NM3 -- '$PY tools/perf/mycenae_ab.py --pairs 8 ... --out ab.json'

It sends `src`, `tests`, `tools/data`, `tools/perf`, `native`, `design`, `pyproject.toml`, `uv.lock` and the notes
of the round (`TIF1_BOX_NOTES`, default `.agents/perf-paros`) of the current tree to `$TIF1_BOX_ROOT/<ID>` (changed trees only), takes the one lock of the sandbox, waits until other work
on it is quiet, runs the command there with bash and prints its output. `$R` (the round's folder with
`control`, `control_nohuge`, `cache/warm`), `$PY`, `$ID` and `$C` (the tree) are set; PYTHONPATH is
the tree's `src`. Quote the command so that the laptop's shell does not expand these.

Without `--check` the command is a timing and gets the sandbox to itself. With `--check` it is a job whose
answer does not depend on speed (tests, parity, lint, types, builds): two of these run side by side, so
use at most two processes (`-n 2`, `cargo -j 2`). Jobs of one ID never overlap. The
tree is sent as soon as no other job of its ID is open, and the wait for the machine happens here, without
a connection. `--perf-fixtures` also sends the 7 MB of `tests/fixtures/perf` (the perf gate needs them). `--full`
sends every file of the repository: the whole suite reads `.github`, `docs` and `tools` too.

`--get FILE` copies a result file of the tree back to the same place here. `--timeout` is in seconds
(at most 540, without the wait for the lock). The last line gives the wait, the run time and the
load average before and after, which lags by a minute: a timing is valid when its A/B is interleaved.

Pitfalls: 4 cores and 8 GB there, so pools are smaller than on a laptop with 32 threads. The free
plan has one sandbox, shared with other projects: never touch anything outside `/data/home/nemea`. No
secrets go there. The sandbox pauses when idle: `instabox resume $TIF1_BOX`.
Set `TIF1_BOX` to the name of the sandbox, and `TIF1_BOX_ROOT` to the folder of the round there (it holds
`venv`, `control`, `cache/warm` and `home`; default `/data/home/nemea`).

The command starts with `TIF1_OFFLINE_MODE=true` and the warm cache in `TIF1_CACHE_DIR`. The unit and
integration suites need the defaults: begin their command with `unset TIF1_CACHE_DIR TIF1_OFFLINE_MODE`.
"""

import argparse
import contextlib
import fcntl
import hashlib
import io
import json
import os
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
import uuid
from collections.abc import Iterator
from pathlib import Path

BOX = os.environ.get("TIF1_BOX", "")
ROOT = os.environ.get("TIF1_BOX_ROOT", "/data/home/nemea")
LOCKS = Path.home() / ".cache" / "tif1-perf" / "box-locks"
PARTS = (
    "src",
    "tests",
    "tools/data",
    "tools/perf",
    "native",
    "design",
    "pyproject.toml",
    "uv.lock",
    os.environ.get("TIF1_BOX_NOTES", ".agents/perf-paros"),
)
SKIP = ("__pycache__", ".pytest_cache", "native/target/")
PERF_FIXTURES = "tests/fixtures/perf"

REMOTE = r"""
set -u; cd {root}; mkdir -p {id}
t0=$(date +%s)
exec 5>{root}/lock.{id} 6>{root}/lock.gate 9>{root}/lock
flock 5; flock 6
if [ {check} = 1 ]; then
  flock -s 9
  while :; do
    exec 7>{root}/lock.slot1; flock -n 7 && break
    exec 7>{root}/lock.slot2; flock -n 7 && break
    sleep 1
  done
else
  flock 9
fi
exec 6>&-
t1=$(date +%s)
if [ "$(cat {id}/.sum 2>/dev/null)" != "{digest}" ]; then
  [ -f {tar} ] || {{ echo "[box] tree changed meanwhile, sending it again" >&2; exit 97; }}
  find {id} -mindepth 1 -maxdepth 1 -not -name out -not -name target -exec rm -rf {{}} +
  tar -xzf {tar} -C {id} && echo {digest} > {id}/.sum
  {root}/venv/bin/python -m compileall -q {id}/src {id}/tools >/dev/null 2>&1
fi
rm -f {tar}
if [ {check} = 0 ]; then
  for i in $(seq 1 60); do
    r=$(awk '{{split($4,a,"/"); print a[1]}}' /proc/loadavg); [ "$r" -le 2 ] && break; sleep 2
  done
fi
l0=$(cut -d' ' -f1 /proc/loadavg); cd {id}
export R={root} ID={id} C={root}/{id} PY={root}/venv/bin/python PATH={root}/venv/bin:$PATH
export PYTHONPATH=$C/src HOME={root}/home CARGO_TARGET_DIR=$C/target
export TIF1_CACHE_DIR={root}/cache/warm TIF1_OFFLINE_MODE=true
s0=$(date +%s); timeout {timeout} bash -c {command} 5>&- 7>&- 9>&-; code=$?
echo "[box] waited $((t1-t0))s ran $(($(date +%s)-s0))s load $l0 -> $(cut -d' ' -f1 /proc/loadavg) exit $code" >&2
exit $code
"""


def box(*args: str) -> subprocess.CompletedProcess[str]:
    """Run the instabox command, again while all 32 connections of the account are in use."""
    for _ in range(60):
        done = subprocess.run(["instabox", *args], capture_output=True, text=True, check=False)
        if not (done.returncode and "quota_exceeded" in done.stderr):
            break
        time.sleep(5)
    return done


@contextlib.contextmanager
def turn(*, check: bool) -> Iterator[None]:
    """Wait here, without a connection, until this job may run.

    A job that waits on the sandbox polls it all the time, which disturbs the timing that runs there.
    """
    folder = LOCKS
    with (
        (folder / "gate").open("w") as gate,
        (folder / "main").open("w") as main_lock,
        (folder / "slot1").open("w") as slot1,
        (folder / "slot2").open("w") as slot2,
        (folder / "timing-waits").open("w") as timing_waits,
    ):
        joined, in_line = threading.Event(), threading.Event()

        def stand_in_line() -> None:
            fcntl.flock(gate, fcntl.LOCK_EX)
            in_line.set()
            if joined.is_set():
                fcntl.flock(gate, fcntl.LOCK_UN)

        if check:
            # Beside a check that already runs, else in its place in the line.
            threading.Thread(target=stand_in_line, daemon=True).start()
            while not in_line.wait(1):
                with contextlib.suppress(BlockingIOError):
                    # Not while a timing is next: checks that keep joining would starve it.
                    fcntl.flock(timing_waits, fcntl.LOCK_SH | fcntl.LOCK_NB)
                    fcntl.flock(timing_waits, fcntl.LOCK_UN)
                    fcntl.flock(main_lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
                    joined.set()
                    break
        else:
            stand_in_line()
            fcntl.flock(timing_waits, fcntl.LOCK_EX)
        if not joined.is_set():
            fcntl.flock(main_lock, fcntl.LOCK_SH if check else fcntl.LOCK_EX)
        while check:
            for slot in (slot1, slot2):
                with contextlib.suppress(BlockingIOError):
                    fcntl.flock(slot, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    check = False
                    break
            else:
                time.sleep(1)
        if in_line.is_set() or not joined.is_set():
            fcntl.flock(gate, fcntl.LOCK_UN)
        yield


def pack(*, fixtures: bool, full: bool = False) -> tuple[bytes, str]:
    """The tree's files as a tar.gz, and a digest of their content."""
    digest, raw = hashlib.sha256(), io.BytesIO()
    with tarfile.open(fileobj=raw, mode="w:gz", compresslevel=3) as tar:
        for part in repository_files() if full else PARTS:
            top = Path(part)
            files = sorted(p for p in top.rglob("*") if p.is_file()) if top.is_dir() else [top]
            for path in files:
                name = path.as_posix()
                if any(s in name for s in SKIP) or (
                    name.startswith(PERF_FIXTURES) and not fixtures
                ):
                    continue
                digest.update(name.encode() + b"\0" + path.read_bytes())
                tar.add(path, arcname=name)
    return raw.getvalue(), digest.hexdigest()[:24]


def repository_files() -> list[str]:
    """Every tracked and new file of the repository, for the whole test suite."""
    listed = subprocess.run(
        ["git", "ls-files", "-co", "--exclude-standard"], capture_output=True, text=True, check=True
    )
    return [name for name in listed.stdout.splitlines() if Path(name).is_file()]


def quote(text: str) -> str:
    return "'" + text.replace("'", "'\"'\"'") + "'"


def run(args: argparse.Namespace, command: str, *, resend: bool = False) -> int:
    """Send the tree when it changed, run the command, fetch the results."""
    data, digest = pack(fixtures=args.perf_fixtures or args.full, full=args.full)
    have = box("exec", BOX, "--", f"cat {ROOT}/{args.id}/.sum 2>/dev/null; true")
    if have.returncode:
        print(have.stderr, file=sys.stderr)
        return 98
    tar = f"{ROOT}/{args.id}-{uuid.uuid4().hex[:8]}.tgz"
    if resend or digest not in have.stdout:
        with tempfile.NamedTemporaryFile(suffix=".tgz") as tmp:
            tmp.write(data)
            tmp.flush()
            sent = box("push", BOX, tmp.name, tar)
        if sent.returncode:
            print(sent.stderr, file=sys.stderr)
            return 98
    script = REMOTE.format(
        root=ROOT,
        id=args.id,
        digest=digest,
        tar=tar,
        timeout=min(args.timeout, 540),
        check=int(args.check),
        command=quote(command),
    )
    with turn(check=args.check):
        job = box("exec", "--background", "--json", BOX, "--", script)
        if job.returncode:
            print(job.stdout, job.stderr, file=sys.stderr)
            return 98
        job_id = json.loads(job.stdout)["jobId"]
        code = 1
        while True:
            wait = box("jobs", "wait", BOX, job_id, "--timeout", "9m")
            code = wait.returncode
            if "timed out" not in (wait.stderr + wait.stdout).lower():
                break
        logs = box("jobs", "logs", BOX, job_id)
        print(logs.stdout, end="")
    for name in args.get:
        box("pull", BOX, f"{ROOT}/{args.id}/{name}", name)
    return code


def main() -> int:
    """Read the arguments and run the command, sending the tree again if another job replaced it."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--id", required=True)
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--perf-fixtures", action="store_true")
    parser.add_argument("--full", action="store_true")
    parser.add_argument("--timeout", type=int, default=300)
    parser.add_argument("--get", action="append", default=[])
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    command = " ".join(args.command[1:] if args.command[:1] == ["--"] else args.command)
    if not command or not args.id.isalnum():
        parser.error("give an ID and a command")
    if not Path("src/tif1").is_dir():
        parser.error("run it from the root of your tree")
    LOCKS.mkdir(parents=True, exist_ok=True)
    with (LOCKS / f"id-{args.id}").open("w") as same_id:
        fcntl.flock(same_id, fcntl.LOCK_EX)
        code = run(args, command)
        return run(args, command, resend=True) if code == 97 else code


if __name__ == "__main__":
    sys.exit(main())
