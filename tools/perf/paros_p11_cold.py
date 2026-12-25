"""Paros P11: cold A/B where each arm reads the columnar files its own tree encodes.

    python tools/perf/paros_p11_cold.py --cache $R/cache/warm \\
        --control-src $R/INT/src --control-files-pkl $C/out/p11_v2.pkl \\
        --candidate-src src --files-pkl $C/out/p11_v3.pkl \\
        --candidate-env PYTHONPATH=$C/out/native:$C/src \\
        --lib pandas --reps 6 --link-mbps 100 --conn-mbps 50 --workloads driver_tel,notebook4,all_tel \\
        --out .agents/perf-paros/P11_cold_fast.json

`paros_p4_cold_local.py` serves one set of files (the candidate's) to both arms. A change of the file
format (`tel.v2` against `tel.v3`) or of the laps per file needs each arm to read its own: here the
control arm's files are encoded by the control tree and served by one local TLS CDN, the candidate's
by the candidate tree on a second one (same link model, same certificate). Everything else is P4's
harness: the child, the run of one fresh process on an empty cache, the summary (read its docstring).

Each arm's `tif1-native` is the one on its `PYTHONPATH`: give the candidate its build with
`--candidate-env PYTHONPATH=<folder of the extension>:<src>` (the child prints the version it loaded and
refuses to run when the tree cannot read its files). The JSON files of the session are the same on both
servers.

Pitfalls: building the files takes about a minute per arm; keep them with the two `--*-files-pkl`
options and delete the pickles when an encoder changes. The two servers share the cores with the client.
"""

from __future__ import annotations

import argparse
import json
import shutil
import ssl
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import paros_p4_cold_local as p4


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--lib", default="pandas", choices=["pandas", "polars"])
    parser.add_argument("--reps", type=int, default=6)
    parser.add_argument("--cache", required=True)
    parser.add_argument("--control-src", required=True)
    parser.add_argument("--control-files-pkl", default=None)
    parser.add_argument("--candidate-src", default="src")
    parser.add_argument("--files-pkl", default=None)
    parser.add_argument("--control-env", default="")
    parser.add_argument("--candidate-env", default="")
    parser.add_argument("--workloads", default="all_tel")
    parser.add_argument("--no-files", action="store_true", help="serve no columnar file")
    parser.add_argument("--link-mbps", type=float, default=100.0)
    parser.add_argument("--conn-mbps", type=float, default=50.0)
    parser.add_argument("--rtt-ms", type=float, default=30.0)
    parser.add_argument("--connect-ms", type=float, default=0.0)
    parser.add_argument("--level", type=int, default=19)
    parser.add_argument("--verify", action="store_true")
    parser.add_argument("--out", default=None)
    args = parser.parse_args()
    args.plain = False
    args.primed = False
    args.log_paths = False
    sys.path.insert(0, str(Path(args.candidate_src).resolve()))

    t0 = time.perf_counter()
    candidate_files, gz = p4._served_files(args)
    control_args = argparse.Namespace(**vars(args))
    control_args.candidate_src = args.control_src
    control_args.files_pkl = args.control_files_pkl
    control_files, control_gz = p4._served_files(control_args)
    if args.no_files:
        candidate_files = {p: b for p, b in candidate_files.items() if "/tel.v" not in p}
        control_files = {p: b for p, b in control_files.items() if "/tel.v" not in p}
    workdir = Path(tempfile.mkdtemp(prefix="tif1-p11-tls-"))
    cert, key = p4._tls_files(workdir)
    args.ca_pem = str(cert)
    tls = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
    tls.load_cert_chain(cert, key)
    tls.set_alpn_protocols(["http/1.1"])
    servers = {
        "control": p4.TlsCDN(control_files, control_gz, args, tls),
        "candidate": p4.TlsCDN(candidate_files, gz, args, tls),
    }
    bases = {}
    for arm, server in servers.items():
        server.start()
        bases[arm] = f"https://127.0.0.1:{server.port}/gh/TracingInsights"
        files = control_files if arm == "control" else candidate_files
        columnar = [p for p in files if "/tel.v" in p]
        names = sorted({p.rsplit("/", 1)[1].rsplit(".", 2)[0] for p in columnar})
        print(
            f"{arm}: {len(columnar)} columnar files {names}, "
            f"{sum(len(files[p]) for p in columnar) / 1e6:.3f} MB",
            flush=True,
        )
    print(f"files ready in {time.perf_counter() - t0:.1f}s", flush=True)
    envs = {"control": p4._env_of(args.control_env), "candidate": p4._env_of(args.candidate_env)}
    srcs = {"control": args.control_src, "candidate": args.candidate_src}
    summary: dict[str, dict] = {}
    for workload in args.workloads.split(","):
        arms: dict[str, list[dict]] = {"control": [], "candidate": []}
        reps = 1 if args.verify else args.reps
        for i in range(reps):
            order = ("control", "candidate") if i % 2 == 0 else ("candidate", "control")
            for arm in order:
                arms[arm].append(
                    p4._run(workload, srcs[arm], bases[arm], args, envs[arm], servers[arm])
                )
        ctl, cand = arms["control"], arms["candidate"]
        traffic = {arm: recs[0].pop("traffic") for arm, recs in arms.items()}
        for recs in arms.values():
            for rec in recs[1:]:
                rec.pop("traffic", None)
        timed = next(k for k in (workload, "driver_tel_x4", "all_tel") if k in ctl[0])
        wins = sum(b["process_wall"] < a["process_wall"] for a, b in zip(ctl, cand, strict=True))
        step_wins = sum(b[timed] < a[timed] for a, b in zip(ctl, cand, strict=True))
        summary[workload] = {
            "control": p4._summarize(ctl),
            "candidate": p4._summarize(cand),
            "process_pairs_won": f"{wins}/{reps}",
            "step": timed,
            "step_pairs_won": f"{step_wins}/{reps}",
            "traffic": traffic,
        }
        line = f"[{args.lib}] {workload}"
        for arm in arms:
            s = summary[workload][arm]
            line += (
                f"\n  {arm:9s} process {s['process_wall']['median']:.0f}/"
                f"{s['process_wall']['min']:.0f}  {timed} {s[timed]['median']:.0f}/"
                f"{s[timed]['min']:.0f}"
            )
            for key in ("get_session", "dl_files", "dl_start", "dl_end", "dl_busy", "tail"):
                if key in s:
                    line += f"  {key} {s[key]['median']:.0f}"
            line += f"  rss {s['maxrss_mb']['median']:.0f}  traffic {traffic[arm]}"
        line += f"\n  pairs won: process {wins}/{reps}, {timed} {step_wins}/{reps}"
        if args.verify:
            same = {
                key: ctl[0].get(key) == cand[0].get(key)
                for key in ("digest", "digest_second", "cache_rows")
            }
            same["cold_equals_second"] = cand[0].get("digest") == cand[0].get("digest_second")
            summary[workload]["equal"] = same
            line += (
                f"\n  equal: {same}  rows {[ctl[0].get('cache_rows'), cand[0].get('cache_rows')]}"
            )
        print(line, flush=True)
    shutil.rmtree(workdir, ignore_errors=True)
    if args.out:
        Path(args.out).write_text(
            json.dumps({"lib": args.lib, "args": vars(args), "summary": summary}, indent=1) + "\n",
            encoding="utf-8",
        )


if __name__ == "__main__":
    main()
