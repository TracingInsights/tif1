"""Mycenae M19: what a dependency bump must keep.

A bump has to satisfy three things that a floor change alone does not show:
``uv.lock`` holds versions the declared ranges accept, the ``emscripten`` twins
keep the wide floors Pyodide needs, and no new release drags a heavy import into
a tif1 command (typer 0.29 builds its parameters with pydantic when a command
runs, which tif1's CLI otherwise never imports). The last tests cover the lock
that keeps niquests 3.21.6 from warning about TLS settings on a cold wave.
"""

from __future__ import annotations

import os
import subprocess
import sys
import threading
import time
import tomllib
from pathlib import Path
from typing import Any

import pytest
from packaging.requirements import Requirement
from packaging.utils import canonicalize_name
from packaging.version import Version

import tif1
from tif1 import http_session

ROOT = Path(__file__).resolve().parents[2]


def _requirements() -> list[Requirement]:
    project = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    lines = [*project["dependencies"], *project["optional-dependencies"]["dev"]]
    return [Requirement(line) for line in lines]


def _locked() -> dict[str, list[Version]]:
    lock = tomllib.loads((ROOT / "uv.lock").read_text(encoding="utf-8"))
    versions: dict[str, list[Version]] = {}
    for package in lock["package"]:
        if "version" in package:
            versions.setdefault(package["name"], []).append(Version(package["version"]))
    return versions


@pytest.mark.parametrize("requirement", _requirements(), ids=str)
def test_the_lock_satisfies_every_declared_range(requirement: Requirement) -> None:
    locked = _locked().get(canonicalize_name(requirement.name), [])
    assert any(requirement.specifier.contains(version) for version in locked), (
        f"{requirement}: uv.lock holds {[str(v) for v in locked]}; run uv lock"
    )


def test_emscripten_twins_keep_wider_floors_than_the_native_lines() -> None:
    """An automated bump raises both lines; Pyodide ships older builds than PyPI."""

    def floor(requirement: Requirement) -> Version:
        return max(Version(s.version) for s in requirement.specifier if s.operator == ">=")

    native: dict[str, Version] = {}
    browser: dict[str, Version] = {}
    for requirement in _requirements():
        marker = str(requirement.marker or "")
        if 'sys_platform == "emscripten"' in marker:
            browser[requirement.name] = floor(requirement)
        elif 'sys_platform != "emscripten"' in marker:
            native[requirement.name] = max(
                floor(requirement), native.get(requirement.name, Version("0"))
            )
    twins = sorted(native.keys() & browser.keys())
    assert "pandas" in twins
    for name in twins:
        assert browser[name] <= native[name], name


def test_a_cli_command_does_not_import_pydantic(tmp_path: Path) -> None:
    code = (
        "import sys\n"
        "from tif1.cli import app\n"
        "try:\n"
        "    app()\n"
        "finally:\n"
        "    print('pydantic' in sys.modules, file=sys.stderr)\n"
    )
    env = dict(os.environ)
    env["PYTHONPATH"] = str(Path(tif1.__file__).resolve().parent.parent)
    env["HOME"] = env["USERPROFILE"] = str(tmp_path)
    env["TIF1_CACHE_DIR"] = str(tmp_path / "cache")
    env["TIF1_OFFLINE_MODE"] = "true"
    completed = subprocess.run(
        [sys.executable, "-c", code, "events", "2024"],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        env=env,
        cwd=tmp_path,
        timeout=300,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr
    assert "Bahrain Grand Prix" in completed.stdout
    assert completed.stderr.strip().splitlines()[-1] == "False", "a dependency imports pydantic"


class _Pool:
    """A host pool as niquests sees it: configured once, then shared by the threads."""

    configured = False
    runs = 0


class _Adapter:
    def cert_verify(self, conn: _Pool, *_tls: Any, **_kwargs: Any) -> None:
        if not conn.configured:
            time.sleep(0.01)  # the CA bundle: long enough for every thread to get here
            conn.runs += 1
            conn.configured = True


@pytest.mark.parametrize("serialized", [True, False])
def test_one_thread_configures_a_pool(serialized: bool) -> None:
    adapter, pool = _Adapter(), _Pool()
    if serialized:
        http_session._serialize_tls_setup(adapter)
    gate = threading.Barrier(8)

    def request() -> None:
        gate.wait()
        adapter.cert_verify(pool, "https://example.invalid/", True, cert=None)

    threads = [threading.Thread(target=request) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert pool.configured
    assert (pool.runs == 1) is serialized


def test_the_lock_covers_niquests_own_adapter(monkeypatch: pytest.MonkeyPatch) -> None:
    """niquests configures a pool inside ``cert_verify``, so one lock around it is enough."""
    niquests = pytest.importorskip("niquests")
    adapters = niquests.adapters
    built = []
    bundle = adapters.wassima.generate_ca_bundle

    def slow_bundle() -> str:
        built.append(threading.get_ident())
        time.sleep(0.01)
        return bundle()

    monkeypatch.setattr(adapters.wassima, "generate_ca_bundle", slow_bundle)
    adapter = adapters.HTTPAdapter()
    http_session._serialize_tls_setup(adapter)
    url = "https://example.invalid/"
    pool = adapter.poolmanager.connection_from_url(url)
    gate = threading.Barrier(8)

    def request() -> None:
        gate.wait()
        adapter.cert_verify(pool, url, True, None)

    threads = [threading.Thread(target=request) for _ in range(8)]
    try:
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
    finally:
        adapter.close()
    assert len(built) == 1
    assert pool.cert_reqs == "CERT_REQUIRED"


def test_the_shared_session_serializes_its_tls_setup() -> None:
    session = http_session._create_session()
    try:
        adapter = session.get_adapter("https://cdn.jsdelivr.net/")
        assert adapter.cert_verify.__qualname__.startswith("_serialize_tls_setup")
    finally:
        session.close()


def test_tls_errors_still_reach_the_caller() -> None:
    class Failing:
        def cert_verify(self) -> None:
            raise OSError("no CA bundle")

    adapter = Failing()
    http_session._serialize_tls_setup(adapter)
    for _ in range(2):  # the lock is released after a failure
        with pytest.raises(OSError, match="no CA bundle"):
            adapter.cert_verify()
