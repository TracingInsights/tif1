"""The 2021 sprints are called "Sprint", and their data folder is "Sprint Qualifying"."""

from __future__ import annotations

import pickle

import pytest

from tif1.core import Session, _session_folder


@pytest.mark.parametrize("lib", ["pandas", "polars"])
def test_a_2021_sprint_reads_the_sprint_qualifying_folder(lib):
    session = Session(2021, "British Grand Prix", "Sprint", enable_cache=False, lib=lib)
    assert session.session == "Sprint%20Qualifying"
    assert session.session_name == session.name == "Sprint"
    assert pickle.loads(pickle.dumps(session)).session_name == "Sprint"


@pytest.mark.parametrize(
    ("year", "name", "folder"),
    [
        (2021, "Sprint", "Sprint%20Qualifying"),
        (2021, "Race", "Race"),
        (2022, "Sprint", "Sprint"),
        (2024, "Sprint", "Sprint"),
        (2024, "Sprint Qualifying", "Sprint%20Qualifying"),
    ],
)
def test_session_folders(year, name, folder):
    assert _session_folder(year, name) == folder
    session = Session(year, "British Grand Prix", name, enable_cache=False)
    assert (session.session, session.session_name) == (folder, name)
