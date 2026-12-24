"""Nemea NF6: the PNG encoder setting changes the file, never the picture."""

from __future__ import annotations

import matplotlib as mpl

mpl.use("Agg")

import matplotlib.pyplot as plt
import numpy as np
import pytest
from PIL import Image

from tif1.charts import _common


@pytest.fixture(autouse=True)
def _close_figures():
    yield
    plt.close("all")


def _save(fig, path, monkeypatch) -> dict:
    captured: dict = {}
    original = plt.Figure.savefig

    def savefig(self, fname, **kwargs):
        captured.update(kwargs)
        return original(self, fname, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(plt.Figure, "savefig", savefig)
        _common.finalize_figure(fig, fig.axes[0], save_path=path, dpi=80, facecolor=None)
    return captured


def _figure():
    fig, ax = plt.subplots()
    ax.plot(np.sin(np.linspace(0, 20, 300)), label="line")
    ax.legend()
    return fig


@pytest.mark.parametrize("name", ["chart.png", "chart.PNG"])
def test_png_keeps_the_pixels_and_metadata(tmp_path, monkeypatch, name):
    fig = _figure()
    kwargs = _save(fig, tmp_path / name, monkeypatch)
    assert kwargs["pil_kwargs"] == {"compress_type": 3}
    fig.savefig(tmp_path / "plain.png", dpi=80, bbox_inches="tight")
    with Image.open(tmp_path / name) as ours, Image.open(tmp_path / "plain.png") as plain:
        assert ours.mode == plain.mode == "RGBA"
        assert ours.info == plain.info
        assert np.array_equal(np.asarray(ours), np.asarray(plain))


@pytest.mark.parametrize("suffix", ["svg", "pdf", "jpg"])
def test_other_formats_get_no_png_option(tmp_path, monkeypatch, suffix):
    assert "pil_kwargs" not in _save(_figure(), tmp_path / f"chart.{suffix}", monkeypatch)
    assert (tmp_path / f"chart.{suffix}").stat().st_size


def test_png_from_a_canvas_without_a_png_writer(tmp_path, monkeypatch):
    from matplotlib.backends.backend_pdf import FigureCanvasPdf

    fig = _figure()
    FigureCanvasPdf(fig)
    assert "pil_kwargs" in _save(fig, tmp_path / "chart.png", monkeypatch)
    assert (tmp_path / "chart.png").stat().st_size


def test_a_canvas_with_its_own_png_writer_gets_no_option():
    from matplotlib.backend_bases import FigureCanvasBase

    class Canvas(FigureCanvasBase):  # as cairo's: print_png(fobj) only
        def print_png(self, fobj):
            raise NotImplementedError

    fig = _figure()
    Canvas(fig)
    assert not _common._pillow_writes_png(fig, "chart.png")
