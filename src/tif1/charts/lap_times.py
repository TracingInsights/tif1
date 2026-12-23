"""Lap-time based charts.

Contains the lap time charts (the scatter, distribution and heatmap reproduce
seaborn's figures without importing it) plus the qualifying grid, lap delta,
position changes and track temperature charts.
"""

from __future__ import annotations

import warnings
from datetime import datetime
from numbers import Number
from typing import TYPE_CHECKING, Any, Literal

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from matplotlib.lines import Line2D
from matplotlib.markers import MarkerStyle
from matplotlib.patches import Patch

from . import _common

if TYPE_CHECKING:
    from matplotlib.axes import Axes
    from matplotlib.figure import Figure

__all__ = [
    "plot_driver_laptimes",
    "plot_laptimes_distribution",
    "plot_laptime_heatmap",
    "plot_qualifying_grid",
    "plot_lap_delta",
    "plot_position_changes",
    "plot_track_temperature",
]

_DRIVER_LAPTIMES_FIGSIZE = (10, 8)
_DISTRIBUTION_FIGSIZE = (10, 5)
_HEATMAP_FIGSIZE = (16, 10)
_QUALIFYING_FIGSIZE = (10, 8)
_LAP_DELTA_FIGSIZE = (14, 8)
_POSITION_FIGSIZE = (8.0, 4.9)
_TEMPERATURE_FIGSIZE = (12, 6)

_COMPOUND_ORDER = ["SOFT", "MEDIUM", "HARD"]
# Every compound the data names, softest first; the 2018 names around today's.
_ALL_COMPOUNDS = [
    "HYPERSOFT",
    "ULTRASOFT",
    "SUPERSOFT",
    *_COMPOUND_ORDER,
    "SUPERHARD",
    "INTERMEDIATE",
    "WET",
    "UNKNOWN",
    "TEST-UNKNOWN",
]
_UNKNOWN_COMPOUND_COLOR = "#808080"
# The violins are see-through, so the dots of every compound stand out on them.
_VIOLIN_ALPHA = 0.35


def _team_color_for_driver(sess, driver: str) -> str:
    """Resolve a driver's team color (fallback white)."""
    team = sess.laps["Team"][sess.laps["Driver"] == driver].dropna()
    if team.empty:
        return "#ffffff"
    from tif1.plotting import get_team_color

    return get_team_color(team.iloc[0], sess)


# ---------------------------------------------------------------------------
# seaborn-free compound scatter (plot_driver_laptimes)
# ---------------------------------------------------------------------------
# ``import seaborn`` imports scipy.stats (~0.85 s, about half of a fresh
# process's first plot_driver_laptimes) for a single ``sns.scatterplot`` and
# ``sns.despine``. The helpers below make the matplotlib calls seaborn 0.13
# makes for that one call, in the same order (``_ScatterPlotter``: ``_attach``
# seeds the axis units and inverts a categorical y, ``plot`` scatters the
# unit-converted points, colours them, labels the axes and adds the legend
# artists), so the figure is the one seaborn drew (artists, colours, limits,
# units, pixels: tests/unit/test_chart_scatter_parity.py compares them).


def _seaborn_variable_type(vector: pd.Series) -> str:
    """seaborn 0.13 ``variable_type`` (``boolean_type="numeric"``)."""
    if isinstance(vector.dtype, pd.CategoricalDtype):
        return "categorical"
    if pd.isna(vector).all():
        return "numeric"
    vector = vector.dropna()
    with warnings.catch_warnings():
        warnings.simplefilter(action="ignore", category=(FutureWarning, DeprecationWarning))
        try:
            if np.isin(vector, [0, 1]).all():
                return "numeric"
        except TypeError:
            pass
    if pd.api.types.is_numeric_dtype(vector):
        return "numeric"
    if pd.api.types.is_datetime64_dtype(vector):
        return "datetime"
    if all(isinstance(value, Number) for value in vector):
        return "numeric"
    if all(isinstance(value, (datetime, np.datetime64)) for value in vector):
        return "datetime"
    return "categorical"


def _seaborn_categorical_order(vector: pd.Series) -> list[Any]:
    """seaborn 0.13 ``categorical_order`` (no explicit order)."""
    if isinstance(vector.dtype, pd.CategoricalDtype):
        order: Any = vector.cat.categories
    else:
        order = pd.Series(vector).unique()
        if _seaborn_variable_type(pd.Series(vector)) == "numeric":
            order = np.sort(order)
    return list(filter(pd.notnull, order))


def _scatter_by_compound(ax: Axes, laps: pd.DataFrame, palette: dict[str, str]) -> None:
    """``sns.scatterplot(data=laps, x="LapNumber", y="LapTime", hue="Compound",
    palette=palette, s=80, linewidth=0, legend="auto", ax=ax)`` without seaborn.

    Raises:
        ValueError: A compound in ``laps`` has no colour in ``palette`` (as
            seaborn raises).
    """
    plot_data = pd.DataFrame(
        {"x": laps["LapNumber"], "y": laps["LapTime"], "hue": laps["Compound"]}
    )
    names = {"x": "LapNumber", "y": "LapTime", "hue": "Compound"}
    var_types = {var: _seaborn_variable_type(plot_data[var]) for var in ("x", "y")}

    # map_hue (a dict palette is a categorical mapping)
    levels: list[Any] = []
    if plot_data["hue"].isna().all():
        warnings.warn(
            "Ignoring `palette` because no `hue` variable has been assigned.",
            UserWarning,
            stacklevel=3,
        )
    else:
        levels = _seaborn_categorical_order(plot_data["hue"])
        missing = set(levels) - set(palette)
        if any(missing):
            raise ValueError(f"The palette dictionary is missing keys: {missing}")

    # _attach: seed the axis units; a categorical y runs top-down
    axes = {"x": ax.xaxis, "y": ax.yaxis}
    if len(plot_data):
        for var in ("x", "y"):
            seed: Any = plot_data[var]
            if var_types[var] == "categorical":
                seed = _seaborn_categorical_order(seed)
            axes[var].update_units(seed)
    if var_types["y"] == "categorical":
        ax.yaxis.set_inverted(True)

    # comp_data: numeric x and y after unit conversion and scale transform
    comp_data = plot_data.copy(deep=False).drop(["x", "y"], axis=1, errors="ignore")
    for var in ("y", "x"):
        axis = axes[var]
        if len(plot_data):
            orig = plot_data[var]
            orig = orig.mask(orig.isin([np.inf, -np.inf]), np.nan).dropna()
            comp = pd.to_numeric(axis.convert_units(orig)).astype(float)
            transform = axis.get_transform().transform
            comp_col = pd.Series(transform(comp), orig.index, name=orig.name)
        else:
            comp_col = pd.Series(dtype=float, name=var)
        comp_data.insert(0, var, comp_col)

    data = comp_data.dropna()
    if data.empty:
        return
    kws: dict[str, Any] = {"s": 80, "linewidth": 0, "color": None}
    if MarkerStyle(kws.get("marker", "o")).is_filled():
        kws.setdefault("edgecolor", "w")
    x = ax.xaxis.get_transform().inverted().transform(data["x"])
    y = ax.yaxis.get_transform().inverted().transform(data["y"])
    points = ax.scatter(x=x, y=y, **kws)
    # seaborn calls the ``set_facecolors`` alias, which forwards to set_facecolor.
    points.set_facecolor([palette[level] for level in data["hue"]])

    # _add_axis_labels
    if not ax.get_xlabel():
        x_visible = any(t.get_visible() for t in ax.get_xticklabels())
        ax.set_xlabel(names["x"], visible=x_visible)
    if not ax.get_ylabel():
        y_visible = any(t.get_visible() for t in ax.get_yticklabels())
        ax.set_ylabel(names["y"], visible=y_visible)

    # add_legend_data with seaborn's scatter legend artist, then the legend
    common_kws = {key: value for key, value in kws.items() if key != "color"}
    for level in levels:
        line_kws: dict[str, Any] = {
            "linestyle": "",
            "marker": "o",
            "markersize": np.sqrt(common_kws["s"]),
            "markerfacecolor": palette[level],
            "markeredgewidth": common_kws["linewidth"],
            "label": level,
            "color": palette[level],
            "markeredgecolor": common_kws["edgecolor"],
        }
        ax.add_artist(Line2D([], [], **line_kws))
    handles, _ = ax.get_legend_handles_labels()
    if handles:
        ax.legend(title=names["hue"])


def _despine_all_sides() -> None:
    """``sns.despine(left=True, bottom=True)``: hide every spine of the current figure."""
    for ax in plt.gcf().axes:
        for side in ("top", "right", "left", "bottom"):
            ax.spines[side].set_visible(False)


# ---------------------------------------------------------------------------
# seaborn-free heatmap (plot_laptime_heatmap) and violin + swarm
# (plot_laptimes_distribution)
# ---------------------------------------------------------------------------
# As above: the matplotlib calls seaborn 0.13 makes for the one call each chart
# needs, in the same order (tests/unit/test_mycenae_m3.py compares the figures).
# Inputs outside the plain case return to seaborn, so its answer stays the answer.


def _labels_overlap(labels: list[Any]) -> bool:
    """seaborn 0.13 ``axis_ticklabels_overlap``."""
    if not labels:
        return False
    try:
        boxes = [label.get_window_extent() for label in labels]
    except RuntimeError:  # the macOS backend has no renderer before the first show
        return False
    return max(box.count_overlaps(boxes) for box in boxes) > 1


def _every_nth(labels: Any, every: int) -> tuple[Any, Any]:
    """Tick positions and labels of every ``every``-th heatmap cell (none for 0)."""
    if every == 0:
        return [], []
    return np.arange(0, len(labels), every) + 0.5, labels[0 : len(labels) : every]


def _draw_heatmap(
    ax: Axes,
    data: pd.DataFrame,
    *,
    cmap: Any,
    vmin: float,
    vmax: float,
    linecolor: Any,
    xticklabels: Any,
) -> None:
    """``sns.heatmap(data, ..., linewidths=0.5, ax=ax)`` with a lap time colorbar."""
    cbar_kws: dict[str, Any] = {"label": "Lap Time (seconds)", "aspect": 40}
    if data.empty or cmap is None or isinstance(cmap, list) or isinstance(xticklabels, str):
        import seaborn as sns

        sns.heatmap(
            data,
            cmap=cmap,
            vmin=vmin,
            vmax=vmax,
            cbar_kws=cbar_kws,
            linewidths=0.5,
            linecolor=linecolor,
            xticklabels=xticklabels,
            ax=ax,
        )
        return

    if isinstance(xticklabels, int):
        xticks, xlabels = _every_nth(data.columns.values, int(xticklabels))
    else:
        xticks, xlabels = _every_nth(xticklabels, 1)
    if isinstance(cmap, str):
        from matplotlib import colormaps

        cmap = colormaps[_common.ensure_colormap(cmap)]

    fig = ax.figure
    for spine in ax.spines.values():
        spine.set_visible(False)
    mesh = ax.pcolormesh(
        np.ma.masked_where(data.isna().to_numpy(), data.to_numpy()),
        cmap=cmap,
        vmin=vmin,
        vmax=vmax,
        linewidths=0.5,
        edgecolor=linecolor,
    )
    ax.set(xlim=(0, data.shape[1]), ylim=(0, data.shape[0]))
    ax.invert_yaxis()
    fig.colorbar(mesh, None, ax, **cbar_kws).outline.set_linewidth(0)

    # yticklabels="auto": as many labels as fit at the tick font size
    height = ax.get_window_extent().transformed(fig.dpi_scale_trans.inverted()).height
    (tick,) = ax.yaxis.set_ticks([0])
    fits = int(height // (float(tick.label1.get_fontsize()) / 72))
    yticks, ylabels = _every_nth(data.index.values, len(data) // fits + 1 if fits > 0 else 0)

    ax.set(xticks=xticks, yticks=yticks)
    xtexts = ax.set_xticklabels(xlabels)
    ytexts = ax.set_yticklabels(ylabels, rotation="vertical", va="center")
    # The overlap test needs the label positions of a draw, not its pixels.
    _common.lay_out(fig)
    if _labels_overlap(xtexts):
        plt.setp(xtexts, rotation="vertical")
    if _labels_overlap(ytexts):
        plt.setp(ytexts, rotation="horizontal")


def _violin_outline(times: np.ndarray) -> tuple[np.ndarray, np.ndarray] | None:
    """Support and density of one violin (Scott's rule, cut 2, 100 points).

    The operations and their order are those of ``scipy.stats.gaussian_kde``
    (weights ``1/n``, one exponential per lap and grid point from the C library,
    summed lap by lap), which seaborn evaluates.

    Returns:
        ``None`` for a singular sample (one lap, or no variance).
    """
    import math

    if len(times) < 2:
        return None
    weights = np.ones(len(times))
    weights /= weights.sum()
    factor = np.power(1 / np.dot(weights, weights), -1.0 / 5)
    variance = float(np.cov(times[None, :], rowvar=True, bias=False, aweights=weights))
    if not variance > 0:
        return None
    bandwidth = np.sqrt(variance * factor**2)
    support = np.linspace(times.min() - bandwidth * 2, times.max() + bandwidth * 2, 100)

    scale = math.sqrt(variance) * factor
    inverse = 1 / scale  # the triangular solve multiplies by the reciprocal
    residuals = (times * inverse)[:, None] - support * inverse
    exponents = (-(residuals * residuals) / 2.0).ravel().tolist()
    kernels = np.array([math.exp(value) for value in exponents]).reshape(residuals.shape)
    kernels *= math.pow(2 * math.pi, -0.5) / scale
    density = np.zeros(len(support))
    for weight, kernel in zip(weights, kernels, strict=True):
        density += weight * kernel
    return support, density


def _outline_gray(palette: dict[str, str]) -> tuple[float, float, float]:
    """seaborn's ``"auto"`` outline: 0.6 of the darkest palette color's lightness."""
    from colorsys import rgb_to_hls

    from matplotlib.colors import to_rgb

    lightness = min(rgb_to_hls(*to_rgb(color))[1] for color in palette.values()) * 0.6
    return lightness, lightness, lightness


def _swarm_x(xyr: np.ndarray) -> list[float]:
    """Center each point (pixels, sorted by y) as closely as its neighbours allow.

    seaborn 0.13 ``Beeswarm.beeswarm`` on Python floats. The candidates are
    ordered by ``np.argsort`` as there: left and right ones tie often, and its
    order of ties decides the side.

    Raises:
        RuntimeError: No candidate is free (seaborn's error).
    """
    from math import sqrt

    rows = xyr.tolist()
    midline = rows[0][0]
    placed = [tuple(rows[0])]
    for x_i, y_i, r_i in rows[1:]:
        neighbors = []
        for other in reversed(placed):
            if y_i - other[1] >= r_i + other[2]:
                break
            neighbors.append(other)
        if not neighbors:
            placed.append((x_i, y_i, r_i))
            continue
        neighbors.reverse()
        candidates = [x_i]
        left_first = True
        limits = []
        for x_j, y_j, r_j in neighbors:
            dy = y_i - y_j
            reach = r_i + r_j
            dx = sqrt(max(reach**2 - dy**2, 0)) * 1.05
            candidates += (x_j - dx, x_j + dx) if left_first else (x_j + dx, x_j - dx)
            left_first = not left_first
            limits.append((x_j, dy * dy, reach * reach))
        for index in np.argsort([abs(x - midline) for x in candidates]).tolist():
            x = candidates[index]
            if all((x_j - x) * (x_j - x) + dy2 >= needed for x_j, dy2, needed in limits):
                placed.append((x, y_i, r_i))
                break
        else:
            raise RuntimeError("No non-overlapping candidates found. This should not happen.")
    return [point[0] for point in placed]


def _swarm_on_draw(points: Any, center: float, width: float) -> None:
    """Make ``points`` swarm around ``center`` at every draw, as seaborn's do.

    The layout depends on the pixel positions, so each draw checks them; an
    unchanged layout (most draws) reuses the positions of the last one.
    """
    last: dict[bytes, np.ndarray] = {}

    def draw(points: Any, renderer: Any) -> None:
        ax = points.axes
        offsets = points.get_offsets()
        offsets[:, 0] = center
        data = np.asarray(offsets)
        sizes = np.broadcast_to(points.get_sizes(), len(data))
        radii = (np.sqrt(sizes) + points.get_linewidth().item()) / 2 * (ax.figure.dpi / 72)
        xyr = np.c_[ax.transData.transform(data), radii]
        key = xyr.tobytes()
        if key not in last:
            order = np.argsort(xyr[:, 1])
            placed = xyr[:, :2].copy()
            placed[order, 0] = _swarm_x(xyr[order])
            last.clear()
            last[key] = placed
        x = ax.transData.inverted().transform(last[key])[:, 0]

        # Points beyond the category's share of the axis stop at its edge.
        scale = ax.xaxis.get_transform()
        middle, unscale = scale.transform(center), scale.inverted().transform
        low, high = unscale(middle - width / 2), unscale(middle + width / 2)
        outside = (x < low) | (x > high)
        x = np.clip(x, low, high)
        if outside.mean() > 0.05:
            warnings.warn(
                f"{outside.mean():.1%} of the points cannot be placed; you may want "
                "to decrease the size of the markers or use stripplot.",
                UserWarning,
                stacklevel=1,
            )
        points.set_offsets(np.ma.column_stack([x, offsets[:, 1]]))
        ax.update_datalim(points.get_datalim(ax.transData))
        super(points.__class__, points).draw(renderer)

    points.draw = draw.__get__(points)


def _compound_levels(
    laps: pd.DataFrame, compound_palette: dict[str, str]
) -> tuple[list[str], dict[str, str]]:
    """The compounds of the distribution's legend and a palette that has them all.

    Soft, medium and hard always, and every other compound of the plotted laps.
    """
    plotted = laps.loc[laps["LapTime(s)"].notna(), "Compound"].dropna()
    used = {*_COMPOUND_ORDER, *plotted.unique()}
    levels = [name for name in _ALL_COMPOUNDS if name in used]
    levels += sorted(used.difference(levels), key=str)
    missing = {name: _UNKNOWN_COMPOUND_COLOR for name in levels if name not in compound_palette}
    return levels, {**compound_palette, **missing}


def _fade_violins(ax: Axes) -> None:
    """Make the fills of seaborn's violins see-through and keep their outlines."""
    for violin in ax.collections:
        red, green, blue = np.asarray(violin.get_facecolor())[0, :3]
        violin.set_facecolor((red, green, blue, _VIOLIN_ALPHA))


def _draw_distribution(
    ax: Axes,
    laps: pd.DataFrame,
    order: list[str],
    driver_palette: dict[str, str],
    compound_palette: dict[str, str],
    compound_order: list[str] = _COMPOUND_ORDER,
) -> bool:
    """seaborn's ``violinplot`` + ``swarmplot`` of the chart, without seaborn.

    Returns:
        ``False``, with ``ax`` untouched, for a frame that only seaborn answers
        (nothing to plot, no compound, a compound outside ``compound_order``,
        a driver without a color).
    """
    from colorsys import hls_to_rgb, rgb_to_hls

    from matplotlib.colors import to_rgb

    laps = laps[["Driver", "LapTime(s)", "Compound"]]
    # seaborn's hue levels: the categories, or the drivers in order of appearance
    categorical = isinstance(laps["Driver"].dtype, pd.CategoricalDtype)
    levels = list(
        laps["Driver"].cat.categories if categorical else laps["Driver"].dropna().unique()
    )
    laps = laps[laps["Driver"].isin(order) & laps["LapTime(s)"].notna()]
    drivers = laps["Driver"].to_numpy(dtype=object)
    times = laps["LapTime(s)"].to_numpy(dtype=float)
    compounds = laps["Compound"].to_numpy(dtype=object)
    known = np.asarray(laps["Compound"].notna())
    if (
        len(set(order)) != len(order)
        or not known.any()
        or not np.isfinite(times).all()
        or not set(compounds[known]) <= set(compound_order)
        or not set(compound_order) <= set(compound_palette)
        or not set(levels) <= set(driver_palette)
        or not all(isinstance(name, str) for name in (*order, *levels))
    ):
        return False

    ax.xaxis.update_units(list(order))
    ax.yaxis.update_units(times)
    width = 0.8
    rows = [drivers == driver for driver in order]

    # violinplot(inner=None, density_norm="area"): fills at 0.75 saturation.
    # dodge=False: "auto" counts the unused (driver, hue) pairs of a session's
    # categorical column and draws the violins at 1/20 of their width, off center.
    linewidth = 1.25 * plt.rcParams["patch.linewidth"]
    gray = _outline_gray(driver_palette)
    for position, (driver, mask) in enumerate(zip(order, rows, strict=True)):
        if not mask.any():
            continue
        middle = float(position)
        outline = _violin_outline(times[mask])
        if outline is None:
            edges = [middle - width / 2, middle + width / 2]
            ax.plot(edges, [times[mask].mean()] * 2, color=gray, linewidth=linewidth)
            continue
        support, density = outline
        span = density / density.max() * (width / 2)
        hue, light, saturation = rgb_to_hls(*to_rgb(driver_palette[driver]))
        ax.fill_betweenx(
            support,
            middle - span,
            middle + span,
            facecolor=(*hls_to_rgb(hue, light, saturation * 0.75), _VIOLIN_ALPHA),
            edgecolor=gray,
            linewidth=linewidth,
        )
    ax.set_xlabel("Driver", visible=any(t.get_visible() for t in ax.get_xticklabels()))
    ax.set_ylabel("LapTime(s)", visible=any(t.get_visible() for t in ax.get_yticklabels()))
    ax.xaxis.grid(False)
    ax.set_xlim(-0.5, len(ax.get_xticks()) - 0.5, auto=None)

    # swarmplot(size=4, linewidth=0)
    gray = _outline_gray(compound_palette)
    for position, row in enumerate(rows):
        mask = row & known
        points = ax.scatter(
            np.full(mask.sum(), float(position)),
            times[mask],
            color=None,
            zorder=3,
            s=16,
            edgecolor=gray,
            linewidth=0,
        )
        points.set_facecolor([compound_palette[name] for name in compounds[mask]])
        if mask.sum() > 1:
            _swarm_on_draw(points, float(position), width)
    # Place the swarms (and extend the data limits) before the legend is added.
    _common.lay_out(ax.figure)
    for level in compound_order:
        ax.add_artist(
            Line2D(
                [],
                [],
                linestyle="",
                marker="o",
                markersize=4.0,
                markerfacecolor=compound_palette[level],
                markeredgewidth=0,
                markeredgecolor=gray,
                zorder=3,
                label=level,
                color=compound_palette[level],
            )
        )
    ax.legend(title="Compound")
    ax.xaxis.grid(False)
    ax.set_xlim(-0.5, len(ax.get_xticks()) - 0.5, auto=None)
    return True


def plot_driver_laptimes(
    year: int,
    event: str | int,
    session: str | int,
    *,
    save_path: str | None = None,
    auto_save: bool | None = None,
    dpi: int = 150,
    figsize: tuple[float, float] | None = None,
    facecolor: str | None = None,
    color_scheme: str | None = "dark",
    enable_cache: bool | None = None,
    lib: Literal["pandas", "polars"] = "pandas",
    drivers: list[str] | None = None,
    laptime_cutoff: float | None = 1.07,
    include_deleted: bool = False,
) -> tuple[Figure, Axes]:
    """Plot lap times per lap number, colored by tire compound.

    Args:
        year: Season year (2018-current).
        event: Grand Prix name or round number.
        session: Session name (e.g. ``"Q"``, ``"R"``, ``"Qualifying"``).
        save_path: Explicit output path; ``None`` defers to automatic saving
            when enabled via :func:`configure_chart_saving`.
        auto_save: Override the global auto-save setting for this call
            (``True``/``False`` force it on/off; ``None`` follows the config).
        dpi: Resolution used when saving.
        figsize: Figure size; defaults to ``(10, 8)``.
        facecolor: Figure background; ``None`` keeps the theme background.
        color_scheme: Matplotlib theme (default ``"dark"``); ``None`` leaves rcParams
            untouched.
        enable_cache: Caching passthrough to :func:`tif1.get_session`.
        lib: Data backend passthrough (defaults to ``"pandas"``).
        drivers: Driver abbreviations; defaults to the top-3 finishers.
        laptime_cutoff: Per-driver outlier cutoff (fastest * multiplier).
        include_deleted: Keep deleted laps when ``True``.

    Returns:
        The ``(fig, ax)`` pair.
    """
    _common.setup_theme(color_scheme)
    sess = _common.load_session(year, event, session, enable_cache=enable_cache, lib=lib)
    drivers = _common.resolve_drivers(sess, drivers, 3)

    laps = _common.apply_common_filters(
        sess.laps,
        drivers=drivers,
        include_deleted=include_deleted,
        laptime_cutoff=laptime_cutoff,
        laptime_cutoff_scope="per_driver",
        session=sess,
    )
    laps = laps.reset_index(drop=True)

    fig, ax = plt.subplots(figsize=figsize if figsize is not None else _DRIVER_LAPTIMES_FIGSIZE)
    # sns.scatterplot(data=laps, x="LapNumber", y="LapTime", hue="Compound",
    # palette=..., s=80, linewidth=0, legend="auto") without importing seaborn.
    _scatter_by_compound(ax, laps, _compound_mapping(sess))
    ax.set_xlabel("Lap Number", fontsize=12)
    ax.set_ylabel("Lap Time", fontsize=12)
    # Fastest laps on top. seaborn already inverts a timedelta y-axis, so an
    # unconditional invert_yaxis() would flip it back.
    if not ax.yaxis_inverted():
        ax.invert_yaxis()

    if len(drivers) == 1:
        title = f"{drivers[0]} Lap Times in the {sess.event.year} {sess.event['EventName']}"
    else:
        title = f"Top {len(drivers)} Finishers - {sess.event['EventName']} {sess.event.year}"
    fig.suptitle(title, fontsize=14, fontweight="bold")
    ax.grid(color=_common.foreground_color(), which="major", axis="both", alpha=0.3)
    _despine_all_sides()

    return _common.finalize_figure(
        fig,
        ax,
        save_path=save_path,
        dpi=dpi,
        facecolor=facecolor,
        chart_name="driver_laptimes",
        year=year,
        event=event,
        session=session,
        auto_save=auto_save,
    )


def plot_laptimes_distribution(
    year: int,
    event: str | int,
    session: str | int,
    *,
    save_path: str | None = None,
    auto_save: bool | None = None,
    dpi: int = 150,
    figsize: tuple[float, float] | None = None,
    facecolor: str | None = None,
    color_scheme: str | None = "dark",
    enable_cache: bool | None = None,
    lib: Literal["pandas", "polars"] = "pandas",
    n_drivers: int = 10,
    laptime_cutoff: float | None = 1.10,
) -> tuple[Figure, Axes]:
    """Plot lap time distributions (violin + swarm) for the point finishers.

    Deleted and pit laps are always excluded, and the per-driver outlier
    cutoff removes slow (safety car / yellow flag) laps.

    Args:
        year: Season year (2018-current).
        event: Grand Prix name or round number.
        session: Session name (e.g. ``"Q"``, ``"R"``, ``"Qualifying"``).
        save_path: Explicit output path; ``None`` defers to automatic saving
            when enabled via :func:`configure_chart_saving`.
        auto_save: Override the global auto-save setting for this call
            (``True``/``False`` force it on/off; ``None`` follows the config).
        dpi: Resolution used when saving.
        figsize: Figure size; defaults to ``(10, 5)``.
        facecolor: Figure background; ``None`` keeps the theme background.
        color_scheme: Matplotlib theme (default ``"dark"``); ``None`` leaves rcParams
            untouched.
        enable_cache: Caching passthrough to :func:`tif1.get_session`.
        lib: Data backend passthrough (defaults to ``"pandas"``).
        n_drivers: Number of top finishers to include (default 10).
        laptime_cutoff: Per-driver outlier cutoff multiplier (default 1.10).

    Returns:
        The ``(fig, ax)`` pair.
    """
    _common.setup_theme(color_scheme)
    sess = _common.load_session(year, event, session, enable_cache=enable_cache, lib=lib)
    finish_order = _common.finishing_order(sess, n_drivers)

    laps = _common.apply_common_filters(
        sess.laps, n_drivers=n_drivers, finish_order=finish_order, session=sess
    )
    laps = _common.apply_laptime_cutoff(laps, laptime_cutoff, "per_driver")
    laps = laps.reset_index(drop=True)
    laps["LapTime(s)"] = laps["LapTime"].dt.total_seconds()

    fig, ax = plt.subplots(figsize=figsize if figsize is not None else _DISTRIBUTION_FIGSIZE)
    driver_palette, compound_palette = _driver_colors(sess), _compound_mapping(sess)
    compounds, compound_palette = _compound_levels(laps, compound_palette)
    if not _draw_distribution(ax, laps, finish_order, driver_palette, compound_palette, compounds):
        import seaborn as sns

        sns.violinplot(
            data=laps,
            x="Driver",
            y="LapTime(s)",
            hue="Driver",
            inner=None,
            density_norm="area",
            order=finish_order,
            palette=driver_palette,
            legend=False,
            dodge=False,
            ax=ax,
        )
        _fade_violins(ax)
        sns.swarmplot(
            data=laps,
            x="Driver",
            y="LapTime(s)",
            order=finish_order,
            hue="Compound",
            palette=compound_palette,
            hue_order=compounds,
            linewidth=0,
            size=4,
            ax=ax,
        )

    ax.set_xlabel("Driver")
    ax.set_ylabel("Lap Time (s)")
    fig.suptitle(f"{sess.event.year} {sess.event['EventName']} Lap Time Distributions")
    _despine_all_sides()

    return _common.finalize_figure(
        fig,
        ax,
        save_path=save_path,
        dpi=dpi,
        facecolor=facecolor,
        chart_name="laptimes_distribution",
        year=year,
        event=event,
        session=session,
        auto_save=auto_save,
    )


def plot_laptime_heatmap(
    year: int,
    event: str | int,
    session: str | int,
    *,
    save_path: str | None = None,
    auto_save: bool | None = None,
    dpi: int = 300,
    figsize: tuple[float, float] | None = None,
    facecolor: str | None = None,
    color_scheme: str | None = "dark",
    enable_cache: bool | None = None,
    lib: Literal["pandas", "polars"] = "pandas",
    include_deleted: bool = False,
    include_pit_laps: bool = False,
    laptime_cutoff: float | None = 1.07,
    cmap: str = "RdYlGn_r",
    xticklabels: int | list[int] = 5,
) -> tuple[Figure, Axes]:
    """Plot a driver x lap heatmap of lap times.

    The color scale is fixed to the fastest lap up to ``fastest * 1.07``
    (or the configured ``laptime_cutoff``) so slow laps stand out.

    Args:
        year: Season year (2018-current).
        event: Grand Prix name or round number.
        session: Session name (e.g. ``"Q"``, ``"R"``, ``"Qualifying"``).
        save_path: Explicit output path; ``None`` defers to automatic saving
            when enabled via :func:`configure_chart_saving`.
        auto_save: Override the global auto-save setting for this call
            (``True``/``False`` force it on/off; ``None`` follows the config).
        dpi: Resolution used when saving (default 300).
        figsize: Figure size; defaults to ``(16, 10)``.
        facecolor: Figure background; ``None`` keeps the theme background.
        color_scheme: Matplotlib theme (default ``"dark"``); ``None`` leaves rcParams
            untouched.
        enable_cache: Caching passthrough to :func:`tif1.get_session`.
        lib: Data backend passthrough (defaults to ``"pandas"``).
        include_deleted: Keep deleted laps when ``True``.
        include_pit_laps: Keep pit laps when ``True``.
        laptime_cutoff: Global outlier cutoff multiplier (default 1.07).
        cmap: Matplotlib colormap for the heatmap.
        xticklabels: Tick spacing for the lap number axis (default 5).

    Returns:
        The ``(fig, ax)`` pair.
    """
    _common.setup_theme(color_scheme)
    sess = _common.load_session(year, event, session, enable_cache=enable_cache, lib=lib)

    laps = _common.apply_common_filters(
        sess.laps,
        include_deleted=include_deleted,
        include_pit_laps=include_pit_laps,
        laptime_cutoff=laptime_cutoff,
        laptime_cutoff_scope="global",
    )
    laps = laps.copy()
    laps["LapTimeSeconds"] = laps["LapTime"].dt.total_seconds()

    if laps.empty:
        raise ValueError("No lap data available for the lap time heatmap.")
    fastest_lap = laps["LapTimeSeconds"].min()
    heatmap_data = laps.pivot_table(
        index="Driver", columns="LapNumber", values="LapTimeSeconds", aggfunc="first"
    )
    driver_avg = heatmap_data.mean(axis=1).sort_values()
    heatmap_data = heatmap_data.loc[driver_avg.index]

    vmax_multiplier = laptime_cutoff if laptime_cutoff is not None else 1.07
    fig, ax = plt.subplots(figsize=figsize if figsize is not None else _HEATMAP_FIGSIZE)
    _draw_heatmap(
        ax,
        heatmap_data,
        cmap=cmap,
        vmin=fastest_lap,
        vmax=fastest_lap * vmax_multiplier,
        # Cell separators show the canvas through the gaps: use the theme's
        # figure background rather than a fixed dark grey.
        linecolor=plt.rcParams["figure.facecolor"],
        xticklabels=xticklabels,
    )

    ax.set_xlabel("Lap Number", fontsize=12, fontweight="bold")
    ax.set_ylabel("Driver", fontsize=12, fontweight="bold")
    ax.set_title(
        f"{sess.event.year} {sess.event['EventName']} - Lap Time Heatmap",
        fontsize=14,
        fontweight="bold",
        pad=20,
    )
    ax.tick_params(axis="y", rotation=0, labelsize=10)
    ax.tick_params(axis="x", labelsize=10)

    return _common.finalize_figure(
        fig,
        ax,
        save_path=save_path,
        dpi=dpi,
        facecolor=facecolor,
        chart_name="laptime_heatmap",
        year=year,
        event=event,
        session=session,
        auto_save=auto_save,
    )


def plot_qualifying_grid(
    year: int,
    event: str | int,
    session: str | int,
    *,
    save_path: str | None = None,
    auto_save: bool | None = None,
    dpi: int = 150,
    figsize: tuple[float, float] | None = None,
    facecolor: str | None = None,
    color_scheme: str | None = "dark",
    enable_cache: bool | None = None,
    lib: Literal["pandas", "polars"] = "pandas",
    n_drivers: int | None = None,
    include_deleted: bool = False,
) -> tuple[Figure, Axes]:
    """Plot the qualifying gaps to pole as a horizontal bar chart.

    Args:
        year: Season year (2018-current).
        event: Grand Prix name or round number.
        session: Session name (e.g. ``"Q"``, ``"R"``, ``"Qualifying"``).
        save_path: Explicit output path; ``None`` defers to automatic saving
            when enabled via :func:`configure_chart_saving`.
        auto_save: Override the global auto-save setting for this call
            (``True``/``False`` force it on/off; ``None`` follows the config).
        dpi: Resolution used when saving.
        figsize: Figure size; defaults to ``(10, 8)``.
        facecolor: Figure background; ``None`` keeps the theme background.
        color_scheme: Matplotlib theme (default ``"dark"``); ``None`` leaves rcParams
            untouched.
        enable_cache: Caching passthrough to :func:`tif1.get_session`.
        lib: Data backend passthrough (defaults to ``"pandas"``).
        n_drivers: Keep only the top-N finishers (all when ``None``).
        include_deleted: Keep deleted laps when ``True``. Defaults to
            ``False`` (a deleted lap can never win the pole).

    Returns:
        The ``(fig, ax)`` pair.
    """
    _common.setup_theme(color_scheme)
    sess = _common.load_session(year, event, session, enable_cache=enable_cache, lib=lib)
    finish_order = _common.finishing_order(sess, len(sess.drivers))
    laps = _common.apply_common_filters(
        sess.laps,
        n_drivers=n_drivers,
        include_deleted=include_deleted,
        finish_order=finish_order,
        session=sess,
    )

    rows = []
    for drv in pd.unique(laps["Driver"]):
        drv_laps = laps[laps["Driver"] == drv]
        if len(drv_laps) > 0:
            rows.append(drv_laps.loc[drv_laps["LapTime"].idxmin()])

    fastest_laps = pd.DataFrame(rows)
    if fastest_laps.empty:
        raise ValueError("No driver could be processed for the qualifying grid chart.")
    fastest_laps = fastest_laps.sort_values(by="LapTime").reset_index(drop=True)
    pole_lap_time = fastest_laps["LapTime"].iloc[0]
    fastest_laps["LapTimeDelta"] = fastest_laps["LapTime"] - pole_lap_time

    team_colors = [_team_color(sess, lap["Team"]) for _, lap in fastest_laps.iterrows()]

    fig, ax = plt.subplots(figsize=figsize if figsize is not None else _QUALIFYING_FIGSIZE)
    ax.barh(
        fastest_laps.index,
        fastest_laps["LapTimeDelta"],
        color=team_colors,
        edgecolor="grey",
        linewidth=0.5,
    )
    ax.set_yticks(fastest_laps.index)
    ax.set_yticklabels(fastest_laps["Driver"])
    # Tight y-limits around the rows: keeps the bars filling the axes no
    # matter how many drivers are selected (15, 22, ...).
    _common.set_tight_barh_ylim(ax, len(fastest_laps))
    ax.invert_yaxis()
    ax.set_axisbelow(True)
    ax.xaxis.grid(
        True,
        which="major",
        linestyle="--",
        color=_common.foreground_color(),
        alpha=0.3,
        zorder=-1000,
    )
    ax.set_xlabel("Gap to Pole (seconds)", fontsize=11)
    ax.set_ylabel("Driver", fontsize=11)

    pole_driver = fastest_laps["Driver"].iloc[0]
    pole_time_str = (
        str(pole_lap_time).split()[-1]
        if isinstance(pole_lap_time, pd.Timedelta)
        else f"{pole_lap_time:.3f}"
    )
    fig.suptitle(
        f"{sess.event.year} {sess.event['EventName']} Qualifying Results\n"
        f"Pole Position: {pole_time_str} ({pole_driver})",
        fontsize=13,
        fontweight="bold",
    )
    # Branded footer + watermarks from the plot style (footer_y spacing key).
    _common.add_style_branding(fig, _common.resolve_plot_style(color_scheme), ax=ax)
    return _common.finalize_figure(
        fig,
        ax,
        save_path=save_path,
        dpi=dpi,
        facecolor=facecolor,
        chart_name="qualifying_grid",
        year=year,
        event=event,
        session=session,
        auto_save=auto_save,
    )


def plot_lap_delta(
    year: int,
    event: str | int,
    session: str | int,
    *,
    save_path: str | None = None,
    auto_save: bool | None = None,
    dpi: int = 300,
    figsize: tuple[float, float] | None = None,
    facecolor: str | None = None,
    color_scheme: str | None = "dark",
    enable_cache: bool | None = None,
    lib: Literal["pandas", "polars"] = "pandas",
    drivers: list[str] | None = None,
    laps: list[int] | None = None,
    include_pit_laps: bool = False,
    laptime_cutoff: float | None = None,
    ylim: tuple[float, float] | None = None,
) -> tuple[Figure, Axes]:
    """Plot the lap-by-lap time delta between two drivers.

    Bars below zero mean the first driver was faster on that lap; bars above
    zero mean the second driver was faster. Bars are colored with the faster
    driver's team color.

    Args:
        year: Season year (2018-current).
        event: Grand Prix name or round number.
        session: Session name (e.g. ``"Q"``, ``"R"``, ``"Qualifying"``).
        save_path: Explicit output path; ``None`` defers to automatic saving
            when enabled via :func:`configure_chart_saving`.
        auto_save: Override the global auto-save setting for this call
            (``True``/``False`` force it on/off; ``None`` follows the config).
        dpi: Resolution used when saving (default 300).
        figsize: Figure size; defaults to ``(14, 8)``.
        facecolor: Figure background; ``None`` keeps the theme background.
        color_scheme: Matplotlib theme (default ``"dark"``); ``None`` leaves rcParams
            untouched.
        enable_cache: Caching passthrough to :func:`tif1.get_session`.
        lib: Data backend passthrough (defaults to ``"pandas"``).
        drivers: Exactly two driver abbreviations; defaults to the top-2
            finishers.
        laps: Restrict the comparison to these lap numbers.
        include_pit_laps: Keep pit laps when ``True``.
        laptime_cutoff: Per-driver outlier cutoff (fastest * multiplier).
        ylim: Explicit y-axis limits; defaults to an auto-scaled range with a
            small pad.

    Returns:
        The ``(fig, ax)`` pair.
    """
    _common.setup_theme(color_scheme)
    sess = _common.load_session(year, event, session, enable_cache=enable_cache, lib=lib)
    drivers = _common.resolve_drivers(sess, drivers, 2)[:2]
    if len(drivers) < 2:
        raise ValueError("plot_lap_delta requires exactly two drivers")
    driver_1, driver_2 = drivers

    filtered = _common.apply_common_filters(
        sess.laps,
        drivers=drivers,
        laps=laps,
        include_pit_laps=include_pit_laps,
        laptime_cutoff=laptime_cutoff,
        laptime_cutoff_scope="per_driver",
        session=sess,
    )

    d1_laps = filtered[filtered["Driver"] == driver_1][["LapNumber", "LapTime"]].copy()
    d2_laps = filtered[filtered["Driver"] == driver_2][["LapNumber", "LapTime"]].copy()
    d1_laps["LapTime"] = d1_laps["LapTime"].dt.total_seconds()
    d2_laps["LapTime"] = d2_laps["LapTime"].dt.total_seconds()

    merged = d1_laps.merge(d2_laps, on="LapNumber", suffixes=("_d1", "_d2"))
    if merged.empty:
        raise ValueError("No common laps found for the two drivers.")
    merged["Delta"] = merged["LapTime_d1"] - merged["LapTime_d2"]

    color_1 = _team_color_for_driver(sess, driver_1)
    color_2 = _team_color_for_driver(sess, driver_2)
    merged["Color"] = merged["Delta"].apply(lambda x: color_1 if x < 0 else color_2)

    fig, ax = plt.subplots(figsize=figsize if figsize is not None else _LAP_DELTA_FIGSIZE)
    foreground = _common.foreground_color()
    ax.bar(
        merged["LapNumber"],
        merged["Delta"],
        color=merged["Color"],
        width=0.8,
        edgecolor=foreground,
        linewidth=0.5,
    )
    ax.axhline(0, color=foreground, linestyle="--", linewidth=1, alpha=0.7)
    ax.set_xlabel("Lap Number", fontsize=14)
    ax.set_ylabel("Time Delta (seconds)", fontsize=14)
    ax.set_title(
        f"{sess.event.year} {sess.event['EventName']} - Lap Time Delta\n{driver_1} vs {driver_2}",
        fontsize=16,
        fontweight="bold",
        pad=20,
    )

    legend_elements = [
        Patch(facecolor=color_1, label=f"{driver_1} faster"),
        Patch(facecolor=color_2, label=f"{driver_2} faster"),
    ]
    ax.legend(handles=legend_elements, loc="upper right", fontsize=12)
    ax.grid(True, alpha=0.3, axis="y")

    if ylim is None:
        delta_min, delta_max = merged["Delta"].min(), merged["Delta"].max()
        pad = 0.2
        ax.set_ylim(delta_min - pad, delta_max + pad)
    else:
        ax.set_ylim(ylim[0], ylim[1])

    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)

    return _common.finalize_figure(
        fig,
        ax,
        save_path=save_path,
        dpi=dpi,
        facecolor=facecolor,
        chart_name="lap_delta",
        year=year,
        event=event,
        session=session,
        auto_save=auto_save,
    )


def plot_position_changes(
    year: int,
    event: str | int,
    session: str | int,
    *,
    save_path: str | None = None,
    auto_save: bool | None = None,
    dpi: int = 150,
    figsize: tuple[float, float] | None = None,
    facecolor: str | None = None,
    color_scheme: str | None = "dark",
    enable_cache: bool | None = None,
    lib: Literal["pandas", "polars"] = "pandas",
    drivers: list[str] | None = None,
    n_drivers: int | None = None,
) -> tuple[Figure, Axes]:
    """Plot each driver's position over the race laps.

    Axis limits are derived from the data (no hardcoded 20-driver grid), so
    the chart works for any grid size.

    Args:
        year: Season year (2018-current).
        event: Grand Prix name or round number.
        session: Session name (e.g. ``"Q"``, ``"R"``, ``"Qualifying"``).
        save_path: Explicit output path; ``None`` defers to automatic saving
            when enabled via :func:`configure_chart_saving`.
        auto_save: Override the global auto-save setting for this call
            (``True``/``False`` force it on/off; ``None`` follows the config).
        dpi: Resolution used when saving.
        figsize: Figure size; defaults to ``(8.0, 4.9)``.
        facecolor: Figure background; ``None`` keeps the theme background.
        color_scheme: Matplotlib theme (default ``"dark"``); ``None`` leaves rcParams
            untouched.
        enable_cache: Caching passthrough to :func:`tif1.get_session`.
        lib: Data backend passthrough (defaults to ``"pandas"``).
        drivers: Driver abbreviations; all drivers when ``None``.
        n_drivers: Keep only the top-N finishers (all when ``None``).

    Returns:
        The ``(fig, ax)`` pair.
    """
    _common.setup_theme(color_scheme)
    sess = _common.load_session(year, event, session, enable_cache=enable_cache, lib=lib)
    finish_order = _common.finishing_order(sess, len(sess.drivers))
    laps = _common.apply_common_filters(
        sess.laps,
        drivers=drivers,
        n_drivers=n_drivers,
        finish_order=finish_order,
        session=sess,
    )

    fig, ax = plt.subplots(figsize=figsize if figsize is not None else _POSITION_FIGSIZE)
    # Only three columns are drawn: filtering a narrow frame per driver costs
    # ~0.1 ms instead of ~1.5 ms for the full lap table (17 blocks).
    position_laps = laps[["Driver", "LapNumber", "Position"]]
    for drv in laps["Driver"].unique():
        drv_laps = position_laps[position_laps["Driver"] == drv].sort_values("LapNumber")
        color = _driver_color(sess, drv)
        ax.plot(drv_laps["LapNumber"], drv_laps["Position"], label=drv, color=color)

    max_pos = int(laps["Position"].max())
    ax.set_ylim(max_pos + 0.5, 0.5)
    ax.set_yticks([1, *range(5, max_pos + 1, 5)])
    ax.set_xlabel("Lap")
    ax.set_ylabel("Position")
    # Vertically centred legend next to the axes: a top-anchored legend grows
    # downward with more entries and can span the whole figure on a 22-driver
    # grid, and one column of 22 labels is taller than the default figure.
    # Centring the anchor keeps it balanced; more than 10 entries wrap into
    # two columns so the legend stays inside the canvas at any grid size. The
    # explicit fontsize also shields it from themes with a large legend font
    # rcParam (e.g. the light and dark styles).
    n_entries = len(laps["Driver"].unique())
    ax.legend(
        bbox_to_anchor=(1.02, 0.5),
        loc="center left",
        borderaxespad=0,
        fontsize=11,
        ncol=2 if n_entries > 10 else 1,
    )

    return _common.finalize_figure(
        fig,
        ax,
        save_path=save_path,
        dpi=dpi,
        facecolor=facecolor,
        chart_name="position_changes",
        year=year,
        event=event,
        session=session,
        auto_save=auto_save,
    )


def plot_track_temperature(
    year: int,
    event: str | int,
    session: str | int,
    *,
    save_path: str | None = None,
    auto_save: bool | None = None,
    dpi: int = 150,
    figsize: tuple[float, float] | None = None,
    facecolor: str | None = None,
    color_scheme: str | None = "dark",
    enable_cache: bool | None = None,
    lib: Literal["pandas", "polars"] = "pandas",
    drivers: list[str] | None = None,
) -> tuple[Figure, Axes]:
    """Plot the track temperature across the race.

    Requires the session's weather data. When ``drivers`` is ``None``, the
    driver with the most recorded laps is used; otherwise one line is drawn
    per driver. The legend is anchored outside the axes (vertically centred,
    wrapping to two columns past 10 entries) so it never obscures the plot
    lines at any grid size.

    Args:
        year: Season year (2018-current).
        event: Grand Prix name or round number.
        session: Session name (e.g. ``"Q"``, ``"R"``, ``"Qualifying"``).
        save_path: Explicit output path; ``None`` defers to automatic saving
            when enabled via :func:`configure_chart_saving`.
        auto_save: Override the global auto-save setting for this call
            (``True``/``False`` force it on/off; ``None`` follows the config).
        dpi: Resolution used when saving.
        figsize: Figure size; defaults to ``(12, 6)``.
        facecolor: Figure background; ``None`` keeps the theme background.
        color_scheme: Matplotlib theme (default ``"dark"``); ``None`` leaves rcParams
            untouched.
        enable_cache: Caching passthrough to :func:`tif1.get_session`.
        lib: Data backend passthrough (defaults to ``"pandas"``).
        drivers: Driver abbreviations; defaults to the driver with the most
            recorded laps.

    Returns:
        The ``(fig, ax)`` pair.
    """
    _common.setup_theme(color_scheme)
    sess = _common.load_session(year, event, session, enable_cache=enable_cache, lib=lib)

    if drivers is None:
        driver_counts = sess.laps.groupby("Driver", observed=False)["LapNumber"].count()
        if driver_counts.empty:
            raise ValueError("No lap data available for the track temperature chart.")
        drivers = [driver_counts.idxmax()]
    else:
        drivers = _common.resolve_drivers(sess, drivers, 0)

    laps = _common.apply_common_filters(sess.laps, drivers=drivers, session=sess)

    fig, ax = plt.subplots(figsize=figsize if figsize is not None else _TEMPERATURE_FIGSIZE)
    single = len(drivers) == 1
    for driver in drivers:
        driver_laps = laps[laps["Driver"] == driver]
        # Each lap's sample by fastf1's rule: the laps' own ``TrackTemp``
        # column is the upstream per-lap sample, which is often misaligned.
        weather = getattr(driver_laps, "get_weather_data", None)
        track_temp = weather()["TrackTemp"] if callable(weather) else driver_laps["TrackTemp"]
        ax.plot(
            driver_laps["LapNumber"],
            track_temp,
            # One shared color would make a multi-driver legend unreadable.
            color="#ff4444" if single else _driver_color(sess, driver),
            linewidth=2.5,
            label="Track Temperature" if single else driver,
        )

    ax.set_xlabel("Lap Number", fontsize=12)
    ax.set_ylabel("Track Temperature (°C)", fontsize=12)
    # Grid-size-adaptive legend: matplotlib's default "best" placement drops a
    # 22-entry legend into the middle of the plot, obscuring the lines, and a
    # top-anchored legend would grow downward past the canvas. Centring it
    # beside the axes keeps it balanced at any grid size; more than 10 entries
    # wrap into two columns so it always fits the figure height. The explicit
    # fontsize also shields it from themes with a large legend font rcParam.
    n_entries = len(drivers)
    ax.legend(
        bbox_to_anchor=(1.02, 0.5),
        loc="center left",
        borderaxespad=0,
        fontsize=11,
        ncol=2 if n_entries > 10 else 1,
    )
    ax.grid(color=_common.foreground_color(), which="major", axis="both", alpha=0.3)
    fig.suptitle(
        f"Track Temperature - {sess.event['EventName']} {sess.event.year}",
        fontsize=14,
        fontweight="bold",
    )
    return _common.finalize_figure(
        fig,
        ax,
        save_path=save_path,
        dpi=dpi,
        facecolor=facecolor,
        chart_name="track_temperature",
        year=year,
        event=event,
        session=session,
        auto_save=auto_save,
    )


def _compound_mapping(sess) -> dict[str, str]:
    """Return the season-aware compound color mapping."""
    from tif1.plotting import get_compound_mapping

    return get_compound_mapping(sess)


def _driver_colors(sess) -> dict[str, str]:
    """Return the driver -> color mapping."""
    from tif1.plotting import get_driver_color_mapping

    return get_driver_color_mapping(sess)


def _driver_color(sess, driver: str) -> str:
    """Return a single driver's color."""
    from tif1.plotting import get_driver_color

    return get_driver_color(driver, sess)


def _team_color(sess, team: str) -> str:
    """Return a single team's color."""
    from tif1.plotting import get_team_color

    return get_team_color(team, sess)
