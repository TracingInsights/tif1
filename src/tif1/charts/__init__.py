"""Native chart functions for tif1.

Every chart takes ``(year, event, session)`` and returns a
``(fig, ax)`` pair. All functions are also re-exported at the top level of
``tif1`` (e.g. ``tif1.plot_top_speeds(...)``).

Automatic chart saving is configured with :func:`configure_chart_saving`.

The chart modules are imported on first use: they need numpy, pandas and
pyplot, which cost far more than this package.
"""

from __future__ import annotations

import sys
from importlib import import_module
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from ._common import configure_chart_saving, get_chart_save_config
    from .lap_times import (
        plot_driver_laptimes,
        plot_lap_delta,
        plot_laptime_heatmap,
        plot_laptimes_distribution,
        plot_position_changes,
        plot_qualifying_grid,
        plot_track_temperature,
    )
    from .performance import (
        plot_downforce_levels,
        plot_race_launch_ratings,
        plot_throttle_distance,
        plot_tire_degradation,
    )
    from .telemetry import (
        plot_annotated_speed_trace,
        plot_gg_diagram,
        plot_speed_traces,
        plot_telemetry_comparison,
    )
    from .top_speeds import plot_top_speeds
    from .track_maps import (
        plot_gear_shifts,
        plot_multi_driver_speed_comparison,
        plot_track_acceleration_map,
        plot_track_brake_zones,
        plot_track_speed_map,
        plot_track_throttle_map,
    )

__all__ = [
    "configure_chart_saving",
    "get_chart_save_config",
    "plot_annotated_speed_trace",
    "plot_downforce_levels",
    "plot_driver_laptimes",
    "plot_gear_shifts",
    "plot_gg_diagram",
    "plot_lap_delta",
    "plot_laptime_heatmap",
    "plot_laptimes_distribution",
    "plot_multi_driver_speed_comparison",
    "plot_position_changes",
    "plot_qualifying_grid",
    "plot_race_launch_ratings",
    "plot_speed_traces",
    "plot_telemetry_comparison",
    "plot_throttle_distance",
    "plot_tire_degradation",
    "plot_top_speeds",
    "plot_track_acceleration_map",
    "plot_track_brake_zones",
    "plot_track_speed_map",
    "plot_track_temperature",
    "plot_track_throttle_map",
]

#: Public name -> the submodule that defines it.
_EXPORTS = {
    "configure_chart_saving": "_common",
    "get_chart_save_config": "_common",
    "plot_annotated_speed_trace": "telemetry",
    "plot_downforce_levels": "performance",
    "plot_driver_laptimes": "lap_times",
    "plot_gear_shifts": "track_maps",
    "plot_gg_diagram": "telemetry",
    "plot_lap_delta": "lap_times",
    "plot_laptime_heatmap": "lap_times",
    "plot_laptimes_distribution": "lap_times",
    "plot_multi_driver_speed_comparison": "track_maps",
    "plot_position_changes": "lap_times",
    "plot_qualifying_grid": "lap_times",
    "plot_race_launch_ratings": "performance",
    "plot_speed_traces": "telemetry",
    "plot_telemetry_comparison": "telemetry",
    "plot_throttle_distance": "performance",
    "plot_tire_degradation": "performance",
    "plot_top_speeds": "top_speeds",
    "plot_track_acceleration_map": "track_maps",
    "plot_track_brake_zones": "track_maps",
    "plot_track_speed_map": "track_maps",
    "plot_track_temperature": "lap_times",
    "plot_track_throttle_map": "track_maps",
}
_SUBMODULES = frozenset({*_EXPORTS.values(), "_acceleration", "_hull"})


def _load(module: str) -> Any:
    """Import chart module ``module`` without young GC collections (Naxos N10)."""
    name = f"{__name__}.{module}"
    if name in sys.modules:
        # import_module, not sys.modules: it waits for an import another thread runs.
        return import_module(name)
    from tif1.core_utils.gc_control import suspend_gc

    with suspend_gc(promote=True):
        return import_module(name)


def __getattr__(name: str) -> Any:
    """Import the module that defines ``name`` on first access."""
    if name in _SUBMODULES:
        return _load(name)
    module = _EXPORTS.get(name)
    if module is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value = globals()[name] = getattr(_load(module), name)
    return value


def __dir__() -> list[str]:
    return sorted({*globals(), *__all__, *_SUBMODULES})
