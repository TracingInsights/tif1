"""The edges of a 2-D convex hull in Qhull's order, without importing scipy.

``import scipy.spatial`` costs far more than the G-G diagram's hulls. The
diagram draws one line per hull edge, so the edge order and the vertex order
are part of the figure. :func:`hull_edges` therefore follows the steps Qhull
2020.2 takes in two dimensions (initial triangle, furthest outside point, cone
of new facets) and returns the edges of ``scipy.spatial.ConvexHull(points)``:
the same coordinates in the same order (the row of a repeated point can differ).

Where rounding could change one of Qhull's decisions (near-collinear points,
near-equal distances, very thin or non-finite input) it returns ``None`` and
the caller asks scipy.
"""

from __future__ import annotations

import math

import numpy as np

#: Distances closer than this, relative to the largest coordinate, are left to scipy.
_REL_TOL = 1e-10


class _Facet:
    """A hull edge: its line, and the points outside it."""

    __slots__ = ("alive", "furthest", "neighbors", "normal", "outside", "replacement", "vertices")

    def __init__(self, x, y, vertices: tuple[int, int], inside: tuple[float, float]) -> None:
        a, b = vertices
        ax, ay = x[a], y[a]
        nx, ny = y[b] - ay, ax - x[b]
        norm = math.hypot(nx, ny)
        nx, ny = nx / norm, ny / norm
        offset = -(ax * nx + ay * ny)
        if offset + inside[0] * nx + inside[1] * ny > 0:
            nx, ny, offset = -nx, -ny, -offset
        self.normal = (nx, ny, offset)
        self.vertices = vertices
        #: ``neighbors[k]`` is the facet opposite ``vertices[k]`` (it shares the other vertex).
        self.neighbors: list[_Facet] = []
        self.outside: list = []
        self.furthest = (-1, 0.0)
        self.replacement: _Facet | None = None
        self.alive = True

    def distance(self, px, py):
        nx, ny, offset = self.normal
        return offset + px * nx + py * ny


def _split(facet: _Facet, x, y, rows, tol: float):
    """Move the points outside ``facet`` into its outside set and return the others."""
    distance = facet.distance(x[rows], y[rows])
    if np.abs(distance).min() < tol:
        return None
    mask = distance > 0
    if mask.any():
        distance = distance[mask]
        facet.outside.append(rows[mask])
        best = int(distance.argmax())
        top = float(distance[best])
        # Two points almost equally far: rounding decides which one Qhull adds.
        if np.count_nonzero(distance > top - tol) > 1 or abs(top - facet.furthest[1]) < tol:
            return None
        if top > facet.furthest[1]:
            facet.furthest = (int(facet.outside[-1][best]), top)
    return rows[~mask]


def _initial_facets(x, y, tol: float) -> list[_Facet] | None:
    """Qhull's first triangle, with every other point partitioned."""
    low_x, high_x = int(x.argmin()), int(x.argmax())
    width = float(x[high_x] - x[low_x])
    max_width = max(width, float(np.ptp(y)))
    third, best = -1, -1.0
    for row in (int(y.argmin()), int(y.argmax())):
        if row in (low_x, high_x, third):
            continue
        ax, ay = x[low_x] - x[row], y[low_x] - y[row]
        area = abs(float(ax * (y[high_x] - y[row]) - ay * (x[high_x] - x[row])))
        if abs(area - best) < tol * max_width:
            return None
        if area > best:
            third, best = row, area
    # Below this ratio Qhull searches every point for a better triangle.
    if third < 0 or not best > 2e-3 * width * max_width:
        return None
    # So does a determinant near rounding (a tiny cloud far from the origin).
    if best < 1e-12 * float(np.abs(x).max() + np.abs(y).max()):
        return None
    corners = [low_x, high_x, third]
    inside = (float(x[corners].mean()), float(y[corners].mean()))
    first = _Facet(x, y, (high_x, low_x), inside)
    second = _Facet(x, y, (third, low_x), inside)
    last = _Facet(x, y, (third, high_x), inside)
    first.neighbors = [second, last]
    second.neighbors = [first, last]
    last.neighbors = [first, second]
    facets = [first, second, last]
    for one, two in ((first, second), (first, last), (second, last)):
        if one.normal[0] * two.normal[0] + one.normal[1] * two.normal[1] < -0.999999:
            return None  # Qhull's "narrow hull"
    rows = np.delete(np.arange(len(x)), corners)
    for facet in facets:
        if len(rows):
            rows = _split(facet, x, y, rows, tol)
            if rows is None:
                return None
    distances = sorted((facet.furthest[1] for facet in facets), reverse=True)
    if distances[0] > 0:
        if distances[0] - distances[1] < tol:
            return None
        facets.sort(key=lambda facet: facet.furthest[1] != distances[0])
    return facets


def hull_edges(points: np.ndarray) -> np.ndarray | None:
    """Return the hull's edges as ``scipy.spatial.ConvexHull(points).simplices`` does.

    Args:
        points: Float array of shape ``(n, 2)``.

    Returns:
        Row pairs in Qhull's facet and vertex order (a repeated point is named
        by its first row), or ``None`` when the input needs scipy.
    """
    if not np.isfinite(points).all():
        return None
    # A copy of a point never changes the hull: keep the first one.
    keep = np.unique(points[:, 0] + 1j * points[:, 1], return_index=True)[1]
    keep.sort()
    if len(keep) < 3:
        return None
    x, y = points[keep, 0], points[keep, 1]
    tol = _REL_TOL * float(np.abs(points).max())
    facets = _initial_facets(x, y, tol)
    if facets is None:
        return None
    corners = list({row for facet in facets for row in facet.vertices})
    inside = (float(x[corners].mean()), float(y[corners].mean()))

    for facet in facets:  # grows while it is walked: new facets go to the end
        if not facet.alive or not facet.outside:
            continue
        apex = facet.furthest[0]
        apex_x, apex_y = x[apex], y[apex]
        # The facets the new point sees, breadth first.
        visible, seen = [facet], {id(facet)}
        for current in visible:
            for neighbor in current.neighbors:
                if id(neighbor) in seen:
                    continue
                seen.add(id(neighbor))
                distance = neighbor.distance(apex_x, apex_y)
                if abs(distance) < tol:
                    return None
                if distance > 0:
                    visible.append(neighbor)
        for current in visible:
            current.alive = False
        # One new facet per edge of the horizon.
        new: list[_Facet] = []
        for current in visible:
            for side, neighbor in enumerate(current.neighbors):
                if neighbor.alive:
                    created = _Facet(x, y, (apex, current.vertices[1 - side]), inside)
                    created.neighbors.append(neighbor)
                    neighbor.neighbors[neighbor.neighbors.index(current)] = created
                    current.replacement = created
                    new.append(created)
        one, two = new
        one.neighbors.append(two)
        two.neighbors.append(one)
        for current in visible:
            if not current.outside:
                continue
            rows = np.concatenate(current.outside)
            rows = rows[rows != apex]
            start = current.replacement or one
            for target in (start, two if start is one else one):
                if len(rows):
                    rows = _split(target, x, y, rows, tol)
                    if rows is None:
                        return None
        facets.extend(new)
    return keep[[facet.vertices for facet in facets if facet.alive]]
